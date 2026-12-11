# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The min/max pyramid kernels (ops/telemetry_pyramid.py, wiki:plans/plot-history-pyramid.md
phase 2): each level against a brute-force reduction of the raw samples, rendering against the
raw-sample downsampler, and folding order (append, backfill, mixed) not changing a bucket."""

import numpy as np
import pytest

from blinkview.ops.telemetry import nb_minmax_downsample_inplace
from blinkview.ops.telemetry_pyramid import (
    PYRAMID_EMPTY_ID,
    PYRAMID_LEVEL0_SHIFT,
    PYRAMID_LEVEL_SHIFT,
    allocate_pyramid,
    grow_pyramid,
    nb_pyramid_fold,
    nb_pyramid_render,
    nb_pyramid_segment_start,
    pyramid_covered_from_ns,
    pyramid_exact_from_ns,
    pyramid_levels_for_span,
    pyramid_render_level,
    reset_pyramid,
)

# Small enough that seconds keep sub-ns precision in float64 (the render's x is in seconds)
BASE_NS = 1 << 40


def _samples(n, seed=0, channels=2, mean_gap_ns=200_000, levels=7):
    """Sorted times with irregular gaps (some long ones), values from a few levels so that ties
    between a bucket's samples happen."""
    rng = np.random.default_rng(seed)
    gaps = rng.integers(1, 2 * mean_gap_ns, size=n).astype(np.int64)
    gaps[rng.random(n) < 0.002] *= 400  # silences many buckets long
    times = BASE_NS + np.cumsum(gaps)
    values = np.asfortranarray(rng.integers(-levels, levels + 1, size=(n, channels)).astype(np.float64))
    values = np.ascontiguousarray(values)
    return times, values


def _fold_in_chunks(times, values, order, buckets, chunk=1000):
    """Folds the samples chunk by chunk in the given chunk order, growing levels as ModuleHistory.
    fold does."""
    pyr = allocate_pyramid(values.shape[1], 1, buckets)
    starts = list(range(0, times.size, chunk))
    for idx in order(len(starts)):
        s = starts[idx]
        t = times[s : s + chunk]
        v = values[s : s + chunk]
        oldest = min(int(pyr.bounds[0]), int(t[0]))
        newest = max(int(pyr.bounds[1]), int(t[-1]))
        levels = pyramid_levels_for_span(newest - oldest, pyr.buckets)
        if levels > pyr.n_levels:
            pyr = grow_pyramid(pyr, levels)
        nb_pyramid_fold(pyr, t, v)
    return pyr


def _brute_bucket(times, values, lo, hi, col):
    sel = (times >= lo) & (times < hi)
    if not sel.any():
        return None
    v = values[sel, col]
    t = times[sel]
    return {
        "count": int(sel.sum()),
        "t_first": int(t[0]),
        "t_last": int(t[-1]),
        "first": v[0],
        "last": v[-1],
        "min": v.min(),
        "max": v.max(),
        "min_first": int(np.argmin(v) <= np.argmax(v)),
    }


class TestLevelsAgainstBruteForce:
    @pytest.mark.parametrize("buckets", [64, 1024])
    def test_every_held_bucket_matches_the_raw_samples_it_covers(self, buckets):
        times, values = _samples(30_000, seed=1)
        pyr = _fold_in_chunks(times, values, lambda n: range(n), buckets)
        assert pyr.n_levels >= 2
        checked = 0
        for level in range(pyr.n_levels):
            shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level
            width = 1 << shift
            lowest = int(pyr.level_max[level]) - buckets + 1
            for slot in range(buckets):
                row = level * buckets + slot
                bucket = int(pyr.ids[row])
                if bucket == PYRAMID_EMPTY_ID:
                    continue
                expected = _brute_bucket(times, values, bucket * width, (bucket + 1) * width, 0)
                if bucket < lowest:
                    continue  # older than the ring's exact part, kept only until overwritten
                assert expected is not None, (level, bucket)
                assert pyr.counts[row] == expected["count"]
                assert pyr.t_first[row] == expected["t_first"]
                assert pyr.t_last[row] == expected["t_last"]
                for col in range(values.shape[1]):
                    expected = _brute_bucket(times, values, bucket * width, (bucket + 1) * width, col)
                    assert pyr.first[row, col] == expected["first"]
                    assert pyr.last[row, col] == expected["last"]
                    assert pyr.mn[row, col] == expected["min"]
                    assert pyr.mx[row, col] == expected["max"]
                    assert pyr.min_first[row, col] == expected["min_first"], (level, bucket, col)
                checked += 1
            # Every bucket of the exact part that holds samples is there
            for bucket in range(max(lowest, int(times[0]) >> shift), int(pyr.level_max[level]) + 1):
                if _brute_bucket(times, values, bucket * width, (bucket + 1) * width, 0) is not None:
                    assert pyr.ids[level * buckets + (bucket & (buckets - 1))] == bucket
        assert checked > 100

    def test_levels_join_as_the_history_outgrows_the_finer_ones(self):
        assert pyramid_levels_for_span(0, 8192) == 1
        width0 = 1 << PYRAMID_LEVEL0_SHIFT
        assert pyramid_levels_for_span(8191 * width0, 8192) == 1
        assert pyramid_levels_for_span(8191 * width0 + 1, 8192) == 2
        # 10 minutes: levels 0-4 (level 3 covers 9.2 min)
        assert pyramid_levels_for_span(600 * 10**9, 8192) == 5


class TestFoldOrder:
    def _assert_same(self, a, b):
        assert a.n_levels == b.n_levels
        rows = a.n_levels * a.buckets  # past them: scratch rows, whatever the last fold left there
        for name in ("ids", "counts", "t_first", "t_last", "mn", "mx", "first", "last", "min_first"):
            np.testing.assert_array_equal(getattr(a, name)[:rows], getattr(b, name)[:rows], err_msg=name)
        for name in ("level_max", "bounds"):
            np.testing.assert_array_equal(getattr(a, name), getattr(b, name), err_msg=name)

    @pytest.mark.parametrize("buckets", [64, 512])
    def test_append_backfill_and_mixed_order_give_identical_buckets(self, buckets):
        times, values = _samples(20_000, seed=2)
        rng = np.random.default_rng(5)
        appended = _fold_in_chunks(times, values, lambda n: range(n), buckets, chunk=700)
        backfilled = _fold_in_chunks(times, values, lambda n: range(n - 1, -1, -1), buckets, chunk=700)
        mixed = _fold_in_chunks(times, values, lambda n: rng.permutation(n), buckets, chunk=700)
        self._assert_same(appended, backfilled)
        self._assert_same(appended, mixed)

    def test_one_sample_per_fold_equals_one_big_fold(self):
        times, values = _samples(3_000, seed=3, mean_gap_ns=50_000)
        whole = _fold_in_chunks(times, values, lambda n: range(n), 4096, chunk=3000)
        single = _fold_in_chunks(times, values, lambda n: range(n), 4096, chunk=1)
        self._assert_same(whole, single)


def _group_stats(x, y, bin_ns, t_lo, t_hi):
    """(bin -> (first, min, max, last)) of drawn points, by the bin their time falls in; points
    outside [t_lo, t_hi) (the edge neighbours) left out."""
    ns = np.rint(x * 1e9).astype(np.int64)
    out = {}
    for t, v in zip(ns, y):
        if t < t_lo or t >= t_hi:
            continue
        key = t // bin_ns
        if key not in out:
            out[key] = [v, v, v, v]
        else:
            g = out[key]
            g[1] = min(g[1], v)
            g[2] = max(g[2], v)
            g[3] = v
    return out


class TestRenderMatchesRawDownsample:
    @pytest.mark.parametrize("shift", [PYRAMID_LEVEL0_SHIFT, PYRAMID_LEVEL0_SHIFT + 1, PYRAMID_LEVEL0_SHIFT + 2, 23])
    def test_power_of_two_bins_hold_the_same_first_min_max_last(self, shift):
        """Rendering from the pyramid equals nb_minmax_downsample_inplace over the same samples
        at the same power-of-two bins: per bin the same first, min, max and last value."""
        times, values = _samples(40_000, seed=4, mean_gap_ns=60_000)
        pyr = _fold_in_chunks(times, values, lambda n: range(n), 8192, chunk=5000)
        bin_ns = 1 << shift
        num_px = 400
        t_lo = ((int(times[5000]) >> shift) + 1) << shift
        t_hi = t_lo + num_px * bin_ns
        assert t_hi < times[-1]

        sel = np.nonzero((times >= t_lo) & (times < t_hi))[0]
        assert sel.size > 4 * num_px  # the raw kernel's copy-through path would not bin
        raw_x = np.zeros(100_000)
        raw_y = np.zeros(100_000)
        x_s = times / 1e9
        y_2d = np.asfortranarray(values)
        for col in range(values.shape[1]):
            n_raw, raw_min, raw_max = nb_minmax_downsample_inplace(
                x_s, times, y_2d, col, int(sel[0]), int(sel.size), raw_x, raw_y, num_px, num_px * bin_ns
            )
            out_x = np.zeros(20_000)
            out_y = np.zeros(20_000)
            n_pyr, pyr_min, pyr_max = nb_pyramid_render(pyr, col, out_x, out_y, t_lo, t_hi - 1, num_px, 0, False)

            raw = _group_stats(raw_x[:n_raw], raw_y[:n_raw], bin_ns, t_lo, t_hi)
            drawn = _group_stats(out_x[:n_pyr], out_y[:n_pyr], bin_ns, t_lo, t_hi)
            assert raw.keys() == drawn.keys()
            for key in raw:
                assert raw[key] == drawn[key], key
            assert pyr_min <= raw_min and pyr_max >= raw_max  # plus the edge neighbours

    def test_a_view_older_than_the_finest_ring_is_drawn_from_the_next_level(self):
        """With 64 buckets per level, level 0 holds only the last ~67 ms: an older view draws
        level-1 buckets, which still equal the raw samples' reduction at that width."""
        buckets = 64
        times, values = _samples(20_000, seed=6, mean_gap_ns=20_000)
        pyr = _fold_in_chunks(times, values, lambda n: range(n), buckets, chunk=2000)
        assert pyr.n_levels >= 3
        level0_from = (int(pyr.level_max[0]) - buckets + 1) << PYRAMID_LEVEL0_SHIFT
        bin_ns = 1 << PYRAMID_LEVEL0_SHIFT
        # Inside level 1's ring (~268 ms), older than level 0's
        t_lo = ((int(times[-1]) - 200_000_000) >> 22) << 22
        t_hi = t_lo + (1 << 24)
        assert t_hi < level0_from
        out_x = np.zeros(20_000)
        out_y = np.zeros(20_000)
        n, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, t_lo, t_hi - 1, (t_hi - t_lo) // bin_ns, 0, False)
        assert n > 0
        drawn = _group_stats(out_x[:n], out_y[:n], 1 << 22, t_lo, t_hi)
        assert drawn
        for key, (first, mn, mx, last) in drawn.items():
            exp = _brute_bucket(times, values, key << 22, (key + 1) << 22, 0)
            assert (first, mn, mx, last) == (exp["first"], exp["min"], exp["max"], exp["last"])


class TestRenderEdges:
    def _pyr(self, times, values, buckets=8192):
        return _fold_in_chunks(
            np.asarray(times, dtype=np.int64), np.asarray(values, dtype=np.float64), lambda n: range(n), buckets
        )

    def test_a_step_series_holds_its_value_across_the_view_and_between_bins(self):
        sec = 1_000_000_000
        times = [BASE_NS, BASE_NS + 10 * sec, BASE_NS + 20 * sec]
        values = [[1.0], [5.0], [2.0]]
        pyr = self._pyr(times, values)
        out_x = np.zeros(1000)
        out_y = np.zeros(1000)
        t_lo, t_hi = BASE_NS + 5 * sec, BASE_NS + 15 * sec
        n, y_min, y_max = nb_pyramid_render(pyr, 0, out_x, out_y, t_lo, t_hi, 100, 0, True)
        pts = list(zip(np.rint(out_x[:n] * 1e9).astype(np.int64).tolist(), out_y[:n].tolist()))
        # Enters at the left edge with the value held from before, steps at 10 s, holds to the right
        assert pts[0] == (t_lo, 1.0)
        assert (BASE_NS + 10 * sec, 1.0) in pts and (BASE_NS + 10 * sec, 5.0) in pts
        assert pts[-1] == (t_hi, 5.0)
        assert (y_min, y_max) == (1.0, 5.0)

    def test_a_line_reaches_the_samples_outside_the_view(self):
        sec = 1_000_000_000
        times = [BASE_NS, BASE_NS + 10 * sec, BASE_NS + 20 * sec]
        pyr = self._pyr(times, [[1.0], [5.0], [2.0]])
        out_x = np.zeros(1000)
        out_y = np.zeros(1000)
        n, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, BASE_NS + 5 * sec, BASE_NS + 15 * sec, 100, 0, False)
        pts = list(zip(np.rint(out_x[:n] * 1e9).astype(np.int64).tolist(), out_y[:n].tolist()))
        assert pts == [(BASE_NS, 1.0), (BASE_NS + 10 * sec, 5.0), (BASE_NS + 20 * sec, 2.0)]

    def test_an_empty_view_between_samples_still_draws_the_line_across(self):
        sec = 1_000_000_000
        pyr = self._pyr([BASE_NS, BASE_NS + 60 * sec], [[1.0], [3.0]])
        out_x = np.zeros(1000)
        out_y = np.zeros(1000)
        n, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, BASE_NS + 20 * sec, BASE_NS + 30 * sec, 100, 0, True)
        assert out_y[:n].tolist() == [1.0, 1.0]
        n, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, BASE_NS + 20 * sec, BASE_NS + 30 * sec, 100, 0, False)
        assert out_y[:n].tolist() == [1.0, 3.0]

    def test_a_floor_drops_every_bucket_with_older_rows_including_the_one_it_splits(self):
        width = 1 << PYRAMID_LEVEL0_SHIFT
        start = (BASE_NS >> PYRAMID_LEVEL0_SHIFT) << PYRAMID_LEVEL0_SHIFT
        # Bucket 0: rows at +0 and +half; bucket 1: one row; the floor falls inside bucket 0
        times = [start, start + width // 2, start + width + 10, start + 2 * width + 10]
        pyr = self._pyr(times, [[9.0], [8.0], [1.0], [2.0]])
        out_x = np.zeros(1000)
        out_y = np.zeros(1000)
        floor = start + width // 4
        n, y_min, y_max = nb_pyramid_render(pyr, 0, out_x, out_y, start, start + 3 * width, 3, floor, False)
        assert out_y[:n].tolist() == [1.0, 2.0]
        assert (y_min, y_max) == (1.0, 2.0)

    def test_a_view_wider_than_the_history_draws_it_whole(self):
        times, values = _samples(5_000, seed=8)
        pyr = self._pyr(times, values[:, :1])
        out_x = np.zeros(10_000)
        out_y = np.zeros(10_000)
        day = 86_400 * 10**9
        n, y_min, y_max = nb_pyramid_render(
            pyr, 0, out_x, out_y, int(times[0]) - day, int(times[-1]) + day, 2000, 0, False
        )
        assert n > 0
        assert out_x[0] * 1e9 == pytest.approx(times[0], abs=1)
        assert out_x[n - 1] * 1e9 == pytest.approx(times[-1], abs=1)
        assert (y_min, y_max) == (values[:, 0].min(), values[:, 0].max())

    def test_the_output_arrays_bound_the_bins(self):
        times, values = _samples(50_000, seed=9, mean_gap_ns=20_000)
        pyr = self._pyr(times, values[:, :1])
        out_x = np.zeros(100)
        out_y = np.zeros(100)
        n, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, int(times[0]), int(times[-1]), 5000, 0, False)
        assert 0 < n <= 100

    def test_reset_empties_and_covered_from_follows_the_oldest_sample(self):
        times, values = _samples(1_000, seed=10)
        pyr = self._pyr(times, values)
        assert pyramid_covered_from_ns(pyr) == times[0]
        reset_pyramid(pyr)
        assert pyramid_covered_from_ns(pyr) == 0
        out_x = np.zeros(100)
        out_y = np.zeros(100)
        assert nb_pyramid_render(pyr, 0, out_x, out_y, int(times[0]), int(times[-1]), 50, 0, False)[0] == 0

    def test_covered_from_moves_up_once_the_coarsest_ring_is_outgrown(self):
        """At the level cap the coarsest ring wraps too; what it no longer holds is not covered."""
        times = np.array([BASE_NS + k * (1 << 30) for k in range(200)], dtype=np.int64)
        pyr = allocate_pyramid(1, 1, 16)
        pyr = grow_pyramid(pyr, 2)
        nb_pyramid_fold(pyr, times, np.ones((200, 1)))
        covered = pyramid_covered_from_ns(pyr)
        assert covered > times[0]
        top_width = 1 << (PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT)
        assert covered == (int(pyr.level_max[1]) - 16 + 1) * top_width


class TestRenderLevelHelpers:
    """The Python twins a plot uses to tell whether the pyramid draws a view at its own level."""

    def test_exact_from_matches_the_kernels_segment_start_at_every_level(self):
        times, values = _samples(20_000, seed=3, mean_gap_ns=400_000)
        pyr = _fold_in_chunks(times, values, lambda n: range(n), buckets=64)
        assert pyr.n_levels >= 4
        for level in range(pyr.n_levels):
            assert pyramid_exact_from_ns(pyr, level) == nb_pyramid_segment_start(pyr, level)

    def test_each_levels_exact_part_reaches_at_least_c_minus_4_buckets_back_from_the_newest_row(self):
        """What keeps a view at the live end on its own level (ModuleHistory.pyramid_resolves):
        the exact part starts on the next level's bucket edge, at most 3 of its own buckets late,
        wherever the newest row falls."""
        buckets = 64
        times = BASE_NS + np.cumsum(np.random.default_rng(5).integers(100_000, 3_000_000, 40_000))
        values = np.zeros((times.size, 1))
        pyr = allocate_pyramid(1, 1, buckets)
        seen = set()
        for s in range(0, times.size, 97):
            t = times[s : s + 97]
            levels = pyramid_levels_for_span(int(t[-1]) - int(times[0]), buckets)
            if levels > pyr.n_levels:
                pyr = grow_pyramid(pyr, levels)
            nb_pyramid_fold(pyr, t, values[s : s + 97])
            for level in range(pyr.n_levels - 1):
                width = 1 << (PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level)
                reach = int(t[-1]) - pyramid_exact_from_ns(pyr, level)
                assert reach >= (buckets - 4) * width
                seen.add(reach // width)
        assert pyr.n_levels >= 4
        assert min(seen) == buckets - 4  # the bound is reached, not loose

    @pytest.mark.parametrize(
        ("span_ns", "num_px", "level"),
        [
            (1000 << PYRAMID_LEVEL0_SHIFT, 1000, 0),  # exactly a finest bucket per pixel
            (1000 << PYRAMID_LEVEL0_SHIFT, 2000, 0),  # finer than the finest level
            ((1000 << PYRAMID_LEVEL0_SHIFT) + 1, 1000, 0),  # a bin of 2x level 0: still level 0
            (4000 << PYRAMID_LEVEL0_SHIFT, 1000, 1),
            (60_000_000_000, 3840, 2),  # a 60 s view on a 4K plot: 16.8 ms bins
        ],
    )
    def test_render_level_is_the_finest_level_whose_buckets_fit_a_render_bin(self, span_ns, num_px, level):
        assert pyramid_render_level(span_ns, num_px) == level

    def test_a_view_older_than_the_next_levels_reach_is_drawn_from_much_coarser_buckets(self):
        # Rows every 1 ms; 64 buckets per level, so each level is exact only for its newest 64
        n = 200_000
        times = BASE_NS + np.arange(n, dtype=np.int64) * 1_000_000
        values = np.sin(np.arange(n) / 50.0).reshape(-1, 1)
        pyr = _fold_in_chunks(times, values, lambda k: range(k), buckets=64, chunk=10_000)
        newest = int(times[-1])
        span, px = 100 << PYRAMID_LEVEL0_SHIFT, 100  # one finest bucket per pixel: level 0
        assert pyramid_render_level(span, px) == 0
        out_x = np.zeros(4096)
        out_y = np.zeros(4096)
        recent_from = pyramid_exact_from_ns(pyr, 1)
        assert newest - span >= recent_from  # within level 1's reach
        recent, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, newest - span, newest, px, 0, False)
        old_hi = recent_from - 10 * span
        old, _, _ = nb_pyramid_render(pyr, 0, out_x, out_y, old_hi - span, old_hi, px, 0, False)
        assert old * 4 < recent
