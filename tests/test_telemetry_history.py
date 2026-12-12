# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryHistoryStore (core/telemetry_history.py, wiki:plans/plot-history-pyramid.md phases 1-5):
the shared per-module raw ring and min/max pyramid, their worker pass, the lock between the worker
and a plot's render, and the whole chain from a real source to a drawn plot."""

import contextlib
import json
import threading
import time

import numpy as np
import pytest

import blinkview.core.telemetry_history as history_module
from blinkview.core import dtypes
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.playback_clock import PlaybackMode
from blinkview.core.task_manager import TaskManager
from blinkview.core.telemetry_history import PYRAMID_MIN_NS_PER_PIXEL, ModuleHistory, TelemetryHistoryStore
from blinkview.core.types.log_batch import TelemetryBatch
from blinkview.core.types.telemetry import TelemetryBufferBundle
from blinkview.ops.telemetry import PLOT_INTERPOLATION_MODE_LINEAR, nb_slice_and_downsample
from blinkview.ops.telemetry_pyramid import (
    PYRAMID_EMPTY_ID,
    PYRAMID_MAX_LEVELS,
    pyramid_exact_from_ns,
    pyramid_level_width_ns,
    pyramid_render_level,
    pyramid_view_level,
)
from tests.fakes.real_registry import make_real_gui_context, make_real_registry

BASE_NS = 1_700_000_000_000_000_000
SPACING_NS = 1_000


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "telemetry_history_test")
    yield reg
    reg.stop()


@pytest.fixture
def module(registry):
    device = registry.id_registry.get_device("board")
    return device.get_module("cells")


def _push(registry, module, first, count, channels=2, message=None, spacing_ns=SPACING_NS):
    """Rows `first`..`first + count - 1`: row k at BASE_NS + k * spacing_ns, every channel = k."""
    device = registry.id_registry.get_device("board")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, max(4096, count * 16 * channels), has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for k in range(first, first + count):
            ts = BASE_NS + k * spacing_ns
            text = message if message is not None else " ".join([f"{float(k)}"] * channels)
            src.insert_any(ts, ts, text.encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)


def _store(registry, max_points=50_000, generation=None, pyramid_buckets=8192, now_fn=None):
    kwargs = {"now_fn": now_fn} if now_fn is not None else {}
    return TelemetryHistoryStore(
        registry.central.log_pool,
        registry.system_ctx.array_pool,
        max_points=max_points,
        generation_fn=(lambda: generation[0]) if generation is not None else (lambda: 0),
        pyramid_buckets=pyramid_buckets,
        **kwargs,
    )


def _render_whole(history, col=0, num_px=800, floor_ns=0, discrete=False):
    out_x = np.zeros(10_000)
    out_y = np.zeros(10_000)
    with history.lock:
        lo = max(history.covered_from_ns(), floor_ns)
        n, y_min, y_max = history.render(col, out_x, out_y, lo, history.newest_ns(), num_px, floor_ns, discrete)
    return out_x[:n].copy(), out_y[:n].copy(), y_min, y_max


def _rows(history, floor_ns=0):
    with history.lock:
        b = history.bundle(floor_ns)
        end = b.data_start + b.data_size
        return b.x_data_int64[b.data_start : end].copy(), b.y_data[b.data_start : end, :].copy()


class TestAcquireRelease:
    def test_one_entry_per_module_shared_by_every_holder(self, registry, module):
        store = _store(registry)
        first = store.acquire(module.id)
        assert store.acquire(module.id) is first
        assert store.held_module_ids() == [module.id]

    def test_the_last_release_drops_the_history(self, registry, module):
        store = _store(registry)
        first = store.acquire(module.id)
        store.acquire(module.id)
        store.release(first)
        assert store.held_module_ids() == [module.id]
        store.release(first)
        assert store.held_module_ids() == []
        assert store.acquire(module.id) is not first

    def test_a_release_too_many_is_ignored(self, registry, module):
        store = _store(registry)
        history = store.acquire(module.id)
        store.release(history)
        store.release(history)
        again = store.acquire(module.id)
        store.release(history)  # the dropped entry: must not release the new one
        assert store.held_module_ids() == [module.id]
        assert again.ref_count == 1


class TestPoll:
    def test_discovers_the_channels_and_fills_the_ring(self, registry, module):
        _push(registry, module, 0, 10)
        store = _store(registry)
        history = store.acquire(module.id)
        assert history.num_channels == 0

        store.poll()

        assert history.num_channels == 2
        times, values = _rows(history)
        assert times.tolist() == [BASE_NS + k * SPACING_NS for k in range(10)]
        assert values[:, 0].tolist() == [float(k) for k in range(10)]
        assert values[:, 1].tolist() == [float(k) for k in range(10)]
        assert history.version > 0

    def test_new_rows_are_appended_and_bump_the_version(self, registry, module):
        _push(registry, module, 0, 5)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        version = history.version

        store.poll()
        assert history.version == version  # nothing new: no fold

        _push(registry, module, 5, 3)
        store.poll()
        assert history.version > version
        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(8)]

    def test_rows_of_other_modules_are_not_folded(self, registry, module):
        other = registry.id_registry.get_device("board").get_module("other")
        _push(registry, module, 0, 4)
        _push(registry, other, 100, 4)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        assert _rows(history)[1][:, 0].tolist() == [0.0, 1.0, 2.0, 3.0]

    def test_the_ring_keeps_the_newest_max_points(self, registry, module):
        store = _store(registry, max_points=8)
        history = store.acquire(module.id)
        _push(registry, module, 0, 5)
        store.poll()
        for first in (5, 10, 15):  # wraps the ring several times, in pieces
            _push(registry, module, first, 5)
            store.poll()
        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(12, 20)]
        assert history.newest_ns() == BASE_NS + 19 * SPACING_NS

    def test_a_module_without_numeric_rows_has_no_channels_and_is_retried_later(self, registry, module, monkeypatch):
        _push(registry, module, 0, 3, message="hello")
        store = _store(registry)
        history = store.acquire(module.id)
        calls = []
        real_anchor = history_module.get_telemetry_anchor

        def counting_anchor(*args, **kwargs):
            calls.append(1)
            return real_anchor(*args, **kwargs)

        monkeypatch.setattr(history_module, "get_telemetry_anchor", counting_anchor)
        store.poll()
        store.poll()
        assert history.num_channels == 0
        assert len(calls) == 1  # the second pass is inside the retry interval

        history.next_discovery_ns = 0
        _push(registry, module, 3, 2)
        store.poll()
        assert history.num_channels == 2

    def test_a_backlog_is_folded_in_chunks_with_the_same_result(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000)
        whole = _store(registry, max_points=600)
        whole_history = whole.acquire(module.id)
        whole.poll()

        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 64)
        chunked = _store(registry, max_points=600)
        chunked_history = chunked.acquire(module.id)
        chunked.poll()

        assert chunked_history.version > whole_history.version  # one fold per chunk
        for a, b in zip(_rows(whole_history), _rows(chunked_history)):
            np.testing.assert_array_equal(a, b)
        assert _rows(chunked_history)[1][:, 0].tolist() == [float(k) for k in range(400, 1000)]

    def test_a_fetch_error_is_logged_once_and_the_pass_goes_on(self, registry, module, monkeypatch):
        other = registry.id_registry.get_device("board").get_module("other")
        _push(registry, module, 0, 3)
        _push(registry, other, 0, 3)
        logged = []

        class Logger:
            def exception(self, fmt, *args, exc=None):
                logged.append(exc)

        store = _store(registry)
        store.logger = Logger()
        broken = store.acquire(module.id)
        fine = store.acquire(other.id)
        real_feed = store._feed

        def feed(entry, latest_seq, now_ns):
            if entry is broken:
                raise RuntimeError("boom")
            return real_feed(entry, latest_seq, now_ns)

        monkeypatch.setattr(store, "_feed", feed)
        store.poll()
        store.poll()

        assert len(logged) == 1
        assert fine.num_channels == 2


class TestSessionRotation:
    def test_a_new_generation_empties_the_ring_and_refills_it_from_the_new_session(self, registry, module):
        generation = [0]
        _push(registry, module, 0, 5)
        store = _store(registry, generation=generation)
        history = store.acquire(module.id)
        store.poll()
        assert history.generation == 0

        registry.central.rotate_session()
        _push(registry, module, 50, 2)
        generation[0] = 1
        store.poll()

        assert history.generation == 1
        assert _rows(history)[1][:, 0].tolist() == [50.0, 51.0]


class TestBundleFloor:
    def test_a_floor_skips_the_older_rows(self, registry, module):
        _push(registry, module, 0, 10)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        times, values = _rows(history, floor_ns=BASE_NS + 6 * SPACING_NS)
        assert values[:, 0].tolist() == [6.0, 7.0, 8.0, 9.0]
        assert _rows(history, floor_ns=BASE_NS + 10 * SPACING_NS)[0].size == 0


MS = 1_000_000


class TestPyramid:
    def test_the_pyramid_keeps_what_the_ring_has_dropped(self, registry, module):
        store = _store(registry, max_points=500)
        history = store.acquire(module.id)
        for first in range(0, 3000, 500):
            _push(registry, module, first, 500, spacing_ns=MS)
            store.poll()

        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(2500, 3000)]
        with history.lock:
            assert history.covered_from_ns() == BASE_NS
            assert history.ring_oldest_ns() == BASE_NS + 2500 * MS
        x, y, y_min, y_max = _render_whole(history)
        assert x[0] * 1e9 == pytest.approx(BASE_NS, abs=1_000)
        assert (y_min, y_max) == (0.0, 2999.0)
        assert y[0] == 0.0 and y[-1] == 2999.0
        assert np.all(np.diff(y) >= 0)
        assert history.gaps == ()

    def test_levels_join_as_the_history_grows(self, registry, module):
        store = _store(registry, pyramid_buckets=16)
        history = store.acquire(module.id)
        _push(registry, module, 0, 5, spacing_ns=MS)
        store.poll()
        assert history.pyramid.n_levels == 1
        _push(registry, module, 5, 95, spacing_ns=MS)  # 99 ms: past 16 buckets of levels 0 and 1
        store.poll()
        assert history.pyramid.n_levels == 3
        _, y, y_min, y_max = _render_whole(history, num_px=50)
        assert (y_min, y_max) == (0.0, 99.0)
        assert y[0] == 0.0 and y[-1] == 99.0

    def test_a_pass_that_fell_behind_records_the_rows_it_skipped_as_a_gap(self, registry, module):
        store = _store(registry, max_points=100)
        store.backfill_budget_s = 0  # TestBackfill fills it
        history = store.acquire(module.id)
        _push(registry, module, 0, 10, spacing_ns=MS)
        store.poll()
        _push(registry, module, 10, 500, spacing_ns=MS)
        store.poll()
        # The fetch got the newest 101 rows: 409..509
        assert history.gaps == ((BASE_NS + 9 * MS + 1, BASE_NS + 409 * MS),)
        assert history.loading
        with history.lock:
            assert history.covered_from_ns() == BASE_NS

    def test_a_new_session_empties_the_pyramid(self, registry, module):
        generation = [0]
        store = _store(registry, generation=generation)
        history = store.acquire(module.id)
        _push(registry, module, 0, 50, spacing_ns=MS)
        store.poll()
        registry.central.rotate_session()
        _push(registry, module, 100, 3, spacing_ns=MS)
        generation[0] = 1
        store.poll()
        with history.lock:
            assert history.covered_from_ns() == BASE_NS + 100 * MS
        _, y, _, _ = _render_whole(history, num_px=2)
        assert set(y.tolist()) <= {100.0, 101.0, 102.0}

    def test_a_clear_floor_hides_the_bucket_it_splits_and_everything_before(self, registry, module):
        store = _store(registry)
        history = store.acquire(module.id)
        _push(registry, module, 0, 400, spacing_ns=MS // 4)  # ~4 rows per finest bucket
        store.poll()
        floor = BASE_NS + 201 * (MS // 4)
        _, y, y_min, _ = _render_whole(history, num_px=50, floor_ns=floor)
        # The first bucket shown starts at or after the floor: no row before it, maybe a few after
        assert y_min >= 201.0
        assert y_min <= 201.0 + 4 * 2


class TestPyramidResolves:
    """ModuleHistory.pyramid_resolves: the shared pyramid draws a view only from buckets of its
    own render level; older views go to a window or a fold window (the plotter's _pick_source)."""

    BUCKETS = 64

    @pytest.fixture
    def store(self, registry):
        store = _store(registry, max_points=100, pyramid_buckets=self.BUCKETS)
        store.backfill_budget_s = 60.0
        return store

    @pytest.fixture
    def history(self, registry, module, store):
        # 3 s of rows 1 ms apart: level k is exact for its newest 64 buckets of 4^k x 1.05 ms
        history = store.acquire(module.id)
        _push(registry, module, 0, 3000, channels=1, spacing_ns=MS)
        store.poll()
        _backfill_to_the_end(store, history)
        return history

    @staticmethod
    def _resolves(history, t_min, t_max, num_px):
        with history.lock:
            return history.pyramid_resolves(t_min, t_max, num_px, history.covered_from_ns())

    def test_a_view_one_ns_older_than_its_levels_reach_is_not_resolved_though_the_next_level_holds_it(self, history):
        px = 16
        span = px * pyramid_level_width_ns(1)  # a level-1 bucket per pixel
        assert pyramid_render_level(span, px) == 1
        with history.lock:
            pyramid = history.pyramid
            assert pyramid.n_levels >= 4
            edge = pyramid_exact_from_ns(pyramid, 1)
            assert history.own_level_from_ns(span, px) == edge
            assert edge - 1 >= pyramid_exact_from_ns(pyramid, 2)  # the old rule took it
        assert self._resolves(history, edge, edge + span, px)
        assert not self._resolves(history, edge - 1, edge - 1 + span, px)

    @pytest.mark.parametrize("bin_share", [0.6, 1.0, 1.5, 2.0])
    @pytest.mark.parametrize("px", [4, 16, 30])
    def test_a_view_at_the_live_end_is_resolved_at_its_own_level_as_rows_arrive(
        self, registry, module, store, history, px, bin_share
    ):
        """Up to (C - 4) / 2 pixels, whatever the bin's rounding (a bin of 1 or 2 buckets of its
        level) and wherever the level's ring edge has stepped to (it moves a coarser bucket at a
        time)."""
        for step in range(12):
            with history.lock:
                newest = history.newest_ns()
                n_levels = history.pyramid.n_levels
            for level in range(n_levels - 1):
                span = int(px * pyramid_level_width_ns(level) * bin_share)
                if span < PYRAMID_MIN_NS_PER_PIXEL * px:
                    continue
                for t_max in (newest, newest + 1, newest + span // 10):
                    with history.lock:
                        assert t_max - span >= history.own_level_from_ns(span, px)
                    assert self._resolves(history, t_max - span, t_max, px)
            _push(registry, module, 3000 + step * 37, 37, channels=1, spacing_ns=MS)
            store.poll()

    def test_a_plot_wider_than_half_a_level_takes_the_next_level_only_at_the_live_end(self, history):
        px = self.BUCKETS  # 2 level-1 buckets per pixel: wider than level 1 holds
        span = 2 * px * pyramid_level_width_ns(1)
        assert pyramid_render_level(span, px) == 1
        with history.lock:
            newest = history.newest_ns()
            assert newest - span < history.own_level_from_ns(span, px)
        assert self._resolves(history, newest - span, newest, px)
        assert not self._resolves(history, newest - 1 - span, newest - 1, px)

    def test_a_still_view_flips_off_the_pyramid_once_as_its_level_moves_on(self, registry, module, store, history):
        px = 16
        span = px * pyramid_level_width_ns(1)
        with history.lock:
            t_min = history.own_level_from_ns(span, px) + 3 * MS
        seen = []
        for step in range(60):
            seen.append(self._resolves(history, t_min, t_min + span, px))
            _push(registry, module, 3000 + step * 5, 5, channels=1, spacing_ns=MS)
            store.poll()
        assert seen[0] and not seen[-1]
        assert sum(a != b for a, b in zip(seen, seen[1:])) == 1


_PYRAMID_ROWS = ("ids", "counts", "t_first", "t_last", "mn", "mx", "first", "last", "min_first")


def _assert_same_pyramid(a, b):
    """Bucket for bucket, as tests/test_telemetry_pyramid.py's TestFoldOrder compares them."""
    assert a.n_levels == b.n_levels
    rows = a.n_levels * a.buckets  # past them: scratch rows, whatever the last fold left there
    for name in _PYRAMID_ROWS:
        np.testing.assert_array_equal(getattr(a, name)[:rows], getattr(b, name)[:rows], err_msg=name)
    for name in ("level_max", "bounds"):
        np.testing.assert_array_equal(getattr(a, name), getattr(b, name), err_msg=name)


def _in_order_reference(total, spacing_ns=MS, pyramid_buckets=8192, channels=2, chunk=97):
    """The pyramid of rows 0..total-1 as _push writes them, appended in time order."""
    reference = ModuleHistory(0, 50_000, 0, pyramid_buckets)
    reference.allocate(channels)
    for first in range(0, total, chunk):
        k = np.arange(first, min(first + chunk, total), dtype=np.int64)
        times = BASE_NS + k * spacing_ns
        values = np.repeat(k.astype(np.float64)[:, None], channels, axis=1)
        reference.fold(TelemetryBatch(times / 1e9, times, values, SEQ_NONE))
    return reference


def _backfill_to_the_end(store, history, max_polls=1000):
    for _ in range(max_polls):
        if not history.loading:
            return
        store.poll()
    raise AssertionError("the backfill never finished")


class TestBackfill:
    def test_a_module_acquired_late_loads_its_history_newest_first_back_to_the_start(
        self, registry, module, monkeypatch
    ):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 700)
        _push(registry, module, 0, 5000, spacing_ns=MS)
        reference = _in_order_reference(5000, pyramid_buckets=16)

        store = _store(registry, max_points=500, pyramid_buckets=16)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id)
        store.poll()
        # The first fetch: the newest 501 rows; one backfill fetch: the 700 before them
        assert history.loading
        with history.lock:
            assert history.pyramid.bounds[0] == BASE_NS + (5000 - 501 - 700) * MS
        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(4500, 5000)]

        covered = []
        while history.loading:
            with history.lock:
                covered.append(int(history.pyramid.bounds[0]))
            store.poll()
        with history.lock:
            covered.append(int(history.pyramid.bounds[0]))
        assert covered == sorted(covered, reverse=True) and len(set(covered)) == len(covered)
        assert covered[-1] == BASE_NS
        assert len(covered) == -(-(5000 - 501) // 700)  # one fetch a pass
        assert history.spare_pyramid is None and history.fills == []

        _assert_same_pyramid(history.pyramid, reference.pyramid)
        _, _, y_min, y_max = _render_whole(history, num_px=200)
        assert (y_min, y_max) == (0.0, 4999.0)

    def test_backfilled_buckets_equal_appended_ones_with_rows_interleaved(self, registry, module, monkeypatch):
        """New rows keep arriving between backfill fetches: the pyramid still ends up as if every
        row had been appended in order."""
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 333)
        total = 6000
        _push(registry, module, 0, 4000, spacing_ns=MS // 3)
        store = _store(registry, max_points=256, pyramid_buckets=64)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id)
        for first in range(4000, total, 100):
            store.poll()
            _push(registry, module, first, 100, spacing_ns=MS // 3)
        store.poll()
        _backfill_to_the_end(store, history)
        assert history.newest_ns() == BASE_NS + (total - 1) * (MS // 3)
        reference = _in_order_reference(total, spacing_ns=MS // 3, pyramid_buckets=64)

        _assert_same_pyramid(history.pyramid, reference.pyramid)
        assert history.gaps == ()

    def test_a_gap_a_pass_skipped_is_filled_and_then_dropped(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 150)
        store = _store(registry, max_points=100)
        store.backfill_budget_s = 0
        history = store.acquire(module.id)
        # The pass that fell behind: it sees rows 0..9, then 10..509 at once
        _push(registry, module, 0, 10, spacing_ns=MS)
        store.poll()
        _push(registry, module, 10, 500, spacing_ns=MS)
        store.poll()
        gap = (BASE_NS + 9 * MS + 1, BASE_NS + 409 * MS)
        assert history.gaps == (gap,)
        assert history.loading

        store.backfill_budget_s = history_module.BACKFILL_PASS_BUDGET_S
        store.backfill_max_fetches = 1
        version = history.history_version
        store.poll()
        # Filled newest first: what is left ends where the fetched rows begin
        assert history.gaps == ((gap[0], BASE_NS + (409 - 150) * MS),)
        assert history.history_version > version
        assert history.loading

        _backfill_to_the_end(store, history)
        assert history.gaps == ()
        _assert_same_pyramid(history.pyramid, _in_order_reference(510).pyramid)

    def test_a_new_session_mid_backfill_starts_over_without_the_old_rows(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 200)
        generation = [0]
        _push(registry, module, 0, 3000, spacing_ns=MS)
        store = _store(registry, max_points=500, generation=generation)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id)
        store.poll()
        store.poll()
        assert history.loading and history.fills

        registry.central.rotate_session()
        _push(registry, module, 10_000, 2000, spacing_ns=MS)
        generation[0] = 1
        store.poll()
        assert history.generation == 1
        _backfill_to_the_end(store, history)

        with history.lock:
            assert history.pyramid.bounds[0] == BASE_NS + 10_000 * MS
            assert history.covered_from_ns() == BASE_NS + 10_000 * MS
            assert int(history.pyramid.counts[: history.pyramid.buckets].sum()) == 2000
        _, y, y_min, y_max = _render_whole(history, num_px=100)
        assert (y_min, y_max) == (10_000.0, 11_999.0)

    def test_a_session_rotating_during_a_backfill_fetch_leaves_no_old_row(self, registry, module, monkeypatch):
        """The rotation lands between a backfill fetch's snapshot (old rows) and its fold: those
        rows reach the old session's pyramid only, which the next pass empties."""
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 200)
        generation = [0]
        _push(registry, module, 0, 3000, spacing_ns=MS)
        store = _store(registry, max_points=500, generation=generation)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id)
        store.poll()

        real_fetch = history_module.fetch_telemetry_before
        rotated = []

        @contextlib.contextmanager
        def rotating_fetch(*args, **kwargs):
            with real_fetch(*args, **kwargs) as result:
                if not rotated and args[7] == history_module.BACKFILL_FETCH_ROWS:
                    rotated.append(1)
                    registry.central.rotate_session()
                    _push(registry, module, 10_000, 1000, spacing_ns=MS)
                    generation[0] = 1
                yield result

        monkeypatch.setattr(history_module, "fetch_telemetry_before", rotating_fetch)
        store.poll()
        assert rotated
        assert history.generation == 0  # the plot draws none of it: not its session

        _backfill_to_the_end(store, history)
        assert history.generation == 1
        with history.lock:
            assert history.pyramid.bounds[0] == BASE_NS + 10_000 * MS
        _, _, y_min, y_max = _render_whole(history, num_px=100)
        assert (y_min, y_max) == (10_000.0, 10_999.0)

    def test_a_release_mid_backfill_stops_it_and_a_new_hold_loads_again(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)
        _push(registry, module, 0, 2000, spacing_ns=MS)
        store = _store(registry, max_points=200)
        history = store.acquire(module.id)

        real_fetch = history_module.fetch_telemetry_before
        backfill_fetches = []

        @contextlib.contextmanager
        def releasing_fetch(*args, **kwargs):
            if args[7] == history_module.BACKFILL_FETCH_ROWS:
                backfill_fetches.append(1)
                if len(backfill_fetches) == 2:
                    store.release(history)
            with real_fetch(*args, **kwargs) as result:
                yield result

        monkeypatch.setattr(history_module, "fetch_telemetry_before", releasing_fetch)
        store.poll()
        assert len(backfill_fetches) == 2  # the budget allowed all 18; the release ended it
        assert store.held_module_ids() == []
        store.poll()
        assert len(backfill_fetches) == 2

        monkeypatch.setattr(history_module, "fetch_telemetry_before", real_fetch)
        again = store.acquire(module.id)
        assert again is not history and again.loading
        _backfill_to_the_end(store, again)
        with again.lock:
            assert again.covered_from_ns() == BASE_NS
        assert _render_whole(again)[2:] == (0.0, 1999.0)

    def test_several_modules_each_get_backfilled(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)
        other = registry.id_registry.get_device("board").get_module("other")
        _push(registry, module, 0, 1000, spacing_ns=MS)
        _push(registry, other, 0, 1000, spacing_ns=MS)
        store = _store(registry, max_points=100)
        store.backfill_max_fetches = 1
        histories = [store.acquire(module.id), store.acquire(other.id)]
        store.poll()
        with histories[0].lock, histories[1].lock:
            # One fetch each in the same pass
            assert [int(h.pyramid.bounds[0]) for h in histories] == [BASE_NS + (1000 - 101 - 100) * MS] * 2
        for _ in range(100):
            store.poll()
        assert not any(h.loading for h in histories)
        for h in histories:
            with h.lock:
                assert h.covered_from_ns() == BASE_NS

    def test_a_sparse_module_among_many_rows_is_found_within_the_scan_budget(self, registry, module, monkeypatch):
        """Each backfill fetch examines a bounded number of pool rows, so a fetch for a module
        that is a small share of them returns before it has found a full chunk."""
        monkeypatch.setattr(history_module, "BACKFILL_SCAN_ROWS", 500)
        other = registry.id_registry.get_device("board").get_module("other")
        for first in range(0, 100):
            _push(registry, module, first, 1, spacing_ns=MS)
            _push(registry, other, first * 100, 100, spacing_ns=MS // 100)
        store = _store(registry, max_points=10)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id)
        store.poll()
        passes = 1
        while history.loading:
            store.poll()
            passes += 1
        # About 10 000 pool rows below the first fetch, 500 a fetch
        assert 15 <= passes <= 25
        assert _render_whole(history)[2:] == (0.0, 99.0)


class TestBackfillFromColdSegments:
    def test_a_history_held_mostly_in_cold_segments_is_backfilled_whole(self, tmp_path, monkeypatch):
        from blinkview.core.array_pool import NumpyArrayPool
        from blinkview.core.numpy_log import CircularLogPool

        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 1000)
        array_pool = NumpyArrayPool()
        log_pool = CircularLogPool(
            array_pool, max_pieces=2, cold_max_pieces=64, cold_storage_dir=str(tmp_path), final_buffer_bytes=64 * 1024
        )
        log_pool.segment_capacity = 2000
        log_pool._optimized = True
        log_pool.clear()
        module_id, other_id = 7, 8
        total = 20_000
        try:
            for first in range(0, total, 500):
                src = array_pool.create(
                    PooledLogBatch, 1000, 64 * 1024, has_levels=True, has_modules=True, has_devices=True
                )
                with src:
                    for k in range(first, first + 500):
                        ts = BASE_NS + k * MS
                        src.insert_any(ts, ts, f"{float(k)} {float(-k)}".encode(), level=0, module=module_id, device=0)
                        src.insert_any(ts, ts, b"noise 1 2 3", level=0, module=other_id, device=0)
                    log_pool.batch_append(src)
                time.sleep(0.005)  # lets the archiver's writer keep up
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                with log_pool._lock:
                    if not log_pool._archiving:
                        break
                time.sleep(0.02)
            with log_pool._lock:
                cold = len(log_pool.cold_segments)
                assert log_pool.cold_segments[0].first_sequence_id == 1
            assert cold >= 10

            store = TelemetryHistoryStore(log_pool, array_pool, max_points=500)
            history = store.acquire(module_id)
            store.poll()
            _backfill_to_the_end(store, history)
            with history.lock:
                pyr = history.pyramid
                assert history.covered_from_ns() == BASE_NS
                # Every row once: the coarsest level holds the whole history
                top = slice((pyr.n_levels - 1) * pyr.buckets, pyr.n_levels * pyr.buckets)
                held = pyr.ids[top] != PYRAMID_EMPTY_ID
                assert int(pyr.counts[top][held].sum()) == total
            x, y, y_min, y_max = _render_whole(history, num_px=400)
            assert (y_min, y_max) == (0.0, total - 1.0)
            _, _, y1_min, y1_max = _render_whole(history, col=1, num_px=400)
            assert (y1_min, y1_max) == (-(total - 1.0), 0.0)
        finally:
            log_pool.release_all()


SEC = 1_000_000_000
LEAD = history_module.POLL_LEAD_NS
# A store clock time on a whole second: every interval's multiples line up there
T0 = 1_000 * SEC


class _Clock:
    """The store's clock (now_fn), moved by hand."""

    def __init__(self, t=T0):
        self.t = t

    def __call__(self):
        return self.t


def _scheduled_pass(store):
    """One pass of the worker as start() runs it (only the modules due); seconds to the next."""
    with store._poll_lock:
        return store._poll_locked(due_only=True)


class TestScheduling:
    """Each module is fetched at the interval its fastest hold asked for, POLL_LEAD_NS before
    each multiple of it (where a plot at that rate redraws), more often when its row rate would
    bring more than half of max_points rows per fetch."""

    def test_each_module_is_fetched_when_due_and_only_then(self, registry, module):
        other = registry.id_registry.get_device("board").get_module("other")
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        slow = store.acquire(module.id, interval_ns=SEC)
        fast = store.acquire(other.id, interval_ns=100 * MS)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _push(registry, other, 0, 3, spacing_ns=MS)

        delay = _scheduled_pass(store)  # both new: fetched at once
        assert slow.size == 3 and fast.size == 3
        assert slow.next_due_ns == T0 + SEC - LEAD
        assert fast.next_due_ns == T0 + 100 * MS - LEAD
        assert delay == pytest.approx((100 * MS - LEAD) / 1e9)

        _push(registry, module, 3, 2, spacing_ns=MS)
        _push(registry, other, 3, 2, spacing_ns=MS)
        clock.t = T0 + 50 * MS
        delay = _scheduled_pass(store)  # nothing due: nothing fetched
        assert slow.size == 3 and fast.size == 3
        assert delay == pytest.approx((100 * MS - LEAD - 50 * MS) / 1e9)

        clock.t = fast.next_due_ns
        _scheduled_pass(store)
        assert fast.size == 5 and slow.size == 3
        assert fast.next_due_ns == T0 + 200 * MS - LEAD

        clock.t = T0 + SEC - LEAD + 3 * MS  # a late wake-up still serves the due time it missed
        _scheduled_pass(store)
        assert slow.size == 5
        assert slow.next_due_ns == T0 + 2 * SEC - LEAD
        assert fast.next_due_ns == T0 + SEC + 100 * MS - LEAD

    def test_a_pass_woken_a_little_early_fetches_and_moves_to_the_next_multiple(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        history = store.acquire(module.id, interval_ns=SEC)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        _push(registry, module, 3, 2, spacing_ns=MS)
        clock.t = T0 + SEC - LEAD - history_module.DUE_SLACK_NS // 2
        _scheduled_pass(store)
        assert history.size == 5
        assert history.next_due_ns == T0 + 2 * SEC - LEAD

    def test_a_pass_that_fell_far_behind_does_not_catch_up(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        history = store.acquire(module.id, interval_ns=100 * MS)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        clock.t = T0 + 730 * MS
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + 800 * MS - LEAD

    def test_the_fastest_hold_wins_and_the_next_fastest_takes_over_on_its_release(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        history = store.acquire(module.id, interval_ns=SEC)
        store.acquire(module.id, interval_ns=200 * MS)
        store.acquire(module.id, interval_ns=SEC)
        assert history.hold_intervals == {SEC: 2, 200 * MS: 1}
        assert store.poll_interval_ns(history) == 200 * MS
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + 200 * MS - LEAD

        store.release(history, 200 * MS)
        assert history.hold_intervals == {SEC: 2}
        assert store.poll_interval_ns(history) == SEC
        # Already planned at the faster rate: that fetch still comes, the next at the slower one
        clock.t = history.next_due_ns
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + SEC - LEAD

    def test_a_faster_hold_moves_the_planned_fetch_forward(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        history = store.acquire(module.id, interval_ns=SEC)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + SEC - LEAD

        clock.t = T0 + 130 * MS
        store.set_hold_interval(history, SEC, 100 * MS)
        assert history.hold_intervals == {100 * MS: 1}
        delay = _scheduled_pass(store)
        assert history.next_due_ns == T0 + 200 * MS - LEAD
        assert delay == pytest.approx((200 * MS - LEAD - 130 * MS) / 1e9)

        # Slower again: from the next fetch on
        store.set_hold_interval(history, 100 * MS, SEC)
        clock.t = history.next_due_ns
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + SEC - LEAD

    def test_a_faster_hold_wakes_the_sleeping_worker(self, registry, module):
        class Tasks:
            def __init__(self):
                self.woken = 0

            def run_self_scheduled(self, func, delay_s, fallback_s):
                return "task"

            def wake(self, task_id, delay_s=0.0):
                self.woken += 1

            def stop_periodic(self, task_id):
                pass

        tasks = Tasks()
        store = _store(registry, now_fn=_Clock())
        store.start(tasks)
        history = store.acquire(module.id, interval_ns=SEC)
        assert tasks.woken == 1  # a new module: discovery at once
        store.acquire(module.id, interval_ns=SEC)
        store.set_hold_interval(history, SEC, 2 * SEC)
        assert tasks.woken == 1  # not sooner than planned
        store.set_hold_interval(history, 2 * SEC, 100 * MS)
        assert tasks.woken == 2
        store.stop()

    def test_a_hidden_plots_slow_hold_and_a_shown_plots_fast_one(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        hidden = history_module.HIDDEN_HOLD_INTERVAL_NS
        history = store.acquire(module.id, interval_ns=hidden)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        assert store.poll_interval_ns(history) == hidden
        assert history.next_due_ns == T0 + hidden - LEAD

        store.acquire(module.id, interval_ns=50 * MS)  # the same module in a shown 20 Hz plot
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + 50 * MS - 50 * MS // 4  # the lead: a quarter at most
        store.release(history, 50 * MS)
        clock.t = history.next_due_ns
        _scheduled_pass(store)
        assert history.next_due_ns == T0 + hidden - LEAD

    def test_the_interval_never_falls_below_the_floor(self, registry, module):
        store = _store(registry, now_fn=_Clock())
        history = store.acquire(module.id, interval_ns=MS)
        assert store.poll_interval_ns(history) == history_module.MIN_POLL_INTERVAL_NS
        interval = 20 * MS
        store.acquire(module.id, interval_ns=interval)
        store.min_interval_ns = MS
        assert store.poll_interval_ns(history) == MS  # the 1 ms hold, the floor lowered
        store.release(history, MS)
        assert store._next_due_ns(history, T0) == T0 + interval - interval // 4

    def test_a_fast_module_is_fetched_before_half_of_max_points_rows_arrive(self, registry, module):
        """A 1 s hold on a 5 kHz module with max_points = 1000: one fetch a second would bring
        5000 rows and skip 4000 of them; the store fetches every 100 ms instead (still on the
        second's multiples), and no row is skipped."""
        clock = _Clock()
        store = _store(registry, max_points=1000, now_fn=clock)
        store.backfill_budget_s = 0  # a gap must not be hidden by a backfill
        history = store.acquire(module.id, interval_ns=SEC)
        step_ns, rows_per_step, spacing = 10 * MS, 50, 200_000  # 5000 rows/s
        k = 0
        _push(registry, module, k, rows_per_step, spacing_ns=spacing)
        k += rows_per_step
        next_pass = clock.t
        fetch_times = []
        version = history.version
        for _ in range(300):  # 3 s
            if clock.t >= next_pass:
                next_pass = clock.t + int(_scheduled_pass(store) * 1e9)
                if history.version != version:
                    fetch_times.append(clock.t)
                    version = history.version
            clock.t += step_ns
            _push(registry, module, k, rows_per_step, spacing_ns=spacing)
            k += rows_per_step

        assert history.gaps == () and history.fills == []
        assert history.newest_ns() >= BASE_NS + (k - rows_per_step * 11) * spacing
        assert store.poll_interval_ns(history) == 100 * MS
        steady = np.diff(fetch_times[2:])
        assert steady.min() >= 90 * MS and steady.max() <= 110 * MS
        assert {(t + LEAD) % (100 * MS) for t in fetch_times[2:]} <= {0, 5 * MS}
        _, _, y_min, y_max = _render_whole(history)
        assert (y_min, y_max) == (0.0, float((history.newest_ns() - BASE_NS) // spacing))

    def test_the_bound_eases_off_when_the_module_slows_down(self, registry, module):
        clock = _Clock()
        store = _store(registry, max_points=1000, now_fn=clock)
        history = store.acquire(module.id, interval_ns=SEC)
        history.row_rate = 5000.0
        assert store.poll_interval_ns(history) == 100 * MS
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        for _ in range(30):  # quiet fetches: the rate decays
            clock.t = history.next_due_ns
            _scheduled_pass(store)
        assert history.row_rate < 500
        assert store.poll_interval_ns(history) == SEC

    def test_the_last_release_leaves_the_worker_idle(self, registry, module):
        store = _store(registry, now_fn=_Clock())
        history = store.acquire(module.id, interval_ns=100 * MS)
        _push(registry, module, 0, 3, spacing_ns=MS)
        _scheduled_pass(store)
        store.release(history, 100 * MS)
        assert store.held_module_ids() == []
        assert _scheduled_pass(store) == pytest.approx(history_module.IDLE_INTERVAL_S)

    def test_a_release_with_an_unknown_interval_drops_the_slowest_hold(self, registry, module):
        store = _store(registry, now_fn=_Clock())
        history = store.acquire(module.id, interval_ns=SEC)
        store.acquire(module.id, interval_ns=100 * MS)
        store.release(history, 7)
        assert history.hold_intervals == {100 * MS: 1}
        assert history.ref_count == 1

    def test_a_module_still_being_discovered_is_retried_at_the_discovery_interval(self, registry, module):
        clock = _Clock()
        store = _store(registry, now_fn=clock)
        history = store.acquire(module.id, interval_ns=50 * MS)
        _push(registry, module, 0, 3, message="hello")
        _scheduled_pass(store)
        assert history.num_channels == 0
        assert history.next_due_ns == T0 + history_module.DISCOVERY_RETRY_NS


class TestBackfillShare:
    """The scheduled passes' backfill gets BACKFILL_SHARE of the wall time, whatever the pass
    rate: a fetch that overruns a short pass's credit is paid back by the next passes."""

    @pytest.mark.parametrize("pass_interval_ms", [8, 17, 100, 250])
    def test_the_share_of_time_backfilling_does_not_depend_on_the_pass_rate(
        self, registry, monkeypatch, pass_interval_ms
    ):
        from types import SimpleNamespace

        fake = [10 * SEC]
        monkeypatch.setattr(history_module, "time", SimpleNamespace(perf_counter_ns=lambda: fake[0]))
        store = _store(registry)
        fetch_ns = 7 * MS  # one backfill fetch: a pass spends at least this once it starts one
        spent = [0]

        def backfill(entries, deadline_ns):
            used = 0
            while True:
                used += fetch_ns
                if fake[0] + used >= deadline_ns:
                    break
            fake[0] += used
            spent[0] += used

        monkeypatch.setattr(store, "_backfill", backfill)
        interval = pass_interval_ms * MS
        # While backfilling, passes come at least every BACKFILL_TICK_NS
        interval = min(interval, history_module.BACKFILL_TICK_NS)
        start = fake[0]
        next_pass = start
        while fake[0] - start < 20 * SEC:
            fake[0] = max(fake[0], next_pass)
            pass_start = fake[0]
            store._backfill_scheduled((), int(store.backfill_budget_s * 1e9))
            next_pass = pass_start + interval
        share = spent[0] / (fake[0] - start)
        assert share == pytest.approx(history_module.BACKFILL_SHARE, abs=0.03)

    def test_one_pass_never_gets_more_than_the_pass_budget(self, registry, monkeypatch):
        from types import SimpleNamespace

        fake = [10 * SEC]
        monkeypatch.setattr(history_module, "time", SimpleNamespace(perf_counter_ns=lambda: fake[0]))
        store = _store(registry)
        budgets = []
        monkeypatch.setattr(store, "_backfill", lambda entries, deadline_ns: budgets.append(deadline_ns - fake[0]))
        budget = int(store.backfill_budget_s * 1e9)
        store._backfill_scheduled((), budget)
        fake[0] += 30 * SEC  # a long quiet spell earns no more than one pass's budget
        store._backfill_scheduled((), budget)
        assert budgets == [budget, budget]

    def test_scheduled_passes_tick_at_the_backfill_interval_while_rows_are_left(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)
        clock = _Clock()
        _push(registry, module, 0, 3000, spacing_ns=10 * MS)  # slow enough for 1 s fetches
        store = _store(registry, max_points=200, now_fn=clock)
        store.backfill_max_fetches = 1
        history = store.acquire(module.id, interval_ns=SEC)
        delay = _scheduled_pass(store)
        assert history.loading
        assert delay == pytest.approx(history_module.BACKFILL_TICK_NS / 1e9)
        passes = 1
        while history.loading:
            clock.t += history_module.BACKFILL_TICK_NS
            # Credit for the wall time since the last pass: real time here, a little each time
            store._backfill_credit_ns = int(store.backfill_budget_s * 1e9)
            _scheduled_pass(store)
            passes += 1
            assert passes < 100
        with history.lock:
            assert history.covered_from_ns() == BASE_NS
        # Done: back to the module's own interval
        clock.t += history_module.BACKFILL_TICK_NS
        delay = _scheduled_pass(store)
        assert delay == pytest.approx((history.next_due_ns - clock.t) / 1e9)
        assert history.next_due_ns % SEC == SEC - LEAD


class TestWorker:
    def test_the_periodic_worker_fills_a_held_module_and_stops(self, registry, module):
        tasks = TaskManager(max_workers=1)
        store = _store(registry)
        try:
            history = store.acquire(module.id, interval_ns=10_000_000)
            store.start(tasks, min_interval_s=0.01)
            _push(registry, module, 0, 4)
            deadline = time.monotonic() + 5
            while history.size < 4 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert history.size == 4

            store.stop()
            _push(registry, module, 4, 4)
            time.sleep(0.1)
            assert history.size == 4
        finally:
            store.stop()
            tasks.shutdown()


def _ns(k):
    """Time of row k pushed with spacing_ns=MS."""
    return BASE_NS + k * MS


def _window_rows(window):
    with window.lock:
        b = window.bundle()
        return b.x_data_int64[: b.data_size].copy(), b.y_data[: b.data_size, 0].copy()


def _counting_window_fetch(monkeypatch, during=None):
    """Counts the worker's window fetches; `during` runs inside each, after the rows are read."""
    calls = []
    real = history_module.fetch_telemetry_window

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        calls.append(kwargs["anchor_ts_ns"])
        with real(*args, **kwargs) as batch:
            if during is not None:
                during()
            yield batch

    monkeypatch.setattr(history_module, "fetch_telemetry_window", fetch)
    return calls


class TestTelemetryWindow:
    """The store's window requests (phase 4): a plot asks for a view's raw rows, the worker
    fetches them; only the newest request of a window counts, each side is bounded in rows."""

    def test_a_request_is_answered_with_its_spans_rows_and_one_row_past_each_edge(self, registry, module):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1)
        store.request_window(window, _ns(200), _ns(300), store.generation)
        assert window.pending and window.size == 0
        store.poll()

        times, values = _window_rows(window)
        assert times.tolist() == [_ns(k) for k in range(199, 302)]
        assert values.tolist() == [float(k) for k in range(199, 302)]
        assert not window.pending
        assert window.version == 1
        with window.lock:
            assert window.holds(_ns(200), _ns(300), store.generation)
            assert not window.holds(_ns(199), _ns(300), store.generation)
            assert not window.holds(_ns(200), _ns(300), store.generation + 1)
            assert not window.at_end

    def test_a_window_reaching_past_the_newest_row_is_at_the_end(self, registry, module):
        _push(registry, module, 0, 100, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1)
        store.request_window(window, _ns(50), _ns(200), store.generation)
        store.poll()
        assert window.at_end
        assert _window_rows(window)[0][-1] == _ns(99)

    def test_requests_not_taken_yet_give_way_to_the_newest(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        calls = _counting_window_fetch(monkeypatch)
        window = store.open_window(module.id, 1)
        for first in (100, 300, 600):
            store.request_window(window, _ns(first), _ns(first + 50), store.generation)
        store.poll()

        assert len(calls) == 1
        assert window.served_id == window.request_id == 3
        assert _window_rows(window)[0][1] == _ns(600)
        store.poll()
        assert len(calls) == 1  # nothing left to serve

    def test_a_request_overtaken_during_its_fetch_is_drawn_and_the_newer_one_served_next(
        self, registry, module, monkeypatch
    ):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1)
        overtaken = []

        def drag_on():
            if not overtaken:
                overtaken.append(True)
                store.request_window(window, _ns(700), _ns(750), store.generation)

        calls = _counting_window_fetch(monkeypatch, during=drag_on)
        store.request_window(window, _ns(100), _ns(150), store.generation)
        store.poll()

        # While a view is dragged every fetch is overtaken: its rows still show, the newer
        # request stays pending
        assert _window_rows(window)[0][1] == _ns(100)
        assert window.pending
        assert window.version == 1
        store.poll()
        assert len(calls) == 2
        assert _window_rows(window)[0][1] == _ns(700)
        assert not window.pending

    def test_each_side_brings_the_rows_nearest_the_middle_up_to_its_bound(self, registry, module):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1, rows_per_side=10)
        store.request_window(window, _ns(100), _ns(900), store.generation)
        store.poll()

        times, values = _window_rows(window)
        # Middle at row 500: 11 rows below it (its bound plus the slot an edge row would take)
        # and 11 from it on, consecutive
        assert values.tolist() == [float(k) for k in range(489, 511)]
        assert window.size <= window.capacity
        with window.lock:
            assert window.lo_ns == _ns(489) + 1 and window.hi_ns == _ns(510) - 1
            assert window.holds(_ns(490), _ns(509), store.generation)
            assert not window.holds(_ns(100), _ns(900), store.generation)
            assert not window.at_end

    def test_closing_a_window_drops_its_request_and_the_rows_of_a_fetch_under_way(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1)
        calls = _counting_window_fetch(monkeypatch, during=lambda: store.close_window(window))
        store.request_window(window, _ns(100), _ns(200), store.generation)
        store.poll()
        assert len(calls) == 1
        assert window.size == 0 and window.version == 0

        other = store.open_window(module.id, 1)
        store.request_window(other, _ns(100), _ns(200), store.generation)
        store.close_window(other)
        store.poll()
        assert len(calls) == 1
        assert store._windows_snapshot == ()

    def test_a_session_rotating_during_the_fetch_answers_without_rows(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        generation = [0]
        store = _store(registry, generation=generation)
        window = store.open_window(module.id, 1)
        _counting_window_fetch(monkeypatch, during=lambda: generation.__setitem__(0, 1))
        store.request_window(window, _ns(100), _ns(200), 0)
        store.poll()
        assert window.size == 0
        assert window.generation == -1
        assert not window.pending  # answered: the plot asks again from the new session

    def test_a_request_from_a_session_already_over_is_answered_without_a_fetch(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        generation = [0]
        store = _store(registry, generation=generation)
        window = store.open_window(module.id, 1)
        calls = _counting_window_fetch(monkeypatch)
        generation[0] = 1
        store.request_window(window, _ns(100), _ns(200), 0)
        store.poll()
        assert calls == []
        assert window.size == 0 and not window.pending

    def test_a_clear_floor_hides_the_rows_before_it(self, registry, module):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        store = _store(registry)
        window = store.open_window(module.id, 1)
        store.request_window(window, _ns(200), _ns(300), store.generation)
        store.poll()
        with window.lock:
            b = window.bundle(_ns(250))
            assert b.x_data_int64[b.data_start] == _ns(250)
            assert b.data_start + b.data_size == window.size

    def test_a_request_cuts_a_backfill_pass_short_and_the_next_pass_comes_at_once(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)
        _push(registry, module, 0, 5000, channels=1, spacing_ns=MS)
        store = _store(registry, max_points=100)
        store.backfill_budget_s = 60.0
        history = store.acquire(module.id)
        window = store.open_window(module.id, 1)
        backfill_fetches = []
        real_before = history_module.fetch_telemetry_before

        @contextlib.contextmanager
        def before(*args, **kwargs):
            with real_before(*args, **kwargs) as result:
                if args[7] == history_module.BACKFILL_FETCH_ROWS:
                    backfill_fetches.append(1)
                    if len(backfill_fetches) == 3:
                        store.request_window(window, _ns(100), _ns(200), store.generation)
                yield result

        monkeypatch.setattr(history_module, "fetch_telemetry_before", before)
        with store._poll_lock:
            delay = store._poll_locked()
        assert len(backfill_fetches) == 3
        assert history.fills  # 4900 rows left, 300 loaded
        assert delay == 0.0
        assert window.pending
        store.poll()
        assert not window.pending and window.size > 0

    def test_a_request_wakes_the_sleeping_worker(self, registry, module):
        _push(registry, module, 0, 1000, channels=1, spacing_ns=MS)
        tasks = TaskManager(max_workers=1)
        store = _store(registry)
        try:
            store.start(tasks)
            time.sleep(0.05)  # the idle worker now sleeps for IDLE_INTERVAL_S
            window = store.open_window(module.id, 1)
            asked = time.perf_counter()
            store.request_window(window, _ns(100), _ns(200), store.generation)
            deadline = time.monotonic() + 5
            while window.pending and time.monotonic() < deadline:
                time.sleep(0.002)
            assert not window.pending
            assert time.perf_counter() - asked < 0.5 * history_module.IDLE_INTERVAL_S
            assert window.size == 103
        finally:
            store.stop()
            tasks.shutdown()


def _push_wave(registry, module, first, count, spacing_ns, base_ns=BASE_NS, channels=1):
    """Rows first..first + count - 1 at base_ns + k * spacing_ns, channel 0 an integer saw that
    jumps around (exact as text), channel 1 its negation."""
    device = registry.id_registry.get_device("board")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, count * 12 * channels, has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for k in range(first, first + count):
            v = (k * 7919) % 1000
            text = " ".join(str(v if c == 0 else -v) for c in range(channels))
            ts = base_ns + k * spacing_ns
            src.insert_any(ts, ts, text.encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)


def _wave_rows(first, count, spacing_ns, base_ns=BASE_NS, channels=1):
    k = np.arange(first, first + count, dtype=np.int64)
    v = ((k * 7919) % 1000).astype(np.float64)
    values = np.stack([v if c == 0 else -v for c in range(channels)], axis=1)
    return base_ns + k * spacing_ns, np.ascontiguousarray(values)


def _reference_render(times, values, t_min, t_max, num_px, col=0, floor_ns=0):
    """nb_pyramid_render of a pyramid folded from every row in order: what a view of them is. All
    levels up to the view's are there (where a view starts depends on the level drawn)."""
    from blinkview.ops.telemetry_pyramid import allocate_pyramid, nb_pyramid_fold

    pyramid = allocate_pyramid(values.shape[1], 8, 8192)
    nb_pyramid_fold(pyramid, times, values)
    out_x, out_y = np.zeros(20_000), np.zeros(20_000)
    n, _, _ = history_module.nb_pyramid_render(pyramid, col, out_x, out_y, t_min, t_max, num_px, floor_ns, False)
    return out_x[:n].copy(), out_y[:n].copy()


def _fold_render(fold, t_min, t_max, num_px, col=0, floor_ns=0):
    out_x, out_y = np.zeros(20_000), np.zeros(20_000)
    with fold.lock:
        n, _, _ = fold.render(col, out_x, out_y, t_min, t_max, num_px, floor_ns, False)
    return out_x[:n].copy(), out_y[:n].copy()


def _fold_to_the_end(store, fold, max_polls=1000):
    for _ in range(max_polls):
        store.poll()
        if not fold.pending and not fold.folding:
            return
    raise AssertionError("the fold never finished")


def _counting_fold_fetch(monkeypatch, during=None):
    """Rows each fold fetch brought, and the thread it ran on; `during` runs inside each."""
    calls = []
    real = history_module.fetch_telemetry_before

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        with real(*args, **kwargs) as (batch, next_end):
            if args[7] == history_module.FOLD_FETCH_ROWS:
                calls.append((batch.times.size, threading.get_ident()))
                if during is not None:
                    during()
            yield batch, next_end

    monkeypatch.setattr(history_module, "fetch_telemetry_before", fetch)
    return calls


class TestFoldWindow:
    """Fold windows (phase 5): a plot asks the worker to fold a time range of a module into
    buckets of its view's own resolution; the worker folds it a part at a time, the view first,
    within the loading budget, and publishes each turn."""

    SPACING = 500_000  # 2 kHz

    def _view(self, first_s, span_s):
        return BASE_NS + int(first_s * SEC), BASE_NS + int((first_s + span_s) * SEC)

    def test_a_fold_draws_what_the_pyramid_of_every_row_draws_at_its_level(self, registry, module):
        count = 100_000  # 50 s at 2 kHz
        _push_wave(registry, module, 0, count, self.SPACING, channels=2)
        times, values = _wave_rows(0, count, self.SPACING, channels=2)
        store = _store(registry)
        fold = store.open_fold_window(module.id, 2)
        lo, hi = self._view(20, 10)
        num_px = 1000
        level = pyramid_view_level(hi - lo, num_px)
        assert level == 2  # 10 ms a pixel: 16.8 ms buckets, 2 to 4 x coarser than 1 kHz rows
        store.request_fold_window(fold, lo - 10 * SEC, hi + 10 * SEC, level, store.generation, lo, hi)
        _fold_to_the_end(store, fold)

        with fold.lock:
            assert fold.level == level and fold.covers(lo - 10 * SEC, hi + 10 * SEC)
            assert fold.pieces(lo, hi) == [(lo, hi, True)]
        for col in (0, 1):
            ref_x, ref_y = _reference_render(times, values, lo, hi, num_px, col)
            x, y = _fold_render(fold, lo, hi, num_px, col)
            assert ref_y.size > 1000
            assert np.array_equal(y, ref_y)
            # Bucket times lose 4^level ns; the rest is float rounding of ~1.7e9 s
            assert np.abs(x - ref_x).max() < 1e-6

    def test_buckets_finer_than_the_pyramids_finest_hold_each_pixels_envelope(self, registry, module):
        """A view finer than 2^20 ns a pixel, with more rows than a window holds: folded at a
        negative level, every render bin holds the min and max of its raw rows."""
        base = 1_000 * SEC  # small times: x in float seconds is exact to well under a bin
        spacing = 10_000  # 100 kHz
        count = 60_000
        _push_wave(registry, module, 0, count, spacing, base_ns=base)
        times, values = _wave_rows(0, count, spacing, base_ns=base)
        store = _store(registry)
        fold = store.open_fold_window(module.id, 1)
        lo, hi = base + 200 * MS, base + 400 * MS
        num_px = 1000
        level = pyramid_view_level(hi - lo, num_px)
        assert level == -1  # 200 us a pixel: 2^18 ns buckets
        store.request_fold_window(fold, lo - 200 * MS, hi + 200 * MS, level, store.generation, lo, hi)
        _fold_to_the_end(store, fold)

        x, y = _fold_render(fold, lo, hi, num_px)
        x_ns = np.round(x * 1e9).astype(np.int64)
        # Bins wholly in view: the edge ones also hold rows outside it, drawn outside it
        first_bin, last_bin = -(-lo >> 18), ((hi + 1) >> 18) - 1
        bins = x_ns >> 18
        inside = (bins >= first_bin) & (bins <= last_bin)
        for b in range(first_bin, last_bin + 1):
            rows = (times >> 18) == b
            drawn = y[inside & (bins == b)]
            assert drawn.min() == values[rows, 0].min() and drawn.max() == values[rows, 0].max()

    def test_the_view_is_folded_first_and_each_turn_is_published(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "FOLD_FETCH_ROWS", 2_000)
        count = 100_000
        _push_wave(registry, module, 0, count, self.SPACING)
        store = _store(registry)
        store.fold_max_fetches = 1
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(20, 10)
        hi -= 1  # the view's rows: 20 000, ten fetches
        store.request_fold_window(fold, lo - 10 * SEC, hi + 10 * SEC, 2, store.generation, lo, hi)
        assert fold.pending and fold.version == 0
        store.poll()

        assert not fold.pending and fold.version == 1
        with fold.lock:
            pieces = fold.pieces(lo, hi)
        # The newest 2000 rows of the view (1 s) are folded, the rest of it isn't yet
        assert pieces[-1][2] and pieces[-1][1] == hi
        assert pieces[-1][0] == pytest.approx(hi - SEC, abs=2 * MS)
        assert not pieces[0][2] and pieces[0][0] == lo

        versions = [fold.version]
        while True:
            store.poll()
            versions.append(fold.version)
            with fold.lock:
                view_done = fold.pieces(lo, hi) == [(lo, hi, True)]
                if view_done:
                    margins = fold.unfolded
                    break
        assert versions == list(range(1, len(versions) + 1))  # one publish a turn
        assert len(versions) == 10  # the view's 20 000 rows, 2000 a fetch
        # Done with the view, the margins are still to come: the left one first
        assert margins and margins[0][0] == lo - 10 * SEC
        _fold_to_the_end(store, fold)
        assert fold.unfolded == ()

    def test_requests_not_taken_yet_give_way_to_the_newest(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 40_000, self.SPACING)
        store = _store(registry)
        calls = _counting_fold_fetch(monkeypatch)
        fold = store.open_fold_window(module.id, 1)
        for first in (2, 5, 9):
            lo, hi = self._view(first, 2)
            store.request_fold_window(fold, lo - 2 * SEC, hi + 2 * SEC, 1, store.generation, lo, hi)
        _fold_to_the_end(store, fold)
        assert fold.served_id == fold.request_id == 3
        assert sum(rows for rows, _ in calls) == 12_001  # [7 s, 13 s] at 2 kHz: the last request's
        with fold.lock:
            assert (fold.lo_ns, fold.hi_ns) == (self._view(7, 0)[0], self._view(13, 0)[0])

    def test_a_new_request_keeps_the_folded_buckets_and_folds_only_the_rest(self, registry, module, monkeypatch):
        count = 60_000
        _push_wave(registry, module, 0, count, self.SPACING)
        times, values = _wave_rows(0, count, self.SPACING)
        store = _store(registry)
        calls = _counting_fold_fetch(monkeypatch)
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(10, 5)
        store.request_fold_window(fold, lo - 5 * SEC, hi + 5 * SEC, 2, store.generation, lo, hi)
        _fold_to_the_end(store, fold)
        first_rows = sum(rows for rows, _ in calls)
        assert first_rows == 30_001

        # Panned 2 s later: 2 s more to fold (and the bucket at each new edge of what's kept)
        calls.clear()
        lo2, hi2 = lo + 2 * SEC, hi + 2 * SEC
        store.request_fold_window(fold, lo2 - 5 * SEC, hi2 + 5 * SEC, 2, store.generation, lo2, hi2)
        _fold_to_the_end(store, fold)
        assert 4_000 <= sum(rows for rows, _ in calls) <= 4_000 + 2 * 34 + 2

        # 10 ms a pixel: drawn from the fold's level-2 buckets as from the reference's
        ref_x, ref_y = _reference_render(times, values, lo2, hi2, 500)
        x, y = _fold_render(fold, lo2, hi2, 500)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6

        # Panned back left past what is held: the old range's newer buckets are dropped, not
        # left to block the slots the new range needs
        lo3, hi3 = lo - 3 * SEC, hi - 3 * SEC
        store.request_fold_window(fold, lo3 - 5 * SEC, hi3 + 5 * SEC, 2, store.generation, lo3, hi3)
        _fold_to_the_end(store, fold)
        ref_x, ref_y = _reference_render(times, values, lo3, hi3, 500)
        x, y = _fold_render(fold, lo3, hi3, 500)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6
        with fold.lock:
            ids = fold.pyramid.ids[: fold.pyramid.buckets]
            held = ids[ids != PYRAMID_EMPTY_ID]
            width = 1 << 24
            assert held.min() * width >= lo3 - 5 * SEC - width and (held.max() + 1) * width <= hi3 + 5 * SEC + width

    def test_a_zoom_out_or_in_at_the_same_level_keeps_the_folded_buckets_in_another_ring(
        self, registry, module, monkeypatch
    ):
        """Seen in the real app: zooming a fold-drawn 60 s view out to 120 s kept the level but
        needed twice the ring, and refolded the whole range, shaded loading again meanwhile."""
        count = 60_000
        _push_wave(registry, module, 0, count, self.SPACING)
        times, values = _wave_rows(0, count, self.SPACING)
        store = _store(registry)
        calls = _counting_fold_fetch(monkeypatch)
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(10, 5)
        store.request_fold_window(fold, lo - 5 * SEC, hi + 5 * SEC, 2, store.generation, lo, hi)
        _fold_to_the_end(store, fold)
        small_ring = fold.pyramid.buckets

        # Out to 10 s, range [2.5 s, 32.5 s] (rows end at 30 s): only the 12.5 s around the old
        # range are fetched
        calls.clear()
        lo2, hi2 = self._view(12.5, 10)
        store.request_fold_window(fold, lo2 - 10 * SEC, hi2 + 10 * SEC, 2, store.generation, lo2, hi2)
        with fold.lock:
            assert fold.pieces(lo, hi) == [(lo, hi, True)]  # still drawn while asked
        _fold_to_the_end(store, fold)
        assert fold.pyramid.buckets > small_ring
        assert 25_000 <= sum(rows for rows, _ in calls) <= 25_000 + 2 * 34 + 2
        ref_x, ref_y = _reference_render(times, values, lo2, hi2, 1000)  # 10 ms a pixel: level 2
        x, y = _fold_render(fold, lo2, hi2, 1000)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6

        # Back in: a smaller ring again; only the range's two edge buckets are refolded (the
        # held ones also hold rows outside the new range)
        calls.clear()
        store.request_fold_window(fold, lo - 5 * SEC, hi + 5 * SEC, 2, store.generation, lo, hi)
        _fold_to_the_end(store, fold)
        assert fold.pyramid.buckets == small_ring
        assert sum(rows for rows, _ in calls) <= 2 * 34 + 2
        ref_x, ref_y = _reference_render(times, values, lo, hi, 500)
        x, y = _fold_render(fold, lo, hi, 500)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6

    def test_a_new_request_at_another_level_starts_over_and_drops_the_fold_under_way(
        self, registry, module, monkeypatch
    ):
        monkeypatch.setattr(history_module, "FOLD_FETCH_ROWS", 1_000)
        _push_wave(registry, module, 0, 60_000, self.SPACING)
        store = _store(registry)
        store.fold_max_fetches = 2
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(10, 5)
        store.request_fold_window(fold, lo - 5 * SEC, hi + 5 * SEC, 2, store.generation, lo, hi)
        store.poll()
        assert fold.folding
        lo2, hi2 = self._view(22, 1)
        store.request_fold_window(fold, lo2 - SEC, hi2 + SEC, 1, store.generation, lo2, hi2)
        store.poll()
        with fold.lock:
            assert fold.level == 1 and (fold.lo_ns, fold.hi_ns) == (lo2 - SEC, hi2 + SEC)
            assert all(lo2 - SEC <= a and b <= hi2 + SEC for a, b in fold.unfolded)
        store.fold_max_fetches = None
        _fold_to_the_end(store, fold)
        times, values = _wave_rows(0, 60_000, self.SPACING)
        ref_x, ref_y = _reference_render(times, values, lo2, hi2, 250)  # 4 ms a pixel: level 1
        assert np.array_equal(_fold_render(fold, lo2, hi2, 250)[1], ref_y)

    def test_a_session_rotating_during_a_fold_answers_with_nothing(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 20_000, self.SPACING)
        generation = [0]
        store = _store(registry, generation=generation)
        _counting_fold_fetch(monkeypatch, during=lambda: generation.__setitem__(0, 1))
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(4, 2)
        store.request_fold_window(fold, lo, hi, 1, 0, lo, hi)
        store.poll()
        assert fold.generation == -1 and fold.pyramid is None and not fold.pending
        assert fold.todo == [] and fold.spare_pyramid is None
        store.poll()  # nothing left to do for the old session
        assert fold.generation == -1

    def test_a_request_from_a_session_already_over_is_answered_without_a_fetch(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 20_000, self.SPACING)
        generation = [0]
        store = _store(registry, generation=generation)
        calls = _counting_fold_fetch(monkeypatch)
        fold = store.open_fold_window(module.id, 1)
        generation[0] = 1
        lo, hi = self._view(4, 2)
        store.request_fold_window(fold, lo, hi, 1, 0, lo, hi)
        store.poll()
        assert calls == [] and not fold.pending and fold.generation == -1

    def test_closing_a_fold_window_drops_the_fold_under_way(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 20_000, self.SPACING)
        store = _store(registry)
        fold = store.open_fold_window(module.id, 1)
        calls = _counting_fold_fetch(monkeypatch, during=lambda: store.close_window(fold))
        lo, hi = self._view(4, 2)
        store.request_fold_window(fold, lo - 2 * SEC, hi + 2 * SEC, 1, store.generation, lo, hi)
        store.poll()
        assert len(calls) == 1
        assert fold.version == 0 and fold.pyramid is None
        assert store._fold_windows_snapshot == ()
        store.poll()
        assert len(calls) == 1

    def test_a_long_range_is_cut_down_around_the_view_and_memory_is_bounded(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 20_000, self.SPACING)
        store = _store(registry)
        fold = store.open_fold_window(module.id, 3)
        lo, hi = self._view(5, 0.2)
        # Level -2 (65 us buckets): the 1 h asked for would need ~55 M buckets
        store.request_fold_window(fold, lo - 1800 * SEC, hi + 1800 * SEC, -2, store.generation, lo, hi)
        store.fold_max_fetches = 1
        store.poll()
        buckets = history_module.FOLD_MAX_BUCKETS
        width = 1 << 16
        rows = buckets + PYRAMID_MAX_LEVELS + 1
        with fold.lock:
            assert fold.pyramid.buckets == buckets
            assert fold.lo_ns <= lo and hi <= fold.hi_ns
            assert fold.hi_ns - fold.lo_ns <= (buckets - history_module.FOLD_SLACK_BUCKETS) * width
            assert abs((fold.lo_ns + fold.hi_ns) // 2 - (lo + hi) // 2) <= width
        # Per row 4 int64 a bucket and, per channel, 4 float64 and a flag; plus two small arrays
        one = rows * (32 + 33 * 3) + PYRAMID_MAX_LEVELS * 8 + 16
        assert fold.pyramid.ids.size == rows
        assert fold.nbytes() <= 2 * one  # the published buckets and the copy being folded
        store.fold_max_fetches = None
        _fold_to_the_end(store, fold)
        assert fold.spare_pyramid is None and fold.nbytes() == one

    @pytest.mark.parametrize("pass_interval_ms", [17, 100])
    def test_scheduled_passes_fold_at_the_loading_share_of_wall_time(
        self, registry, module, monkeypatch, pass_interval_ms
    ):
        """Folding shares the backfill's credit: backfill_share of the wall time, at most one
        pass's budget at a time, a fetch overrunning a pass paid back by the next."""
        from types import SimpleNamespace

        monkeypatch.setattr(history_module, "FOLD_FETCH_ROWS", 50)
        _push_wave(registry, module, 0, 40_000, self.SPACING)
        fake = [10 * SEC]
        monkeypatch.setattr(history_module, "time", SimpleNamespace(perf_counter_ns=lambda: fake[0]))
        fetch_ns = 7 * MS

        def advance():
            fake[0] += fetch_ns

        calls = _counting_fold_fetch(monkeypatch, during=advance)
        store = _store(registry)
        fold = store.open_fold_window(module.id, 1)
        lo, hi = self._view(5, 5)
        store.request_fold_window(fold, lo - 5 * SEC, hi + 5 * SEC, 2, store.generation, lo, hi)
        store._window_posted = False  # as at a pass's start, which serves the windows first
        budget = int(store.fold_budget_s * 1e9)
        start = next_pass = fake[0]
        per_pass = []
        while fake[0] - start < 5 * SEC:
            fake[0] = max(fake[0], next_pass)
            before = len(calls)
            store._backfill_scheduled((), budget)
            per_pass.append(len(calls) - before)
            next_pass += pass_interval_ms * MS
        share = len(calls) * fetch_ns / (fake[0] - start)
        assert share == pytest.approx(history_module.BACKFILL_SHARE, abs=0.03)
        assert max(per_pass) <= -(-budget // fetch_ns)  # one pass: its budget, one fetch over at most
        assert fold.folding  # 30 000 rows at 50 a fetch: still going

    def test_window_requests_and_the_live_feed_go_before_a_fold(self, registry, module, monkeypatch):
        _push_wave(registry, module, 0, 20_000, self.SPACING)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        order = []
        real_feed = store._feed
        real_serve = store._serve_window
        real_fold = store._fold_window
        monkeypatch.setattr(store, "_feed", lambda *a: order.append("live") or real_feed(*a))
        monkeypatch.setattr(store, "_serve_window", lambda *a: order.append("window") or real_serve(*a))
        monkeypatch.setattr(store, "_fold_window", lambda *a: order.append("fold") or real_fold(*a))
        fold = store.open_fold_window(module.id, 1)
        window = store.open_window(module.id, 1)
        lo, hi = self._view(4, 2)
        store.request_fold_window(fold, lo, hi, 1, store.generation, lo, hi)
        store.request_window(window, lo, lo + MS, store.generation)
        store.poll()
        assert order == ["window", "live", "fold"]
        assert history.num_channels == 1 and not window.pending and not fold.pending

    def test_a_fold_request_cuts_a_backfill_pass_short(self, registry, module, monkeypatch):
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)
        _push(registry, module, 0, 5000, channels=1, spacing_ns=MS)
        store = _store(registry, max_points=100)
        store.backfill_budget_s = 60.0
        history = store.acquire(module.id)
        fold = store.open_fold_window(module.id, 1)
        backfill_fetches = []
        real_before = history_module.fetch_telemetry_before

        @contextlib.contextmanager
        def before(*args, **kwargs):
            with real_before(*args, **kwargs) as result:
                if args[7] == history_module.BACKFILL_FETCH_ROWS:
                    backfill_fetches.append(1)
                    if len(backfill_fetches) == 3:
                        store.request_fold_window(fold, _ns(100), _ns(2000), 0, store.generation)
                yield result

        monkeypatch.setattr(history_module, "fetch_telemetry_before", before)
        with store._poll_lock:
            delay = store._poll_locked()
        assert len(backfill_fetches) == 3 and history.fills
        assert delay == 0.0 and fold.pending
        store.poll()
        assert not fold.pending and fold.pyramid is not None


class TestConcurrentFoldAndRender:
    def test_a_reader_rendering_in_a_loop_never_sees_a_torn_ring(self, registry, module, monkeypatch):
        """The worker folds while a reader renders under the lock, as a plot does. Every row k
        holds k in both channels at BASE_NS + k * SPACING_NS: any row mixing two writes, or a
        head/size that doesn't match the data, breaks one of the checks."""
        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 97)  # many short holds
        store = _store(registry, max_points=4096)
        history = store.acquire(module.id, interval_ns=2_000_000)
        tasks = TaskManager(max_workers=1)
        store.start(tasks, min_interval_s=0.002)

        stop = threading.Event()
        written = [0]

        def writer():
            k = 0
            while not stop.is_set():
                _push(registry, module, k, 500)
                k += 500
                written[0] = k
                time.sleep(0.001)

        out_x = np.zeros(4096, dtype=dtypes.PLOT_TS_TYPE)
        out_y = np.zeros(4096, dtype=dtypes.PLOT_VAL_TYPE)
        renders = 0
        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if history.num_channels == 0:
                    time.sleep(0.001)
                    continue
                with history.lock:
                    bundle = history.bundle()
                    end = bundle.data_start + bundle.data_size
                    times = bundle.x_data_int64[bundle.data_start : end].copy()
                    values = bundle.y_data[bundle.data_start : end, :].copy()
                    t_min = (BASE_NS + int(times[0] - BASE_NS) // 2) / 1e9 if times.size else 0.0
                    t_max = (BASE_NS + written[0] * SPACING_NS) / 1e9
                    n, y_min, y_max = nb_slice_and_downsample(
                        bundle, 0, out_x, out_y, t_min, t_max, 300, PLOT_INTERPOLATION_MODE_LINEAR
                    )
                if times.size == 0:
                    continue
                renders += 1
                k = (times - BASE_NS) // SPACING_NS
                assert np.all(np.diff(k) > 0), "rows out of order inside the ring"
                np.testing.assert_array_equal(values[:, 0], k.astype(np.float64))
                np.testing.assert_array_equal(values[:, 1], values[:, 0])
                if n:
                    assert values[0, 0] <= y_min <= y_max <= values[-1, 0]
        finally:
            stop.set()
            thread.join(5)
            store.stop()
            tasks.shutdown()

        assert renders > 50
        assert history.version > 50


def _row_ns(k):
    """Time of row k (as _push writes it)."""
    return BASE_NS + k * SPACING_NS


def _check_held_buckets(history):
    """Renders `history` and checks every held bucket, as a plot would see them: row k holds k at
    BASE_NS + k * SPACING_NS, so a bucket must have min = first = its first row's k, max = last =
    its last row's k, and a count matching them unless it spans rows not loaded (yet). Returns
    (buckets held, pyramid levels)."""
    with history.lock:
        pyr = history.pyramid
        rows = pyr.n_levels * pyr.buckets
        held = np.nonzero(pyr.ids[:rows] != PYRAMID_EMPTY_ID)[0]
        counts = pyr.counts[held].copy()
        k_first = (pyr.t_first[held] - BASE_NS) // SPACING_NS
        k_last = (pyr.t_last[held] - BASE_NS) // SPACING_NS
        stats = [getattr(pyr, name)[held, :].copy() for name in ("mn", "first", "mx", "last")]
        # Under the lock: the backfill narrows and drops gaps in the same hold as it swaps in
        # the rows that fill them
        gaps = history.gaps
        levels = pyr.n_levels
    x, y, _, _ = _render_whole(history)
    if held.size == 0:
        return 0, levels
    k_span = k_last - k_first + 1
    for gap_lo, gap_hi in gaps:
        across = (_row_ns(k_first) < gap_hi) & (_row_ns(k_last) >= gap_lo)
        k_span[across] = counts[across]
    np.testing.assert_array_equal(counts, k_span)
    for col in range(2):
        np.testing.assert_array_equal(stats[0][:, col], k_first.astype(np.float64))
        np.testing.assert_array_equal(stats[1][:, col], k_first.astype(np.float64))
        np.testing.assert_array_equal(stats[2][:, col], k_last.astype(np.float64))
        np.testing.assert_array_equal(stats[3][:, col], k_last.astype(np.float64))
    if y.size:
        assert np.all(np.diff(y) >= 0), "an increasing signal drawn going down"
        assert np.all(np.diff(x) >= 0)
    return held.size, levels


def _stress(registry, module, store, history, seconds, first_k=0):
    """The store's periodic worker folds while a writer appends rows from first_k on and this
    thread renders and checks the pyramid in a loop. Returns (renders, levels seen)."""
    tasks = TaskManager(max_workers=1)
    store.start(tasks, min_interval_s=0.002)
    stop = threading.Event()

    def writer():
        k = first_k
        while not stop.is_set():
            _push(registry, module, k, 500)
            k += 500
            time.sleep(0.001)

    renders = 0
    levels_seen = set()
    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if history.num_channels == 0:
                time.sleep(0.001)
                continue
            held, levels = _check_held_buckets(history)
            levels_seen.add(levels)
            renders += held > 0
    finally:
        stop.set()
        thread.join(5)
        store.stop()
        tasks.shutdown()
    return renders, levels_seen


class TestConcurrentFoldAndPyramidRender:
    def test_a_reader_rendering_the_pyramid_never_sees_a_torn_bucket(self, registry, module, monkeypatch):
        """As the ring test above, for the pyramid: small rings so levels join and wrap while the
        reader renders, and any bucket caught half-written fails _check_held_buckets."""
        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 97)
        store = _store(registry, max_points=4096, pyramid_buckets=64)
        history = store.acquire(module.id, interval_ns=2_000_000)
        renders, levels_seen = _stress(registry, module, store, history, 3.0)
        assert renders > 50
        assert max(levels_seen) >= 3

    def test_backfill_live_fold_and_render_together(self, registry, module, monkeypatch):
        """A module with a long history acquired late: the worker backfills it in small fetches
        (and fills the gaps its live fetch leaves at this rate) while it folds new rows and the
        reader renders. Every pass swaps a backfilled copy in; no reader sees a torn bucket, and
        the backfill reaches the first row."""
        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 97)
        monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 997)
        history_rows = 300_000
        for first in range(0, history_rows, 50_000):
            _push(registry, module, first, 50_000)
        store = _store(registry, max_points=4096, pyramid_buckets=64)
        store.backfill_budget_s = 0.0005  # a few fetches a pass: many passes, many swaps
        history = store.acquire(module.id, interval_ns=2_000_000)
        renders, levels_seen = _stress(registry, module, store, history, 4.0, first_k=history_rows)
        assert renders > 50
        assert max(levels_seen) >= 3
        assert history.history_version > 20

        store.backfill_budget_s = 1.0
        _backfill_to_the_end(store, history)
        assert history.gaps == ()
        _check_held_buckets(history)
        with history.lock:
            assert history.pyramid.bounds[0] == BASE_NS


def _write_e2e_profile(tmp_path, log_file, steps=None):
    (tmp_path / "test_config.json").write_text(
        json.dumps(
            {
                "version": "0.2",
                "sources": {
                    "src_file": {
                        "enabled": True,
                        "type": "file_tail",
                        "name": "file",
                        "file_path": str(log_file),
                        "from_start": True,
                        "poll_interval": 20,
                        "delay": 20,
                    },
                },
                "pipelines": {
                    "pipe_app": {
                        "enabled": True,
                        "type": "serial_default",
                        "name": "demo",
                        "sources_": ["src_file"],
                        "delay": 20,
                        "frame_parser": {
                            "type": "default",
                            "steps": steps if steps is not None else [{"type": "module_name_normalizer"}],
                        },
                    },
                },
                "plugins": {},
                "reorder": {"enabled": True, "type": "default"},
                "central": {"enabled": True, "type": "default"},
            }
        )
    )


def test_end_to_end_source_to_drawn_plot(qapp, qtbot, tmp_path):
    """A file_tail source -> a parsing pipeline -> central storage -> the store's periodic worker
    (the registry is started) -> the shared ring -> a TelemetryPlotter's curves."""
    from blinkview.ui.widgets.plotter import TelemetryPlotter

    log_file = tmp_path / "app.log"
    lines = [f"sensor: {float(k)} {float(2 * k)}" for k in range(20)]
    # The first line only lines up the pipeline's start resync.
    log_file.write_bytes(("prime\n" + "\n".join(lines) + "\n").encode())
    _write_e2e_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "telemetry_history_e2e", start=True)
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(800, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)

        def drawn(series_index):
            series = plotter.series_list[series_index]
            _, y = series.drawn.overview_curve.getData()
            return [] if y is None else sorted(set(y.tolist()))

        def all_drawn():
            plotter.apply_updates(force=True)
            return len(plotter.series_list) == 2 and len(drawn(0)) == 20

        qtbot.waitUntil(all_drawn, timeout=15_000)
        assert drawn(0) == [float(k) for k in range(20)]
        assert drawn(1) == [float(2 * k) for k in range(20)]
        assert plotter.histories[module] is reg.telemetry_history.acquire(module.id)
        reg.telemetry_history.release(plotter.histories[module])

        plotter.close()
        assert reg.telemetry_history.held_module_ids() == []
    finally:
        reg.stop()


def test_end_to_end_a_fast_module_longer_than_the_ring_is_drawn_whole(qapp, qtbot, tmp_path):
    """A module whose history outgrows max_points: the overview and the zoomed-out main view draw
    all of it (from the pyramid), with the time before it shaded as not loaded. Real kernels
    chained: file_tail source -> pipeline -> central storage -> the store's worker -> plotter."""
    from blinkview.ui.widgets.plotter import TelemetryPlotter

    log_file = tmp_path / "app.log"
    log_file.write_bytes(b"prime\n")
    _write_e2e_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "telemetry_history_e2e_long", start=True)
    reg.telemetry_history.max_points = 200
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(900, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)

        total = 1000
        burst = 50
        history = plotter.histories[module]
        for first in range(0, total, burst):
            with log_file.open("ab") as f:
                f.write("".join(f"sensor: {float(k)} {float(2 * k)}\n" for k in range(first, first + burst)).encode())
            if first == 0:
                # Loaded from its first rows on: a module found later starts at its newest
                # max_points rows (phase 3 backfills the older ones)
                qtbot.waitUntil(lambda: history.num_channels > 0, timeout=10_000)
            time.sleep(0.1)

        def folded():
            values = _rows(history)[1] if history.num_channels else None
            return values is not None and values.size > 0 and values[-1, 0] == total - 1

        qtbot.waitUntil(folded, timeout=20_000)
        assert history.gaps == ()
        with history.lock:
            covered = history.covered_from_ns()
            ring_oldest = history.ring_oldest_ns()
            assert history.size == 200
        assert ring_oldest - covered > 1_000_000_000  # the ring dropped over a second of rows

        def drawn():
            plotter.apply_updates(force=True)
            ov = plotter.series_list[0].drawn.overview_curve.getData() if plotter.series_list else (None, None)
            return ov[1] is not None and ov[1].size and ov[1][-1] == total - 1

        qtbot.waitUntil(drawn, timeout=10_000)
        series = plotter.series_list[0]
        for curve in (series.drawn.overview_curve, series.drawn.curve):
            x, y = curve.getData()
            assert x[0] * 1e9 == pytest.approx(covered, abs=2_000)
            assert y.min() == 0.0 and y.max() == total - 1

        # Left of the history: shaded as not loaded, up to where it starts
        for plot_item in (plotter.backend.overview_plot(), series.drawn.plot_item):
            items = [item for item in plotter.backend._no_data_items[plot_item] if item.isVisible()]
            assert len(items) == 1
            assert items[0].getRegion()[1] == pytest.approx(covered / 1e9, abs=1e-6)

        plotter.close()
    finally:
        reg.stop()


def test_end_to_end_a_plot_opened_late_shows_the_whole_session(qapp, qtbot, tmp_path, monkeypatch):
    """Rows arrive long before any plot holds the module; a plot opened then loads the newest
    max_points rows first and backfills the rest, so its overview ends up drawing the session
    from its first row, shaded as loading meanwhile. Real kernels chained: file_tail source ->
    pipeline -> central storage -> the store's periodic worker -> plotter."""
    from blinkview.ui.widgets import plot_renderer
    from blinkview.ui.widgets.plotter import TelemetryPlotter

    # Small fetches, one a pass: the backfill takes several passes, so the loading state shows
    monkeypatch.setattr(history_module, "BACKFILL_FETCH_ROWS", 100)

    total = 1000
    burst = 50
    log_file = tmp_path / "app.log"
    log_file.write_bytes(b"prime\n")
    _write_e2e_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "telemetry_history_e2e_late", start=True)
    store = reg.telemetry_history
    store.max_points = 100
    store.backfill_max_fetches = 1
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        log_pool = reg.central.log_pool
        # In bursts, so the rows' timestamps (taken as the source reads them) span seconds
        for first in range(0, total, burst):
            with log_file.open("ab") as f:
                f.write("".join(f"sensor: {float(k)} {float(-k)}\n" for k in range(first, first + burst)).encode())
            time.sleep(0.1)
        qtbot.waitUntil(lambda: log_pool.latest_sequence() >= total, timeout=15_000)

        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(900, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)
        history = plotter.histories[module]

        loading_seen = []

        def complete():
            plotter.apply_updates(force=True)
            if not plotter.series_list:
                return False
            shading = [
                i for i in plotter.backend._no_data_items.get(plotter.backend.overview_plot(), []) if i.isVisible()
            ]
            if history.loading and shading:
                loading_seen.append(shading[0].toolTip() == plot_renderer.LOADING_TOOLTIP)
            _, y = plotter.series_list[0].drawn.overview_curve.getData()
            return not history.loading and y is not None and y.size and y.min() == 0.0

        qtbot.waitUntil(complete, timeout=30_000)
        assert loading_seen and all(loading_seen)

        series = plotter.series_list
        x, y = series[0].drawn.overview_curve.getData()
        assert (y.min(), y.max()) == (0.0, total - 1.0)
        _, y1 = series[1].drawn.overview_curve.getData()
        assert (y1.min(), y1.max()) == (-(total - 1.0), 0.0)
        with history.lock:
            covered = history.covered_from_ns()
            assert history.size == 100
            assert history.ring_oldest_ns() - covered > 1_000_000_000
        assert x[0] * 1e9 == pytest.approx(covered, abs=2_000)
        assert history.gaps == ()

        # Done: what lies before the session's first row is shaded as never loaded
        items = [item for item in plotter.backend._no_data_items[plotter.backend.overview_plot()] if item.isVisible()]
        assert len(items) == 1
        assert items[0].toolTip() == plot_renderer.NO_DATA_TOOLTIP
        assert items[0].getRegion()[1] == pytest.approx(covered / 1e9, abs=1e-6)

        plotter.close()
    finally:
        reg.stop()


def test_end_to_end_modules_are_fetched_at_their_plots_rates_just_before_each_redraw(
    qapp, qtbot, tmp_path, monkeypatch
):
    """The real worker (registry started) with real kernels chained: file_tail source -> pipeline
    -> central storage -> store -> two plots in tabs, ticked like the main window does. `sensor`
    is in the shown 5 Hz plot and the hidden one, `aux` only in the hidden one: sensor is fetched
    5 times a second, each fetch just before the shown plot's redraw; aux about once a second."""
    from qtpy.QtCore import QTimer
    from qtpy.QtWidgets import QTabWidget

    from blinkview.ui.widgets.plotter import TelemetryPlotter

    log_file = tmp_path / "app.log"
    log_file.write_bytes(b"prime\n")
    _write_e2e_profile(tmp_path, log_file)
    reg = make_real_registry(tmp_path, "telemetry_history_e2e_cadence", start=True)
    store = reg.telemetry_history

    fetches = {}
    real_feed = store._feed

    def feed(entry, latest_seq, now_ns):
        rows = real_feed(entry, latest_seq, now_ns)
        fetches.setdefault(entry.module_id, []).append(time.perf_counter())
        return rows

    monkeypatch.setattr(store, "_feed", feed)

    stop = threading.Event()

    def writer():
        k = 0
        while not stop.is_set():
            with log_file.open("ab") as f:
                f.write(f"sensor: {float(k)} {float(-k)}\naux: {float(k)}\n".encode())
            k += 1
            time.sleep(0.01)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    timer = None
    try:
        device = reg.id_registry.get_device("demo")
        sensor, aux = device.get_module("sensor"), device.get_module("aux")
        tabs = QTabWidget()
        qtbot.addWidget(tabs)
        shown = TelemetryPlotter(make_real_gui_context(reg))
        shown.modules = [sensor]
        shown._on_freq_changed("5 Hz")
        hidden = TelemetryPlotter(make_real_gui_context(reg))
        hidden.modules = [sensor, aux]
        hidden._on_freq_changed("5 Hz")
        tabs.addTab(shown, "shown")
        tabs.addTab(hidden, "hidden")
        tabs.resize(900, 600)
        tabs.show()
        qtbot.waitExposed(tabs)

        redraws = []
        real_apply = shown.apply_updates

        def apply_updates(force=False):
            # The plot's own tick redraws as well as the heartbeat: count either's
            before = shown._last_update_ns
            real_apply(force)
            if shown._last_update_ns != before:
                redraws.append(time.perf_counter())

        shown.apply_updates = apply_updates

        def tick():
            for plot in (shown, hidden):
                plot.apply_updates()

        timer = QTimer()
        timer.timeout.connect(tick)
        timer.start(16)

        def fed():
            held = shown.histories.get(sensor), hidden.histories.get(aux)
            return all(h is not None and h.size > 0 for h in held)

        qtbot.waitUntil(fed, timeout=15_000)
        qtbot.wait(1000)
        window_start = time.perf_counter()
        fetches.clear()
        redraws.clear()
        qtbot.wait(3000)
        window = time.perf_counter() - window_start
    finally:
        if timer is not None:
            timer.stop()
        stop.set()
        thread.join(5)

    try:
        history = shown.histories[sensor]
        assert history.hold_intervals == {200_000_000: 1, history_module.HIDDEN_HOLD_INTERVAL_NS: 1}
        assert hidden.histories[aux].hold_intervals == {history_module.HIDDEN_HOLD_INTERVAL_NS: 1}
        sensor_rate = len(fetches[sensor.id]) / window
        aux_rate = len(fetches.get(aux.id, [])) / window
        assert 4.0 <= sensor_rate <= 6.5, fetches
        assert 0.6 <= aux_rate <= 1.7, fetches
        assert history.gaps == ()

        # Each redraw follows a fetch of its module by about the lead, not up to a whole interval
        times = np.array(fetches[sensor.id])
        since_fetch = []
        for t in redraws:
            before = times[times <= t]
            if before.size:
                since_fetch.append(t - before[-1])
        assert len(since_fetch) >= 10
        assert float(np.median(since_fetch)) < 0.08, since_fetch
        assert float(np.percentile(since_fetch, 80)) < 0.12, since_fetch
    finally:
        shown.close()
        hidden.close()
        assert store.held_module_ids() == []
        reg.stop()


def test_end_to_end_a_zoom_into_old_time_draws_the_raw_rows_the_worker_fetched(qapp, qtbot, tmp_path):
    """Phase 4 with real kernels chained: file_tail source -> pipeline -> central storage -> the
    store's periodic worker (registry started) -> a shown plot. Zoomed in on time the ring no
    longer holds, finer than the pyramid, the plot draws the raw rows a window request brought,
    in LIVE and in REPLAY following the playhead; the UI thread never fetches."""
    from blinkview.core.numpy_log import fetch_telemetry_before
    from blinkview.ui.widgets.plotter import SOURCE_WINDOW, TelemetryPlotter

    log_file = tmp_path / "app.log"
    log_file.write_bytes(b"prime\n")
    _write_e2e_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "telemetry_history_e2e_window", start=True)
    reg.telemetry_history.max_points = 200
    main_thread = threading.get_ident()
    fetch_threads = []
    real_fetch = history_module.fetch_telemetry_window

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        fetch_threads.append(threading.get_ident())
        with real_fetch(*args, **kwargs) as batch:
            yield batch

    history_module.fetch_telemetry_window = fetch
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(900, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)

        total = 3000
        burst = 50
        history = plotter.histories[module]
        for first in range(0, total, burst):
            with log_file.open("ab") as f:
                f.write("".join(f"sensor: {float(k)} {float(-k)}\n" for k in range(first, first + burst)).encode())
            if first == 0:
                qtbot.waitUntil(lambda: history.num_channels > 0, timeout=10_000)
            time.sleep(0.02)

        def folded():
            values = _rows(history)[1] if history.num_channels else None
            return values is not None and values.size and values[-1, 0] == total - 1 and not history.fills

        qtbot.waitUntil(folded, timeout=20_000)

        # Every row of the module, oldest first, read here only to know what the plot must draw
        workspace = np.zeros(64)
        with fetch_telemetry_before(
            reg.system_ctx.array_pool,
            reg.central.log_pool,
            module.id,
            SEQ_NONE,
            int(reg.central.log_pool.latest_sequence()),
            2,
            workspace,
            total + 10,
            1 << 40,
            np.zeros(module.id + 1, dtype=dtypes.LEVEL_TYPE),
        ) as (batch, _):
            every_row = TelemetryBufferBundle(
                x_data=batch.times.copy(),
                x_data_int64=batch.times_int64.copy(),
                y_data=np.asfortranarray(batch.values),
                data_start=0,
                data_size=batch.times.size,
            )
        all_ns = every_row.x_data_int64
        assert every_row.data_size == total
        with history.lock:
            ring_oldest = history.ring_oldest_ns()
        lo_ns, hi_ns = int(all_ns[500]), int(all_ns[900])
        assert hi_ns < ring_oldest
        assert hi_ns - lo_ns < 500_000_000  # finer than the pyramid's finest level at 900 px

        plotter.apply_updates(force=True)
        series = plotter.series_list[0]

        def drawn_from_window():
            # What the plot draws must be the downsample of every raw row of the view
            plotter.apply_updates()
            if series._drawn_kind != SOURCE_WINDOW:
                return False
            t_min, t_max = series.drawn.plot_item.viewRange()[0]
            out_x, out_y = np.zeros(50_000), np.zeros(50_000)
            n, _, _ = nb_slice_and_downsample(
                every_row,
                0,
                out_x,
                out_y,
                t_min,
                t_max,
                plotter._get_target_resolution(series.drawn.plot_item),
                PLOT_INTERPOLATION_MODE_LINEAR,
            )
            x, y = series.drawn.curve.getData()
            return n > 10 and np.array_equal(y, out_y[:n]) and np.array_equal(x, out_x[:n])

        plotter.set_autoscroll(False)
        zoomed_at = time.perf_counter()
        series.drawn.plot_item.setXRange(lo_ns / 1e9, hi_ns / 1e9, padding=0)
        plotter.backend._on_main_plot_range_changed()
        qtbot.waitUntil(drawn_from_window, timeout=10_000)
        assert time.perf_counter() - zoomed_at < 2.0

        # REPLAY, following the playhead over old rows with a 0.2 s view
        plotter.view_duration = 0.2
        plotter.set_follow_mode("scroll")
        clock = reg.playback_clock
        clock.tick(reg.now_ns())
        for k in (700, 1200, 1700):
            if clock.mode is PlaybackMode.REPLAY:
                clock.seek(int(all_ns[k]))
            else:
                clock.enter_replay(int(all_ns[k]))
            plotter.apply_updates(force=True)
            qtbot.waitUntil(drawn_from_window, timeout=10_000)

        assert fetch_threads and main_thread not in fetch_threads
        plotter.close()
        assert reg.telemetry_history._windows_snapshot == ()
    finally:
        history_module.fetch_telemetry_window = real_fetch
        reg.stop()


def test_end_to_end_an_old_coarse_view_of_a_fast_module_is_drawn_from_a_fold(qapp, qtbot, tmp_path):
    """Phase 5 with real kernels chained: file_tail source -> pipeline (the rows' own Unix-ns
    timestamps) -> central storage -> the store's periodic worker (registry started) -> a shown
    plot. A 60 s view of a 2 kHz module, older than the shared pyramid resolves (its rings cut to
    64 buckets: the level a 60 s view reads then reaches ~17 s back, as it reaches ~36 min back at
    C = 8192), with 120 000 rows, more than a window holds: drawn from the range the worker
    folded, equal to rendering a pyramid of every row; the UI thread never fetches."""
    from blinkview.ops.telemetry_pyramid import allocate_pyramid, nb_pyramid_fold
    from blinkview.ui.widgets.plotter import SOURCE_FOLD, SOURCE_PYRAMID, TelemetryPlotter

    log_file = tmp_path / "app.log"
    log_file.write_bytes(b"prime\n")
    _write_e2e_profile(
        tmp_path,
        log_file,
        steps=[
            {"type": "timestamp_integer", "unix_timestamp": True, "precision": 3},
            {"type": "module_name_normalizer"},
        ],
    )

    reg = make_real_registry(tmp_path, "telemetry_history_e2e_fold", start=True)
    store = reg.telemetry_history
    store.pyramid_buckets = 64
    main_thread = threading.get_ident()
    fold_threads = []
    real_fetch = history_module.fetch_telemetry_before

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        if args[7] == history_module.FOLD_FETCH_ROWS:
            fold_threads.append(threading.get_ident())
        with real_fetch(*args, **kwargs) as result:
            yield result

    history_module.fetch_telemetry_before = fetch
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(900, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)

        spacing = 500_000  # 2 kHz
        total = 240 * 2000  # 4 min
        base = time.time_ns() - total * spacing - 5 * SEC
        history = plotter.histories[module]
        chunk = 40_000
        for first in range(0, total, chunk):
            lines = []
            for k in range(first, first + chunk):
                v = (k * 7919) % 1000
                lines.append(f"{base + k * spacing} sensor: {v} {-v}\n")
            with log_file.open("ab") as f:
                f.write("".join(lines).encode())
            time.sleep(0.02)

        def stored():
            return int(reg.central.log_pool.get_counts()[0]) >= total

        qtbot.waitUntil(stored, timeout=60_000)
        qtbot.waitUntil(lambda: history.num_channels and not history.fills, timeout=60_000)

        workspace = np.zeros(64)
        with real_fetch(
            reg.system_ctx.array_pool,
            reg.central.log_pool,
            module.id,
            SEQ_NONE,
            int(reg.central.log_pool.latest_sequence()),
            2,
            workspace,
            total + 10,
            1 << 40,
            np.zeros(module.id + 1, dtype=dtypes.LEVEL_TYPE),
        ) as (batch, _):
            all_ns = batch.times_int64.copy()
            all_values = np.ascontiguousarray(batch.values.copy())
        assert all_ns.size == total
        assert np.array_equal(all_ns, base + np.arange(total, dtype=np.int64) * spacing)
        reference = allocate_pyramid(2, 8, 8192)
        nb_pyramid_fold(reference, all_ns, all_values)

        # 60 s, two minutes back
        lo_ns = base + 60 * SEC
        hi_ns = lo_ns + 60 * SEC

        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)
        series = plotter.series_list[0]
        series.drawn.plot_item.setXRange(lo_ns / 1e9, hi_ns / 1e9, padding=0)
        plotter.backend._on_main_plot_range_changed()
        assert series._drawn_kind == SOURCE_PYRAMID  # until the fold comes, shaded as loading
        blocky_x = series.drawn.curve.getData()[0]
        zoomed_at = time.perf_counter()
        (t_min, t_max), _ = series.drawn.plot_item.viewRange()
        num_px = plotter._get_target_resolution(series.drawn.plot_item)
        ref_x, ref_y = np.zeros(50_000), np.zeros(50_000)
        n, _, _ = history_module.nb_pyramid_render(
            reference, 0, ref_x, ref_y, int(round(t_min * 1e9)), int(round(t_max * 1e9)), num_px, 0, False
        )
        ref_x, ref_y = ref_x[:n], ref_y[:n]

        def drawn_from_fold():
            plotter.apply_updates()
            fold = plotter.fold_windows.get(module)
            if series._drawn_kind != SOURCE_FOLD or fold is None or fold.pending or fold.folding:
                return False
            x, y = series.drawn.curve.getData()
            return x.size == n and np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6

        qtbot.waitUntil(drawn_from_fold, timeout=20_000)
        assert time.perf_counter() - zoomed_at < 10.0
        # The feed has stopped, so the row rate fell and a window was tried first: it came back
        # holding a fraction of the view, and the fold took over
        window = plotter.windows.get(module)
        assert window is None or not window.holds(lo_ns, hi_ns, plotter._session_generation)

        # Every render bin drawn, with its first, min, max and last value: a bin per pixel or two
        per_px = -(-int(round((t_max - t_min) * 1e9)) // num_px)
        bin_ns = 1 << (per_px - 1).bit_length()
        bins = np.unique(np.floor(ref_x * 1e9 / bin_ns)).size
        assert bins >= 60 * SEC // bin_ns and bins >= num_px // 2
        assert n >= 4 * (bins - 2)
        # The pyramid drew the same view from buckets 16 times as wide
        assert blocky_x.size * 8 < n
        assert fold_threads and main_thread not in fold_threads
        plotter.close()
        assert store._fold_windows_snapshot == ()
    finally:
        history_module.fetch_telemetry_before = real_fetch
        reg.stop()
