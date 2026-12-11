# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Min/max pyramid of a module's telemetry (wiki:plans/plot-history-pyramid.md, "The pyramid").

Level k buckets are 2^(PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * k) ns wide, edges on multiples
of the width since time 0, so a bucket never changes which samples it holds. Each level is a ring
keyed by absolute bucket number. A bucket keeps, per channel, its min, max, first and last value
and whether the min came first; per module, its sample count and the times of its first and last
sample. Merging two buckets needs to know which one is older, and those times tell it, so folding
older rows in later (a backfill) gives the same buckets as appending them in order."""

import numpy as np

from blinkview.core import dtypes
from blinkview.core.numba_config import app_njit
from blinkview.core.types.telemetry import TelemetryPyramid

# 2^20 ns, ~1.05 ms: finer than that the raw ring draws a view (a pixel holds less than a bucket)
PYRAMID_LEVEL0_SHIFT = 20
# x4 per level: a coarser level replaces a finer one at most 4 buckets per render bin
PYRAMID_LEVEL_SHIFT = 2
# Level 11 covers about a year at 8192 buckets: a module whose timestamps span more (a bogus
# epoch-0 row next to real ones) keeps the newest part.
PYRAMID_MAX_LEVELS = 12
# Slots per level. To measure: it trades memory against how much of a wide view falls back to the
# next coarser level.
PYRAMID_BUCKETS = 8192

PYRAMID_EMPTY_ID = -(2**63)
_INT64_MAX = 2**63 - 1
# Points one render bin can write: a held value (step series), first, min, max, last
_POINTS_PER_BIN = 5
# Points outside the bins: the neighbour on each side and the right-edge cap
_EDGE_POINTS = 8


def pyramid_level_width_ns(level: int) -> int:
    return 1 << (PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level)


def pyramid_levels_for_span(span_ns: int, buckets: int) -> int:
    """Levels a history `span_ns` long needs: level k joins before the history touches more
    buckets of level k - 1 than its ring has slots, so that level still holds all of it then."""
    levels = 1
    while levels < PYRAMID_MAX_LEVELS and span_ns > (buckets - 1) * pyramid_level_width_ns(levels - 1):
        levels += 1
    return levels


def allocate_pyramid(num_channels: int, n_levels: int, buckets: int = PYRAMID_BUCKETS) -> TelemetryPyramid:
    rows = n_levels * buckets + PYRAMID_MAX_LEVELS + 1
    ids = np.full(rows, PYRAMID_EMPTY_ID, dtype=dtypes.TS_TYPE)
    bounds = np.array([_INT64_MAX, PYRAMID_EMPTY_ID], dtype=dtypes.TS_TYPE)
    return TelemetryPyramid(
        ids=ids,
        counts=np.zeros(rows, dtype=np.int64),
        t_first=np.zeros(rows, dtype=dtypes.TS_TYPE),
        t_last=np.zeros(rows, dtype=dtypes.TS_TYPE),
        mn=np.zeros((rows, num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE),
        mx=np.zeros((rows, num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE),
        first=np.zeros((rows, num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE),
        last=np.zeros((rows, num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE),
        min_first=np.zeros((rows, num_channels), order="F", dtype=np.uint8),
        level_max=np.full(PYRAMID_MAX_LEVELS, PYRAMID_EMPTY_ID, dtype=dtypes.TS_TYPE),
        bounds=bounds,
        buckets=buckets,
        n_levels=n_levels,
    )


def grow_pyramid(pyr: TelemetryPyramid, n_levels: int) -> TelemetryPyramid:
    """A copy of `pyr` with `n_levels` levels; the new ones are built from the finest level below
    them, which still holds the whole history (a level joins before the history outgrows the one
    under it). Not per batch: once per new level."""
    num_channels = pyr.mn.shape[1]
    grown = allocate_pyramid(num_channels, n_levels, pyr.buckets)
    held = pyr.n_levels * pyr.buckets
    for name in ("ids", "counts", "t_first", "t_last"):
        getattr(grown, name)[:held] = getattr(pyr, name)[:held]
    for name in ("mn", "mx", "first", "last", "min_first"):
        getattr(grown, name)[:held, :] = getattr(pyr, name)[:held, :]
    grown.level_max[:] = pyr.level_max
    grown.bounds[:] = pyr.bounds
    for level in range(pyr.n_levels, n_levels):
        nb_pyramid_build_level(grown, level)
    return grown


def copy_pyramid(src: TelemetryPyramid, dst=None) -> TelemetryPyramid:
    """`src`'s contents in `dst` when it has the same shape, else in a new pyramid; returns the
    copy."""
    if dst is None or dst.n_levels != src.n_levels or dst.buckets != src.buckets or dst.mn.shape != src.mn.shape:
        return grow_pyramid(src, src.n_levels)
    for name in ("ids", "counts", "t_first", "t_last", "mn", "mx", "first", "last", "min_first", "level_max", "bounds"):
        np.copyto(getattr(dst, name), getattr(src, name))
    return dst


def reset_pyramid(pyr: TelemetryPyramid):
    """Empties every level (a new session); the arrays and level count stay."""
    pyr.ids[:] = PYRAMID_EMPTY_ID
    pyr.level_max[:] = PYRAMID_EMPTY_ID
    pyr.bounds[0] = _INT64_MAX
    pyr.bounds[1] = PYRAMID_EMPTY_ID


def pyramid_covered_from_ns(pyr: TelemetryPyramid) -> int:
    """The oldest time the pyramid can draw: its oldest sample, or where the coarsest level's ring
    starts when the history outgrew it. 0 while empty."""
    if pyr.level_max[0] == PYRAMID_EMPTY_ID:
        return 0
    top = pyr.n_levels - 1
    shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * top
    ring_start = int(pyr.level_max[top] - pyr.buckets + 1) << shift
    return max(int(pyr.bounds[0]), ring_start)


def pyramid_render_level(span_ns: int, num_px: int) -> int:
    """The level nb_pyramid_render reads a view `span_ns` wide on `num_px` pixels from (before it
    is capped at the coarsest level held)."""
    num_px = max(int(num_px), 1)
    per_px = (int(span_ns) + num_px - 1) // num_px
    bin_shift = PYRAMID_LEVEL0_SHIFT
    while (1 << bin_shift) < per_px:
        bin_shift += 1
    return (bin_shift - PYRAMID_LEVEL0_SHIFT) // PYRAMID_LEVEL_SHIFT


def pyramid_view_level(span_ns: int, num_px: int) -> int:
    """pyramid_render_level without its floor at level 0: negative for a view finer than level 0
    per pixel, whose buckets would be finer than the shared pyramid's (a fold window's,
    core/telemetry_history.py)."""
    num_px = max(int(num_px), 1)
    per_px = max((int(span_ns) + num_px - 1) // num_px, 1)
    bin_shift = (per_px - 1).bit_length()
    return (bin_shift - PYRAMID_LEVEL0_SHIFT) // PYRAMID_LEVEL_SHIFT


def pyramid_exact_from_ns(pyr: TelemetryPyramid, level: int) -> int:
    """The oldest time nb_pyramid_render draws from `level`'s own buckets; older parts of a view
    come from a coarser level (nb_pyramid_segment_start's twin, for Python callers)."""
    shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level
    start = (int(pyr.level_max[level]) - pyr.buckets + 1) << shift
    if level + 1 < pyr.n_levels:
        up_shift = shift + PYRAMID_LEVEL_SHIFT
        start = -((-start) >> up_shift) << up_shift
    return start


@app_njit(inline="always")
def nb_pyramid_copy_row(pyr, dst, src):
    """Row src's aggregates into row dst; the caller sets dst's bucket id."""
    pyr.counts[dst] = pyr.counts[src]
    pyr.t_first[dst] = pyr.t_first[src]
    pyr.t_last[dst] = pyr.t_last[src]
    for c in range(pyr.mn.shape[1]):
        pyr.mn[dst, c] = pyr.mn[src, c]
        pyr.mx[dst, c] = pyr.mx[src, c]
        pyr.first[dst, c] = pyr.first[src, c]
        pyr.last[dst, c] = pyr.last[src, c]
        pyr.min_first[dst, c] = pyr.min_first[src, c]


@app_njit(inline="always")
def nb_pyramid_merge_row(pyr, dst, src):
    """Merges row src into row dst (both hold samples). Which one is older decides first, last,
    the tie rules and the min-before-max flag, as a scan over the samples in time order would: an
    earlier equal min or max wins. Rows whose times overlap (rows that arrived out of order) keep
    exact min and max and an approximate order."""
    src_tf = pyr.t_first[src]
    src_tl = pyr.t_last[src]
    dst_tf = pyr.t_first[dst]
    dst_tl = pyr.t_last[dst]
    src_newer = src_tf >= dst_tl
    src_older = (not src_newer) and src_tl <= dst_tf
    src_before = src_older or ((not src_newer) and src_tf < dst_tf)
    take_first = src_before
    take_last = src_newer or ((not src_older) and src_tl > dst_tl)

    for c in range(pyr.mn.shape[1]):
        s_mn = pyr.mn[src, c]
        s_mx = pyr.mx[src, c]
        d_mn = pyr.mn[dst, c]
        d_mx = pyr.mx[dst, c]
        if src_before:
            min_src = s_mn <= d_mn
            max_src = s_mx >= d_mx
        else:
            min_src = s_mn < d_mn
            max_src = s_mx > d_mx
        if min_src and max_src:
            pyr.min_first[dst, c] = pyr.min_first[src, c]
        elif min_src:
            pyr.min_first[dst, c] = 1 if src_before else 0
        elif max_src:
            pyr.min_first[dst, c] = 0 if src_before else 1
        if min_src:
            pyr.mn[dst, c] = s_mn
        if max_src:
            pyr.mx[dst, c] = s_mx
        if take_first:
            pyr.first[dst, c] = pyr.first[src, c]
        if take_last:
            pyr.last[dst, c] = pyr.last[src, c]

    pyr.counts[dst] += pyr.counts[src]
    if src_tf < dst_tf:
        pyr.t_first[dst] = src_tf
    if src_tl > dst_tl:
        pyr.t_last[dst] = src_tl


@app_njit(inline="always")
def nb_pyramid_store(pyr, level, row):
    """Folds pending row `row` (a level-`level` bucket) into that level's ring. A slot holding an
    older bucket is reused; one holding a newer bucket means the ring has moved past this one,
    which then lives on in the coarser levels only."""
    bucket = pyr.ids[row]
    slot = level * pyr.buckets + (bucket & (pyr.buckets - 1))
    held = pyr.ids[slot]
    if held == bucket:
        nb_pyramid_merge_row(pyr, slot, row)
    elif held == PYRAMID_EMPTY_ID or held < bucket:
        nb_pyramid_copy_row(pyr, slot, row)
        pyr.ids[slot] = bucket
        if pyr.level_max[level] == PYRAMID_EMPTY_ID or bucket > pyr.level_max[level]:
            pyr.level_max[level] = bucket


@app_njit(inline="always")
def nb_pyramid_flush(pyr, level):
    """Stores the pending bucket of `level` and hands it up to the next level's pending bucket.
    When that one holds a different bucket, it goes first, and so on up the chain."""
    pend = pyr.n_levels * pyr.buckets
    top = level
    while (
        top + 1 < pyr.n_levels
        and pyr.ids[pend + top + 1] != PYRAMID_EMPTY_ID
        and pyr.ids[pend + top + 1] != (pyr.ids[pend + top] >> PYRAMID_LEVEL_SHIFT)
    ):
        top += 1
    for q in range(top, level - 1, -1):
        row = pend + q
        nb_pyramid_store(pyr, q, row)
        if q + 1 < pyr.n_levels:
            up = row + 1
            parent = pyr.ids[row] >> PYRAMID_LEVEL_SHIFT
            if pyr.ids[up] == parent:
                nb_pyramid_merge_row(pyr, up, row)
            else:
                nb_pyramid_copy_row(pyr, up, row)
                pyr.ids[up] = parent
        pyr.ids[row] = PYRAMID_EMPTY_ID


@app_njit()
def nb_pyramid_fold(pyr, times_int64, values):
    """Folds rows (times in ns, values (rows, channels)) into every level. Rows of one level-0
    bucket are gathered first and each coarser level takes a whole finer bucket at a time, so the
    coarser levels cost little per row. Allocation-free."""
    n = times_int64.shape[0]
    if n == 0:
        return
    pend = pyr.n_levels * pyr.buckets
    scratch = pend + PYRAMID_MAX_LEVELS
    num_channels = pyr.mn.shape[1]

    oldest = pyr.bounds[0]
    newest = pyr.bounds[1]
    for i in range(n):
        t = times_int64[i]
        if t < oldest:
            oldest = t
        if t > newest:
            newest = t
        bucket = t >> PYRAMID_LEVEL0_SHIFT

        if pyr.ids[pend] == bucket and t >= pyr.t_last[pend]:
            # In time order (the usual case): an extreme replaces the held one only when strictly
            # beyond it, as the earlier one came first.
            pyr.counts[pend] += 1
            pyr.t_last[pend] = t
            for c in range(num_channels):
                v = values[i, c]
                if v < pyr.mn[pend, c]:
                    pyr.mn[pend, c] = v
                    pyr.min_first[pend, c] = 0
                elif v > pyr.mx[pend, c]:
                    pyr.mx[pend, c] = v
                    pyr.min_first[pend, c] = 1
                pyr.last[pend, c] = v
            continue

        # A new bucket starts in the pending row itself; a row older than the pending bucket's
        # newest goes through the scratch row and a full merge.
        row = pend
        if pyr.ids[pend] == bucket:
            row = scratch
        elif pyr.ids[pend] != PYRAMID_EMPTY_ID:
            nb_pyramid_flush(pyr, 0)
        pyr.counts[row] = 1
        pyr.t_first[row] = t
        pyr.t_last[row] = t
        for c in range(num_channels):
            v = values[i, c]
            pyr.mn[row, c] = v
            pyr.mx[row, c] = v
            pyr.first[row, c] = v
            pyr.last[row, c] = v
            pyr.min_first[row, c] = 1
        if row == scratch:
            nb_pyramid_merge_row(pyr, pend, scratch)
        else:
            pyr.ids[pend] = bucket
    pyr.bounds[0] = oldest
    pyr.bounds[1] = newest

    # A later fold merges into the same buckets, so nothing stays pending between calls
    for level in range(pyr.n_levels):
        if pyr.ids[pend + level] != PYRAMID_EMPTY_ID:
            nb_pyramid_flush(pyr, level)


@app_njit()
def nb_pyramid_build_level(pyr, level):
    """Builds level `level` from level `level - 1`, which holds every bucket of the history."""
    buckets = pyr.buckets
    src_base = (level - 1) * buckets
    for s in range(buckets):
        src = src_base + s
        child = pyr.ids[src]
        if child == PYRAMID_EMPTY_ID:
            continue
        bucket = child >> PYRAMID_LEVEL_SHIFT
        slot = level * buckets + (bucket & (buckets - 1))
        held = pyr.ids[slot]
        if held == bucket:
            nb_pyramid_merge_row(pyr, slot, src)
        elif held == PYRAMID_EMPTY_ID or held < bucket:
            nb_pyramid_copy_row(pyr, slot, src)
            pyr.ids[slot] = bucket
        else:
            continue
        if pyr.level_max[level] == PYRAMID_EMPTY_ID or bucket > pyr.level_max[level]:
            pyr.level_max[level] = bucket


@app_njit(inline="always")
def nb_pyramid_segment_start(pyr, level):
    """Oldest time level `level` draws: where its ring's exact part starts, rounded up to the next
    level's bucket edge so the two levels meet on a bucket edge of both. The coarsest level draws
    from its ring's start."""
    shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level
    start = (pyr.level_max[level] - pyr.buckets + 1) << shift
    if level + 1 < pyr.n_levels:
        up_shift = shift + PYRAMID_LEVEL_SHIFT
        start = -((-start) >> up_shift) << up_shift
    return start


@app_njit()
def nb_pyramid_find_prev(pyr, level, t_ns, floor_ns):
    """Row of the newest bucket, at `level` or coarser, that ends before t_ns, or -1. A bucket
    holding rows from before floor_ns (a plot's Clear) ends the search."""
    oldest = pyr.bounds[0]
    for k in range(level, pyr.n_levels):
        shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * k
        lowest = pyr.level_max[k] - pyr.buckets + 1
        oldest_bucket = oldest >> shift
        if oldest_bucket > lowest:
            lowest = oldest_bucket
        bucket = (t_ns - 1) >> shift
        steps = 0
        while bucket >= lowest and steps < pyr.buckets:
            row = k * pyr.buckets + (bucket & (pyr.buckets - 1))
            if pyr.ids[row] == bucket:
                if pyr.t_first[row] < floor_ns:
                    return -1
                if pyr.t_last[row] < t_ns:
                    return row
            bucket -= 1
            steps += 1
        if bucket < oldest_bucket:
            return -1
    return -1


@app_njit()
def nb_pyramid_find_next(pyr, level, t_ns):
    """Row of the oldest bucket at `level` that starts at or after t_ns, or -1."""
    shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * level
    bucket = t_ns >> shift
    newest = pyr.level_max[level]
    steps = 0
    while bucket <= newest and steps < pyr.buckets:
        row = level * pyr.buckets + (bucket & (pyr.buckets - 1))
        if pyr.ids[row] == bucket and pyr.t_first[row] >= t_ns:
            return row
        bucket += 1
        steps += 1
    return -1


@app_njit(inline="always")
def nb_pyramid_emit_bin(out_x, out_y, out_idx, count, t_first, t_last, first, a, b, last):
    """A render bin's first, min and max (in the order they came) and last value, each once."""
    out_x[out_idx] = t_first / 1e9
    out_y[out_idx] = first
    out_idx += 1
    if count == 1:
        return out_idx
    if count >= 3:
        dt = t_last - t_first
        out_x[out_idx] = (t_first + dt / 3.0) / 1e9
        out_y[out_idx] = a
        out_idx += 1
        out_x[out_idx] = (t_first + 2.0 * dt / 3.0) / 1e9
        out_y[out_idx] = b
        out_idx += 1
    out_x[out_idx] = t_last / 1e9
    out_y[out_idx] = last
    return out_idx + 1


@app_njit()
def nb_pyramid_render(pyr, col_idx, out_x, out_y, t_min_ns, t_max_ns, num_px, floor_ns, discrete):
    """Draws channel col_idx over [t_min_ns, t_max_ns] on num_px pixels: render bins one power of
    two ns wide, at least the view's span per pixel, merged from the finest level whose buckets fit
    in a bin. Older parts of the view than that level still holds come from the next coarser one.
    Each bin writes its first, min, max and last value in time order, as nb_minmax_downsample_
    inplace does with raw samples; a step (discrete) series also holds the previous bin's value
    up to the next. Buckets with rows from before floor_ns are left out. Returns (points, y_min,
    y_max)."""
    n_levels = pyr.n_levels
    if n_levels == 0 or t_max_ns <= t_min_ns or pyr.level_max[0] == PYRAMID_EMPTY_ID:
        return 0, 0.0, 0.0

    max_out = min(out_x.shape[0], out_y.shape[0])
    max_bins = (max_out - _EDGE_POINTS) // _POINTS_PER_BIN - 2
    if max_bins < 1:
        return 0, 0.0, 0.0
    if num_px > max_bins:
        num_px = max_bins
    if num_px < 1:
        num_px = 1

    per_px = (t_max_ns - t_min_ns + num_px - 1) // num_px
    bin_shift = PYRAMID_LEVEL0_SHIFT
    while (np.int64(1) << bin_shift) < per_px:
        bin_shift += 1
    level = (bin_shift - PYRAMID_LEVEL0_SHIFT) // PYRAMID_LEVEL_SHIFT
    if level > n_levels - 1:
        level = n_levels - 1

    data_lo = pyr.bounds[0]
    data_hi = pyr.bounds[1]
    view_lo = t_min_ns if t_min_ns > data_lo else data_lo
    view_hi = t_max_ns if t_max_ns < data_hi else data_hi

    out_idx = 0
    y_min = np.inf
    y_max = -np.inf
    have_prev = False
    prev_last = 0.0

    # Oldest bucket edge drawn: the left neighbour is searched for before it
    drawn_lo = view_hi + 1
    # Newest bucket edge drawn, at the level it was drawn from: the right neighbour comes after it
    drawn_hi = view_lo
    drawn_hi_level = level

    agg_open = False
    agg_bin = np.int64(0)
    agg_count = np.int64(0)
    agg_tf = np.int64(0)
    agg_tl = np.int64(0)
    agg_first = 0.0
    agg_last = 0.0
    agg_mn = 0.0
    agg_mx = 0.0
    agg_min_first = True

    if view_lo <= view_hi:
        # Old to new: coarsest level first, each serving the times below the next finer one's
        seg_hi = view_hi + 1
        k_hi = n_levels - 1
        for k in range(level, n_levels):
            # The levels above k are needed only if k's ring starts after the view does
            if nb_pyramid_segment_start(pyr, k) <= view_lo:
                k_hi = k
                break
        for k in range(k_hi, level - 1, -1):
            seg_lo = nb_pyramid_segment_start(pyr, k) if k < k_hi or k_hi == n_levels - 1 else view_lo
            seg_hi = view_hi + 1 if k == level else nb_pyramid_segment_start(pyr, k - 1)
            if seg_lo < view_lo:
                seg_lo = view_lo
            if seg_hi > view_hi + 1:
                seg_hi = view_hi + 1
            if seg_lo >= seg_hi:
                continue
            w_shift = PYRAMID_LEVEL0_SHIFT + PYRAMID_LEVEL_SHIFT * k
            eff_shift = bin_shift if bin_shift > w_shift else w_shift
            base = k * pyr.buckets
            mask = pyr.buckets - 1
            b_lo = seg_lo >> w_shift
            b_hi = (seg_hi - 1) >> w_shift
            if (b_lo << w_shift) < drawn_lo:
                drawn_lo = b_lo << w_shift
            if ((b_hi + 1) << w_shift) > drawn_hi:
                drawn_hi = (b_hi + 1) << w_shift
                drawn_hi_level = k
            for bucket in range(b_lo, b_hi + 1):
                row = base + (bucket & mask)
                if pyr.ids[row] != bucket or pyr.t_first[row] < floor_ns:
                    continue
                rbin = ((bucket << w_shift) >> eff_shift) << eff_shift
                b_mn = pyr.mn[row, col_idx]
                b_mx = pyr.mx[row, col_idx]
                if agg_open and rbin == agg_bin:
                    # Buckets come oldest first: a later equal extreme doesn't replace the earlier
                    min_new = b_mn < agg_mn
                    max_new = b_mx > agg_mx
                    if min_new and max_new:
                        agg_min_first = pyr.min_first[row, col_idx] != 0
                    elif min_new:
                        agg_min_first = False
                    elif max_new:
                        agg_min_first = True
                    if min_new:
                        agg_mn = b_mn
                    if max_new:
                        agg_mx = b_mx
                    agg_last = pyr.last[row, col_idx]
                    agg_tl = pyr.t_last[row]
                    agg_count += pyr.counts[row]
                    continue

                if agg_open:
                    if discrete and have_prev:
                        out_x[out_idx] = agg_tf / 1e9
                        out_y[out_idx] = prev_last
                        out_idx += 1
                    a = agg_mn if agg_min_first else agg_mx
                    b = agg_mx if agg_min_first else agg_mn
                    out_idx = nb_pyramid_emit_bin(
                        out_x, out_y, out_idx, agg_count, agg_tf, agg_tl, agg_first, a, b, agg_last
                    )
                    if agg_mn < y_min:
                        y_min = agg_mn
                    if agg_mx > y_max:
                        y_max = agg_mx
                    have_prev = True
                    prev_last = agg_last
                elif not have_prev:
                    # The first bin: the line comes in from the newest bucket before the view
                    left = nb_pyramid_find_prev(pyr, level, drawn_lo, floor_ns)
                    if left >= 0:
                        prev_last = pyr.last[left, col_idx]
                        have_prev = True
                        if discrete:
                            out_x[out_idx] = t_min_ns / 1e9
                        else:
                            out_x[out_idx] = pyr.t_last[left] / 1e9
                        out_y[out_idx] = prev_last
                        out_idx += 1
                        if prev_last < y_min:
                            y_min = prev_last
                        if prev_last > y_max:
                            y_max = prev_last

                agg_open = True
                agg_bin = rbin
                agg_count = pyr.counts[row]
                agg_tf = pyr.t_first[row]
                agg_tl = pyr.t_last[row]
                agg_first = pyr.first[row, col_idx]
                agg_last = pyr.last[row, col_idx]
                agg_mn = b_mn
                agg_mx = b_mx
                agg_min_first = pyr.min_first[row, col_idx] != 0

    if agg_open:
        if discrete and have_prev:
            out_x[out_idx] = agg_tf / 1e9
            out_y[out_idx] = prev_last
            out_idx += 1
        a = agg_mn if agg_min_first else agg_mx
        b = agg_mx if agg_min_first else agg_mn
        out_idx = nb_pyramid_emit_bin(out_x, out_y, out_idx, agg_count, agg_tf, agg_tl, agg_first, a, b, agg_last)
        if agg_mn < y_min:
            y_min = agg_mn
        if agg_mx > y_max:
            y_max = agg_mx
        have_prev = True
        prev_last = agg_last
    else:
        # No bucket in the view: a step series still shows the value it holds across it
        left = nb_pyramid_find_prev(pyr, level, t_min_ns if t_min_ns < data_hi + 1 else data_hi + 1, floor_ns)
        if left < 0:
            return 0, 0.0, 0.0
        prev_last = pyr.last[left, col_idx]
        have_prev = True
        y_min = prev_last
        y_max = prev_last
        if discrete:
            out_x[out_idx] = t_min_ns / 1e9
        else:
            out_x[out_idx] = pyr.t_last[left] / 1e9
        out_y[out_idx] = prev_last
        out_idx += 1
        drawn_hi = t_max_ns
        drawn_hi_level = level

    # The line goes on to the oldest bucket after the view
    right = nb_pyramid_find_next(pyr, drawn_hi_level, drawn_hi)
    if right >= 0:
        if discrete:
            out_x[out_idx] = t_max_ns / 1e9
            out_y[out_idx] = prev_last
        else:
            out_x[out_idx] = pyr.t_first[right] / 1e9
            out_y[out_idx] = pyr.first[right, col_idx]
            if out_y[out_idx] < y_min:
                y_min = out_y[out_idx]
            if out_y[out_idx] > y_max:
                y_max = out_y[out_idx]
        out_idx += 1

    return out_idx, y_min, y_max
