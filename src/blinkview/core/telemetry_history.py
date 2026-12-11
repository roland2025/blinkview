# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Shared per-module telemetry history for plots (wiki:plans/plot-history-pyramid.md).

One TelemetryHistoryStore per registry. A plot acquires the modules it shows; one background
worker does every log_pool read for them and folds the rows into each module's raw ring and
min/max pyramid, so several plots of one module share one fetch, and the UI thread never fetches.
The raw ring holds the newest max_points rows; the pyramid the module's whole history in the
session, at a resolution that falls with age: the worker loads the newest rows first, then
backfills the older ones (and the spans a pass that fell behind skipped) at a bounded share of its
time. Each module is fetched as often as the plots holding it redraw, not at a fixed rate: many
small fetches cost more than a few big ones (plot-history-store-phase-1-cpu-a-b-in-the-real-app).

Where neither the ring nor the pyramid can draw a view at its resolution (zoomed in on older time
than the ring holds, in LIVE or REPLAY), a plot asks the same worker for that view's raw rows
through a TelemetryWindow, or, when the view has more rows than a window holds, for a
TelemetryFoldWindow: the view's range folded into buckets of its own resolution. The UI thread
never reads log_pool.
"""

import threading
import time
from typing import TYPE_CHECKING, Callable, Optional

import numpy as np

from blinkview.core import dtypes
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.numpy_log import (
    allocate_discovery_workspace,
    allocate_telemetry_workspace,
    fetch_telemetry_before,
    fetch_telemetry_window,
    get_telemetry_anchor,
)
from blinkview.core.types.log_batch import TelemetryBatch
from blinkview.core.types.telemetry import TelemetryBufferBundle, TelemetryPyramid
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.telemetry import nb_fast_insert_mirrored_buffer
from blinkview.ops.telemetry_pyramid import (
    PYRAMID_BUCKETS,
    PYRAMID_EMPTY_ID,
    PYRAMID_LEVEL0_SHIFT,
    allocate_pyramid,
    copy_pyramid,
    grow_pyramid,
    nb_pyramid_fold,
    nb_pyramid_render,
    pyramid_covered_from_ns,
    pyramid_exact_from_ns,
    pyramid_levels_for_span,
    pyramid_render_level,
    reset_pyramid,
)

if TYPE_CHECKING:
    from blinkview.core.array_pool import NumpyArrayPool
    from blinkview.core.numpy_log import CircularLogPool
    from blinkview.core.task_manager import TaskManager
    from blinkview.core.warmup import NumbaWarmupHelper

DEFAULT_MAX_POINTS = 50_000

# How often the worker fetches a module is set by its holders: each hold names the interval it
# needs the module's rows at (a plot: its redraw interval), and the fastest hold wins. A small
# fetch costs more per row than a big one, so a module isn't fetched more often than that.
# A hold that names no interval (a consumer other than a plot) gets the old fixed cadence.
DEFAULT_HOLD_INTERVAL_NS = 100_000_000

# A plot in a background tab draws nothing, but its module must still be fed: without the rows
# the pyramid would have a gap. Slow, since nobody waits for them.
HIDDEN_HOLD_INTERVAL_NS = 1_000_000_000

# Floor for a module's fetch interval: plots redraw at 60 Hz at most, and the GUI ticks no faster.
MIN_POLL_INTERVAL_NS = 1_000_000_000 // 60

# A module is fetched at least often enough that this share of max_points rows arrives between
# two fetches (at its observed row rate), so a fast module doesn't outrun the raw ring and leave
# gaps for the backfill to refill.
MAX_ROWS_SHARE_PER_FETCH = 0.5

# Fetches are due this long before a multiple of the interval: a plot redraws on those multiples
# (TelemetryPlotter.apply_updates), so it draws rows at most this old instead of up to a whole
# interval old. Covers a pass and the scheduler's wake-up lateness (a Windows timer tick).
POLL_LEAD_NS = 25_000_000

# A pass also fetches modules due within this much: the scheduler can wake a little early on
# another clock, and a separate pass for each would cost a dispatch each.
DUE_SLACK_NS = 2_000_000

# The worker's pass interval while nothing is held, nothing is due sooner, or a pass failed.
IDLE_INTERVAL_S = 1.0

# A module's row rate (for the max_points bound) follows a rise at once and a fall by this share
# per fetch: one quiet fetch between bursts must not let the next burst outrun the ring.
ROW_RATE_DECAY = 0.25

# Rows folded per lock hold: the UI thread waits at most one chunk's copy, not a whole backlog.
FOLD_CHUNK_ROWS = 16_384

# A failed discovery scans the whole pool backwards; a module without numeric rows (a text log
# dropped into a plot) would otherwise pay that every worker tick.
DISCOVERY_RETRY_NS = 500_000_000

# A view with at least this many ns per pixel is drawn from the pyramid: its finest buckets are
# then no wider than a pixel.
PYRAMID_MIN_NS_PER_PIXEL = 1 << PYRAMID_LEVEL0_SHIFT

# Gaps kept per module (ModuleHistory.gaps). Each is a worker pass behind by more than max_points
# rows of one module, > 500 k rows/s at the defaults.
MAX_GAPS = 64

# Share of wall time the worker spends loading older rows (wiki:plans/plot-history-pyramid.md,
# "Backfill"), however often the plots need passes: a backfill then takes as long with 1 Hz plots
# as with 60 Hz ones, and the worker stays under half a core.
BACKFILL_SHARE = 0.4

# The most backfill time one pass gets: a live fetch due during it is late by at most about this
# much.
BACKFILL_PASS_BUDGET_S = 0.04

# While a backfill has rows left, passes come at least this often, so it runs at its share when
# every held module is fetched slowly.
BACKFILL_TICK_NS = 100_000_000

# Module rows per backfill fetch: big enough that the per-fetch overhead (a pool snapshot, a few
# array-pool buffers) is small next to the rows, small enough to check the pass budget often.
BACKFILL_FETCH_ROWS = 32_768

# Pool rows one backfill fetch examines at most. A module that is a small share of the pool would
# otherwise have one fetch walk through every other module's rows, cold segments included, far
# past the pass budget.
BACKFILL_SCAN_ROWS = 1 << 20

# Raw rows a window fetch brings on each side of its middle. Bounds the worker's time per request
# and a window's memory (~0.8 MB per side and channel); at the finest pyramid level's threshold a
# 4K-wide view is ~4.4 s, so a window holds the view of a module up to ~15 kHz, and its margins
# up to ~5 kHz.
WINDOW_ROWS_PER_SIDE = 32_768

# Buckets a fold window's pyramid holds at most. A view needs 1.5-6 of its own buckets per pixel
# over the range a plot asks for (the view and a view's width each side); at this cap a 4K-wide
# view's window still holds at least ~2 view widths around it. Memory per window: ~1.07 MB plus
# ~0.54 MB per channel beyond the first, twice that while it folds (the copy folded off the lock).
FOLD_MAX_BUCKETS = 16_384
FOLD_MIN_BUCKETS = 256

# Buckets of a fold window's ring left out of its range: a row just past the range (one stored
# out of time order) then can't wrap onto the range's oldest buckets.
FOLD_SLACK_BUCKETS = 4

# The finest buckets a fold window folds into, as a level of 4x widths: 2^(20 - 16) = 16 ns.
# Views that fine hold so few rows that a TelemetryWindow brings them raw.
FOLD_MIN_LEVEL = -8

# Times in a fold window finer than level 0 are shifted left, so they count from a multiple of
# this (2^40 ns, ~18 min) to stay far from int64's end.
FOLD_ORIGIN_SHIFT = 40

# Module rows per fold fetch, as the backfill's and for the same reasons.
FOLD_FETCH_ROWS = 32_768

# The live fetch reads everything since the last pass, however many rows that is
_LIVE_SCAN_ROWS = 1 << 62


def _spans_minus(lo: int, hi: int, spans) -> list:
    """[lo, hi] without the (a, b) spans (all bounds inclusive), oldest part first."""
    parts = [(lo, hi)] if hi >= lo else []
    for a, b in spans:
        kept = []
        for x, y in parts:
            if b < x or a > y:
                kept.append((x, y))
                continue
            if a > x:
                kept.append((x, a - 1))
            if b < y:
                kept.append((b + 1, y))
        parts = kept
    return parts


def _with_levels_for(pyramid: TelemetryPyramid, times: np.ndarray) -> TelemetryPyramid:
    """`pyramid`, or a copy with the levels it needs once `times` (oldest first) is folded in."""
    oldest = min(int(pyramid.bounds[0]), int(times[0]))
    newest = max(int(pyramid.bounds[1]), int(times[-1]))
    levels = pyramid_levels_for_span(newest - oldest, pyramid.buckets)
    if levels > pyramid.n_levels:
        return grow_pyramid(pyramid, levels)
    return pyramid


class ModuleHistory:
    """One module's history, shared by every plot showing it.

    Written only by the store's worker. Readers take `lock` around a kernel that reads the ring or
    the pyramid (bundle() and render() included) and compare `version` (read without the lock)
    with the version they last drew. `num_channels` is 0 until the worker has found the module's
    channel count and folded its first fetch.

    The first fetch loads the newest max_points rows; the older ones are backfilled newest first,
    so covered_from_ns() moves left pass by pass while `loading` is True."""

    def __init__(self, module_id: int, max_points: int, generation: int, pyramid_buckets: int = PYRAMID_BUCKETS):
        self.module_id = module_id
        self.max_points = max_points
        self.pyramid_buckets = pyramid_buckets
        self.lock = threading.Lock()
        self.version = 0
        self.num_channels = 0
        # The session generation the ring's rows belong to: a reader treats a ring from an older
        # session as empty until the worker has reset it.
        self.generation = generation

        self.x_data: Optional[np.ndarray] = None
        self.x_data_int64: Optional[np.ndarray] = None
        self.y_data: Optional[np.ndarray] = None
        self.head = 0
        self.size = 0
        # Replaced, not resized, when a level joins (under the lock)
        self.pyramid: Optional[TelemetryPyramid] = None
        # (start_ns, end_ns) spans the worker skipped: the module's rows there are not folded (yet:
        # the backfill loads them, newest first, and narrows or drops the span as it goes).
        # Replaced whole, so a reader needs no lock; changed under it, with the rows it covers.
        self.gaps: tuple = ()
        # True while older rows than the pyramid holds (or rows in `gaps`) are still being
        # loaded: what lies before covered_from_ns() is "loading", not "not loaded". Read without
        # the lock.
        self.loading = True
        # Bumped, with `version`, when older rows were folded in: a plot showing old times redraws
        # although its newest row didn't change.
        self.history_version = 0

        # Worker-only state
        self.last_seq = SEQ_NONE
        # Rows still to backfill, newest range first: [start_seq, end_seq, gap] for the rows
        # start_seq < seq <= end_seq; `gap` is the span in `gaps` they fill, None for the history
        # before the first fetch.
        self.fills: list = []
        # What a backfill pass folds into off the lock (a copy of `pyramid`), swapped in at the
        # end of the pass; kept between passes while a backfill runs, so the copy reuses it.
        self.spare_pyramid: Optional[TelemetryPyramid] = None
        self.temp_floats: Optional[np.ndarray] = None
        # Passed to every fetch, which would otherwise allocate a permissive mask per call
        self.effective_mask = np.zeros(module_id + 1, dtype=dtypes.LEVEL_TYPE)
        self.next_discovery_ns = 0
        self.ref_count = 0
        self.error_logged = False

        # Fetch scheduling. hold_intervals counts the holds per interval they asked for (changed
        # under the store's lock); hold_interval_ns is the fastest of them, read by the worker
        # without a lock.
        self.hold_intervals: dict[int, int] = {}
        self.hold_interval_ns = DEFAULT_HOLD_INTERVAL_NS
        # Store clock time the next fetch is due at (0: at the next pass), and the hold interval
        # it was worked out for: the worker alone writes both, and moves the due time forward
        # when a faster hold has come since.
        self.next_due_ns = 0
        self.due_for_interval_ns = 0
        # Rows per second at the last fetches, and when the last fetch was (0: none yet)
        self.row_rate = 0.0
        self.rate_at_ns = 0

    def allocate(self, num_channels: int):
        capacity = self.max_points * 2  # mirrored: every window is one contiguous slice
        self.x_data = np.zeros(capacity, dtype=dtypes.PLOT_TS_TYPE)
        self.x_data_int64 = np.zeros(capacity, dtype=dtypes.TS_TYPE)
        self.y_data = np.zeros((capacity, num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE)
        self.temp_floats = allocate_telemetry_workspace(num_channels)
        # Coarser levels join as the history outgrows the finer ones (fold)
        self.pyramid = allocate_pyramid(num_channels, 1, self.pyramid_buckets)

    def fold(self, batch: TelemetryBatch):
        """Appends `batch` to the ring and folds it into the pyramid. Caller holds the lock; only
        the worker (and warmup) writes."""
        self.head, self.size = nb_fast_insert_mirrored_buffer(
            self.x_data, self.x_data_int64, self.y_data, self.head, self.size, batch, self.max_points
        )
        times = batch.times_int64
        if times.size:
            pyramid = self.pyramid = _with_levels_for(self.pyramid, times)
            nb_pyramid_fold(pyramid, times, batch.values)
        self.version += 1

    def _reset(self, generation: int):
        """Empties the ring and the pyramid for a new session and drops a backfill of the old
        one; the channel count and arrays are kept."""
        with self.lock:
            self.head = 0
            self.size = 0
            if self.pyramid is not None:
                reset_pyramid(self.pyramid)
            self.gaps = ()
            self.loading = True
            self.generation = generation
            self.version += 1
            self.history_version += 1
        self.last_seq = SEQ_NONE
        self.fills = []
        self.spare_pyramid = None
        # The new session's first fetch brings its backlog, not a rate
        self.rate_at_ns = 0

    def _add_fill(self, start_seq: int, end_seq: int, gap):
        """Queues rows start_seq < seq <= end_seq for the backfill. A gap's fill is newer than
        every queued one; past MAX_GAPS, the oldest gap's is dropped and its span stays shaded as
        not loaded."""
        fills = self.fills
        fills.insert(0, [start_seq, end_seq, gap])
        if sum(fill[2] is not None for fill in fills) > MAX_GAPS:
            for index in range(len(fills) - 1, -1, -1):
                if fills[index][2] is not None:
                    del fills[index]
                    break

    def bundle(self, floor_ns: int = 0) -> TelemetryBufferBundle:
        """The ring's rows, oldest first, for the downsample kernels; with `floor_ns`, only the
        rows from that time on (a plot's Clear). Caller holds the lock."""
        start = self.head if self.size >= self.max_points else 0
        size = self.size
        if floor_ns and size:
            skip = int(np.searchsorted(self.x_data_int64[start : start + size], floor_ns, side="left"))
            start += skip
            size -= skip
        return TelemetryBufferBundle(
            x_data=self.x_data,
            x_data_int64=self.x_data_int64,
            y_data=self.y_data,
            data_start=start,
            data_size=size,
        )

    def render(
        self,
        col_idx: int,
        out_x: np.ndarray,
        out_y: np.ndarray,
        t_min_ns: int,
        t_max_ns: int,
        num_px: int,
        floor_ns: int,
        discrete: bool,
    ) -> tuple:
        """Draws channel col_idx over [t_min_ns, t_max_ns] from the pyramid into out_x/out_y
        (nb_pyramid_render); (points, y_min, y_max). Caller holds the lock."""
        return nb_pyramid_render(
            self.pyramid,
            col_idx,
            out_x,
            out_y,
            int(t_min_ns),
            int(t_max_ns),
            int(num_px),
            int(floor_ns),
            bool(discrete),
        )

    def newest_ns(self) -> int:
        """Time of the newest row, 0 when empty. Caller holds the lock."""
        if self.size == 0:
            return 0
        return int(self.x_data_int64[self.head - 1])

    def ring_oldest_ns(self) -> int:
        """Time of the oldest row the raw ring still holds, 0 when empty. Caller holds the lock."""
        if self.size == 0:
            return 0
        start = self.head if self.size >= self.max_points else 0
        return int(self.x_data_int64[start])

    def covered_from_ns(self) -> int:
        """The oldest time the pyramid holds the module's rows from, 0 when empty: before it the
        module's rows were never loaded (or have aged out of the coarsest level). Caller holds the
        lock."""
        if self.pyramid is None:
            return 0
        return pyramid_covered_from_ns(self.pyramid)

    def own_level_from_ns(self, span_ns: int, num_px: int) -> int:
        """The oldest time render() draws a view span_ns wide on num_px pixels from buckets of
        its own render level; older parts of it come from coarser levels, 4x and more wider than
        the view's bins. 0 when the view's level is the coarsest held, which holds everything.
        Caller holds the lock."""
        pyramid = self.pyramid
        if pyramid is None:
            return 0
        level = pyramid_render_level(span_ns, num_px)
        if level >= pyramid.n_levels - 1:
            return 0
        return pyramid_exact_from_ns(pyramid, level)

    def pyramid_resolves(self, t_min_ns: int, t_max_ns: int, num_px: int, from_ns: int) -> bool:
        """Whether render() draws the view [t_min_ns, t_max_ns] on num_px pixels, from from_ns
        on (where its rows begin), from buckets of its own render level. Each level is exact only
        for its newest buckets, so a view a few widths back would come from a coarser level at
        up to 8 px a bucket, where a fold window draws it at 1-2.

        A view at the live end always fits its level on plots up to (C - 4) / 2 px wide, 4094 at
        C = 8192: it spans at most 2 of its level's buckets per pixel, and the level's exact part
        starts up to 3 buckets late, on the next level's bucket edge. A wider one reaching the
        newest row takes its oldest part from one level coarser instead: a fold window can't
        follow the live end. Caller holds the lock."""
        pyramid = self.pyramid
        if pyramid is None:
            return True
        level = pyramid_render_level(t_max_ns - t_min_ns, num_px)
        if level >= pyramid.n_levels - 1:
            return True
        lo_ns = max(t_min_ns, from_ns)
        if lo_ns >= pyramid_exact_from_ns(pyramid, level):
            return True
        return t_max_ns >= self.newest_ns() and lo_ns >= pyramid_exact_from_ns(pyramid, level + 1)


class TelemetryWindow:
    """Raw rows of one module over a span of time, fetched by the store's worker on request: a
    plot's view where neither the ring nor the pyramid draws it at its resolution.

    The holder posts requests (TelemetryHistoryStore.request_window); only the newest counts, so
    one the worker hasn't taken yet is replaced, never queued. The worker fetches off every lock
    and copies the rows in under `lock`, bumping `version`. Readers take `lock` around reading the
    rows (bundle()) and the span they cover (holds()).

    Every row of the module in [lo_ns, hi_ns] (as of the fetch) is held, from `generation`'s
    session. A side that reached rows_per_side covers less than was asked for. `at_end`: no row of
    the module was newer than the window when it was fetched, so rows may have come since."""

    def __init__(self, module_id: int, num_channels: int, rows_per_side: int = WINDOW_ROWS_PER_SIDE):
        self.module_id = int(module_id)
        self.num_channels = int(num_channels)
        self.rows_per_side = int(rows_per_side)
        # One more row a side: the fetch's edge rows (plus_one), which let a line reach the view's
        # edges however sparse the rows are
        self.capacity = 2 * (self.rows_per_side + 1)
        self.lock = threading.Lock()
        self.version = 0

        self.x_data = np.zeros(self.capacity, dtype=dtypes.PLOT_TS_TYPE)
        self.x_data_int64 = np.zeros(self.capacity, dtype=dtypes.TS_TYPE)
        self.y_data = np.zeros((self.capacity, self.num_channels), order="F", dtype=dtypes.PLOT_VAL_TYPE)
        self.size = 0
        self.lo_ns = 0
        self.hi_ns = -1
        self.at_end = False
        self.generation = -1

        # The request the worker hasn't taken yet: (lo_ns, hi_ns, generation, request_id). Written
        # under `lock` by the holder, taken under it by the worker.
        self.request: Optional[tuple] = None
        self.request_id = 0
        # The request the held rows answer; behind request_id while one is pending
        self.served_id = 0
        # (lo_ns, hi_ns, generation) of the newest request posted; the holder's own, so it can
        # tell whether a view needs another
        self.requested: tuple = (0, -1, -1)
        self.closed = False

        # Worker-only
        self.error_logged = False
        self.temp_floats = allocate_telemetry_workspace(self.num_channels)
        self.effective_mask = np.zeros(self.module_id + 1, dtype=dtypes.LEVEL_TYPE)

    @property
    def pending(self) -> bool:
        """A request posted and not answered yet."""
        return self.served_id != self.request_id

    def holds(self, lo_ns: int, hi_ns: int, generation: int) -> bool:
        """Whether the held rows are every row of [lo_ns, hi_ns] in session `generation`. Caller
        holds the lock."""
        return self.generation == generation and self.lo_ns <= lo_ns and hi_ns <= self.hi_ns

    def bundle(self, floor_ns: int = 0) -> TelemetryBufferBundle:
        """The held rows, oldest first; with `floor_ns`, only those from that time on (a plot's
        Clear). Caller holds the lock."""
        start = 0
        size = self.size
        if floor_ns and size:
            start = int(np.searchsorted(self.x_data_int64[:size], floor_ns, side="left"))
            size -= start
        return TelemetryBufferBundle(
            x_data=self.x_data,
            x_data_int64=self.x_data_int64,
            y_data=self.y_data,
            data_start=start,
            data_size=size,
        )

    @property
    def head(self) -> int:
        """Index after the newest row, as ModuleHistory.head: the rows never wrap."""
        return self.size

    def newest_ns(self) -> int:
        """Time of the newest row held, 0 when empty. Caller holds the lock."""
        return int(self.x_data_int64[self.size - 1]) if self.size else 0

    def _publish(self, batch: TelemetryBatch, lo_ns: int, hi_ns: int, mid_ns: int, generation: int, request_id: int):
        """Takes a fetch's rows for the request (lo_ns, hi_ns), split at mid_ns. Caller (the
        worker) holds the lock."""
        n = min(batch.times.size, self.capacity)
        times = batch.times_int64
        self.x_data[:n] = batch.times[:n]
        self.x_data_int64[:n] = times[:n]
        self.y_data[:n, :] = batch.values[:n, :]
        self.size = n
        side_slots = self.rows_per_side + 1
        before = int(np.searchsorted(self.x_data_int64[:n], mid_ns, side="left"))
        after = n - before
        # A full side may have stopped short of its end of the span: what it covers ends at its
        # farthest row (one ns in, as rows sharing that ns may have been left out). A full side
        # whose last slot went to the edge row reaches past the span, and covers all of it.
        self.lo_ns = max(lo_ns, int(times[0]) + 1) if before >= side_slots else lo_ns
        self.hi_ns = min(hi_ns, int(times[n - 1]) - 1) if after >= side_slots else hi_ns
        # The edge row past hi_ns is found however far away it is: without one, nothing newer
        # existed then
        self.at_end = n == 0 or (after < side_slots and int(times[n - 1]) <= hi_ns)
        self.generation = generation
        self.served_id = request_id
        self.version += 1

    def _answer_empty(self, request_id: int):
        """Answers a request with no rows (its session is over). Caller holds the lock."""
        self.size = 0
        self.generation = -1
        self.served_id = request_id
        self.version += 1


class TelemetryFoldWindow:
    """A module's min/max buckets over a span of time at a view's own resolution, folded by the
    store's worker from the raw rows on request: a view that the shared pyramid draws only from
    much coarser buckets (it is older than their rings reach) and that has more rows than a
    TelemetryWindow holds.

    Requests work as a TelemetryWindow's: only the newest counts. The worker folds the requested
    range a little at a time, the view's part first, into a one-level pyramid of the window's own
    whose buckets are the view's: `level` (negative for buckets finer than the shared pyramid's
    level 0). It publishes under `lock` after each turn; `unfolded` lists the parts of
    [lo_ns, hi_ns] not folded yet, which a plot draws from the shared pyramid meanwhile.

    The pyramid holds each time as (t - origin_ns) shifted right by 2 * level bits (left for a
    negative level): its level-0 buckets are then exactly the module's level-`level` buckets
    (edges on multiples of the width since time 0), and the shared pyramid's fold and render
    kernels serve unchanged. A bucket's first and last times lose the shifted-out bits, 4^level
    ns (1 us at level 5): far below a pixel."""

    def __init__(self, module_id: int, num_channels: int):
        self.module_id = int(module_id)
        self.num_channels = int(num_channels)
        self.lock = threading.Lock()
        self.version = 0

        self.pyramid: Optional[TelemetryPyramid] = None
        self.level = 0
        self.origin_ns = 0
        self.lo_ns = 0
        self.hi_ns = -1
        # Parts of [lo_ns, hi_ns] the pyramid doesn't hold yet, (a, b) inclusive
        self.unfolded: tuple = ()
        self.generation = -1

        # The request the worker hasn't taken yet: (lo_ns, hi_ns, level, generation, focus_lo,
        # focus_hi, request_id), written under `lock` by the holder, taken under it by the worker
        self.request: Optional[tuple] = None
        self.request_id = 0
        self.served_id = 0
        # (lo_ns, hi_ns, level, generation) of the newest request posted, the holder's own
        self.requested: tuple = (0, -1, 0, -1)
        self.closed = False

        # Worker-only: the parts still to fold, in the order they go, as [a, b, start_seq,
        # end_seq] (the sequence bounds found when the part begins, then moved down as it goes)
        self.todo: list = []
        # What a turn folds into off the lock, kept while the fold goes on (as the backfill's)
        self.spare_pyramid: Optional[TelemetryPyramid] = None
        self.scaled_times = np.zeros(FOLD_FETCH_ROWS, dtype=dtypes.TS_TYPE)
        self.error_logged = False
        self.temp_floats = allocate_telemetry_workspace(self.num_channels)
        self.effective_mask = np.zeros(self.module_id + 1, dtype=dtypes.LEVEL_TYPE)

    @property
    def pending(self) -> bool:
        """A request posted and not taken up by the worker yet."""
        return self.served_id != self.request_id

    @property
    def folding(self) -> bool:
        """Part of the held range is still to fold."""
        return bool(self.unfolded)

    def nbytes(self) -> int:
        """Memory the window's pyramids take now."""
        total = 0
        for pyramid in (self.pyramid, self.spare_pyramid):
            if pyramid is not None:
                total += sum(getattr(pyramid, name).nbytes for name in pyramid._fields[:11])
        return total

    def covers(self, lo_ns: int, hi_ns: int) -> bool:
        """Whether the held range (folded or not) spans [lo_ns, hi_ns]. Caller holds the lock."""
        return self.pyramid is not None and self.lo_ns <= lo_ns and hi_ns <= self.hi_ns

    def pieces(self, t_min_ns: int, t_max_ns: int) -> list:
        """[t_min_ns, t_max_ns] cut into (lo, hi, folded) parts, oldest first: `folded` ones are
        drawn from this window, the others (not folded yet, or outside the held range) from the
        shared pyramid. Caller holds the lock."""
        if self.pyramid is None or self.hi_ns < t_min_ns or t_max_ns < self.lo_ns:
            return [(t_min_ns, t_max_ns, False)]
        held_lo, held_hi = max(t_min_ns, self.lo_ns), min(t_max_ns, self.hi_ns)
        parts = [(lo, hi, True) for lo, hi in _spans_minus(held_lo, held_hi, self.unfolded)]
        parts += [(lo, hi, False) for lo, hi in _spans_minus(t_min_ns, t_max_ns, [(a, b) for a, b, _ in parts])]
        parts.sort()
        return parts

    def loading_spans(self, lo_ns: int, hi_ns: int) -> tuple:
        """The parts of [lo_ns, hi_ns] this window doesn't draw (yet). Caller holds the lock."""
        return tuple((a, b) for a, b, folded in self.pieces(lo_ns, hi_ns) if not folded)

    def _to_folded(self, t_ns: int) -> int:
        """t_ns on the pyramid's shifted timeline."""
        delta = max(int(t_ns) - self.origin_ns, 0)
        shift = 2 * self.level
        return delta >> shift if shift >= 0 else delta << -shift

    def render(
        self,
        col_idx: int,
        out_x: np.ndarray,
        out_y: np.ndarray,
        t_min_ns: int,
        t_max_ns: int,
        num_px: int,
        floor_ns: int,
        discrete: bool,
    ) -> tuple:
        """As ModuleHistory.render, from the window's buckets; out_x in seconds of real time.
        Caller holds the lock."""
        if self.pyramid is None:
            return 0, 0.0, 0.0
        points, y_min, y_max = nb_pyramid_render(
            self.pyramid,
            int(col_idx),
            out_x,
            out_y,
            self._to_folded(t_min_ns),
            self._to_folded(t_max_ns),
            int(num_px),
            self._to_folded(floor_ns) if floor_ns > self.origin_ns else 0,
            bool(discrete),
        )
        if points:
            # Powers of two: exact in float
            shift = 2 * self.level
            xs = out_x[:points]
            if shift >= 0:
                xs *= float(1 << shift)
            else:
                xs /= float(1 << -shift)
            if self.origin_ns:
                xs += self.origin_ns / 1e9
        return points, y_min, y_max

    def _answer_empty(self, request_id: int):
        """Answers with nothing (the session is over). Caller holds the lock."""
        self.pyramid = None
        self.unfolded = ()
        self.generation = -1
        self.served_id = request_id
        self.version += 1


class TelemetryHistoryStore:
    """Owned by the registry. acquire()/set_hold_interval()/release() are reference counted and
    called from the UI thread. The worker (start()) runs a pass when a held module's fetch is due
    and fetches only the modules due; poll() is a whole pass over every held module (tests,
    warmup).

    A module's fetch interval is the fastest of its holds' intervals, shortened when its row rate
    would bring more than MAX_ROWS_SHARE_PER_FETCH of max_points rows between two fetches. Fetches
    fall POLL_LEAD_NS before multiples of the interval on `now_fn`'s clock, where a plot on the
    same clock redraws."""

    def __init__(
        self,
        log_pool: "CircularLogPool",
        array_pool: "NumpyArrayPool",
        max_points: int = DEFAULT_MAX_POINTS,
        generation_fn: Callable[[], int] = lambda: 0,
        logger=None,
        pyramid_buckets: int = PYRAMID_BUCKETS,
        now_fn: Callable[[], int] = time.monotonic_ns,
    ):
        self.log_pool = log_pool
        self.array_pool = array_pool
        self.max_points = int(max_points)
        self.pyramid_buckets = int(pyramid_buckets)
        self._generation_fn = generation_fn
        self._generation = generation_fn()
        self.logger = logger
        # The plots' clock (Registry.now_ns): fetches line up with their redraws on it
        self._now_fn = now_fn
        self.min_interval_ns = MIN_POLL_INTERVAL_NS

        self._entries: dict[int, ModuleHistory] = {}
        # Rebuilt on acquire/release, so the worker iterates without the store lock and without
        # allocating a list per tick.
        self._entries_snapshot: tuple[ModuleHistory, ...] = ()
        # Open windows (open_window/close_window), the same way
        self._windows_snapshot: tuple[TelemetryWindow, ...] = ()
        self._fold_windows_snapshot: tuple[TelemetryFoldWindow, ...] = ()
        # Set when a window request is posted, cleared when a pass starts serving them: a pass
        # backfilling then stops early, and the next starts at once.
        self._window_posted = False
        self._lock = threading.Lock()
        # One worker pass at a time: a test's direct poll() can overlap the periodic task.
        self._poll_lock = threading.Lock()

        self._discovery_workspace = allocate_discovery_workspace()
        self._tasks: Optional["TaskManager"] = None
        self._task_id: Optional[str] = None

        # The most backfill time one pass gets; 0 turns the backfill off. Tests bound it by
        # fetches instead of time (backfill_max_fetches) to step through a backfill
        # deterministically.
        self.backfill_budget_s = BACKFILL_PASS_BUDGET_S
        self.backfill_share = BACKFILL_SHARE
        self.backfill_max_fetches: Optional[int] = None
        # Which module's backfill a pass starts with, so several held modules take turns
        self._backfill_turn = 0
        # Backfill time the scheduled passes may still spend (ns, perf_counter): earned at
        # backfill_share of the wall time between passes, up to one pass's budget; a pass that
        # overran its fetch leaves it negative, and the next passes pay that back.
        self._backfill_credit_ns = 0
        self._backfill_credit_at_ns = 0
        # Fold windows share that credit and go first in it (a plot waits on them); 0 turns them
        # off. fold_max_fetches bounds a fold turn by fetches, as backfill_max_fetches does.
        self.fold_budget_s = BACKFILL_PASS_BUDGET_S
        self.fold_max_fetches: Optional[int] = None
        self._fold_turn = 0

    @property
    def generation(self) -> int:
        """The session generation the store last reset to."""
        return self._generation

    def acquire(self, module_id: int, interval_ns: int = DEFAULT_HOLD_INTERVAL_NS) -> ModuleHistory:
        """The module's history, created on first acquire; the worker feeds it until the last
        holder releases it, at least every `interval_ns` (the holder's redraw interval) while this
        hold lasts. Give the same interval to release() or set_hold_interval()."""
        module_id = int(module_id)
        interval_ns = int(interval_ns)
        with self._lock:
            entry = self._entries.get(module_id)
            if entry is None:
                entry = ModuleHistory(module_id, self.max_points, self._generation, self.pyramid_buckets)
                self._entries[module_id] = entry
                self._entries_snapshot = tuple(self._entries.values())
            entry.ref_count += 1
            sooner = self._add_hold(entry, interval_ns)
        if sooner:
            self._wake()
        return entry

    def set_hold_interval(self, entry: ModuleHistory, old_interval_ns: int, new_interval_ns: int):
        """Changes one hold's interval (a plot's redraw rate changed, or it was hidden or shown)."""
        old_interval_ns = int(old_interval_ns)
        new_interval_ns = int(new_interval_ns)
        if old_interval_ns == new_interval_ns:
            return
        with self._lock:
            if entry.ref_count <= 0 or self._entries.get(entry.module_id) is not entry:
                return
            self._drop_hold(entry, old_interval_ns)
            sooner = self._add_hold(entry, new_interval_ns)
        if sooner:
            self._wake()

    def release(self, entry: ModuleHistory, interval_ns: int = DEFAULT_HOLD_INTERVAL_NS):
        """Drops one hold; the last one drops the module's history (reopening a plot loads it
        again, backfill included)."""
        with self._lock:
            if entry.ref_count <= 0:
                return
            entry.ref_count -= 1
            self._drop_hold(entry, int(interval_ns))
            if entry.ref_count == 0 and self._entries.get(entry.module_id) is entry:
                del self._entries[entry.module_id]
                self._entries_snapshot = tuple(self._entries.values())

    @staticmethod
    def _add_hold(entry: ModuleHistory, interval_ns: int) -> bool:
        """Caller holds self._lock. True when the module needs fetching sooner than the worker,
        which may be asleep until a later pass, has planned."""
        holds = entry.hold_intervals
        first = not holds
        holds[interval_ns] = holds.get(interval_ns, 0) + 1
        previous = entry.hold_interval_ns
        entry.hold_interval_ns = min(holds)
        return first or entry.hold_interval_ns < previous

    @staticmethod
    def _drop_hold(entry: ModuleHistory, interval_ns: int):
        """Caller holds self._lock. A slower fastest hold takes effect from the next fetch on."""
        holds = entry.hold_intervals
        if interval_ns not in holds:
            # A caller that lost track of its interval: drop the slowest, which can only make
            # fetches more frequent than needed, never too rare
            if not holds:
                return
            interval_ns = max(holds)
        if holds[interval_ns] <= 1:
            del holds[interval_ns]
        else:
            holds[interval_ns] -= 1
        if holds:
            entry.hold_interval_ns = min(holds)

    def held_module_ids(self) -> list[int]:
        return [entry.module_id for entry in self._entries_snapshot]

    def open_window(
        self, module_id: int, num_channels: int, rows_per_side: int = WINDOW_ROWS_PER_SIDE
    ) -> TelemetryWindow:
        """A window of raw rows of the module for one holder; give it back with close_window()."""
        window = TelemetryWindow(module_id, num_channels, rows_per_side)
        with self._lock:
            self._windows_snapshot = self._windows_snapshot + (window,)
        return window

    def open_fold_window(self, module_id: int, num_channels: int) -> TelemetryFoldWindow:
        """A fold window of the module for one holder; give it back with close_window()."""
        window = TelemetryFoldWindow(module_id, num_channels)
        with self._lock:
            self._fold_windows_snapshot = self._fold_windows_snapshot + (window,)
        return window

    def close_window(self, window):
        """The worker drops a request it hasn't served, and the rows of one it is fetching (or
        the fold under way)."""
        window.closed = True
        with self._lock:
            self._windows_snapshot = tuple(w for w in self._windows_snapshot if w is not window)
            self._fold_windows_snapshot = tuple(w for w in self._fold_windows_snapshot if w is not window)

    def request_fold_window(
        self,
        window: TelemetryFoldWindow,
        lo_ns: int,
        hi_ns: int,
        level: int,
        generation: int,
        focus_lo_ns: Optional[int] = None,
        focus_hi_ns: Optional[int] = None,
    ):
        """Asks the worker to fold the module's rows of [lo_ns, hi_ns] in session `generation`
        into buckets of `level` (pyramid_view_level of the view), the focus span (the view) first,
        in place of any request of the window it hasn't taken yet. What a turn folds is published
        at once. A range longer than FOLD_MAX_BUCKETS buckets is cut down around the focus."""
        lo_ns, hi_ns, level, generation = int(lo_ns), int(hi_ns), int(level), int(generation)
        focus_lo = lo_ns if focus_lo_ns is None else int(focus_lo_ns)
        focus_hi = hi_ns if focus_hi_ns is None else int(focus_hi_ns)
        with window.lock:
            window.request_id += 1
            window.request = (lo_ns, hi_ns, level, generation, focus_lo, focus_hi, window.request_id)
            window.requested = (lo_ns, hi_ns, level, generation)
        self._window_posted = True
        self._wake()

    def request_window(self, window: TelemetryWindow, lo_ns: int, hi_ns: int, generation: int):
        """Asks the worker for the module's rows in [lo_ns, hi_ns] of session `generation`, in
        place of any request of the window it hasn't taken yet. At most rows_per_side rows on each
        side of the middle, the ones nearest it."""
        lo_ns, hi_ns, generation = int(lo_ns), int(hi_ns), int(generation)
        with window.lock:
            window.request_id += 1
            window.request = (lo_ns, hi_ns, generation, window.request_id)
            window.requested = (lo_ns, hi_ns, generation)
        self._window_posted = True
        self._wake()

    def poll_interval_ns(self, entry: ModuleHistory) -> int:
        """How often the worker fetches `entry`: its fastest hold's interval, split into equal
        parts while the module's row rate would bring more than MAX_ROWS_SHARE_PER_FETCH of
        max_points rows in one (the parts keep its multiples, where the plots redraw), never
        below min_interval_ns."""
        interval = entry.hold_interval_ns
        rate = entry.row_rate
        if rate > 0.0:
            bound = int(self.max_points * MAX_ROWS_SHARE_PER_FETCH * 1e9 / rate)
            if bound < interval:
                parts = -(-interval // max(bound, 1))
                interval //= parts
        return max(interval, self.min_interval_ns)

    def _next_due_ns(self, entry: ModuleHistory, now_ns: int) -> int:
        """The first fetch time after now_ns: POLL_LEAD_NS (at most a quarter interval) before a
        multiple of the poll interval. A pass that ran late moves on to the next multiple instead
        of catching up."""
        interval = self.poll_interval_ns(entry)
        lead = min(POLL_LEAD_NS, interval // 4)
        return ((now_ns + lead) // interval + 1) * interval - lead

    def _note_rows(self, entry: ModuleHistory, rows: int, now_ns: int):
        """Updates entry's row rate from a fetch of `rows` rows at now_ns."""
        previous = entry.rate_at_ns
        entry.rate_at_ns = now_ns
        if previous == 0 or now_ns <= previous:
            return
        measured = rows * 1e9 / (now_ns - previous)
        rate = entry.row_rate
        entry.row_rate = measured if measured >= rate else rate + (measured - rate) * ROW_RATE_DECAY

    def start(self, tasks: "TaskManager", min_interval_s: Optional[float] = None):
        """Runs the worker on `tasks`; min_interval_s overrides the fetch interval floor (tests)."""
        if min_interval_s is not None:
            self.min_interval_ns = max(1, int(min_interval_s * 1e9))
        if self._task_id is None:
            self._tasks = tasks
            self._task_id = tasks.run_self_scheduled(self._scheduled_poll, 0.0, IDLE_INTERVAL_S)

    def stop(self):
        """Stops the worker and waits out a pass already running."""
        if self._task_id is not None and self._tasks is not None:
            self._tasks.stop_periodic(self._task_id)
        self._task_id = None
        self._tasks = None
        with self._poll_lock:
            pass

    def _wake(self):
        """Has the worker run a pass now: a module was acquired or is due sooner than the pass
        it sleeps until. Called without the store's lock (the worker's pass may need it)."""
        tasks, task_id = self._tasks, self._task_id
        if tasks is not None and task_id is not None:
            tasks.wake(task_id)

    def _scheduled_poll(self) -> Optional[float]:
        """The worker's pass; returns the seconds until the next one."""
        # A pass the scheduler handed to the pool just before stop() can reach the lock after
        # stop() has returned; it must not touch the histories then.
        with self._poll_lock:
            if self._task_id is None:
                return None
            return self._poll_locked(due_only=True)

    def poll(self):
        """One whole worker pass: discovery and fetch for every held module, due or not, then up
        to one pass's backfill budget."""
        with self._poll_lock:
            self._poll_locked()

    def _poll_locked(self, due_only: bool = False) -> float:
        """Fetches the held modules (with due_only, those due), then backfills. Returns the
        seconds until a module is next due, or until the backfill's next turn."""
        now_ns = self._now_fn()
        generation = self._generation_fn()
        entries = self._entries_snapshot
        if generation != self._generation:
            self._generation = generation
            for entry in entries:
                entry._reset(generation)

        # First: a plot waits on these to draw a view the user just moved to
        self._serve_windows()

        latest_seq = self.log_pool.latest_sequence()
        fetch_until_ns = now_ns + DUE_SLACK_NS
        next_ns = now_ns + int(IDLE_INTERVAL_S * 1e9)
        backfilling = False
        for entry in entries:
            hold_interval = entry.hold_interval_ns
            if hold_interval != entry.due_for_interval_ns:
                # A hold came or went since the due time was set: a faster one moves it forward
                entry.due_for_interval_ns = hold_interval
                sooner = self._next_due_ns(entry, now_ns)
                if sooner < entry.next_due_ns:
                    entry.next_due_ns = sooner
            was_due = entry.next_due_ns <= fetch_until_ns
            if was_due or not due_only:
                try:
                    rows = self._feed(entry, latest_seq, now_ns)
                    if rows >= 0:
                        self._note_rows(entry, rows, now_ns)
                except Exception as e:
                    self._log_error(entry, "fetch", e)
                # From the due time this fetch served, when it came a little early (DUE_SLACK_NS):
                # from now, the same due time would come round again at once
                due = self._next_due_ns(entry, max(now_ns, entry.next_due_ns) if was_due else now_ns)
                if entry.num_channels == 0 and entry.next_discovery_ns > due:
                    due = entry.next_discovery_ns
                entry.next_due_ns = due
            if entry.next_due_ns < next_ns:
                next_ns = entry.next_due_ns
            if entry.fills:
                backfilling = True

        folding = self.fold_budget_s > 0 and self._fold_work_left()
        backfilling = backfilling and self.backfill_budget_s > 0
        if backfilling or folding:
            budget_ns = int(max(self.backfill_budget_s, self.fold_budget_s) * 1e9)
            if due_only:
                self._backfill_scheduled(entries, budget_ns)
            else:
                self._load(entries, time.perf_counter_ns() + budget_ns)
            if any(entry.fills for entry in entries) or self._fold_work_left():
                next_ns = min(next_ns, now_ns + BACKFILL_TICK_NS)
        if self._window_posted:
            return 0.0
        return max(0, next_ns - self._now_fn()) / 1e9

    def _serve_windows(self):
        """Fetches the open windows' newest requests."""
        self._window_posted = False
        for window in self._windows_snapshot:
            with window.lock:
                request = window.request
                window.request = None
            if request is None or window.closed:
                continue
            try:
                self._serve_window(window, *request)
            except Exception as e:
                with window.lock:
                    window._answer_empty(request[3])
                self._log_window_error(window, e)

    def _serve_window(self, window: TelemetryWindow, lo_ns: int, hi_ns: int, generation: int, request_id: int):
        if generation != self._generation:
            # Asked from a session that is over: the holder asks again once it sees the new one
            with window.lock:
                window._answer_empty(request_id)
            return
        mid_ns = lo_ns + (hi_ns - lo_ns) // 2
        with fetch_telemetry_window(
            self.array_pool,
            self.log_pool,
            window.module_id,
            num_channels=window.num_channels,
            temp_floats=window.temp_floats,
            anchor_ts_ns=mid_ns,
            before_span_ns=mid_ns - lo_ns,
            after_span_ns=hi_ns - mid_ns,
            before_cap=window.rows_per_side,
            after_cap=window.rows_per_side,
            effective_mask=window.effective_mask,
            plus_one=True,
        ) as batch:
            if window.closed:
                return
            with window.lock:
                # The pool rotated during the fetch: its rows may be from either session
                if self._generation_fn() != generation:
                    window._answer_empty(request_id)
                else:
                    # Published even when a newer request came during the fetch: while a view is
                    # dragged, every fetch would be overtaken and nothing ever drawn
                    window._publish(batch, lo_ns, hi_ns, mid_ns, generation, request_id)

    def _log_window_error(self, window: TelemetryWindow, e: Exception):
        # Once per window: a holder keeps asking while its view needs rows
        if window.error_logged:
            return
        window.error_logged = True
        if self.logger is not None:
            self.logger.exception("Plot history: window fetch failed for module %s", window.module_id, exc=e)
        else:
            print(f"[TelemetryHistoryStore] window fetch failed for module {window.module_id}: {e!r}")

    def _backfill_scheduled(self, entries: tuple, budget_ns: int):
        """A scheduled pass's loading (fold windows, then the backfill): whatever credit
        backfill_share of the wall time since the last one earned, so it runs as fast whatever
        the passes' rate."""
        clock_ns = time.perf_counter_ns()
        if self._backfill_credit_at_ns:
            earned = int((clock_ns - self._backfill_credit_at_ns) * self.backfill_share)
            self._backfill_credit_ns = min(self._backfill_credit_ns + earned, budget_ns)
        else:
            self._backfill_credit_ns = budget_ns
        self._backfill_credit_at_ns = clock_ns
        if self._backfill_credit_ns <= 0:
            return
        self._load(entries, clock_ns + self._backfill_credit_ns)
        self._backfill_credit_ns -= time.perf_counter_ns() - clock_ns

    def _load(self, entries: tuple, deadline_ns: int):
        """Folds windows' ranges, then backfills, until deadline_ns: a plot waits on its fold
        window to draw a view the user moved to, while a backfill only fills in history."""
        if self.fold_budget_s > 0:
            self._fold_windows(deadline_ns)
        if self.backfill_budget_s > 0 and not self._window_posted:
            self._backfill(entries, deadline_ns)

    def _log_error(self, entry: ModuleHistory, what: str, e: Exception):
        # TaskManager drops a periodic task's exception silently; log it once per module instead
        # of every tick.
        if entry.error_logged:
            return
        entry.error_logged = True
        if self.logger is not None:
            self.logger.exception("Plot history: %s failed for module %s", what, entry.module_id, exc=e)
        else:
            print(f"[TelemetryHistoryStore] {what} failed for module {entry.module_id}: {e!r}")

    def _feed(self, entry: ModuleHistory, latest_seq: int, now_ns: int) -> int:
        """Folds entry's rows since the last fetch (the newest max_points + 1 of them; older ones
        go to the backfill). Returns the rows fetched, -1 while its channels are not found yet."""
        num_channels = entry.num_channels
        if num_channels == 0:
            if now_ns < entry.next_discovery_ns:
                return -1
            _, num_channels = get_telemetry_anchor(
                self.log_pool, entry.module_id, SEQ_NONE, self._discovery_workspace, 1
            )
            if num_channels <= 0:
                entry.next_discovery_ns = now_ns + DISCOVERY_RETRY_NS
                return -1
            entry.allocate(num_channels)
        elif entry.last_seq != SEQ_NONE and entry.last_seq >= latest_seq:
            return 0

        start_seq = int(entry.last_seq)
        end_seq = int(self.log_pool.latest_sequence())
        with fetch_telemetry_before(
            self.array_pool,
            self.log_pool,
            entry.module_id,
            start_seq,
            end_seq,
            num_channels,
            entry.temp_floats,
            # One more than the ring holds: the fetch then tells a pass that skipped rows
            self.max_points + 1,
            _LIVE_SCAN_ROWS,
            entry.effective_mask,
        ) as (batch, next_end_seq):
            if end_seq > start_seq:
                entry.last_seq = dtypes.SEQ_TYPE(end_seq)
            count = batch.times.size
            if entry.rate_at_ns == 0 and count > 1:
                # No fetch before this one to time the rows against: the rows' own span gives a
                # rate, so a fast module is bounded from its second fetch on, not its third
                span_ns = int(batch.times_int64[count - 1]) - int(batch.times_int64[0])
                if span_ns > 0:
                    entry.row_rate = (count - 1) * 1e9 / span_ns
            if next_end_seq > start_seq:
                # The fetch filled up before reaching the rows already held: the older rows go
                # to the backfill. After the first fetch, they are a span this pass skipped.
                gap = None
                if entry.size:
                    skipped_from = entry.newest_ns() + 1
                    skipped_to = int(batch.times_int64[0])
                    if skipped_to > skipped_from:
                        gap = (skipped_from, skipped_to)
                        entry.gaps = (entry.gaps + (gap,))[-MAX_GAPS:]
                entry._add_fill(start_seq, next_end_seq, gap)
            if count <= FOLD_CHUNK_ROWS:
                with entry.lock:
                    if count:
                        entry.fold(batch)
                    entry.num_channels = num_channels
                    entry.loading = bool(entry.fills)
            else:
                for start in range(0, count, FOLD_CHUNK_ROWS):
                    end = min(start + FOLD_CHUNK_ROWS, count)
                    chunk = TelemetryBatch(
                        batch.times[start:end], batch.times_int64[start:end], batch.values[start:end], batch.watermark
                    )
                    with entry.lock:
                        entry.fold(chunk)
                with entry.lock:
                    entry.num_channels = num_channels
                    entry.loading = bool(entry.fills)
        return count

    def _backfill(self, entries: tuple, deadline_ns: int):
        """Spends the pass's backfill budget on the held modules with older rows to load, a
        different one first each pass."""
        count = len(entries)
        if not count:
            return
        first = self._backfill_turn % count
        self._backfill_turn += 1
        for offset in range(count):
            entry = entries[(first + offset) % count]
            if not entry.fills or entry.num_channels == 0 or entry.ref_count <= 0:
                continue
            if time.perf_counter_ns() >= deadline_ns or self._window_posted:
                return
            try:
                self._backfill_entry(entry, deadline_ns)
            except Exception as e:
                # Given up rather than retried every pass
                entry.fills = []
                entry.spare_pyramid = None
                entry.loading = False
                self._log_error(entry, "backfill", e)

    def _backfill_entry(self, entry: ModuleHistory, deadline_ns: int):
        """Loads entry's queued older rows, newest first, until the budget runs out. They are
        folded into a copy of the pyramid, off the lock, and the copy is swapped in under it at
        the end: a plot never waits on a backfill fold, only on the swap. Only this worker writes
        the pyramid, so nothing changes it between the copy and the swap."""
        work = copy_pyramid(entry.pyramid, entry.spare_pyramid)
        entry.spare_pyramid = None
        fills = entry.fills
        gaps = entry.gaps
        folded = False
        fetches = 0
        max_fetches = self.backfill_max_fetches
        while fills:
            fill = fills[0]
            start_seq, end_seq, gap = fill
            with fetch_telemetry_before(
                self.array_pool,
                self.log_pool,
                entry.module_id,
                start_seq,
                end_seq,
                entry.num_channels,
                entry.temp_floats,
                BACKFILL_FETCH_ROWS,
                BACKFILL_SCAN_ROWS,
                entry.effective_mask,
            ) as (batch, next_end_seq):
                times = batch.times_int64
                oldest_ns = int(times[0]) if times.size else 0
                if times.size:
                    work = _with_levels_for(work, times)
                    nb_pyramid_fold(work, times, batch.values)
                    folded = True
            if next_end_seq <= start_seq:
                fills.pop(0)
                if gap is not None:
                    gaps = tuple(span for span in gaps if span != gap)
            else:
                fill[1] = next_end_seq
                if gap is not None and oldest_ns and gap[0] < oldest_ns < gap[1]:
                    # Loaded newest first: what is left of the span ends where this fetch began
                    narrowed = (gap[0], oldest_ns)
                    gaps = tuple(narrowed if span == gap else span for span in gaps)
                    fill[2] = narrowed
            fetches += 1
            # A window request waits for this pass to end: a plot's view goes before history
            # that is only loading
            if entry.ref_count <= 0 or time.perf_counter_ns() >= deadline_ns or self._window_posted:
                break
            if max_fetches is not None and fetches >= max_fetches:
                break

        loading = bool(fills)
        changed = folded or gaps != entry.gaps or loading != entry.loading
        with entry.lock:
            if folded:
                work, entry.pyramid = entry.pyramid, work
            entry.gaps = gaps
            entry.loading = loading
            if changed:
                entry.version += 1
                entry.history_version += 1
        entry.spare_pyramid = work if loading else None

    def _fold_work_left(self) -> bool:
        """A fold window has a request to take up or a range part still to fold."""
        for window in self._fold_windows_snapshot:
            if not window.closed and (window.request is not None or window.todo):
                return True
        return False

    def _fold_windows(self, deadline_ns: int):
        """Spends the loading budget on the fold windows with work, a different one first each
        pass."""
        windows = self._fold_windows_snapshot
        count = len(windows)
        if not count:
            return
        first = self._fold_turn % count
        self._fold_turn += 1
        for offset in range(count):
            window = windows[(first + offset) % count]
            if window.closed or (window.request is None and not window.todo):
                continue
            if time.perf_counter_ns() >= deadline_ns:
                return
            try:
                self._fold_window(window, deadline_ns)
            except Exception as e:
                # Given up rather than retried every pass; the holder's next request starts over
                window.todo = []
                window.spare_pyramid = None
                with window.lock:
                    window._answer_empty(window.request_id)
                self._log_window_error(window, e)
            if self._window_posted:
                return

    def _plan_fold(self, window: TelemetryFoldWindow, request: tuple) -> Optional[tuple]:
        """Takes up a fold request: the held range, the bucket shape, what of the published
        buckets carries over and the parts left to fold. Returns (work pyramid, params) for
        _fold_window, None when the request was answered at once."""
        lo_ns, hi_ns, level, generation, focus_lo, focus_hi, request_id = request
        if generation != self._generation:
            # Asked from a session that is over: the holder asks again once it sees the new one
            window.todo = []
            window.spare_pyramid = None
            with window.lock:
                window._answer_empty(request_id)
            return None
        level = max(level, FOLD_MIN_LEVEL)
        width_shift = PYRAMID_LEVEL0_SHIFT + 2 * level
        width = 1 << width_shift
        hi_ns = max(hi_ns, lo_ns)
        wanted = (hi_ns - lo_ns) // width + 2 + FOLD_SLACK_BUCKETS
        buckets = FOLD_MIN_BUCKETS
        while buckets < wanted and buckets < FOLD_MAX_BUCKETS:
            buckets *= 2
        span = (buckets - FOLD_SLACK_BUCKETS - 2) * width
        if hi_ns - lo_ns > span:
            # More than the ring holds: the part around the focus, inside the request
            middle = focus_lo + (focus_hi - focus_lo) // 2
            new_lo = min(max(lo_ns, middle - span // 2), hi_ns - span)
            lo_ns, hi_ns = new_lo, new_lo + span
        origin = 0 if level >= 0 else (lo_ns >> FOLD_ORIGIN_SHIFT) << FOLD_ORIGIN_SHIFT

        published = window.pyramid
        reuse = (
            published is not None
            and window.generation == generation
            and window.level == level
            and window.origin_ns == origin
        )
        kept = []
        if reuse:
            # Buckets wholly inside a folded part of the old range and inside the new one are
            # complete; every other is dropped (a bucket the old fold had only begun, or one
            # whose slot the new range needs)
            folded = _spans_minus(window.lo_ns, window.hi_ns, window.unfolded)
            for a, b in folded:
                a, b = max(a, lo_ns), min(b, hi_ns)
                first_bucket = -((origin - a) // width)  # ceil((a - origin) / width)
                last_bucket = (b + 1 - origin) // width - 1
                if last_bucket >= first_bucket:
                    kept.append((first_bucket, last_bucket))
            old_ids = published.ids[: published.buckets]
            keep = np.zeros(published.buckets, dtype=np.bool_)
            for first_bucket, last_bucket in kept:
                keep |= (old_ids >= first_bucket) & (old_ids <= last_bucket)
            if published.buckets == buckets:
                work = copy_pyramid(published, window.spare_pyramid)
                work.ids[:buckets][~keep] = PYRAMID_EMPTY_ID
            else:
                # A zoom out (or in) at the same level needs another ring size: the kept buckets
                # move to their slots in it rather than being folded again
                work = self._fresh_fold_pyramid(window, buckets)
                rows = np.flatnonzero(keep)
                slots = old_ids[rows] & (buckets - 1)
                for name in ("ids", "counts", "t_first", "t_last", "mn", "mx", "first", "last", "min_first"):
                    getattr(work, name)[slots] = getattr(published, name)[rows]
            ids = work.ids[:buckets]
            held_rows = ids != PYRAMID_EMPTY_ID
            if held_rows.any():
                work.level_max[0] = ids[held_rows].max()
                work.bounds[0] = work.t_first[:buckets][held_rows].min()
                work.bounds[1] = work.t_last[:buckets][held_rows].max()
            else:
                reset_pyramid(work)
        else:
            work = self._fresh_fold_pyramid(window, buckets)
        window.spare_pyramid = None

        held = [
            (origin + first_bucket * width, origin + (last_bucket + 1) * width - 1)
            for first_bucket, last_bucket in kept
        ]
        parts = []
        for a, b in _spans_minus(lo_ns, hi_ns, held):
            # Cut at the focus edges: what is in view goes first
            for cut_lo, cut_hi in (
                (a, min(b, focus_lo - 1)),
                (max(a, focus_lo), min(b, focus_hi)),
                (max(a, focus_hi + 1), b),
            ):
                if cut_hi >= cut_lo:
                    parts.append((cut_lo, cut_hi))

        def order(part):
            a, b = part
            if a >= focus_lo and b <= focus_hi:
                return (0, -b)
            if b < focus_lo:
                return (1, -b)  # left of the view: nearest first, so it grows out from the view
            return (2, a)

        parts.sort(key=order)
        window.todo = [[a, b, None, None] for a, b in parts]
        return work, (level, origin, lo_ns, hi_ns, generation, request_id)

    @staticmethod
    def _fresh_fold_pyramid(window: TelemetryFoldWindow, buckets: int) -> TelemetryPyramid:
        """An empty one-level pyramid of `buckets` for the window: its spare when that fits."""
        spare = window.spare_pyramid
        if spare is not None and spare.buckets == buckets and spare.n_levels == 1:
            reset_pyramid(spare)
            return spare
        return allocate_pyramid(window.num_channels, 1, buckets)

    def _fold_window(self, window: TelemetryFoldWindow, deadline_ns: int):
        """One turn of a fold window: takes up its newest request, folds parts of its range
        (each newest row first) into a copy of its buckets off the lock until the budget runs
        out, then swaps the copy in and publishes what is folded under the lock."""
        with window.lock:
            request = window.request
            window.request = None
        if request is not None:
            planned = self._plan_fold(window, request)
            if planned is None:
                return
            work, (level, origin, lo_ns, hi_ns, generation, request_id) = planned
        else:
            generation = window.generation
            if generation != self._generation or window.pyramid is None:
                window.todo = []
                window.spare_pyramid = None
                with window.lock:
                    window._answer_empty(window.served_id)
                return
            level, origin, lo_ns, hi_ns, request_id = (
                window.level,
                window.origin_ns,
                window.lo_ns,
                window.hi_ns,
                window.served_id,
            )
            work = copy_pyramid(window.pyramid, window.spare_pyramid)
            window.spare_pyramid = None

        shift = 2 * level
        todo = window.todo
        fetches = 0
        max_fetches = self.fold_max_fetches
        log_pool = self.log_pool
        while todo and not window.closed:
            part = todo[0]
            a, b, start_seq, end_seq = part
            if start_seq is None:
                start_seq = part[2] = log_pool.seq_before_ts(a)
                end_seq = part[3] = log_pool.seq_before_ts(b + 1)
            if end_seq <= start_seq:
                todo.pop(0)
                continue
            with fetch_telemetry_before(
                self.array_pool,
                log_pool,
                window.module_id,
                start_seq,
                end_seq,
                window.num_channels,
                window.temp_floats,
                FOLD_FETCH_ROWS,
                BACKFILL_SCAN_ROWS,
                window.effective_mask,
            ) as (batch, next_end_seq):
                times = batch.times_int64
                count = times.size
                if count:
                    oldest_ns = int(times[0])
                    first = int(np.searchsorted(times, lo_ns, side="left")) if oldest_ns < lo_ns else 0
                    last = int(np.searchsorted(times, hi_ns, side="right")) if int(times[count - 1]) > hi_ns else count
                    if last > first:
                        scaled = window.scaled_times[: last - first]
                        np.subtract(times[first:last], origin, out=scaled)
                        if shift >= 0:
                            np.right_shift(scaled, shift, out=scaled)
                        else:
                            np.left_shift(scaled, -shift, out=scaled)
                        nb_pyramid_fold(work, scaled, batch.values[first:last])
            if next_end_seq <= start_seq:
                todo.pop(0)
            else:
                part[3] = next_end_seq
                if count:
                    # Newest first: what is left ends where this fetch began (rows sharing its
                    # oldest ns may be among them)
                    part[1] = min(b, max(a, oldest_ns))
            fetches += 1
            if time.perf_counter_ns() >= deadline_ns or self._window_posted:
                break
            if max_fetches is not None and fetches >= max_fetches:
                break

        with window.lock:
            if window.closed:
                return
            # The pool rotated during the fold: its rows may be from either session
            if self._generation_fn() != generation:
                todo.clear()
                window._answer_empty(request_id)
                return
            work, window.pyramid = window.pyramid, work
            window.level = level
            window.origin_ns = origin
            window.lo_ns = lo_ns
            window.hi_ns = hi_ns
            window.generation = generation
            window.served_id = request_id
            window.unfolded = tuple((part[0], part[1]) for part in todo)
            window.version += 1
        if todo and work is not None and work.buckets == window.pyramid.buckets:
            window.spare_pyramid = work

    @staticmethod
    @register_warmup(weight=4.0)
    def warmup(helper: "NumbaWarmupHelper"):
        """Compiles what the worker runs (discovery, fetch, ring and pyramid fold, a level joining,
        backfill, a window request) and the pyramid render a plot calls, for one channel and
        several: a one-column array is typed C-contiguous, several columns Fortran. Here rather
        than in the plotter, so a process without it (a bench, headless use) doesn't compile on
        the worker. Needs CircularLogPool.warmup's rows."""
        for history in warmup_histories(helper):
            _warmup_window(helper, history.num_channels)
            with history.lock:
                history.pyramid = grow_pyramid(history.pyramid, 2)
                newest = history.newest_ns()
                out_x = np.zeros(256, dtype=dtypes.PLOT_TS_TYPE)
                out_y = np.zeros(256, dtype=dtypes.PLOT_VAL_TYPE)
                history.render(0, out_x, out_y, newest - 60_000_000_000, newest, 200, 0, False)
                history.render(0, out_x, out_y, newest - 60_000_000_000, newest, 200, newest, True)
                reset_pyramid(history.pyramid)


def _warmup_window(helper: "NumbaWarmupHelper", num_channels: int):
    """A window request served the way the worker serves a plot's (fetch_telemetry_window's
    backward and forward kernels, plus_one as there), then a fold window's. The warmup rows all
    sit before the request's middle: only the edge row the forward side looks for makes its
    kernel run."""
    store = TelemetryHistoryStore(helper.log_pool, helper.array_pool)
    window = store.open_window(helper.floats_mod.id, num_channels, rows_per_side=64)
    now_ns = helper.time_ns()
    store.request_window(window, now_ns - 60_000_000_000, now_ns + 60_000_000_000, store.generation)
    store._serve_windows()
    store.close_window(window)

    # A fold window: the fold and render kernels with the shared pyramid's types (no kernel of
    # its own), on its one-level pyramid and shifted times
    fold = store.open_fold_window(helper.floats_mod.id, num_channels)
    store.request_fold_window(fold, now_ns - 60_000_000_000, now_ns, 4, store.generation)
    store._fold_windows(time.perf_counter_ns() + 60_000_000_000)
    with fold.lock:
        out_x = np.zeros(256, dtype=dtypes.PLOT_TS_TYPE)
        out_y = np.zeros(256, dtype=dtypes.PLOT_VAL_TYPE)
        fold.render(0, out_x, out_y, now_ns - 60_000_000_000, now_ns, 200, 0, False)
    store.close_window(fold)


def warmup_histories(helper: "NumbaWarmupHelper") -> list:
    """A one-channel and a several-channel ModuleHistory of helper's float module, discovered,
    fetched, folded and backfilled through the store's own worker pass. A ring smaller than
    CircularLogPool.warmup's rows, so the backfill has older rows to load."""
    module_id = helper.floats_mod.id
    store = TelemetryHistoryStore(helper.log_pool, helper.array_pool, max_points=256)
    store.backfill_budget_s = 60.0
    several = store.acquire(module_id)
    store.poll()
    histories = [several] if several.num_channels > 1 else []

    one = ModuleHistory(module_id, store.max_points, store.generation)
    one.allocate(1)
    one.num_channels = 1
    one.ref_count = 1
    store._feed(one, helper.log_pool.latest_sequence(), store._now_fn())
    if one.fills:
        store._backfill_entry(one, time.perf_counter_ns() + 60_000_000_000)
    histories.insert(0, one)
    return histories
