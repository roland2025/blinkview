# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Shared per-module telemetry history for plots (wiki:plans/plot-history-pyramid.md).

One TelemetryHistoryStore per registry. A plot acquires the modules it shows; one background
worker does every log_pool read for them and folds the rows into each module's raw ring and
min/max pyramid, so several plots of one module share one fetch, and the UI thread never fetches.
The raw ring holds the newest max_points rows; the pyramid the whole history since the module was
acquired, at a resolution that falls with age.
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
    fetch_telemetry_arrays,
    get_telemetry_anchor,
)
from blinkview.core.types.log_batch import TelemetryBatch
from blinkview.core.types.telemetry import TelemetryBufferBundle, TelemetryPyramid
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.telemetry import nb_fast_insert_mirrored_buffer
from blinkview.ops.telemetry_pyramid import (
    PYRAMID_BUCKETS,
    PYRAMID_LEVEL0_SHIFT,
    allocate_pyramid,
    grow_pyramid,
    nb_pyramid_fold,
    nb_pyramid_render,
    pyramid_covered_from_ns,
    pyramid_levels_for_span,
    reset_pyramid,
)

if TYPE_CHECKING:
    from blinkview.core.array_pool import NumpyArrayPool
    from blinkview.core.numpy_log import CircularLogPool
    from blinkview.core.task_manager import TaskManager
    from blinkview.core.warmup import NumbaWarmupHelper

DEFAULT_MAX_POINTS = 50_000

# Worker cadence; plot redraw rates (1 Hz default) are independent of it.
WORKER_INTERVAL_S = 0.1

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


class ModuleHistory:
    """One module's history, shared by every plot showing it.

    Written only by the store's worker. Readers take `lock` around a kernel that reads the ring or
    the pyramid (bundle() and render() included) and compare `version` (read without the lock)
    with the version they last drew. `num_channels` is 0 until the worker has found the module's
    channel count and folded its first fetch."""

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
        # (start_ns, end_ns) spans the worker skipped: the module's rows there were never folded.
        # Replaced whole, so a reader needs no lock.
        self.gaps: tuple = ()

        # Worker-only state
        self.last_seq = SEQ_NONE
        self.temp_floats: Optional[np.ndarray] = None
        # Passed to every fetch, which would otherwise allocate a permissive mask per call
        self.effective_mask = np.zeros(module_id + 1, dtype=dtypes.LEVEL_TYPE)
        self.next_discovery_ns = 0
        self.ref_count = 0
        self.error_logged = False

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
            pyramid = self.pyramid
            oldest = min(int(pyramid.bounds[0]), int(times[0]))
            newest = max(int(pyramid.bounds[1]), int(times[-1]))
            levels = pyramid_levels_for_span(newest - oldest, pyramid.buckets)
            if levels > pyramid.n_levels:
                pyramid = self.pyramid = grow_pyramid(pyramid, levels)
            nb_pyramid_fold(pyramid, times, batch.values)
        self.version += 1

    def _reset(self, generation: int):
        """Empties the ring and the pyramid for a new session; the channel count and arrays are
        kept."""
        with self.lock:
            self.head = 0
            self.size = 0
            if self.pyramid is not None:
                reset_pyramid(self.pyramid)
            self.gaps = ()
            self.generation = generation
            self.version += 1
        self.last_seq = SEQ_NONE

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


class TelemetryHistoryStore:
    """Owned by the registry. acquire()/release() are reference counted and called from the UI
    thread; poll() is the worker pass, run by start()'s periodic task (or directly in tests)."""

    def __init__(
        self,
        log_pool: "CircularLogPool",
        array_pool: "NumpyArrayPool",
        max_points: int = DEFAULT_MAX_POINTS,
        generation_fn: Callable[[], int] = lambda: 0,
        logger=None,
        pyramid_buckets: int = PYRAMID_BUCKETS,
    ):
        self.log_pool = log_pool
        self.array_pool = array_pool
        self.max_points = int(max_points)
        self.pyramid_buckets = int(pyramid_buckets)
        self._generation_fn = generation_fn
        self._generation = generation_fn()
        self.logger = logger

        self._entries: dict[int, ModuleHistory] = {}
        # Rebuilt on acquire/release, so the worker iterates without the store lock and without
        # allocating a list per tick.
        self._entries_snapshot: tuple[ModuleHistory, ...] = ()
        self._lock = threading.Lock()
        # One worker pass at a time: a test's direct poll() can overlap the periodic task.
        self._poll_lock = threading.Lock()

        self._discovery_workspace = allocate_discovery_workspace()
        self._tasks: Optional["TaskManager"] = None
        self._task_id: Optional[str] = None

    @property
    def generation(self) -> int:
        """The session generation the store last reset to."""
        return self._generation

    def acquire(self, module_id: int) -> ModuleHistory:
        """The module's history, created on first acquire; the worker feeds it until the last
        holder releases it."""
        module_id = int(module_id)
        with self._lock:
            entry = self._entries.get(module_id)
            if entry is None:
                entry = ModuleHistory(module_id, self.max_points, self._generation, self.pyramid_buckets)
                self._entries[module_id] = entry
                self._entries_snapshot = tuple(self._entries.values())
            entry.ref_count += 1
            return entry

    def release(self, entry: ModuleHistory):
        """Drops one hold; the last one drops the module's history (reopening a plot refetches)."""
        with self._lock:
            if entry.ref_count <= 0:
                return
            entry.ref_count -= 1
            if entry.ref_count == 0 and self._entries.get(entry.module_id) is entry:
                del self._entries[entry.module_id]
                self._entries_snapshot = tuple(self._entries.values())

    def held_module_ids(self) -> list[int]:
        return [entry.module_id for entry in self._entries_snapshot]

    def start(self, tasks: "TaskManager", interval_s: float = WORKER_INTERVAL_S):
        if self._task_id is None:
            self._tasks = tasks
            self._task_id = tasks.run_periodic(interval_s, self._periodic_poll)

    def stop(self):
        """Stops the worker and waits out a pass already running."""
        if self._task_id is not None and self._tasks is not None:
            self._tasks.stop_periodic(self._task_id)
        self._task_id = None
        self._tasks = None
        with self._poll_lock:
            pass

    def _periodic_poll(self):
        # A pass the scheduler handed to the pool just before stop() can reach the lock after
        # stop() has returned; it must not touch the histories then.
        with self._poll_lock:
            if self._task_id is not None:
                self._poll_locked()

    def poll(self):
        """One worker pass: discovery and fetch for every held module."""
        with self._poll_lock:
            self._poll_locked()

    def _poll_locked(self):
        generation = self._generation_fn()
        entries = self._entries_snapshot
        if generation != self._generation:
            self._generation = generation
            for entry in entries:
                entry._reset(generation)

        latest_seq = self.log_pool.latest_sequence()
        for entry in entries:
            try:
                self._feed(entry, latest_seq)
            except Exception as e:
                # TaskManager drops a periodic task's exception silently; log it once per
                # module instead of every tick.
                if not entry.error_logged:
                    entry.error_logged = True
                    if self.logger is not None:
                        self.logger.exception("Plot history: fetch failed for module %s", entry.module_id, exc=e)
                    else:
                        print(f"[TelemetryHistoryStore] fetch failed for module {entry.module_id}: {e!r}")

    def _feed(self, entry: ModuleHistory, latest_seq: int):
        num_channels = entry.num_channels
        if num_channels == 0:
            now_ns = time.monotonic_ns()
            if now_ns < entry.next_discovery_ns:
                return
            anchor_seq, num_channels = get_telemetry_anchor(
                self.log_pool, entry.module_id, SEQ_NONE, self._discovery_workspace, self.max_points
            )
            if num_channels <= 0:
                entry.next_discovery_ns = now_ns + DISCOVERY_RETRY_NS
                return
            entry.allocate(num_channels)
            entry.last_seq = dtypes.SEQ_TYPE(anchor_seq - 1) if anchor_seq > 0 else SEQ_NONE
        elif entry.last_seq != SEQ_NONE and entry.last_seq >= latest_seq:
            return

        with fetch_telemetry_arrays(
            self.array_pool,
            self.log_pool,
            entry.module_id,
            entry.last_seq,
            num_channels,
            entry.temp_floats,
            # One more than the ring holds: a fetch that comes back short skipped nothing
            self.max_points + 1,
            entry.effective_mask,
        ) as batch:
            entry.last_seq = batch.watermark
            count = batch.times.size
            # A full fetch holds only the newest of the rows since the last pass, and may have
            # skipped older ones. The first fetch of a module skips nothing it ever held.
            if count > self.max_points and entry.size:
                skipped_from = entry.newest_ns() + 1
                skipped_to = int(batch.times_int64[0])
                if skipped_to > skipped_from:
                    entry.gaps = (entry.gaps + ((skipped_from, skipped_to),))[-MAX_GAPS:]
            if count <= FOLD_CHUNK_ROWS:
                with entry.lock:
                    if count:
                        entry.fold(batch)
                    entry.num_channels = num_channels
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

    @staticmethod
    @register_warmup(weight=4.0)
    def warmup(helper: "NumbaWarmupHelper"):
        """Compiles what the worker runs (discovery, fetch, ring and pyramid fold, a level joining)
        and the pyramid render a plot calls, for one channel and several: a one-column array is
        typed C-contiguous, several columns Fortran. Here rather than in the plotter, so a process
        without it (a bench, headless use) doesn't compile on the worker. Needs CircularLogPool.
        warmup's rows."""
        for history in warmup_histories(helper):
            with history.lock:
                history.pyramid = grow_pyramid(history.pyramid, 2)
                newest = history.newest_ns()
                out_x = np.zeros(256, dtype=dtypes.PLOT_TS_TYPE)
                out_y = np.zeros(256, dtype=dtypes.PLOT_VAL_TYPE)
                history.render(0, out_x, out_y, newest - 60_000_000_000, newest, 200, 0, False)
                history.render(0, out_x, out_y, newest - 60_000_000_000, newest, 200, newest, True)
                reset_pyramid(history.pyramid)


def warmup_histories(helper: "NumbaWarmupHelper") -> list:
    """A one-channel and a several-channel ModuleHistory of helper's float module, discovered,
    fetched and folded through the store's own worker pass."""
    module_id = helper.floats_mod.id
    store = TelemetryHistoryStore(helper.log_pool, helper.array_pool, max_points=1024)
    several = store.acquire(module_id)
    store.poll()
    histories = [several] if several.num_channels > 1 else []

    one = ModuleHistory(module_id, store.max_points, store.generation)
    one.allocate(1)
    one.num_channels = 1
    store._feed(one, helper.log_pool.latest_sequence())
    histories.insert(0, one)
    return histories
