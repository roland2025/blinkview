# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Shared per-module telemetry history for plots (wiki:plans/plot-history-pyramid.md).

One TelemetryHistoryStore per registry. A plot acquires the modules it shows; one background
worker does every log_pool read for them and folds the rows into each module's raw ring, so
several plots of one module share one fetch and one ring, and the UI thread never fetches.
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
from blinkview.core.types.telemetry import TelemetryBufferBundle
from blinkview.ops.telemetry import nb_fast_insert_mirrored_buffer

if TYPE_CHECKING:
    from blinkview.core.array_pool import NumpyArrayPool
    from blinkview.core.numpy_log import CircularLogPool
    from blinkview.core.task_manager import TaskManager

DEFAULT_MAX_POINTS = 50_000

# Worker cadence; plot redraw rates (1 Hz default) are independent of it.
WORKER_INTERVAL_S = 0.1

# Rows folded per lock hold: the UI thread waits at most one chunk's copy, not a whole backlog.
FOLD_CHUNK_ROWS = 16_384

# A failed discovery scans the whole pool backwards; a module without numeric rows (a text log
# dropped into a plot) would otherwise pay that every worker tick.
DISCOVERY_RETRY_NS = 500_000_000


class ModuleHistory:
    """One module's history, shared by every plot showing it.

    Written only by the store's worker. Readers take `lock` around a kernel that reads the ring
    (bundle() included) and compare `version` (read without the lock) with the version they last
    drew. `num_channels` is 0 until the worker has found the module's channel count and folded
    its first fetch."""

    def __init__(self, module_id: int, max_points: int, generation: int):
        self.module_id = module_id
        self.max_points = max_points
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

    def fold(self, batch: TelemetryBatch):
        """Appends `batch` to the ring. Caller holds the lock; only the worker (and warmup)
        writes."""
        self.head, self.size = nb_fast_insert_mirrored_buffer(
            self.x_data, self.x_data_int64, self.y_data, self.head, self.size, batch, self.max_points
        )
        self.version += 1

    def _reset(self, generation: int):
        """Empties the ring for a new session; the channel count and arrays are kept."""
        with self.lock:
            self.head = 0
            self.size = 0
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

    def newest_ns(self) -> int:
        """Time of the newest row, 0 when empty. Caller holds the lock."""
        if self.size == 0:
            return 0
        return int(self.x_data_int64[self.head - 1])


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
    ):
        self.log_pool = log_pool
        self.array_pool = array_pool
        self.max_points = int(max_points)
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
                entry = ModuleHistory(module_id, self.max_points, self._generation)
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
            self._task_id = tasks.run_periodic(interval_s, self.poll)

    def stop(self):
        """Stops the worker and waits out a pass already running."""
        if self._task_id is not None and self._tasks is not None:
            self._tasks.stop_periodic(self._task_id)
        self._task_id = None
        self._tasks = None
        with self._poll_lock:
            pass

    def poll(self):
        """One worker pass: discovery and fetch for every held module."""
        with self._poll_lock:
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
            self.max_points,
            entry.effective_mask,
        ) as batch:
            entry.last_seq = batch.watermark
            count = batch.times.size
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
