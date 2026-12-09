# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from threading import Lock
from typing import TYPE_CHECKING, Iterator, Optional, Tuple

import numpy as np

from blinkview.core import dtypes
from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.types.modules import MODULE_TEMP_ID_BASE
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.module_snapshot import (
    MAX_MSG_BYTES,
    ModuleSnapshotParams,
    nb_build_snapshot_as_of,
    nb_copy_live_valid_modules,
    nb_copy_snapshot_state,
    nb_sync_changed_modules,
    nb_update_master_arrays_reverse,
)
from blinkview.utils.dev_mode import dev_print

if TYPE_CHECKING:
    from blinkview.core.id_registry.tables import IndexedStringTable
    from blinkview.core.numpy_log import CircularLogPool
    from blinkview.core.warmup import NumbaWarmupHelper


class ModuleSnapshot:
    """
    A ref-counted, point-in-time view of module statuses backed by pooled arrays.
    Consumers should use this as a context manager to ensure release.
    """

    __slots__ = (
        "ts_h",
        "seq_h",
        "lvl_h",
        "lens_h",
        "buf_h",
        "_bundle",
        "last_known_seq",
        "_ref_count",
        "_lock",
    )

    def __init__(self, ts_h, seq_h, lvl_h, lens_h, buf_h, count: int, last_known_seq: int):
        self.ts_h = ts_h
        self.seq_h = seq_h
        self.lvl_h = lvl_h
        self.lens_h = lens_h
        self.buf_h = buf_h

        self._bundle = ModuleSnapshotParams(
            timestamps=ts_h.array,
            sequence_ids=seq_h.array,
            levels=lvl_h.array,
            lengths=lens_h.array,
            buffer=buf_h.array,
            count=count,
            capacity=len(ts_h.array),
        )
        self.last_known_seq = last_known_seq

        self._ref_count = 1  # Initially held by the tracker
        self._lock = Lock()

    def bundle(self) -> ModuleSnapshotParams:
        """Returns the Numba-compatible NamedTuple for kernel ingestion."""
        return self._bundle

    def retain(self):
        """Increments reference count for safe cross-thread consumption."""
        with self._lock:
            if self._ref_count <= 0:
                raise RuntimeError("Cannot retain a ModuleSnapshot that has already been released to the pool.")
            self._ref_count += 1
        return self

    def is_sole_holder(self) -> bool:
        """True when only one reference is left - the caller's own, so nobody else is reading."""
        with self._lock:
            return self._ref_count == 1

    def rebind(self, count: int, last_known_seq: int):
        """Points a recycled snapshot at a new module count and high-water mark. Only for its sole
        holder (see is_sole_holder)."""
        self._bundle = self._bundle._replace(count=count)
        self.last_known_seq = last_known_seq

    def release(self):
        """Decrements reference count. If 0, returns all underlying arrays to the global pool."""
        with self._lock:
            self._ref_count -= 1
            if self._ref_count > 0:
                return

        self._bundle = None

        for h in (self.ts_h, self.seq_h, self.lvl_h, self.lens_h, self.buf_h):
            if h is not None:
                h.release()

        self.ts_h = self.seq_h = self.lvl_h = self.lens_h = self.buf_h = None

    def get_message(self, module_id: int) -> str:
        """Decodes the message for a module using the stored length."""
        b = self._bundle
        if module_id >= b.count or b.sequence_ids[module_id] == 0:
            return ""

        length = b.lengths[module_id]
        off = module_id * MAX_MSG_BYTES
        return b.buffer[off : off + length].tobytes().decode("utf-8", errors="replace")

    def get_level(self, module_id: int) -> int:
        """Safely retrieves the level integer for a given module."""
        b = self._bundle
        if module_id >= b.count:
            return 0
        return b.levels[module_id]

    def get_sequence(self, module_id: int) -> int:
        """Safely retrieves the sequence ID for a given module. Returns 0 if empty or out of bounds."""
        b = self._bundle
        if module_id >= b.count:
            return 0
        return b.sequence_ids[module_id]

    def __iter__(self) -> Iterator[Tuple[int, int, str]]:
        """Yields (timestamp, sequence, message) for modules that have actual data."""
        b = self._bundle
        for i in range(b.count):
            seq = b.sequence_ids[i]

            # If seq is 0, this module has no data yet.
            # Skip or yield empty to avoid printing "ghost" bytes from the pool.
            if seq == 0:
                yield b.timestamps[i], 0, ""
                continue

            length = b.lengths[i]
            off = i * MAX_MSG_BYTES
            msg = b.buffer[off : off + length].tobytes().decode("utf-8", errors="replace")
            yield b.timestamps[i], seq, msg

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()

    def debug_print(self, table: "IndexedStringTable" = None):
        """Prints the contents of this specific snapshot."""
        b = self._bundle
        print(f"--- ModuleSnapshot Dump | Last Known Seq: {self.last_known_seq} ---")
        print(f"Capacity: {b.capacity} | Module Count: {b.count}")

        for i, (ts, seq, msg) in enumerate(self):
            if seq == 0:
                continue  # Skip modules that haven't received data

            if table is not None:
                mod_name = table.get_string(i)
                print(f"  i={i:<4} mod={mod_name:<32} ts={ts:<18} seq={seq:<10} msg='{msg}'")
            else:
                print(f"  i={i:<4} ts={ts:<18} seq={seq:<10} msg='{msg}'")

        print("--- End Snapshot Dump ---")


class LatestModuleValueTracker:
    __slots__ = (
        "_log_pool",
        "_array_pool",
        "_module_table",
        "time_ns",
        "_initialized",
        "last_known_seq",
        "_current_snapshot",
        "_spare_snapshot",
        "_update_lock",
        "_scrub_cache",
        "_scrub_spare",
        "_scrub_cache_ts_ns",
        "_first_seen_ts",
        "_first_seen_seq",
        "_first_seen_coverage_ts",
    )

    def __init__(
        self, log_pool: "CircularLogPool", modules_table: "IndexedStringTable", array_pool: "NumpyArrayPool", time_ns
    ):
        self._log_pool: "CircularLogPool" = log_pool
        self._array_pool: "NumpyArrayPool" = array_pool
        self._module_table: "IndexedStringTable" = modules_table

        self.time_ns = time_ns

        self._initialized = False

        self.last_known_seq = dtypes.SEQ_TYPE(0)

        self._update_lock = Lock()

        m_bundle = self._module_table.bundle()
        initial_capacity = max(1024, m_bundle.count)

        self._current_snapshot = self._allocate_snapshot(initial_capacity, m_bundle.count, 0)
        # The snapshot published before the current one, still referenced by the tracker so that
        # update() can bring it up to date and publish it again instead of allocating and copying
        # every module - see update().
        self._spare_snapshot: Optional[ModuleSnapshot] = None

        self._scrub_cache: Optional[ModuleSnapshot] = None
        # The replay cache before the current one, recycled the same way as _spare_snapshot.
        self._scrub_spare: Optional[ModuleSnapshot] = None
        self._scrub_cache_ts_ns: Optional[int] = None

        # Persistent, tracker-lifetime "first occurrence per module" table - see update()'s
        # docstring for why piggybacking on its existing scan is sufficient (no separate
        # prescan). 0 in _first_seen_seq means "not yet confirmed one way or the other" (matches
        # SEQ_NONE); _first_seen_coverage_ts gates trusting a 0 entry as genuinely "confirmed
        # absent" vs. "haven't looked far enough yet".
        self._first_seen_ts = np.zeros(initial_capacity, dtype=dtypes.TS_TYPE)
        self._first_seen_seq = np.zeros(initial_capacity, dtype=dtypes.SEQ_TYPE)
        self._first_seen_coverage_ts = dtypes.TS_UNSPECIFIED

    def reset(self) -> None:
        """Forgets every tracked value, as if freshly constructed - for session rotation
        (plans/session-rotation.md), after the log pool has been emptied in place. The next
        update() rescans the (new, small) pool from scratch rather than resuming from
        last_known_seq, so rows that arrived between the pool's rotation and this call are picked
        up too. Snapshots already handed out stay valid until their holders release them."""
        with self._update_lock:
            m_bundle = self._module_table.bundle()
            capacity = max(1024, m_bundle.count)

            old_snapshot = self._current_snapshot
            self._current_snapshot = self._allocate_snapshot(capacity, m_bundle.count, 0)
            old_snapshot.release()
            # Sequences can repeat after a rotation, which would make a spare's stale modules
            # look up to date to nb_sync_changed_modules - here and for the replay spare below.
            if self._spare_snapshot is not None:
                self._spare_snapshot.release()
                self._spare_snapshot = None

            self._drop_replay_cache_locked()

            self._first_seen_ts = np.zeros(capacity, dtype=dtypes.TS_TYPE)
            self._first_seen_seq = np.zeros(capacity, dtype=dtypes.SEQ_TYPE)
            self._first_seen_coverage_ts = dtypes.TS_UNSPECIFIED

            self._initialized = False
            self.last_known_seq = dtypes.SEQ_TYPE(0)

    def drop_replay_cache(self) -> None:
        """Releases the REPLAY scrub cache and its spare - two full snapshots, ~16 MB each with
        30,000 modules - for when the playback clock is no longer in REPLAY. The next REPLAY
        position is rebuilt without a cache; get_replay_snapshot() falls back to the live snapshot
        until then."""
        if self._scrub_cache is None and self._scrub_spare is None:
            return  # the common LIVE case, polled at 10 Hz: no need for the lock
        with self._update_lock:
            self._drop_replay_cache_locked()

    def _drop_replay_cache_locked(self) -> None:
        for snap in (self._scrub_cache, self._scrub_spare):
            if snap is not None:
                snap.release()
        self._scrub_cache = None
        self._scrub_spare = None
        self._scrub_cache_ts_ns = None

    @staticmethod
    @register_warmup
    def warmup(helper: "NumbaWarmupHelper"):
        """Builds the helper's dummy tracker and triggers compilation for Module Snapshot
        tracking and state copying (nb_copy_snapshot_state, nb_update_master_arrays_reverse,
        and the playback-scrub nb_build_snapshot_as_of).
        Requires data in the pool, provided by NumbaWarmupHelper.exercise_logging_kernels().
        Assigns the tracker onto helper.tracker so other warmup callbacks (e.g.
        TelemetryTableModel.warmup) can reuse it."""

        dev_print("[Warmup] LatestModuleValueTracker ...")

        tracker = LatestModuleValueTracker(
            helper.log_pool, helper.registry.modules_table, helper.array_pool, helper.time_ns
        )
        tracker.update()

        # update() only reaches nb_sync_changed_modules from its second tick with new rows, which
        # the helper's static pool never has.
        current_b = tracker._current_snapshot.bundle()
        spare = tracker._allocate_snapshot(current_b.capacity, current_b.count, 0)
        nb_sync_changed_modules(current_b, spare.bundle(), current_b.count)
        spare.release()

        # Optionally exercise the string decoding/iterator logic
        with tracker.get_snapshot() as snap:
            for _ in snap:
                break

        # Compile the playback-scrub "rebuild as of a past ts" path - once for the full/cold-scan
        # branch, once more at a later ts_ns to exercise the forward-incremental (cache-hit)
        # branch, and once at an earlier ts_ns to exercise the backward-jump (pre-seeded
        # found_mask) branch - all three are the same compiled kernel/types, but this confirms
        # the Python-side branching logic itself runs cleanly, not just that it compiles.
        now_ns = helper.time_ns()
        with tracker.build_snapshot_as_of(now_ns) as replay_snap:
            for _ in replay_snap:
                break
        with tracker.build_snapshot_as_of(now_ns + 1) as replay_snap:
            for _ in replay_snap:
                break
        with tracker.build_snapshot_as_of(now_ns - 1) as replay_snap:
            for _ in replay_snap:
                break

        # And once at ts=0 (before any real data existed) to compile+exercise the
        # confirmed-absent first-occurrence pre-seeding branch specifically.
        with tracker.build_snapshot_as_of(0) as replay_snap:
            for _ in replay_snap:
                break

        # Exercise the background-thread-facing wrappers too (update_replay/get_replay_snapshot)
        # - same compiled kernel as above, just confirms this thin API surface runs cleanly.
        tracker.update_replay(now_ns)
        with tracker.get_replay_snapshot() as replay_snap:
            for _ in replay_snap:
                break

        dev_print("[Warmup] LatestModuleValueTracker ... done")

    def _allocate_snapshot(self, capacity: int, count: int, last_known_seq: int) -> ModuleSnapshot:
        """Acquires pool arrays and constructs a snapshot holding no data: every module's
        sequence, level, length and ts zeroed. Pooled arrays come back holding whatever their last
        user left, and a module with no data must read as level 0 - the telemetry table paints
        that level - in this snapshot and in every later one that recycles it, since
        nb_sync_changed_modules skips modules whose sequence is 0 on both sides. The message
        buffer is left as it is: a length of 0 covers it."""
        ts_h = self._array_pool.acquire(capacity, dtype=dtypes.TS_TYPE)
        seq_h = self._array_pool.acquire(capacity, dtype=dtypes.SEQ_TYPE)
        lvl_h = self._array_pool.acquire(capacity, dtype=dtypes.LEVEL_TYPE)
        lens_h = self._array_pool.acquire(capacity, dtype=dtypes.LEN_TYPE)
        buf_h = self._array_pool.acquire(capacity * MAX_MSG_BYTES, dtype=dtypes.BYTE)
        for h in (ts_h, seq_h, lvl_h, lens_h):
            h.array.fill(0)

        return ModuleSnapshot(ts_h, seq_h, lvl_h, lens_h, buf_h, count, last_known_seq)

    @staticmethod
    def _reuse(spare: Optional[ModuleSnapshot], count: int, last_known_seq: int) -> Optional[ModuleSnapshot]:
        """`spare` (the tracker's own reference to a snapshot it published before), if it can be
        written to as the next one: nobody but the tracker holds it and it has room for `count`
        modules. Otherwise the tracker lets go of it (it returns to the pool once its last reader
        does) and the caller allocates a new one.

        A reader that read _current_snapshot before the spare stopped being current can still
        retain it after this check; get_snapshot() hands it out only while it is current again,
        so such a reader retries instead of reading it mid-write. The replay cache is only ever
        retained under _update_lock, so it has no such reader."""
        if spare is None:
            return None
        if spare.bundle().capacity >= count and spare.is_sole_holder():
            spare.rebind(count, last_known_seq)
            return spare
        spare.release()
        return None

    def _grow_first_seen(self, count: int):
        """Grows the persistent first-occurrence table alongside the snapshot capacity - plain
        numpy arrays, not pool-acquired (this is tracker-lifetime bookkeeping, not a per-call
        ref-counted handout like ModuleSnapshot). np.resize on growth *tiles* the old contents to
        fill the new shape rather than zero-filling, so the newly added tail must be zeroed
        explicitly afterward - matching nb_copy_snapshot_state's "cleanse the tail" behavior."""
        old_capacity = self._first_seen_seq.shape[0]
        if count > old_capacity:
            new_capacity = max(count, old_capacity * 2)
            self._first_seen_ts = np.resize(self._first_seen_ts, new_capacity)
            self._first_seen_ts[old_capacity:] = 0
            self._first_seen_seq = np.resize(self._first_seen_seq, new_capacity)
            self._first_seen_seq[old_capacity:] = 0

    def _scan_new_rows(self, new_b: ModuleSnapshotParams, current_count: int, lks, end_seq, initialized: bool):
        """Writes every row after lks, up to end_seq, into new_b (newest per module) and returns
        (new high-water mark, lowest skipped seq or 0)."""
        new_high_water = lks

        # lks is a SEQ_TYPE on the first tick but a plain int (segment.last_sequence_id's
        # cache) afterwards - pin the kernel arg to one type so warmup's single update()
        # covers the only specialization.
        lks_kernel = dtypes.SEQ_TYPE(lks)

        # Lowest seq of a row whose module was registered after current_count was read (0 if
        # none) - the high-water mark must stay below it so the next tick revisits that row.
        lowest_skipped_seq = 0
        min_skipped_id = MODULE_TEMP_ID_BASE

        # get_reversed_snapshot_since (not get_reversed_snapshot) since this is an incremental
        # "what's new since last tick" query - already-consumed cold segments can never
        # contribute a row newer than lks again, so retaining them every 60Hz tick was pure
        # overhead (see CircularLogPool.get_reversed_snapshot_since's docstring).
        with self._log_pool.get_reversed_snapshot_since(lks) as segments:
            for segment in segments:
                if segment.size == 0:
                    continue

                # Check the segment header before diving into the kernel
                seg_last_seq = segment.last_sequence_id
                if seg_last_seq <= lks:
                    break

                if seg_last_seq > new_high_water:
                    new_high_water = min(seg_last_seq, int(end_seq))

                hit_boundary, seg_skipped_seq, seg_skipped_id = nb_update_master_arrays_reverse(
                    segment.bundle,
                    new_b,
                    current_count,
                    lks_kernel,
                    end_seq,
                    initialized,
                    self._first_seen_ts,
                    self._first_seen_seq,
                )
                if seg_skipped_seq and (not lowest_skipped_seq or seg_skipped_seq < lowest_skipped_seq):
                    lowest_skipped_seq = seg_skipped_seq
                min_skipped_id = min(min_skipped_id, int(seg_skipped_id))

                if hit_boundary:
                    break

        # A row exists only after its module registered, so a skipped id still past the count
        # re-read now never registered here (a replayed session mounted without its
        # id_registry.json); holding the mark for it would rescan from that row every tick.
        if lowest_skipped_seq and min_skipped_id >= self._module_table.count:
            lowest_skipped_seq = 0

        if lowest_skipped_seq:
            new_high_water = min(new_high_water, lowest_skipped_seq - 1)
        return new_high_water, lowest_skipped_seq

    def update(self):
        """Folds the rows logged since the last call into a new snapshot and publishes it.

        Two snapshots take turns: the one published before the current one (the spare) is
        brought up to date by copying only the modules whose row changed since, then the new rows
        are written into it. Copying every module instead made each 60 Hz tick cost milliseconds
        with tens of thousands of modules (one per logcat tag), even with no new rows at all."""
        with self._update_lock:
            lks = self.last_known_seq
            initialized = self._initialized

            m_bundle = self._module_table.bundle()
            current_count = m_bundle.count

            old_snap = self._current_snapshot
            old_b = old_snap.bundle()

            # Captured *before* scanning (not after) so a race with data arriving mid-scan can
            # only under-report coverage, never over-report it - see LatestModuleValueTracker's
            # docstring on why an over-reported coverage watermark would be unsafe.
            pool_newest_at_scan_start = self._log_pool.get_time_bounds()[1]
            # The scan's bound. Every row up to it has a refreshed segment cache; newer ones can
            # sit in a segment whose cache (and so the high-water mark) doesn't cover them yet, and
            # the mark would end below sequences the snapshot already holds. Read after the bounds
            # above (taken under the pool lock): every row they cover is within it.
            end_seq = dtypes.SEQ_TYPE(self._log_pool.latest_sequence())

            # No row past the high-water mark and no newly registered module: the published
            # snapshot is still exact. A mark held back for a skipped row stays below end_seq, so
            # that row is still revisited every tick.
            if initialized and end_seq <= lks and current_count == old_b.count:
                # Every row the bounds above cover is folded in, so coverage advances as after a
                # full tick. Without this, a row landing between the last full tick's bounds read
                # and its end_seq read kept coverage below it for good once rows stopped, and
                # REPLAY scrubs past it lost the confirmed-absent shortcut.
                self._first_seen_coverage_ts = pool_newest_at_scan_start
                return

            capacity = old_b.capacity
            if current_count > capacity:
                capacity = max(current_count, capacity * 2)

            recycled = self._reuse(self._spare_snapshot, current_count, lks)
            self._spare_snapshot = None
            if recycled is not None:
                new_snap = recycled
            else:
                new_snap = self._allocate_snapshot(capacity, current_count, lks)
            # Nothing else references new_snap until it is published: an error on the way must
            # hand its arrays back to the pool rather than drop them.
            try:
                if recycled is not None:
                    nb_sync_changed_modules(old_b, new_snap.bundle(), old_b.count)
                else:
                    nb_copy_snapshot_state(old_b, new_snap.bundle())
                self._grow_first_seen(current_count)
                new_high_water, lowest_skipped_seq = self._scan_new_rows(
                    new_snap.bundle(), current_count, lks, end_seq, initialized
                )
            except BaseException:
                new_snap.release()
                raise

            new_snap.last_known_seq = new_high_water
            self._initialized = True
            # A skipped row has no first_seen entry yet, so coverage must not vouch for it -
            # REPLAY would read the module as confirmed absent.
            if not lowest_skipped_seq:
                self._first_seen_coverage_ts = pool_newest_at_scan_start

            self._current_snapshot = new_snap
            self.last_known_seq = new_high_water
            # Kept, not released: the next update() recycles it (see _reuse).
            self._spare_snapshot = old_snap

    def get_snapshot(self) -> ModuleSnapshot:
        """The latest published snapshot, retained for the caller. Lock-free: the tracker may
        publish a new one at any point in here."""
        while True:
            snap = self._current_snapshot
            try:
                snap.retain()
            except RuntimeError:
                # Released to the pool between reading it and retaining it.
                continue
            # No longer current by the time it was retained: update() may already be writing into
            # it as the next snapshot (see _reuse), so it can't be handed out.
            if snap is self._current_snapshot:
                return snap
            snap.release()

    def build_snapshot_as_of(self, ts_ns: int) -> ModuleSnapshot:
        """Playback-scrub counterpart to get_snapshot(): rebuilds a ModuleSnapshot holding the
        latest-per-module message as of an arbitrary past `ts_ns`, instead of the tracker's
        incrementally-maintained "latest ever" snapshot. Callers (widgets following
        registry.playback_clock in REPLAY) are expected to call this once per follow tick.

        Bidirectional incremental cache: unlike the old always-rescan-everything version, this
        keeps the last-built snapshot (`_scrub_cache`) - which already doubles as "the latest
        known occurrence per module we've resolved so far" - and the ts_ns it represents
        (`_scrub_cache_ts_ns`).

        Key fact this relies on: because every scan visits segments newest-to-oldest and only
        ever records a module's *first* sighting (skipping rows for already-found modules), a
        resolved module's cached (ts, seq) is guaranteed to be its true latest occurrence at or
        before `_scrub_cache_ts_ns`, and - just as importantly - the gap between `cached_ts` and
        `_scrub_cache_ts_ns` is *proven empty* for that module (nothing in there, or it would
        have been found first). A cached "no data" entry (seq == 0) is the same fact taken to
        its limit: no occurrence exists anywhere at or before `_scrub_cache_ts_ns`.

        The two directions exploit this differently:
        - **Forward** (`ts_ns >= _scrub_cache_ts_ns`): moves the anchor *past* the previously
          proven-empty range into genuinely new, never-scanned territory - a newer row could
          exist there for any module, so `found_mask` starts all-False and every cached value is
          only a fallback default (already seeded into `b`) used if nothing newer turns up. Only
          the segments covering the new `(cached_ts, ts_ns]` window need scanning at all.
        - **Backward** (`ts_ns < _scrub_cache_ts_ns`): as long as a module's `cached_ts <= ts_ns`,
          the new anchor still falls inside that same already-proven-empty range - nothing can
          possibly be found for it there, so it's pre-seeded straight into `found_mask` as found,
          skipping it entirely without touching a single row (this is the "reduced search space"
          that keeps a small backward step cheap). A confirmed "no data" entry stays pre-seeded
          too, for the same reason. Only modules whose cached occurrence is now excluded
          (`cached_ts > ts_ns`) are reset to "not found" and re-resolved via an unbounded scan
          (no lower bound to stop at, since how far back their next-older occurrence sits isn't
          known in advance).

        Two further pre-seeding passes below (before any segment scanning) close the gap the
        cache above can't: the very first call on a fresh tracker, and a module registered after
        the cache was last built. Both are populated by update() (the always-running LIVE
        tracker) rather than by a prior call to this method:
        - `_first_seen_seq[mod] == 0` (persistent, tracker-lifetime) means genuinely zero data
          exists anywhere at or before `_first_seen_coverage_ts` - modules that never log at all
          resolve instantly, permanently, with zero segment access.
        - `_current_snapshot` (update()'s continuously-maintained "latest ever per module") is
          used directly for any module whose latest-ever occurrence is already at or before
          ts_ns - correct because nothing newer can exist for it anywhere. One caveat: during
          *live* ingestion (not REPLAY, where the pool is already fully static) this is only as
          fresh as update()'s last tick (60Hz) - a row that arrived in the last ~16ms and hasn't
          been folded into `_current_snapshot` yet could theoretically be missed. Accepted as
          equivalent to the LIVE view's own existing staleness bound (get_snapshot() has the
          identical property), not a new risk this introduces.
        """
        with self._update_lock:
            m_bundle = self._module_table.bundle()
            count = m_bundle.count

            cache = self._scrub_cache
            # A module registered after the cache was built was never scanned for it, so a cache
            # with fewer modules can't answer from its own rows alone.
            cache_complete = cache is not None and cache.bundle().count == count
            if cache_complete and ts_ns == self._scrub_cache_ts_ns:
                return cache.retain()

            # The cache before this one, brought up to the current cache by copying only the
            # modules whose row differs - as update() does with its spare - instead of copying
            # every module on every playhead move.
            snap = self._reuse(self._scrub_spare, count, 0)
            self._scrub_spare = None
            recycled = snap is not None
            if not recycled:
                snap = self._allocate_snapshot(max(1024, count), count, 0)
            # Nothing else references snap until it is cached: an error on the way must hand its
            # arrays back to the pool rather than drop them.
            try:
                self._fill_as_of(snap.bundle(), recycled, cache, cache_complete, count, ts_ns)
            except BaseException:
                snap.release()
                raise

            # Kept, not released: the next call recycles it.
            self._scrub_spare = cache
            self._scrub_cache = snap.retain()
            self._scrub_cache_ts_ns = ts_ns
            return snap

    def _fill_as_of(
        self,
        b: ModuleSnapshotParams,
        recycled: bool,
        cache: Optional[ModuleSnapshot],
        cache_complete: bool,
        count: int,
        ts_ns: int,
    ):
        """build_snapshot_as_of's rebuild into b: start from the cache (recycled: b is the cache
        before it, so only changed modules are copied), then resolve what the cache can't."""
        if cache is not None:
            cache_b = cache.bundle()
            cache_count = cache_b.count
            if recycled:
                nb_sync_changed_modules(cache_b, b, cache_count)
            else:
                nb_copy_snapshot_state(cache_b, b)

            found_mask = np.zeros(count, dtype=np.bool_)

            if ts_ns >= self._scrub_cache_ts_ns:
                # Forward: every cached module's occurrence might still be superseded by a
                # *newer* row somewhere in the new (cached_ts, ts_ns] window, so found_mask
                # must stay False for all of them - the kernel needs to actually look at that
                # window and overwrite where it finds something newer. If it finds nothing,
                # the copied-forward cached value (already in `b`) is correctly left as-is.
                # A module the cache doesn't cover needs an unbounded scan.
                min_ts_ns_exclusive = self._scrub_cache_ts_ns if cache_complete else dtypes.TS_UNSPECIFIED
            else:
                # Backward: there is no "newer row in between" to look for - a resolved
                # module's cached occurrence is by construction its latest at or before the
                # *old* (larger) anchor, so if cached_ts <= ts_ns it's already exactly the
                # answer for ts_ns too (see docstring fact) and can be pre-seeded as found,
                # skipping it entirely. Only modules whose cached occurrence now falls after
                # ts_ns (or genuinely have none, which stays true for any smaller anchor) get
                # re-resolved by scanning for their next-older occurrence.
                still_valid = (cache_b.sequence_ids[:cache_count] == 0) | (cache_b.timestamps[:cache_count] <= ts_ns)
                found_mask[:cache_count] = still_valid

                invalidated = np.nonzero(~still_valid)[0]
                if invalidated.size:
                    # Clear the now-inapplicable (too-new) cached value so an unresolved
                    # module reads as "no data" rather than leaking it if nothing older is
                    # found. Level, length and ts too: the telemetry table paints the level of
                    # a module with no data, and nb_sync_changed_modules, comparing sequences
                    # only, would otherwise leave a recycled snapshot's own stale ones.
                    b.sequence_ids[invalidated] = 0
                    b.levels[invalidated] = 0
                    b.lengths[invalidated] = 0
                    b.timestamps[invalidated] = 0

                # Invalidated modules may need to look arbitrarily far back for their
                # next-older occurrence - no lower bound to stop at.
                min_ts_ns_exclusive = dtypes.TS_UNSPECIFIED

            remaining = int(count - np.count_nonzero(found_mask))
        else:
            # No cache, so nothing to carry over: every module starts empty, whether the
            # snapshot is fresh or (should a spare ever outlive its cache) recycled.
            b.sequence_ids[:] = 0
            b.levels[:] = 0
            b.lengths[:] = 0
            b.timestamps[:] = 0
            found_mask = np.zeros(count, dtype=np.bool_)
            remaining = count
            min_ts_ns_exclusive = dtypes.TS_UNSPECIFIED

        # Two more pre-seeding passes, independent of whether a scrub cache exists at all -
        # both close the "first call on a fresh tracker" gap the cache-based pre-seeding
        # above can't help with, since they're populated by update() (the always-running
        # LIVE tracker) rather than by a prior build_snapshot_as_of call.
        if remaining > 0:
            # Confirmed-absent modules (persistent first-occurrence table): a module with
            # no recorded first occurrence, where update() has scanned far enough (coverage)
            # to vouch for that, genuinely has zero data anywhere at or before ts_ns - no
            # need to touch a single segment for it, ever. Cheap vectorized check, no kernel
            # call, so it runs before the live-valid kernel pass below.
            if ts_ns <= self._first_seen_coverage_ts:
                fs_limit = min(count, self._first_seen_seq.shape[0])
                confirmed_absent = (~found_mask[:fs_limit]) & (self._first_seen_seq[:fs_limit] == 0)
                newly_confirmed = int(np.count_nonzero(confirmed_absent))
                if newly_confirmed:
                    found_mask[:fs_limit] |= confirmed_absent
                    remaining -= newly_confirmed

        if remaining > 0:
            # Live-valid modules: _current_snapshot (update()'s continuously-maintained
            # "latest ever per module") already holds the correct answer for any module whose
            # latest-ever occurrence is at or before ts_ns - nothing newer than it exists
            # anywhere, live or otherwise. Resolves the extremely common "anchor at/near the
            # live edge" case for free.
            remaining = nb_copy_live_valid_modules(
                self._current_snapshot.bundle(), b, count, ts_ns, found_mask, remaining
            )

        if remaining > 0:
            with self._log_pool.get_reversed_snapshot() as segments:
                for segment in segments:
                    if remaining <= 0:
                        break
                    if segment.size == 0:
                        continue

                    # A segment entirely newer than ts_ns can't contribute anything (every
                    # row would just be skipped by the kernel's own `ts > max_ts_ns` check
                    # anyway) - skip the whole (row-by-row linear scan) kernel call using its
                    # cached start_ts, same as fetch_telemetry_window/scan_history_window -
                    # see plans/fetch-telemetry-window-cold-segment-perf.md.
                    if segment.start_ts > ts_ns:
                        continue

                    # Segments are visited newest-to-oldest here - once one is entirely at or
                    # before min_ts_ns_exclusive, every remaining (older) segment is too, so
                    # it's safe to stop entirely rather than just skipping this one. Only
                    # fires on the forward path (min_ts_ns_exclusive = TS_UNSPECIFIED on the
                    # first-ever call and on any backward jump).
                    if segment.end_ts <= min_ts_ns_exclusive:
                        break

                    all_found, remaining = nb_build_snapshot_as_of(
                        segment.bundle, b, count, ts_ns, min_ts_ns_exclusive, found_mask, remaining
                    )
                    if all_found:
                        break

    def update_replay(self, ts_ns: int) -> None:
        """Background-thread counterpart to update(): recomputes and stores the replay scrub
        cache (build_snapshot_as_of's own _scrub_cache), discarding the returned handle - callers
        read the result cheaply via get_replay_snapshot() instead of consuming this call's return
        value directly. Intended to be driven by a periodic background task (see
        Registry._tick_replay_snapshot) rather than called from the UI thread."""
        self.build_snapshot_as_of(ts_ns).release()

    def get_replay_snapshot(self) -> ModuleSnapshot:
        """Cheap read-side counterpart to get_snapshot(), for the REPLAY-follow case: retains
        whatever update_replay() last computed instead of computing inline on the calling
        (typically UI) thread. Falls back to get_snapshot() (the LIVE "latest ever" state) for
        the brief window before the first update_replay() call has run after entering REPLAY -
        a reasonable placeholder, not a special empty-allocation path."""
        with self._update_lock:
            cache = self._scrub_cache
            if cache is not None:
                return cache.retain()
        return self.get_snapshot()

    def debug_print(self):
        """Helper to print the current active snapshot."""
        with self.get_snapshot() as snap:
            # Pass our table into the snapshot's print logic
            snap.debug_print(self._module_table)

    def update_and_print(self):
        self.update()
        # self.debug_print()
