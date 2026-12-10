# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from collections import deque
from contextlib import ExitStack, contextmanager
from itertools import chain
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING, Iterable, Optional

import numpy as np

from blinkview.core import dtypes
from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.types.log_batch import TelemetryBatch
from blinkview.core.types.telemetry import TsWindowBundle
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.segments import nb_copy_batch_to_segment
from blinkview.ops.telemetry import (
    nb_count_module_occurrences_backwards,
    nb_extract_telemetry_segment_before,
    nb_extract_telemetry_segment_to_end,
    nb_extract_telemetry_segment_window_backward,
    nb_extract_telemetry_segment_window_forward,
    nb_peek_segment_channels_backwards,
)
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.log_level import LogLevel

if TYPE_CHECKING:
    from blinkview.core.cold_storage_archiver import ColdStorageArchiver


class SegmentSnapshot:
    """
    A context-managed snapshot of segments.
    Ensures memory isn't recycled while a query is running.
    """

    def __init__(self, segments_iter: Iterable[PooledLogBatch]):
        # Single pass: consumes the iterator, retains segments, and builds the final list
        self.segments: list[PooledLogBatch] = [seg.retain() for seg in segments_iter]

    def __enter__(self):
        return self.segments

    def __exit__(self, exc_type, exc_val, exc_tb):
        for seg in self.segments:
            seg.release()


def _remove_by_identity(segments: deque, segment: PooledLogBatch) -> bool:
    """Removes `segment` itself (not an equal one) from `segments`; False if it isn't there.
    Checks the left end first: the archiver finishes segments in the order they were listed."""
    if segments and segments[0] is segment:
        segments.popleft()
        return True
    for i, listed in enumerate(segments):
        if listed is segment:
            del segments[i]
            return True
    return False


def insert_truncated_error(
    batch: "PooledLogBatch", ts_ns: int, module: int, device: int, seq: int, msg_bytes: bytes, limit: int = 512
) -> bool:
    """
    Standalone utility to force a log into a batch with truncation.
    Decoupled from the PooledLogBatch class to keep the primitive lean.
    """
    suffix = b" ... [TRUNCATED]"

    if len(msg_bytes) > limit:
        # Precision slice to ensure total length is exactly 'limit'
        msg_bytes = msg_bytes[: limit - len(suffix)] + suffix

    # Note: LogLevel.ERROR.value should be imported from your constants
    return batch.insert(
        ts_ns=ts_ns,
        rx_ts_ns=ts_ns,
        level=LogLevel.ERROR.value,
        module=module,
        device=device,
        seq=seq,
        msg_bytes=msg_bytes,
    )


class CircularLogPool:
    def __init__(
        self,
        global_pool: NumpyArrayPool,
        max_pieces: int = 16,
        final_buffer_bytes: int = 32 * 1024 * 1024,
        cold_max_pieces: int = 0,
        cold_storage_dir: Optional[str] = None,
        persist_cold_storage: bool = False,
        logger=None,
    ):
        self._global_pool = global_pool
        self.max_pieces = max_pieces
        self.final_buffer_bytes = final_buffer_bytes

        # Initial "probe" settings (1MB)
        self.current_buffer_bytes = 1024 * 1024
        initial_chars_per_log = 32
        self.segment_capacity = self.current_buffer_bytes // initial_chars_per_log

        self.segments: deque[PooledLogBatch] = deque()
        self.segment_counter = 0
        # The most rows any segment this pool has held can have. A scan's indices buffer must hold
        # a whole segment's matches, and segments remounted from a persisted session or made before
        # segment_capacity dropped (probe phase, a smaller buffer_size_mb) exceed segment_capacity.
        self._largest_segment_capacity = 0
        self.active_segment: Optional[PooledLogBatch] = None

        self.sequence: dtypes.SEQ_TYPE = SEQ_NONE
        self._lock = Lock()
        self._optimized = False

        # Set by freeze_cold_storage_from_now() once a replay session's historical backfill
        # finishes - rows appended from that sequence onward (this process's own live
        # system-log messages layered on top of the loaded replay, most typically) are never
        # archived to cold storage, see _should_archive_to_cold.
        self.frozen_since_sequence_id: Optional[int] = None

        # --- Cold (disk-backed) tier - see plans/mmap-coldstore.md ---
        self.cold_max_pieces = cold_max_pieces
        self.cold_segments: deque[PooledLogBatch] = deque()
        # Set while release_all() persists the hot tier: the cap then no longer applies, see there.
        self._persisting_on_close = False
        # Hot segments handed to the archiver whose cold copy isn't in cold_segments yet, oldest
        # first, each holding a reference of the pool's own. Snapshots read them between the cold
        # and hot tiers: without them a scan in that window would skip their rows.
        self._archiving: deque[PooledLogBatch] = deque()
        # Segments clear() took out of _archiving while their write was still running, with the
        # pool's reference: _handle_archived throws their cold copies away.
        self._discarded_archiving: deque[PooledLogBatch] = deque()
        self._logger = logger
        self._archiver: Optional["ColdStorageArchiver"] = None
        # Paths that failed to delete on a previous eviction - typically because a concurrent
        # GUI fetch still held a SegmentSnapshot retain() on that exact segment, so
        # PooledLogBatch.release() didn't actually drop its ref-count to zero yet and the mmap
        # (on Windows) still had the file locked. Retried opportunistically on every later
        # eviction rather than given up on - the retaining reader eventually releases, at which
        # point the file becomes deletable, but nothing else would ever come back for it.
        self._pending_cold_deletions: list[str] = []
        # Hot segments dropped under self._lock, released by the caller after it (see _evict_hot_segment)
        self._evicted_hot: list[PooledLogBatch] = []

        # True if any pre-existing cold segment files were found and remounted below (from a
        # previous run with cold_storage_persist_on_close enabled) - callers that would otherwise
        # re-parse/re-ingest an entire session from its original source (e.g.
        # UnifiedLogReplay/MainWindow.start_replay) check this to skip doing so, since the data
        # is already here.
        self.resumed_from_existing_cold_storage = False
        self._persist_cold_storage = persist_cold_storage

        if cold_max_pieces > 0 and cold_storage_dir:
            self._mount_existing_cold_segments(cold_storage_dir)

            from blinkview.core.cold_storage_archiver import ColdStorageArchiver

            self._archiver = ColdStorageArchiver(
                cold_storage_dir, on_archived=self._handle_archived, logger=logger, persist=persist_cold_storage
            )

        self._rotate_segment()

    def _mount_existing_cold_segments(self, cold_storage_dir) -> None:
        """Remounts any cold segments already sitting in cold_storage_dir (persisted by a
        previous run's cold_storage_persist_on_close) instead of starting with an empty cold tier
        and (for a replay) forcing a caller to re-parse the entire original session from scratch.
        Two possible sources per segment, preferring whichever is cheaper:

        - A raw `segment_*.blkseg` file directly in cold_storage_dir - memory-mapped as-is
          (PooledLogBatch.from_memmap), same as always.
        - A zstd-compressed `segment_*.blkseg.zst` archive in the sibling `cold-archive/`
          directory (core/cold_archive.py, see plans/cold-storage-compression.md), for a segment
          that was compressed at the end of a previous session and never re-materialized as a raw
          file since - decompressed straight into an owned in-memory buffer
          (PooledLogBatch.from_compressed_archive), never touching disk for the decompressed
          bytes. Skipped if a raw copy already exists (no reason to redundantly re-decompress
          something a previous mount already materialized).

        Sorted by filename across both sources together - segment_*.blkseg names are zero-padded
        and assigned in archive order, so lexical order is chronological order regardless of which
        source a given segment came from.

        Also advances self.sequence past the highest mounted segment's last_seq, so any new rows
        ingested after this (live data, or a resumed replay continuing past what's cached) get
        sequence numbers that continue this pool's existing monotonic numbering instead of
        colliding with it. Trusts whatever's on disk completely - no validation against the
        original source (e.g. a session's unified log) is attempted; if that source changed since
        these files were written, the caller/user is expected to clear cold_storage_dir manually
        to force a fresh re-parse instead."""
        from blinkview.core.cold_segment import ColdSegmentMeta, read_cold_segment_header

        cold_dir = Path(cold_storage_dir)
        if not cold_dir.is_dir():
            return

        raw_paths = {p.name: p for p in cold_dir.glob("segment_*.blkseg")}

        archive_dir = cold_dir.parent / "cold-archive"
        archive_paths = {}
        if archive_dir.is_dir():
            for p in archive_dir.glob("segment_*.blkseg.zst"):
                raw_name = p.name[: -len(".zst")]
                if raw_name not in raw_paths:
                    archive_paths[raw_name] = p

        names = sorted(raw_paths.keys() | archive_paths.keys())
        if not names:
            return

        highest_seq = int(self.sequence)
        for name in names:
            try:
                if name in raw_paths:
                    path = raw_paths[name]
                    header = read_cold_segment_header(path)
                    meta = ColdSegmentMeta(
                        str(path), header.earliest_ts, header.latest_ts, header.first_seq, header.last_seq
                    )
                    segment = PooledLogBatch.from_memmap(str(path), metadata=meta)
                else:
                    segment = PooledLogBatch.from_compressed_archive(archive_paths[name])
            except (OSError, ValueError) as e:
                if self._logger:
                    self._logger.warning("Skipping unreadable persisted cold segment '%s': %s", name, e)
                continue

            self.cold_segments.append(segment)
            self._note_segment_capacity(segment)
            highest_seq = max(highest_seq, int(segment.last_sequence_id))

        if self.cold_segments:
            self.resumed_from_existing_cold_storage = True
            self.sequence = dtypes.SEQ_TYPE(highest_seq)
            if self._logger:
                self._logger.info(
                    "Resumed %s persisted cold segment(s) from %s (sequence continues from %s).",
                    len(self.cold_segments),
                    cold_dir,
                    highest_seq,
                )

    def latest_sequence(self):
        return self.sequence

    def _held_segments(self) -> Iterable[PooledLogBatch]:
        """Every segment holding rows, oldest to newest. Call with self._lock held."""
        return chain(self.cold_segments, self._archiving, self.segments)

    def first_retained_sequence(self) -> int:
        """The sequence of the oldest row still held (cold or hot) - or latest_sequence() + 1
        when nothing is (just after a session rotation): a reader whose cursor is below this
        minus one has lost rows to eviction. Read under the lock from the segments' cached first
        sequence, so no segment is retained."""
        with self._lock:
            for segment in self._held_segments():
                first = segment.first_sequence_id
                if first != SEQ_NONE:
                    return int(first)
            return int(self.sequence) + 1

    @property
    def cold_storage_active(self) -> bool:
        """True while a cold-storage archiver is attached (cold storage enabled with a dir)."""
        return self._archiver is not None

    def freeze_cold_storage_from_now(self):
        """Marks every row appended from this point on as ineligible for cold-storage archival.
        Called once a replay session's historical backfill has fully landed in log_pool (either
        immediately, if resumed_from_existing_cold_storage, or once UnifiedLogReplay finishes
        streaming it in) - anything appended after that is this process's own live activity
        (e.g. SystemLogger messages) layered on top of the loaded replay, which shouldn't get
        mixed into that replay's own cold storage. frozen_since_sequence_id holds the last
        sequence assigned before the freeze, so that row itself still archives."""
        with self._lock:
            self.frozen_since_sequence_id = int(self.sequence)

    def _should_archive_to_cold(self, segment: PooledLogBatch) -> bool:
        """False once frozen_since_sequence_id is set and this segment's rows were all appended
        after that point - see freeze_cold_storage_from_now."""
        if self.frozen_since_sequence_id is None:
            return True
        first_seq = segment.first_sequence_id
        return first_seq == SEQ_NONE or int(first_seq) <= self.frozen_since_sequence_id

    def _handle_archived(self, source: PooledLogBatch, cold_segment: Optional[PooledLogBatch]):
        """Called from the archiver's background thread once `source` has been written to disk
        and reopened as a memmap-backed PooledLogBatch (`cold_segment`, None if the write
        failed). Swaps it for its cold copy in one lock section, so a scan sees the rows in one
        tier or the other, and, if that pushes the cold tier past cold_max_pieces, evicts
        (releases + deletes the file for) the oldest one - same eviction shape as the hot tier's
        max_pieces handling."""
        to_evict = None
        with self._lock:
            listed = _remove_by_identity(self._archiving, source)
            if not listed and _remove_by_identity(self._discarded_archiving, source):
                # Its rows predate clear()'s reset numbering.
                listed = True
                to_evict = cold_segment
            elif cold_segment is not None:
                self.cold_segments.append(cold_segment)
                self._note_segment_capacity(cold_segment)
                if len(self.cold_segments) > self.cold_max_pieces and not self._persisting_on_close:
                    to_evict = self.cold_segments.popleft()

        if listed:
            # The pool's reference; the archiver still holds its own. An unlisted source came
            # from release_all's persist flush, which hands the hot tier over without listing it.
            source.release()
        if to_evict is not None:
            self._evict_cold_segment(to_evict)

    def _evict_hot_segment(self, hot_segment: PooledLogBatch):
        """Hands a segment falling out of the hot (RAM) tier off to the cold-storage archiver if
        one is configured and the segment isn't past frozen_since_sequence_id, otherwise releases
        it outright - the pre-existing, cold-storage-off behavior, also applied to frozen
        segments so they're dropped rather than archived. Shared by _rotate_segment's normal path
        and update_max_pieces' immediate-shrink path so both go through the same archive-or-drop
        decision.

        Called with self._lock held. A dropped segment is only queued here: the caller takes the
        queue with _take_evicted() before leaving the lock and releases it afterwards. A release
        that frees its message buffer holds the GIL for ~10 ms per 128 MB, and under the lock it
        also blocked every reader of this pool (the GUI's get_time_bounds) for that long."""
        if self._archiver is not None and self._should_archive_to_cold(hot_segment):
            # Listed before the hand-off: the archiver may finish it before archive() returns.
            self._archiving.append(hot_segment.retain())
            if not self._archiver.archive(hot_segment):
                # Dropped (queue full): archive() released its reference, this is the pool's.
                self._archiving.pop()
                self._evicted_hot.append(hot_segment)
        else:
            self._evicted_hot.append(hot_segment)

    def _take_evicted(self) -> list:
        """The hot segments _evict_hot_segment dropped, for the caller to release outside self._lock."""
        evicted = self._evicted_hot
        if evicted:
            self._evicted_hot = []
        return evicted

    def _evict_cold_segment(self, cold_segment: PooledLogBatch):
        meta = cold_segment.metadata
        path = meta.path if meta is not None else None
        cold_segment.release()
        if path and not self._try_delete_cold_file(path):
            # Most likely a concurrent GUI fetch still holds a SegmentSnapshot retain() on this
            # exact segment, so release() above didn't drop the ref-count to zero yet and the
            # mmap (on Windows) still has the file locked - don't give up on it, just defer.
            if self._logger:
                self._logger.warning("Cold segment file locked, will retry deletion later: %s", path)
            self._pending_cold_deletions.append(path)
        self._retry_pending_cold_deletions()

    def _try_delete_cold_file(self, path: str) -> bool:
        """Returns True if the file no longer exists afterward (deleted just now, or already
        gone) - False if it's still there (e.g. still memory-mapped by a concurrent reader on
        Windows), in which case the caller should keep it in _pending_cold_deletions."""
        try:
            Path(path).unlink(missing_ok=True)
            return True
        except OSError:
            return False

    def _retry_pending_cold_deletions(self):
        if not self._pending_cold_deletions:
            return
        still_pending = [p for p in self._pending_cold_deletions if not self._try_delete_cold_file(p)]
        if self._logger and len(still_pending) < len(self._pending_cold_deletions):
            self._logger.info(
                "Deleted %s previously-locked cold segment file(s) on retry.",
                len(self._pending_cold_deletions) - len(still_pending),
            )
        self._pending_cold_deletions = still_pending

    def _rotate_segment(self):
        if not self._optimized and self.active_segment is not None:
            self._apply_real_world_heuristics()

        if len(self.segments) >= self.max_pieces:
            self._evict_hot_segment(self.segments.popleft())

        # Create using standard PooledLogBatch (Unified class)
        new_segment = self._global_pool.create(
            PooledLogBatch,
            req_capacity=self.segment_capacity,
            buffer_bytes=self.current_buffer_bytes,
            metadata=self.segment_counter,
            has_levels=True,
            has_modules=True,
            has_devices=True,
            has_sequences=True,
            has_pids=True,
            has_tids=True,
        )

        self.segments.append(new_segment)
        self._note_segment_capacity(new_segment)
        self.active_segment = new_segment
        self.segment_counter += 1

    def _note_segment_capacity(self, segment: PooledLogBatch):
        if segment.capacity > self._largest_segment_capacity:
            self._largest_segment_capacity = segment.capacity

    def _apply_real_world_heuristics(self):
        seg = self.active_segment
        if seg and seg.size > 0:
            avg_bytes_per_msg = seg.msg_cursor / seg.size
            self.current_buffer_bytes = self.final_buffer_bytes

            # Calculate capacity based on the target byte size
            potential_capacity = int(self.current_buffer_bytes / avg_bytes_per_msg)
            self.segment_capacity = max(1000, min(potential_capacity, 2_000_000))
            self._optimized = True

    # def insert(self, ts_ns: int, level: int, module: int, device: int, seq: int, msg_bytes: bytes):
    #     with self._lock:
    #         # Type safety check for the IDE
    #         if not self.active_segment:
    #             return
    #
    #         success = self.active_segment.insert(ts_ns, msg_bytes, level, module, device, seq)
    #         if not success:
    #             self._rotate_segment()
    #             self.active_segment.insert(ts_ns, msg_bytes, level, module, device, seq)

    def get_reversed_snapshot(self) -> SegmentSnapshot:
        """Newest-to-oldest. Hot (RAM) segments are always newer than cold (disk) ones, so hot is
        yielded first, then cold - each half individually newest-first."""
        with self._lock:
            return SegmentSnapshot(
                chain(reversed(self.segments), reversed(self._archiving), reversed(self.cold_segments))
            )

    def get_reversed_snapshot_since(self, last_known_seq) -> SegmentSnapshot:
        """Like get_reversed_snapshot(), but for incremental "what's new since last tick"
        consumers (LatestModuleValueTracker.update(), LogSegmentScanner.scan_tail) - skips
        retain()/release() entirely for any cold segment that can't possibly contain a row newer
        than last_known_seq, instead of retaining every segment in both tiers unconditionally.

        Cold segments are archived once and never written to again, so once a cold segment's
        on-disk-derived last_seq (segment.metadata.last_seq - a ColdSegmentMeta field, immutable
        for the life of the segment, unlike the PooledLogBatch.last_sequence_id cache property
        which release()/clear() resets) is <= last_known_seq, it can never become relevant to
        this query again either. cold_segments is oldest-to-newest, so scanning it newest-first
        and stopping at the first segment that's already too old skips every older one too, in
        one pass, with no per-segment lock acquisition at all for the skipped ones.

        Reading segment.metadata here (rather than retaining first) is safe without a
        retain()-then-check-for-races dance: this whole method runs inside self._lock, the same
        lock every eviction path (_rotate_segment/_evict_hot_segment/_evict_cold_segment/
        _handle_archived) already holds before mutating self.segments/self.cold_segments - no
        segment this method is looking at can be evicted out from under it.

        Hot segments, and those still being archived, are always retained regardless of
        relevance - there are only max_pieces of them plus the archiver's small queue, so skipping
        them isn't worth the extra branch (see plans/lazy-retain-skip-for-fetch-scans.md)."""
        with self._lock:
            relevant = list(reversed(self.segments))
            relevant.extend(reversed(self._archiving))
            for seg in reversed(self.cold_segments):
                meta = seg.metadata
                if meta is not None and meta.last_seq <= last_known_seq:
                    break
                relevant.append(seg)
            return SegmentSnapshot(relevant)

    def get_snapshot(self) -> SegmentSnapshot:
        """Oldest-to-newest: cold segments, those being archived, then hot segments."""
        with self._lock:
            return SegmentSnapshot(self._held_segments())

    def get_counts(self) -> tuple[int, int, int]:
        """Returns (current_total_rows, max_total_rows, latest_sequence). current_total already
        summed both tiers' rows, but max_total used to only account for the hot tier's capacity
        (self.max_pieces * active_cap), ignoring the cold tier entirely - once cold storage held
        real data, the reported usage percentage (current/max) would be inflated, potentially
        past 100%, since the numerator grew with cold rows the denominator never counted. Cold
        segments aren't retained by this call (unlike get_snapshot()), so approximating their
        capacity as `active_cap` too (the same per-piece assumption already made for hot pieces)
        is enough to fix the ratio without touching every cold segment's own capacity."""
        with self._lock:
            # Segments still being written to disk too: their rows are held, only moving tiers
            current_total = sum(seg.size for seg in self._held_segments())
            active_cap = self.active_segment.capacity if self.active_segment else self.segment_capacity
            max_total = (self.max_pieces + self.cold_max_pieces) * active_cap
            return current_total, max_total, int(self.sequence)

    def get_time_bounds(self) -> tuple[int, int]:
        """Returns (earliest_ts_ns, latest_ts_ns) of currently retained rows (hot + cold), or
        (0, 0) if empty. Reads straight from each boundary segment's cached start_ts/end_ts
        (see PooledLogBatch) rather than indexing into its bundle arrays, so this never has to
        fault in a cold segment's mmap'd pages just to answer a bounds query."""
        with self._lock:
            if self.cold_segments:
                earliest = self.cold_segments[0].start_ts
            elif self._archiving:
                earliest = self._archiving[0].start_ts
            elif self.segments and self.segments[0].size:
                earliest = self.segments[0].start_ts
            else:
                return 0, 0

            newest = self.active_segment
            if newest is not None and newest.size:
                latest = newest.end_ts
            elif self.segments and self.segments[-1].size:
                latest = self.segments[-1].end_ts
            elif self._archiving:
                latest = self._archiving[-1].end_ts
            elif self.cold_segments:
                latest = self.cold_segments[-1].end_ts
            else:
                latest = 0

            return int(earliest), int(latest)

    def find_ts_n_rows_away(self, current_ts_ns: int, delta_rows: int) -> int:
        """Returns the timestamp of the row `delta_rows` positions away from `current_ts_ns` in
        the combined hot+cold chronological row sequence - positive steps forward (newer),
        negative steps backward (older). Clamps to the nearest available row if `delta_rows`
        overshoots either end (returns the oldest/newest retained row's timestamp rather than
        raising). Unfiltered: walks every retained row regardless of level/module filter state -
        PlaybackClock (the only caller) has no concept of a UI filter, that's a per-widget
        concern layered on top by whatever's actually rendering the scrubbed position.

        Rows sharing `current_ts_ns` exactly are treated as "at" the current position (not past
        it) on both sides, so stepping by 1 from a tie always lands on a genuinely different row
        rather than re-selecting one of several rows at the same instant."""
        if delta_rows == 0:
            return current_ts_ns

        if delta_rows > 0:
            with self.get_snapshot() as segments:
                remaining = delta_rows
                last_ts = current_ts_ns
                for seg in segments:
                    if seg.size == 0:
                        continue
                    ts = seg.bundle.timestamps[: seg.size]
                    start_idx = int(np.searchsorted(ts, current_ts_ns, side="right"))
                    available = seg.size - start_idx
                    if available <= 0:
                        continue
                    if remaining <= available:
                        return int(ts[start_idx + remaining - 1])
                    remaining -= available
                    last_ts = int(ts[seg.size - 1])
                return last_ts
        else:
            with self.get_reversed_snapshot() as segments:
                remaining = -delta_rows
                first_ts = current_ts_ns
                for seg in segments:
                    if seg.size == 0:
                        continue
                    ts = seg.bundle.timestamps[: seg.size]
                    end_idx = int(np.searchsorted(ts, current_ts_ns, side="left"))  # rows strictly before
                    available = end_idx
                    if available <= 0:
                        continue
                    if remaining <= available:
                        return int(ts[end_idx - remaining])
                    remaining -= available
                    first_ts = int(ts[0])
                return first_ts

    def seq_before_ts(self, ts_ns: int) -> int:
        """Sequence number of the newest row older than ts_ns, SEQ_NONE when no held row is.
        Bounds a sequence-ranged fetch (fetch_telemetry_before) to a time range: the rows of
        [a, b] are those with seq_before_ts(a) < seq <= seq_before_ts(b + 1). Rows are stored in
        time order (the reorder stage runs before the pool), so a binary search on one segment's
        timestamps finds it; a row that arrived later than the reorder delay may fall outside."""
        ts_ns = int(ts_ns)
        with self.get_reversed_snapshot() as segments:
            for segment in segments:
                size = segment.size
                if size == 0 or segment.start_ts >= ts_ns:
                    continue
                bundle = segment.bundle
                index = int(np.searchsorted(bundle.timestamps[:size], ts_ns, side="left"))
                return int(bundle.sequences[index - 1])
        return int(SEQ_NONE)

    def set_persist_cold_storage(self, persist: bool) -> None:
        """Switches whether cold storage survives release_all()/process exit. Adjustable live,
        unlike the cold tier's enabled/dir - only consulted at teardown (release_all() and the
        archiver's atexit cleanup)."""
        self._persist_cold_storage = persist
        if self._archiver is not None:
            self._archiver.set_persist(persist)

    def release_all(self):
        if self._archiver is not None and self._persist_cold_storage:
            # Flush the hot tier to disk too, instead of just dropping it on release() below -
            # the whole point of persisting is that reopening this session later finds the
            # *complete* dataset, not just whatever had already been evicted to cold by the time
            # the app closed. archive() takes ownership of the segment (its own documented
            # contract) - it must not be touched again after this, including the release() loop
            # further down, so it's removed from self.segments here rather than left for that
            # loop to find.
            with self._lock:
                # The flushed copies join the cold tier through _handle_archived. Its cap would
                # delete as many of the session's oldest files as there are hot segments, and
                # every file of a persisted session is meant to stay.
                self._persisting_on_close = True
                live = [seg for seg in self.segments if seg.size > 0]
                to_archive = [seg for seg in live if self._should_archive_to_cold(seg)]
                to_drop = [seg for seg in live if not self._should_archive_to_cold(seg)]
                self.segments.clear()
                self.active_segment = None
            for seg in to_drop:
                seg.release()
            # block=True: the whole hot tier is handed over at once, typically far more segments
            # than the archiver's small queue holds - a non-blocking hand-off would drop the rest
            # (the newest data of the session). Waiting is fine here; this is teardown, not the
            # ingestion path.
            for seg in to_archive:
                self._archiver.archive(seg, block=True)

        # Stop the archiver (and let it drain whatever's already in its queue - including any
        # hot segments just handed off above) *before* draining segments/cold_segments -
        # otherwise a segment handed off just before shutdown could still land in cold_segments
        # via _handle_archived() after we've already emptied it, orphaning both the
        # PooledLogBatch reference and its on-disk file.
        if self._archiver is not None:
            self._archiver.stop()

        with self._lock:
            while self.segments:
                self.segments.popleft().release()
            while self.cold_segments:
                self.cold_segments.popleft().release()
            # Only non-empty if stop() timed out on a stalled write.
            for listed in (self._archiving, self._discarded_archiving):
                while listed:
                    listed.popleft().release()
            self.active_segment = None
            evicted = self._take_evicted()  # only non-empty if a batch_append raised before releasing them

        for segment in evicted:
            segment.release()

        if self._archiver is not None:
            self._archiver.cleanup()
            self._archiver = None

    def rotate_session(self, new_cold_storage_dir=None) -> Optional[Path]:
        """Session rotation (plans/session-rotation.md): hands everything currently in the pool
        over to the session that's ending and continues empty, in place - PlaybackClock,
        LatestModuleValueTracker and the UI all hold this object, so it's never replaced.

        The swap itself (under self._lock, so atomic with batch_append) is quick: the hot and cold
        tiers are detached, a fresh active segment starts, and - if cold storage is on - a new
        archiver takes over at `new_cold_storage_dir`. `self.sequence` is deliberately *not*
        reset (unlike clear()): every consumer's forward watermark stays valid, and the new
        session's rows simply continue the numbering.

        The old tiers are then finished outside the lock, on the calling thread (slow for a big
        hot tier - callers run this off the UI thread): with persist_cold_storage, every hot
        segment is written into the old archiver's directory (blocking, so none are dropped) and
        all cold files are kept; otherwise everything is released and the old directory deleted.
        Returns the old cold directory if it was persisted (the caller dumps the id registry
        there and compresses it), else None."""
        from blinkview.core.cold_storage_archiver import ColdStorageArchiver

        old_archiver = self._archiver
        old_cold: list[PooledLogBatch] = []
        old_cold_lock = Lock()
        old_archiving: list[PooledLogBatch] = []
        old_discarded: list[PooledLogBatch] = []
        stale_cold: list[PooledLogBatch] = []

        def _collect_old(source: PooledLogBatch, cold_segment: Optional[PooledLogBatch]):
            # source is in old_archiving/old_discarded, or still in the pool's lists until the swap.
            if cold_segment is None:
                return
            with self._lock:
                discarded = any(seg is source for seg in chain(self._discarded_archiving, old_discarded))
            with old_cold_lock:
                (stale_cold if discarded else old_cold).append(cold_segment)

        # Before taking self._lock (see set_on_archived's docstring): from here on, anything the
        # old archiver finishes writing - including hot segments evicted by batch_append in the
        # gap before the swap below - belongs to the old session.
        if old_archiver is not None:
            old_archiver.set_on_archived(_collect_old)

        with self._lock:
            hot = [seg for seg in self.segments if seg.size > 0]
            empty = [seg for seg in self.segments if seg.size == 0]
            with old_cold_lock:
                old_cold.extend(self.cold_segments)
            old_archiving.extend(self._archiving)
            old_discarded.extend(self._discarded_archiving)
            self._discarded_archiving.clear()
            self.segments.clear()
            self.cold_segments.clear()
            self._archiving.clear()
            self.active_segment = None

            self._archiver = None
            if old_archiver is not None and new_cold_storage_dir is not None:
                self._archiver = ColdStorageArchiver(
                    new_cold_storage_dir,
                    on_archived=self._handle_archived,
                    logger=self._logger,
                    persist=self._persist_cold_storage,
                )
            self._rotate_segment()

        for seg in empty:
            seg.release()

        persist = old_archiver is not None and self._persist_cold_storage
        for seg in hot:
            if persist:
                old_archiver.archive(seg, block=True)
            else:
                seg.release()

        if old_archiver is None:
            return None

        # Drain completely (timeout=None) - every hot segment handed over above must be on disk
        # and collected before the old tier is released.
        old_archiver.stop(timeout=None)
        for seg in chain(old_archiving, old_discarded):
            seg.release()  # the pool's references; their cold copies went to _collect_old
        with old_cold_lock:
            to_release = list(old_cold)
            old_cold.clear()
            to_delete = list(stale_cold)
        for cold_segment in to_delete:
            self._evict_cold_segment(cold_segment)  # rows from before a clear(), never kept
        for cold_segment in to_release:
            if persist:
                cold_segment.release()  # file stays - it's the old session's archive now
            else:
                self._evict_cold_segment(cold_segment)
        old_archiver.cleanup()  # no-op when persisting, removes the directory otherwise

        return old_archiver.storage_dir if persist else None

    def batch_append(self, batch: PooledLogBatch):
        if (size := batch.size) == 0:
            return

        with self._lock:
            rows_written = 0
            b_src = batch.bundle
            if not b_src:
                return

            while rows_written < size:
                # Fast Path: Symmetrical Copy (Bundle to Bundle)
                copied = nb_copy_batch_to_segment(self.active_segment.bundle, b_src, rows_written, self.sequence)
                if copied > 0:
                    # nb_copy_batch_to_segment writes straight into the segment's arrays,
                    # bypassing PooledLogBatch.insert()/insert_any() - refresh its cheap
                    # first/last seq+ts cache here instead (see
                    # plans/fetch-telemetry-window-cold-segment-perf.md).
                    self.active_segment.note_appended_rows(copied)

                rows_written += copied
                self.sequence += copied

                if rows_written < size:
                    # Check for toxic logs (exceeds current segment buffer)
                    next_msg_len = b_src.lengths[rows_written]
                    toxic_threshold = min(self.current_buffer_bytes, 1024 * 1024)

                    if next_msg_len > toxic_threshold:
                        self._rotate_segment()

                        # Use the unified insert_truncated_error method
                        ts, raw_msg, _lvl, mod, dev, _seq, _e1, _e2, _e3 = batch[rows_written]
                        # The next sequence; it is published below, once the row is stored.
                        insert_truncated_error(self.active_segment, ts, mod, dev, self.sequence + 1, raw_msg)

                        rows_written += 1
                        self.sequence += 1
                    else:
                        self._rotate_segment()

            evicted = self._take_evicted()

        for segment in evicted:
            segment.release()

    def clear(self):
        with self._lock:
            while self.segments:
                self.segments.popleft().release()

            evicted_cold = list(self.cold_segments)
            self.cold_segments.clear()
            # Their writes still finish; _handle_archived then discards the cold copies.
            self._discarded_archiving.extend(self._archiving)
            self._archiving.clear()

            self.segment_counter = 0
            self.sequence = SEQ_NONE
            self.active_segment = None
            self._rotate_segment()

        # Release + delete cold segment files outside the lock (matches release_all's ordering -
        # avoids holding self._lock across filesystem I/O).
        for cold_segment in evicted_cold:
            self._evict_cold_segment(cold_segment)

    def acquire_indices_buffer(self, capacity: Optional[int] = None):
        """
        Acquires a preallocated indices array from the global memory pool.
        Sized by default to accommodate the maximum segment capacity.

        Returns:
            A memory handle. The caller must call .release() on it when finished.
        """
        # The filter kernels bound their writes by max_matches only, so the buffer must hold every
        # row of the largest segment a snapshot can contain, not just of the ones made now.
        req_cap = capacity if capacity is not None else max(self.segment_capacity, self._largest_segment_capacity)
        return self._global_pool.acquire(req_cap, dtype=np.int64)

    def update_max_pieces(self, new_max_pieces: int):
        """
        Dynamically updates the lookback window ceiling.
        Trims older segments immediately if the new ceiling is smaller than the current pool size.
        """
        if new_max_pieces <= 0:
            raise ValueError("max_pieces must be greater than 0")

        with self._lock:
            if self.max_pieces == new_max_pieces:
                return

            self.max_pieces = new_max_pieces

            # Immediately evict excess historical chunks if the window was shrunk
            while len(self.segments) > self.max_pieces:
                self._evict_hot_segment(self.segments.popleft())
            evicted = self._take_evicted()

        for segment in evicted:
            segment.release()

    def update_final_buffer_bytes(self, new_buffer_bytes: int):
        """
        Dynamically updates the target buffer byte size for future segments.
        Resets optimization state to recalculate structural row capacities based on heuristics.
        """
        if new_buffer_bytes <= 0:
            raise ValueError("final_buffer_bytes must be greater than 0")

        with self._lock:
            if self.final_buffer_bytes == new_buffer_bytes:
                return

            self.final_buffer_bytes = new_buffer_bytes

            # Reset optimization flag so the next _rotate_segment recalculates
            # the optimal row capacity (`segment_capacity`) using the new byte budget.
            self._optimized = False

    def update_cold_max_pieces(self, new_cold_max_pieces: int):
        """Dynamically updates the cold-tier lookback ceiling. Immediately evicts (releases +
        deletes the file for) the oldest cold segments if the new ceiling is smaller than the
        current cold tier size. A no-op if cold storage isn't configured (self._archiver is None)
        - there's nothing to shrink."""
        if new_cold_max_pieces < 0:
            raise ValueError("cold_max_pieces must be >= 0")

        if self._archiver is None:
            self.cold_max_pieces = new_cold_max_pieces
            return

        with self._lock:
            if self.cold_max_pieces == new_cold_max_pieces:
                return

            self.cold_max_pieces = new_cold_max_pieces

            evicted = []
            while len(self.cold_segments) > self.cold_max_pieces:
                evicted.append(self.cold_segments.popleft())

        for cold_segment in evicted:
            self._evict_cold_segment(cold_segment)

    @staticmethod
    @register_warmup(priority=100)
    def warmup(helper: "NumbaWarmupHelper"):
        """Triggers compilation for Batch Append and Log Filtering/Formatting. Runs first among
        the registered warmup callbacks (explicit high priority, not import-order luck) since
        every other callback's log/telemetry kernels need rows already present in
        helper.log_pool."""

        dev_print("[Warmup] CircularLogPool ...")

        log_level = LogLevel.INFO.value

        with helper.array_pool.create(
            PooledLogBatch,
            1024,
            1024 * 64,
            has_levels=True,
            has_modules=True,
            has_devices=True,
        ) as batch:
            # Trigger string/float parsing kernels
            for i in range(1000):
                time_now = helper.time_ns()
                batch.insert(
                    time_now + i,
                    time_now + i,
                    b"ADC: -1.234, 5.678 ; 100 -0.001",
                    log_level,
                    helper.floats_mod.id,
                    helper.floats_mod.device.id,
                )
            batch.insert(
                helper.time_ns(),
                helper.time_ns(),
                b"System Hot",
                log_level,
                helper.warmup_mod.id,
                helper.warmup_mod.device.id,
            )
            # Trigger: Batch Append Logic
            helper.log_pool.batch_append(batch)

        dev_print("[Warmup] CircularLogPool ... done")


def allocate_telemetry_workspace(num_channels: int) -> np.ndarray:
    """
    Allocates a persistent scratchpad for the telemetry extractor.
    This should be stored in the ModuleHistory to avoid mid-loop allocations.
    """
    return np.empty(num_channels, dtype=dtypes.PLOT_VAL_TYPE)


# A safe upper bound for probing unknown telemetry modules
MAX_PROBE_CHANNELS = 512


def allocate_discovery_workspace() -> np.ndarray:
    """
    Allocates a shared scratchpad for schema discovery (the anchor logic).
    Since only one module is 'peaked' at a time, this can be shared.
    """
    return np.empty(MAX_PROBE_CHANNELS, dtype=dtypes.PLOT_VAL_TYPE)


@contextmanager
def fetch_telemetry_arrays(
    array_pool: "NumpyArrayPool",
    log_pool: "CircularLogPool",
    target_module_int: int,
    start_seq: int,
    num_channels: int,
    temp_floats: np.ndarray,
    max_points: int = 5000,
    effective_mask: Optional[np.ndarray] = None,
):
    """effective_mask - per-module level threshold (see ops/segments.py's
    segment_filter/segment_filter_reversed and ops/telemetry.py's
    nb_extract_telemetry_segment_to_end) applied on top of the existing exact target_module
    match, so a caller can make plotted telemetry respect the same level filter a log view
    would. Defaults to a permissive single-entry mask covering just target_module_int (the only
    index the kernel ever reads, since rows are already filtered to that module) - equivalent to
    "no filtering", preserving this function's original module-only behavior for callers that
    don't pass one. No caller wires a real mask in yet - see TelemetryPlotter's call sites."""
    if effective_mask is None:
        effective_mask = np.zeros(target_module_int + 1, dtype=dtypes.LEVEL_TYPE)

    # Every row up to it has a refreshed segment cache; newer ones can sit in a segment whose
    # cache (and so the watermark) doesn't cover them yet, and would be extracted twice.
    end_seq = int(log_pool.latest_sequence())

    # CRITICAL: Ensure this is from contextlib, not typing
    with ExitStack() as stack:
        segments = stack.enter_context(log_pool.get_reversed_snapshot())

        # These handles are context managers; ExitStack will call __exit__ (release)
        times_handle = stack.enter_context(array_pool.get(max_points, dtype=dtypes.PLOT_TS_TYPE))
        times_int64_handle = stack.enter_context(array_pool.get(max_points, dtype=np.int64))  # NEW
        values_handle = stack.enter_context(array_pool.get(max_points * num_channels, dtype=dtypes.PLOT_VAL_TYPE))

        # Setup extraction views
        out_times = times_handle.array[:max_points]
        out_times_int64 = times_int64_handle.array[:max_points]
        out_values = values_handle.array[: max_points * num_channels].reshape((max_points, num_channels))

        curr_write_idx = max_points
        new_watermark = start_seq

        # Extraction (Reverse-to-End)
        if end_seq > start_seq:
            first_segment = True
            for segment in segments:
                if curr_write_idx <= 0:
                    break
                segment_last_sequence_id = segment.last_sequence_id
                if segment.size == 0 or segment_last_sequence_id <= start_seq:
                    break

                if first_segment:
                    new_watermark = min(segment_last_sequence_id, end_seq)
                    first_segment = False

                curr_write_idx = nb_extract_telemetry_segment_to_end(
                    segment.bundle,
                    target_module_int,
                    dtypes.SEQ_TYPE(start_seq),
                    dtypes.SEQ_TYPE(end_seq),
                    num_channels,
                    out_times,
                    out_times_int64,
                    out_values,
                    temp_floats,
                    curr_write_idx,
                    effective_mask,
                )
            else:
                # Every segment was scanned: no stored row up to the bound is left unseen.
                new_watermark = end_seq

        # Yield result (even if empty)
        yield TelemetryBatch(
            times=out_times[curr_write_idx:],
            times_int64=out_times_int64[curr_write_idx:],
            values=out_values[curr_write_idx:],
            watermark=new_watermark,
        )

        # When the caller's 'with' block ends, ExitStack finishes and releases all handles.


@contextmanager
def fetch_telemetry_before(
    array_pool: "NumpyArrayPool",
    log_pool: "CircularLogPool",
    target_module_int: int,
    start_seq: int,
    end_seq: int,
    num_channels: int,
    temp_floats: np.ndarray,
    max_rows: int,
    scan_budget: int,
    effective_mask: np.ndarray,
):
    """The newest `max_rows` telemetry rows of a module with start_seq < seq <= end_seq
    (start_seq SEQ_NONE: down to the oldest row held), examining at most `scan_budget` rows of
    the pool. Yields (batch, next_end_seq), the batch oldest first: the rows up to next_end_seq
    were not examined, so a later call with end_seq=next_end_seq goes on where this one stopped;
    next_end_seq <= start_seq once nothing in the range is left.

    The history store's fetch (core/telemetry_history.py): its live fetch (end_seq = the pool's
    latest sequence), which learns from next_end_seq exactly which rows a pass that fell behind
    skipped, and the backfill that walks a module's history backwards in bounded chunks. Sequence
    bounds rather than fetch_telemetry_window's time windows: rows with equal or out-of-order
    timestamps at a chunk edge are neither lost nor folded twice, and the edge between the live
    fetch and the backfill is exact."""
    start = dtypes.SEQ_TYPE(start_seq)
    next_end = dtypes.SEQ_TYPE(end_seq)
    budget = int(scan_budget)

    with ExitStack() as stack:
        segments = stack.enter_context(log_pool.get_reversed_snapshot())
        times_handle = stack.enter_context(array_pool.get(max_rows, dtype=dtypes.PLOT_TS_TYPE))
        times_int64_handle = stack.enter_context(array_pool.get(max_rows, dtype=np.int64))
        values_handle = stack.enter_context(array_pool.get(max_rows * num_channels, dtype=dtypes.PLOT_VAL_TYPE))
        out_times = times_handle.array[:max_rows]
        out_times_int64 = times_int64_handle.array[:max_rows]
        out_values = values_handle.array[: max_rows * num_channels].reshape((max_rows, num_channels))

        write_idx = max_rows
        scanned_total = 0
        if next_end > start:
            for segment in segments:
                if segment.size == 0 or segment.first_sequence_id > next_end:
                    continue
                if start != SEQ_NONE and segment.last_sequence_id <= start:
                    next_end = start
                    break
                write_idx, next_end, scanned = nb_extract_telemetry_segment_before(
                    segment.bundle,
                    target_module_int,
                    start,
                    next_end,
                    num_channels,
                    out_times,
                    out_times_int64,
                    out_values,
                    temp_floats,
                    write_idx,
                    effective_mask,
                    budget - scanned_total,
                )
                scanned_total += scanned
                if next_end <= start or write_idx <= 0 or scanned_total >= budget:
                    break
            else:
                # Every segment was examined: no row older than these is held
                next_end = start

        yield (
            TelemetryBatch(
                times=out_times[write_idx:],
                times_int64=out_times_int64[write_idx:],
                values=out_values[write_idx:],
                watermark=SEQ_NONE,
            ),
            int(next_end),
        )


@contextmanager
def fetch_telemetry_window(
    array_pool: "NumpyArrayPool",
    log_pool: "CircularLogPool",
    target_module_int: int,
    num_channels: int,
    temp_floats: np.ndarray,
    anchor_ts_ns: int,
    before_span_ns: int,
    after_span_ns: int,
    before_cap: int,
    after_cap: int,
    effective_mask: Optional[np.ndarray] = None,
    plus_one: bool = False,
):
    """Playback-scrub counterpart to fetch_telemetry_arrays: extracts a bounded time window of
    telemetry samples for one module around anchor_ts_ns, independent of any forward-fetch
    sequence watermark. The history store's worker fills a plot's TelemetryWindow
    (core/telemetry_history.py) with it: a view, LIVE or REPLAY, finer than the module's ring and
    pyramid can draw.

    before_span_ns/after_span_ns bound the ts range considered on each side of the anchor;
    before_cap/after_cap additionally cap the sample count per side (the rows nearest the anchor
    are kept).

    plus_one - if True, also fetches the single nearest sample immediately outside each edge of
    the [anchor - before_span_ns, anchor + after_span_ns] window (unbounded on the far side, so
    it's found regardless of how sparse the data is - a fixed-time padding on before_span_ns/
    after_span_ns alone doesn't guarantee this: a gap between samples wider than the padding
    still leaves nothing there). Needed by TelemetryPlotter, whose renderer
    (nb_slice_and_downsample_linear, ops/telemetry.py) has its own "+1 point" edge-snap logic
    that draws the line exactly to the viewport boundary *if* a real sample exists just past it
    - without one, the line stops short of the edge instead of filling the view. Each segment's
    windowed scan and its edge-neighbor search happen in a single
    nb_extract_telemetry_segment_window_backward/forward call (its capture_edge/edge_remaining
    params), writing the edge row contiguous with the window rows already written - not a
    separate pass over the segments or a separate output slot needing its own concatenation.

    effective_mask - see fetch_telemetry_arrays' docstring; same permissive-default-when-None
    behavior.

    The returned TelemetryBatch's `watermark` field is meaningless here (no forward-fetch
    watermark concept applies to an arbitrary-time-anchored window) and is always SEQ_NONE -
    TelemetryWindow does not read it.
    """
    if effective_mask is None:
        effective_mask = np.zeros(target_module_int + 1, dtype=dtypes.LEVEL_TYPE)

    edge = 1 if plus_one else 0
    before_slot_count = before_cap + edge
    after_slot_count = after_cap + edge

    with ExitStack() as stack:
        before_segments = stack.enter_context(log_pool.get_reversed_snapshot())
        after_segments = stack.enter_context(log_pool.get_snapshot())

        # A single shared buffer per field, not two separate allocations - before_out_* and
        # after_out_* below are adjacent views into it (before ends exactly where after starts),
        # so the two halves' *used* ranges end up contiguous too (see the final slice below).
        max_points = before_slot_count + after_slot_count
        times_handle = stack.enter_context(array_pool.get(max_points, dtype=dtypes.PLOT_TS_TYPE))
        times_int64_handle = stack.enter_context(array_pool.get(max_points, dtype=np.int64))
        values_handle = stack.enter_context(array_pool.get(max_points * num_channels, dtype=dtypes.PLOT_VAL_TYPE))

        out_times = times_handle.array[:max_points]
        out_times_int64 = times_int64_handle.array[:max_points]
        out_values = values_handle.array[: max_points * num_channels].reshape((max_points, num_channels))

        before_out_times = out_times[:before_slot_count]
        before_out_times_int64 = out_times_int64[:before_slot_count]
        before_out_values = out_values[:before_slot_count]
        after_out_times = out_times[before_slot_count:max_points]
        after_out_times_int64 = out_times_int64[before_slot_count:max_points]
        after_out_values = out_values[before_slot_count:max_points]

        # --- Before half: [anchor - before_span, anchor - 1], newest-to-oldest, writing
        # backward - end_ts excludes the anchor row itself so the after half (which includes it)
        # doesn't double-extract it, mirroring log_viewer.py's anchor_ts - 1 / anchor_ts split
        # between its before/after log-row scans. plus_one's edge row (if any) is captured by
        # the same per-segment call and lands at write_idx - 1, i.e. always contiguous with
        # whatever window rows were already written - see capture_edge's docstring.
        before_write_idx = before_slot_count
        before_edge_remaining = edge
        before_window = TsWindowBundle(
            start_ts=dtypes.TS_TYPE(anchor_ts_ns - before_span_ns),
            end_ts=dtypes.TS_TYPE(anchor_ts_ns - 1),
        )
        for segment in before_segments:
            if before_write_idx <= 0:
                break
            if segment.size == 0:
                continue
            # Every segment (hot or cold) carries a cached start_ts/end_ts - cheap enough to
            # check regardless of how many segments there are. A segment entirely outside the
            # window can only matter if it might still supply the plus_one edge row, so skip the
            # (mmap-touching, for cold segments) kernel call otherwise - see
            # plans/fetch-telemetry-window-cold-segment-perf.md.
            overlaps = segment.end_ts >= before_window.start_ts and segment.start_ts <= before_window.end_ts
            if not overlaps and not (plus_one and before_edge_remaining > 0):
                continue
            before_write_idx, before_edge_remaining = nb_extract_telemetry_segment_window_backward(
                segment.bundle,
                target_module_int,
                before_window,
                num_channels,
                before_out_times,
                before_out_times_int64,
                before_out_values,
                temp_floats,
                before_write_idx,
                effective_mask,
                plus_one,
                before_edge_remaining,
            )

        # --- After half: [anchor, anchor + after_span], oldest-to-newest, writing forward ---
        after_write_idx = 0
        after_edge_remaining = edge
        after_window = TsWindowBundle(
            start_ts=dtypes.TS_TYPE(anchor_ts_ns),
            end_ts=dtypes.TS_TYPE(anchor_ts_ns + after_span_ns),
        )
        for segment in after_segments:
            if after_write_idx >= after_slot_count:
                break
            if segment.size == 0:
                continue
            # See the mirrored comment in the before-loop above.
            overlaps = segment.end_ts >= after_window.start_ts and segment.start_ts <= after_window.end_ts
            if not overlaps and not (plus_one and after_edge_remaining > 0):
                continue
            after_write_idx, after_edge_remaining = nb_extract_telemetry_segment_window_forward(
                segment.bundle,
                target_module_int,
                after_window,
                num_channels,
                after_out_times,
                after_out_times_int64,
                after_out_values,
                temp_floats,
                after_write_idx,
                effective_mask,
                plus_one,
                after_edge_remaining,
            )

        # before_out_*/after_out_* are adjacent views into the same out_times/out_times_int64/
        # out_values buffer (before ends at exactly before_slot_count, after starts there) - the
        # before half's used range [before_write_idx, before_slot_count) therefore sits right up
        # against the after half's used range [before_slot_count, before_slot_count +
        # after_write_idx) with no gap between them. A single slice of the shared buffer across
        # both is already the fully-ascending combined result (before scanned newest-to-oldest
        # but written backward; after scanned oldest-to-newest and written forward) - no
        # concatenation (i.e. no copy) needed.
        combined = slice(before_write_idx, before_slot_count + after_write_idx)

        yield TelemetryBatch(
            times=out_times[combined],
            times_int64=out_times_int64[combined],
            values=out_values[combined],
            watermark=SEQ_NONE,
        )


def get_telemetry_anchor(
    pool: "CircularLogPool",
    target_module_int: int,
    last_known_seq: dtypes.SEQ_TYPE,
    temp_floats: np.ndarray,
    view_capacity: int = 5000,
) -> tuple[dtypes.SEQ_TYPE, int]:
    lks = dtypes.SEQ_TYPE(last_known_seq)
    remaining = int(view_capacity)
    detected_channels = 0
    final_anchor = lks

    with pool.get_reversed_snapshot() as segments:
        for segment in segments:
            # Skip segment if it's strictly older than our high-water mark
            if segment.size == 0 or (segment.last_sequence_id <= lks and lks != SEQ_NONE):
                break

            bundle = segment.bundle
            # --- PHASE 1: DISCOVERY ---
            if detected_channels == 0:
                head_seq, channels = nb_peek_segment_channels_backwards(bundle, target_module_int, lks, temp_floats)

                if head_seq != SEQ_NONE:
                    detected_channels = channels
                    # Start counting backwards from the head_seq we just found
                    found_in_seg, earliest = nb_count_module_occurrences_backwards(
                        bundle, target_module_int, head_seq, remaining
                    )
                    remaining -= found_in_seg
                    final_anchor = earliest
                else:
                    # Nothing in this segment for this module, try the next (older) one
                    continue

            # --- PHASE 2: ANCHORING ---
            else:
                found_in_seg, earliest = nb_count_module_occurrences_backwards(
                    bundle, target_module_int, segment.last_sequence_id, remaining
                )

                # CRITICAL FIX: Only update the anchor if we actually found points
                if found_in_seg > 0:
                    remaining -= found_in_seg
                    final_anchor = earliest

            # --- EXIT CONDITIONS ---
            # 1. We found enough points to fill the view
            if remaining <= 0:
                break

            # 2. We've reached data we already have in the UI
            if segment.first_sequence_id <= lks and lks != SEQ_NONE:
                break

    # Return the earliest sequence ID found that satisfies the capacity
    return max(lks, final_anchor), detected_channels
