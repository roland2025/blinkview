# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import threading
import time
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.log_fetch import LogSegmentScanner
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.numpy_log import CircularLogPool
from blinkview.utils.log_level import LogLevel
from tests.fakes.devices import esp32_wifi


def make_source_batch(pool, msg, ts, seq_hint=0, module=0, device=0):
    """One-row transient batch, mirroring how a real source hands data to batch_append."""
    batch = pool.create(
        PooledLogBatch,
        req_capacity=1,
        buffer_bytes=max(len(msg), 1),
        has_levels=True,
        has_modules=True,
        has_devices=True,
        has_sequences=True,
    )
    assert batch.insert(ts, ts, msg, LogLevel.INFO.value, module, device, seq_hint)
    return batch


def wait_for(predicate, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def snapshot_seqs(pool):
    with pool.get_snapshot() as segments:
        return [int(s) for seg in segments for s in seg.bundle.sequences[: seg.size]]


def push_rows(pool, global_pool, count, ts_start, module=0, device=0):
    """Pushes `count` one-row batches, pacing them slightly so the archiver's single background
    writer thread can keep up. Without pacing, this loop (pure in-memory batch_append calls)
    produces evictions far faster than real disk I/O (open/write/close/reopen+mmap per segment)
    can absorb through the archiver's bounded queue - which would trigger the *documented*
    queue-full drop path (already covered deterministically in test_cold_storage_archiver.py)
    instead of exercising the capping/eviction logic these tests are actually about."""
    for i in range(count):
        batch = make_source_batch(global_pool, f"row{i}".encode(), ts=ts_start + i, module=module, device=device)
        pool.batch_append(batch)
        batch.release()
        time.sleep(0.01)


def cold_first_seqs(pool):
    with pool._lock:
        return sorted(int(seg.first_sequence_id) for seg in pool.cold_segments)


def _permissive_sidebar():
    return False, np.zeros(0, dtype=np.uint8)


def _force_one_row_segment_capacity(pool):
    """Like `pool.segment_capacity = 1; pool._optimized = True; pool.clear()`, but without
    clear()'s side effect of also wiping cold_segments/sequence back to empty/zero - for use on
    a pool that already has real remounted state (from _mount_existing_cold_segments) worth
    keeping. Swaps out just the initial, default-capacity active segment for a fresh one built
    with the new capacity."""
    pool.segment_capacity = 1
    pool._optimized = True
    with pool._lock:
        old_active = pool.segments.popleft() if pool.segments else None
        pool.active_segment = None
    if old_active is not None:
        old_active.release()
    pool._rotate_segment()


@pytest.fixture
def global_pool():
    # min_bytes=8 gives an exact 1-row-capacity segment for segment_capacity=1 (int64 timestamps
    # -> 8 bytes/row) - see TestToxicMessageHandling in test_numpy_log.py for the same trick.
    # The default NumpyArrayPool(min_bytes=1024) would round every column up to a 1024-byte slab
    # (128 int64 rows), silently defeating segment_capacity=1 and never rotating at all.
    return NumpyArrayPool(min_bytes=8, max_bytes=1024 * 1024)


@pytest.fixture
def cold_log_pool(global_pool, tmp_path):
    """max_pieces=2, cold_max_pieces=2, segment_capacity=1: every batch_append rotates a new
    one-row segment, so pushing 5+ single-row batches forces real hot-tier eviction into the
    archiver and real cold-tier eviction+file-deletion once the cold tier itself fills."""
    pool = CircularLogPool(
        global_pool, max_pieces=2, cold_max_pieces=2, cold_storage_dir=str(tmp_path), final_buffer_bytes=1024
    )
    pool.segment_capacity = 1
    pool._optimized = True  # freeze capacity=1; skip the auto-tune heuristic (see test_numpy_log.py)
    pool.clear()  # rebuild the active segment using the new capacity
    yield pool
    pool.release_all()


class TestFirstRetainedSequence:
    """What read_logs compares a cursor with to report rows lost to eviction (`lost_rows`)."""

    def test_empty_pool_is_one_past_latest(self, cold_log_pool):
        assert cold_log_pool.first_retained_sequence() == 1

    def test_follows_cold_tier_eviction(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 3, ts_start=100)
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [1, 2, 3])
        assert cold_log_pool.first_retained_sequence() == 1  # seq 1 is in the cold tier

        push_rows(cold_log_pool, global_pool, 5, ts_start=200)
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [5, 6, 7, 8])
        assert cold_log_pool.first_retained_sequence() == 5

    def test_after_rotate_session_nothing_is_held_until_new_rows(self, cold_log_pool, global_pool, tmp_path):
        push_rows(cold_log_pool, global_pool, 3, ts_start=100)
        cold_log_pool.rotate_session(tmp_path / "next" / "cold")
        assert cold_log_pool.first_retained_sequence() == 4  # numbering continues; 1-3 left with the old session

        push_rows(cold_log_pool, global_pool, 1, ts_start=200)
        assert cold_log_pool.first_retained_sequence() == 4


class TestHotToColdEviction:
    def test_evicted_hot_segments_land_in_cold_tier(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 4, ts_start=100)

        # 4 rows in, 1-row segments, max_pieces=2 hot + cold_max_pieces=2 cold => nothing lost
        # yet (4 total slots across both tiers) - waits for the archiver to settle rather than
        # asserting on a transient mid-archiving count, since production (this loop) runs far
        # faster than the background disk writer.
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [1, 2, 3, 4])
        assert len(cold_log_pool.cold_segments) >= 1

    def test_cold_tier_caps_at_cold_max_pieces_and_deletes_evicted_files(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 8, ts_start=100)

        # 8 rows in, only max_pieces(2) + cold_max_pieces(2) = 4 one-row segments retained -> the
        # oldest 4 rows (seq 1-4) are genuinely gone, exactly like today's RAM-only drop-on-evict.
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [5, 6, 7, 8])
        assert len(cold_log_pool.cold_segments) == cold_log_pool.cold_max_pieces

        cold_dir_files = list(cold_log_pool._archiver._dir.glob("*.blkseg"))
        # Exactly the still-referenced cold segments' files should remain - evicted ones deleted.
        assert len(cold_dir_files) == len(cold_log_pool.cold_segments)

    def test_locked_cold_segment_file_is_retried_and_eventually_deleted(self, cold_log_pool, global_pool):
        """Regression test: a concurrent reader (e.g. a GUI fetch's SegmentSnapshot) holding its
        own retain() on a cold segment at the exact moment it's evicted must not permanently
        leak that segment's file - PooledLogBatch.release() only actually closes the underlying
        mmap once the ref-count hits zero, and on Windows an open mapping blocks deletion."""
        push_rows(cold_log_pool, global_pool, 4, ts_start=100)
        assert wait_for(lambda: len(cold_log_pool.cold_segments) >= 1)

        # Simulate a concurrent GUI fetch holding a retain() on the oldest cold segment right as
        # it's about to fall out of the cold tier.
        held = cold_log_pool.cold_segments[0].retain()
        held_path = held.metadata.path

        # Push enough more rows to evict this exact segment out of the cold tier entirely.
        push_rows(cold_log_pool, global_pool, 6, ts_start=200)
        assert wait_for(lambda: held_path not in [s.metadata.path for s in cold_log_pool.cold_segments])

        # The file must still exist - eviction's own release() didn't drop the ref-count to zero
        # (held's retain() is still outstanding), so the unlink attempt should have failed and
        # been deferred rather than silently leaked.
        assert Path(held_path).exists()
        assert held_path in cold_log_pool._pending_cold_deletions

        # Once the concurrent "reader" finishes and releases its own reference, the file becomes
        # deletable - the *next* eviction (for a different segment) should retry and succeed.
        held.release()
        push_rows(cold_log_pool, global_pool, 2, ts_start=300)
        assert wait_for(lambda: not Path(held_path).exists())
        assert held_path not in cold_log_pool._pending_cold_deletions

    def test_get_time_bounds_spans_cold_and_hot(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 6, ts_start=1000)

        # 6 rows in, 4 total slots -> seq 1,2 dropped entirely; seq 3,4 cold; seq 5,6 hot.
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [3, 4, 5, 6])

        earliest, latest = cold_log_pool.get_time_bounds()
        # Hot tier alone (max_pieces=2, 1 row/segment) only spans the newest 2 rows (seq 5,6 ->
        # ts 1004,1005) - a correct bound needs the cold tier's oldest retained row (seq 3 -> ts
        # 1002), not just the hot tier's.
        assert (earliest, latest) == (1002, 1005)

    def test_get_counts_max_total_accounts_for_the_cold_tier(self, cold_log_pool, global_pool):
        """Regression test: get_counts()'s current_total already summed rows across both hot and
        cold segments, but max_total used to only multiply the hot tier's max_pieces by a
        segment's capacity, silently ignoring cold_max_pieces entirely - so once cold storage
        held real data, the toolbar's reported usage (current_total / max_total) would be
        inflated, potentially past 100%, since the numerator grew with cold rows the denominator
        never counted."""
        push_rows(cold_log_pool, global_pool, 8, ts_start=100)

        # 8 rows in, only max_pieces(2) + cold_max_pieces(2) = 4 one-row segments retained.
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [5, 6, 7, 8])

        current_total, max_total, _ = cold_log_pool.get_counts()

        assert current_total == 4  # 4 retained rows (seq 5-8), 1 row/segment
        # max_total must account for BOTH tiers' piece ceilings, not just the hot tier's -
        # otherwise this pool (genuinely full at 4/4 slots) would misreport as 4/2 = 200% used.
        assert max_total == (cold_log_pool.max_pieces + cold_log_pool.cold_max_pieces) * 1
        assert current_total <= max_total


class TestRealKernelFetchThroughColdTier:
    def test_scan_history_window_retrieves_rows_that_only_exist_in_cold_storage(
        self, cold_log_pool, global_pool, id_registry, log_filter
    ):
        device, module = esp32_wifi(id_registry)

        push_rows(cold_log_pool, global_pool, 6, ts_start=2000, module=module.id, device=device.id)

        # 6 rows in, 4 total slots (max_pieces=2 hot + cold_max_pieces=2 cold) -> seq 1,2 dropped
        # entirely; seq 3,4 only exist in cold storage now; seq 5,6 still hot.
        assert wait_for(lambda: snapshot_seqs(cold_log_pool) == [3, 4, 5, 6])

        scanner = LogSegmentScanner(
            id_registry,
            lambda: cold_log_pool,
            log_filter,
            get_sidebar_filter=_permissive_sidebar,
            get_show_hidden=lambda: True,
        )

        collected = []

        def consume(segment, indices_array, match_count):
            collected.extend(int(s) for s in segment.bundle.sequences[indices_array[:match_count]])

        # scan_tail(start_seq=SEQ_NONE, ...) is documented as a "from scratch" full rescan,
        # bounded only by max_rows - scans newest-to-oldest across both tiers via the real
        # segment_filter_reversed kernel running against a live np.memmap-backed LogBundle for
        # the cold rows, not a mock.
        result = scanner.scan_tail(start_seq=0, max_rows=100, consume=consume)

        # seq 3,4 come back through the real segment_filter_reversed kernel running against a
        # live np.memmap-backed LogBundle (they exist nowhere else); seq 5,6 come from the
        # ordinary RAM path - proving both tiers are transparently scannable through one API.
        assert sorted(collected) == [3, 4, 5, 6]
        assert result.reached_live_edge is True
        assert result.total_new_rows == 4


class TestSegmentBeingArchived:
    """A segment the archiver is still writing to disk has left the hot tier but isn't in the
    cold tier yet; a scan in that window must still see its rows."""

    @pytest.fixture
    def paused_archiver(self, monkeypatch):
        """Holds the archiver thread inside its file write until `release` is set."""
        import blinkview.core.cold_storage_archiver as archiver_module

        entered = threading.Event()
        release = threading.Event()
        real_write = archiver_module.write_cold_segment_file

        def paused_write(path, bundle):
            entered.set()
            release.wait(10.0)
            return real_write(path, bundle)

        monkeypatch.setattr(archiver_module, "write_cold_segment_file", paused_write)
        yield entered, release
        release.set()

    def test_forward_page_includes_rows_of_a_segment_mid_archive(
        self, cold_log_pool, global_pool, id_registry, log_filter, paused_archiver
    ):
        entered, release = paused_archiver
        device, module = esp32_wifi(id_registry)

        # max_pieces=2, one row per segment: the third row evicts seq 1's segment to the archiver.
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000, module=module.id, device=device.id)
        assert entered.wait(5.0)

        scanner = LogSegmentScanner(
            id_registry,
            lambda: cold_log_pool,
            log_filter,
            get_sidebar_filter=_permissive_sidebar,
            get_show_hidden=lambda: True,
        )
        collected = []

        def consume(segment, indices_array, match_count):
            collected.extend(int(s) for s in segment.bundle.sequences[indices_array[:match_count]])

        result = scanner.scan_history_window(
            anchor_seq=1, before_cap=0, after_cap=100, consume_before=consume, consume_after=consume
        )
        release.set()

        assert collected == [1, 2, 3]
        assert result.scanned_up_to == 3

    def test_first_retained_sequence_counts_a_segment_mid_archive(self, cold_log_pool, global_pool, paused_archiver):
        entered, release = paused_archiver
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)
        assert entered.wait(5.0)

        # read_logs reports `lost_rows` from this: seq 1 is still held, only moving tiers.
        assert cold_log_pool.first_retained_sequence() == 1

    def test_get_counts_counts_a_segment_mid_archive(self, cold_log_pool, global_pool, paused_archiver):
        """The toolbar's row count dipped while each evicted segment was being written to disk."""
        entered, release = paused_archiver
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)
        assert entered.wait(5.0)

        current_total, _max_total, _seq = cold_log_pool.get_counts()

        assert current_total == 3

    def test_published_cold_copy_replaces_the_segment(self, cold_log_pool, global_pool, paused_archiver):
        entered, release = paused_archiver
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)
        assert entered.wait(5.0)
        with cold_log_pool._lock:
            source = cold_log_pool._archiving[0]

        release.set()
        assert wait_for(lambda: len(cold_log_pool.cold_segments) == 1)
        assert not cold_log_pool._archiving
        assert snapshot_seqs(cold_log_pool) == [1, 2, 3]
        assert wait_for(lambda: source._ref_count == 0)  # neither the pool nor the archiver holds it

    def test_a_write_finishing_after_clear_is_discarded(self, cold_log_pool, global_pool, paused_archiver):
        entered, release = paused_archiver
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)
        assert entered.wait(5.0)
        with cold_log_pool._lock:
            source = cold_log_pool._archiving[0]

        cold_log_pool.clear()
        assert snapshot_seqs(cold_log_pool) == []
        release.set()

        # The old seq 1 must not come back into the cleared pool, whose numbering restarted.
        assert wait_for(lambda: source._ref_count == 0)
        assert not cold_log_pool.cold_segments
        assert not list(cold_log_pool._archiver.storage_dir.glob("*.blkseg"))
        push_rows(cold_log_pool, global_pool, 1, ts_start=4000)
        assert snapshot_seqs(cold_log_pool) == [1]

    def test_a_persisting_rotation_does_not_keep_a_write_discarded_by_clear(
        self, global_pool, tmp_path, paused_archiver
    ):
        entered, release = paused_archiver
        old_dir = tmp_path / "old"
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(old_dir),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()
        push_rows(pool, global_pool, 3, ts_start=3000)
        assert entered.wait(5.0)
        pool.clear()

        # rotate_session waits for the old archiver to drain, so the write is released meanwhile.
        rotation = threading.Thread(target=pool.rotate_session, args=(tmp_path / "new",))
        rotation.start()
        release.set()
        rotation.join(10.0)
        assert not rotation.is_alive()

        assert list(old_dir.glob("*.blkseg")) == []
        pool.release_all()

    def test_a_failed_write_drops_the_segment(self, cold_log_pool, global_pool, monkeypatch):
        import blinkview.core.cold_storage_archiver as archiver_module

        def failing_write(path, bundle):
            raise OSError("disk full")

        monkeypatch.setattr(archiver_module, "write_cold_segment_file", failing_write)
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)

        assert wait_for(lambda: not cold_log_pool._archiving)
        assert snapshot_seqs(cold_log_pool) == [2, 3]
        assert not cold_log_pool.cold_segments

    def test_a_dropped_hand_off_is_not_listed(self, cold_log_pool, global_pool, monkeypatch):
        monkeypatch.setattr(cold_log_pool._archiver, "archive", lambda segment, block=False: segment.release() or False)
        push_rows(cold_log_pool, global_pool, 3, ts_start=3000)

        assert not cold_log_pool._archiving
        assert snapshot_seqs(cold_log_pool) == [2, 3]


class TestFrozenColdStorage:
    """freeze_cold_storage_from_now() marks a point in the sequence beyond which rows are never
    archived to cold storage - see load_replay_session's use case: this process's own live
    system-log messages generated while a replay session is loaded shouldn't get mixed into that
    session's cold storage."""

    def test_rows_appended_before_freeze_still_archive_normally(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 4, ts_start=100)
        assert wait_for(lambda: len(cold_log_pool.cold_segments) >= 1)

        cold_log_pool.freeze_cold_storage_from_now()

        # Nothing pushed after the freeze yet - segments already evicted before it stay archived.
        assert len(cold_log_pool.cold_segments) >= 1

    def test_rows_appended_after_freeze_are_dropped_instead_of_archived(self, cold_log_pool, global_pool):
        push_rows(cold_log_pool, global_pool, 2, ts_start=100)
        cold_log_pool.freeze_cold_storage_from_now()
        frozen_at = cold_log_pool.frozen_since_sequence_id

        # Push enough post-freeze rows to force real hot-tier eviction (max_pieces=2).
        push_rows(cold_log_pool, global_pool, 6, ts_start=200)

        # frozen_at is the last row appended before the freeze: that row must still reach cold
        # storage, and nothing after it may.
        assert wait_for(lambda: frozen_at in cold_first_seqs(cold_log_pool))
        # Give the archiver a moment to have processed anything else it was going to.
        time.sleep(0.2)
        assert cold_first_seqs(cold_log_pool) == list(range(1, frozen_at + 1))

    def test_release_all_drops_frozen_hot_segments_instead_of_persisting_them(self, global_pool, tmp_path):
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()

        push_rows(pool, global_pool, 2, ts_start=100)
        pool.freeze_cold_storage_from_now()
        frozen_at = pool.frozen_since_sequence_id
        push_rows(pool, global_pool, 2, ts_start=200)  # stays in the hot tier, never evicted

        pool.release_all()

        from blinkview.core.cold_segment import read_cold_segment_header

        blkseg_files = list(tmp_path.glob("segment_*.blkseg"))
        last_seqs = sorted(read_cold_segment_header(p).last_seq for p in blkseg_files)
        # Every pre-freeze row (frozen_at is the last of them) is on disk; the 2 post-freeze rows
        # must not have been flushed alongside them.
        assert last_seqs == list(range(1, frozen_at + 1))


class TestPersistColdStorageOnClose:
    """cold_storage_persist_on_close: keep cold segment files on disk instead of wiping them at
    release_all(), and flush the hot tier to disk too so the whole session is archived - not
    just what had already been evicted. A later CircularLogPool pointed at the same directory
    should remount everything directly (CircularLogPool._mount_existing_cold_segments) instead
    of starting empty."""

    def test_release_all_flushes_hot_tier_and_keeps_files_on_disk(self, global_pool, tmp_path):
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()

        # 4 rows, 2 hot slots + 2 cold slots -> seq 1,2 archived to cold already, seq 3,4 still
        # in the hot tier (never evicted, so never archived by the ordinary eviction path).
        push_rows(pool, global_pool, 4, ts_start=100)
        assert wait_for(lambda: len(pool.cold_segments) >= 2)

        pool.release_all()

        # Nothing deleted - persist=True.
        blkseg_files = sorted(tmp_path.glob("segment_*.blkseg"))
        assert len(blkseg_files) == 4  # all 4 rows, one per one-row segment, now all on disk

        # Confirm the hot rows (seq 3, 4) actually made it to disk, not just the already-cold ones.
        from blinkview.core.cold_segment import read_cold_segment_header

        last_seqs = sorted(read_cold_segment_header(p).last_seq for p in blkseg_files)
        assert last_seqs == [1, 2, 3, 4]

    def test_release_all_flush_reaches_the_cold_tier_without_errors(self, global_pool, tmp_path):
        """The flushed hot segments go to the archiver without passing through eviction, so the
        pool never listed them as being archived; their cold copies still join the cold tier."""
        logger = MagicMock()
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
            logger=logger,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()
        push_rows(pool, global_pool, 4, ts_start=100)
        assert wait_for(lambda: len(pool.cold_segments) >= 2)

        pool.release_all()

        logger.exception.assert_not_called()

    def test_release_all_at_the_cold_cap_keeps_the_oldest_files(self, global_pool, tmp_path):
        """The flushed hot segments went through the normal archived-segment path, which enforces
        cold_max_pieces: a session closing with its cold tier full deleted as many of its oldest
        files as it had hot segments."""
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=2,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()

        # 6 rows, 2 hot + 2 cold slots: seq 1,2 evicted from cold while running; 3,4 cold; 5,6 hot.
        push_rows(pool, global_pool, 6, ts_start=100)
        assert wait_for(lambda: cold_first_seqs(pool) == [3, 4])

        pool.release_all()

        from blinkview.core.cold_segment import read_cold_segment_header

        last_seqs = sorted(read_cold_segment_header(p).last_seq for p in tmp_path.glob("segment_*.blkseg"))
        assert last_seqs == [3, 4, 5, 6]

    def test_release_all_persists_a_hot_tier_larger_than_the_archiver_queue(self, global_pool, tmp_path):
        """12 hot one-row segments against the archiver's 4-deep queue: release_all() must wait
        for queue space rather than drop whatever doesn't fit - closing the app must not lose the
        newest part of the session."""
        pool = CircularLogPool(
            global_pool,
            max_pieces=16,
            cold_max_pieces=64,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()

        push_rows(pool, global_pool, 12, ts_start=100)
        assert len(pool.cold_segments) == 0  # everything still hot

        pool.release_all()

        from blinkview.core.cold_segment import read_cold_segment_header

        last_seqs = sorted(read_cold_segment_header(p).last_seq for p in tmp_path.glob("segment_*.blkseg"))
        assert last_seqs == list(range(1, 13))

    def test_reopening_the_same_directory_remounts_and_continues_sequence(self, global_pool, tmp_path):
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()
        push_rows(pool, global_pool, 4, ts_start=100)
        assert wait_for(lambda: len(pool.cold_segments) >= 2)
        pool.release_all()

        reopened = CircularLogPool(
            NumpyArrayPool(min_bytes=8, max_bytes=1024 * 1024),
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        try:
            assert reopened.resumed_from_existing_cold_storage is True
            assert len(reopened.cold_segments) == 4
            assert sorted(int(s.last_sequence_id) for s in reopened.cold_segments) == [1, 2, 3, 4]
            # New inserts must continue the sequence, not restart at 1 and collide with what
            # was just remounted.
            assert int(reopened.sequence) == 4

            _force_one_row_segment_capacity(reopened)
            push_rows(reopened, NumpyArrayPool(min_bytes=8, max_bytes=1024 * 1024), 1, ts_start=500)
            assert wait_for(lambda: int(reopened.sequence) == 5)
        finally:
            reopened.release_all()

    def test_archiving_after_reopen_does_not_overwrite_remounted_files(self, global_pool, tmp_path):
        """Regression test for ColdStorageArchiver's counter - without continuing numbering past
        what's already on disk, a freshly-reopened archiver would start back at
        segment_0000000000.blkseg and silently clobber the very file it just remounted from."""
        pool = CircularLogPool(
            global_pool,
            max_pieces=1,
            cold_max_pieces=4,  # generous cap so nothing gets evicted/deleted mid-test
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()
        push_rows(pool, global_pool, 2, ts_start=100)
        assert wait_for(lambda: len(pool.cold_segments) >= 1)
        pool.release_all()

        first_run_files = {p.name for p in tmp_path.glob("segment_*.blkseg")}
        assert len(first_run_files) >= 1

        reopened_pool = NumpyArrayPool(min_bytes=8, max_bytes=1024 * 1024)
        reopened = CircularLogPool(
            reopened_pool,
            max_pieces=1,
            cold_max_pieces=4,  # generous cap so the remounted segment isn't immediately evicted
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        _force_one_row_segment_capacity(reopened)
        push_rows(reopened, reopened_pool, 2, ts_start=200)
        assert wait_for(lambda: len(reopened.cold_segments) >= len(first_run_files) + 1)
        # release_all() (persist=True) flushes the still-hot 2nd row (seq 4) too - only the
        # first of the two new rows gets rotated/archived by push_rows' own pacing alone.
        reopened.release_all()

        # The original file(s) must still exist, byte-identical in content (same header), not
        # silently overwritten by the resumed archiver's first new write.
        from blinkview.core.cold_segment import read_cold_segment_header

        for name in first_run_files:
            assert (tmp_path / name).exists()
        all_last_seqs = sorted(read_cold_segment_header(p).last_seq for p in tmp_path.glob("segment_*.blkseg"))
        # Original seq 1,2 preserved untouched, plus new seq 3,4 from the resumed session.
        assert all_last_seqs == [1, 2, 3, 4]


class TestIndicesBufferCoversRemountedSegments:
    """The indices buffer a scan writes its matches into was sized to the pool's current
    segment_capacity, and the filter kernels bound their writes only by max_matches. Segments
    remounted from a persisted session (or written before buffer_size_mb was lowered) can hold
    more rows than that: a full scan wrote past the buffer."""

    ROWS_PER_SEGMENT = 64

    def _reopen_with_smaller_segments(self, global_pool, tmp_path, module=0, device=0):
        pool = CircularLogPool(
            global_pool,
            max_pieces=2,
            cold_max_pieces=4,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        pool.segment_capacity = self.ROWS_PER_SEGMENT
        pool._optimized = True
        pool.clear()
        batch = global_pool.create(
            PooledLogBatch,
            req_capacity=self.ROWS_PER_SEGMENT,
            buffer_bytes=16 * self.ROWS_PER_SEGMENT,
            has_levels=True,
            has_modules=True,
            has_devices=True,
            has_sequences=True,
        )
        for i in range(self.ROWS_PER_SEGMENT):
            assert batch.insert(100 + i, 100 + i, b"row%d" % i, LogLevel.INFO.value, module, device, 0)
        for _ in range(4):
            pool.batch_append(batch)
            time.sleep(0.05)
        batch.release()
        pool.release_all()

        reopened = CircularLogPool(
            NumpyArrayPool(min_bytes=8, max_bytes=4 * 1024 * 1024),
            max_pieces=2,
            cold_max_pieces=8,
            cold_storage_dir=str(tmp_path),
            final_buffer_bytes=1024,
            persist_cold_storage=True,
        )
        _force_one_row_segment_capacity(reopened)
        reopened.segment_capacity = 4  # far below the remounted segments' rows, and room for new ones
        with reopened._lock:
            reopened.segments.popleft().release()
            reopened.active_segment = None
        reopened._rotate_segment()
        return reopened

    def test_the_buffer_holds_every_row_of_the_largest_segment(self, global_pool, tmp_path):
        pool = self._reopen_with_smaller_segments(global_pool, tmp_path)
        try:
            largest = max(seg.size for seg in pool.cold_segments)
            assert largest == self.ROWS_PER_SEGMENT

            with pool.acquire_indices_buffer() as indices:
                assert len(indices.array) >= largest
        finally:
            pool.release_all()

    def test_a_full_scan_returns_every_remounted_row(self, global_pool, tmp_path, id_registry, log_filter):
        device, module = esp32_wifi(id_registry)
        pool = self._reopen_with_smaller_segments(global_pool, tmp_path, module=module.id, device=device.id)
        try:
            # A scan stops at an empty segment, and the reopened pool's active one is empty
            new_rows = NumpyArrayPool(min_bytes=8, max_bytes=1024 * 1024)
            push_rows(pool, new_rows, 1, ts_start=10_000, module=module.id, device=device.id)
            with pool.get_snapshot() as segments:
                expected = sorted(int(s) for seg in segments for s in seg.bundle.sequences[: seg.size])
            assert len(expected) == 4 * self.ROWS_PER_SEGMENT + 1
            scanner = LogSegmentScanner(
                id_registry,
                lambda: pool,
                log_filter,
                get_sidebar_filter=_permissive_sidebar,
                get_show_hidden=lambda: True,
            )
            collected = []

            def consume(segment, indices_array, match_count):
                collected.extend(int(s) for s in segment.bundle.sequences[indices_array[:match_count]])

            scanner.scan_tail(start_seq=0, max_rows=10_000, consume=consume)

            assert sorted(collected) == expected
        finally:
            pool.release_all()


class TestRotateSession:
    """CircularLogPool.rotate_session (plans/session-rotation.md): the pool empties in place,
    its contents going to the ending session, and keeps numbering rows where it left off."""

    def _pool(self, global_pool, cold_dir, *, max_pieces=8, persist=True):
        pool = CircularLogPool(
            global_pool,
            max_pieces=max_pieces,
            cold_max_pieces=64,
            cold_storage_dir=str(cold_dir),
            final_buffer_bytes=1024,
            persist_cold_storage=persist,
        )
        pool.segment_capacity = 1
        pool._optimized = True
        pool.clear()
        return pool

    @staticmethod
    def _dir_last_seqs(folder):
        from blinkview.core.cold_segment import read_cold_segment_header

        return sorted(read_cold_segment_header(p).last_seq for p in Path(folder).glob("segment_*.blkseg"))

    def test_persisting_rotation_writes_every_row_to_the_old_dir(self, global_pool, tmp_path):
        old_dir, new_dir = tmp_path / "old" / "cold", tmp_path / "new" / "cold"
        pool = self._pool(global_pool, old_dir)
        try:
            # 12 one-row segments with 8 hot slots: 4 already cold, 8 still hot - more hot
            # segments than the archiver's queue depth (4), so the hand-off has to block rather
            # than drop.
            push_rows(pool, global_pool, 12, ts_start=100)
            assert wait_for(lambda: len(pool.cold_segments) >= 4)

            returned = pool.rotate_session(new_dir)

            assert returned == old_dir
            assert self._dir_last_seqs(old_dir) == list(range(1, 13))
            assert snapshot_seqs(pool) == []
            assert int(pool.sequence) == 12  # continues, unlike clear()
            assert pool.cold_storage_active
        finally:
            pool.release_all()

    def test_new_session_rows_continue_numbering_and_archive_into_the_new_dir(self, global_pool, tmp_path):
        old_dir, new_dir = tmp_path / "old" / "cold", tmp_path / "new" / "cold"
        pool = self._pool(global_pool, old_dir, max_pieces=2)
        try:
            push_rows(pool, global_pool, 3, ts_start=100)
            pool.rotate_session(new_dir)

            push_rows(pool, global_pool, 5, ts_start=500)
            assert wait_for(lambda: len(self._dir_last_seqs(new_dir)) >= 3)

            assert self._dir_last_seqs(old_dir) == [1, 2, 3]
            assert all(seq > 3 for seq in self._dir_last_seqs(new_dir))
            assert all(seq > 3 for seq in snapshot_seqs(pool))
        finally:
            pool.release_all()

    def test_without_persistence_the_old_dir_is_discarded(self, global_pool, tmp_path):
        old_dir, new_dir = tmp_path / "old" / "cold", tmp_path / "new" / "cold"
        pool = self._pool(global_pool, old_dir, max_pieces=2, persist=False)
        try:
            push_rows(pool, global_pool, 5, ts_start=100)
            assert wait_for(lambda: len(pool.cold_segments) >= 1)

            assert pool.rotate_session(new_dir) is None
            assert not old_dir.exists()
            assert snapshot_seqs(pool) == []
        finally:
            pool.release_all()

    def test_pool_without_cold_storage_just_empties(self, global_pool):
        pool = CircularLogPool(global_pool, max_pieces=4, final_buffer_bytes=1024)
        try:
            push_rows(pool, global_pool, 3, ts_start=100)

            assert pool.rotate_session() is None
            assert snapshot_seqs(pool) == []
            push_rows(pool, global_pool, 1, ts_start=500)
            assert snapshot_seqs(pool) == [4]
        finally:
            pool.release_all()

    def test_a_snapshot_taken_before_rotation_stays_readable(self, global_pool, tmp_path):
        pool = self._pool(global_pool, tmp_path / "old" / "cold", max_pieces=4)
        try:
            push_rows(pool, global_pool, 3, ts_start=100)
            with pool.get_snapshot() as segments:
                pool.rotate_session(tmp_path / "new" / "cold")
                seqs = [int(s) for seg in segments for s in seg.bundle.sequences[: seg.size]]
            assert seqs == [1, 2, 3]
        finally:
            pool.release_all()
