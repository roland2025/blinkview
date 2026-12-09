# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from typing import NamedTuple, Tuple

import numpy as np

from blinkview.core import dtypes
from blinkview.core.numba_config import app_njit
from blinkview.core.types.log_batch import LogBundle
from blinkview.core.types.modules import MODULE_TEMP_ID_BASE

# Constant defining the maximum payload allocation per module in bytes
MAX_MSG_BYTES = 512


class ModuleSnapshotParams(NamedTuple):
    """Numba-compatible view of a module snapshot's memory."""

    timestamps: np.ndarray  # dtypes.TS_TYPE
    sequence_ids: np.ndarray  # dtypes.SEQ_TYPE
    levels: np.ndarray  # dtypes.LEVEL_TYPE
    lengths: np.ndarray  # dtypes.LEN_TYPE
    buffer: np.ndarray  # dtypes.BYTE

    count: int
    capacity: int


@app_njit()
def nb_copy_snapshot_state(
    old_b: ModuleSnapshotParams,
    new_b: ModuleSnapshotParams,
):
    """Fast compiled memory copy from the old snapshot to the new one."""
    old_cnt = old_b.count

    new_b.timestamps[:old_cnt] = old_b.timestamps[:old_cnt]
    new_b.levels[:old_cnt] = old_b.levels[:old_cnt]
    new_b.lengths[:old_cnt] = old_b.lengths[:old_cnt]
    new_b.sequence_ids[:old_cnt] = old_b.sequence_ids[:old_cnt]

    bytes_to_copy = old_cnt * MAX_MSG_BYTES
    new_b.buffer[:bytes_to_copy] = old_b.buffer[:bytes_to_copy]

    # CLEANSE THE TAIL:
    if new_b.capacity > old_cnt:
        new_b.sequence_ids[old_cnt:] = 0
        new_b.lengths[old_cnt:] = 0
        new_b.timestamps[old_cnt:] = 0
        new_b.levels[old_cnt:] = 0


@app_njit()
def nb_sync_changed_modules(
    src_b: ModuleSnapshotParams,
    dst_b: ModuleSnapshotParams,
    count: int,
) -> int:
    """Brings dst_b up to src_b for the first `count` modules, copying only the modules whose
    sequence differs, and returns how many it copied. A module's sequence is that of the row it
    holds, so an equal sequence means the same row and the same message. dst_b must therefore be
    an earlier state of the same tracker - never one from before a reset, whose sequences can
    repeat - with its slots past its own count zeroed (as nb_copy_snapshot_state leaves them)."""
    src_timestamps = src_b.timestamps
    src_sequence_ids = src_b.sequence_ids
    src_levels = src_b.levels
    src_lengths = src_b.lengths
    src_buffer = src_b.buffer

    dst_timestamps = dst_b.timestamps
    dst_sequence_ids = dst_b.sequence_ids
    dst_levels = dst_b.levels
    dst_lengths = dst_b.lengths
    dst_buffer = dst_b.buffer

    copied = 0
    for mod_id in range(count):
        seq = src_sequence_ids[mod_id]
        if seq == dst_sequence_ids[mod_id]:
            continue

        dst_timestamps[mod_id] = src_timestamps[mod_id]
        dst_sequence_ids[mod_id] = seq
        dst_levels[mod_id] = src_levels[mod_id]

        m_len = src_lengths[mod_id]
        m_off = mod_id * MAX_MSG_BYTES
        # The message and its 0-terminator, not the slot's whole MAX_MSG_BYTES.
        dst_buffer[m_off : m_off + m_len + 1] = src_buffer[m_off : m_off + m_len + 1]
        dst_lengths[mod_id] = m_len
        copied += 1

    return copied


@app_njit()
def nb_update_master_arrays_reverse(
    seg_b: LogBundle,
    snap_b: ModuleSnapshotParams,
    module_count: int,
    last_known_seq: int,
    end_seq: int,  # inclusive; newer rows are left for the next call
    is_initialized: bool,
    first_seen_ts: np.ndarray,  # dtypes.TS_TYPE, len >= module_count, in/out
    first_seen_seq: np.ndarray,  # dtypes.SEQ_TYPE, len >= module_count, in/out - 0 = unconfirmed
) -> Tuple[bool, int, int]:
    """
    Scans a segment from back-to-front.
    Returns (hit_boundary, lowest_skipped_seq, min_skipped_id): hit_boundary is True if we hit the
    'last_known_seq' (time to stop everything); lowest_skipped_seq is the smallest seq of a row
    skipped because its module id is >= module_count but still a real id, below
    MODULE_TEMP_ID_BASE (0 if none), and min_skipped_id the smallest such id (MODULE_TEMP_ID_BASE
    if none). A module registered after the caller read module_count can already have rows here;
    the caller must keep its high-water mark below that seq so the next call revisits them - but
    only if the id has registered by then: a replayed session mounted without its id dump carries
    ids this registry never hands out. Sentinel ids are skipped without being reported.

    Also maintains first_seen_ts/first_seen_seq - each module's earliest-ever-observed
    occurrence, persistent across calls (see LatestModuleValueTracker's docstring on why this
    doubles as a "confirmed absent" table: this method's calls always cover a contiguous,
    monotonically-advancing seq range with no gaps, so unconditionally keeping the
    smallest seq seen so far per module - across this call and all previous ones - converges to
    each module's true first-ever occurrence, without a separate prescan. Re-visiting rows after
    a held-back high-water mark is harmless: both updates keep the extreme seq, so they are
    idempotent.
    """
    row_count = seg_b.size[0]
    seg_b_modules = seg_b.modules
    seg_b_timestamps = seg_b.timestamps
    seg_b_levels = seg_b.levels
    seg_b_lengths = seg_b.lengths
    seg_b_offsets = seg_b.offsets
    seg_b_buffer = seg_b.buffer
    seg_b_sequences = seg_b.sequences

    snap_b_timestamps = snap_b.timestamps
    snap_b_sequence_ids = snap_b.sequence_ids
    snap_b_levels = snap_b.levels
    snap_b_lengths = snap_b.lengths
    snap_b_buffer = snap_b.buffer

    # SEQ_TYPE, not a literal 0: int64 and uint64 unify to float64 in Numba.
    lowest_skipped_seq = dtypes.SEQ_TYPE(0)
    min_skipped_id = dtypes.ID_TYPE(MODULE_TEMP_ID_BASE)

    for i in range(row_count - 1, -1, -1):
        seq = seg_b_sequences[i]

        if is_initialized and seq <= last_known_seq:
            return True, lowest_skipped_seq, min_skipped_id

        # Past the caller's bound: a row the segment holds before its cached last sequence (the
        # caller's high-water mark) covers it.
        if seq > end_seq:
            continue

        mod_id = seg_b_modules[i]
        # Newly registered modules not yet accounted for in this update cycle: the snapshot has
        # no slot for them yet, so report the row instead of dropping it for good. A sentinel
        # (temp id, MODULE_ID_FULL, MODULE_ID_UNKNOWN) never registers, so holding the mark for
        # it would pin it there and rescan everything after it on every tick.
        if mod_id >= module_count:
            if mod_id < MODULE_TEMP_ID_BASE:
                lowest_skipped_seq = seq
                if mod_id < min_skipped_id:
                    min_skipped_id = mod_id
            continue

        if seq > snap_b_sequence_ids[mod_id]:
            snap_b_timestamps[mod_id] = seg_b_timestamps[i]
            snap_b_sequence_ids[mod_id] = seq
            snap_b_levels[mod_id] = seg_b_levels[i]

            m_len = seg_b_lengths[i]
            # Cap at MAX_MSG_BYTES - 1 to guarantee room for the 0-terminator
            if m_len > MAX_MSG_BYTES - 1:
                m_len = MAX_MSG_BYTES - 1

            s_off = seg_b_offsets[i]
            m_off = mod_id * MAX_MSG_BYTES  # Computed on the fly

            # Copy the message payload
            snap_b_buffer[m_off : m_off + m_len] = seg_b_buffer[s_off : s_off + m_len]
            snap_b_lengths[mod_id] = m_len

            # Always 0-terminate the string, regardless of original length
            snap_b_buffer[m_off + m_len] = 0

        if first_seen_seq[mod_id] == 0 or seq < first_seen_seq[mod_id]:
            first_seen_seq[mod_id] = seq
            first_seen_ts[mod_id] = seg_b_timestamps[i]

    return False, lowest_skipped_seq, min_skipped_id


@app_njit()
def nb_copy_live_valid_modules(
    current_b: ModuleSnapshotParams,
    snap_b: ModuleSnapshotParams,
    module_count: int,
    max_ts_ns: int,
    found_mask: np.ndarray,  # bool_, len module_count, in/out
    remaining: int,
) -> int:
    """
    Playback-scrub pre-seeding helper: for every not-yet-found module whose live "latest ever"
    occurrence (current_b, LatestModuleValueTracker's continuously-maintained _current_snapshot)
    is non-empty and already at or before max_ts_ns, that occurrence is *by definition* also the
    correct "latest at or before max_ts_ns" answer - nothing newer than it exists anywhere, live
    or otherwise. Copies it straight into snap_b and marks the module found, without touching a
    single log segment. Returns the updated remaining count.
    """
    current_count = current_b.count
    limit = module_count if module_count < current_count else current_count

    current_timestamps = current_b.timestamps
    current_sequence_ids = current_b.sequence_ids
    current_levels = current_b.levels
    current_lengths = current_b.lengths
    current_buffer = current_b.buffer

    snap_b_timestamps = snap_b.timestamps
    snap_b_sequence_ids = snap_b.sequence_ids
    snap_b_levels = snap_b.levels
    snap_b_lengths = snap_b.lengths
    snap_b_buffer = snap_b.buffer

    for mod_id in range(limit):
        if remaining <= 0:
            break
        if found_mask[mod_id]:
            continue

        seq = current_sequence_ids[mod_id]
        if seq == 0:
            continue

        ts = current_timestamps[mod_id]
        if ts > max_ts_ns:
            continue

        # Already holding that row (carried over from the previous scrub position): same
        # sequence, same message, so only mark it found. Near the live edge that is nearly every
        # module, on every playhead move.
        if snap_b_sequence_ids[mod_id] != seq:
            snap_b_timestamps[mod_id] = ts
            snap_b_sequence_ids[mod_id] = seq
            snap_b_levels[mod_id] = current_levels[mod_id]

            m_len = current_lengths[mod_id]
            m_off = mod_id * MAX_MSG_BYTES
            snap_b_buffer[m_off : m_off + m_len] = current_buffer[m_off : m_off + m_len]
            snap_b_lengths[mod_id] = m_len
            snap_b_buffer[m_off + m_len] = 0

        found_mask[mod_id] = True
        remaining -= 1

    return remaining


@app_njit()
def nb_build_snapshot_as_of(
    seg_b: LogBundle,
    snap_b: ModuleSnapshotParams,
    module_count: int,
    max_ts_ns: int,
    min_ts_ns_exclusive: int,  # =dtypes.TS_UNSPECIFIED (-1) for "no lower bound"
    found_mask: np.ndarray,  # bool_, len module_count, in/out
    remaining: int,
) -> Tuple[bool, int]:
    """
    Playback-scrub counterpart to nb_update_master_arrays_reverse: instead of resuming
    from a forward sequence watermark, rebuilds "latest message per module" from scratch as
    of an arbitrary point in the past (`max_ts_ns`). Scans a segment back-to-front, skipping
    rows newer than max_ts_ns (they're in the log's future relative to the playhead) and
    filling in the first (i.e. latest-before-max_ts_ns) row seen per not-yet-found module.
    `found_mask`/`remaining` carry state across segments so a caller can stop early once
    every module has been resolved instead of always scanning back to the start of the log.

    `min_ts_ns_exclusive` additionally skips rows with `ts <= min_ts_ns_exclusive` - used by
    LatestModuleValueTracker's forward-incremental cache (build_snapshot_as_of) to bound a scan
    to only the window of rows newer than a previously-cached ts_ns, instead of rescanning
    everything below it that the cache already accounts for. Pass dtypes.TS_UNSPECIFIED (-1) for
    a full (unbounded-below) scan - real epoch-ns timestamps are always > -1, so this never trips.

    Returns (all_found, remaining).
    """
    row_count = seg_b.size[0]
    seg_b_modules = seg_b.modules
    seg_b_timestamps = seg_b.timestamps
    seg_b_levels = seg_b.levels
    seg_b_lengths = seg_b.lengths
    seg_b_offsets = seg_b.offsets
    seg_b_buffer = seg_b.buffer
    seg_b_sequences = seg_b.sequences

    snap_b_timestamps = snap_b.timestamps
    snap_b_sequence_ids = snap_b.sequence_ids
    snap_b_levels = snap_b.levels
    snap_b_lengths = snap_b.lengths
    snap_b_buffer = snap_b.buffer

    for i in range(row_count - 1, -1, -1):
        if remaining <= 0:
            return True, remaining

        ts = seg_b_timestamps[i]
        if ts > max_ts_ns or ts <= min_ts_ns_exclusive:
            continue

        mod_id = seg_b_modules[i]
        if mod_id >= module_count:
            continue

        if found_mask[mod_id]:
            continue

        snap_b_timestamps[mod_id] = ts
        snap_b_sequence_ids[mod_id] = seg_b_sequences[i]
        snap_b_levels[mod_id] = seg_b_levels[i]

        m_len = seg_b_lengths[i]
        if m_len > MAX_MSG_BYTES - 1:
            m_len = MAX_MSG_BYTES - 1

        s_off = seg_b_offsets[i]
        m_off = mod_id * MAX_MSG_BYTES

        snap_b_buffer[m_off : m_off + m_len] = seg_b_buffer[s_off : s_off + m_len]
        snap_b_lengths[mod_id] = m_len
        snap_b_buffer[m_off + m_len] = 0

        found_mask[mod_id] = True
        remaining -= 1

    return remaining <= 0, remaining
