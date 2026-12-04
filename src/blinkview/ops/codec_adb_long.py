# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import numpy as np

from blinkview.core.numba_config import app_njit
from blinkview.core.types.modules import MODULE_ID_FULL
from blinkview.core.types.parsing import STATE_COMPLETE, STATE_INCOMPLETE
from blinkview.ops.buffers import nb_copy_buf, nb_find_byte, nb_find_unprintable
from blinkview.ops.constants import (
    CHAR_COLON,
    CHAR_CR,
    CHAR_ESC,
    CHAR_LBRACKET,
    CHAR_LF,
    CHAR_NBSP,
    CHAR_NINE,
    CHAR_RBRACKET,
    CHAR_RS,
    CHAR_SPACE,
    CHAR_TAB,
    CHAR_TILDE,
    CHAR_UPPER_A,
    CHAR_ZERO,
)
from blinkview.ops.decode_loop import nb_decode_loop
from blinkview.ops.discovery import nb_resolve_module_id_hashed
from blinkview.ops.modules import FNV_BASIS, NORM, nb_norm_put
from blinkview.ops.stage_loop import nb_stage_loop_a0, nb_stage_loop_a1, nb_stage_loop_a2
from blinkview.ops.strings import nb_skip_whitespace
from blinkview.ops.timestamps import nb_project_synced_ns
from blinkview.ops.views import nb_string_table_views, nb_sync_views, nb_tracker_views


@app_njit(inline="always")
def nb_is_adb_long_header_iso(buffer, cursor, limit):
    """
    Validates if the sequence starting at `cursor` is a valid ADB Long Header.
    Matches the rigid punctuation skeleton of: [ YYYY-MM-DD HH:MM:SS.
    """
    # We need at least 22 bytes to verify up to the period
    if limit - cursor < 22:
        return False

    if buffer[cursor] != 91:
        return False  # '['  (Index 0)
    if buffer[cursor + 1] != 32:
        return False  # ' '  (Index 1)
    if buffer[cursor + 6] != 45:
        return False  # '-'  (Index 6)
    if buffer[cursor + 9] != 45:
        return False  # '-'  (Index 9)
    if buffer[cursor + 12] != 32:
        return False  # ' '  (Index 12)
    if buffer[cursor + 15] != 58:
        return False  # ':'  (Index 15)
    if buffer[cursor + 18] != 58:
        return False  # ':'  (Index 18)
    if buffer[cursor + 21] != 46:
        return False  # '.'  (Index 21)

    return True


# logcat right-aligns the seconds: monotonic in a 5-wide field ("[     4.560113500  234:..." on a device up
# for under 10 s), epoch, which AdbReader asks for, in a 19-wide one ("[          1796230218.509966500").
# Spaces accepted after the first one:
ADB_MONO_HEADER_MAX_PAD = 18
# nb_is_adb_long_header_monotonic(buf, cursor, limit) gives the same answer for every limit once
# limit - cursor >= this: it reads at most buf[cursor + 2 + ADB_MONO_HEADER_MAX_PAD].
ADB_MONO_HEADER_STABLE_LEN = ADB_MONO_HEADER_MAX_PAD + 3


@app_njit(inline="always")
def nb_is_adb_long_header_monotonic(buffer, cursor, limit):
    """
    Validates monotonic ADB Long Header: '[ 1726228.928', or with the seconds padded, '[     4.560'.
    Matches a '[', a space, up to ADB_MONO_HEADER_MAX_PAD more spaces and a digit.
    """
    # Monotonic headers are shorter, but we need at least 5 bytes to be sure
    # (e.g., "[ 0.0]")
    if limit - cursor < 5:
        return False

    # Check for '[ '
    if buffer[cursor] != 91 or buffer[cursor + 1] != 32:
        return False

    # Skip the padding, then check that the next char is a digit
    i = cursor + 2
    pad_end = min(limit, i + ADB_MONO_HEADER_MAX_PAD)
    while i < pad_end and buffer[i] == 32:
        i += 1
    if i >= limit:
        return False
    val = buffer[i]
    if not (48 <= val <= 57):
        return False

    return True


@app_njit(inline="always")
def nb_decode_adb_long_frame(f_buf, start, end, seen_end, out_buf, out_cursor, f_cfg):
    """A frame ends where the next header starts, so f_buf[start:end] is the pending frame so far: returns
    STATE_INCOMPLETE until a line feed followed by a header is in it. seen_end: f_buf[start:seen_end] is a
    frame this function already found incomplete (start: none, scan it all)."""

    # --- 1. ORACLE BOUNDARY CHECK ---
    search_start = start + 2 if nb_is_adb_long_header_monotonic(f_buf, start, end) else start

    # Find the line feed before the next header, jumping from line feed to line feed (8 bytes per step).
    # The decode loop hands over the pending frame again on every line. The call on f_buf[start:seen_end]
    # rejected every line feed in it, and that answer only depended on the bytes before seen_end for a line
    # feed whose header test (at the byte after it) had ADB_MONO_HEADER_STABLE_LEN bytes before seen_end. So
    # only the line feeds from seen_end - ADB_MONO_HEADER_STABLE_LEN on can have changed: O(frame) per frame
    # instead of O(lines x frame).
    second_header_idx = -1
    i = max(search_start, seen_end - ADB_MONO_HEADER_STABLE_LEN)
    while True:
        i = nb_find_byte(f_buf, i, end, CHAR_LF)
        if i >= end:
            break
        if nb_is_adb_long_header_monotonic(f_buf, i + 1, end):
            second_header_idx = i + 1  # Point exactly to the '[' of the next header
            break
        i += 1

    # search_start = start
    # if nb_is_adb_long_header_iso(f_buf, start, end):
    #     search_start = start + 22
    #
    # second_header_idx = -1
    # for i in range(search_start, end):
    #     if f_buf[i] == CHAR_LF:
    #         if nb_is_adb_long_header_iso(f_buf, i + 1, end):
    #             second_header_idx = i + 1  # Point exactly to the '[' of the next header
    #             break

    if second_header_idx == -1:
        # Return 0 bytes consumed for STATE_INCOMPLETE
        return STATE_INCOMPLETE, out_cursor, 0

    # Calculate bytes consumed for this frame
    bytes_consumed = second_header_idx - start

    # --- 2. DEFINE BOUNDS ---
    true_end = second_header_idx - 1
    while true_end > start and (f_buf[true_end - 1] == CHAR_LF or f_buf[true_end - 1] == CHAR_CR):
        true_end -= 1

    # Skip leading whitespace/newlines leaking from previous irregular frames
    true_start = start
    while true_start < true_end and (
        f_buf[true_start] == CHAR_LF or f_buf[true_start] == CHAR_CR or f_buf[true_start] == CHAR_SPACE
    ):
        true_start += 1

    if true_start >= true_end:
        return STATE_COMPLETE, out_cursor, bytes_consumed

    cursor = out_cursor
    buf_cap = out_buf.shape[0]

    # --- 3. Find the closing bracket ' ]': the first ']' after a space ---
    header_end = -1
    j = true_start + 1
    while True:
        j = nb_find_byte(f_buf, j, true_end, CHAR_RBRACKET)
        if j >= true_end:
            break
        if f_buf[j - 1] == CHAR_SPACE:
            header_end = j
            break
        j += 1

    # --- 4. Copy Header ---
    if header_end != -1:
        if f_buf[true_start] != CHAR_LBRACKET:
            if cursor < buf_cap:
                out_buf[cursor] = CHAR_LBRACKET
                cursor += 1

        header_len = min(header_end + 1 - true_start, buf_cap - cursor)
        if header_len > 0:
            nb_copy_buf(f_buf, true_start, out_buf, cursor, header_len)
            cursor += header_len
        msg_ptr = header_end + 1
    else:
        msg_ptr = true_start

    if cursor < buf_cap:
        out_buf[cursor] = CHAR_SPACE
        cursor += 1

    # --- 5. Skip whitespace/newlines ---
    while msg_ptr < true_end and (
        f_buf[msg_ptr] == CHAR_SPACE or f_buf[msg_ptr] == CHAR_CR or f_buf[msg_ptr] == CHAR_LF
    ):
        msg_ptr += 1

    # --- 6. Copy Body ---
    f_ansi = f_cfg.filter_ansi
    f_print = f_cfg.filter_printable
    ansi_state = 0

    i = msg_ptr
    while i < true_end:
        if cursor >= buf_cap:
            break

        if ansi_state == 0:
            # Outside an escape sequence every printable byte is copied as is, whatever the filters: copy a
            # run of them at once. The bytewise path below handles the rest.
            run_end = nb_find_unprintable(f_buf, i, true_end)
            if run_end > i:
                run_len = min(run_end - i, buf_cap - cursor)
                nb_copy_buf(f_buf, i, out_buf, cursor, run_len)
                cursor += run_len
                i += run_len
                continue

        val = f_buf[i]
        i += 1

        if f_ansi:
            if ansi_state == 0:
                if val == CHAR_ESC:
                    ansi_state = 1
                    continue
            elif ansi_state == 1:
                if val == CHAR_LBRACKET:
                    ansi_state = 2
                    continue
                else:
                    ansi_state = 0
            elif ansi_state == 2:
                if CHAR_UPPER_A <= val <= CHAR_TILDE:
                    ansi_state = 0
                continue

        if f_print:
            if not (CHAR_SPACE <= val <= CHAR_TILDE or val == CHAR_LF or val == CHAR_TAB):
                continue

        if val == CHAR_CR:
            continue

        if val == CHAR_LF:
            val = CHAR_RS

        out_buf[cursor] = val
        cursor += 1

    return STATE_COMPLETE, cursor, bytes_consumed


@app_njit(inline="always")
def nb_parse_adb_pid_tid(buffer, start_cursor, end_cursor, out_b, out_idx):
    cursor = start_cursor

    # --- 1. Parse PID ---
    pid = 0
    while cursor < end_cursor:
        val = buffer[cursor]
        if CHAR_ZERO <= val <= CHAR_NINE:
            pid = pid * 10 + (val - CHAR_ZERO)
            cursor += 1
        else:
            break

    # Skip the colon ':'
    if cursor < end_cursor and buffer[cursor] == CHAR_COLON:
        cursor += 1

    # --- 2. Skip potential whitespace after colon ---
    # Example: "2680: 2701"
    while cursor < end_cursor:
        val = buffer[cursor]
        if val == CHAR_SPACE or val == CHAR_TAB or val == CHAR_NBSP:
            cursor += 1
        else:
            break

    # --- 3. Parse TID ---
    tid = 0
    while cursor < end_cursor:
        val = buffer[cursor]
        if CHAR_ZERO <= val <= CHAR_NINE:
            tid = tid * 10 + (val - CHAR_ZERO)
            cursor += 1
        else:
            break

    # --- 4. Assignment ---
    out_b.pids[out_idx] = pid
    out_b.tids[out_idx] = tid

    # --- 5. Final Scan to Log Level ---
    # Move the cursor past any trailing whitespace so it sits
    # exactly at the start of the Log Level (e.g., 'I/...')

    return nb_skip_whitespace(buffer, cursor, end_cursor)


@app_njit()
def nb_parse_adb_pid_tid_stage(out_b0, f_state, n):
    nb_stage_loop_a0(nb_parse_adb_pid_tid, out_b0, f_state, n)


@app_njit(inline="always")
def nb_parse_adb_level(buffer, start_cursor, end_cursor, out_b, out_idx, table):
    if start_cursor + 1 >= end_cursor:
        return -1

    level_char = buffer[start_cursor]

    # --- Local Variable Cache ---
    cfg = table
    count = cfg.count
    offsets = cfg.offsets
    values = cfg.values
    ref_buf = cfg.buffer

    # Tight loop using local register references
    for i in range(count):
        if ref_buf[offsets[i]] == level_char:
            out_b.levels[out_idx] = values[i]
            return nb_skip_whitespace(buffer, start_cursor + 2, end_cursor)

    return -1


@app_njit()
def nb_parse_adb_level_stage(out_b0, f_state, n, table0):
    nb_stage_loop_a1(nb_parse_adb_level, out_b0, f_state, n, nb_string_table_views(table0))


@app_njit(inline="always")
def nb_parse_adb_tag(buffer, start_cursor, end_cursor, out_b, out_idx, tracker, string_table):
    t_bytes = tracker.name_bytes
    write_pos = tracker.bytes_cursor[0]
    s_table = string_table

    # --- 1. Find the Absolute End of the Tag Area ---
    # In ADB Long, the header ALWAYS ends with ' ]' (Space + Bracket)
    header_delimiter_idx = -1
    for i in range(start_cursor, end_cursor - 1):
        if buffer[i] == CHAR_SPACE and buffer[i + 1] == CHAR_RBRACKET:
            header_delimiter_idx = i
            break

    if header_delimiter_idx == -1:
        return -1  # Should not happen in a valid frame

    # --- 2. Search for Metadata Delimiters within that area ---
    actual_end = header_delimiter_idx
    meta_type = 0  # 0: None, 1: Colon, 2: LBracket

    for i in range(start_cursor, header_delimiter_idx):
        val = buffer[i]
        if val == CHAR_COLON:
            actual_end = i
            meta_type = 1
            break
        elif val == CHAR_LBRACKET and i > start_cursor:
            # Only count '[' as metadata if it's not the first char (handles [BT])
            actual_end = i
            meta_type = 2
            break

    # Calculate tag length (trimmed of trailing spaces if no meta found)
    tag_limit = actual_end
    if meta_type == 0:
        while tag_limit > start_cursor and buffer[tag_limit - 1] == CHAR_SPACE:
            tag_limit -= 1

    tag_len = tag_limit - start_cursor

    # --- 3. Extract, Normalize, and Resolve ---
    if tag_len > 0:
        if write_pos + tag_len > len(t_bytes):
            return -1
        # One pass: normalize each byte into the tracker (what nb_normalize_name_inplace does to a copy) and
        # fold it into the FNV-1a hash that nb_resolve_module_id would compute afterwards.
        w = np.int64(write_pos)
        hw = w
        last = 0
        h = FNV_BASIS
        for i in range(start_cursor, tag_limit):
            w, hw, last, h = nb_norm_put(NORM[buffer[i]], t_bytes, w, hw, last, h)
        squashed_len = hw - write_pos

        if squashed_len > 0:
            t_bytes[write_pos + squashed_len] = 0
            mod_id = nb_resolve_module_id_hashed(t_bytes, write_pos, squashed_len, h, s_table, tracker)
            if mod_id == MODULE_ID_FULL:
                return -1
            out_b.modules[out_idx] = mod_id
    # No tag: the row keeps the module the decode loop gave it (the device's "log" module). Module 0
    # is the system device's root, which a device-restricted tab doesn't show.

    # --- 4. Final Cursor Routing ---
    if meta_type == 1:
        # COLON CASE: Check for Empty Delimiter 'bt: ]'
        peek_idx = actual_end + 1
        while peek_idx < header_delimiter_idx and buffer[peek_idx] == CHAR_SPACE:
            peek_idx += 1

        if peek_idx == header_delimiter_idx:
            # It's 'bt: ]' -> Skip the colon and the ' ]'
            return nb_skip_whitespace(buffer, header_delimiter_idx + 2, end_cursor)

        if buffer[peek_idx] == CHAR_LBRACKET:
            # It's 'vri: [Settings]' -> Jump to bracket
            return nb_skip_whitespace(buffer, peek_idx, end_cursor)

        # Standard metadata: Inject '[' over the colon
        buffer[actual_end] = CHAR_LBRACKET
        return nb_skip_whitespace(buffer, actual_end, end_cursor)

    elif meta_type == 2:
        # LBRACKET SHIFT: VRI[NotificationShade]
        prefix_len = header_delimiter_idx - actual_end
        shift_dist = 2
        for i in range(prefix_len - 1, -1, -1):
            buffer[actual_end + shift_dist + i] = buffer[actual_end + i]
        return nb_skip_whitespace(buffer, actual_end + shift_dist, end_cursor)

    # STANDARD CASE: Just jump past the ' ]'
    return nb_skip_whitespace(buffer, header_delimiter_idx + 2, end_cursor)


@app_njit()
def nb_parse_adb_tag_stage(out_b0, f_state, n, tracker0, table0):
    nb_stage_loop_a2(nb_parse_adb_tag, out_b0, f_state, n, nb_tracker_views(tracker0), nb_string_table_views(table0))


@app_njit(inline="always")
def nb_parse_monotonic_to_ns(buffer, start, end):
    """
    Parses 'seconds.nanoseconds' (e.g., 733314.258789939) into total nanoseconds.
    Compatible with -v nsec (9 digits) and standard logcat (3 digits).
    """
    cursor = start
    val_ns = np.int64(0)

    # 1. Parse whole seconds (find the decimal point)
    while cursor < end:
        b = buffer[cursor]
        if b == 46:  # Decimal point '.'
            cursor += 1
            break
        # Ignore leading brackets '[' or spaces if present in the buffer
        if 48 <= b <= 57:
            val_ns = val_ns * 10 + (b - 48)
        cursor += 1

    # Shift seconds into the nanosecond domain
    val_ns = val_ns * np.int64(1_000_000_000)

    # 2. Parse fractions (up to 9 decimal places for nanoseconds)
    # The first digit after '.' is 100,000,000 ns (100ms)
    # The ninth digit after '.' is 1 ns
    multiplier = np.int64(100_000_000)

    while cursor < end:
        b = buffer[cursor]
        if b < 48 or b > 57:  # Stop at space, ']', or end of segment
            break

        if multiplier > 0:
            val_ns += np.int64(b - 48) * multiplier
            multiplier //= 10

        cursor += 1

    return val_ns


@app_njit(inline="always")
def nb_parse_adb_timestamp_monotonic(buffer, start_cursor, end_cursor, out_b, out_idx, sync):
    # Basic validation of start
    if start_cursor + 5 > end_cursor or buffer[start_cursor] != 91:
        return -1

    # The seconds are right-aligned ("[     4.560..." on a device up for under 10 s): skip the padding
    ts_start = nb_skip_whitespace(buffer, start_cursor + 1, end_cursor)

    # Find the end of the timestamp (the space after the number)
    ts_end = -1
    for i in range(ts_start, end_cursor):
        if buffer[i] == 32:  # Space
            ts_end = i
            break

    if ts_end == -1:
        return -1

    # Parse and Project
    raw_ns = nb_parse_monotonic_to_ns(buffer, ts_start, ts_end)

    # This is the 'now' timestamp the AdbReader captured when it read the chunk.
    rx_ns = out_b.rx_timestamps[out_idx]
    out_b.timestamps[out_idx] = nb_project_synced_ns(raw_ns, rx_ns, sync)

    # Move cursor past the timestamp and skip whitespace to reach the PID
    return nb_skip_whitespace(buffer, ts_end, end_cursor)


@app_njit()
def nb_parse_adb_timestamp_monotonic_stage(out_b0, f_state, n, sync0):
    nb_stage_loop_a1(nb_parse_adb_timestamp_monotonic, out_b0, f_state, n, nb_sync_views(sync0))


@app_njit()
def nb_decode_frames_adb_long(f_cfg, f_state, in_b0, p_cfg, o_cfg, out_b0):
    return nb_decode_loop(nb_decode_adb_long_frame, f_cfg, f_state, in_b0, p_cfg, o_cfg, out_b0)
