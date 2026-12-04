# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Kernels of the module_stream source (io/module_stream.py): copy the messages of one module's
rows of a parsed batch into a reader-style batch, as text or decoded from hex."""

import numpy as np

from blinkview.core.numba_config import app_njit
from blinkview.ops.constants import (
    CHAR_LOWER_A,
    CHAR_LOWER_F,
    CHAR_LOWER_X,
    CHAR_NINE,
    CHAR_UPPER_A,
    CHAR_UPPER_F,
    CHAR_UPPER_X,
    CHAR_ZERO,
)

FORMAT_ASCII = 0
FORMAT_HEX = 1

NO_DELIMITER = -1


@app_njit(inline="always")
def nb_hex_nibble(c: int) -> int:
    """The value of hex digit c, or -1."""
    if CHAR_ZERO <= c <= CHAR_NINE:
        return c - CHAR_ZERO
    if CHAR_LOWER_A <= c <= CHAR_LOWER_F:
        return c - CHAR_LOWER_A + 10
    if CHAR_UPPER_A <= c <= CHAR_UPPER_F:
        return c - CHAR_UPPER_A + 10
    return -1


@app_njit()
def nb_decode_hex(src: np.ndarray, start: int, end: int, dst: np.ndarray, dst_start: int) -> int:
    """Decodes the hex digits of src[start:end] into dst from dst_start; returns the new end.
    Digits pair up into bytes; any other byte separates (spaces, ':', ','), and a '0x' prefix is
    skipped. A digit left alone before a separator or the end is a byte of its own, as unpadded
    '%x' output writes them ('7 1b' is 07 1b). Writes at most (end - start + 1) // 2 bytes."""
    cursor = dst_start
    pending = -1
    for j in range(start, end):
        c = np.int64(src[j])
        value = nb_hex_nibble(c)
        if value < 0:
            if pending == 0 and (c == CHAR_LOWER_X or c == CHAR_UPPER_X):
                pending = -1  # the 0 was a 0x prefix's, not a digit
            elif pending >= 0:
                dst[cursor] = np.uint8(pending)
                cursor += 1
                pending = -1
            continue
        if pending < 0:
            pending = value
        else:
            dst[cursor] = np.uint8(pending * 16 + value)
            cursor += 1
            pending = -1
    if pending >= 0:
        dst[cursor] = np.uint8(pending)
        cursor += 1
    return cursor


@app_njit()
def nb_stream_module(in_b, start: int, module_id: int, out_b, input_format: int, delimiter: int, lead: bool):
    """Appends each row of in_b from `start` on whose module is module_id to out_b, as one row: the
    message as is (FORMAT_ASCII) or hex-decoded (FORMAT_HEX), then `delimiter` unless it is
    NO_DELIMITER. `lead` puts a delimiter before the first row too. Keeps each row's timestamp
    and rx timestamp; out_b's optional columns are not written - it is a reader batch without
    them. Returns (next_row, written); next_row < in_b's size means out_b is full and row
    next_row is the next one to write."""
    size = in_b.size[0]
    in_modules = in_b.modules
    in_offsets = in_b.offsets
    in_lengths = in_b.lengths
    in_ts = in_b.timestamps
    in_rx_ts = in_b.rx_timestamps
    in_buf = in_b.buffer

    out_size = out_b.size[0]
    out_cursor = np.int64(out_b.msg_cursor[0])
    out_ts = out_b.timestamps
    out_rx_ts = out_b.rx_timestamps
    out_offsets = out_b.offsets
    out_lengths = out_b.lengths
    out_buf = out_b.buffer
    out_cap = out_ts.shape[0]
    out_buf_len = out_buf.shape[0]
    has_delimiter = delimiter != NO_DELIMITER

    written = 0
    for row in range(start, size):
        if in_modules[row] != module_id:
            continue
        offset = np.int64(in_offsets[row])
        length = np.int64(in_lengths[row])
        lead_bytes = 1 if lead and has_delimiter else 0
        if out_size >= out_cap or out_cursor + length + lead_bytes + (1 if has_delimiter else 0) > out_buf_len:
            out_b.size[0] = out_size
            out_b.msg_cursor[0] = out_cursor
            return row, written

        row_start = out_cursor
        if lead_bytes:
            out_buf[out_cursor] = np.uint8(delimiter)
            out_cursor += 1
        lead = False
        if input_format == FORMAT_HEX:
            out_cursor = nb_decode_hex(in_buf, offset, offset + length, out_buf, out_cursor)
        else:
            out_buf[out_cursor : out_cursor + length] = in_buf[offset : offset + length]
            out_cursor += length
        if has_delimiter:
            out_buf[out_cursor] = np.uint8(delimiter)
            out_cursor += 1

        out_ts[out_size] = in_ts[row]
        out_rx_ts[out_size] = in_rx_ts[row]
        out_offsets[out_size] = row_start
        out_lengths[out_size] = out_cursor - row_start
        out_size += 1
        written += 1

    out_b.size[0] = out_size
    out_b.msg_cursor[0] = out_cursor
    return size, written
