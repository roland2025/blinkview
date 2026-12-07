# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Covers the codec_adb_long.py kernels that don't do raw big-constant arithmetic directly on
numpy uint8 scalars (see test_ops_zephyr_timestamp.py's docstring for that overflow class of
issue under BLINKVIEW_DISABLE_NUMBA=1). nb_parse_adb_pid_tid's own digit accumulation
(`pid = pid * 10 + ...`) has the same defect - see test_ops_codec_adb_long.py's pre-existing
failing test - so it isn't extended further here."""

import numpy as np
import pytest

from blinkview.core import dtypes
from blinkview.core.id_registry.tables import IndexedStringTable
from blinkview.core.types.frames import FrameConfig
from blinkview.core.types.log_batch import LogBundle
from blinkview.core.types.modules import ModuleTrackerState
from blinkview.core.types.parsing import (
    UnusedSyncState,
    create_default_sync,
)
from blinkview.ops.codec_adb_long import (
    ADB_MONO_HEADER_MAX_PAD,
    ADB_MONO_HEADER_STABLE_LEN,
    nb_decode_adb_long_frame,
    nb_is_adb_long_header_iso,
    nb_is_adb_long_header_monotonic,
    nb_parse_adb_level,
    nb_parse_adb_tag,
    nb_parse_adb_timestamp_monotonic,
    nb_parse_monotonic_to_ns,
)


def _buf(msg):
    return np.frombuffer(msg.encode("ascii"), dtype=dtypes.BYTE).copy()


def _out_bundle(capacity=1):
    return LogBundle(
        timestamps=np.zeros(capacity, dtype=dtypes.TS_TYPE),
        rx_timestamps=np.zeros(capacity, dtype=dtypes.TS_TYPE),
        offsets=np.zeros(capacity, dtype=dtypes.OFFSET_TYPE),
        lengths=np.zeros(capacity, dtype=dtypes.LEN_TYPE),
        buffer=np.zeros(capacity * 32, dtype=dtypes.BYTE),
        levels=np.zeros(capacity, dtype=dtypes.LEVEL_TYPE),
        modules=np.zeros(capacity, dtype=dtypes.ID_TYPE),
        devices=np.zeros(capacity, dtype=dtypes.ID_TYPE),
        sequences=np.zeros(capacity, dtype=dtypes.SEQ_TYPE),
        pids=np.zeros(capacity, dtype=dtypes.ID_TYPE),
        tids=np.zeros(capacity, dtype=dtypes.ID_TYPE),
        ext_u32_1=np.zeros(capacity, dtype=dtypes.UINT32),
        ext_u32_2=np.zeros(capacity, dtype=dtypes.UINT32),
        ext_u64_1=np.zeros(capacity, dtype=dtypes.UINT64),
        size=np.array([0], dtype=np.int64),
        msg_cursor=np.array([0], dtype=np.int64),
        capacity=capacity,
        has_levels=True,
        has_modules=True,
        has_devices=False,
        has_sequences=False,
        has_pids=False,
        has_tids=False,
        has_ext_u32_1=False,
        has_ext_u32_2=False,
        has_ext_u64_1=False,
    )


def _tracker(capacity=8, name_bytes=None):
    if name_bytes is None:
        name_bytes = np.zeros(256, dtype=dtypes.BYTE)
    return ModuleTrackerState(
        count=np.zeros(1, dtype=np.int64),
        bytes_cursor=np.zeros(1, dtype=np.int64),
        starts=np.zeros(capacity, dtype=dtypes.OFFSET_TYPE),
        lengths=np.zeros(capacity, dtype=dtypes.LEN_TYPE),
        hashes=np.zeros(capacity, dtype=dtypes.HASH_TYPE),
        name_bytes=name_bytes,
    )


class TestIsAdbLongHeaderIso:
    def test_valid_iso_header(self):
        assert nb_is_adb_long_header_iso(_buf("[ 2026-04-21 19:53:52."), 0, 22) is True

    def test_too_short_is_false(self):
        assert nb_is_adb_long_header_iso(_buf("[ 2026-04-21"), 0, 12) is False

    def test_wrong_punctuation_is_false(self):
        assert nb_is_adb_long_header_iso(_buf("[ 2026x04-21 19:53:52."), 0, 22) is False


class TestIsAdbLongHeaderMonotonic:
    def test_valid_monotonic_header(self):
        assert nb_is_adb_long_header_monotonic(_buf("[ 123.456]"), 0, 10) is True

    def test_too_short_is_false(self):
        assert nb_is_adb_long_header_monotonic(_buf("[ 1"), 0, 3) is False

    def test_missing_digit_after_bracket_space_is_false(self):
        assert nb_is_adb_long_header_monotonic(_buf("[ x123]"), 0, 7) is False

    def test_missing_space_is_false(self):
        assert nb_is_adb_long_header_monotonic(_buf("[123.456]"), 0, 9) is False

    def test_padded_seconds_are_a_header(self):
        # logcat right-aligns the seconds in a 5-wide field: an emulator up for 4 s sends this
        msg = "[     4.560113500  234:  234 I/lowmemorykiller ]"
        assert nb_is_adb_long_header_monotonic(_buf(msg), 0, len(msg)) is True

    def test_epoch_seconds_are_a_header(self):
        # `-v epoch` right-aligns them in a 19-wide field: this is what logcat sends AdbReader
        msg = "[          1796230218.509966500   557:  557 E/adbd     ]"
        assert nb_is_adb_long_header_monotonic(_buf(msg), 0, len(msg)) is True

    def test_padding_up_to_the_limit(self):
        msg = "[ " + " " * ADB_MONO_HEADER_MAX_PAD + "1.0]"
        assert nb_is_adb_long_header_monotonic(_buf(msg), 0, len(msg)) is True

    def test_more_padding_than_the_limit_is_false(self):
        msg = "[ " + " " * (ADB_MONO_HEADER_MAX_PAD + 1) + "1.0]"
        assert nb_is_adb_long_header_monotonic(_buf(msg), 0, len(msg)) is False

    def test_padding_up_to_the_end_is_false(self):
        assert nb_is_adb_long_header_monotonic(_buf("[     "), 0, 6) is False

    def test_answer_does_not_change_past_the_stable_length(self):
        """The decoder's resumed scan relies on this: nothing past ADB_MONO_HEADER_STABLE_LEN bytes is read."""
        for text in ("[ 1.0", "[      1.0", "[       1.0", "[ x", "[      x", "x"):
            buf = _buf(text + " " * 20)
            stable = nb_is_adb_long_header_monotonic(buf, 0, ADB_MONO_HEADER_STABLE_LEN)
            for limit in range(ADB_MONO_HEADER_STABLE_LEN, len(buf) + 1):
                assert nb_is_adb_long_header_monotonic(buf, 0, limit) is stable, (text, limit)


class TestParseMonotonicToNs:
    def test_parses_seconds_and_nanoseconds(self):
        result = nb_parse_monotonic_to_ns(_buf("5.500000000"), 0, 11)
        assert int(result) == 5_500_000_000

    def test_partial_fraction_digits(self):
        result = nb_parse_monotonic_to_ns(_buf("1.5"), 0, 3)
        assert int(result) == 1_500_000_000

    def test_zero(self):
        result = nb_parse_monotonic_to_ns(_buf("0.0"), 0, 3)
        assert int(result) == 0


class TestParseAdbTimestampMonotonic:
    def test_parses_and_advances_cursor(self):
        msg = "[ 5.500000000] rest"
        out_b = _out_bundle()
        out_b.rx_timestamps[0] = 123_456_789  # nonzero, so a real projection is observable

        # Uses a fresh, per-test sync state rather than the shared
        # UnusedSyncState singleton - nb_auto_sync_fallback mutates the sync arrays in place, and
        # the singleton is shared module-wide, so touching it here would leak init state into
        # every other test that relies on it starting fresh.
        sync = create_default_sync(now_ns=0)

        next_cursor = nb_parse_adb_timestamp_monotonic(_buf(msg), 0, len(msg), out_b, 0, sync)

        # First-ever call through the (disabled-by-default) sync state routes to
        # nb_auto_sync_fallback's init branch, which just anchors and echoes rx_ns back.
        assert int(out_b.timestamps[0]) == 123_456_789
        assert _buf(msg)[next_cursor : next_cursor + 4].tobytes() == b"rest"

    def test_padded_seconds(self):
        """A device up for under 10000 s pads the seconds: "[     4.560113500  234:  234 I/Tag ]"."""
        msg = "[     4.560113500  234:  234 I/Tag ]"
        out_b = _out_bundle()
        out_b.rx_timestamps[0] = 4_570_000_000  # received after it was logged, as every row is
        # enabled, anchored at 0 with a 1:1 drift: the projection is the parsed device time itself
        sync = create_default_sync(now_ns=0, start_enabled=True)

        next_cursor = nb_parse_adb_timestamp_monotonic(_buf(msg), 0, len(msg), out_b, 0, sync)

        assert int(out_b.timestamps[0]) == 4_560_113_500
        assert _buf(msg)[next_cursor : next_cursor + 4].tobytes() == b"234:"

    def test_missing_leading_bracket_returns_negative_one(self):
        msg = "5.5]"
        out_b = _out_bundle()

        result = nb_parse_adb_timestamp_monotonic(_buf(msg), 0, len(msg), out_b, 0, UnusedSyncState)

        assert result == -1

    def test_no_space_found_returns_negative_one(self):
        msg = "[5.5]"  # no space anywhere after index 2
        out_b = _out_bundle()

        result = nb_parse_adb_timestamp_monotonic(_buf(msg), 0, len(msg), out_b, 0, UnusedSyncState)

        assert result == -1


class TestDecodeAdbLongFrame:
    def _cfg(self, filter_ansi=False, filter_printable=False):
        return FrameConfig(
            decode_id=0,
            delimiter=0,
            length_fixed=False,
            length_min=1,
            length_max=4096,
            length=0,
            filter_printable=filter_printable,
            filter_ansi=filter_ansi,
            filter_trim_r=True,
            report_error=False,
        )

    def test_incomplete_without_a_second_header(self):
        f_buf = _buf("[ 1.0] android.wifi I/Tag: hello")
        out_buf = np.zeros(128, dtype=dtypes.BYTE)

        status, cursor, consumed = nb_decode_adb_long_frame(f_buf, 0, len(f_buf), 0, out_buf, 0, self._cfg())

        assert status == 1  # STATE_INCOMPLETE
        assert consumed == 0

    def test_complete_frame_copies_header_and_body(self):
        # The header must contain a literal " ]" (space + close-bracket) for
        # nb_decode_adb_long_frame to recognize where it ends - real ADB long frames put the
        # timestamp and tag inside the brackets, e.g. "[ 1.0 android.wifi ] I/Tag: hello".
        msg = "[ 1.0 android.wifi ] I/Tag: hello\n[ 2.0] next header"
        f_buf = _buf(msg)
        out_buf = np.zeros(128, dtype=dtypes.BYTE)

        status, cursor, consumed = nb_decode_adb_long_frame(f_buf, 0, len(f_buf), 0, out_buf, 0, self._cfg())

        assert status == 0  # STATE_COMPLETE
        assert consumed > 0
        decoded = bytes(out_buf[:cursor]).decode()
        assert decoded.startswith("[ 1.0 android.wifi ]")
        assert "hello" in decoded

    def test_filter_printable_drops_non_printable_bytes(self):
        msg = "[ 1.0 tag ] I/Tag: he\x01llo\n[ 2.0] next"
        f_buf = _buf(msg)
        out_buf = np.zeros(128, dtype=dtypes.BYTE)

        status, cursor, consumed = nb_decode_adb_long_frame(
            f_buf, 0, len(f_buf), 0, out_buf, 0, self._cfg(filter_printable=True)
        )

        decoded = bytes(out_buf[:cursor]).decode()
        assert "\x01" not in decoded
        assert "hello" in decoded


class TestParseAdbLevel:
    def _string_table_for_levels(self):
        table_obj = IndexedStringTable(initial_capacity=4)
        return table_obj.bundle()

    def test_unmatched_level_char_returns_negative_one(self):
        out_b = _out_bundle()
        table = self._string_table_for_levels()

        result = nb_parse_adb_level(_buf("I/Tag"), 0, 5, out_b, 0, table)

        assert result == -1

    def test_too_short_buffer_returns_negative_one(self):
        out_b = _out_bundle()
        table = self._string_table_for_levels()

        result = nb_parse_adb_level(_buf("I"), 0, 1, out_b, 0, table)

        assert result == -1


class TestParseAdbTag:
    def test_simple_tag_resolves_module(self):
        msg = "Wifi ]"
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        next_cursor = nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert out_b.modules[0] != 0
        assert next_cursor == len(msg)

    def test_missing_closing_delimiter_returns_negative_one(self):
        msg = "Wifi no closer here"
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        result = nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert result == -1

    @pytest.mark.parametrize("msg", [" ]", "... ]"], ids=["empty", "normalizes_to_nothing"])
    def test_tagless_line_keeps_the_rows_default_module(self, msg):
        """The decode loop fills each row with the device's "log" module; module 0 is the system
        device's root, so a tag-less line written there vanished from a device-restricted tab."""
        out_b = _out_bundle()
        out_b.modules[0] = 7  # the device's "log" module, as nb_decode_loop sets it
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert out_b.modules[0] == 7

    def test_full_tracker_rejects_frame_instead_of_storing_sentinel(self):
        msg = "Bluetooth ]"
        out_b = _out_bundle()
        tracker = _tracker(capacity=1)
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        nb_parse_adb_tag(_buf("Wifi ]"), 0, 6, out_b, 0, tracker, table)
        out_b.modules[0] = 0

        result = nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert result == -1
        assert out_b.modules[0] == 0

    def test_a_tag_that_exactly_fills_the_name_table_writes_nothing_past_it(self):
        """The bounds check allows a tag that ends exactly at the table's end; with boundscheck off,
        a byte written after it lands in whatever memory follows."""
        msg = "Wifi ]"
        backing = np.full(5, 0xAA, dtype=dtypes.BYTE)
        out_b = _out_bundle()
        tracker = _tracker(name_bytes=backing[:4])
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()

        result = nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert result == len(msg)
        assert bytes(backing[:4]) == b"wifi"
        assert backing[4] == 0xAA

    def test_colon_metadata_tag_with_content_after(self):
        msg = "Wifi:5 ]"
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        result = nb_parse_adb_tag(_buf(msg), 0, len(msg), out_b, 0, tracker, table)

        assert out_b.modules[0] != 0
        assert result != -1
