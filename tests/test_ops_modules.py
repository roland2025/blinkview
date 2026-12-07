# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import numpy as np

from blinkview.core import dtypes
from blinkview.core.id_registry.tables import IndexedStringTable
from blinkview.core.types.log_batch import LogBundle
from blinkview.core.types.modules import DynamicWidthConfig, MODULE_ID_FULL, ModuleTrackerState
from blinkview.ops.modules import (
    nb_normalize_name_inplace,
    nb_parse_fixed_width_name,
    nb_parse_module_tags_statemachine,
    nb_parse_rsyslog_tag,
)


def _buf(msg, pad_to=None):
    b = bytearray(msg.encode("ascii"))
    if pad_to is not None:
        b.extend(b"\x00" * (pad_to - len(b)))
    return np.frombuffer(bytes(b), dtype=dtypes.BYTE).copy()  # writable - normalize_name_inplace mutates in place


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
        has_levels=False,
        has_modules=True,
        has_devices=False,
        has_sequences=False,
        has_pids=False,
        has_tids=False,
        has_ext_u32_1=False,
        has_ext_u32_2=False,
        has_ext_u64_1=False,
    )


class TestNormalizeNameInplace:
    def test_uppercase_becomes_lowercase(self):
        buf = _buf("WiFi")
        n = nb_normalize_name_inplace(buf, 0, 4)
        assert bytes(buf[:n]).decode() == "wifi"

    def test_dots_are_preserved_singly(self):
        buf = _buf("net.wifi")
        n = nb_normalize_name_inplace(buf, 0, 8)
        assert bytes(buf[:n]).decode() == "net.wifi"

    def test_duplicate_dots_are_squashed(self):
        buf = _buf("net..wifi")
        n = nb_normalize_name_inplace(buf, 0, 9)
        assert bytes(buf[:n]).decode() == "net.wifi"

    def test_other_characters_become_underscores(self):
        buf = _buf("net wifi")
        n = nb_normalize_name_inplace(buf, 0, 8)
        assert bytes(buf[:n]).decode() == "net_wifi"

    def test_duplicate_separators_are_squashed(self):
        buf = _buf("net   wifi")
        n = nb_normalize_name_inplace(buf, 0, 10)
        assert bytes(buf[:n]).decode() == "net_wifi"

    def test_leading_and_trailing_separators_are_stripped(self):
        buf = _buf("  wifi  ", pad_to=8)
        n = nb_normalize_name_inplace(buf, 0, 8)
        assert bytes(buf[:n]).decode() == "wifi"

    def test_digits_are_preserved(self):
        buf = _buf("mod123")
        n = nb_normalize_name_inplace(buf, 0, 6)
        assert bytes(buf[:n]).decode() == "mod123"

    def test_operates_at_an_offset_within_a_larger_buffer(self):
        buf = _buf("XXWiFiYY")
        n = nb_normalize_name_inplace(buf, 2, 4)
        assert bytes(buf[2 : 2 + n]).decode() == "wifi"
        assert bytes(buf[:2]).decode() == "XX"  # untouched prefix


class TestParseFixedWidthName:
    def test_parses_a_simple_name_padded_with_spaces(self):
        msg = "wifi    rest"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=8)
        next_cursor = nb_parse_fixed_width_name(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert next_cursor == 8
        assert out_b.modules[0] != 0

    def test_zero_width_field_returns_start_cursor(self):
        msg = "x"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=0)
        result = nb_parse_fixed_width_name(buf, 0, 1, out_b, 0, tracker, module_config.max_length, table)

        assert result == 0

    def test_all_whitespace_field_returns_negative_one(self):
        msg = "     "
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=5)
        result = nb_parse_fixed_width_name(buf, 0, 5, out_b, 0, tracker, module_config.max_length, table)

        assert result == -1

    def test_a_name_that_exactly_fills_the_name_table_writes_nothing_past_it(self):
        """The bounds check allows a name that ends exactly at the table's end; with boundscheck
        off, a byte written after it lands in whatever memory follows."""
        msg = "wifi"
        backing = np.full(5, 0xAA, dtype=dtypes.BYTE)
        out_b = _out_bundle()
        tracker = _tracker(name_bytes=backing[:4])
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()

        result = nb_parse_fixed_width_name(_buf(msg), 0, 4, out_b, 0, tracker, 4, table)

        assert result == 4
        assert bytes(backing[:4]) == b"wifi"
        assert backing[4] == 0xAA

    def test_tracker_capacity_exhausted_returns_negative_one(self):
        msg = "wifi"
        buf = _buf(msg)
        out_b = _out_bundle()
        tiny_name_bytes = np.zeros(2, dtype=dtypes.BYTE)  # too small to hold "wifi"
        tracker = _tracker(name_bytes=tiny_name_bytes)
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=4)
        result = nb_parse_fixed_width_name(buf, 0, 4, out_b, 0, tracker, module_config.max_length, table)

        assert result == -1


class TestParseModuleTagsStatemachine:
    def _config(self, **overrides):
        defaults = dict(max_length=64, max_depth=4, enable_brackets=True, enable_dot_separator=True)
        defaults.update(overrides)
        return DynamicWidthConfig(**defaults)

    def test_single_bracketed_tag(self):
        msg = "[wifi] rest of message"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config()

        next_cursor = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert out_b.modules[0] != 0
        assert buf[next_cursor : next_cursor + 4].tobytes() == b"rest"

    def test_word_ending_in_colon(self):
        msg = "wifi: connected"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config()

        nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert out_b.modules[0] != 0

    def test_chained_bracketed_tags_are_joined_with_dots(self):
        msg = "[net][wifi] connected"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config()

        nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        mod_id = out_b.modules[0]
        assert mod_id != 0
        start, length = tracker.starts[0], tracker.lengths[0]
        assert bytes(tracker.name_bytes[start : start + length]).decode() == "net.wifi"

    def _parse(self, msg, **overrides):
        buf = _buf(msg)
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        next_cursor = nb_parse_module_tags_statemachine(
            buf, 0, len(msg), _out_bundle(), 0, tracker, self._config(**overrides), table
        )
        name = bytes(tracker.name_bytes[tracker.starts[0] : tracker.starts[0] + tracker.lengths[0]]).decode()
        return name, msg[next_cursor:]

    def test_dot_word_after_bracket_tag_is_a_submodule(self):
        name, rest = self._parse("app: [BMS] .Charging: status: 0, is allowed: 0")
        assert name == "app.bms.charging"
        assert rest == "status: 0, is allowed: 0"

    def test_bracket_tag_after_dot_word_keeps_chaining(self):
        name, rest = self._parse("[BMS] .Charging: [Cell] done")
        assert name == "bms.charging.cell"
        assert rest == "done"

    def test_word_after_bracket_tag_without_dot_is_message(self):
        name, rest = self._parse("app: [BMS] Charging: status: 0")
        assert name == "app.bms"
        assert rest == "Charging: status: 0"

    def test_rejected_dot_candidate_keeps_its_dot_in_the_message(self):
        name, rest = self._parse("[BMS] .5 volts")
        assert name == "bms"
        assert rest == ".5 volts"

    def test_dot_separator_disabled_leaves_dot_word_in_message(self):
        name, rest = self._parse("app: [BMS] .Charging: status: 0", enable_dot_separator=False)
        assert name == "app.bms"
        assert rest == ".Charging: status: 0"

    def test_no_tag_found_returns_negative_one(self):
        msg = "no tags here"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config()

        result = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert result == -1

    def test_unclosed_bracket_returns_negative_one(self):
        msg = "[wifi unclosed"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config()

        result = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert result == -1

    def test_exceeding_max_depth_returns_negative_one(self):
        msg = "[a][b][c] rest"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = self._config(max_depth=2)

        result = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert result == -1

    def test_prefix_removal(self):
        msg = "Elixir.MyApp.Wifi: connected"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        prefix = np.frombuffer(b"Elixir.", dtype=dtypes.BYTE)
        module_config = self._config(prefix_bytes=prefix, prefix_remove=True)

        nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        mod_id = out_b.modules[0]
        assert mod_id != 0
        start, length = tracker.starts[0], tracker.lengths[0]
        assert bytes(tracker.name_bytes[start : start + length]).decode() == "myapp.wifi"

    def test_prefix_match_required_but_missing_returns_negative_one(self):
        msg = "OtherPrefix.Wifi: connected"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        prefix = np.frombuffer(b"Elixir.", dtype=dtypes.BYTE)
        module_config = self._config(prefix_bytes=prefix, prefix_match=True)

        result = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, module_config, table)

        assert result == -1


class TestStatemachineNameTableBounds:
    """nb_parse_module_tags_statemachine writes a new name into tracker.name_bytes from bytes_cursor
    on, checked only against max_length. With max_length above a name's share of the table and many
    new names in one call, it wrote past the end (boundscheck is off). The table here is a view of
    a longer array whose tail must stay untouched."""

    TABLE = 16
    SENTINEL = 0xAB

    def _run(self, msg, cursor):
        backing = np.full(self.TABLE + 64, self.SENTINEL, dtype=dtypes.BYTE)
        tracker = _tracker(name_bytes=backing[: self.TABLE])
        tracker.bytes_cursor[0] = cursor
        buf = _buf(msg)
        out_b = _out_bundle()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        config = DynamicWidthConfig(max_length=64, max_depth=4, enable_brackets=True, enable_dot_separator=True)
        result = nb_parse_module_tags_statemachine(buf, 0, len(msg), out_b, 0, tracker, config, table)
        return result, backing, tracker

    def test_a_bracket_tag_longer_than_the_room_left_is_refused(self):
        result, backing, _ = self._run("[abcdefghijkl] rest", cursor=10)

        assert result == -1
        assert (backing[self.TABLE :] == self.SENTINEL).all()

    def test_a_word_tag_longer_than_the_room_left_is_refused(self):
        result, backing, _ = self._run("abcdefghijkl: rest", cursor=10)

        assert result == -1
        assert (backing[self.TABLE :] == self.SENTINEL).all()

    def test_a_chained_tag_whose_separator_would_not_fit_is_refused(self):
        result, backing, _ = self._run("[ab][cd] rest", cursor=self.TABLE - 4)

        assert result == -1
        assert (backing[self.TABLE :] == self.SENTINEL).all()

    def test_a_tag_that_fits_the_room_left_is_parsed(self):
        result, backing, tracker = self._run("[abc] rest", cursor=10)

        assert result > 0
        assert (backing[self.TABLE :] == self.SENTINEL).all()
        assert bytes(tracker.name_bytes[10:13]) == b"abc"


class TestParseRSyslogTag:
    def test_tag_with_pid(self):
        msg = "sshd[1234]: connection closed"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        next_cursor = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert out_b.modules[0] != 0
        start, length = tracker.starts[0], tracker.lengths[0]
        assert bytes(tracker.name_bytes[start : start + length]).decode() == "sshd"
        assert buf[next_cursor : next_cursor + 10].tobytes() == b"connection"

    def test_tag_without_pid(self):
        msg = "kernel: something happened"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        next_cursor = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert out_b.modules[0] != 0
        start, length = tracker.starts[0], tracker.lengths[0]
        assert bytes(tracker.name_bytes[start : start + length]).decode() == "kernel"
        assert buf[next_cursor : next_cursor + 9].tobytes() == b"something"

    def test_unclosed_bracket_returns_negative_one(self):
        msg = "sshd[1234: connection closed"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        result = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert result == -1

    def test_non_numeric_pid_returns_negative_one(self):
        msg = "sshd[abc]: connection closed"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        result = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert result == -1

    def test_no_colon_terminator_returns_negative_one(self):
        msg = "no colon here"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        result = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert result == -1

    def test_whitespace_before_terminator_returns_negative_one(self):
        msg = "not a tag: rest"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=64)

        result = nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        assert result == -1

    def test_max_length_truncates_tag(self):
        msg = "verylongtagname[42]: rest"
        buf = _buf(msg)
        out_b = _out_bundle()
        tracker = _tracker()
        table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
        module_config = DynamicWidthConfig(max_length=4)

        nb_parse_rsyslog_tag(buf, 0, len(msg), out_b, 0, tracker, module_config.max_length, table)

        start, length = tracker.starts[0], tracker.lengths[0]
        assert bytes(tracker.name_bytes[start : start + length]).decode() == "very"


class TestStatemachineSinglePassNormalization:
    """The state machine normalizes and hashes while scanning. Its stored name and hash must equal
    what the separate nb_normalize_name_inplace + nb_fnv1a_64_fast passes produce."""

    def test_stored_name_and_hash_match_two_pass_result(self):
        import random

        from blinkview.ops.strings import nb_fnv1a_64_fast

        rng = random.Random(7)
        word_chars = "abcXYZ019_-./"
        bracket_chars = word_chars + " :$#"
        accepted = 0

        for _ in range(3000):
            # Chains the parser consumes completely: all-bracket, or all-word joined by dots.
            bracketed = rng.random() < 0.5
            chars = bracket_chars if bracketed else word_chars
            tags = ["".join(rng.choice(chars) for _ in range(rng.randint(1, 8))) for _ in range(rng.randint(1, 3))]
            if bracketed:
                msg = "".join(f"[{t}]" for t in tags)
            else:
                msg = ".".join(f"{t}:" if i == len(tags) - 1 else t for i, t in enumerate(tags))
            msg += " payload"

            tracker = _tracker()
            table = IndexedStringTable(initial_capacity=4, use_hashes=True).bundle()
            module_config = DynamicWidthConfig(
                max_length=64, max_depth=4, enable_brackets=True, enable_dot_separator=True
            )
            result = nb_parse_module_tags_statemachine(
                _buf(msg), 0, len(msg), _out_bundle(), 0, tracker, module_config, table
            )
            if result == -1:
                continue
            accepted += 1

            joined = ".".join(tags)
            raw = _buf(joined)
            n = nb_normalize_name_inplace(raw, 0, len(joined))
            stored = bytes(tracker.name_bytes[: tracker.lengths[0]])
            assert stored == bytes(raw[:n]), msg
            assert tracker.hashes[0] == nb_fnv1a_64_fast(raw, 0, n), msg

        assert accepted > 500
