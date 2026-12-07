# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The module_stream source (io/module_stream.py): one module's lines from a pipeline turned back
into a byte stream for a second parser.

The end-to-end test runs a real Registry: a file_tail source -> a line pipeline that names each
line's module (the stand-in for the logcat pipeline, where the tag is the module) -> module_stream
-> a serial_zephyr_deferred pipeline, and reads the Zephyr rows from central storage."""

import json
import time
from types import SimpleNamespace

import numpy as np
import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.logger import PrintLogger
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.io.batch_feeder import BatchFeeder
from blinkview.io.module_stream import NO_MODULE, ModuleStreamReader
from blinkview.ops.module_stream import nb_decode_hex
from tests.fakes.real_registry import make_real_registry

DEVICE = 0
OTHER_DEVICE = 1


class _Registry:
    """IDRegistry's devices: one device whose modules are `names` (id -> path)."""

    def __init__(self, names):
        lookup = {path: SimpleNamespace(id=i) for i, path in names.items()}
        self.devices = {DEVICE: SimpleNamespace(path_lookup=lookup)}

    def add_module(self, module_id, path):
        self.devices[DEVICE].path_lookup[path] = SimpleNamespace(id=module_id)


def make_reader(names, module, **config):
    reader = ModuleStreamReader()
    reader.logger = PrintLogger("test.module_stream")
    reader.apply_config({"module": module, "sources_": ["pipe"], **config})
    reader.shared = SimpleNamespace(id_registry=_Registry(names), array_pool=NumpyArrayPool(), time_ns=time.time_ns)
    return reader


def parsed_batch(pool, rows, device=DEVICE):
    buffer_bytes = max(1024, sum(len(msg) for *_, msg in rows))
    batch = pool.create(PooledLogBatch, len(rows), buffer_bytes, has_levels=True, has_modules=True, has_devices=True)
    for ts, module_id, msg in rows:
        assert batch.insert(ts, ts + 1, msg, module=module_id, device=device)
    return batch


class TestModuleIdFor:
    def test_finds_the_module_in_the_batchs_device(self):
        reader = make_reader({1: "demo.board", 3: "demo.board.status"}, "demo.board")
        with parsed_batch(NumpyArrayPool(), [(1, 3, b"x")]) as batch:
            assert reader.module_id_for(batch.bundle) == 1

    def test_a_module_no_line_named_yet_is_found_once_registered(self):
        reader = make_reader({2: "other"}, "demo.board")
        with parsed_batch(NumpyArrayPool(), [(1, 2, b"x")]) as batch:
            assert reader.module_id_for(batch.bundle) == NO_MODULE
            reader.shared.id_registry.add_module(7, "demo.board")
            assert reader.module_id_for(batch.bundle) == 7

    def test_a_changed_module_is_looked_up_again(self):
        reader = make_reader({1: "demo.board", 2: "other"}, "demo.board")
        with parsed_batch(NumpyArrayPool(), [(1, 1, b"x")]) as batch:
            assert reader.module_id_for(batch.bundle) == 1
            reader.module = "other"
            assert reader.module_id_for(batch.bundle) == 2

    def test_another_devices_rows_are_looked_up_again(self):
        """A `sources_` re-pointed to another device's pipeline: module ids are per device."""
        reader = make_reader({1: "demo.board"}, "demo.board")
        reader.shared.id_registry.devices[OTHER_DEVICE] = SimpleNamespace(
            path_lookup={"demo.board": SimpleNamespace(id=9)}
        )
        pool = NumpyArrayPool()
        with parsed_batch(pool, [(1, 1, b"x")]) as batch:
            assert reader.module_id_for(batch.bundle) == 1
        with parsed_batch(pool, [(2, 9, b"y")], device=OTHER_DEVICE) as batch:
            assert reader.module_id_for(batch.bundle) == 9

    def test_no_module_set_streams_nothing(self):
        """The empty path is the device's root module, under which unnamed lines land."""
        reader = make_reader({0: "", 1: "demo.board"}, "")
        with parsed_batch(NumpyArrayPool(), [(1, 0, b"x")]) as batch:
            assert reader.module_id_for(batch.bundle) == NO_MODULE

    def test_an_unknown_device(self):
        reader = make_reader({1: "demo.board"}, "demo.board")
        with parsed_batch(NumpyArrayPool(), [(1, 1, b"x")], device=5) as batch:
            assert reader.module_id_for(batch.bundle) == NO_MODULE

    def test_a_batch_without_modules(self):
        reader = make_reader({1: "demo.board"}, "demo.board")
        with NumpyArrayPool().create(PooledLogBatch, 2, 64) as batch:
            batch.insert(1, 1, b"raw")
            assert reader.module_id_for(batch.bundle) == NO_MODULE


class _Collector:
    def __init__(self):
        self.rows = []

    def put(self, batch):
        b = batch.bundle
        for i in range(int(b.size[0])):
            off, ln = int(b.offsets[i]), int(b.lengths[i])
            self.rows.append((int(b.timestamps[i]), int(b.rx_timestamps[i]), b.buffer[off : off + ln].tobytes()))


def stream(reader, batches, expected_rows):
    reader.enabled = True
    out = _Collector()
    reader.subscribe(out)
    reader.start()
    try:
        pool = NumpyArrayPool()
        for rows in batches:
            reader.put(parsed_batch(pool, rows))
        deadline = time.time() + 5
        while len(out.rows) < expected_rows and time.time() < deadline:
            time.sleep(0.01)
    finally:
        reader.stop()
    return out.rows


def test_run_streams_matching_lines_with_their_timestamps():
    reader = make_reader({1: "demo.board", 2: "other", 3: "demo.board.status"}, "demo.board")
    batches = [[(100, 1, b"one"), (200, 2, b"skip"), (250, 3, b"sub"), (300, 1, b"two")], [(400, 1, b"three")]]
    rows = stream(reader, batches, 3)
    assert rows == [(100, 101, b"\none\n"), (300, 301, b"two\n"), (400, 401, b"three\n")]


def test_without_delimiter_messages_pass_unchanged():
    reader = make_reader({1: "demo.board"}, "demo.board", append_delimiter=False)
    rows = stream(reader, [[(1, 1, b"one"), (2, 1, b"two")]], 2)
    assert [r[2] for r in rows] == [b"one", b"two"]


def test_a_custom_delimiter():
    reader = make_reader({1: "demo.board"}, "demo.board", delimiter=0)
    rows = stream(reader, [[(1, 1, b"one"), (2, 1, b"two")]], 2)
    assert [r[2] for r in rows] == [b"\x00one\x00", b"two\x00"]


def test_lines_bigger_than_the_feeders_batch(monkeypatch):
    """The feeder's first batch is sized for 4 KiB; a full one is handed on and a new one sized
    for the next line (BatchFeeder.make_room), so nothing is dropped."""
    room_asked = []
    make_room = BatchFeeder.make_room
    monkeypatch.setattr(BatchFeeder, "make_room", lambda self, n: room_asked.append(n) or make_room(self, n))

    lines = [bytes([65 + i]) * size for i, size in enumerate((3000, 3000, 20000, 10))]
    reader = make_reader({1: "demo.board"}, "demo.board")
    rows = stream(reader, [[(i, 1, line) for i, line in enumerate(lines)]], len(lines))
    assert 20002 in room_asked
    assert [r[2] for r in rows] == [b"\n" + lines[0] + b"\n"] + [line + b"\n" for line in lines[1:]]
    assert [r[0] for r in rows] == [0, 1, 2, 3]


def test_hex_messages_are_decoded():
    reader = make_reader({1: "demo.board", 2: "other"}, "demo.board", input_format="hex", append_delimiter=False)
    rows = stream(reader, [[(1, 1, b"00 0A ff"), (2, 2, b"11"), (3, 1, b"0x10:0X2f,ab")]], 2)
    assert [r[2] for r in rows] == [b"\x00\x0a\xff", b"\x10\x2f\xab"]


def test_a_streamed_batch_reports_its_timestamps():
    """nb_stream_module writes the rows itself; note_appended_rows keeps start_ts/end_ts right
    on a batch without a sequence column."""
    seen = []
    reader = make_reader({1: "demo.board"}, "demo.board")
    reader.subscribe(SimpleNamespace(put=lambda batch: seen.append((batch.start_ts, batch.end_ts))))
    reader.enabled = True
    reader.start()
    try:
        reader.put(parsed_batch(NumpyArrayPool(), [(10, 1, b"a"), (20, 1, b"b")]))
        deadline = time.time() + 5
        while not seen and time.time() < deadline:
            time.sleep(0.01)
    finally:
        reader.stop()
    assert seen == [(10, 20)]


class TestDecodeHex:
    @pytest.mark.parametrize(
        "text, decoded",
        [
            (b"", b""),
            (b"0a1B", b"\x0a\x1b"),
            (b"de ad be ef", b"\xde\xad\xbe\xef"),
            (b"01 2", b"\x01\x02"),  # a lone digit at the end is a byte of its own
            (b"7 1b 2c", b"\x07\x1b\x2c"),  # unpadded %x output
            (b"0 1:a", b"\x00\x01\x0a"),
            (b"0x01 0x02", b"\x01\x02"),
            (b"0x1 0X0", b"\x01\x00"),
            (b"123", b"\x12\x03"),
            (b"ff\r\n", b"\xff"),
        ],
    )
    def test_decodes(self, text, decoded):
        src = np.frombuffer(bytearray(text), dtype=np.uint8)
        dst = np.zeros(len(text) + 1, dtype=np.uint8)
        end = nb_decode_hex(src, 0, len(text), dst, 1)
        assert dst[1:end].tobytes() == decoded


ZEPHYR_LINES = [
    "demo.board: [00:00:40.115,447] <inf> charger: chg: I 5 V 3649 P 20 USB 973",
    "app.ui: not a board line",
    # The app's own status line under the module: no Zephyr line, so passing it on made an error row.
    "demo.board.status: subscribed",
    "demo.board: [00:00:40.155,334] <dbg> events: queue: ScreenTick",
    "demo.board: [00:00:40.175,537] <wrn> watchdog: uptime: 40",
]


def _write_profile(tmp_path, log_file):
    (tmp_path / "test_config.json").write_text(
        json.dumps(
            {
                "version": "0.2",
                "sources": {
                    "src_file": {
                        "enabled": True,
                        "type": "file_tail",
                        "name": "file",
                        "file_path": str(log_file),
                        "from_start": True,
                        "poll_interval": 20,
                        "delay": 20,
                    },
                    "src_board": {
                        "enabled": True,
                        "type": "module_stream",
                        "name": "board_stream",
                        "sources_": ["pipe_app"],
                        "module": "demo.board",
                    },
                },
                "pipelines": {
                    "pipe_app": {
                        "enabled": True,
                        "type": "serial_default",
                        "name": "app",
                        "sources_": ["src_file"],
                        "delay": 20,
                        "frame_parser": {"type": "default", "steps": [{"type": "module_name_normalizer"}]},
                    },
                    "pipe_board": {
                        "enabled": True,
                        "type": "serial_zephyr_deferred",
                        "name": "board",
                        "sources_": ["src_board"],
                        "delay": 20,
                    },
                },
                "plugins": {},
                "reorder": {"enabled": True, "type": "default"},
                "central": {"enabled": True, "type": "default"},
            }
        )
    )


def _rows_for_device(registry, device_id):
    rows = []
    with registry.central.log_pool.get_snapshot() as segments:
        for seg in segments:
            for _ts, msg, _rx_ts, level, module, device, *_rest in seg:
                if device == device_id:
                    rows.append((registry.id_registry.module_from_int(module).name, bytes(msg), level))
    return rows


def test_a_zephyr_pipeline_parses_the_streamed_module(tmp_path):
    log_file = tmp_path / "app.log"
    # The first line only lines up the app pipeline's start resync.
    log_file.write_bytes(("prime\n" + "\n".join(ZEPHYR_LINES) + "\n").encode())
    _write_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "module_stream_e2e", start=True)
    try:
        board = reg.id_registry.get_device("board")
        deadline = time.time() + 15
        rows = []
        while time.time() < deadline:
            rows = _rows_for_device(reg, board.id)
            if len(rows) >= 3:
                break
            time.sleep(0.05)
        else:
            app_rows = _rows_for_device(reg, reg.id_registry.get_device("app").id)
            pytest.fail(f"no board rows: {rows}; app rows: {app_rows}")
    finally:
        reg.stop()

    modules = [r[0] for r in rows]
    messages = [r[1] for r in rows]
    assert modules == ["charger", "events", "watchdog"]  # nothing under 'unknown'
    assert messages[0].startswith(b"chg: I 5 V 3649")
    assert not any(b"not a board line" in m for m in messages)
    assert len({r[2] for r in rows}) == 3  # inf, dbg, wrn
    assert np.all([b"demo.board" not in m for m in messages])
