# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import queue
import time
import uuid
from types import SimpleNamespace

import can
import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.logger import PrintLogger
from blinkview.io.can_bus import CanLogBatch, CANReader


def make_reader(**config_overrides):
    reader = CANReader()
    reader.logger = PrintLogger("test.can_bus")
    reader.apply_config(config_overrides)
    return reader


class QueueParser:
    """Minimal stand-in for a real downstream parser - the object BaseDaemon.distribute() calls
    .put(batch) on. Collects each row's raw bytes and CAN-specific ext columns."""

    def __init__(self):
        self.queue: "queue.Queue[tuple]" = queue.Queue()

    def put(self, batch):
        with batch:
            for _ts, msg, *rest in batch:
                # Row shape after consuming (ts, msg): rx_ts, level, module, device, seq,
                # ext_u32_1, ext_u32_2, ext_u64_1, pid, tid - arb_id/flags land in
                # ext_u32_1/ext_u32_2, i.e. rest[5]/rest[6].
                ext_u32_1 = rest[5]
                ext_u32_2 = rest[6]
                self.queue.put((bytes(msg), ext_u32_1, ext_u32_2))


@pytest.fixture
def virtual_channel():
    # Unique per-test channel name so the python-can in-process virtual-bus registry doesn't
    # leak messages between tests running in the same process.
    return f"test_ch_{uuid.uuid4().hex}"


def _drain_one(q: "queue.Queue", timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            return q.get(timeout=max(0.0, deadline - time.time()))
        except queue.Empty:
            continue
    return None


class TestDefaults:
    def test_default_config_values(self, virtual_channel):
        reader = make_reader(interface="virtual", channel=virtual_channel)
        assert reader.bitrate == 250000
        assert reader.delay == 50
        assert reader.log_rx_tx is False


class TestCanLogBatchStartTsTracksRealInserts:
    """Regression test for a real bug: CanLogBatch.insert_can() used to push rows via its own
    Numba kernel (nb_can_push) rather than PooledLogBatch.insert()/insert_any()/insert_view() -
    the only three methods PooledLogBatch's first/last seq+ts cache (added for
    plans/fetch-telemetry-window-cold-segment-perf.md) was originally wired into. Without this
    fix, batch.start_ts stayed stuck at its "empty" sentinel (max int64) forever after a real
    insert_can() call, which silently broke can_bus.py's time-based flush check
    (`now - batch.start_ts >= delay_ns` never fires when start_ts is astronomically large) -
    caught by test_can_bus_reader.py's real loopback tests timing out with zero messages
    delivered, since small test batches never fill up enough to hit the size-based flush instead.
    """

    def test_start_ts_reflects_the_first_inserted_message_not_the_empty_sentinel(self):
        pool = NumpyArrayPool()
        batch = pool.create(CanLogBatch, req_capacity=4, buffer_bytes=64)

        assert batch.start_ts == 9223372036854775807  # empty sentinel before any insert

        msg = can.Message(arbitration_id=0x123, data=[1, 2, 3], is_extended_id=False, timestamp=0.0)
        assert batch.insert_can(msg, offset_ns=1_000_000_000) is True

        assert batch.start_ts == 1_000_000_000

        batch.release()


FLAG_ATTRS = (
    ("is_extended_id", 0x01),
    ("is_remote_frame", 0x02),
    ("is_error_frame", 0x04),
    ("is_fd", 0x08),
    ("is_rx", 0x10),
    ("bitrate_switch", 0x20),
    ("error_state_indicator", 0x40),
)


def _row(batch, idx):
    b = batch.bundle
    off, n = int(b.offsets[idx]), int(b.lengths[idx])
    return (
        int(b.timestamps[idx]),
        int(b.rx_timestamps[idx]),
        int(b.ext_u32_1[idx]),
        int(b.ext_u32_2[idx]),
        bytes(b.buffer[off : off + n]),
    )


class TestInsertCan:
    """plans/bundle-push-fast-path.md stage 4: insert_can() packs the flags and projects the
    timestamp in Python and writes through PooledLogBatch._push, instead of calling nb_can_push.
    Before deleting the kernel, the Python arithmetic was checked against it on 40,009 timestamps
    (random, negative, ns rounding edges) and all 128 flag combinations with no mismatch; the
    literal values below are what both produce."""

    @pytest.fixture
    def batch(self):
        batch = NumpyArrayPool().create(CanLogBatch, req_capacity=256, buffer_bytes=8192)
        yield batch
        batch.release()

    def test_every_flag_combination_packs_to_its_bits(self, batch):
        for combo in range(128):
            kwargs = {attr: bool(combo & bit) for attr, bit in FLAG_ATTRS}
            msg = can.Message(arbitration_id=0x100, data=b"", timestamp=0.0, **kwargs)
            # python-can forces is_fd when brs/esi is set; pack what the Message actually holds.
            expected = sum(bit for attr, bit in FLAG_ATTRS if getattr(msg, attr))
            assert batch.insert_can(msg, offset_ns=0)
            assert _row(batch, combo)[3] == expected, kwargs

    @pytest.mark.parametrize(
        "raw_ts, projected_ns",
        [
            (0.5, 500_000_000),
            (-0.25, -250_000_000),
            (1e-9, 1),
            (0.999999999, 999_999_999),
            (1.0000000005, 1_000_000_000),
            (1760000000.123456, 1_760_000_000_123_456_000),
        ],
    )
    def test_timestamp_projection_truncates_like_the_old_kernel(self, batch, raw_ts, projected_ns):
        msg = can.Message(arbitration_id=0x1, data=b"\x01", timestamp=raw_ts)
        assert batch.insert_can(msg, offset_ns=1_000)
        ts, rx_ts, *_ = _row(batch, 0)
        assert ts == rx_ts == 1_000 + projected_ns
        assert batch.start_ts == batch.end_ts == ts

    def test_writes_id_and_payload_including_empty_and_fd_frames(self, batch):
        frames = [
            can.Message(arbitration_id=0x1ABCDEF, data=b"\x01\x02\x03", is_extended_id=True),
            can.Message(arbitration_id=0x7FF, is_remote_frame=True, dlc=4, is_extended_id=False),
            can.Message(arbitration_id=0x123, data=bytes(range(64)), is_fd=True, is_extended_id=False),
        ]
        for msg in frames:
            assert batch.insert_can(msg, offset_ns=0)

        assert [_row(batch, i)[2] for i in range(3)] == [0x1ABCDEF, 0x7FF, 0x123]
        assert [_row(batch, i)[4] for i in range(3)] == [b"\x01\x02\x03", b"", bytes(range(64))]
        assert batch.msg_cursor == 3 + 64

    def test_refuses_when_full_or_released(self):
        batch = NumpyArrayPool().create(CanLogBatch, req_capacity=1, buffer_bytes=64)
        msg = can.Message(arbitration_id=0x1, data=b"\x01")
        for _ in range(batch.capacity):
            assert batch.insert_can(msg, offset_ns=0)
        assert batch.insert_can(msg, offset_ns=0) is False
        assert batch.size == batch.capacity

        batch.release()
        assert batch.insert_can(msg, offset_ns=0) is False


class TestRealLoopbackIngestion:
    """Runs CANReader.run() for real against python-can's in-process 'virtual' interface - no
    OS-level vcan/socketcan setup needed, so this works cross-platform including on Windows."""

    def test_receives_a_real_can_message_end_to_end(self, virtual_channel):
        reader = make_reader(interface="virtual", channel=virtual_channel, delay=20)
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)

        subscriber = QueueParser()
        reader.subscribe(subscriber)

        reader.start()
        try:
            # Give the reader's bus.recv() loop a moment to actually open the bus before we
            # inject a message from a second peer on the same virtual channel.
            time.sleep(0.2)

            peer = can.Bus(interface="virtual", channel=virtual_channel, receive_own_messages=False)
            try:
                peer.send(can.Message(arbitration_id=0x123, data=[1, 2, 3, 4], is_extended_id=False))
            finally:
                peer.shutdown()

            received = _drain_one(subscriber.queue, timeout=5.0)
        finally:
            reader.stop()

        assert received is not None
        data, arb_id, flags = received
        assert data == bytes([1, 2, 3, 4])
        assert arb_id == 0x123
        assert flags & 0x10  # Bit 4: Rx flag set

    def test_extended_id_flag_is_captured(self, virtual_channel):
        reader = make_reader(interface="virtual", channel=virtual_channel, delay=20)
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)

        subscriber = QueueParser()
        reader.subscribe(subscriber)

        reader.start()
        try:
            time.sleep(0.2)

            peer = can.Bus(interface="virtual", channel=virtual_channel, receive_own_messages=False)
            try:
                peer.send(can.Message(arbitration_id=0xABCDE, data=[9], is_extended_id=True))
            finally:
                peer.shutdown()

            received = _drain_one(subscriber.queue, timeout=5.0)
        finally:
            reader.stop()

        assert received is not None
        data, arb_id, flags = received
        assert arb_id == 0xABCDE
        assert flags & 0x01  # Bit 0: Extended ID flag set

    def test_multiple_messages_are_batched_and_all_delivered(self, virtual_channel):
        reader = make_reader(interface="virtual", channel=virtual_channel, delay=20)
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)

        subscriber = QueueParser()
        reader.subscribe(subscriber)

        reader.start()
        try:
            time.sleep(0.2)

            peer = can.Bus(interface="virtual", channel=virtual_channel, receive_own_messages=False)
            try:
                for i in range(5):
                    peer.send(can.Message(arbitration_id=0x100 + i, data=[i], is_extended_id=False))
            finally:
                peer.shutdown()

            received_ids = set()
            deadline = time.time() + 5.0
            while len(received_ids) < 5 and time.time() < deadline:
                item = _drain_one(subscriber.queue, timeout=max(0.1, deadline - time.time()))
                if item is None:
                    break
                _data, arb_id, _flags = item
                received_ids.add(arb_id)
        finally:
            reader.stop()

        assert received_ids == {0x100, 0x101, 0x102, 0x103, 0x104}


class TestRunStopsDuringRetryWait:
    def test_stop_interrupts_the_wait_after_a_failed_open(self, monkeypatch):
        def no_adapter(**kwargs):
            raise can.CanError("no adapter")

        monkeypatch.setattr(can, "Bus", no_adapter)  # run() waits 1 s between tries
        reader = make_reader(interface="virtual", channel="unused")
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)
        reader.start()
        thread = reader._thread
        time.sleep(0.3)

        t0 = time.perf_counter()
        reader.stop()
        elapsed = time.perf_counter() - t0

        assert not thread.is_alive()
        assert elapsed < 0.5


class TestRunFlushesOnBusError:
    """The frames received just before the bus fails are handed on while the reader is still
    running and the adapter does not come back, not held until the bus reopens or stop(). delay
    is 60 s, so the timed flush cannot be what sends them."""

    @pytest.mark.parametrize("error", [can.CanError("adapter gone"), OSError("adapter gone")])
    def test_bus_error_hands_on_the_last_frames(self, monkeypatch, error):
        class GoneAfterOneFrameBus:
            """Delivers one frame, then fails; can.Bus() then fails too, as for an unplugged adapter."""

            def __init__(self):
                self.recvs = 0

            def recv(self, timeout=None):
                self.recvs += 1
                if self.recvs == 1:
                    # Stamped on the uptime clock, as an adapter does
                    return can.Message(arbitration_id=0x321, data=[7, 7], timestamp=time.monotonic())
                raise error

            def shutdown(self):
                pass

        buses = iter([GoneAfterOneFrameBus()])

        def fake_bus(**kwargs):
            bus = next(buses, None)
            if bus is None:
                raise can.CanError("no adapter")
            return bus

        monkeypatch.setattr(can, "Bus", fake_bus)

        reader = make_reader(interface="virtual", channel="unused", delay=60_000)
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)
        subscriber = QueueParser()
        reader.subscribe(subscriber)

        reader.start()
        thread = reader._thread
        try:
            received = _drain_one(subscriber.queue, timeout=3.0)
            assert thread.is_alive()
        finally:
            reader.stop()

        assert received is not None
        data, arb_id, _flags = received
        assert data == bytes([7, 7])
        assert arb_id == 0x321


class BatchSizes:
    """Records each batch's row count and whether stop() had been asked for when it arrived."""

    def __init__(self, reader):
        self.reader = reader
        self.sizes = []
        self.after_stop = []

    def put(self, batch):
        with batch:
            self.sizes.append(len(batch))
            self.after_stop.append(self.reader._stop_event.is_set())


class TestFlushWindowIgnoresAdapterClock:
    """Rows carry the adapter's timestamps, but the flush window runs on the host clock. When it
    ran from batch.start_ts, an adapter clock 0.2 s behind the host's (more than delay) made every
    frame its own batch."""

    LAG_S = 0.2

    def _run(self, monkeypatch, frames, idle_recvs=0, delay=50):
        lag_s = self.LAG_S
        reader = make_reader(interface="virtual", channel="unused", delay=delay)
        recvs = {"n": 0}

        class LaggingBus:
            def __init__(self, **kwargs):
                pass

            def recv(self, timeout=None):
                recvs["n"] += 1
                if recvs["n"] <= frames:
                    # Epoch-style stamps, so the reader's offset is 0 and the lag stays as is
                    return can.Message(arbitration_id=0x123, data=bytes(8), timestamp=time.time() - lag_s)
                if recvs["n"] > frames + idle_recvs:
                    reader._stop_event.set()
                    return None
                time.sleep(timeout or 0.0)
                return None

            def shutdown(self):
                pass

        monkeypatch.setattr(can, "Bus", LaggingBus)
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns)
        sizes = BatchSizes(reader)
        reader.subscribe(sizes)
        reader.run()
        return sizes

    def test_back_to_back_frames_share_batches(self, monkeypatch):
        sizes = self._run(monkeypatch, frames=2000).sizes

        assert sum(sizes) == 2000
        assert len(sizes) < 20

    def test_timed_flush_still_sends_a_lone_frame_before_stop(self, monkeypatch):
        # The idle recvs sleep their timeouts, well past delay, before stop() is asked for
        got = self._run(monkeypatch, frames=1, idle_recvs=5, delay=50)

        assert got.sizes == [1]
        assert got.after_stop == [False]
