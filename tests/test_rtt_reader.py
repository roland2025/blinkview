# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import ctypes
import queue
import threading
import time
from types import SimpleNamespace

import pylink
import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.configurable import live_choices
from blinkview.core.logger import PrintLogger
from blinkview.io import rtt
from blinkview.io.rtt import JLinkRTTReader


@pytest.fixture(autouse=True)
def _fresh_reader_jlinks(monkeypatch):
    """open() reuses one JLink per serial number for the life of the process; give each test
    its own, built from that test's monkeypatched pylink.JLink."""
    monkeypatch.setattr(rtt, "_reader_jlinks", {})


def _fast_forward_clock():
    """A shared.time_ns stand-in that jumps straight past _drain_stale_data's 1.5s absolute
    timeout after its first couple of calls, so open()'s real drain call exits after only a
    couple of 10ms sleep() iterations instead of actually waiting out 1.5 real seconds - the
    FakeJLink below reports its RTT buffer as already empty, and open()'s drain step relies
    entirely on the absolute-timeout branch to exit in that case (see
    TestDrainStaleData/the memory note on this)."""
    clock = iter([0, 2_000_000_000])
    return lambda: next(clock, 2_000_000_000)


def make_reader(**config_overrides):
    reader = JLinkRTTReader()
    reader.logger = PrintLogger("test.rtt")
    reader.apply_config(config_overrides)
    return reader


class FakeJLink:
    """Stand-in for pylink.JLink - records every call so tests can assert on the real
    connect/drain/teardown sequence without any actual J-Link hardware attached."""

    def __init__(self, open_raises=None):
        self.calls = []
        self.open_raises = open_raises
        self.connect_raises = None
        # JLINKARM_Close() called on the DLL directly, and pylink's per-probe lock file
        self.dll_closes = 0
        self._dll = SimpleNamespace(JLINKARM_Close=self._dll_close)
        self._lock = None
        self.tif = None
        self.connected_target = None
        self.connected_speed = None
        self.rtt_started = False
        self.rtt_stopped = False
        self.closed = False
        self._opened = True
        self.rtt_read_queue = []
        self.rtt_write_calls = []
        self.reset_calls = []
        self.halt_result = True
        self.restart_result = True

    def exec_command(self, cmd):
        self.calls.append(("exec_command", cmd))

    def _dll_close(self):
        self.dll_closes += 1

    def open(self, serial_no=None):
        self.calls.append(("open", serial_no))
        if self.open_raises:
            # pylink takes the probe's lock file before JLINKARM_OpenEx and keeps it when that fails
            self._lock = self.lock_taken = SimpleNamespace(released=False)
            self._lock.release = lambda lock=self._lock: setattr(lock, "released", True)
            raise self.open_raises

    def set_tif(self, tif):
        self.tif = tif

    def connect(self, target, speed):
        if self.connect_raises:
            raise self.connect_raises
        self.connected_target = target
        self.connected_speed = speed

    def rtt_start(self):
        self.rtt_started = True

    def rtt_stop(self):
        self.rtt_stopped = True

    def rtt_read(self, channel, size):
        if self.rtt_read_queue:
            return self.rtt_read_queue.pop(0)
        return []

    def rtt_write(self, channel, data):
        self.rtt_write_calls.append((channel, data))
        return len(data)

    def close(self):
        self.closed = True

    def opened(self):
        return self._opened

    def reset(self, halt=False):
        self.reset_calls.append(halt)

    def halt(self):
        return self.halt_result

    def restart(self):
        return self.restart_result


@pytest.fixture
def fake_jlink_class(monkeypatch):
    """Monkeypatches pylink.JLink so open() constructs our FakeJLink instead of touching real
    hardware. Yields a mutable holder so tests can configure open_raises before open() runs, and
    inspect the constructed instance afterward."""
    holder = SimpleNamespace(instance=None, open_raises=None)

    def factory():
        holder.instance = FakeJLink(open_raises=holder.open_raises)
        return holder.instance

    monkeypatch.setattr(pylink, "JLink", factory)
    return holder


@pytest.fixture
def probe_held_by_another_thread(monkeypatch):
    """A reader whose _jlink_lock is held by another thread for the whole test, like a reader
    thread inside a J-Link DLL call that does not return."""
    monkeypatch.setattr(rtt, "JLINK_LOCK_TIMEOUT_S", 0.05)
    reader = make_reader()
    reader.jlink = FakeJLink()
    held, release = threading.Event(), threading.Event()

    def hold():
        with reader._jlink_lock:
            held.set()
            release.wait()

    thread = threading.Thread(target=hold, daemon=True)
    thread.start()
    held.wait()
    yield reader
    release.set()
    thread.join()


class TestApplyConfig:
    def test_creates_a_send_child_logger(self):
        reader = make_reader()
        assert reader.logger_send is not None

    def test_does_not_recreate_the_send_logger_on_a_second_apply(self):
        reader = make_reader()
        first = reader.logger_send
        reader.apply_config({})
        assert reader.logger_send is first


class TestReaderJlinkReuse:
    """A JLink dropped after a failed open left the DLL holding its freed OpenEx callbacks,
    and the next JLink() faulted (access violation) on every retry - so a reader never drops
    the JLink it opens its probe with."""

    def test_retries_after_a_failed_open_reuse_the_same_jlink(self, fake_jlink_class):
        reader = make_reader(serial_number="50110259")
        fake_jlink_class.open_raises = pylink.errors.JLinkException("Cannot connect to J-Link")

        assert reader.open() is None
        first = fake_jlink_class.instance
        assert reader.open() is None

        assert fake_jlink_class.instance is first
        assert first.calls.count(("open", 50110259)) == 2

    def test_reconnect_after_cleanup_reuses_the_same_jlink(self, fake_jlink_class):
        reader = make_reader(serial_number="")
        reader.shared = SimpleNamespace(time_ns=_fast_forward_clock())
        reader.jlink = reader.open()
        first = reader.jlink

        reader.cleanup_jlink()
        reader.shared = SimpleNamespace(time_ns=_fast_forward_clock())

        assert reader.open() is first
        assert fake_jlink_class.instance is first

    def test_another_reader_on_the_same_probe_shares_it(self, fake_jlink_class):
        fake_jlink_class.open_raises = pylink.errors.JLinkException("Cannot connect to J-Link")
        make_reader(serial_number="111").open()
        first = fake_jlink_class.instance

        make_reader(serial_number="111").open()

        assert fake_jlink_class.instance is first

    def test_each_probe_gets_its_own_jlink(self, fake_jlink_class):
        fake_jlink_class.open_raises = pylink.errors.JLinkException("Cannot connect to J-Link")
        make_reader(serial_number="111").open()
        first = fake_jlink_class.instance

        make_reader(serial_number="222").open()

        assert fake_jlink_class.instance is not first


class TestOpen:
    def test_happy_path_connects_and_drains_then_returns_the_jlink(self, fake_jlink_class):
        reader = make_reader(serial_number="", interface="swd", target_device="NRF52840_XXAA", speed=4000)
        reader.shared = SimpleNamespace(time_ns=_fast_forward_clock())

        result = reader.open()

        jl = fake_jlink_class.instance
        assert result is jl
        assert ("exec_command", "SuppressGUI = 1") in jl.calls
        assert ("open", None) in jl.calls  # no serial_number configured
        assert jl.connected_target == "NRF52840_XXAA"
        assert jl.connected_speed == 4000
        assert jl.rtt_started is True

    def test_uses_the_configured_serial_number(self, fake_jlink_class):
        reader = make_reader(serial_number="123456", interface="swd")
        reader.shared = SimpleNamespace(time_ns=_fast_forward_clock())

        reader.open()

        assert ("open", 123456) in fake_jlink_class.instance.calls

    def test_jtag_interface_selects_the_jtag_tif(self, fake_jlink_class):
        reader = make_reader(interface="jtag")
        reader.shared = SimpleNamespace(time_ns=_fast_forward_clock())

        reader.open()

        assert fake_jlink_class.instance.tif == pylink.enums.JLinkInterfaces.JTAG

    def test_failed_open_closes_the_half_done_open_in_the_dll(self, fake_jlink_class):
        # pylink's close() does nothing after a failed JLINKARM_OpenEx (its open count is 0)
        fake_jlink_class.open_raises = pylink.errors.JLinkException("Cannot connect to J-Link.")
        reader = make_reader()
        reader.shared = SimpleNamespace(time_ns=lambda: 0)

        result = reader.open()

        jl = fake_jlink_class.instance
        assert result is None
        assert jl.dll_closes == 1

    def test_failed_open_lets_go_of_pylinks_lock_file(self, fake_jlink_class):
        fake_jlink_class.open_raises = pylink.errors.JLinkException("Cannot connect to J-Link.")
        reader = make_reader(serial_number="51024923")
        reader.shared = SimpleNamespace(time_ns=lambda: 0)
        reader.open()

        jl = fake_jlink_class.instance
        assert jl.lock_taken.released is True
        assert jl._lock is None

    def test_failure_after_the_open_closes_through_pylink(self, fake_jlink_class):
        reader = make_reader()
        reader.shared = SimpleNamespace(time_ns=lambda: 0)
        jl = rtt._reader_jlink(reader.serial_number)
        jl.connect_raises = pylink.errors.JLinkException("Could not connect to the target.")

        result = reader.open()

        assert result is None
        assert jl.closed is True
        assert jl.dll_closes == 0


class TestCleanupJlink:
    def test_noop_when_no_jlink(self):
        reader = make_reader()
        reader.jlink = None
        reader.cleanup_jlink()  # must not raise
        assert reader.jlink is None

    def test_stops_rtt_and_closes_then_clears_the_reference(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        reader.cleanup_jlink()

        assert jl.rtt_stopped is True
        assert jl.closed is True
        assert reader.jlink is None

    def test_swallows_exceptions_from_rtt_stop_and_still_closes(self):
        reader = make_reader()

        class BadStop(FakeJLink):
            def rtt_stop(self):
                raise RuntimeError("already gone")

        jl = BadStop()
        reader.jlink = jl

        reader.cleanup_jlink()  # must not raise

        assert jl.closed is True
        assert reader.jlink is None

    def test_swallows_exceptions_from_close(self):
        reader = make_reader()

        class BadClose(FakeJLink):
            def close(self):
                raise RuntimeError("already closed")

        jl = BadClose()
        reader.jlink = jl

        reader.cleanup_jlink()  # must not raise
        assert reader.jlink is None


class TestDrainStaleData:
    def test_stops_once_the_buffer_goes_dry(self):
        reader = make_reader(target_rtt_buffer_size=8192)
        reader.shared = SimpleNamespace(time_ns=lambda: 0)
        jl = FakeJLink()
        jl.rtt_read_queue = [b"abc", b"def", []]

        reader._drain_stale_data(jl)  # returns once rtt_read yields nothing after seeing data

    def test_stops_once_the_configured_horizon_is_reached(self):
        reader = make_reader(target_rtt_buffer_size=4)
        reader.shared = SimpleNamespace(time_ns=lambda: 0)
        jl = FakeJLink()
        # Each chunk is 3 bytes; horizon of 4 is reached after the second chunk (6 >= 4), well
        # before the queue would otherwise run dry.
        jl.rtt_read_queue = [b"abc", b"def", b"ghi", b"jkl"]

        reader._drain_stale_data(jl)

        assert len(jl.rtt_read_queue) > 0  # stopped early, didn't drain the whole queue

    def test_stops_after_the_absolute_timeout_even_if_data_keeps_arriving(self):
        reader = make_reader()
        # Simulate time jumping straight past the 1.5s absolute timeout on the very first check.
        clock = iter([0, 2_000_000_000, 2_000_000_000])
        reader.shared = SimpleNamespace(time_ns=lambda: next(clock, 2_000_000_000))
        jl = FakeJLink()
        jl.rtt_read_queue = [b"abc"] * 1000  # would never run dry on its own

        reader._drain_stale_data(jl)  # must return promptly rather than looping forever


class TestSendData:
    def test_returns_zero_without_an_active_jlink(self):
        reader = make_reader()
        reader.jlink = None
        assert reader.send_data("hello") == 0

    def test_returns_zero_when_jlink_is_not_opened(self):
        reader = make_reader()
        jl = FakeJLink()
        jl._opened = False
        reader.jlink = jl
        assert reader.send_data("hello") == 0

    def test_writes_encoded_bytes_and_returns_the_written_count(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        written = reader.send_data("hello", channel=2)

        assert written == len(b"hello")
        assert jl.rtt_write_calls == [(2, b"hello")]

    def test_write_failure_is_caught_and_returns_zero(self):
        reader = make_reader()

        class BadWrite(FakeJLink):
            def rtt_write(self, channel, data):
                raise RuntimeError("link down")

        jl = BadWrite()
        reader.jlink = jl

        assert reader.send_data("hello") == 0

    def test_gives_up_when_the_reader_thread_never_lets_go_of_the_probe(self, probe_held_by_another_thread):
        reader = probe_held_by_another_thread

        assert reader.send_data("hello") == 0  # must return instead of waiting forever

        assert reader.jlink.rtt_write_calls == []


class TestSendCommand:
    def test_dropped_when_the_reader_thread_never_lets_go_of_the_probe(self, probe_held_by_another_thread):
        reader = probe_held_by_another_thread

        reader.send_command("reset")  # must return instead of waiting forever

        assert reader.jlink.reset_calls == []

    def test_dropped_without_an_active_jlink(self):
        reader = make_reader()
        reader.jlink = None
        reader.send_command("halt")  # must not raise

    def test_rtt_restart_closes_the_probe_so_the_reader_reconnects(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        reader.send_command("rtt_restart")

        assert jl.rtt_stopped is True
        assert jl.closed is True
        assert reader.jlink is None

    def test_rtt_restart_dropped_when_the_probe_stays_busy(self, probe_held_by_another_thread):
        reader = probe_held_by_another_thread

        reader.send_command("rtt_restart")

        assert reader.jlink.closed is False

    def test_reset_calls_jlink_reset_with_halt_false(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        reader.send_command("reset")

        assert jl.reset_calls == [False]

    def test_reset_failure_is_caught(self):
        reader = make_reader()

        class BadReset(FakeJLink):
            def reset(self, halt=False):
                raise RuntimeError("nope")

        jl = BadReset()
        reader.jlink = jl

        reader.send_command("reset")  # must not raise

    def test_halt_success_and_failure_do_not_raise(self):
        reader = make_reader()
        jl = FakeJLink()
        jl.halt_result = False
        reader.jlink = jl

        reader.send_command("halt")  # must not raise regardless of result

    def test_restart_success_and_failure_do_not_raise(self):
        reader = make_reader()
        jl = FakeJLink()
        jl.restart_result = False
        reader.jlink = jl

        reader.send_command("restart")  # must not raise regardless of result

    def test_unknown_command_falls_back_to_raw_send_data(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        reader.send_command("some raw string")

        assert jl.rtt_write_calls == [(0, b"some raw string")]


class TestGetCommands:
    def test_returns_the_expected_static_command_list(self):
        reader = make_reader()
        commands = reader.get_commands()
        tokens = [token for token, _label in commands]
        assert tokens == ["reset", "halt", "restart", "rtt_restart"]


class TestGetConfigSchema:
    @pytest.fixture(autouse=True)
    def _fresh_enumerator(self, monkeypatch):
        # The enumerator JLink and the last list are kept for the life of the process; drop
        # them so each test constructs one from its own monkeypatched pylink.JLink.
        monkeypatch.setattr("blinkview.io.rtt._enumerator_jlink", None)
        monkeypatch.setattr("blinkview.io.rtt._last_jlink_serials", None)

    @staticmethod
    def _probes(monkeypatch, *serials):
        """pylink.JLink listing `serials`; returns the list of listings made."""
        listings = []

        class FakeJLinkForSchema:
            def connected_emulators(self):
                listings.append(serials)
                return [SimpleNamespace(SerialNumber=sn) for sn in serials]

        monkeypatch.setattr(pylink, "JLink", FakeJLinkForSchema)
        return listings

    def test_reuses_one_jlink_instance_across_schema_fetches(self, monkeypatch):
        created = []

        class CountingJLink:
            def __init__(self):
                created.append(self)

            def connected_emulators(self):
                return []

        monkeypatch.setattr(pylink, "JLink", CountingJLink)

        with live_choices():
            JLinkRTTReader.get_config_schema()
            JLinkRTTReader.get_config_schema()

        assert len(created) == 1

    def test_the_editors_fetch_lists_the_attached_probes(self, monkeypatch):
        self._probes(monkeypatch, 111, 222)

        with live_choices():
            schema = JLinkRTTReader.get_config_schema()

        sn_prop = schema["properties"]["serial_number"]
        assert sn_prop["enum"] == ["", "111", "222"]
        assert sn_prop["_allow_custom"] is True

    def test_other_schema_builds_do_not_call_the_dll(self, monkeypatch):
        # checking a config change, the schema pushed after one, a new reader's defaults
        listings = self._probes(monkeypatch, 111)

        schema = JLinkRTTReader.get_config_schema()
        make_reader()

        assert listings == []
        assert "enum" not in schema["properties"]["serial_number"]

    def test_other_schema_builds_reuse_the_last_list(self, monkeypatch):
        listings = self._probes(monkeypatch, 111)
        with live_choices():
            JLinkRTTReader.get_config_schema()

        schema = JLinkRTTReader.get_config_schema()

        assert len(listings) == 1
        assert schema["properties"]["serial_number"]["enum"] == ["", "111"]

    def test_no_probes_attached_replaces_the_last_list(self, monkeypatch):
        monkeypatch.setattr("blinkview.io.rtt._last_jlink_serials", ["111"])
        self._probes(monkeypatch)

        with live_choices():
            schema = JLinkRTTReader.get_config_schema()

        assert schema["properties"]["serial_number"]["enum"] == [""]

    def test_gives_up_on_a_busy_dll_and_keeps_the_last_list(self, monkeypatch):
        # a reader opening its probe holds the DLL; the editor must not wait for it
        monkeypatch.setattr(rtt, "JLINK_LOCK_TIMEOUT_S", 0.05)
        monkeypatch.setattr("blinkview.io.rtt._last_jlink_serials", ["111"])
        listings = self._probes(monkeypatch, 222)
        held, release = threading.Event(), threading.Event()

        def hold():
            with rtt._dll_lock:
                held.set()
                release.wait()

        thread = threading.Thread(target=hold, daemon=True)
        thread.start()
        held.wait()
        try:
            with live_choices():
                schema = JLinkRTTReader.get_config_schema()
        finally:
            release.set()
            thread.join()

        assert listings == []
        assert schema["properties"]["serial_number"]["enum"] == ["", "111"]

    def test_gracefully_falls_back_when_pylink_raises(self, monkeypatch):
        class BrokenJLink:
            def __init__(self):
                raise RuntimeError("no DLL found")

        monkeypatch.setattr(pylink, "JLink", BrokenJLink)

        with live_choices():
            schema = JLinkRTTReader.get_config_schema()  # must not raise

        assert "enum" not in schema["properties"]["serial_number"]


class TestStallHooks:
    def test_reconnect_closes_the_probe(self):
        reader = make_reader()
        jl = FakeJLink()
        reader.jlink = jl

        assert reader.reconnect() is True

        assert jl.closed is True
        assert reader.jlink is None

    def test_reconnect_gives_up_when_the_probe_stays_busy(self, probe_held_by_another_thread):
        reader = probe_held_by_another_thread

        assert reader.reconnect() is False

        assert reader.jlink.closed is False

    def test_describe_stall_reports_rtt_status_and_target_state(self):
        reader = make_reader()

        class StatusJLink(FakeJLink):
            def rtt_get_status(self):
                return SimpleNamespace(
                    IsRunning=1, NumUpBuffers=3, NumBytesTransferred=10, NumBytesRead=10, HostOverflowCount=0
                )

            def halted(self):
                return False

        reader.jlink = StatusJLink()

        assert reader.describe_stall() == (
            "RTT running=1 up_buffers=3 bytes_transferred=10 bytes_read=10 host_overflows=0; target running"
        )

    def test_describe_stall_reports_failures_as_text(self):
        reader = make_reader()

        class BrokenJLink(FakeJLink):
            def rtt_get_status(self):
                raise pylink.errors.JLinkRTTException(-1)

            def halted(self):
                raise pylink.errors.JLinkException("Could not find core")

        reader.jlink = BrokenJLink()

        text = reader.describe_stall()

        assert text.startswith("RTT status failed:")
        assert "; target not reachable: Could not find core" in text

    def test_describe_stall_without_a_session(self):
        reader = make_reader()
        reader.jlink = None
        assert reader.describe_stall() == "no open J-Link session"

    def test_describe_stall_reports_a_busy_probe(self, probe_held_by_another_thread):
        assert probe_held_by_another_thread.describe_stall() == "J-Link busy (a DLL call has not returned)"

    def test_stall_defaults(self):
        reader = make_reader()
        assert (reader.stall_warn_s, reader.stall_reconnect_s) == (30, 60)

    def test_connected_only_with_an_open_session(self):
        reader = make_reader()
        reader.jlink = None
        assert reader.is_connected is False
        reader.jlink = FakeJLink()
        assert reader.is_connected is True


class TestReconnectWithTheReaderLoop:
    def test_the_loop_opens_the_probe_again_after_reconnect(self):
        """The real run() loop, with a DLL whose reads return 0 bytes (a stalled RTT): reconnect()
        from another thread closes the probe, and the loop opens a new session."""
        reader = make_reader()

        class FakeBatch:
            start_ts = 0

            def __len__(self):
                return 0

            def release(self):
                pass

        reader.shared = SimpleNamespace(time_ns=lambda: 0, array_pool=SimpleNamespace(create=lambda *args: FakeBatch()))

        opened = []
        opened_once, opened_twice = threading.Event(), threading.Event()

        def fake_open():
            jl = FakeJLink()
            jl._dll = SimpleNamespace(
                JLINK_RTTERMINAL_Read=lambda channel, buf, size: 0,
                JLINKARM_IsOpen=lambda: 1,
                JLINKARM_EMU_IsConnected=lambda: 1,
            )
            opened.append(jl)
            (opened_once if len(opened) == 1 else opened_twice).set()
            return jl

        reader.open = fake_open
        thread = threading.Thread(target=reader.run, daemon=True)
        thread.start()
        try:
            assert opened_once.wait(2.0)
            ready_after_first_open = reader._ready_ns

            assert reader.reconnect() is True

            assert opened_twice.wait(2.0)
            assert opened[0].closed is True
            assert reader.jlink is opened[1]
            assert reader._ready_ns > ready_after_first_open
        finally:
            reader._stop_event.set()
            thread.join(2.0)
        assert not thread.is_alive()


class TestRunIngestsData:
    def test_bytes_read_from_the_probe_are_distributed_by_the_timed_flush(self):
        """The real run() loop with a DLL that returns two chunks and then 0 bytes: both chunks
        reach the subscriber while the reader is still running, so it was the timed flush, not
        the final flush in stop's finally block, that sent them."""
        reader = make_reader(delay=20)
        reader.shared = SimpleNamespace(time_ns=time.time_ns, array_pool=NumpyArrayPool())

        received = queue.Queue()

        class Subscriber:
            def put(self, batch):
                for _ts, msg, *_rest in batch:
                    received.put(bytes(msg))

        reader.subscribe(Subscriber())

        payloads = [b"first chunk\n", b"second chunk\n"]

        def fake_read(channel, buf, size):
            if not payloads:
                return 0
            data = payloads.pop(0)
            ctypes.memmove(buf, data, len(data))
            return len(data)

        def fake_open():
            jl = FakeJLink()
            jl._dll = SimpleNamespace(
                JLINK_RTTERMINAL_Read=fake_read,
                JLINKARM_IsOpen=lambda: 1,
                JLINKARM_EMU_IsConnected=lambda: 1,
            )
            return jl

        reader.open = fake_open
        thread = threading.Thread(target=reader.run, daemon=True)
        thread.start()
        try:
            got = [received.get(timeout=2.0), received.get(timeout=2.0)]
            assert got == [b"first chunk\n", b"second chunk\n"]
            assert thread.is_alive()
        finally:
            reader._stop_event.set()
            thread.join(2.0)
        assert not thread.is_alive()
        assert received.empty()


class TestRunFlushesOnDisconnect:
    """The bytes read just before the session goes away are handed on while the reader is still
    running and the probe does not come back, not held until it reopens or stop(). delay is 60 s,
    so the timed flush cannot be what sends them."""

    LINE = b"last line before the target reset\n"

    def start_reader(self):
        """A live reader whose open() hands out one session, then fails, as for a probe that does
        not come back. Returns the reader, its thread, the received queue and an Event set once
        the session's single chunk has been read."""
        reader = make_reader(delay=60_000)
        reader.shared = SimpleNamespace(time_ns=time.time_ns, array_pool=NumpyArrayPool())

        received = queue.Queue()

        class Subscriber:
            def put(self, batch):
                for _ts, msg, *_rest in batch:
                    received.put(bytes(msg))

        reader.subscribe(Subscriber())

        line = self.LINE
        chunk_read = threading.Event()
        session = SimpleNamespace(connected=True)

        def fake_read(channel, buf, size):
            if chunk_read.is_set():
                return 0
            ctypes.memmove(buf, line, len(line))
            chunk_read.set()
            return len(line)

        def fake_open():
            if getattr(fake_open, "used", False):
                return None
            fake_open.used = True
            jl = FakeJLink()
            jl._dll = SimpleNamespace(
                JLINK_RTTERMINAL_Read=fake_read,
                JLINKARM_IsOpen=lambda: 1,
                JLINKARM_EMU_IsConnected=lambda: int(session.connected),
            )
            return jl

        reader.open = fake_open
        thread = threading.Thread(target=reader.run, daemon=True)
        thread.start()
        return reader, thread, received, chunk_read, session

    def stop(self, reader, thread):
        reader._stop_event.set()
        thread.join(3.0)
        assert not thread.is_alive()

    def test_read_error_hands_on_the_last_lines(self):
        reader, thread, received, chunk_read, session = self.start_reader()
        try:
            assert chunk_read.wait(2.0)
            # The probe loses the target (power loss, reset): run() raises "connection lost".
            session.connected = False

            assert received.get(timeout=3.0) == self.LINE
            assert thread.is_alive()
        finally:
            self.stop(reader, thread)

    def test_reconnect_from_another_thread_hands_on_the_last_lines(self):
        reader, thread, received, chunk_read, _session = self.start_reader()
        try:
            assert chunk_read.wait(2.0)
            # What the rtt_restart command does: close the probe for the loop to open again.
            assert reader.reconnect() is True

            assert received.get(timeout=3.0) == self.LINE
            assert thread.is_alive()
        finally:
            self.stop(reader, thread)
