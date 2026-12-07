# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import socket
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.logger import PrintLogger
from blinkview.io.uart import UARTReader


class FakeTasks:
    """Duck-typed stand-in for TaskManager's run_periodic/stop_periodic, avoiding the real
    TaskManager's background scheduler thread."""

    def __init__(self):
        self.started = []
        self.stopped = []

    def run_periodic(self, interval, func, *args, **kwargs):
        self.started.append((interval, func))
        return "task-id"

    def stop_periodic(self, task_id):
        self.stopped.append(task_id)


class FakeSerial:
    def __init__(self, is_open=True):
        self.is_open = is_open
        self.dtr = None
        self.rts = None
        self.written = []

    def write(self, data):
        self.written.append(data)

    def close(self):
        self.is_open = False


class BrokenDtrSerial:
    """Raises when dtr is set - exercises reset_device()'s exception handling path."""

    def __init__(self):
        self.is_open = True
        self.rts = None

    @property
    def dtr(self):
        return getattr(self, "_dtr", None)

    @dtr.setter
    def dtr(self, value):
        raise OSError("hardware gone")


def make_reader(now_ns=1_000_000_000, **config_overrides):
    reader = UARTReader()
    reader.logger = PrintLogger("test.uart")
    reader.shared = SimpleNamespace(tasks=FakeTasks(), time_ns=lambda: now_ns)
    reader.apply_config(config_overrides)
    return reader


class TestDefaults:
    def test_default_config_values(self):
        reader = make_reader()
        assert reader.url == ""
        assert reader.baudrate == 115200
        assert reader.delay == 100
        assert reader.suppress_auto_reset is False
        assert reader.serial_exclusive is True
        assert reader.allow_borrow is False
        assert reader.borrow_name == ""
        assert reader.borrow_timeout_s == 120
        assert reader.reset_after_return is False

    def test_apply_config_wires_up_logger_send(self):
        reader = make_reader()
        assert reader.logger_send is not None


class TestSendData:
    def test_writes_encoded_bytes_when_open(self):
        reader = make_reader()
        reader.serial = FakeSerial(is_open=True)
        reader.send_data("hello")
        assert reader.serial.written == [b"hello"]

    def test_noop_when_serial_is_none(self):
        reader = make_reader()
        reader.serial = None
        reader.send_data("hello")  # must not raise

    def test_noop_when_serial_is_closed(self):
        reader = make_reader()
        reader.serial = FakeSerial(is_open=False)
        reader.send_data("hello")
        assert reader.serial.written == []

    def test_write_exception_marks_serial_broken(self):
        reader = make_reader()
        serial = FakeSerial(is_open=True)

        def boom(data):
            raise OSError("gone")

        serial.write = boom
        reader.serial = serial

        reader.send_data("hello")

        assert reader.serial_broken is True


class TestResetDevice:
    def test_toggles_dtr_rts_and_ends_in_run_mode(self):
        reader = make_reader()
        serial = FakeSerial(is_open=True)
        reader.serial = serial

        reader.reset_device()

        # Final state per the ESP32 EN-high/GPIO0-high (normal run) sequence.
        assert serial.dtr is False
        assert serial.rts is False

    def test_warns_and_is_a_noop_when_not_open(self):
        reader = make_reader()
        reader.serial = None
        reader.reset_device()  # must not raise

    def test_exception_marks_serial_broken(self):
        reader = make_reader()
        reader.serial = BrokenDtrSerial()

        reader.reset_device()

        assert reader.serial_broken is True


class LineOrderSerial:
    """Records, in order, every DTR/RTS write and the open() of a port made by serial_for_url."""

    def __init__(self, events, do_not_open):
        self.events = events
        self.is_open = False
        if not do_not_open:
            self.open()

    def open(self):
        self.is_open = True
        self.events.append("open")

    def __setattr__(self, name, value):
        if name in ("dtr", "rts"):
            self.events.append((name, value))
        object.__setattr__(self, name, value)

    def set_buffer_size(self, rx_size):
        pass


class TestOpenLineState:
    """An ESP32 DevKit's auto-reset circuit reboots the board when pyserial sets DTR and RTS
    inside open(), so suppress_auto_reset must set them before open() (wiki finding
    py-opening-or-closing-an-esp32-devkit-s-com-port-in-uartreader)."""

    @pytest.fixture
    def events(self, monkeypatch):
        import serial

        events = []
        monkeypatch.setattr(
            serial, "serial_for_url", lambda url, do_not_open=False, **kw: LineOrderSerial(events, do_not_open)
        )
        return events

    def test_suppress_sets_both_lines_low_before_open_and_not_after(self, events):
        reader = make_reader(url="COM99", suppress_auto_reset=True, serial_exclusive=False)

        assert reader.open() is not None

        assert events == [("dtr", False), ("rts", False), "open"]

    def test_without_suppress_the_lines_are_left_to_pyserial(self, events):
        reader = make_reader(url="COM99", serial_exclusive=False)

        assert reader.open() is not None

        assert events == ["open"]

    def test_reset_still_pulses_rts_from_the_held_low_state(self, events):
        reader = make_reader(url="COM99", suppress_auto_reset=True, serial_exclusive=False)
        reader.open()
        events.clear()

        reader.reset_device()

        # EN low (RTS set, DTR clear), then EN high with GPIO0 high: run mode.
        assert events == [("dtr", False), ("rts", True), ("rts", False), ("dtr", False)]

    @pytest.mark.parametrize("suppress, expected", [(True, False), (False, True)])
    def test_real_pyserial_port_opens_with_the_preset_lines(self, suppress, expected):
        reader = make_reader(url="loop://", suppress_auto_reset=suppress, serial_exclusive=False)

        ser = reader.open()
        try:
            assert ser.is_open
            assert ser.dtr is expected
            assert ser.rts is expected
        finally:
            ser.close()


class TestIsConnected:
    """A property, like BaseReader's: the stall watchdog reads `source.is_connected` without
    calling it, and a bound method there was always truthy."""

    def test_true_when_serial_is_open(self):
        reader = make_reader()
        reader.serial = FakeSerial(is_open=True)
        assert reader.is_connected is True

    def test_false_when_serial_is_none(self):
        reader = make_reader()
        reader.serial = None
        assert reader.is_connected is False

    def test_false_when_serial_is_closed(self):
        reader = make_reader()
        reader.serial = FakeSerial(is_open=False)
        assert reader.is_connected is False

    def test_false_while_paused(self):
        reader = make_reader()
        reader.serial = FakeSerial(is_open=True)
        reader._paused = True
        assert reader.is_connected is False


class TestDefaultBorrowName:
    @pytest.mark.parametrize(
        "url, name",
        [("COM5", "COM5"), ("/dev/ttyUSB0", "ttyUSB0"), ("socket://127.0.0.1:1234", "socket_127.0.0.1_1234")],
    )
    def test_is_the_ports_own_name(self, url, name):
        assert make_reader(url=url).default_borrow_name() == name


class FakeTtySerial:
    def __init__(self, fd=7):
        self.fd = fd


class TestLockTtyExclusive:
    def test_sets_tiocexcl_on_a_real_tty(self, monkeypatch):
        calls = []
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(ioctl=lambda fd, op: calls.append((fd, op))))
        monkeypatch.setitem(sys.modules, "termios", SimpleNamespace(TIOCEXCL=0x540C))
        reader = make_reader(url="/dev/ttyUSB0")

        reader._lock_tty_exclusive(FakeTtySerial(fd=7))

        assert calls == [(7, 0x540C)]

    def test_skips_url_handlers(self, monkeypatch):
        calls = []
        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(ioctl=lambda fd, op: calls.append((fd, op))))
        monkeypatch.setitem(sys.modules, "termios", SimpleNamespace(TIOCEXCL=0x540C))
        reader = make_reader(url="rfc2217://host:2217")

        reader._lock_tty_exclusive(FakeTtySerial())

        assert calls == []

    def test_an_ioctl_error_only_warns(self, monkeypatch):
        def refuse(fd, op):
            raise OSError("not a tty")

        monkeypatch.setitem(sys.modules, "fcntl", SimpleNamespace(ioctl=refuse))
        monkeypatch.setitem(sys.modules, "termios", SimpleNamespace(TIOCEXCL=0x540C))
        reader = make_reader(url="/dev/ttyUSB0")

        reader._lock_tty_exclusive(FakeTtySerial())  # must not raise

    def test_noop_without_fcntl(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "fcntl", None)  # import fails, as on Windows
        reader = make_reader(url="COM5")

        reader._lock_tty_exclusive(FakeTtySerial())  # must not raise


class TestCommands:
    def test_get_commands_lists_reset(self):
        reader = make_reader()
        assert reader.get_commands() == [("reset", "Reset MCU")]

    def test_send_command_reset_calls_reset_device(self, monkeypatch):
        reader = make_reader()
        called = []
        monkeypatch.setattr(reader, "reset_device", lambda: called.append(True))

        reader.send_command("reset")

        assert called == [True]

    def test_send_command_unknown_falls_back_to_raw_send(self, monkeypatch):
        reader = make_reader()
        sent = []
        monkeypatch.setattr(reader, "send_data", lambda cmd: sent.append(cmd))

        reader.send_command("custom raw command")

        assert sent == ["custom raw command"]

    def test_send_command_strips_whitespace(self, monkeypatch):
        reader = make_reader()
        sent = []
        monkeypatch.setattr(reader, "send_data", lambda cmd: sent.append(cmd))

        reader.send_command("  hello  ")

        assert sent == ["hello"]


class TestGetConfigSchema:
    def test_injects_live_ports_and_the_socket_url_fallback(self, monkeypatch):
        class FakePort:
            def __init__(self, device, description):
                self.device = device
                self.description = description

        monkeypatch.setattr(
            "serial.tools.list_ports.comports",
            lambda: [FakePort("COM3", "Widget Board")],
        )

        schema = UARTReader.get_config_schema()

        url_prop = schema["properties"]["url"]
        assert "COM3" in url_prop["enum"]
        assert "socket://localhost:1234" in url_prop["enum"]
        assert "Widget Board" in url_prop["enum_tooltips"]
        assert url_prop["_allow_custom"] is True


class LoopbackTCPServer:
    """A tiny real TCP server used to drive UARTReader through PySerial's actual socket://
    transport ("serial in TCP client mode") - no hardware and no PySerial mocking required,
    unlike a real COM-port loopback which isn't available in CI."""

    def __init__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(1)
        self.port = self._sock.getsockname()[1]
        self.conn = None
        self._accepted = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self):
        try:
            self.conn, _ = self._sock.accept()
            self._accepted.set()
        except OSError:
            pass

    def wait_for_client(self, timeout=5.0):
        assert self._accepted.wait(timeout), "client never connected"
        return self.conn

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except OSError:
                pass
        self._sock.close()
        self._thread.join(timeout=2.0)


class TestOpenRealSocketTransport:
    """Exercises UARTReader.open() against PySerial's real socket:// URL handler - the same
    "serial over TCP" mode used for network-attached UART bridges - rather than a fake serial
    object, so the actual serial_for_url()/set_buffer_size() integration gets covered."""

    def test_open_connects_and_round_trips_data(self):
        server = LoopbackTCPServer()
        try:
            reader = make_reader(url=f"socket://127.0.0.1:{server.port}")

            ser = reader.open()
            try:
                assert ser is not None
                assert ser.is_open
                assert reader.serial is ser

                conn = server.wait_for_client()
                conn.sendall(b"hello uart loopback")

                data = ser.read(len(b"hello uart loopback"))
                assert data == b"hello uart loopback"

                ser.write(b"reply")
                assert conn.recv(5) == b"reply"
            finally:
                ser.close()
        finally:
            server.close()

    def test_open_returns_none_when_nothing_is_listening(self):
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()  # freed immediately -> connection refused

        reader = make_reader(url=f"socket://127.0.0.1:{port}", delay=50)

        assert reader.open() is None
        assert reader.serial is None


class RecordingSubscriber:
    """Captures the raw message bytes of every row in every batch handed to put(), copying
    them out (via PooledLogBatch.__iter__'s .tobytes()) before the batch is released.

    A single burst of bytes can land as more than one row/batch - UARTReader.run() only
    extends the current row within one loop iteration's burst read; if the OS hasn't yet
    delivered the rest of the payload by the time in_waiting is checked, the remainder shows
    up as a new row on a later iteration (and possibly a separate distribute() call). joined()
    reassembles the full stream regardless of how it was chunked."""

    def __init__(self):
        self.messages = []
        self._lock = threading.Lock()

    def put(self, batch):
        with batch:
            for _ts, msg, *_rest in batch:
                with self._lock:
                    self.messages.append(msg)

    def joined(self) -> bytes:
        with self._lock:
            return b"".join(self.messages)


class TestRunRealSocketIngestion:
    """End-to-end: runs UARTReader.run() for real against a live socket:// connection and
    confirms bytes sent by a real TCP peer come out the other end as a distributed batch -
    the one code path none of the fake-serial unit tests above can reach."""

    def test_run_ingests_bytes_from_a_real_tcp_peer(self):
        server = LoopbackTCPServer()
        try:
            reader = make_reader(url=f"socket://127.0.0.1:{server.port}", delay=20)
            reader.enabled = True
            reader.shared = SimpleNamespace(
                array_pool=NumpyArrayPool(),
                time_ns=time.time_ns,
                tasks=FakeTasks(),
            )

            subscriber = RecordingSubscriber()
            reader.subscribe(subscriber)

            expected = b"hello from a real socket"

            reader.start()
            try:
                conn = server.wait_for_client()

                # Wait until UARTReader.open() has fully completed - PySerial's own open()
                # internally calls reset_input_buffer() right after connecting, which would
                # silently discard bytes sent too early. server.accept() unblocking only means
                # the TCP handshake finished, not that open() (running on the reader thread)
                # has gotten past that flush yet - a race that reliably loses under a slower
                # reader thread (e.g. under coverage.py's line-tracing overhead).
                deadline = time.time() + 5.0
                while time.time() < deadline and not reader.is_connected:
                    time.sleep(0.01)
                assert reader.is_connected, "reader never finished opening the connection"

                conn.sendall(expected)

                deadline = time.time() + 5.0
                while time.time() < deadline and subscriber.joined() != expected:
                    time.sleep(0.01)
            finally:
                reader.stop()

            assert subscriber.joined() == expected
        finally:
            server.close()


def _wait_until(pred, timeout=5.0, tick=0.005):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(tick)
    return pred()


class TestSocketUrlHandler:
    """io/urlhandler: socket:// through BlinkView's handler, whose in_waiting counts queued bytes
    instead of pyserial's select()-based 0/1 (https://github.com/pyserial/pyserial/issues/759)."""

    def test_install_puts_the_package_first_once(self):
        import serial

        from blinkview.io import urlhandler

        urlhandler.install()
        urlhandler.install()
        assert serial.protocol_handler_packages[0] == urlhandler.PACKAGE
        assert serial.protocol_handler_packages.count(urlhandler.PACKAGE) == 1
        assert "serial.urlhandler" in serial.protocol_handler_packages

    def test_socket_url_resolves_to_our_class_and_other_schemes_stay_pyserials(self):
        import serial

        from blinkview.io import urlhandler
        from blinkview.io.urlhandler import protocol_socket

        urlhandler.install()
        ser = serial.serial_for_url("socket://127.0.0.1:1", do_not_open=True)
        assert type(ser) is protocol_socket.Serial
        loop = serial.serial_for_url("loop://", do_not_open=True)
        assert type(loop).__module__ == "serial.urlhandler.protocol_loop"

    def test_in_waiting_counts_the_queued_bytes(self):
        import serial

        from blinkview.io import urlhandler

        urlhandler.install()
        server = LoopbackTCPServer()
        try:
            ser = serial.serial_for_url(f"socket://127.0.0.1:{server.port}", timeout=0.5)
            try:
                conn = server.wait_for_client()
                assert ser.in_waiting == 0
                conn.sendall(b"x" * 10_000)
                assert _wait_until(lambda: ser.in_waiting == 10_000), ser.in_waiting
                assert ser.read(4_000) == b"x" * 4_000
                assert ser.in_waiting == 6_000
            finally:
                ser.close()
        finally:
            server.close()

    def test_pyserials_own_handler_still_reports_0_or_1(self):
        """Why the handler exists. If this starts failing, pyserial has fixed #759 and
        io/urlhandler/protocol_socket.py can go."""
        from serial.urlhandler.protocol_socket import Serial as UpstreamSerial

        server = LoopbackTCPServer()
        try:
            ser = UpstreamSerial(f"socket://127.0.0.1:{server.port}", timeout=0.5)
            try:
                conn = server.wait_for_client()
                conn.sendall(b"x" * 10_000)
                time.sleep(0.2)
                assert ser.in_waiting == 1
            finally:
                ser.close()
        finally:
            server.close()

    def test_uart_open_uses_the_handler_in_a_fresh_process(self):
        """The handler is found through a mutable global list, so an import-order mistake could
        silently leave pyserial's in place; only a fresh interpreter shows that."""
        import subprocess

        server = LoopbackTCPServer()
        try:
            code = (
                "from types import SimpleNamespace\n"
                "from blinkview.core.logger import PrintLogger\n"
                "from blinkview.io.uart import UARTReader\n"
                "r = UARTReader(); r.logger = PrintLogger('t')\n"
                "r.shared = SimpleNamespace(tasks=None, time_ns=lambda: 0)\n"
                f"r.apply_config({{'url': 'socket://127.0.0.1:{server.port}', 'serial_exclusive': False}})\n"
                "ser = r.open()\n"
                "print('CLASS', type(ser).__module__)\n"
                "ser.close()\n"
            )
            out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
            assert "CLASS blinkview.io.urlhandler.protocol_socket" in out.stdout, out.stdout + out.stderr
        finally:
            server.close()


class BurstSerial:
    """A port that hands over `bursts` reads of `size` bytes: read(1) gives the lead byte and
    in_waiting the rest, as a real COM port does once its driver queue holds a whole burst."""

    def __init__(self, reader, size, bursts=1):
        self.reader = reader
        self.size = size
        self.left = bursts
        self.is_open = True
        self.rest = bytes(range(256)) * ((size - 1) // 256 + 1)
        self.rest = self.rest[: size - 1]

    @property
    def in_waiting(self):
        return self.size - 1

    def read(self, n):
        if n == 1:
            if self.left == 0:
                self.reader._stop_event.set()
                return b""
            self.left -= 1
            return b"\xaa"
        return self.rest

    def close(self):
        self.is_open = False


class TestBurstLargerThanTheTunersBuffer:
    """A read bigger than the tuner's estimate (4096 bytes on a fresh reader) used to be dropped
    by the unchecked retry insert in run(); every byte now has to arrive."""

    @pytest.mark.parametrize("size,bursts", [(4096, 1), (8192, 1), (65536, 1), (1 << 20, 1), (65536, 3)])
    def test_every_byte_of_the_burst_is_delivered(self, size, bursts):
        reader = make_reader(url="COM_FAKE", delay=20)
        reader.shared = SimpleNamespace(
            array_pool=NumpyArrayPool(max_bytes=64 * 1024 * 1024), time_ns=time.time_ns, tasks=FakeTasks()
        )
        port = BurstSerial(reader, size, bursts)
        reader.open = lambda: port
        subscriber = RecordingSubscriber()
        reader.subscribe(subscriber)

        reader.run()

        expected = (b"\xaa" + port.rest) * bursts
        assert len(subscriber.joined()) == len(expected)
        assert subscriber.joined() == expected


class GoneAfterOneLineSerial:
    """A port that delivers one line, then goes away: the next read(1) raises (fail_with) or times
    out (returns b"") until the test marks the port broken. The reader's open() hands it out once
    and then fails, as for a device that does not come back."""

    def __init__(self, reader, line: bytes, fail_with: Exception = None):
        self.reader = reader
        self.line = line
        self.fail_with = fail_with
        self.is_open = True
        self.line_read = threading.Event()

    @property
    def in_waiting(self):
        return 0 if self.line_read.is_set() else len(self.line) - 1

    def read(self, n):
        if not self.line_read.is_set():
            if n == 1:
                return self.line[:1]
            self.line_read.set()
            return self.line[1:]
        if self.fail_with is not None:
            raise self.fail_with
        time.sleep(0.01)  # a read timeout with nothing received
        return b""

    def close(self):
        self.is_open = False


def start_reader_on(port_factory) -> tuple[UARTReader, RecordingSubscriber, "GoneAfterOneLineSerial"]:
    """A live reader whose timed flush cannot fire during the test (delay 60 s), so anything
    the subscriber sees was handed on by a flush on the disconnect path."""
    reader = make_reader(url="COM_FAKE", delay=60_000)
    reader.enabled = True
    reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns, tasks=FakeTasks())
    port = port_factory(reader)
    opens = iter([port])

    def fake_open():
        ser = next(opens, None)
        if ser is not None:
            reader.serial = ser
        return ser

    reader.open = fake_open
    subscriber = RecordingSubscriber()
    reader.subscribe(subscriber)
    reader.start()
    return reader, subscriber, port


class TestRunFlushesOnDisconnect:
    """The lines read just before the port goes away are handed on while the reader is still
    running and the port stays gone, not held until it reopens or stop()."""

    def test_read_error_hands_on_the_last_lines(self):
        expected = b"last line before the device reset\n"
        reader, subscriber, _port = start_reader_on(
            lambda r: GoneAfterOneLineSerial(r, expected, fail_with=OSError("device gone"))
        )
        try:
            assert _wait_until(lambda: subscriber.joined() == expected, timeout=3.0)
            assert reader._thread.is_alive()
        finally:
            reader.stop()

    def test_read_error_closes_the_port_so_it_can_be_opened_again(self):
        """Windows opens a COM port exclusively: while the handle the read error left behind is
        still open, every open() of the same port gets "Access denied", for as long as the source runs.
        Dropping the reference did not close it: run()'s local `_read = ser.read` kept the object alive."""
        first = GoneAfterOneLineSerial(None, b"before the error\n", fail_with=OSError("ClearCommError failed"))
        second = GoneAfterOneLineSerial(None, b"after the reopen\n")
        reader = make_reader(url="COM_FAKE", delay=60_000)
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns, tasks=FakeTasks())
        opens = []

        def fake_open():
            if opens and first.is_open:
                opens.append("access denied")
                return None
            ser = second if opens else first
            opens.append(ser)
            reader.serial = ser
            return ser

        reader.open = fake_open
        subscriber = RecordingSubscriber()
        reader.subscribe(subscriber)
        reader.start()
        try:
            assert _wait_until(lambda: second.line_read.is_set(), timeout=4.0), opens
            assert not first.is_open
            assert "access denied" not in opens
        finally:
            reader.stop()

    def test_a_close_that_fails_after_a_read_error_does_not_stop_the_reader(self):
        class CloseFails(GoneAfterOneLineSerial):
            def close(self):
                raise OSError("handle already invalid")

        reader, _subscriber, _port = start_reader_on(
            lambda r: CloseFails(r, b"line\n", fail_with=OSError("device gone"))
        )
        try:
            assert _wait_until(lambda: reader.serial is None, timeout=3.0)
            time.sleep(0.1)
            assert reader._thread.is_alive()
        finally:
            reader.stop()

    def test_broken_port_hands_on_the_last_lines(self):
        expected = b"last line before send_data failed\n"
        reader, subscriber, port = start_reader_on(lambda r: GoneAfterOneLineSerial(r, expected))
        try:
            assert port.line_read.wait(3.0)
            # What send_data(), reset_device() or is_connected do on another thread when the port fails.
            reader.serial_broken = True

            assert _wait_until(lambda: subscriber.joined() == expected, timeout=3.0)
            assert reader._thread.is_alive()
        finally:
            reader.stop()


class TestRunStopsDuringRetryWait:
    def test_stop_interrupts_the_wait_after_a_failed_open(self):
        reader = make_reader(url="COM_FAKE")
        reader.enabled = True
        reader.shared = SimpleNamespace(array_pool=NumpyArrayPool(), time_ns=time.time_ns, tasks=FakeTasks())
        reader.open = lambda: None  # the port stays gone: run() waits 1 s between tries
        reader.start()
        thread = reader._thread
        time.sleep(0.3)

        t0 = time.perf_counter()
        reader.stop()
        elapsed = time.perf_counter() - t0

        assert not thread.is_alive()
        assert elapsed < 0.5


class TestRunRealSocketLargeTransfer:
    """4 MB over a real socket:// connection: everything arrives, in reads far bigger than the
    2 bytes per pass pyserial's own in_waiting allowed."""

    def test_four_megabytes_arrive_complete_in_large_reads(self):
        server = LoopbackTCPServer()
        try:
            reader = make_reader(url=f"socket://127.0.0.1:{server.port}", delay=20)
            reader.enabled = True
            reader.shared = SimpleNamespace(
                array_pool=NumpyArrayPool(max_bytes=64 * 1024 * 1024), time_ns=time.time_ns, tasks=FakeTasks()
            )
            subscriber = RecordingSubscriber()
            reader.subscribe(subscriber)
            payload = (b"0123456789abcdef" * 4)[:63] + b"\n"
            expected = payload * ((4 << 20) // len(payload))

            reader.start()
            try:
                conn = server.wait_for_client()
                assert _wait_until(lambda: reader.is_connected), "reader never finished opening"
                conn.sendall(expected)
                assert _wait_until(lambda: len(subscriber.joined()) >= len(expected), timeout=30)
            finally:
                reader.stop()

            assert subscriber.joined() == expected
            rows = len(subscriber.messages)
            assert len(expected) / rows > 1000, f"{rows} rows for {len(expected)} bytes"
        finally:
            server.close()
