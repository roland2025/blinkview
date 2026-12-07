# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import queue
import shlex
import socket
import struct
import threading
import time
from types import SimpleNamespace

import pytest

import blinkview.io.adb_reader as adb_reader_mod
import blinkview.utils.adb as adb_mod
from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.logger import PrintLogger
from blinkview.io.adb_reader import SENTINEL, AdbReader, AdbShellError, SocketShell
from blinkview.utils.adb import (
    SHELL_ID_CLOSE_STDIN,
    SHELL_ID_EXIT,
    SHELL_ID_STDERR,
    SHELL_ID_STDIN,
    SHELL_ID_STDOUT,
    AdbServerError,
    ShellProtocolDemux,
    adb_connect,
    adb_exec_command,
    is_network_serial,
    open_adb_service,
)


def packet(packet_id: int, payload: bytes) -> bytes:
    return struct.pack("<BI", packet_id, len(payload)) + payload


def demux_in_chunks(stream: bytes, chunk: int) -> tuple[bytes, int | None]:
    demux = ShellProtocolDemux()
    out = bytearray()
    for pos in range(0, len(stream), chunk):
        buf = bytearray(stream[pos : pos + chunk])
        demux.feed(buf, len(buf), lambda s, e: out.extend(buf[s:e]))
    return bytes(out), demux.exit_code


class TestShellProtocolDemux:
    STREAM = (
        packet(SHELL_ID_STDERR, b"dmesg: klogctl: Permission denied\n")
        + packet(SHELL_ID_STDOUT, b"--------- beginning of main\n[ 1.000 1: 1 I/x ]\nhello\n\n")
        + packet(5, b"\x00" * 8)  # window size change: not output
        + packet(SHELL_ID_STDOUT, b"")
        + packet(SHELL_ID_STDOUT, b"[ 2.000 1: 1 I/x ]\nworld\n\n")
        + packet(SHELL_ID_EXIT, b"\x07")
    )
    OUTPUT = (
        b"dmesg: klogctl: Permission denied\n"
        b"--------- beginning of main\n[ 1.000 1: 1 I/x ]\nhello\n\n"
        b"[ 2.000 1: 1 I/x ]\nworld\n\n"
    )

    @pytest.mark.parametrize("chunk", [1, 2, 3, 4, 5, 6, 7, 11, 64, 1 << 16])
    def test_any_split_of_headers_and_payloads_gives_the_same_output(self, chunk):
        assert demux_in_chunks(self.STREAM, chunk) == (self.OUTPUT, 7)

    def test_ranges_point_into_the_fed_buffer(self):
        demux = ShellProtocolDemux()
        buf = bytearray(b"junk" + packet(SHELL_ID_STDOUT, b"abc"))
        ranges = []
        demux.feed(memoryview(buf)[4:], len(buf) - 4, lambda s, e: ranges.append((s, e)))
        assert ranges == [(5, 8)]

    def test_no_exit_code_until_the_exit_packet(self):
        assert demux_in_chunks(packet(SHELL_ID_STDOUT, b"x"), 64) == (b"x", None)


def test_exec_command_quotes_each_argument_for_the_device_shell():
    assert adb_exec_command(["logcat", "-v", "long", "MyApp:D", "*:S"]) == "logcat -v long MyApp:D '*:S'"


class FakeAdbServer:
    """A local stand-in for the adb server: answers the smart-socket requests of each connection
    with `handler(requests_so_far) -> (b"OKAY"|b"FAIL", reason)`, and after the last OKAY the test
    writes to that connection through `streams`."""

    def __init__(self, handler):
        self.handler = handler
        self.requests: list[str] = []
        self.streams: "queue.Queue[socket.socket]" = queue.Queue()
        self._by_service: dict[str, queue.Queue] = {}
        self._by_service_lock = threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        while True:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn):
        seen = []
        try:
            while True:
                size = conn.recv(4)
                if len(size) < 4:
                    conn.close()
                    return
                request = conn.recv(int(size, 16)).decode()
                seen.append(request)
                self.requests.append(request)
                status, reason = self.handler(seen)
                if status == b"FAIL":
                    conn.sendall(b"FAIL" + b"%04x" % len(reason) + reason)
                    conn.close()
                    return
                conn.sendall(b"OKAY")
                if request.startswith("host:connect:"):
                    # The real server answers `adb connect` with a length-prefixed message, then closes
                    answer = reason or b"connected to " + request.removeprefix("host:connect:").encode()
                    conn.sendall(b"%04x" % len(answer) + answer)
                    conn.close()
                    return
                if not request.startswith("host:"):
                    self.streams.put(conn)
                    # "shell,v2,raw:" (the command shell) and "shell,v2,raw:logcat" (the stream)
                    self.service(request.split(" ")[0]).put(conn)
                    return
        except OSError:
            conn.close()

    def service(self, name: str) -> queue.Queue:
        """The connections that opened `name` (a service up to its first space)."""
        with self._by_service_lock:
            return self._by_service.setdefault(name, queue.Queue())

    def close(self):
        self._listener.close()


@pytest.fixture
def adb_server(monkeypatch):
    servers = []

    def make(handler=lambda seen: (b"OKAY", b"")):
        server = FakeAdbServer(handler)
        monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", str(server.port))
        servers.append(server)
        return server

    yield make
    for server in servers:
        server.close()


class TestOpenAdbService:
    def test_switches_to_the_serial_then_opens_the_service(self, adb_server):
        server = adb_server()
        sock = open_adb_service("exec:logcat", "emulator-5554")
        try:
            conn = server.streams.get(timeout=2)
            conn.sendall(b"bytes")
            assert sock.recv(16) == b"bytes"
        finally:
            sock.close()
        assert server.requests == ["host:transport:emulator-5554", "exec:logcat"]

    def test_no_serial_takes_the_only_device(self, adb_server):
        server = adb_server()
        open_adb_service("exec:logcat").close()
        assert server.requests[0] == "host:transport-any"

    def test_fail_raises_with_the_servers_reason(self, adb_server):
        adb_server(lambda seen: (b"FAIL", b"device 'nope' not found"))
        with pytest.raises(AdbServerError, match="device 'nope' not found"):
            open_adb_service("exec:logcat", "nope")

    def test_starts_the_server_when_nothing_listens(self, monkeypatch):
        # A port nothing listens on: bind one, then close it
        probe = socket.create_server(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", str(port))
        started = []

        def start():
            started.append(1)
            raise RuntimeError("adb missing")

        monkeypatch.setattr(adb_mod, "start_adb_server", start)
        with pytest.raises(RuntimeError, match="adb missing"):
            open_adb_service("exec:logcat")
        assert started == [1]


def serve_shell(conn: socket.socket, reply) -> "queue.Queue[bytes]":
    """Plays the device's sh behind a "shell,v2,raw:" connection: for each command line on stdin,
    `reply(line)` gives (output, exit code) or None to never answer; the output and AdbReader's
    sentinel line go back as stdout packets with the header split across two writes. Close-stdin
    ends the shell with exit code 0. Returns the command lines received."""
    lines: "queue.Queue[bytes]" = queue.Queue()

    def recv_exact(n):
        data = b""
        while len(data) < n:
            chunk = conn.recv(n - len(data))
            if not chunk:
                raise ConnectionError
            data += chunk
        return data

    def loop():
        try:
            while True:
                packet_id, size = struct.unpack("<BI", recv_exact(5))
                payload = recv_exact(size)
                if packet_id == SHELL_ID_CLOSE_STDIN:
                    conn.sendall(packet(SHELL_ID_EXIT, b"\x00"))
                    conn.close()
                    return
                if packet_id != SHELL_ID_STDIN:
                    continue
                lines.put(payload)
                answer = reply(payload)
                if answer is None:
                    continue
                output, code = answer
                data = packet(SHELL_ID_STDOUT, output) + packet(SHELL_ID_STDOUT, SENTINEL + b" %d\n" % code)
                conn.sendall(data[:3])
                time.sleep(0.005)
                conn.sendall(data[3:])
        except (OSError, ConnectionError):
            pass

    threading.Thread(target=loop, daemon=True).start()
    return lines


def shell_reader(reply):
    """An AdbReader whose shell is a SocketShell over a socketpair served by serve_shell."""
    ours, device = socket.socketpair()
    reader = AdbReader()
    reader.logger = PrintLogger("test.adb_shell")
    reader._shell = SocketShell(ours)
    reader._logcat_sock = object()  # "connected"
    return reader, serve_shell(device, reply), device


class TestSocketShell:
    def test_run_returns_the_exit_code_and_output_lines(self, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, commands, _ = shell_reader(lambda line: (b"one\ntwo\n", 3))

        assert reader._run("false") == (3, ["one", "two"])
        assert commands.get(timeout=1) == b"(eval false) </dev/null 2>&1; echo __BlinkSync_Done__ $?\n"

    def test_the_command_is_one_quoted_word_for_the_persistent_shell(self, monkeypatch):
        # Whatever the command holds, the persistent shell parses only "(eval '<...>')": a syntax
        # error or `exit` in it happens in the subshell
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, commands, _ = shell_reader(lambda line: (b"", 0))

        command = "if then; exit 3 'x' $HOME \"y\""
        reader._run(command + "\n")

        line = commands.get(timeout=1).decode()
        inner, tail = line.removeprefix("(eval ").split(") </dev/null 2>&1; echo ")
        assert shlex.split(inner) == [command]
        assert tail == "__BlinkSync_Done__ $?\n"

    def test_run_command_returns_the_exit_code_and_the_output_as_it_came(self, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, _, _ = shell_reader(lambda line: (b"  indented\n\nlast\n", 2))

        assert reader.run_command("getprop\n") == (2, "  indented\n\nlast\n")

    def test_send_data_raises_on_a_nonzero_exit(self, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, _, _ = shell_reader(lambda line: (b"am: unknown\n", 1))

        with pytest.raises(AdbShellError, match="exited with 1"):
            reader.send_data("am bogus")

    def test_a_shell_that_does_not_answer_is_killed_and_dropped(self, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, _, _ = shell_reader(lambda line: None)
        shell = reader._shell

        with pytest.raises(AdbShellError, match="no reply"):
            reader._run("sleep 100", timeout_s=0.3)
        assert shell.poll() is not None
        assert reader._shell is None

    def test_cleanup_ends_the_shell_politely(self, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, commands, _ = shell_reader(lambda line: (b"", 0))
        reader.shared = SimpleNamespace(tasks=SimpleNamespace(stop_periodic=lambda tid: None))
        reader._logcat_sock = None
        shell = reader._shell

        reader._cleanup_process()

        assert commands.get(timeout=1) == b"exit\n"
        assert shell.returncode == 0  # the exit packet the fake device sent on close-stdin
        assert reader._shell is None

    def test_cleanup_survives_the_shell_being_dropped_meanwhile(self, monkeypatch):
        # A command on another thread drops the shell while cleanup waits for the polite exit;
        # cleanup used to re-read self._shell and call terminate() on None
        monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
        reader, _, _ = shell_reader(lambda line: None)
        reader.shared = SimpleNamespace(tasks=SimpleNamespace(stop_periodic=lambda tid: None))
        reader._logcat_sock = None
        shell = reader._shell
        wait = shell.wait

        def dropping_wait(timeout=None):
            reader._drop_shell(shell)
            return wait(timeout)

        shell.wait = dropping_wait
        errors = []
        quiet = lambda *args, **kwargs: None  # noqa: E731
        reader.logger = SimpleNamespace(
            debug=quiet, info=quiet, warning=quiet, error=lambda *args, **kwargs: errors.append(args)
        )

        reader._cleanup_process()  # must not raise

        assert shell.poll() is not None
        assert reader._shell is None
        assert reader._logcat_sock is None
        assert errors == []


class TestNetworkSerials:
    @pytest.mark.parametrize(
        ("serial", "network"),
        [
            ("192.168.8.195:5555", True),
            ("100.64.1.2:5555", True),
            ("phone.tail834d2a.ts.net:5555", True),
            ("emulator-5554", False),
            ("NZ5HAQLJ5DK7V48T", False),
            ("adb-NZ5HAQLJ5DK7V48T-abc._adb-tls-connect._tcp", False),
            ("", False),
        ],
    )
    def test_only_host_port_is_a_network_serial(self, serial, network):
        assert is_network_serial(serial) is network

    def test_adb_connect_returns_the_servers_answer(self, adb_server):
        server = adb_server()
        assert adb_connect("192.168.8.195:5555") == "connected to 192.168.8.195:5555"
        assert server.requests == ["host:connect:192.168.8.195:5555"]

    def test_already_connected_is_fine(self, adb_server):
        adb_server(lambda seen: (b"OKAY", b"already connected to 1.2.3.4:5555"))
        assert adb_connect("1.2.3.4:5555") == "already connected to 1.2.3.4:5555"

    def test_a_failed_connect_raises_with_the_servers_answer(self, adb_server):
        # The server says OKAY to the request itself and puts the failure in its answer
        adb_server(lambda seen: (b"OKAY", b"failed to connect to '1.2.3.4:5555': Connection timed out"))
        with pytest.raises(AdbServerError, match="failed to connect"):
            adb_connect("1.2.3.4:5555")


class FakeShellProc:
    """The persistent `adb shell` the reader starts: enough for open() and _cleanup_process()."""

    pid = -1
    returncode = None

    def __init__(self):
        self.stdin = SimpleNamespace(write=lambda b: None, flush=lambda: None, close=lambda: None)

    def poll(self):
        return None

    def terminate(self):
        pass

    def kill(self):
        pass

    def wait(self, timeout=None):
        return 0


class QueueSubscriber:
    def __init__(self):
        self.queue: "queue.Queue[bytes]" = queue.Queue()

    def put(self, batch):
        with batch:
            for _ts, msg, *_rest in batch:
                self.queue.put(bytes(msg))


def collect(q, expected: bytes, timeout: float) -> bytes:
    got = bytearray()
    deadline = time.monotonic() + timeout
    while bytes(got) != expected and time.monotonic() < deadline:
        try:
            got += q.get(timeout=0.02)
        except queue.Empty:
            pass
    return bytes(got)


@pytest.fixture
def make_reader(monkeypatch):
    # The schema lists devices with `adb devices`; no real adb in these tests
    monkeypatch.setattr(adb_reader_mod, "list_adb_devices", lambda: [])
    adb_reader_mod.AdbReader._reset_device_list_cache()
    readers = []

    def make(**config):
        reader = AdbReader()
        reader.logger = PrintLogger("test.adb_reader")
        reader.apply_config({"delay": 20, **config})
        reader.enabled = True
        reader.shared = SimpleNamespace(
            array_pool=NumpyArrayPool(),
            time_ns=time.time_ns,
            tasks=SimpleNamespace(run_periodic=lambda interval, fn: "poll", stop_periodic=lambda tid: None),
        )
        reader._start_shell = lambda: FakeShellProc()
        subscriber = QueueSubscriber()
        reader.subscribe(subscriber)
        readers.append(reader)
        return reader, subscriber

    yield make
    for reader in readers:
        reader.stop()
    adb_reader_mod.AdbReader._reset_device_list_cache()


class TestRun:
    def test_reads_logcat_over_the_shell_protocol(self, adb_server, make_reader):
        server = adb_server()
        reader, subscriber = make_reader(device_id="emulator-5554", filters="MyApp:D *:S")
        reader.start()
        conn = server.streams.get(timeout=5)

        conn.sendall(packet(SHELL_ID_STDOUT, b"[ 1.0 1: 1 I/MyApp ]\nhello\n\n") + packet(SHELL_ID_STDERR, b"warn\n"))

        # Nothing follows these bytes: the read timeout must hand the batch on by itself
        assert collect(subscriber.queue, b"[ 1.0 1: 1 I/MyApp ]\nhello\n\nwarn\n", timeout=5) == (
            b"[ 1.0 1: 1 I/MyApp ]\nhello\n\nwarn\n"
        )
        assert server.requests == [
            "host:transport:emulator-5554",
            "shell,v2,raw:logcat -v long -v epoch -v nsec -T 1 MyApp:D '*:S'",
        ]

    def test_a_network_serial_is_connected_before_the_transport(self, adb_server, make_reader):
        server = adb_server()
        reader, _ = make_reader(device_id="192.168.8.195:5555")
        reader.start()
        server.service("shell,v2,raw:logcat").get(timeout=5)

        assert server.requests[:2] == ["host:connect:192.168.8.195:5555", "host:transport:192.168.8.195:5555"]

    def test_a_failed_adb_connect_ends_the_attempt(self, adb_server, make_reader):
        def handler(seen):
            if seen[-1].startswith("host:connect:"):
                return b"OKAY", b"failed to connect to '192.168.8.195:5555': Connection refused"
            return b"OKAY", b""

        server = adb_server(handler)
        reader, _ = make_reader(device_id="192.168.8.195:5555")
        del reader._start_shell  # the real one, so a shell socket would show up in the requests

        assert reader.open() is None
        assert server.requests == ["host:connect:192.168.8.195:5555"]

    def test_a_usb_serial_is_not_connected(self, adb_server, make_reader):
        server = adb_server()
        reader, _ = make_reader(device_id="NZ5HAQLJ5DK7V48T")
        reader.start()
        server.service("shell,v2,raw:logcat").get(timeout=5)

        assert not any(r.startswith("host:connect:") for r in server.requests)

    def test_falls_back_to_exec_without_the_shell_protocol(self, adb_server, make_reader):
        def handler(seen):
            return (b"FAIL", b"unknown service") if seen[-1].startswith("shell,v2") else (b"OKAY", b"")

        server = adb_server(handler)
        reader, subscriber = make_reader()
        reader.start()
        conn = server.streams.get(timeout=5)

        conn.sendall(b"raw bytes, no framing")

        assert collect(subscriber.queue, b"raw bytes, no framing", timeout=5) == b"raw bytes, no framing"
        assert server.requests[-1].startswith("exec:logcat ")

    def test_reconnects_after_the_server_closes_the_stream(self, adb_server, make_reader):
        server = adb_server()
        reader, subscriber = make_reader()
        reader.start()

        first = server.streams.get(timeout=5)
        first.sendall(packet(SHELL_ID_STDOUT, b"one\n") + packet(SHELL_ID_EXIT, b"\x00"))
        first.close()
        second = server.streams.get(timeout=5)  # the 1 s backoff comes first
        second.sendall(packet(SHELL_ID_STDOUT, b"two\n"))

        assert collect(subscriber.queue, b"one\ntwo\n", timeout=5) == b"one\ntwo\n"

    def test_a_logcat_that_exits_at_once_waits_the_backoff(self, adb_server, make_reader):
        """Bad `filters` or `logcat_args`: logcat exits at once. Reopening right away was a tight
        loop of sockets, `ps -A` and WARNINGs."""
        server = adb_server()
        reader, _ = make_reader()
        reader.start()
        logcat = server.service("shell,v2,raw:logcat")

        opened = []
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                conn = logcat.get(timeout=0.05)
            except queue.Empty:
                continue
            opened.append(time.monotonic())
            conn.sendall(packet(SHELL_ID_STDOUT, b"logcat: bad filter\n") + packet(SHELL_ID_EXIT, b"\x01"))
            conn.close()

        # Opens at 0 s and 1 s; the next waits 1.5 s more
        assert len(opened) == 2
        assert opened[1] - opened[0] >= 0.9

    def test_a_stream_that_lived_reconnects_at_once(self, adb_server, make_reader, monkeypatch):
        monkeypatch.setattr(adb_reader_mod, "STREAM_STABLE_S", 0.3)
        server = adb_server()
        reader, _ = make_reader()
        reader.start()
        logcat = server.service("shell,v2,raw:logcat")

        first = logcat.get(timeout=5)
        time.sleep(0.5)
        first.close()
        closed = time.monotonic()
        logcat.get(timeout=5)

        assert time.monotonic() - closed < 0.5  # no 1 s backoff

    def test_commands_run_on_a_shell_on_its_own_socket(self, adb_server, make_reader):
        server = adb_server()
        reader, _ = make_reader(device_id="emulator-5554")
        del reader._start_shell  # the real one: a SocketShell on the fake server
        reader.start()
        shell_conn = server.service("shell,v2,raw:").get(timeout=5)
        server.service("shell,v2,raw:logcat").get(timeout=5)  # open() has finished
        commands = serve_shell(shell_conn, lambda line: (b"sdk_gphone64\n", 0))

        assert reader.query("getprop ro.product.model") == ["sdk_gphone64"]
        assert isinstance(reader._shell, SocketShell)
        assert b"getprop ro.product.model" in commands.get(timeout=1)

    def test_a_network_device_away_for_a_minute_is_retried_every_30_s(self, make_reader):
        reader, _ = make_reader(device_id="192.168.8.195:5555")
        s = 1_000_000_000

        assert reader._retry_delay_s(100 * s, 1.0) == 1.0
        assert reader._retry_delay_s(159 * s, 5.0) == 5.0
        assert reader._retry_delay_s(160 * s, 5.0) == adb_reader_mod.NETWORK_SLOW_RETRY_S

        reader._connected()  # back: the next outage starts on the fast ladder again
        assert reader._retry_delay_s(500 * s, 1.0) == 1.0

    def test_a_usb_device_stays_on_the_fast_ladder(self, make_reader):
        reader, _ = make_reader(device_id="NZ5HAQLJ5DK7V48T")
        s = 1_000_000_000

        reader._retry_delay_s(0, 1.0)
        assert reader._retry_delay_s(3600 * s, 5.0) == 5.0

    def test_stop_does_not_wait_for_the_next_log_line(self, adb_server, make_reader):
        server = adb_server()
        reader, _ = make_reader()
        reader.start()
        server.streams.get(timeout=5)

        started = time.monotonic()
        reader.stop()

        assert time.monotonic() - started < 1.0
        assert reader._logcat_sock is None
