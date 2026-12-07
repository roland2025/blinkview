# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import subprocess
import time

import pytest

from blinkview.core.logger import PrintLogger
from blinkview.io.adb_reader import AdbReader


def make_reader(**config_overrides):
    reader = AdbReader()
    reader.logger = PrintLogger("test.adb_reader")
    reader.apply_config(config_overrides)
    return reader


class FakeStream:
    """Stand-in for a SocketShell's stdin/stdout half, backed by an in-memory byte queue, for
    query()/send_data() tests that don't need a real socket."""

    def __init__(self, chunks=()):
        self._chunks = list(chunks)
        self.written = bytearray()
        self.closed = False

    def write(self, data: bytes):
        self.written.extend(data)

    def flush(self):
        pass

    def close(self):
        self.closed = True

    def read1(self, _size):
        if self._chunks:
            return self._chunks.pop(0)
        return b""


class FakeShell:
    def __init__(self, response_chunks=()):
        self.stdin = FakeStream()
        self.stdout = FakeStream(response_chunks)


class TestIsConnected:
    """A property, like BaseReader's: the stall watchdog reads `source.is_connected` without
    calling it, and a bound method would always read as connected."""

    def test_false_when_not_enabled(self):
        reader = make_reader()
        reader.enabled = False
        reader._shell = object()
        reader._logcat_sock = object()
        assert reader.is_connected is False

    def test_false_without_the_logcat_stream(self):
        reader = make_reader()
        reader.enabled = True
        reader._shell = object()
        reader._logcat_sock = None
        assert reader.is_connected is False

    def test_true_with_the_logcat_stream(self):
        reader = make_reader()
        reader.enabled = True
        reader._shell = object()
        reader._logcat_sock = object()
        assert reader.is_connected is True

    def test_a_dropped_shell_does_not_disconnect(self):
        """The process monitor and the time syncer gate on this; a command that timed out drops
        the shell, and the next command restarts it."""
        reader = make_reader()
        reader.enabled = True
        reader._shell = None
        reader._logcat_sock = object()
        assert reader.is_connected is True


class LiveFakeShell(FakeShell):
    """A FakeShell that is still running (poll() is None) until killed; a killed one reads EOF."""

    def __init__(self, response_chunks=(), block_reads=False, write_raises=None):
        super().__init__(response_chunks)
        self.returncode = None
        self.killed = False
        self._block = block_reads
        self._write_raises = write_raises
        self._killed_event = __import__("threading").Event()
        if write_raises is not None:
            self.stdin.write = self._raise_on_write
        if block_reads:
            self.stdout.read1 = self._blocking_read1

    def _raise_on_write(self, data):
        raise self._write_raises

    def _blocking_read1(self, _size):
        self._killed_event.wait(5)
        return b""

    def poll(self):
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9
        self._killed_event.set()


def connected_reader(shell):
    reader = make_reader()
    reader._shell = shell
    reader._logcat_sock = FakeSock()  # logcat is up
    return reader


class TestQuery:
    def test_returns_empty_list_when_not_connected(self):
        reader = make_reader()
        reader._shell = None
        assert reader.query("echo hi") == []

    def test_runs_the_command_in_its_own_subshell_and_returns_stripped_lines(self):
        reader = connected_reader(LiveFakeShell([b"line one\nline two\n__BlinkSync_Done__ 0\n"]))

        result = reader.query("some command")

        assert result == ["line one", "line two"]
        assert reader._shell.stdin.written == b"(eval 'some command') </dev/null 2>&1; echo __BlinkSync_Done__ $?\n"

    def test_sentinel_split_across_chunks(self):
        reader = connected_reader(LiveFakeShell([b"a\n__BlinkSync_Do", b"ne_", b"_ 0", b"\r\n"]))

        assert reader.query("cmd") == ["a"]

    def test_echoed_input_does_not_count_as_the_sentinel(self):
        # A shell with a pty echoes the line it was sent, which contains the sentinel text
        echoed = b"(eval cmd) </dev/null 2>&1; echo __BlinkSync_Done__ $?\r\n"
        reader = connected_reader(LiveFakeShell([echoed, b"out\n__BlinkSync_Done__ 0\n"]))

        assert reader.query("cmd")[-1] == "out"

    def test_shell_ending_before_the_sentinel_returns_empty_list_and_drops_the_shell(self):
        shell = LiveFakeShell([b"partial\n"])
        reader = connected_reader(shell)

        assert reader.query("cmd") == []
        assert reader._shell is None
        assert shell.killed


class TestRunIsolatesTheCommand:
    def test_trailing_newline_is_quoted_away(self):
        # The bug: "cmd\n; echo SENTINEL" put "; echo" on its own line, a syntax error that made
        # the non-interactive shell exit after the first send.
        reader = connected_reader(LiveFakeShell([b"__BlinkSync_Done__ 0\n"]))

        reader.send_data("am broadcast -a X --es msg hi\n")

        assert reader._shell.stdin.written == (
            b"(eval 'am broadcast -a X --es msg hi') </dev/null 2>&1; echo __BlinkSync_Done__ $?\n"
        )

    def test_quotes_and_shell_syntax_stay_inside_the_eval_argument(self):
        import shlex

        text = "echo 'it''s' \"x\"; exit; (unclosed"
        reader = connected_reader(LiveFakeShell([b"__BlinkSync_Done__ 0\n"]))

        reader.send_data(text)

        wire = bytes(reader._shell.stdin.written).decode()
        inner = wire.removeprefix("(eval ").split(") </dev/null")[0]
        assert shlex.split(inner) == [text]


class TestSendData:
    def test_returns_quietly_on_exit_code_zero(self):
        reader = connected_reader(LiveFakeShell([b"Broadcast completed\n__BlinkSync_Done__ 0\n"]))

        reader.send_data("am broadcast")  # must not raise

    def test_nonzero_exit_code_raises_with_the_last_output_line(self):
        import pytest

        from blinkview.io.adb_reader import AdbShellError

        reader = connected_reader(LiveFakeShell([b"sh: amm: inaccessible or not found\n__BlinkSync_Done__ 127\n"]))

        with pytest.raises(AdbShellError, match="127.*amm: inaccessible"):
            reader.send_data("amm broadcast")

    def test_raises_when_not_connected(self):
        import pytest

        from blinkview.io.adb_reader import AdbShellError

        reader = make_reader()
        with pytest.raises(AdbShellError, match="not connected"):
            reader.send_data("am broadcast")

    def test_closed_pipe_restarts_the_shell_and_delivers_the_command_once(self):
        # The symptom: OSError(22) writing to a shell that had exited
        dead = LiveFakeShell(write_raises=OSError(22, "Invalid argument"))
        fresh = LiveFakeShell([b"__BlinkSync_Done__ 0\n"])
        reader = connected_reader(dead)
        reader._start_shell = lambda: fresh

        reader.send_data("am broadcast")

        assert dead.killed
        assert reader._shell is fresh
        assert fresh.stdin.written.count(b"am broadcast") == 1

    def test_exited_shell_is_restarted_before_writing(self):
        dead = LiveFakeShell()
        dead.returncode = 1
        fresh = LiveFakeShell([b"__BlinkSync_Done__ 0\n"])
        reader = connected_reader(dead)
        reader._start_shell = lambda: fresh

        reader.send_data("am broadcast")

        assert dead.stdin.written == b""
        assert fresh.stdin.written.count(b"am broadcast") == 1

    def test_shell_ending_mid_command_raises_and_is_not_retried(self):
        import pytest

        from blinkview.io.adb_reader import AdbShellError

        shell = LiveFakeShell([b"Broadcasting: Intent\n"])
        reader = connected_reader(shell)
        starts = []
        reader._start_shell = lambda: starts.append(1) or LiveFakeShell()

        with pytest.raises(AdbShellError, match="ended before"):
            reader.send_data("am broadcast")

        assert starts == []  # the command may have run: no second attempt
        assert reader._shell is None

    def test_a_stuck_command_is_killed_after_the_timeout(self):
        import pytest

        from blinkview.io.adb_reader import AdbShellError

        shell = LiveFakeShell(block_reads=True)
        reader = connected_reader(shell)

        with pytest.raises(AdbShellError, match="no reply"):
            reader._run("top", timeout_s=0.2)

        assert shell.killed
        assert reader._shell is None

    def test_after_a_timeout_the_reader_stays_connected_and_the_next_command_restarts_the_shell(self):
        import pytest

        from blinkview.io.adb_reader import AdbShellError

        reader = connected_reader(LiveFakeShell(block_reads=True))
        reader.enabled = True
        fresh = LiveFakeShell([b"ok\n__BlinkSync_Done__ 0\n"])
        reader._start_shell = lambda: fresh

        with pytest.raises(AdbShellError, match="no reply"):
            reader._run("sleep 15", timeout_s=0.2)

        assert reader.is_connected is True
        assert reader.query("ps -A") == ["ok"]
        assert reader._shell is fresh


class TestLargeOutput:
    """The sentinel search covers only each new chunk and a short overlap, not the whole output."""

    def test_megabytes_of_output_come_back_whole(self):
        line = b"x" * 99 + b"\n"
        body = line * 40_000  # 4 MB, read 4 KB at a time
        chunks = [body[i : i + 4096] for i in range(0, len(body), 4096)] + [b"__BlinkSync_Done__ 0\n"]
        reader = connected_reader(LiveFakeShell(chunks))

        rc, text = reader.run_command("dumpsys")

        assert rc == 0
        assert text.encode() == body

    def test_reading_is_linear_in_the_output_size(self):
        """8 MB took ~3.9 s when each 4 KB read searched and copied the whole output so far
        (the 10 s timeout then fell at ~12 MB, the size of a bare dumpsys); now ~0.02 s."""
        body = (b"x" * 99 + b"\n") * 84_000
        chunks = [body[i : i + 4096] for i in range(0, len(body), 4096)] + [b"__BlinkSync_Done__ 0\n"]
        reader = connected_reader(LiveFakeShell(chunks))

        started = time.perf_counter()
        rc, _ = reader.run_command("dumpsys")

        assert rc == 0
        assert time.perf_counter() - started < 1.0

    @pytest.mark.parametrize("split", range(1, 24))
    def test_a_sentinel_split_anywhere_after_a_full_chunk_is_found(self, split):
        tail = b"__BlinkSync_Done__ 42\r\n"
        first = b"y" * 4096 + tail[:split]
        reader = connected_reader(LiveFakeShell([first, tail[split:]]))

        rc, text = reader.run_command("cmd")

        assert rc == 42
        assert text == "y" * 4096


class TestGetNameFromPid:
    def test_strips_trailing_nulls(self):
        reader = make_reader()
        reader.query = lambda cmd: ["com.example.app\x00\x00"]

        name = reader.get_name_from_pid(1234)

        assert name == "com.example.app"

    def test_returns_none_when_query_yields_nothing(self):
        reader = make_reader()
        reader.query = lambda cmd: []
        assert reader.get_name_from_pid(1234) is None


class TestGetPidFromName:
    def test_finds_the_pid_of_an_exact_match(self):
        reader = make_reader()
        reader.query = lambda cmd: ["1234 com.example.app", "5678 com.example.app.other"]

        pid = reader.get_pid_from_name("com.example.app")

        assert pid == 1234

    def test_returns_none_when_nothing_matches_exactly(self):
        reader = make_reader()
        reader.query = lambda cmd: ["5678 com.example.app.other"]

        assert reader.get_pid_from_name("com.example.app") is None


class FakeSock:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class TestCleanupProcess:
    def test_closes_the_logcat_socket_and_clears_reference(self):
        reader = make_reader()
        sock = FakeSock()
        reader._logcat_sock = sock

        reader._cleanup_process()

        assert sock.closed is True
        assert reader._logcat_sock is None

    def test_polite_exit_writes_bytes_and_closes_stdin_before_the_kill(self):
        # SocketShell's stdin takes bytes - FakeStream's bytearray.extend() rejects str the same
        # way, so this fails if the write regresses to str.
        reader = make_reader()
        shell = LiveFakeShell()
        shell.wait = lambda timeout=None: None
        reader._shell = shell

        reader._cleanup_process()

        assert shell.stdin.written == bytearray(b"exit\n")
        assert shell.stdin.closed is True
        assert shell.killed is True
        assert reader._shell is None

    def test_still_kills_when_shell_ignores_polite_exit(self):
        reader = make_reader()
        shell = LiveFakeShell()
        waits = []

        def wait(timeout=None):
            waits.append(timeout)
            raise subprocess.TimeoutExpired("adb shell", timeout)

        shell.wait = wait
        reader._shell = shell

        reader._cleanup_process()

        assert waits == [0.5]
        assert shell.killed is True
        assert reader._shell is None

    @pytest.mark.parametrize("drop_in", ["write", "wait"])
    def test_shell_dropped_by_another_thread_during_cleanup(self, drop_in):
        # A command on another thread (process monitor, time syncer, send_data) hits a dead shell and
        # calls _drop_shell while cleanup is between its polite exit and the kill.
        # This used to end in None.terminate() and then None.pid escaping the reader's finally.
        shell = LiveFakeShell()
        shell.wait = lambda timeout=None: None
        reader = connected_reader(shell)
        reader._logcat_sock = None

        if drop_in == "write":
            write = shell.stdin.write

            def dropping_write(data):
                reader._drop_shell(shell)
                write(data)

            shell.stdin.write = dropping_write
        else:
            shell.wait = lambda timeout=None: reader._drop_shell(shell)

        reader._cleanup_process()  # must not raise

        assert shell.killed is True
        assert reader._shell is None

    def test_cleanup_during_a_shell_restart_does_not_leak_the_new_shell(self):
        # _run on another thread restarts a dead shell; the reader is cleaned up while
        # _start_shell runs. The new shell must not be installed on the closed reader.
        from blinkview.io.adb_reader import AdbShellError

        dead = LiveFakeShell()
        dead.returncode = 1
        reader = connected_reader(dead)
        fresh = LiveFakeShell()

        def start_shell():
            reader._cleanup_process()
            return fresh

        reader._start_shell = start_shell

        with pytest.raises(AdbShellError, match="closed while the shell restarted"):
            reader._ensure_shell()

        assert fresh.killed is True
        assert reader._shell is None
        assert reader._logcat_sock is None


ADB_DEVICES_OUTPUT = """* daemon not running; starting now at tcp:5037
* daemon started successfully
List of devices attached
NZ5HAQLJ5DK7V48T       device usb:1-3 product:garnet_global model:2311DRK48G device:garnet transport_id:4
emulator-5554          device product:sdk_gphone64_x86_64 model:sdk_gphone64_x86_64 device:emu64xa transport_id:1
R58M12345              unauthorized usb:1-1 transport_id:2

"""


class TestParseAdbDevices:
    def test_parses_serials_models_and_states(self):
        from blinkview.utils.adb import parse_adb_devices

        assert parse_adb_devices(ADB_DEVICES_OUTPUT) == [
            ("NZ5HAQLJ5DK7V48T", "2311DRK48G"),
            ("emulator-5554", "sdk gphone64 x86 64"),
            ("R58M12345", "R58M12345 (unauthorized)"),
        ]

    def test_no_devices(self):
        from blinkview.utils.adb import parse_adb_devices

        assert parse_adb_devices("List of devices attached\n\n") == []


@pytest.fixture
def fresh_device_list_cache():
    """The device list is cached across AdbReader instances; start each test without it."""
    AdbReader._reset_device_list_cache()
    yield
    AdbReader._reset_device_list_cache()


@pytest.mark.usefixtures("fresh_device_list_cache")
class TestConfigSchemaDeviceList:
    def test_device_id_lists_connected_devices(self, monkeypatch):
        import blinkview.io.adb_reader as mod

        monkeypatch.setattr(mod, "list_adb_devices", lambda: [("SER1", "Pixel 8"), ("SER2", "x (offline)")])
        prop = AdbReader.get_config_schema()["properties"]["device_id"]

        assert prop["enum"] == ["", "SER1", "SER2"]
        assert prop["enum_tooltips"][1:] == ["Pixel 8", "x (offline)"]
        assert prop["_allow_custom"] is True

    def test_adb_failure_leaves_free_text(self, monkeypatch):
        import blinkview.io.adb_reader as mod

        def boom():
            raise subprocess.TimeoutExpired("adb", 3)

        monkeypatch.setattr(mod, "list_adb_devices", boom)
        prop = AdbReader.get_config_schema()["properties"]["device_id"]

        assert "enum" not in prop


@pytest.mark.usefixtures("fresh_device_list_cache")
class TestDeviceListCache:
    """`adb devices -l` costs ~40 ms (seconds while the server starts or hangs), and the schema
    is built on every construct/hydrate/apply/editor open/save - so the list is reused for
    DEVICE_LIST_TTL_S seconds after a fetch finishes."""

    @pytest.fixture
    def clock(self, monkeypatch):
        import blinkview.io.adb_reader as mod

        now = [1000.0]
        monkeypatch.setattr(mod, "monotonic", lambda: now[0])
        return now

    @pytest.fixture
    def fetches(self, monkeypatch):
        import blinkview.io.adb_reader as mod

        calls = []

        def fake():
            calls.append(1)
            return [(f"SER{len(calls)}", "dev")]

        monkeypatch.setattr(mod, "list_adb_devices", fake)
        return calls

    @staticmethod
    def _enum():
        return AdbReader.get_config_schema()["properties"]["device_id"].get("enum")

    def test_calls_within_the_ttl_share_one_fetch(self, clock, fetches):
        from blinkview.io.adb_reader import DEVICE_LIST_TTL_S

        first = self._enum()
        clock[0] += DEVICE_LIST_TTL_S - 0.1
        AdbReader()  # construction builds the schema too
        AdbReader.hydrate_config({})

        assert len(fetches) == 1
        assert self._enum() == first == ["", "SER1"]

    def test_refetches_after_the_ttl(self, clock, fetches):
        from blinkview.io.adb_reader import DEVICE_LIST_TTL_S

        self._enum()
        clock[0] += DEVICE_LIST_TTL_S

        assert self._enum() == ["", "SER2"]
        assert len(fetches) == 2

    def test_ttl_counts_from_when_the_fetch_finished(self, clock, monkeypatch):
        """A fetch that hung for its whole timeout must not be stale the moment it returns."""
        import blinkview.io.adb_reader as mod
        from blinkview.io.adb_reader import DEVICE_LIST_TTL_S

        calls = []

        def slow():
            calls.append(1)
            clock[0] += 3.0  # the 3 s timeout
            return [("SER", "dev")]

        monkeypatch.setattr(mod, "list_adb_devices", slow)
        self._enum()
        clock[0] += DEVICE_LIST_TTL_S - 0.1
        self._enum()

        assert len(calls) == 1

    def test_failure_is_cached_too_then_retried(self, clock, monkeypatch):
        """A hanging adb (3 s timeout per call) must not cost 3 s on every schema build."""
        import blinkview.io.adb_reader as mod
        from blinkview.io.adb_reader import DEVICE_LIST_TTL_S

        calls = []

        def flaky():
            calls.append(1)
            if len(calls) == 1:
                raise subprocess.TimeoutExpired("adb", 3)
            return [("SER", "dev")]

        monkeypatch.setattr(mod, "list_adb_devices", flaky)

        assert self._enum() is None
        assert self._enum() is None
        assert len(calls) == 1

        clock[0] += DEVICE_LIST_TTL_S
        assert self._enum() == ["", "SER"]

    def test_concurrent_callers_share_one_fetch(self, monkeypatch):
        import threading

        import blinkview.io.adb_reader as mod

        calls = []
        release = threading.Event()

        def slow():
            calls.append(1)
            release.wait(2)
            return [("SER", "dev")]

        monkeypatch.setattr(mod, "list_adb_devices", slow)
        results = []
        threads = [threading.Thread(target=lambda: results.append(self._enum())) for _ in range(4)]
        for t in threads:
            t.start()
        time.sleep(0.1)
        release.set()
        for t in threads:
            t.join()

        assert len(calls) == 1
        assert results == [["", "SER"]] * 4

    def test_schema_callers_cannot_mutate_the_cached_list(self, fetches):
        AdbReader.get_config_schema()["properties"]["device_id"]["enum"].append("junk")

        assert self._enum() == ["", "SER1"]
