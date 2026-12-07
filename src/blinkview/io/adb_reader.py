# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import re
import shlex
import socket
import struct
import subprocess
from threading import Event, Lock, Timer
from time import monotonic

import numpy as np

from blinkview.core import dtypes
from blinkview.core.configurable import configuration_property, override_property
from blinkview.io.adb_process_monitor import AdbProcessMonitor
from blinkview.io.BaseReader import BaseReader, DeviceFactory
from blinkview.io.batch_feeder import BatchFeeder
from blinkview.utils.adb import (
    SHELL_ID_CLOSE_STDIN,
    SHELL_ID_STDIN,
    AdbServerError,
    ShellProtocolDemux,
    adb_connect,
    adb_exec_command,
    is_network_serial,
    list_adb_devices,
    open_adb_service,
)

# Ends every command's output on the persistent shell, followed by the command's exit code.
SENTINEL = b"__BlinkSync_Done__"
# Needs the digits: a shell that echoes its input would otherwise match on "echo ... $?".
_SENTINEL_RE = re.compile(re.escape(SENTINEL) + rb" (\d+)\r?\n")
# Bytes of the output already read that each new chunk's search starts back from: a sentinel
# line split across two reads is still found. Covers the sentinel, any exit code and the CRLF.
_SENTINEL_OVERLAP = len(SENTINEL) + 16
# How long one command may run before the shell is killed (ps -A on a phone takes ~0.1 s).
QUERY_TIMEOUT_S = 10.0
# How long the config schema reuses one `adb devices -l` result (see AdbReader._connected_devices).
DEVICE_LIST_TTL_S = 5.0
# Reconnect attempts after a failed open, or a logcat that ended within STREAM_STABLE_S:
# 1 s, growing x1.5 up to the cap.
RETRY_BACKOFF_START_S = 1.0
RETRY_BACKOFF_MAX_S = 5.0
# A logcat stream that lived this long was a working connection: the backoff starts over. A
# shorter one (bad `filters` or `logcat_args` make logcat exit at once) waits the backoff, or
# each pass would reopen both sockets, rerun `ps -A` and log a WARNING in a tight loop.
STREAM_STABLE_S = 5.0
# A network device (host:port) that has been away this long is only retried every
# NETWORK_SLOW_RETRY_S: a Wi-Fi blip reconnects on the ladder above, while a phone that left the
# network would otherwise cost an `adb connect` that hangs for its whole timeout every few seconds.
NETWORK_SLOW_RETRY_AFTER_S = 60.0
NETWORK_SLOW_RETRY_S = 30.0

# The decode_adb_long_frame decoder and the time syncers expect this format. Epoch, not monotonic:
# logd stamps entries with realtime and `-v monotonic` converts them with an offset a long-running logcat
# never updates, so every suspend after it starts put all later rows that much later (+252 s after 5 h
# on a phone). The time syncer maps realtime from the pong instead.
LOGCAT_ARGS = ["logcat", "-v", "long", "-v", "epoch", "-v", "nsec", "-T", "1"]
# The service `adb logcat` itself uses. Raw "exec:" needs no demuxing but adbd sends it at under half
# the rate (a full `logcat -d` on the emulator: ~3 MB/s against ~6-7 MB/s), so it is only the fallback
# for a device without the shell protocol (before Android 7).
LOGCAT_SERVICE = "shell,v2,raw:"
FALLBACK_LOGCAT_SERVICE = "exec:"
RECV_BUFFER_BYTES = 65536
# The read timeout is half the batch delay, so a quiet stream's last batch leaves at most ~1.5x
# delay after its first row; this floor keeps delay=0 from spinning.
MIN_READ_TIMEOUT_S = 0.005
# An interactive sh without a PTY: commands go in as stdin packets, output comes back demuxed.
SHELL_SERVICE = "shell,v2,raw:"
_PACKET_HEADER = struct.Struct("<BI")


class AdbShellError(RuntimeError):
    """A command could not be run on the device's shell; the message says why."""


def _shorten(text: str, limit: int = 80) -> str:
    text = text.strip()
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _kill_quietly(shell: "SocketShell"):
    try:
        shell.kill()
    except Exception:
        pass


class _ShellStdin:
    def __init__(self, shell: "SocketShell"):
        self._shell = shell

    def write(self, data: bytes):
        self._shell._sock.sendall(_PACKET_HEADER.pack(SHELL_ID_STDIN, len(data)) + data)

    def flush(self):
        pass

    def close(self):
        """Ends the shell's input, as closing a pipe would: sh then exits and the server ends the stream."""
        self._shell._sock.sendall(_PACKET_HEADER.pack(SHELL_ID_CLOSE_STDIN, 0))


class _ShellStdout:
    def __init__(self, shell: "SocketShell"):
        self._shell = shell

    def read1(self, size: int) -> bytes:
        return self._shell._read1(size)


class SocketShell:
    """A persistent device shell on a socket to the adb server. It has the subprocess.Popen-like
    surface _run_text drives (stdin.write/flush/close, stdout.read1, poll, returncode, kill,
    wait). kill() closes the socket, which ends a read blocked on another thread."""

    def __init__(self, sock: socket.socket):
        sock.settimeout(None)
        self._sock = sock
        self._demux = ShellProtocolDemux()
        self._buf = bytearray(RECV_BUFFER_BYTES)
        self._view = memoryview(self._buf)
        self._out = bytearray()
        self.returncode: int | None = None
        self.stdin = _ShellStdin(self)
        self.stdout = _ShellStdout(self)

    def _collect(self, start: int, end: int):
        self._out += self._view[start:end]

    def _read1(self, size: int) -> bytes:
        """Up to `size` bytes of output, blocking until there is some; b"" once the shell ended."""
        while not self._out:
            if self.returncode is not None:
                return b""
            n = self._sock.recv_into(self._buf)
            if n == 0:
                exit_code = self._demux.exit_code
                self.returncode = exit_code if exit_code is not None else -1
                return b""
            self._demux.feed(self._buf, n, self._collect)
        chunk = bytes(self._out[:size])
        del self._out[:size]
        return chunk

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        """Reads (and drops) output until the shell ends; TimeoutExpired after `timeout` seconds."""
        if self.returncode is not None:
            return self.returncode
        try:
            self._sock.settimeout(timeout)
            while self._read1(RECV_BUFFER_BYTES):
                pass
        except socket.timeout:
            raise subprocess.TimeoutExpired("adb shell (socket)", timeout)
        except OSError:
            self.returncode = -1
        return self.returncode

    def kill(self):
        if self.returncode is None:
            self.returncode = -1
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._sock.close()


@DeviceFactory.register("adb")
@configuration_property(
    "device_id",
    type="string",
    default="",
    description="Optional: The specific device serial number to connect to (equivalent to adb -s <device_id>). "
    "Leave empty to use the default/only connected device. An address with a port (192.168.1.23:5555, "
    "adb over Wi-Fi or Tailscale) is connected with `adb connect` first, each time the source connects.",
)
@configuration_property(
    "filters",
    type="string",
    default="",
    description="Logcat filters, e.g., 'MyApp:D *:S' to see only Debug logs for MyApp and silence everything else.",
)
@configuration_property(
    "logcat_args",
    type="string",
    default="",
    description="Additional arguments for logcat formatting (e.g., '-v color', '-v long').",
)
@configuration_property(
    "delay",
    type="integer",
    default=100,
    description="The maximum time (in milliseconds) to hold incoming bytes before flushing a batch downstream. Balances latency against throughput efficiency.",
)
@override_property(
    "logging",
    hidden=False,
    required=True,
    default={"enabled": True, "processor": {"type": "binary"}},
    description="Record the incoming bytes to a session file. The file is not a plain byte dump and not text: each received chunk is stored as a timestamped header followed by its bytes.",
)
class AdbReader(BaseReader):
    __doc__ = """Android logcat and device commands over the adb server's socket.

* Streams logcat from a connected Android device or emulator, with logcat filters and formatting set here.
* Commands run on a persistent shell on its own socket; process names and time sync use it too.
* Reads time out, so a quiet stream still flushes its last lines after `delay`, and stopping
  does not wait for the next log line.
* Starts the adb server when it is not running; no adb.exe process per stream or shell."""

    # Pings the BlinkSync app over its localabstract:blinksync socket
    time_syncer_type = "adb_socket_time_syncer"

    type: str
    device_id: str
    filters: str
    logcat_args: str
    delay: int

    def __init__(self):
        super().__init__()

        self.logging_type = "default"
        self.logging_processor = "text"  # ADB is mostly text

        self._logcat_sock: socket.socket | None = None
        # Set by open(): the shell-protocol demuxer, or None on the raw exec: fallback
        self._demux: ShellProtocolDemux | None = None

        self._shell: SocketShell | None = None  # The persistent command shell
        self._shell_lock = Lock()  # held by _run for a whole command
        # Held only to read and swap _shell / _logcat_sock together, never across I/O, so that
        # _cleanup_process stays fast while a command holds _shell_lock
        self._shell_state_lock = Lock()

        self._syncer = None

        self.sleep_offset_ns = 0

        self._last_error_log_ns = 0
        # When the device stopped answering (0 while connected), for _retry_delay_s
        self._away_since_ns = 0
        self._slow_retry = False

        # Counts the connections that came up, so the process monitor names the running
        # processes again after a reconnect (the device may have rebooted)
        self.connection_epoch = 0
        # pipeline (parser) -> the AdbProcessMonitor attached to it
        self._process_monitors: dict = {}
        self._process_monitors_lock = Lock()

    def subscribe(self, subscriber):
        """Also attaches a process monitor to a pipeline that subscribes, so its rows' PIDs get
        names (io/adb_process_monitor.py)."""
        super().subscribe(subscriber)
        from blinkview.parsers.parser import BaseParser  # parsers import io: not at module level

        if not isinstance(subscriber, BaseParser):
            return
        with self._process_monitors_lock:
            if subscriber not in self._process_monitors:
                self._process_monitors[subscriber] = AdbProcessMonitor.attach(subscriber, self)

    def unsubscribe(self, subscriber):
        super().unsubscribe(subscriber)
        with self._process_monitors_lock:
            monitor = self._process_monitors.pop(subscriber, None)
        if monitor is not None:
            monitor.detach()

    def clear_all_links(self):
        super().clear_all_links()
        with self._process_monitors_lock:
            monitors = list(self._process_monitors.values())
            self._process_monitors.clear()
        for monitor in monitors:
            monitor.detach()

    # Shared by every AdbReader: (devices or None when adb failed, monotonic time the fetch ended)
    _device_list_lock = Lock()
    _device_list: list[tuple[str, str]] | None = None
    _device_list_at: float | None = None

    @classmethod
    def _connected_devices(cls) -> list[tuple[str, str]] | None:
        """`adb devices -l`, reused for DEVICE_LIST_TTL_S after a fetch finishes. The schema is
        built on every construct, hydrate, apply, editor open and save (on the UI or MCP
        thread), and one fetch costs ~40 ms - seconds while the adb server starts, up to the
        3 s timeout when adb hangs, so a failure is cached too. Concurrent callers wait for
        the one fetch in progress rather than starting their own."""
        with cls._device_list_lock:
            at = cls._device_list_at
            if at is None or monotonic() - at >= DEVICE_LIST_TTL_S:
                try:
                    cls._device_list = list_adb_devices()
                except Exception:
                    # adb missing, server slow to start, etc.
                    cls._device_list = None
                cls._device_list_at = monotonic()
            return cls._device_list

    @classmethod
    def _reset_device_list_cache(cls):
        with cls._device_list_lock:
            cls._device_list = None
            cls._device_list_at = None

    @classmethod
    def get_config_schema(cls) -> dict:
        schema = super().get_config_schema()

        devices = cls._connected_devices()
        if devices is None:
            return schema  # leave device_id as free text

        if "device_id" in schema["properties"]:
            prop = schema["properties"]["device_id"]
            prop["enum"] = [""] + [serial for serial, _ in devices]
            prop["enum_tooltips"] = ["Default / only connected device"] + [desc for _, desc in devices]
            prop["_allow_custom"] = True

        return schema

    def run(self):
        stop_is_set = self._stop_event.is_set
        stop_wait = self._stop_event.wait
        time_ns = self.shared.time_ns
        logger = self.logger

        current_backoff_s = RETRY_BACKOFF_START_S
        stream_opened_ns = 0

        recv_buffer = bytearray(RECV_BUFFER_BYTES)
        data_view = np.frombuffer(recv_buffer, dtype=dtypes.BYTE)

        feeder = None

        try:
            feeder = BatchFeeder(self, msg_size_bytes=64, default_buffer_bytes=RECV_BUFFER_BYTES)
            push_view = feeder.push_view
            maybe_flush = feeder.maybe_flush
            flush = feeder.flush

            now = 0

            def push_range(start, end):
                # One row per packet payload (or piece of one), stamped with its read's time
                push_view(now, data_view[start:], end - start)

            while not stop_is_set():
                if self._logcat_sock is None:
                    # Hand on what the last connection delivered: nothing else would while the device is gone
                    flush()
                    if self.open() is None:
                        stop_wait(self._retry_delay_s(time_ns(), current_backoff_s))
                        current_backoff_s = min(current_backoff_s * 1.5, RETRY_BACKOFF_MAX_S)
                        continue

                    stream_opened_ns = time_ns()
                    recv_into = self._logcat_sock.recv_into
                    demux_feed = self._demux.feed if self._demux is not None else None

                try:
                    bytes_read = recv_into(recv_buffer)
                    now = time_ns()

                    if bytes_read == 0:
                        # The server closed the stream: the device went away, adbd restarted or logcat exited
                        exit_code = self._demux.exit_code if self._demux is not None else None
                        self._cleanup_process()
                        lived_s = (now - stream_opened_ns) / 1e9
                        if lived_s >= STREAM_STABLE_S:
                            logger.warning("ADB logcat stream ended (exit code %s). Reconnecting...", exit_code)
                            current_backoff_s = RETRY_BACKOFF_START_S
                        else:
                            logger.warning(
                                "ADB logcat stream ended after %.1f s (exit code %s). Reconnecting in %.1f s...",
                                lived_s,
                                exit_code,
                                current_backoff_s,
                            )
                            stop_wait(current_backoff_s)
                            current_backoff_s = min(current_backoff_s * 1.5, RETRY_BACKOFF_MAX_S)
                        continue

                    if demux_feed is not None:
                        demux_feed(recv_buffer, bytes_read, push_range)
                    else:
                        push_view(now, data_view, bytes_read)

                except socket.timeout:
                    # Nothing arrived: lets a batch that has waited out its delay go
                    now = time_ns()
                except Exception as e:
                    logger.error("ADB logcat socket read error: %s", e)
                    self._cleanup_process()
                    if (time_ns() - stream_opened_ns) / 1e9 >= STREAM_STABLE_S:
                        current_backoff_s = RETRY_BACKOFF_START_S
                    stop_wait(0.5)
                    continue

                maybe_flush(now)

        except Exception as e:
            logger.exception("Fatal error in ADB reader loop", exc=e)
        finally:
            if feeder is not None:
                feeder.close()
            self._cleanup_process()

    def open(self):
        now_ns = self.shared.time_ns()

        try:
            self._connect_network_device()

            # The persistent shell serves send/query, the process monitor and the time syncer
            self._shell = self._start_shell()

            args = list(LOGCAT_ARGS)
            if self.logcat_args:
                args.extend(self.logcat_args.split())
            if self.filters:
                args.extend(self.filters.split())
            command = adb_exec_command(args)

            self.logger.debug("Opening ADB logcat socket: %s%s", LOGCAT_SERVICE, command)
            try:
                sock = open_adb_service(LOGCAT_SERVICE + command, self.device_id)
                self._demux = ShellProtocolDemux()
            except AdbServerError as e:
                self.logger.info("Shell protocol refused (%s); reading logcat over %s", e, FALLBACK_LOGCAT_SERVICE)
                sock = open_adb_service(FALLBACK_LOGCAT_SERVICE + command, self.device_id)
                self._demux = None
            sock.settimeout(max(self.delay / 2000.0, MIN_READ_TIMEOUT_S))
            self._logcat_sock = sock

            self.logger.info("ADB Connected")
            self._connected()
            return sock

        except Exception as e:
            # ERROR at most every 30 s while the device stays away
            if (now_ns - self._last_error_log_ns) > 30_000_000_000:
                self.logger.error("ADB Connection failed: %s", e)
                self._last_error_log_ns = now_ns
            else:
                self.logger.debug("Retrying ADB... (%s)", e)

            self._cleanup_process()
            return None

    def _connect_network_device(self):
        """For a device_id like 192.168.1.23:5555 (adb over Wi-Fi or Tailscale), has the adb
        server connect to it first, as `adb connect` does. The server forgets such a device when
        it restarts, and the source would otherwise wait for someone to reconnect it by hand.
        Raises ConnectionError when it can't connect: nothing after it could reach the device."""
        if not is_network_serial(self.device_id):
            return
        try:
            answer = adb_connect(self.device_id)
        except Exception as e:
            raise ConnectionError(f"adb connect {self.device_id}: {e}") from e
        if answer.startswith("connected"):
            self.logger.info("adb %s", answer)

    def _connected(self):
        """open() succeeded: the next failure logs an ERROR at once and retries from the start."""
        self._last_error_log_ns = 0
        self._away_since_ns = 0
        self._slow_retry = False
        self.connection_epoch += 1

    def _retry_delay_s(self, now_ns: int, backoff_s: float) -> float:
        """How long to wait after a failed open() at now_ns: backoff_s, or NETWORK_SLOW_RETRY_S
        once a network device has been away for NETWORK_SLOW_RETRY_AFTER_S. Logs the wait."""
        if self._away_since_ns == 0:
            self._away_since_ns = now_ns
        away_s = (now_ns - self._away_since_ns) / 1e9

        if is_network_serial(self.device_id) and away_s >= NETWORK_SLOW_RETRY_AFTER_S:
            if not self._slow_retry:
                self._slow_retry = True
                self.logger.info(
                    "%s has not answered for %.0f s. Retrying every %.0f s...",
                    self.device_id,
                    away_s,
                    NETWORK_SLOW_RETRY_S,
                )
            return NETWORK_SLOW_RETRY_S

        if backoff_s >= RETRY_BACKOFF_MAX_S:
            self.logger.debug("Device not found. Retrying every %.1fs...", backoff_s)
        else:
            self.logger.info("Device not found. Retrying in %.1fs...", backoff_s)
        return backoff_s

    def _start_shell(self) -> SocketShell:
        """The persistent shell that send_data() and query() write their commands to. Raises
        AdbServerError when the device is missing."""
        self.logger.debug("Opening ADB shell socket...")
        return SocketShell(open_adb_service(SHELL_SERVICE, self.device_id))

    @property
    def is_connected(self) -> bool:
        """True while the logcat stream is open. The command shell is left out: a command that
        times out drops it, and the next command starts a new one (_ensure_shell), so the
        process monitor and the time syncer must not wait for the shell before they ask.
        A property, like BaseReader's: the stall watchdog reads it without calling it."""
        return bool(self.enabled and self._logcat_sock is not None)

    def _cleanup_process(self):
        """Closes the logcat socket and the persistent command shell.

        Both are taken out of the reader once, under the short _shell_state_lock, and only the
        local copies are touched after that: a command running on another thread (the process monitor,
        the time syncer, send_data) may drop the shell meanwhile, and _ensure_shell sees the
        cleared _logcat_sock and does not install a restarted shell. _shell_lock is not taken: a
        command holds it for up to QUERY_TIMEOUT_S, and killing the shell here is what ends it.
        """
        with self._shell_state_lock:
            sock, self._logcat_sock = self._logcat_sock, None
            shell, self._shell = self._shell, None

        if sock is not None:
            self.logger.debug("Closing ADB logcat socket...")
            try:
                sock.close()
            except OSError:
                pass

        if shell is not None:
            self.logger.debug("Closing persistent ADB shell...")
            # Exit politely first so adbd ends the remote session, then close the socket regardless
            try:
                shell.stdin.write(b"exit\n")
                shell.stdin.close()
                shell.wait(timeout=0.5)
            except Exception:
                pass
            _kill_quietly(shell)

    def reset_device(self):
        """
        Triggers a soft reboot of the connected Android device via ADB.
        """
        try:
            self.logger.info("Triggering ADB reboot...")
            cmd = ["adb"]
            if self.device_id:
                cmd.extend(["-s", self.device_id])
            cmd.append("reboot")

            subprocess.run(cmd, check=True)
            self.logger.info("Reboot command sent.")
        except Exception as e:
            self.logger.error("Failed to reboot device: %s", e)

    def send_data(self, data: str):
        """
        Runs `data` as a shell command on the device (like `adb shell <data>`) and waits for it
        to finish, so all its output is consumed before the next command.

        Raises AdbShellError, after logging why, when the command could not be delivered or
        exited non-zero.
        """
        rc, lines = self._run(data)
        if rc != 0:
            detail = lines[-1] if lines else "no output"
            self.logger.warning("send: %r exited with %s: %s", _shorten(data), rc, detail)
            raise AdbShellError(f"command exited with {rc}: {detail}")

    def run_command(self, cmd: str) -> tuple[int, str]:
        """Runs `cmd` like send_data and returns (exit code, its output with stdout and stderr
        together), for callers that show the command's own answer, such as the MCP `send`. A
        non-zero exit is returned, not raised; AdbShellError only when the command could not
        be run."""
        return self._run_text(cmd)

    def query(self, cmd: str) -> list[str]:
        """The output lines of `cmd`, for BlinkView's own lookups (ps, /proc): [] when not
        connected or the shell failed, which is logged. Never raises."""
        try:
            return self._run(cmd)[1]
        except AdbShellError as e:
            self.logger.debug("query %r failed: %s", _shorten(cmd), e)
            return []

    def _run(self, cmd: str, timeout_s: float = QUERY_TIMEOUT_S) -> tuple[int, list[str]]:
        """Runs `cmd` as _run_text does and returns (exit code, the non-blank output lines,
        stripped)."""
        rc, body = self._run_text(cmd, timeout_s)
        return rc, [line.strip() for line in body.splitlines() if line.strip()]

    def _run_text(self, cmd: str, timeout_s: float = QUERY_TIMEOUT_S) -> tuple[int, str]:
        """Runs `cmd` on the persistent shell and returns (exit code, output text).

        The command runs isolated (see _command_line) with stdin from /dev/null, so nothing in it
        reaches the persistent shell's parser or input: a trailing newline (the MCP `send` and watch
        buttons add one), a syntax error or `exit` would otherwise make the non-interactive
        shell exit, and a command reading stdin would eat the sentinel. A shell that died
        anyway is restarted; when the write itself failed the command never ran and is retried
        once. Raises AdbShellError, after logging it, when the command can't be run."""
        wire = self._command_line(cmd)

        with self._shell_lock:
            for attempt in range(2):
                shell = self._ensure_shell()
                try:
                    shell.stdin.write(wire)
                    shell.stdin.flush()
                    break
                except (OSError, ValueError) as e:
                    # The socket is closed: the shell is gone, the command never left this PC
                    self.logger.warning("ADB shell socket is closed (%s); restarting the shell", e)
                    self._drop_shell(shell)
            else:
                raise self._fail("could not write to a fresh ADB shell")

            # A shell that stops answering is killed, which ends the read below with EOF
            timed_out = Event()

            def on_timeout():
                timed_out.set()
                _kill_quietly(shell)

            timer = Timer(timeout_s, on_timeout)
            timer.daemon = True
            timer.start()
            # Searching only the new chunk (plus the overlap) and appending in place: searching the
            # whole output and copying it on every 4 KB read made a big output (dumpsys) quadratic,
            # long enough to hit the timeout.
            output = bytearray()
            search_from = 0
            try:
                while True:
                    match = _SENTINEL_RE.search(output, search_from)
                    if match:
                        break
                    chunk = shell.stdout.read1(4096)
                    if not chunk:
                        break
                    search_from = max(0, len(output) - _SENTINEL_OVERLAP)
                    output += chunk
            except (OSError, ValueError):
                match = None
            finally:
                timer.cancel()

            if match is None:
                self._drop_shell(shell)
                if timed_out.is_set():
                    raise self._fail(f"no reply to {_shorten(cmd)!r} within {timeout_s:.0f}s; the ADB shell was killed")
                tail = output.decode(errors="replace").strip().splitlines()
                detail = tail[-1] if tail else "no output"
                raise self._fail(f"ADB shell ended before {_shorten(cmd)!r} finished ({detail})")

            return int(match.group(1)), output[: match.start()].decode(errors="replace")

    def _command_line(self, cmd: str) -> bytes:
        """The line _run writes to the persistent shell for `cmd`, then the sentinel with the exit
        code. `(eval '<cmd>')`: the persistent shell only parses a quoted word, and eval parses and
        runs the command in a forked subshell, so a syntax error, `exit` or a stdin reader still
        cannot reach the persistent shell - without starting a new sh per command as `sh -c` would
        (emulator: `echo` 6.3 -> 2.2 ms, the time-sync `am broadcast` 21.8 -> 17.5 ms). The subshell
        sees the persistent shell's unexported variables, which sh -c would not; nothing sets any."""
        return f"(eval {shlex.quote(cmd.rstrip())}) </dev/null 2>&1; echo {SENTINEL.decode()} $?\n".encode()

    def _ensure_shell(self) -> SocketShell:
        """The live persistent shell, restarted if it exited. Call with _shell_lock held."""
        shell = self._shell
        if shell is not None and shell.poll() is None:
            return shell
        if shell is not None:
            self.logger.warning("ADB shell had exited (code %s); restarting it", shell.returncode)
            self._drop_shell(shell)
        logcat_sock = self._logcat_sock
        if logcat_sock is None:
            raise self._fail("ADB source is not connected")
        try:
            shell = self._start_shell()
        except Exception as e:
            raise self._fail(f"could not restart the ADB shell: {e}")
        # _cleanup_process may have run while the shell started: installing it then would leak it
        with self._shell_state_lock:
            still_open = self._logcat_sock is logcat_sock
            if still_open:
                self._shell = shell
        if not still_open:
            _kill_quietly(shell)
            raise self._fail("ADB source closed while the shell restarted")
        self.logger.info("ADB shell restarted")
        return shell

    def _drop_shell(self, shell: SocketShell):
        with self._shell_state_lock:
            if self._shell is shell:
                self._shell = None
        _kill_quietly(shell)

    def _fail(self, message: str) -> "AdbShellError":
        self.logger.error("ADB send failed: %s", message)
        return AdbShellError(message)

    def get_name_from_pid(self, pid: int) -> str | None:
        """
        Reads /proc/[pid]/cmdline to find the package name.
        """
        # cmdline contains the name followed by a null byte (\0)
        # 'tr' or 'cat' works, but cat is standard.
        res = self.query(f"cat /proc/{pid}/cmdline")

        if res:
            # Android processes often have the name as the first null-terminated string.
            # We strip any trailing null characters.
            name = res[0].strip("\x00")
            if name:
                return name
        return None

    def get_pid_from_name(self, package_name: str) -> int | None:
        """
        Uses 'ps' to find the PID of a specific package.
        """
        # -A: all processes
        # -o PID,NAME: only return the columns we care about
        # grep: find our specific package
        lines = self.query(f"ps -A -o PID,NAME | grep {package_name}")

        for line in lines:
            parts = line.split()
            if len(parts) >= 2:
                try:
                    # In 'PID NAME' format, PID is index 0
                    pid = int(parts[0])
                    name = parts[1]

                    # Ensure it's an exact match, not just a substring
                    if name == package_name:
                        return pid
                except ValueError:
                    continue
        return None
