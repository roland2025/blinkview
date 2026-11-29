# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import shlex
import socket
import struct
import subprocess

import numpy as np

from blinkview.core import dtypes
from blinkview.io.adb_reader import RETRY_BACKOFF_MAX_S, RETRY_BACKOFF_START_S, SENTINEL, AdbReader
from blinkview.io.BaseReader import DeviceFactory
from blinkview.io.batch_feeder import BatchFeeder
from blinkview.utils.adb import (
    SHELL_ID_CLOSE_STDIN,
    SHELL_ID_STDIN,
    AdbServerError,
    ShellProtocolDemux,
    adb_exec_command,
    detect_adb_path,
    open_adb_service,
)

# Must match AdbReader.open(): the decode_adb_long_frame decoder and the time syncer expect this format.
LOGCAT_ARGS = ["logcat", "-v", "long", "-v", "monotonic", "-v", "nsec", "-T", "1"]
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
    """A persistent device shell on a socket to the adb server, in place of an `adb shell`
    subprocess. It has the parts of subprocess.Popen that AdbReader drives (stdin.write/flush/
    close, stdout.read1, poll, returncode, kill, terminate, wait, pid), so AdbReader._run's
    sentinel, timeout and restart handling work on it unchanged. kill() and terminate() close the
    socket, which ends a read blocked on another thread, as killing the process ends its pipe."""

    pid = -1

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

    terminate = kill


@DeviceFactory.register("adb_socket")
class AdbSocketReader(AdbReader):
    __doc__ = """Android logcat and device commands straight over the adb server's socket, without adb.exe processes.

* Same settings, commands, process-name lookups and time sync as the ADB source.
* Reads time out, so a quiet stream still flushes its last lines after `delay`, and stopping
  does not wait for the next log line.
* Commands run on a persistent shell on its own socket; the adb server is started if it is not running."""

    # Pings the BlinkSync app over its own socket instead of `am broadcast` + a logcat pong
    time_syncer_type = "adb_socket_time_syncer"

    # self._process holds the logcat socket and self._shell a SocketShell here. AdbReader only
    # checks _process for None (connected); every method that touches it as a subprocess is
    # overridden below.

    def __init__(self):
        super().__init__()
        # Set by open(): the shell-protocol demuxer, or None on the raw exec: fallback
        self._demux: ShellProtocolDemux | None = None

    def run(self):
        stop_is_set = self._stop_event.is_set
        stop_wait = self._stop_event.wait
        time_ns = self.shared.time_ns
        logger = self.logger

        current_backoff_s = RETRY_BACKOFF_START_S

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
                if self._process is None:
                    # Hand on what the last connection delivered: nothing else would while the device is gone
                    flush()
                    if self.open() is None:
                        stop_wait(self._retry_delay_s(time_ns(), current_backoff_s))
                        current_backoff_s = min(current_backoff_s * 1.5, RETRY_BACKOFF_MAX_S)
                        continue

                    current_backoff_s = RETRY_BACKOFF_START_S
                    recv_into = self._process.recv_into
                    demux_feed = self._demux.feed if self._demux is not None else None

                try:
                    bytes_read = recv_into(recv_buffer)
                    now = time_ns()

                    if bytes_read == 0:
                        # The server closed the stream: the device went away, adbd restarted or logcat exited
                        exit_code = self._demux.exit_code if self._demux is not None else None
                        logger.warning("ADB logcat stream ended (exit code %s). Reconnecting...", exit_code)
                        self._cleanup_process()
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
                    stop_wait(0.5)
                    continue

                maybe_flush(now)

        except Exception as e:
            logger.exception("Fatal error in ADB socket reader loop", exc=e)
        finally:
            if feeder is not None:
                feeder.close()
            self._cleanup_process()

    def open(self):
        now_ns = self.shared.time_ns()

        try:
            base_cmd = [detect_adb_path()]
            if self.device_id:
                base_cmd.extend(["-s", self.device_id])
            self._base_cmd = base_cmd
            self._connect_network_device()

            # The persistent shell serves send/query and the process monitor, as on the ADB source. base_cmd is
            # kept for reset_device() and AdbReader's shell restart, which passes it to _start_shell.
            self._shell = self._start_shell(base_cmd)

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
            self._process = sock

            self.logger.info("ADB Connected (adb server socket)")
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

    def _start_shell(self, base_cmd: list[str]) -> SocketShell:
        """A persistent shell on the adb server socket (base_cmd is unused: no adb.exe). Raises
        AdbServerError when the device is missing, as `adb shell` exiting does on the ADB source."""
        self.logger.debug("Opening ADB shell socket...")
        return SocketShell(open_adb_service(SHELL_SERVICE, self.device_id))

    def _command_line(self, cmd: str) -> bytes:
        """As AdbReader's, but `(eval '<cmd>')` in place of `sh -c '<cmd>'`: the persistent shell only
        parses a quoted word, and eval parses and runs the command in a forked subshell, so a syntax
        error, `exit` or a stdin reader still cannot reach the persistent shell - without starting a
        new sh per command (emulator: `echo` 6.3 -> 2.2 ms, the time-sync `am broadcast` 21.8 -> 17.5 ms).
        The subshell sees the persistent shell's unexported variables, which sh -c would not; nothing
        sets any."""
        return f"(eval {shlex.quote(cmd.rstrip())}) </dev/null 2>&1; echo {SENTINEL.decode()} $?\n".encode()

    def _cleanup_process(self):
        """Closes the logcat socket, then the shell as AdbReader does."""
        sock, self._process = self._process, None
        if sock is not None:
            self.logger.debug("Closing ADB logcat socket...")
            try:
                sock.close()
            except OSError:
                pass
        super()._cleanup_process()
