# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import os
import re
import shlex
import subprocess
from threading import Event, Lock, Timer
from time import monotonic, sleep

from blinkview.core.configurable import configuration_property, override_property
from blinkview.io.adb_process_monitor import AdbProcessMonitor
from blinkview.io.BaseReader import BaseReader, DeviceFactory
from blinkview.io.batch_feeder import BatchFeeder
from blinkview.utils.adb import adb_connect, detect_adb_path, is_network_serial, list_adb_devices

# Ends every command's output on the persistent shell, followed by the command's exit code.
SENTINEL = b"__BlinkSync_Done__"
# Needs the digits: a shell that echoes its input would otherwise match on "echo ... $?".
_SENTINEL_RE = re.compile(re.escape(SENTINEL) + rb" (\d+)\r?\n")
# How long one command may run before the shell is killed (ps -A on a phone takes ~0.1 s).
QUERY_TIMEOUT_S = 10.0
# How long the config schema reuses one `adb devices -l` result (see AdbReader._connected_devices).
DEVICE_LIST_TTL_S = 5.0
# Reconnect attempts after a failed open: 1 s, growing x1.5 up to the cap.
RETRY_BACKOFF_START_S = 1.0
RETRY_BACKOFF_MAX_S = 5.0
# A network device (host:port) that has been away this long is only retried every
# NETWORK_SLOW_RETRY_S: a Wi-Fi blip reconnects on the ladder above, while a phone that left the
# network would otherwise cost an `adb connect` that hangs for its whole timeout every few seconds.
NETWORK_SLOW_RETRY_AFTER_S = 60.0
NETWORK_SLOW_RETRY_S = 30.0


class AdbShellError(RuntimeError):
    """A command could not be run on the device's shell; the message says why."""


def _shorten(text: str, limit: int = 80) -> str:
    text = text.strip()
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _kill_quietly(proc: subprocess.Popen):
    try:
        proc.kill()
    except Exception:
        pass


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
# @configuration_property(
#     "clear_log",
#     type="boolean",
#     default=False,
#     description="If true, executes 'adb logcat -c' to clear the device log buffer before streaming begins.",
# )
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
    __doc__ = """The primary data ingestion source for Android ADB logcat streams.

* Streams real-time text output from a connected Android device or emulator.
* Supports standard logcat filtering and formatting directly via properties.
* Capable of flushing device logs prior to connection for a clean slate.
* Safely manages the background ADB subprocess to prevent zombie processes.

This reader batches incoming standard output using unbuffered OS reads (`read1`), 
ensuring high throughput without pipeline stalls."""

    time_syncer_type = "adb_time_syncer"

    type: str
    device_id: str
    filters: str
    logcat_args: str
    clear_log: bool
    delay: int

    def __init__(self):
        super().__init__()

        self.logging_type = "default"
        self.logging_processor = "text"  # ADB is mostly text

        self._process = None

        self._shell = None  # The persistent command shell
        self._shell_lock = Lock()  # held by _run for a whole command
        # Held only to read and swap _shell / _process together, never across I/O, so that
        # _cleanup_process stays fast while a command holds _shell_lock
        self._shell_state_lock = Lock()
        self._base_cmd: list[str] | None = None  # adb [-s serial], to restart the shell with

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
        # Setup and Localize Lookups
        stop_is_set = self._stop_event.is_set
        time_ns = self.shared.time_ns
        logger = self.logger

        current_backoff_s = RETRY_BACKOFF_START_S
        current_backoff_ns = int(current_backoff_s * 1e9)  # the wait after a stream ends
        next_reconnect_ns = 0

        feeder = None

        try:
            feeder = BatchFeeder(self, msg_size_bytes=64, default_buffer_bytes=65536)
            push = feeder.push
            maybe_flush = feeder.maybe_flush

            while not stop_is_set():
                # Subprocess Lifecycle Management
                if self._process is None:
                    now = time_ns()

                    if now >= next_reconnect_ns:
                        self.open()

                        # IF OPEN FAILED: We MUST continue to avoid the crash below
                        if self._process is None:
                            next_reconnect_ns = now + int(self._retry_delay_s(now, current_backoff_s) * 1e9)
                            current_backoff_s = min(current_backoff_s * 1.5, RETRY_BACKOFF_MAX_S)
                            current_backoff_ns = int(current_backoff_s * 1e9)

                            # Stay responsive to stop_is_set while waiting for next attempt
                            sleep(0.2)
                            continue
                        else:
                            current_backoff_s = RETRY_BACKOFF_START_S
                            current_backoff_ns = int(current_backoff_s * 1e9)
                    else:
                        # We are in the backoff wait period
                        sleep(0.2)
                        continue

                    # We localize the read method for performance
                    # read1(size) blocks until *at least* 1 byte is available,
                    # then returns whatever is buffered up to the size limit.
                    _read1 = self._process.stdout.read1
                    fd = self._process.stdout.fileno()
                    os_read = os.read

                try:
                    # Read incoming chunk
                    # 65536 is a standard healthy OS buffer size
                    # chunk = _read1(65536)
                    chunk = os_read(fd, 65536)

                    if chunk:
                        now = time_ns()

                        # One row per chunk, each with its own timestamp
                        push(now, chunk)

                        # Batching Window Check: flushes on the first arrival in this batch.
                        maybe_flush(now)

                        # if len(chunk) < 2048:
                        # sleep(0.016)

                    else:
                        # If read1 returns empty bytes, the subprocess reached EOF (ADB died)
                        logger.warning("ADB process stream ended. Restarting...")
                        self._cleanup_process()
                        next_reconnect_ns = time_ns() + current_backoff_ns

                except Exception as e:
                    logger.error("ADB read error: %s", e)
                    self._cleanup_process()
                    next_reconnect_ns = time_ns() + current_backoff_ns

        except Exception as e:
            logger.exception("Fatal error in ADB Reader loop", exc=e)
        finally:
            # Final Cleanup
            if feeder is not None:
                feeder.close()

            self._cleanup_process()

    def open(self):
        adb_bin = detect_adb_path()
        time_ns = self.shared.time_ns
        now_ns = time_ns()

        try:
            base_cmd = [adb_bin]
            if self.device_id:
                base_cmd.extend(["-s", self.device_id])

            self._base_cmd = base_cmd
            self._connect_network_device()

            # Start the persistent shell first (necessary for the anchor)
            self._shell = self._start_shell(base_cmd)

            # Clear logs if requested (now safe to do since shell is open)
            # if self.clear_log or True:
            #     self.logger.info("Clearing device logs...")
            #     subprocess.run([*base_cmd, "logcat", "-c"], check=False, capture_output=True)

            # We use 'monotonic' to get hardware-level crystal time
            cmd = [*base_cmd, "logcat", "-v", "long", "-v", "monotonic", "-v", "nsec", "-T", "1"]

            if self.logcat_args:
                cmd.extend(self.logcat_args.split())
            if self.filters:
                cmd.extend(self.filters.split())

            self.logger.debug("Opening Monotonic ADB stream: %s", " ".join(cmd))
            self._process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                bufsize=-1,
            )

            self.logger.info("ADB Connected")
            self._connected()
            return self._process.stdout

        except Exception as e:
            # --- SUPPRESSION LOGIC ---
            # We only show the ERROR level every 30 seconds
            if (now_ns - self._last_error_log_ns) > 30_000_000_000:
                self.logger.error("ADB Connection failed: %s", e)
                self._last_error_log_ns = now_ns
            else:
                # Keep it quiet in the meantime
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

    def _start_shell(self, base_cmd: list[str]) -> subprocess.Popen:
        """Starts the persistent `adb shell` that send_data() and query() write their commands to.

        stderr goes into stdout: an undrained stderr pipe would fill up over a long session and
        block the shell, and an error then arrives in the reply instead of being lost."""
        self.logger.debug("Opening ADB shell...")
        shell = subprocess.Popen(
            [*base_cmd, "shell"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=False,
            bufsize=-1,
        )

        # Give it a moment to fail
        sleep(0.1)
        if shell.poll() is not None:
            out, _ = shell.communicate()
            raise ConnectionError(out.decode(errors="replace").strip() if out else "No devices found")
        return shell

    def is_connected(self):
        return self.enabled and self._shell and self._process

    def _cleanup_process(self):
        """
        Safely terminates both the Logcat stream and the persistent
        command shell subprocesses.

        Both are taken out of the reader once, under the short _shell_state_lock, and only the
        local copies are touched after that: a command running on another thread (the process monitor,
        the time syncer, send_data) may drop the shell meanwhile, and _ensure_shell sees the
        cleared _process and does not install a restarted shell. _shell_lock is not taken: a
        command holds it for up to QUERY_TIMEOUT_S, and killing the shell here is what ends it.
        """
        with self._shell_state_lock:
            process, self._process = self._process, None
            shell, self._shell = self._shell, None

        if process is not None:
            self.logger.debug("Terminating ADB Logcat subprocess...")
            self._finalize_subprocess(process)

        if shell is not None:
            self.logger.debug("Terminating persistent ADB shell...")
            # Try to be polite and exit the shell first (stdin is a binary pipe, so bytes).
            # Give it a brief chance to close the remote session before force-terminating.
            try:
                if shell.stdin:
                    shell.stdin.write(b"exit\n")
                    shell.stdin.flush()
                    shell.stdin.close()
                shell.wait(timeout=0.5)
            except Exception:
                pass

            self._finalize_subprocess(shell)

        # if self._syncer_task_id is not None:
        #     self.shared.tasks.stop_periodic(self._syncer_task_id)

    def _finalize_subprocess(self, proc: subprocess.Popen):
        """Helper to terminate, wait, and eventually kill a process. Never raises."""
        if proc is None:
            return
        pid = getattr(proc, "pid", None)
        try:
            proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                self.logger.warning("Process %s didn't stop in time. Killing...", pid)
                proc.kill()
        except Exception as e:
            self.logger.error("Error while finalizing process %s: %s", pid, e)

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

        The command runs in its own `sh -c` with stdin from /dev/null, so nothing in it reaches
        the persistent shell's parser or input: a trailing newline (the MCP `send` and watch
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
                    # The pipe is closed: the shell is gone, the command never left this PC
                    self.logger.warning("ADB shell pipe is closed (%s); restarting the shell", e)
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
            output = b""
            try:
                while True:
                    match = _SENTINEL_RE.search(output)
                    if match:
                        break
                    chunk = shell.stdout.read1(4096)
                    if not chunk:
                        break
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
        """The line _run writes to the persistent shell for `cmd`: the command isolated as its
        docstring describes, then the sentinel with the exit code."""
        return f"sh -c {shlex.quote(cmd.rstrip())} </dev/null 2>&1; echo {SENTINEL.decode()} $?\n".encode()

    def _ensure_shell(self) -> subprocess.Popen:
        """The live persistent shell, restarted if it exited. Call with _shell_lock held."""
        shell = self._shell
        if shell is not None and shell.poll() is None:
            return shell
        if shell is not None:
            self.logger.warning("ADB shell had exited (code %s); restarting it", shell.returncode)
            self._drop_shell(shell)
        process = self._process
        if process is None or self._base_cmd is None:
            raise self._fail("ADB source is not connected")
        try:
            shell = self._start_shell(self._base_cmd)
        except Exception as e:
            raise self._fail(f"could not restart the ADB shell: {e}")
        # _cleanup_process may have run while the shell started: installing it then would leak it
        with self._shell_state_lock:
            still_open = self._process is process
            if still_open:
                self._shell = shell
        if not still_open:
            self._finalize_subprocess(shell)
            raise self._fail("ADB source closed while the shell restarted")
        self.logger.info("ADB shell restarted")
        return shell

    def _drop_shell(self, shell: subprocess.Popen):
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
