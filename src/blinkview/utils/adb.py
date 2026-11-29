# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import os
import re
import shlex
import shutil
import socket
from pathlib import Path

ADB_SERVER_HOST = "127.0.0.1"
ADB_SERVER_DEFAULT_PORT = 5037
# `adb start-server` waits for the new server to answer; the first start can take a few seconds.
ADB_START_SERVER_TIMEOUT_S = 10.0


class AdbServerError(ConnectionError):
    """The adb server refused a request (FAIL); the message is the server's reason, e.g.
    "device 'X' not found" or "more than one device/emulator"."""


def detect_adb_path() -> str:
    """
    Locates the ADB executable with cross-version Windows compatibility.
    Prioritizes: System PATH -> ANDROID_HOME -> LOCALAPPDATA (Windows)
    """
    # 1. Check System PATH first (shutil.which returns str or None)
    # Using a literal string "adb" is safe on all Python versions.
    system_adb = shutil.which("adb")  # noqa
    if system_adb:
        return system_adb

    # 2. Check standard Environment Variables
    # ANDROID_HOME is the modern standard; SDK_ROOT is the legacy backup.
    for var in ("ANDROID_HOME", "ANDROID_SDK_ROOT"):
        sdk_root = os.getenv(var)
        if sdk_root:
            candidate = Path(sdk_root) / "platform-tools" / "adb.exe"
            if candidate.exists():
                return str(candidate)

    # 3. Windows-Specific Fallback (LOCALAPPDATA)
    if os.name == "nt":
        local_app_data = os.getenv("LOCALAPPDATA")
        if local_app_data:
            sdk_adb = Path(local_app_data) / "Android" / "Sdk" / "platform-tools" / "adb.exe"
            if sdk_adb.exists():
                return str(sdk_adb)

    # 4. Final fallback: hope it's in the path anyway
    return "adb"


def list_adb_devices(timeout_s: float = 3.0) -> list[tuple[str, str]]:
    """
    Returns the devices `adb devices -l` reports, as (serial, description) pairs.

    The description holds the model (or product) and the state when the device is not
    ready ("unauthorized", "offline"). Starting the adb server on the first call can take a
    second or two, hence the timeout. Raises on a missing adb binary or a timeout.
    """
    import subprocess

    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    result = subprocess.run(
        [detect_adb_path(), "devices", "-l"],
        capture_output=True,
        text=True,
        timeout=timeout_s,
        stdin=subprocess.DEVNULL,
        creationflags=creationflags,
    )
    return parse_adb_devices(result.stdout)


def adb_server_port() -> int:
    """The adb server's port: ANDROID_ADB_SERVER_PORT when set (adb.exe honours it too), else 5037."""
    try:
        return int(os.environ.get("ANDROID_ADB_SERVER_PORT", ""))
    except ValueError:
        return ADB_SERVER_DEFAULT_PORT


def start_adb_server(timeout_s: float = ADB_START_SERVER_TIMEOUT_S):
    """Runs `adb start-server`, which returns once the server answers. Its output goes to
    DEVNULL rather than a pipe: the server it spawns must not hold a pipe this call waits on."""
    import subprocess

    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    subprocess.run(
        [detect_adb_path(), "start-server"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=timeout_s,
        check=True,
        creationflags=creationflags,
    )


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("adb server closed the connection")
        buf += chunk
    return buf


def adb_request(sock: socket.socket, request: str):
    """Sends one request in the adb server's smart-socket framing (4 hex digits of length, then
    the request) and reads its OKAY. Raises AdbServerError with the server's reason on FAIL."""
    data = request.encode()
    sock.sendall(b"%04x" % len(data) + data)
    status = _recv_exact(sock, 4)
    if status == b"OKAY":
        return
    if status == b"FAIL":
        reason = _recv_exact(sock, int(_recv_exact(sock, 4), 16))
        raise AdbServerError(reason.decode(errors="replace"))
    raise ConnectionError(f"unexpected reply from the adb server: {status!r}")


def adb_exec_command(args: list[str]) -> str:
    """The device-side command line for `args`, each quoted for the device's sh like adb.exe
    does (so a `*:S` filter is not globbed)."""
    return " ".join(shlex.quote(arg) for arg in args)


def open_adb_service(service: str, serial: str = "", timeout_s: float = 3.0) -> socket.socket:
    """A socket to the adb server, switched to `serial` (the only device when empty) with
    `service` opened on it, so from then on it carries that service's byte stream: raw for
    "exec:<cmd>", shell-protocol packets for "shell,v2,raw:<cmd>" (see ShellProtocolDemux).
    Neither has a PTY, so nothing rewrites the bytes.

    Starts the server with `adb start-server` when nothing listens on its port. The socket keeps
    `timeout_s` as its timeout; callers set their own. Raises AdbServerError when the server
    refuses (no such device, several devices and no serial, device unauthorized), OSError when it
    can't be reached."""
    sock = _connect_to_server(timeout_s)
    try:
        adb_request(sock, f"host:transport:{serial}" if serial else "host:transport-any")
        adb_request(sock, service)
    except BaseException:
        sock.close()
        raise
    return sock


def _connect_to_server(timeout_s: float) -> socket.socket:
    """A socket to the adb server, starting the server when nothing listens on its port."""
    address = (ADB_SERVER_HOST, adb_server_port())
    try:
        return socket.create_connection(address, timeout=timeout_s)
    except ConnectionRefusedError:
        start_adb_server()
        return socket.create_connection(address, timeout=timeout_s)


# `host:port` (192.168.1.23:5555, a Tailscale 100.x address or name): a device adb reaches over TCP
# after `adb connect`. USB serials, emulator-5554 and mDNS names (adb-..._adb-tls-connect._tcp)
# have no `:port`.
_NETWORK_SERIAL_RE = re.compile(r"^[^\s:]+:\d{1,5}$")


def is_network_serial(serial: str) -> bool:
    return bool(_NETWORK_SERIAL_RE.match(serial or ""))


def adb_connect(address: str, timeout_s: float = 5.0) -> str:
    """Asks the adb server to connect to a device over TCP, as `adb connect <address>` does, and
    returns the server's answer ("connected to ..." or "already connected to ..."). Raises
    AdbServerError with the server's answer when it could not connect ("failed to connect to
    ...", "cannot connect to ..."), OSError when the server can't be reached or takes longer than
    `timeout_s` (an unreachable address)."""
    with _connect_to_server(timeout_s) as sock:
        adb_request(sock, f"host:connect:{address}")
        answer = _recv_exact(sock, int(_recv_exact(sock, 4), 16)).decode(errors="replace").strip()
    if answer.startswith(("connected to", "already connected to")):
        return answer
    raise AdbServerError(answer)


SHELL_ID_STDIN = 0
SHELL_ID_STDOUT = 1
SHELL_ID_STDERR = 2
SHELL_ID_EXIT = 3
SHELL_ID_CLOSE_STDIN = 4
SHELL_HEADER_BYTES = 5


class ShellProtocolDemux:
    """Turns the shell protocol's packets (id: u8, payload length: u32 LE, payload) - what a
    "shell,v2,..." service sends - back into the command's output.

    feed() reports each stdout/stderr payload byte range of the chunk it is given, as it arrives:
    a payload split across reads comes out in pieces, a header split across reads is carried
    over. Output order is kept and both streams go to the same callback, as `2>&1` would. The
    exit packet's code lands in exit_code; the server closes the socket after it."""

    __slots__ = ("_header", "_header_len", "_packet_id", "_remaining", "exit_code")

    def __init__(self):
        self._header = bytearray(SHELL_HEADER_BYTES)
        self._header_len = 0
        self._packet_id = 0
        self._remaining = 0
        self.exit_code: int | None = None

    def feed(self, buf, n: int, on_output):
        """Calls on_output(start, end) for every output byte range in buf[:n]."""
        pos = 0
        while pos < n:
            remaining = self._remaining
            if remaining:
                end = min(pos + remaining, n)
                packet_id = self._packet_id
                if packet_id == SHELL_ID_STDOUT or packet_id == SHELL_ID_STDERR:
                    on_output(pos, end)
                elif packet_id == SHELL_ID_EXIT:
                    self.exit_code = buf[pos]
                self._remaining = remaining - (end - pos)
                pos = end
                continue

            take = min(SHELL_HEADER_BYTES - self._header_len, n - pos)
            self._header[self._header_len : self._header_len + take] = buf[pos : pos + take]
            self._header_len += take
            pos += take
            if self._header_len == SHELL_HEADER_BYTES:
                self._header_len = 0
                self._packet_id = self._header[0]
                self._remaining = int.from_bytes(self._header[1:], "little")


def parse_adb_devices(output: str) -> list[tuple[str, str]]:
    """Parses the text of `adb devices -l` into (serial, description) pairs."""
    devices = []
    for line in output.splitlines():
        line = line.strip()
        # Skip the header and daemon start-up chatter ("* daemon started successfully")
        if not line or line.startswith("List of devices") or line.startswith("*"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        serial, state = parts[0], parts[1]
        fields = dict(p.split(":", 1) for p in parts[2:] if ":" in p)
        name = fields.get("model") or fields.get("product") or fields.get("device") or serial
        name = name.replace("_", " ")
        description = name if state == "device" else f"{name} ({state})"
        devices.append((serial, description))
    return devices
