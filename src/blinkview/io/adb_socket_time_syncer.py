# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import socket

from blinkview.core.configurable import configuration_property, override_property
from blinkview.core.time_sync_engine import ASYMMETRY_RATIO_PROPERTY, SYNC_ENABLED_OVERRIDE, TimeSyncEngine
from blinkview.subscribers.subscriber import BaseSubscriber, TimeSyncerFactory
from blinkview.utils.adb import open_adb_service

# The BlinkSync app's LocalServerSocket (abstract namespace)
BLINKSYNC_SERVICE = "localabstract:blinksync"
# A round trip is ~1.6 ms on the emulator and ~100 ms over a Tailscale relay
PONG_TIMEOUT_S = 1.0
# Not 1: a late pong means a slow link, which a new socket would not fix, only add an adb connect to.
# A socket stuck for this long (the app's service restarted, adb lost the stream) needs a new one.
# A frozen app (MIUI's freezer, despite the foreground service) is not helped: its connects still
# succeed into the listen backlog.
MAX_TIMEOUTS_IN_A_ROW = 10
# How long a batch wait may hold off the next ping check
MAX_QUEUE_WAIT_S = 0.1
RECONNECT_COOLDOWN_NS = 1_000_000_000
BLINKSYNC_ACTIVITY = "ee.incubator.blinksync/.MainActivity"
# After `am start`, how long to keep trying the socket, and how often
APP_START_TIMEOUT_S = 3.0
APP_START_POLL_S = 0.1
# The pong's `w` reads up to this much low: BlinkSync sends Instant.now(), µs on Android 15+ but built
# from currentTimeMillis before (and older app builds send currentTimeMillis itself)
WALL_RESOLUTION_NS = 1_000_000
REALTIME_MOVE_INFO_NS = 100_000_000


def parse_pong(line: bytes) -> tuple[int, int, int, int] | None:
    """(seq, mono, boot, wall) from the pong line `r s=<seq> m=<mono> b=<boot> w=<wall>`; None for
    anything else."""
    fields = line.split()
    if not fields or fields[0] != b"r":
        return None
    values = {}
    for field in fields[1:]:
        key, sep, value = field.partition(b"=")
        if sep and value.isdigit():
            values[key] = int(value)
    if b"s" not in values or b"m" not in values or b"b" not in values or b"w" not in values:
        return None
    return values[b"s"], values[b"m"], values[b"b"], values[b"w"]


class RealtimeEstimate:
    """The phone's realtime (what `logcat -v epoch` stamps rows with) at ns resolution, from a pong's `m`
    (System.nanoTime, ns) and `w` (realtime, floored to the µs on Android 15+, to the ms before).

    w - m is the realtime-minus-monotonic offset less the flooring (up to 1 ms), plus however long the app
    took between reading m and w. So the largest sample within a millisecond of the estimate refines it: at
    once with a µs `w`, to a few µs after a minute or two of 1 s pongs with a ms one. A sample further out is
    either one late read of `w` (the app preempted between the reads: +10 ms and back on the next pong on
    the emulator) or a real move: a suspend (realtime runs on, monotonic stops) or a clock set. A move is
    taken only once the next pong confirms it."""

    __slots__ = ("offset_ns", "pending_ns")

    def __init__(self):
        self.offset_ns: int | None = None
        self.pending_ns: int | None = None

    def update(self, mono: int, wall: int) -> tuple[int | None, int]:
        """(realtime of this pong, or None while a move waits for the next pong; how far the offset moved,
        0 unless it did)."""
        sample = wall - mono
        offset = self.offset_ns
        if offset is None:
            self.offset_ns = sample
            return mono + sample, 0

        if offset - WALL_RESOLUTION_NS <= sample <= offset + WALL_RESOLUTION_NS:
            self.pending_ns = None
            if sample > offset:
                self.offset_ns = offset = sample
            return mono + offset, 0

        pending = self.pending_ns
        if pending is None or (pending > offset) != (sample > offset):
            self.pending_ns = sample
            return None, 0

        # The lower of the two: one may carry a late read, and the estimate only ever refines upwards
        self.pending_ns = None
        self.offset_ns = moved_to = min(pending, sample)
        return mono + moved_to, moved_to - offset


@TimeSyncerFactory.register("adb_socket_time_syncer")
@override_property("enabled", **SYNC_ENABLED_OVERRIDE)
# The socket's two directions take the same path through adb, so the app reads its clocks about
# halfway through the round trip (emulator: 0.45-0.48, against 0.93 for the broadcast ping)
@configuration_property("asymmetry_ratio", **{**ASYMMETRY_RATIO_PROPERTY, "default": 500_000})
# False: the rows carry logcat's `-v epoch` realtime, which run() feeds the engine in place of `m` (see
# RealtimeEstimate). Anchoring on `b` (elapsedRealtimeNanos) puts every row off by the phone's boot time.
@configuration_property("time_source_boot", type="boolean", default=False, hidden=True, required=True)
class AdbSocketTimeSyncerSubscriber(BaseSubscriber):
    """Time sync for the ADB source: pings the BlinkSync app over `localabstract:blinksync`
    through the adb server and reads the pong back on the same socket.
    Ping `p <seq>\\n`, pong `r s=<seq> m=<mono> b=<boot> w=<wall>\\n`.

    The parsed batches this syncer is subscribed to carry no pongs here; it only drains them.

    The socket exists only while the app's service runs. The service stops itself after 3 minutes
    without a ping while the app's process stays alive, so a refused connect starts the service
    (`am start`), not a pid check."""

    def __init__(self):
        super().__init__()
        # Kept across restarts: run() warm-starts it, so a source restart keeps the drift model
        self._syncer_engine: TimeSyncEngine | None = None
        # Kept across restarts too: the offset belongs to the phone, not to the socket
        self._realtime = RealtimeEstimate()
        self.command_target = None
        self._sock: socket.socket | None = None
        self._rx = bytearray()
        self._timeouts_in_a_row = 0

    def _connect(self, log_failure: bool = True) -> bool:
        target = self.command_target
        try:
            self._sock = open_adb_service(BLINKSYNC_SERVICE, getattr(target, "device_id", ""))
        except Exception as e:
            if log_failure:
                self.logger.warning("BlinkSync socket not reachable (%s)", e)
            self._sock = None
            return False
        self._sock.settimeout(PONG_TIMEOUT_S)
        self._rx.clear()
        self._timeouts_in_a_row = 0
        self.logger.info("BlinkSync socket connected")
        return True

    def _connect_starting_app(self) -> bool:
        """Connects; when refused, starts the app's service and keeps trying for
        APP_START_TIMEOUT_S."""
        if self._connect(log_failure=False):
            return True
        self.logger.info("BlinkSync socket not listening; starting the app")
        self.command_target.query(f"am start -n {BLINKSYNC_ACTIVITY}")
        deadline = self.shared.time_ns() + int(APP_START_TIMEOUT_S * 1e9)
        while self.shared.time_ns() < deadline and not self._stop_event.is_set():
            if self._connect(log_failure=False):
                return True
            self._stop_event.wait(APP_START_POLL_S)
        # Not after a stop: a slow adb server can make stop()'s join time out, and a socket opened
        # now would then outlive this thread's cleanup next to the restarted thread's.
        return not self._stop_event.is_set() and self._connect()

    def _disconnect(self):
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _ping(self, seq: int) -> tuple[int, int, int, int, int] | None:
        """Sends ping `seq` and waits for its pong: (pc_tx, mono, boot, wall, pc_rx), or None when the
        socket failed or timed out. Pongs of other seqs (late ones included) are skipped.

        A failed socket is closed; a timeout keeps it, unless it is the MAX_TIMEOUTS_IN_A_ROW-th."""
        time_ns = self.shared.time_ns
        sock = self._sock
        rx = self._rx
        try:
            pc_tx = time_ns()
            sock.sendall(b"p %d\n" % seq)
            while True:
                end = rx.find(b"\n")
                if end < 0:
                    chunk = sock.recv(4096)
                    pc_rx = time_ns()
                    if not chunk:
                        raise ConnectionError("BlinkSync closed the socket")
                    rx += chunk
                    continue
                line = bytes(rx[:end])
                del rx[: end + 1]
                pong = parse_pong(line)
                if pong is not None and pong[0] == seq:
                    self._timeouts_in_a_row = 0
                    return pc_tx, pong[1], pong[2], pong[3], pc_rx
        except TimeoutError:
            # Not a disconnect, see MAX_TIMEOUTS_IN_A_ROW: over a Tailscale relay a pong sometimes
            # takes over a second, and the next ping on the same socket gets through
            self._timeouts_in_a_row += 1
            if self._timeouts_in_a_row >= MAX_TIMEOUTS_IN_A_ROW:
                self.logger.warning(
                    "No pong over the BlinkSync socket for %s pings in a row; reconnecting", self._timeouts_in_a_row
                )
                self._disconnect()
            elif self._timeouts_in_a_row == 1:
                self.logger.info("Pong %s took over %.1f s; keeping the socket", seq, PONG_TIMEOUT_S)
            return None
        except (OSError, ConnectionError) as e:
            self.logger.warning("Ping %s over the BlinkSync socket failed: %s", seq, e)
            self._disconnect()
            return None

    def run(self):
        logger = self.logger
        get = self.input_queue.get
        time_ns = self.shared.time_ns

        try:
            source = self.local.parser
            command_target = getattr(self.local, "source", None)
            if command_target is None:
                with source._subscribers_lock:
                    command_target = source._subscriptions[0]
            self.command_target = command_target

            if self._syncer_engine is None:
                logger.info("Initializing new TimeSyncEngine")
                self._syncer_engine = TimeSyncEngine(source.sync_state, self.time_source_boot, logger)
            else:
                logger.info("Warm-starting existing TimeSyncEngine")
                self._syncer_engine.soft_reset()
            logger.debug("asymmetry_ratio=%s", self.asymmetry_ratio)
            self._syncer_engine.set_asymmetry(self.asymmetry_ratio)

            seq_num = 0
            accepted_pings = 0
            next_ping_ns = 0
            next_connect_ns = 0

            stop_is_set = self._stop_event.is_set
            while not stop_is_set():
                now = time_ns()
                next_due_ns = now + int(MAX_QUEUE_WAIT_S * 1e9)
                if source.enabled and command_target.is_connected:
                    if self._sock is None and now >= next_connect_ns:
                        if not self._connect_starting_app():
                            next_connect_ns = time_ns() + RECONNECT_COOLDOWN_NS

                    if self._sock is not None and now >= next_ping_ns:
                        seq_num += 1
                        result = self._ping(seq_num)
                        if result is None:
                            next_connect_ns = time_ns() + RECONNECT_COOLDOWN_NS
                        else:
                            pc_tx, phone_mono, phone_boot, phone_wall, pc_rx = result
                            phone_realtime, moved_ns = self._realtime.update(phone_mono, phone_wall)
                            if moved_ns:
                                # A suspend or a clock set; the emulator also corrects its clock by a few ms
                                log = logger.info if abs(moved_ns) >= REALTIME_MOVE_INFO_NS else logger.debug
                                log("Phone realtime moved %+.3f s against its monotonic clock", moved_ns / 1e9)
                            # The engine's "mono" is the clock the rows carry, realtime here
                            if phone_realtime is not None and self._syncer_engine.feed(
                                pc_tx=pc_tx, phone_mono=phone_realtime, phone_boot=phone_boot, pc_rx=pc_rx
                            ):
                                accepted_pings += 1
                        # Warm up quickly, then idle back
                        next_ping_ns = time_ns() + (200_000_000 if accepted_pings < 50 else 1_000_000_000)

                    next_due_ns = next_ping_ns if self._sock is not None else next_connect_ns
                elif self._sock is not None:
                    self._disconnect()

                # Drain the parsed batches (no pongs in them here) until the next ping or connect is due
                wait_s = max(0.0, min(MAX_QUEUE_WAIT_S, (next_due_ns - time_ns()) / 1e9))
                batch_in = get(timeout=wait_s)
                if batch_in is not None:
                    with batch_in:
                        pass

        except Exception as e:
            logger.exception("Failure in AdbSocketTimeSyncerSubscriber run loop", exc=e)
        finally:
            self._disconnect()
