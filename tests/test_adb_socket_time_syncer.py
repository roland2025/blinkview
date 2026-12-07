# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import socket
import threading
import time
from types import SimpleNamespace

import pytest

import blinkview.io.adb_socket_time_syncer as mod
from blinkview.core.logger import PrintLogger
from blinkview.io.adb_socket_time_syncer import (
    MAX_TIMEOUTS_IN_A_ROW,
    AdbSocketTimeSyncerSubscriber,
    RealtimeEstimate,
    parse_pong,
)
from blinkview.utils.adb import AdbServerError


class TestParsePong:
    def test_the_spec_pong_line(self):
        assert parse_pong(b"r s=7 m=1720444548800 b=1720444565400 w=1795873827000000000") == (
            7,
            1720444548800,
            1720444565400,
            1795873827000000000,
        )

    @pytest.mark.parametrize(
        "line",
        [b"", b"p 7", b"r m=1 b=2 w=3", b"r s=7 b=2 w=3", b"r s=7 m=x b=2 w=3", b"r s=7 m=1 b=2", b"x s=7 m=1 b=2 w=3"],
    )
    def test_anything_else_is_not_a_pong(self, line):
        assert parse_pong(line) is None


MS = 1_000_000


def wall_of(realtime_ns):
    """The pong's `w` for this realtime: currentTimeMillis in ns, floored to the ms."""
    return realtime_ns // MS * MS


class TestRealtimeEstimate:
    OFFSET = 1_796_000_000_123_456_789  # realtime minus monotonic, deliberately not a whole ms

    def test_converges_to_the_offset_below_the_wall_clocks_ms(self):
        est = RealtimeEstimate()
        # Pongs land at varied points of the millisecond, as 1 s pings over a jittery link do
        for i in range(200):
            mono = 5_000_000_000 + i * 1_000_000_000 + (i * 7919) % MS
            realtime, moved = est.update(mono, wall_of(mono + self.OFFSET))
            assert moved == 0
            assert 0 <= (mono + self.OFFSET) - realtime < MS
        assert (mono + self.OFFSET) - realtime < 10_000

    def settled(self):
        est = RealtimeEstimate()
        for i in range(50):
            mono = i * 1_000_000_000 + (i * 7919) % MS
            est.update(mono, wall_of(mono + self.OFFSET))
        return est, mono

    @pytest.mark.parametrize("jump", [252_111_000_000, -30_000_000_000], ids=["suspend", "clock_set_back"])
    def test_a_move_is_taken_once_the_next_pong_confirms_it(self, jump):
        """A suspend grows the offset by the sleep (monotonic stops, realtime runs on); a clock set moves it
        either way. The first pong after it gives no realtime, so the engine is not fed a half-known clock."""
        est, mono = self.settled()

        mono += 1_000_000_000
        assert est.update(mono, wall_of(mono + self.OFFSET + jump)) == (None, 0)
        mono += 1_000_000_000 + 333_333
        realtime, moved = est.update(mono, wall_of(mono + self.OFFSET + jump))

        assert abs(moved - jump) < MS
        assert 0 <= (mono + self.OFFSET + jump) - realtime < MS

    def test_one_late_wall_read_is_ignored(self):
        """The app preempted between reading m and w: one sample 10 ms high, then back to normal."""
        est, mono = self.settled()
        before = est.offset_ns

        mono += 1_000_000_000
        assert est.update(mono, wall_of(mono + self.OFFSET + 10 * MS)) == (None, 0)
        mono += 1_000_000_000
        realtime, moved = est.update(mono, wall_of(mono + self.OFFSET))

        assert moved == 0
        assert est.offset_ns == before
        assert 0 <= (mono + self.OFFSET) - realtime < MS

    def test_the_ms_flooring_alone_never_counts_as_a_move(self):
        est = RealtimeEstimate()
        moves = [est.update(m, wall_of(m + self.OFFSET))[1] for m in range(0, 10 * MS, 333_333)]
        assert moves == [0] * len(moves)


def fake_app(conn: socket.socket, delay_s=0.0, extra_before=b""):
    """The BlinkSync app's socket: answers each `p <seq>` with a pong whose m/b/w are 1000/2000/3000 + seq."""

    def loop():
        buf = b""
        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    seq = int(line.split()[1])
                    time.sleep(delay_s)
                    reply = extra_before + b"r s=%d m=%d b=%d w=%d\n" % (seq, 1000 + seq, 2000 + seq, 3000 + seq)
                    conn.sendall(reply[:4])  # a pong split across reads
                    conn.sendall(reply[4:])
        except OSError:
            pass

    threading.Thread(target=loop, daemon=True).start()


def make_syncer(monkeypatch):
    monkeypatch.setattr("blinkview.io.adb_reader.list_adb_devices", lambda: [])
    syncer = AdbSocketTimeSyncerSubscriber()
    syncer.logger = PrintLogger("test.adb_socket_time_syncer")
    syncer.shared = SimpleNamespace(time_ns=time.time_ns)
    return syncer


class TestPing:
    def test_returns_the_send_and_arrival_times_around_the_pongs_clocks(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        ours, app = socket.socketpair()
        fake_app(app, delay_s=0.01, extra_before=b"r s=99 m=1 b=1 w=1\n")  # a stale pong is skipped
        syncer._sock = ours
        ours.settimeout(1.0)

        pc_tx, mono, boot, wall, pc_rx = syncer._ping(5)

        assert (mono, boot, wall) == (1005, 2005, 3005)
        assert pc_rx - pc_tx >= 10_000_000

    def test_a_closed_app_socket_drops_the_connection(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        ours, app = socket.socketpair()
        app.close()
        syncer._sock = ours
        ours.settimeout(1.0)

        assert syncer._ping(1) is None
        assert syncer._sock is None

    def test_a_pong_that_never_comes_times_out_and_keeps_the_socket(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        ours, app = socket.socketpair()  # the app never answers
        syncer._sock = ours
        ours.settimeout(0.05)

        assert syncer._ping(1) is None
        assert syncer._sock is ours
        app.close()

    def test_a_late_pong_is_skipped_by_the_next_ping(self, monkeypatch):
        """Over a relay the first pong on a new socket can take seconds: the next ping on the same
        socket gets its own pong."""
        syncer = make_syncer(monkeypatch)
        ours, app = socket.socketpair()
        fake_app(app, delay_s=0.15)
        syncer._sock = ours
        ours.settimeout(0.1)

        assert syncer._ping(1) is None
        ours.settimeout(1.0)
        _, mono, boot, _, _ = syncer._ping(2)

        assert (mono, boot) == (1002, 2002)
        assert syncer._timeouts_in_a_row == 0

    def test_reconnects_after_too_many_timeouts_in_a_row(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        ours, app = socket.socketpair()  # the app never answers
        syncer._sock = ours
        ours.settimeout(0.01)

        for seq in range(1, MAX_TIMEOUTS_IN_A_ROW):
            assert syncer._ping(seq) is None
            assert syncer._sock is ours
        assert syncer._ping(MAX_TIMEOUTS_IN_A_ROW) is None
        assert syncer._sock is None
        app.close()


class TestConnectStartingApp:
    def test_a_refused_connect_starts_the_app_and_retries(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        queries = []
        syncer.command_target = SimpleNamespace(device_id="emulator-5554", query=queries.append)
        ours, app = socket.socketpair()
        attempts = []

        def open_service(service, serial):
            attempts.append((service, serial))
            if not queries or len(attempts) < 3:
                raise AdbServerError("closed")  # the service is not listening (yet)
            return ours

        monkeypatch.setattr(mod, "open_adb_service", open_service)
        monkeypatch.setattr(mod, "APP_START_POLL_S", 0.01)

        assert syncer._connect_starting_app() is True
        assert queries == ["am start -n ee.incubator.blinksync/.MainActivity"]
        assert attempts[0] == ("localabstract:blinksync", "emulator-5554")
        assert syncer._sock is ours
        app.close()

    def test_gives_up_after_the_start_timeout(self, monkeypatch):
        syncer = make_syncer(monkeypatch)
        syncer.command_target = SimpleNamespace(device_id="", query=lambda cmd: None)

        def refuse(service, serial):
            raise AdbServerError("closed")

        monkeypatch.setattr(mod, "open_adb_service", refuse)
        monkeypatch.setattr(mod, "APP_START_TIMEOUT_S", 0.05)
        monkeypatch.setattr(mod, "APP_START_POLL_S", 0.01)

        assert syncer._connect_starting_app() is False
        assert syncer._sock is None

    def test_a_stop_while_the_app_starts_connects_no_more(self, monkeypatch):
        """A socket opened after stop outlives the thread's own cleanup when a slow adb server
        makes stop()'s join time out, and the restarted thread then shares the engine with it."""
        syncer = make_syncer(monkeypatch)
        syncer.command_target = SimpleNamespace(device_id="", query=lambda cmd: syncer._stop_event.set())
        ours, app = socket.socketpair()
        attempts = []

        def open_service(service, serial):
            attempts.append(service)
            if len(attempts) == 1:
                raise AdbServerError("closed")
            return ours  # the app is up now

        monkeypatch.setattr(mod, "open_adb_service", open_service)
        monkeypatch.setattr(mod, "APP_START_POLL_S", 0.01)

        assert syncer._connect_starting_app() is False
        assert attempts == ["localabstract:blinksync"]
        assert syncer._sock is None
        ours.close()
        app.close()


def test_the_adb_source_loads_this_syncer_with_a_symmetric_default():
    from blinkview.io.adb_reader import AdbReader
    from blinkview.subscribers.subscriber import TimeSyncerFactory

    assert AdbReader.time_syncer_type == "adb_socket_time_syncer"
    schema = TimeSyncerFactory.get_schema("adb_socket_time_syncer")
    assert schema["properties"]["asymmetry_ratio"]["default"] == 500_000
