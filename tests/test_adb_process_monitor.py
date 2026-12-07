# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""AdbProcessMonitor: PID names from ActivityManager's start/exit rows and from `ps -p` for PIDs
first seen in the stream, instead of a periodic `ps -A`. The ActivityManager lines and the ps
output below are in the format an Android 16 emulator prints."""

import time
from types import SimpleNamespace

import numpy as np
import pytest

from blinkview.core import dtypes
from blinkview.core.id_history import IdHistory
from blinkview.core.logger import PrintLogger
from blinkview.io.adb_process_monitor import (
    EVENT_DIED,
    EVENT_KILL,
    EVENT_START,
    EXIT_QUIET_NS,
    KILL_GRACE_NS,
    AdbProcessMonitor,
    parse_am_message,
    parse_ps_elapsed_s,
    parse_ps_lines,
)
from blinkview.io.adb_reader import AdbReader
from blinkview.ops.process_events import new_seen_bitmap, nb_scan_process_rows
from blinkview.parsers.parser import BaseParser
from tests.fakes.log_bundle import make_log_bundle

SEC = 1_000_000_000
NOW = 1_000 * SEC
DEVICE_ID = 7
AM = 50  # module id of ActivityManager in these bundles


def _key(pid):
    return (DEVICE_ID << 32) | pid


class FakeTarget:
    """The reader side the monitor uses: run_command answers from `outputs` (first matching
    command substring wins), or raises when `fail` is set."""

    def __init__(self, outputs=None):
        self.outputs = outputs or {}
        self.commands = []
        self.fail = False
        self.connected = True
        self.connection_epoch = 1

    @property
    def is_connected(self):
        return self.connected

    def run_command(self, cmd):
        self.commands.append(cmd)
        if self.fail:
            raise RuntimeError("ADB shell ended")
        for needle, lines in self.outputs.items():
            if needle in cmd:
                return 0, "\n".join(lines)
        return 0, "NAME PID ELAPSED"


def _monitor(target=None, now=NOW):
    monitor = AdbProcessMonitor()
    monitor.logger = PrintLogger("test.adb_process_monitor")
    monitor.shared = SimpleNamespace(time_ns=lambda: now, pid_history=IdHistory())
    monitor.command_target = target or FakeTarget()
    monitor._key_base = DEVICE_ID << 32
    return monitor


def _resolve(monitor, pid, ts):
    return monitor.shared.pid_history.resolve(_key(pid), ts)


class TestParsePsElapsed:
    @pytest.mark.parametrize(
        "text, seconds",
        [("00:00", 0), ("00:07", 7), ("12:34", 754), ("01:02:03", 3723), ("1-10:45:48", 125148)],
    )
    def test_formats(self, text, seconds):
        assert parse_ps_elapsed_s(text) == seconds

    @pytest.mark.parametrize("text", ["", "abc", "1:2:3:4", "-1:00", "ELAPSED", "5"])
    def test_rejects_garbage(self, text):
        assert parse_ps_elapsed_s(text) is None


class TestParsePsLines:
    def test_backdates_by_elapsed_plus_a_second_and_skips_the_header(self):
        lines = ["NAME                          PID     ELAPSED", "init                            1    00:07"]
        assert parse_ps_lines(lines, NOW) == [(1, "init", NOW - 8 * SEC)]

    def test_two_columns_have_no_start_time(self):
        assert parse_ps_lines(["NAME PID", "sh 300"], NOW) == [(300, "sh", None)]

    def test_skips_malformed_lines(self):
        assert parse_ps_lines(["garbage", "x notapid 00:01", "ok 5 ??"], NOW) == [(5, "ok", None)]


class TestParseAmMessage:
    def test_start(self):
        msg = b"Start proc 19773:com.android.settings/1000 for next-top-activity {com.android.settings/.Settings}"
        assert parse_am_message(msg) == (EVENT_START, 19773, "com.android.settings")

    def test_start_of_a_named_subprocess(self):
        msg = b"Start proc 4242:com.google.android.gms:persistent/u0a123 for service {...}"
        assert parse_am_message(msg) == (EVENT_START, 4242, "com.google.android.gms:persistent")

    def test_start_before_android_7(self):
        msg = b"Start proc com.foo for activity com.foo/.Main: pid=1234 uid=10012 gids={50012, 3003}"
        assert parse_am_message(msg) == (EVENT_START, 1234, "com.foo")

    def test_kill(self):
        msg = b"Killing 19773:com.android.settings/1000 (adj 0): stop com.android.settings due to from pid 19820"
        assert parse_am_message(msg) == (EVENT_KILL, 19773, "com.android.settings")

    def test_died(self):
        msg = b"Process com.android.settings (pid 19846) has died: fg  TOP "
        assert parse_am_message(msg) == (EVENT_DIED, 19846, "com.android.settings")

    @pytest.mark.parametrize("msg", [b"", b"Displayed com.foo/.Main: +350ms", b"Start proc nothing here"])
    def test_other_rows(self, msg):
        assert parse_am_message(msg) is None


class TestScanKernel:
    def _scan(self, bundle, seen, am_module=AM, new_cap=8):
        am_rows = np.empty(bundle.capacity, dtype=np.int64)
        new_pids = np.empty(new_cap, dtype=dtypes.ID_TYPE)
        am_count, new_count = nb_scan_process_rows(bundle, dtypes.ID_TYPE(am_module), seen, am_rows, new_pids)
        return list(am_rows[:am_count]), list(new_pids[:new_count])

    def _bundle(self, modules, pids, has_pids=True):
        n = len(modules)
        return make_log_bundle([0] * n, [1] * n, [0] * n, modules, list(range(n)), ["m"] * n, pids=pids, has_pids=has_pids)

    def test_finds_am_rows_and_each_new_pid_once(self):
        seen = new_seen_bitmap()
        am_rows, new = self._scan(self._bundle([1, AM, 1, AM, 2], [100, 703, 100, 703, 0]), seen)

        assert am_rows == [1, 3]
        assert new == [100, 703]  # pid 0 (no process) is never reported

        # Already seen: reported nowhere the second time
        assert self._scan(self._bundle([1, 1], [100, 703]), seen)[1] == []

    def test_a_full_output_leaves_the_rest_for_the_next_batch(self):
        seen = new_seen_bitmap()
        bundle = self._bundle([1, 1, 1], [10, 11, 12])

        assert self._scan(bundle, seen, new_cap=2)[1] == [10, 11]
        assert self._scan(bundle, seen, new_cap=2)[1] == [12]

    def test_a_bundle_without_pids_reports_none(self):
        seen = new_seen_bitmap()
        assert self._scan(self._bundle([AM, 1], [5, 6], has_pids=False), seen) == ([0], [])


class TestEvents:
    def test_start_opens_the_interval_at_the_rows_time(self):
        monitor = _monitor()
        started = monitor._apply_events([(EVENT_START, 1234, "com.foo", NOW - 5 * SEC)])

        assert started == {1234}
        assert _resolve(monitor, 1234, NOW - 5 * SEC) == "com.foo"
        assert _resolve(monitor, 1234, NOW - 5 * SEC - 1) is None

    def test_died_closes_at_the_row_and_kill_after_a_grace(self):
        monitor = _monitor()
        monitor._apply_events([(EVENT_START, 1, "a", 0), (EVENT_START, 2, "b", 0)])
        monitor._apply_events([(EVENT_DIED, 1, "a", 10 * SEC), (EVENT_KILL, 2, "b", 10 * SEC)])

        assert _resolve(monitor, 1, 10 * SEC - 1) == "a"
        assert _resolve(monitor, 1, 10 * SEC) is None
        assert _resolve(monitor, 2, 10 * SEC + KILL_GRACE_NS - 1) == "b"
        assert _resolve(monitor, 2, 10 * SEC + KILL_GRACE_NS) is None

    def test_a_reused_pid_gets_the_new_name(self):
        monitor = _monitor()
        monitor._apply_events([(EVENT_START, 9, "old", 0), (EVENT_DIED, 9, "old", 5 * SEC)])
        monitor._apply_events([(EVENT_START, 9, "new", 7 * SEC)])

        assert _resolve(monitor, 9, 4 * SEC) == "old"
        assert _resolve(monitor, 9, 6 * SEC) is None
        assert _resolve(monitor, 9, 8 * SEC) == "new"


class TestLookUp:
    def test_new_pids_are_named_with_one_ps(self):
        target = FakeTarget({"-p": ["NAME PID ELAPSED", "vold 300 00:01", "sh 301 00:02"]})
        monitor = _monitor(target)

        monitor._look_up([300, 301, 302], connected=True)

        assert target.commands == ["ps -p 300,301,302 -o NAME,PID,ETIME"]
        assert _resolve(monitor, 300, NOW - 2 * SEC) == "vold"
        assert _resolve(monitor, 301, NOW) == "sh"
        assert _resolve(monitor, 302, NOW) is None  # exited before the lookup

    def test_a_failed_lookup_clears_the_bits_to_try_again(self):
        target = FakeTarget()
        target.fail = True
        monitor = _monitor(target)
        monitor._set_seen(300, True)

        monitor._look_up([300], connected=True)

        assert monitor._seen[300 >> 3] == 0

    def test_no_lookup_while_disconnected(self):
        target = FakeTarget()
        monitor = _monitor(target)
        monitor._set_seen(300, True)

        monitor._look_up([300], connected=False)

        assert target.commands == []
        assert monitor._seen[300 >> 3] == 0

    def test_late_rows_of_a_process_that_just_exited_are_not_looked_up(self):
        target = FakeTarget({"-p": ["NAME PID ELAPSED", "com.foo 9 00:30"]})
        monitor = _monitor(target)
        monitor._apply_events([(EVENT_START, 9, "com.foo", 0), (EVENT_DIED, 9, "com.foo", NOW)])

        monitor._look_up([9], connected=True)
        assert target.commands == []

        monitor.shared.time_ns = lambda: NOW + EXIT_QUIET_NS
        monitor._look_up([9], connected=True)
        assert len(target.commands) == 1

    def test_ps_without_etime_falls_back_once(self):
        target = FakeTarget({"ETIME": ["ps: bad -o 'NAME,PID,ETIME'", "   ^"], "NAME,PID": ["NAME PID", "vold 300"]})
        monitor = _monitor(target)

        monitor._look_up([300], connected=True)
        monitor._look_up([301], connected=True)

        assert _resolve(monitor, 300, NOW) == "vold"
        assert [("ETIME" in c) for c in target.commands] == [True, False, False]


class TestSeed:
    def test_names_every_running_process(self):
        target = FakeTarget({"-A": ["NAME PID ELAPSED", "init 1 1-00:00:00", "sh 300 00:01", "sh 301 00:02"]})
        monitor = _monitor(target)

        assert monitor._seed() is True

        assert _resolve(monitor, 1, NOW - 80_000 * SEC) == "init"
        assert _resolve(monitor, 300, NOW) == "sh"
        assert _resolve(monitor, 301, NOW) == "sh"

    def test_a_reseed_closes_what_is_gone(self):
        target = FakeTarget({"-A": ["NAME PID ELAPSED", "sh 300 00:01", "sh 301 00:02"]})
        monitor = _monitor(target)
        monitor._seed()

        target.outputs = {"-A": ["NAME PID ELAPSED", "sh 300 00:20"]}
        monitor.shared.time_ns = lambda: NOW + 15 * SEC
        monitor._seed()

        assert _resolve(monitor, 301, NOW) == "sh"
        assert _resolve(monitor, 301, NOW + 15 * SEC) is None
        assert _resolve(monitor, 300, NOW + 15 * SEC) == "sh"

    def test_a_failed_seed_changes_nothing(self):
        target = FakeTarget({"-A": ["NAME PID ELAPSED", "sh 300 00:01"]})
        monitor = _monitor(target)
        monitor._seed()

        target.fail = True
        assert monitor._seed() is False
        assert _resolve(monitor, 300, NOW + SEC) == "sh"


class FakeBatch:
    def __init__(self, bundle):
        self.bundle = bundle

    def __len__(self):
        return int(self.bundle.size[0])

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TestRunLoop:
    def test_seeds_then_names_from_am_rows_and_lookups(self):
        target = FakeTarget(
            {"-A": ["NAME PID ELAPSED", "system_server 703 01:00:00"], "-p": ["NAME PID ELAPSED", "vold 300 00:05"]}
        )
        history = IdHistory()
        device = SimpleNamespace(id=DEVICE_ID, path_lookup={"activitymanager": SimpleNamespace(id=AM)})
        parser = SimpleNamespace(local=SimpleNamespace(device_id=device))
        monitor = AdbProcessMonitor()
        monitor.logger = PrintLogger("test.adb_process_monitor")
        monitor.shared = SimpleNamespace(time_ns=time.time_ns, pid_history=history)
        monitor.local = SimpleNamespace(parser=parser, source=target)
        monitor.enabled = True

        t0 = time.time_ns()
        messages = ["Start proc 1234:com.foo/u0a5 for activity {com.foo/.Main}", "hello", "vold says hi"]
        bundle = make_log_bundle(
            [t0, t0 + 1, t0 + 2], [1, 1, 1], [0, 0, 0], [AM, 1, 2], [0, 1, 2], messages, pids=[703, 1234, 300]
        )
        monitor.input_queue.put(FakeBatch(bundle))
        monitor.start()
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and history.resolve(_key(300), time.time_ns()) is None:
                time.sleep(0.02)
        finally:
            monitor.stop()

        assert history.resolve(_key(703), t0) == "system_server"
        assert history.resolve(_key(1234), t0) == "com.foo"
        assert history.resolve(_key(300), time.time_ns()) == "vold"
        # 1234 came from its Start proc row: only 300 needed a lookup
        assert [c for c in target.commands if "-p" in c] == ["ps -p 300 -o NAME,PID,ETIME"]


class TestAttachToPipelines:
    def _reader(self):
        reader = AdbReader()
        reader.logger = PrintLogger("test.adb_process_monitor")
        reader.apply_config({})
        return reader

    def _parser(self):
        parser = BaseParser()
        parser.logger = PrintLogger("test.parser")
        parser.shared = SimpleNamespace(time_ns=time.time_ns, pid_history=IdHistory())
        return parser

    def test_a_subscribing_pipeline_gets_a_monitor_and_loses_it_on_unsubscribe(self):
        reader, parser = self._reader(), self._parser()

        reader.subscribe(parser)
        monitors = [s for s in parser.subscribers if isinstance(s, AdbProcessMonitor)]
        assert len(monitors) == 1
        assert monitors[0] in parser._children
        assert monitors[0].local.source is reader

        reader.subscribe(parser)  # again: still one
        assert sum(isinstance(s, AdbProcessMonitor) for s in parser.subscribers) == 1

        reader.unsubscribe(parser)
        assert not any(isinstance(s, AdbProcessMonitor) for s in parser.subscribers)
        assert not parser._children

    def test_clear_all_links_detaches_every_monitor(self):
        reader, a, b = self._reader(), self._parser(), self._parser()
        reader.subscribe(a)
        reader.subscribe(b)

        reader.clear_all_links()

        assert not a._children and not b._children

    def test_other_subscribers_get_none(self):
        reader = self._reader()
        sink = SimpleNamespace(put=lambda batch: None)

        reader.subscribe(sink)

        assert reader._process_monitors == {}
