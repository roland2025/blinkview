# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Keeps shared.pid_history up to date for an ADB pipeline from the log stream itself, instead of
polling `ps` (wiki:plans/adb-process-monitor.md).

App processes: ActivityManager logs each start and exit on the system buffer, which the source's
logcat stream reads, so those rows open and close the PID's interval at their own timestamps.
Everything else (native daemons, shells, processes started before the stream): the first row of a
PID the monitor has not seen yet triggers one `ps -p` for it. One `ps -A` per connection covers what
is already running."""

import re
from types import SimpleNamespace
from typing import TYPE_CHECKING, Optional

import numpy as np

from blinkview.core import dtypes
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.process_events import new_seen_bitmap, nb_scan_process_rows
from blinkview.subscribers.subscriber import BaseSubscriber
from blinkview.utils.dev_mode import dev_print

if TYPE_CHECKING:
    from blinkview.core.warmup import NumbaWarmupHelper

# DeviceIdentity paths are lowercase
AM_MODULE_PATH = "activitymanager"

# Android 7+: "Start proc 19773:com.android.settings/1000 for next-top-activity {...}"
_START_RE = re.compile(rb"\s*Start proc (\d+):([^\s/]+)/")
# Before Android 7: "Start proc com.foo for activity com.foo/.Main: pid=1234 uid=10012 gids={...}"
_START_OLD_RE = re.compile(rb"\s*Start proc ([^\s:]+(?::[^\s]+)?) for .*?: pid=(\d+)")
# "Killing 19773:com.android.settings/1000 (adj 0): stop com.android.settings ..."
_KILL_RE = re.compile(rb"\s*Killing (\d+):([^\s/]+)/")
# "Process com.android.settings (pid 19846) has died: fg TOP"
_DIED_RE = re.compile(rb"\s*Process (\S+) \(pid (\d+)\) has died")

EVENT_START = 0
EVENT_KILL = 1
EVENT_DIED = 2

# A force-stopped app is only logged as "Killing": it can still log for a moment after that row
KILL_GRACE_NS = 1_000_000_000
# How long after an exit row the PID's own late rows are not taken for a new process
EXIT_QUIET_NS = 2_000_000_000
# PIDs looked up per batch; the rest are reported by a later batch
MAX_NEW_PIDS = 256
QUEUE_WAIT_S = 0.2
# After a failed `ps -A`, so a shell that keeps failing is not asked again on every batch
SEED_RETRY_NS = 1_000_000_000

_PS_ELAPSED_RE = re.compile(r"^(?:(?:(\d+)-)?(\d+):)?(\d+):(\d+)$")


def parse_ps_elapsed_s(text: str) -> int | None:
    """Seconds from toybox ps's ELAPSED column (`-o ETIME`): `[[dd-]hh:]mm:ss`. None when it
    doesn't look like one."""
    match = _PS_ELAPSED_RE.match(text)
    if match is None:
        return None
    days, hours, minutes, seconds = (int(g) if g else 0 for g in match.groups())
    return ((days * 24 + hours) * 60 + minutes) * 60 + seconds


def parse_ps_lines(lines: list[str], now_ns: int) -> list[tuple[int, str, Optional[int]]]:
    """(pid, name, started_ns) for each process line of `ps -o NAME,PID[,ETIME]`; the header and
    anything else without an integer PID are skipped. started_ns is now minus the elapsed time,
    rounded down by ps's 1 s resolution, or None without an ETIME column."""
    processes = []
    for line in lines:
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            pid = int(parts[1])
        except ValueError:
            continue
        elapsed_s = parse_ps_elapsed_s(parts[2]) if len(parts) >= 3 else None
        started_ns = None if elapsed_s is None else now_ns - (elapsed_s + 1) * 1_000_000_000
        processes.append((pid, parts[0], started_ns))
    return processes


def parse_am_message(message: bytes) -> Optional[tuple[int, int, str]]:
    """(event, pid, name) from an ActivityManager row's text, or None for any other row."""
    if match := _START_RE.match(message):
        return EVENT_START, int(match.group(1)), match.group(2).decode(errors="replace")
    if match := _KILL_RE.match(message):
        return EVENT_KILL, int(match.group(1)), match.group(2).decode(errors="replace")
    if match := _DIED_RE.match(message):
        return EVENT_DIED, int(match.group(2)), match.group(1).decode(errors="replace")
    if match := _START_OLD_RE.match(message):
        return EVENT_START, int(match.group(2)), match.group(1).decode(errors="replace")
    return None


class AdbProcessMonitor(BaseSubscriber):
    """Records which process held each PID of one ADB pipeline's device, in shared.pid_history,
    keyed (pipeline device id << 32) | pid. The ADB source attaches one to every pipeline that
    subscribes to it (attach()), as a child of the pipeline fed with its parsed batches."""

    def __init__(self):
        super().__init__()
        self.command_target = None
        self._seen = new_seen_bitmap()
        self._am_rows = np.empty(0, dtype=np.int64)
        self._new_pids = np.empty(MAX_NEW_PIDS, dtype=dtypes.ID_TYPE)
        # PIDs given a name and not seen exiting, to close at a reconnect's `ps -A` when gone
        self._alive: set[int] = set()
        # pid -> host time of its exit row, for EXIT_QUIET_NS
        self._recent_exits: dict[int, int] = {}
        self._ps_has_elapsed = True  # cleared once the device's ps rejects `-o ETIME`
        self._key_base = 0

    @classmethod
    def attach(cls, parser, source) -> "AdbProcessMonitor":
        """A monitor for `parser`'s rows that looks processes up through `source`, subscribed to
        the parser and run as its child (started and stopped with it)."""
        monitor = cls()
        ctx = SimpleNamespace(parser=parser, source=source)
        if parser.logger is not None:
            ctx.get_logger = parser.logger.child_creator("process")
        monitor.bind_system(parser.shared, ctx)
        monitor.apply_config(monitor.hydrate_config({"enabled": True}))
        parser.subscribe(monitor)
        parser.register_child(monitor)
        return monitor

    def detach(self):
        """Stops the monitor and takes it off its pipeline."""
        parser = self.local.parser
        parser.unsubscribe(self)
        parser.unregister_child(self)

    def run(self):
        logger = self.logger
        get = self.input_queue.get
        stop_is_set = self._stop_event.is_set

        try:
            parser = self.local.parser
            target = self.local.source
            self.command_target = target

            device = parser.local.device_id
            self._key_base = int(device.id) << 32
            am_module = None
            seeded_epoch = None
            next_seed_ns = 0

            while not stop_is_set():
                batch_in = get(timeout=QUEUE_WAIT_S)
                if batch_in is None:
                    continue

                if am_module is None:
                    module = device.path_lookup.get(AM_MODULE_PATH)
                    if module is not None:
                        am_module = dtypes.ID_TYPE(module.id)

                with batch_in:
                    bundle = batch_in.bundle
                    # A pipeline without a pid column (a raw_hex dump) has no processes to name
                    if not bundle.has_pids:
                        continue
                    if self._am_rows.shape[0] < bundle.capacity:
                        self._am_rows = np.empty(bundle.capacity, dtype=np.int64)
                    am_count, new_count = nb_scan_process_rows(
                        bundle,
                        am_module if am_module is not None else dtypes.ID_TYPE(dtypes.ID_UNSPECIFIED),
                        self._seen,
                        self._am_rows,
                        self._new_pids,
                    )
                    events = self._read_events(bundle, am_count)
                    new_pids = [int(pid) for pid in self._new_pids[:new_count]]

                # The batch goes back to its pool before any shell round trip
                started = self._apply_events(events)

                # Seeded here rather than at connect: the first batch's PIDs are then named by the
                # one `ps -A` instead of a `ps -p` each
                connected = bool(target.is_connected())
                epoch = getattr(target, "connection_epoch", 0)
                if connected and epoch != seeded_epoch and self.shared.time_ns() >= next_seed_ns:
                    if self._seed():
                        seeded_epoch = epoch
                    else:
                        next_seed_ns = self.shared.time_ns() + SEED_RETRY_NS

                self._look_up([pid for pid in new_pids if pid not in started and pid not in self._alive], connected)

        except Exception as e:
            logger.exception("Failure in AdbProcessMonitor run loop", exc=e)

    def _key(self, pid: int) -> int:
        return self._key_base | pid

    def _set_seen(self, pid: int, seen: bool):
        if 0 < pid < self._seen.shape[0] * 8:
            if seen:
                self._seen[pid >> 3] |= np.uint8(1 << (pid & 7))
            else:
                self._seen[pid >> 3] &= np.uint8(~(1 << (pid & 7)) & 0xFF)

    def _read_events(self, bundle, am_count: int) -> list[tuple[int, int, str, int]]:
        """(event, pid, name, ts_ns) of each ActivityManager row the scan found."""
        events = []
        offsets = bundle.offsets
        lengths = bundle.lengths
        buffer = bundle.buffer
        timestamps = bundle.timestamps
        for idx in self._am_rows[:am_count]:
            offset = int(offsets[idx])
            message = buffer[offset : offset + int(lengths[idx])].tobytes()
            parsed = parse_am_message(message)
            if parsed is not None:
                events.append((*parsed, int(timestamps[idx])))
        return events

    def _apply_events(self, events: list[tuple[int, int, str, int]]) -> set[int]:
        """Records the start and exit rows; returns the PIDs that started, which need no lookup."""
        history = self.shared.pid_history
        started = set()
        for event, pid, name, ts_ns in events:
            self.logger.debug("event=%s pid=%s name=%s", event, pid, name)
            if event == EVENT_START:
                history.update(self._key(pid), name, ts_ns)
                self._set_seen(pid, True)
                self._alive.add(pid)
                self._recent_exits.pop(pid, None)
                started.add(pid)
            else:
                history.close(self._key(pid), ts_ns + KILL_GRACE_NS if event == EVENT_KILL else ts_ns)
                # Cleared so that a process the PID is reused for gets looked up
                self._set_seen(pid, False)
                self._alive.discard(pid)
                self._recent_exits[pid] = self.shared.time_ns()
                started.discard(pid)
        return started

    def _look_up(self, pids: list[int], connected: bool):
        """Names the new PIDs with one `ps -p`. PIDs ps doesn't list have exited and stay seen; on
        a failed or impossible lookup their bits are cleared, so their next row tries again."""
        if not pids:
            return

        now_ns = self.shared.time_ns()
        wanted = []
        for pid in pids:
            exited_ns = self._recent_exits.get(pid)
            if exited_ns is not None and now_ns - exited_ns < EXIT_QUIET_NS:
                self._set_seen(pid, False)  # a late row of the process that just exited
                continue
            self._recent_exits.pop(pid, None)
            wanted.append(pid)

        if not wanted:
            return
        if not connected:
            for pid in wanted:
                self._set_seen(pid, False)
            return

        processes = self._run_ps("-p " + ",".join(map(str, wanted)))
        if processes is None:
            for pid in wanted:
                self._set_seen(pid, False)
            return

        history = self.shared.pid_history
        wanted_set = set(wanted)
        for pid, name, started_ns in processes:
            if pid in wanted_set:
                history.update(self._key(pid), name, now_ns, started_ns=started_ns)
                self._alive.add(pid)
        self.logger.debug("looked up %s new PIDs, %s alive", len(wanted), len(processes))

    def _seed(self) -> bool:
        """Names every running process (`ps -A`), at connect and after a reconnect, and closes the
        PIDs named before that are gone. False when ps could not be run."""
        processes = self._run_ps("-A")
        if processes is None:
            return False

        now_ns = self.shared.time_ns()
        history = self.shared.pid_history
        current = {pid for pid, _, _ in processes}
        for pid in self._alive - current:
            history.close(self._key(pid), now_ns)

        # A reconnect may follow a reboot: every PID can now be someone else
        self._seen[:] = 0
        self._recent_exits.clear()
        for pid, name, started_ns in processes:
            history.update(self._key(pid), name, now_ns, started_ns=started_ns)
            self._set_seen(pid, True)
        self._alive = current
        self.logger.info("Named %s running processes", len(processes))
        return True

    def _run_ps(self, selection: str) -> Optional[list[tuple[int, str, Optional[int]]]]:
        """`ps <selection>` parsed by parse_ps_lines, with ETIME when the device's ps has it, or
        None when the command could not be run. A ps that rejects a field says so on its output
        (`ps: bad -o ...`), not in its exit code; then NAME,PID is used from then on."""
        target = self.command_target
        try:
            if self._ps_has_elapsed:
                _, text = target.run_command(f"ps {selection} -o NAME,PID,ETIME")
                lines = text.splitlines()
                if not any(line.startswith("ps:") for line in lines[:2]):
                    return parse_ps_lines(lines, self.shared.time_ns())
                self._ps_has_elapsed = False
                self.logger.info("ps has no ETIME column; process start times fall back to lookup times")
            _, text = target.run_command(f"ps {selection} -o NAME,PID")
            return parse_ps_lines(text.splitlines(), self.shared.time_ns())
        except Exception as e:
            self.logger.debug("ps %s failed: %s", selection, e)
            return None

    @staticmethod
    @register_warmup
    def warmup(helper: "NumbaWarmupHelper"):
        """Compiles nb_scan_process_rows with the argument types run() passes."""
        dev_print("[Warmup] AdbProcessMonitor ...")
        with helper.log_pool.get_snapshot() as segments:
            for segment in segments:
                bundle = segment.bundle
                nb_scan_process_rows(
                    bundle,
                    dtypes.ID_TYPE(helper.warmup_mod.id),
                    new_seen_bitmap(),
                    np.empty(bundle.capacity, dtype=np.int64),
                    np.empty(MAX_NEW_PIDS, dtype=dtypes.ID_TYPE),
                )
                break
        dev_print("[Warmup] AdbProcessMonitor ... done")
