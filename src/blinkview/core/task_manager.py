# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from concurrent.futures import Future, ThreadPoolExecutor

import threading
import time
from typing import Callable


class TaskManager:
    def __init__(self, max_workers: int = 5):
        from concurrent.futures import ThreadPoolExecutor

        self.executor = ThreadPoolExecutor(max_workers=max_workers)

        self._periodic_tasks: dict[str, dict] = {}

        # Replace the Lock and Event with a single Condition object
        self._condition = threading.Condition()
        self._running = True
        # When the scheduler next wakes by itself (None: only when notified). A task moved later
        # than that needs no notify, which would only wake the scheduler to sleep again.
        self._wakeup_at = None

        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
        self._scheduler_thread.start()

    def run_task(self, func: Callable, *args, **kwargs) -> "Future":
        """Runs a one-off task immediately in the thread pool."""
        return self.executor.submit(func, *args, **kwargs)

    def run_periodic(self, interval_seconds: float, func: Callable, *args, **kwargs) -> str:
        """Registers a task and wakes the scheduler to recalculate its sleep time."""
        import uuid

        task_id = str(uuid.uuid4())

        with self._condition:
            self._periodic_tasks[task_id] = {
                "interval": interval_seconds,
                "func": func,
                "args": args,
                "kwargs": kwargs,
                "next_run": time.time() + interval_seconds,
                "is_running": False,
            }
            self._condition.notify()

        return task_id

    def run_self_scheduled(self, func: Callable, delay_s: float = 0.0, fallback_s: float = 1.0) -> str:
        """Runs func in the thread pool after delay_s, then again after the delay in seconds it
        returns each time; after fallback_s when it returns None or raises. For work whose cadence
        depends on what it found, which a fixed interval would run too often or too late. Stopped
        with stop_periodic(); wake() brings a run forward."""
        import uuid

        task_id = str(uuid.uuid4())
        with self._condition:
            self._periodic_tasks[task_id] = {
                "func": func,
                "args": (),
                "kwargs": {},
                "next_run": time.time() + max(0.0, delay_s),
                "is_running": False,
                "self_scheduled": True,
                "fallback": fallback_s,
                # A wake() while the task runs: applied when the run returns its own delay
                "wake_at": None,
            }
            self._condition.notify()
        return task_id

    def wake(self, task_id: str, delay_s: float = 0.0):
        """Brings a self-scheduled task's next run forward to delay_s from now, if that is
        sooner than it is due; never later."""
        with self._condition:
            task = self._periodic_tasks.get(task_id)
            if task is None or not task.get("self_scheduled"):
                return
            at = time.time() + max(0.0, delay_s)
            if task["is_running"]:
                if task["wake_at"] is None or at < task["wake_at"]:
                    task["wake_at"] = at
            elif at < task["next_run"]:
                task["next_run"] = at
                self._notify_if_sooner(at)

    def _notify_if_sooner(self, at: float):
        """Caller holds the condition."""
        if self._wakeup_at is None or at < self._wakeup_at:
            self._condition.notify()

    def _dispatch_self_scheduled(self, task: dict):
        """Caller holds the condition. The next run is set when this one returns, so a run
        longer than its delay is never skipped or overlapped, only followed at once."""
        task["is_running"] = True
        task["next_run"] = float("inf")
        future = self.executor.submit(task["func"])

        def callback(f, t=task):
            try:
                delay = f.result()
            except BaseException:
                delay = None
            if delay is None:
                delay = t["fallback"]
            with self._condition:
                t["is_running"] = False
                at = time.time() + max(0.0, delay)
                if t["wake_at"] is not None:
                    at = min(at, t["wake_at"])
                    t["wake_at"] = None
                t["next_run"] = at
                self._notify_if_sooner(at)

        future.add_done_callback(callback)

    def stop_periodic(self, task_id: str):
        """Removes a periodic task and updates the scheduler."""
        with self._condition:
            if self._periodic_tasks.pop(task_id, None):
                # Notify just in case we deleted the task the scheduler was waiting for
                self._condition.notify()

    def _scheduler_loop(self):
        """The precision clock thread that sleeps exactly as long as needed."""
        while True:
            with self._condition:
                if not self._running:
                    break

                now = time.time()
                next_wakeup = None

                # SINGLE PASS: Dispatch tasks and calculate the next wakeup time
                for task in self._periodic_tasks.values():
                    if task.get("self_scheduled"):
                        if not task["is_running"] and now >= task["next_run"]:
                            self._dispatch_self_scheduled(task)
                        if next_wakeup is None or task["next_run"] < next_wakeup:
                            next_wakeup = task["next_run"]
                        continue
                    if now >= task["next_run"]:
                        if not task["is_running"]:
                            task["is_running"] = True
                            future = self.executor.submit(task["func"], *task["args"], **task["kwargs"])

                            # Ensure the callback modifies state under the condition lock
                            def make_done_callback(t=task):
                                def callback(f):
                                    with self._condition:
                                        t["is_running"] = False

                                return callback

                            future.add_done_callback(make_done_callback())

                        # Advance the next run time strictly based on its last target, not 'now',
                        # to prevent the schedule from drifting over hours/days.
                        # (Fallback to 'now' if it fell massively behind to prevent infinite catch-up storms)
                        if now - task["next_run"] > task["interval"] * 2:
                            task["next_run"] = now + task["interval"]
                        else:
                            task["next_run"] += task["interval"]

                    # Calculate next_wakeup in the same pass
                    if next_wakeup is None or task["next_run"] < next_wakeup:
                        next_wakeup = task["next_run"]

                if not self._running:
                    break

                # Sleep until the next task is due, or until interrupted
                if next_wakeup is None or next_wakeup == float("inf"):
                    self._wakeup_at = None
                    self._condition.wait()
                else:
                    self._wakeup_at = next_wakeup
                    # Recalculate time just before sleeping to account for the few
                    # microseconds spent dispatching tasks in the loop above
                    sleep_time = next_wakeup - time.time()
                    if sleep_time > 0:
                        self._condition.wait(timeout=sleep_time)
                self._wakeup_at = None

    def shutdown(self, wait=True):
        """Kills the scheduler immediately and shuts down the worker pool."""
        with self._condition:
            self._running = False
            self._condition.notify()  # Instantly wake the scheduler so it can exit

        # Wait for the scheduler thread to actually exit before shutting down the executor -
        # otherwise it can race a pending dispatch pass and call executor.submit() after
        # executor.shutdown() has already run, raising "cannot schedule new futures after shutdown".
        self._scheduler_thread.join()
        self.executor.shutdown(wait=wait)
