# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import sys
import traceback
from threading import Event, Lock, Thread
from time import sleep
from types import SimpleNamespace
from typing import Iterable, List

from blinkview.core.bindable import bindable
from blinkview.core.configurable import configurable, configuration_property
from blinkview.core.constants import FactoryCategory, SysCat
from blinkview.core.logger import BaseLogger
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.system_context import SystemContext
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.generate_id import generate_id
from blinkview.utils.settings_updater import update_object_from_config

# Threads a stop() gave up waiting for - see stuck_threads().
_stuck_threads: list = []


def stuck_threads() -> list:
    """The daemon threads that outlived their stop() timeout and still run. Such a thread sits in
    a call that does not return (a driver DLL, a blocking read), so whatever it holds was never
    released - utils/process_exit.py ends the process without waiting for it."""
    _stuck_threads[:] = [thread for thread in _stuck_threads if thread.is_alive()]
    return list(_stuck_threads)


@configuration_property(
    "enabled",
    type="boolean",
    default=False,
    required=True,
    description="Whether this daemon is enabled and should run.",
    ui_remember="True",
)
@configuration_property(
    "logging",
    title="Log incoming data",
    type="object",
    hidden=True,
    _factory=FactoryCategory.FILE_LOGGING,
    _factory_default="default",
)
@configurable
@bindable
class BaseDaemon:
    shared: SystemContext
    local: SimpleNamespace
    logger: BaseLogger

    def __init__(self):

        self.enabled = False
        self._configured = False  # Tracks if initial config has been applied at least once

        # New Thread Lifecycle properties
        self._thread = None
        self._stop_event = Event()

        self.thread_needs_restart = False  # Flag to indicate if a restart is needed after config changes

        self._subscribers_lock = Lock()
        self.subscribers: list = []
        self._subscriptions: list = []

        self.targets: List[SysCat] = []
        self.sources: List[SysCat] = []

        self.file_logger = None  # Optional file logger instance for binary logging

        self.gui_mode = False
        self._yield_msg_counter = 0  # Counter for messages distributed, used to trigger fairness yield

        self._children_lock = Lock()
        self._children: list = []

    @property
    def is_running(self) -> bool:
        """The absolute source of truth for thread state."""
        return self._thread is not None and self._thread.is_alive()

    def apply_config(self, config: dict):
        # The whole config only in dev mode (utils/dev_mode.py): it is long, and logged on every change.
        dev_mode = getattr(getattr(getattr(self, "shared", None), "registry", None), "dev_mode", False)
        if self.logger:
            if dev_mode:
                self.logger.info("%s: Applying config: %s", self.__class__.__name__, config)
            else:
                self.logger.info("%s: Applying config", self.__class__.__name__)

        changed = self.apply_base_config(config)

        try:
            logging_cfg = config.get("logging")
            if logging_cfg is not None:
                # A copy: logging_cfg is the dict apply_base_config just stored as self.logging.
                # A "name" written into it made the next apply see self.logging != the profile's
                # block, so every edit restarted all of the manager's sources/pipelines.
                logging_cfg = {**logging_cfg, "name": self.name}

                if self.logger and dev_mode:
                    self.logger.info("Logging conf: %s", logging_cfg)
                replay_mode = getattr(self.shared.registry, "replay_mode", False)
                # A disabled daemon never distributes anything, so its file logger would only
                # leave an empty part file in every session folder.
                if logging_cfg.get("enabled") and self.enabled and not replay_mode:
                    if self.file_logger is None:
                        ns = SimpleNamespace(
                            get_logger=self.shared.registry.logger_creator("file_logging", self.local.logging_id),
                            logging_id=self.local.logging_id,
                        )
                        self.file_logger = self.shared.factories.build(
                            FactoryCategory.FILE_LOGGING, logging_cfg, self.shared, ns
                        )
                        self.file_logger.start()
                    self.subscribe(self.file_logger)
                else:
                    if self.file_logger:
                        self.file_logger.stop()
                        self.file_logger.clear_all_links()
                        self.shared.registry.file_manager.remove_file_logger(self.file_logger)
                        self.file_logger = None
        except Exception as e:
            if self.logger:
                self.logger.exception("%s: Failed to apply logging.", self.__class__.__name__, exc=e)

        if changed and self._configured:
            self.thread_needs_restart = True

        self._configured = True

        return changed

    def start(self):
        if not self.enabled:
            if self.logger:
                self.logger.info("Not enabled, skipping start.")
            return

        if self.is_running:
            if self.logger:
                self.logger.info("Already running, skipping start.")
            return

        if self.logger:
            self.logger.info("Starting...")

        self._stop_event.clear()

        self._start_children()

        input_queue = getattr(self, "input_queue", None)
        if input_queue is not None:
            if hasattr(input_queue, "reset_shutdown"):
                input_queue.reset_shutdown()

        name = getattr(self, "reference_id", None)
        self._thread = Thread(target=self._run_wrapper, daemon=True, name=f"{self.__class__.__name__}({name})")

        numba_needs_compile = getattr(self, "numba_needs_compile", False)
        if numba_needs_compile:
            msg = f"[{self.__class__.__name__}] Note: This daemon uses Numba and may take a moment to start as it compiles."
            print(msg)
            if self.logger:
                self.logger.warn(msg)

        dev_print(f"[{self.__class__.__name__}] Thread starting...")

        self._thread.start()

        if numba_needs_compile:
            while self.numba_needs_compile:
                sleep(0.1)

            msg = f"[{self.__class__.__name__}] Numba compilation complete, daemon is now running."
            print(msg)
            if self.logger:
                self.logger.warn(msg)

    def stop(self, timeout=5.0):
        if not self.is_running:
            return

        if self.logger:
            self.logger.info("Stopping...")

        self._stop_event.set()  # Signals the loop to exit

        input_queue = getattr(self, "input_queue", None)
        if input_queue is not None and hasattr(input_queue, "trigger_shutdown"):
            input_queue.trigger_shutdown()

        if self._thread:
            self._thread.join(timeout)
            if self._thread.is_alive():
                self._report_stuck_thread(self._thread, timeout)
            else:
                if self.logger:
                    self.logger.info("Stopped cleanly.")
            self._thread = None  # Clean up the reference

        self._stop_children()

    def _report_stuck_thread(self, thread: Thread, timeout):
        """Says where a thread that ignored stop() is blocked. Also on stderr: at shutdown the
        session log is already closing, and the line would otherwise be lost with it."""
        _stuck_threads.append(thread)

        frame = sys._current_frames().get(thread.ident)
        stack = traceback.extract_stack(frame) if frame is not None else []
        where = f"{stack[-1].filename}:{stack[-1].lineno} in {stack[-1].name}" if stack else "unknown"

        if self.logger:
            self.logger.warn("Did not stop within %s seconds. Blocked at %s", timeout, where)
        frames = "".join(traceback.format_list(stack))
        print(f"[{thread.name}] did not stop within {timeout} seconds, blocked at:\n{frames}", file=sys.stderr)

    def restart(self):
        self.thread_needs_restart = False
        if self.logger:
            self.logger.info("Restarting...")
        if self.is_running:
            self.stop()
        self.start()

    def _run_wrapper(self):
        """Wraps the run method to ensure graceful exit logging."""
        try:
            self.run()
        except Exception as e:
            if self.logger:
                self.logger.exception("Crashed during run.", exc=e)

    def run(self):
        """Override this in subclasses. Use `while not self._stop_event.is_set():`"""
        pass

    def subscribe(self, subscriber):
        with self._subscribers_lock:
            if subscriber not in self.subscribers:
                reference_id = getattr(subscriber, "reference_id", subscriber.__class__.__name__)
                if self.logger:
                    self.logger.info("Subscriber: '%s' added", reference_id)
                self.subscribers.append(subscriber)
                if hasattr(subscriber, "track_subscription"):
                    subscriber.track_subscription(self)  # Track the source for cleanup

    def unsubscribe(self, subscriber):
        with self._subscribers_lock:
            if subscriber not in self.subscribers:
                return
            reference_id = getattr(subscriber, "reference_id", subscriber.__class__.__name__)
            if self.logger:
                self.logger.info("Subscriber: '%s' removed", reference_id)
            self.subscribers.remove(subscriber)
        # A stale upstream misleads whoever picks one from the list (a pipeline's time syncer pings
        # through it). Called after the lock is released: the subscriber's untrack can call back
        # into this daemon.
        untrack = getattr(subscriber, "untrack_subscription", None)
        if untrack is not None:
            untrack(self)

    def distribute(self, batch: PooledLogBatch):
        with self._subscribers_lock:
            subs = list(self.subscribers)

        # ts = time()
        # cls_name = self.__class__.__name__
        # for b in batch.iter_human():
        #     print(f"{cls_name}: dist {ts} ... {b}")

        for sub in subs:
            sub.put(batch)

        # UNIVERSAL FAIRNESS GATE
        # if self.gui_mode:
        #     # Optimization: Only sleep(0.001) every ~50,000 messages.
        #     # This keeps the "Liquid GUI" feel without cutting throughput by 50%.
        #     self._yield_msg_counter += batch.size
        #     if self._yield_msg_counter >= 50000:
        #         sleep(0.001)
        #         self._yield_msg_counter = 0

    def update_fields(self, config: dict, fields: Iterable[str]) -> bool:
        return update_object_from_config(self, config, fields)

    def track_subscription(self, source_obj):
        """Adds an upstream source to the tracking list."""
        with self._subscribers_lock:
            if source_obj not in self._subscriptions:
                self._subscriptions.append(source_obj)

    def untrack_subscription(self, source_obj):
        """Forgets an upstream source that no longer sends to this daemon."""
        with self._subscribers_lock:
            if source_obj in self._subscriptions:
                self._subscriptions.remove(source_obj)

    def clear_all_links(self):
        """Unlinks a removed daemon: its upstreams stop sending to it, and its subscribers forget it
        as an upstream. The calls go out after the lock is released, since _subscribers_lock isn't
        reentrant and an upstream's unsubscribe can call back in (AdbReader detaches the process
        monitor it hung on this pipeline, which unsubscribes from it)."""
        with self._subscribers_lock:
            sources = list(self._subscriptions)
            self._subscriptions.clear()
            subscribers = list(self.subscribers)
            self.subscribers.clear()

        for source in sources:
            unsubscribe = getattr(source, "unsubscribe", None)
            if unsubscribe is not None:
                unsubscribe(self)

        for subscriber in subscribers:
            untrack = getattr(subscriber, "untrack_subscription", None)
            if untrack is not None:
                untrack(self)

    @classmethod
    def new_daemon(cls, name, kind, enabled=True, prefix=None, parent: dict = None):
        parent = parent or {}
        id_ = generate_id(prefix, list(parent.keys()))
        conf = {"id": id_, "enabled": True, "type": kind, "name": name}
        return id_, conf

    def __repr__(self):
        return f"{self.__class__.__name__}(reference_id={getattr(self, 'reference_id', None)}, enabled={self.enabled})"

    __str__ = __repr__

    # --- Subthread / Child Management Methods ---

    def register_child(self, child_obj):
        """Registers a subthread daemon component managed by this daemon."""
        with self._children_lock:
            if child_obj not in self._children:
                if self.logger:
                    self.logger.info("Registering child thread object: %s", child_obj)
                self._children.append(child_obj)

                # If parent is already actively running, start the child immediately
                if self.is_running and hasattr(child_obj, "start"):
                    child_obj.start()

    def unregister_child(self, child_obj):
        """Stops and removes a managed child component."""
        with self._children_lock:
            if child_obj in self._children:
                if hasattr(child_obj, "stop"):
                    child_obj.stop()
                self._children.remove(child_obj)

    def _start_children(self):
        """Starts all registered sub-components."""
        with self._children_lock:
            for child in self._children:
                if hasattr(child, "start"):
                    child.start()

    def _stop_children(self, timeout=5.0):
        """Stops all registered sub-components."""
        with self._children_lock:
            for child in self._children:
                if hasattr(child, "stop"):
                    child.stop(timeout=timeout)
