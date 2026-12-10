# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import gc
import signal
import sys
import threading
import traceback
from time import perf_counter, time
from types import SimpleNamespace
from typing import Optional

from qtpy.QtCore import QCoreApplication, QEvent, QObject, Qt, QThread, QTimer, Signal, Slot
from qtpy.QtGui import QAction, QFont, QGuiApplication
from qtpy.QtWidgets import (
    QDockWidget,
    QInputDialog,
    QLabel,
    QMainWindow,
    QMenu,
    QTabWidget,
    QToolBar,
    QToolButton,
    QVBoxLayout,
    QWidget,
)
from shiboken6 import isValid

from blinkview import __version__ as blinkview_version
from blinkview.core.batch_queue import BatchQueue
from blinkview.core.config_manager import ConfigManager
from blinkview.core.config_schema import PLOTS_ROOT, WATCHES_ROOT
from blinkview.ui.constants import WidgetName
from blinkview.ui.gui_context import GUIContext
from blinkview.ui.native_dark_mode import set_native_dark_mode
from blinkview.ui.utils.config_node_manager import ConfigNodeManager
from blinkview.ui.utils.in_development import set_as_in_development
from blinkview.ui.utils.ui_state_handler import UIStateHandler
from blinkview.ui.utils.update_checker import check_for_updates_silently
from blinkview.ui.utils.view_presets import ViewPresetStore, current_screen_fingerprint, screens_match
from blinkview.ui.utils.window_manager import WindowManager, bring_to_front_all
from blinkview.ui.utils.window_title import set_title_prefix, titled
from blinkview.ui.widget_registry import build_widget_factory_map, import_registerable_widgets
from blinkview.ui.widgets.config.style_config import StyleConfig
from blinkview.ui.widgets.config_tool_button_widget import SourcesToolButton
from blinkview.ui.widgets.device_sidebar import DeviceSidebarWidget
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.ui.widgets.pipelines_sidebar import PipelinesSidebarWidget
from blinkview.ui.widgets.playback_control import PlaybackControlWidget
from blinkview.ui.widgets.plotter import add_plot_view, plot_view_title
from blinkview.ui.widgets.TelemetryWatch import TelemetryWatch
from blinkview.ui.widgets.title_bar import TitleBar
from blinkview.ui.widgets.toast import ToastManager, ToastType

# Imported here, not where it is used: the dispatcher is created on first import and delivers
# its toasts on the thread it was created on, which has to be this (the UI) thread.
from blinkview.ui.widgets.toast_dispatcher import toast_dispatcher
from blinkview.ui.widgets.update_widget import check_post_update
from blinkview.ui.windows.detached_tab_window import DetachedTabWindow
from blinkview.ui.windows.startup_splash import COMPILING_STATUS, StartupSplash
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.format_metric import format_metric
from blinkview.utils.used_modules import print_used_modules

# The widget classes behind build_widget_factory_map() (and their Numba warmups) register
# themselves on import; the list of them lives in widget_registry, shared with `blink setup`.
import_registerable_widgets()

# poll_queue collects the young generations once a second and everything this often.
FULL_GC_INTERVAL_S = 60


# Layout presets (plans/view-layout-presets.md): how long the screen set must stay unchanged before
# a matching preset is offered, and how long that offer stays up.
SCREEN_CHANGE_SETTLE_MS = 2000
SCREEN_CHANGE_PROMPT_SECONDS = 20.0

# How long a notice with a button (Registry.notify_user, e.g. Undo of an agent's config change) stays up.
USER_NOTICE_ACTION_SECONDS = 20.0

# How often to check whether the profile files were saved by someone else (one stat() each).
PROFILE_WATCH_INTERVAL_MS = 2000

# The saved views of the toolbar's Watch and Plot menus: kind -> (label, GUI config root).
_SAVED_VIEW_KINDS = {"watch": ("Watch", WATCHES_ROOT), "plot": ("Plot", PLOTS_ROOT)}


class _ShutdownWorker(QObject):
    """Runs Registry.stop() on a background QThread so shutdown-time compression (cold storage
    segments + each file logger's final part - see core/registry.py's stop(on_progress=...))
    doesn't freeze the UI thread. Not run via SystemContext.tasks.run_task: Registry.stop()
    itself calls self.system_ctx.tasks.shutdown(), which joins that same executor's threads -
    running stop() *through* the executor it shuts down would deadlock.

    finished/progress are ordinary Qt signals - since a BlinkMainWindow instance (the connected
    receiver) lives on the main thread while this worker runs on the background QThread, Qt
    auto-marshals these as queued connections, so the receiving slots always run safely on the
    main thread with no manual locking needed."""

    finished = Signal()
    progress = Signal(int, int, str)

    def __init__(self, registry):
        super().__init__()
        self.registry = registry

    def run(self):
        # finished must fire even if stop() raises - closeEvent ignores every close until it does,
        # so a failed stop() would otherwise leave the window stuck on "Compressing files..."
        try:
            self.registry.stop(on_progress=lambda i, total, label: self.progress.emit(i, total, label))
        except Exception:
            traceback.print_exc()
        finally:
            self.finished.emit()


class _WarmupBridge(QObject):
    """Marshals Registry.warmup()'s on_progress callback and its completion (both on a TaskManager
    worker thread) onto the main thread - same queued-signal reasoning as _ShutdownWorker."""

    progress = Signal(float, str)  # fraction of the whole warmup, callback label
    finished = Signal()


class _SessionRotationWorker(QObject):
    """Runs Registry.rotate_session() on a background QThread - it waits for every FileLogger to
    hand over its part, persists and compresses the old session's in-memory data, and so can take
    seconds (see plans/session-rotation.md). Same signal-marshalling reasoning as
    _ShutdownWorker: finished/failed are delivered to the main-thread receiver as queued calls."""

    finished = Signal(str)  # new session folder name
    failed = Signal(str)  # error message

    def __init__(self, registry, display_name: Optional[str]):
        super().__init__()
        self.registry = registry
        self.display_name = display_name

    def run(self):
        try:
            _old_dir, new_dir = self.registry.rotate_session(self.display_name)
        except Exception as e:
            self.failed.emit(str(e))
            return
        self.finished.emit(new_dir.name)


class _SessionRotationRequest:
    """One rotation asked for from outside the UI thread, and where its outcome is handed back."""

    def __init__(self, display_name: Optional[str]):
        self.display_name = display_name
        self.done = threading.Event()
        self.old_dir = None
        self.new_dir = None
        self.error: Optional[str] = None

    def finish(self, new_dir=None, error: Optional[str] = None):
        self.new_dir = new_dir
        self.error = error
        self.done.set()


class _SessionRotationBridge(QObject):
    """Registry.session_rotation_handler for the GUI: lets a non-UI thread (the mcp_server
    pipeline's request thread) run a rotation exactly like the Rotate button. `requested` is
    emitted on the caller's thread and delivered to BlinkMainWindow as a queued call - same
    reasoning as _ShutdownWorker."""

    TIMEOUT_SECONDS = 120

    requested = Signal(object)  # _SessionRotationRequest

    def request(self, display_name: Optional[str] = None):
        """Blocks the calling (non-UI) thread until the rotation finished. Returns
        (old_dir, new_dir) like Registry.rotate_session."""
        request = _SessionRotationRequest(display_name)
        self.requested.emit(request)
        if not request.done.wait(self.TIMEOUT_SECONDS):
            raise TimeoutError(f"Session rotation did not finish within {self.TIMEOUT_SECONDS} s")
        if request.error is not None:
            raise RuntimeError(request.error)
        return request.old_dir, request.new_dir


class _ViewRequestBridge(QObject):
    """Registry.open_view_handler for the GUI: `requested` is emitted on the caller's thread
    (the mcp_server pipeline's request thread) and delivered to BlinkMainWindow as a queued
    call - same reasoning as _ShutdownWorker."""

    requested = Signal(str, str)  # kind, id


class _ReplayLoadBridge(QObject):
    """Marshals UnifiedLogReplay's on_part_progress/on_finished callbacks (invoked on its own
    background thread - see UnifiedLogReplay.start()) onto the main/UI thread, the same reasoning
    as _ShutdownWorker above: Qt auto-marshals signal emission across threads to a queued call on
    whatever thread the connected slot's receiver lives on, as long as that receiver (here, the
    BlinkMainWindow instance connecting to these signals) was created on the main thread."""

    progress = Signal(int, int, str)
    finished = Signal()


# The startup splash (plans/startup-splash.md): how long after the warmup the layout restore may
# take before the windows are revealed anyway, and the pause between the reveal and starting the
# devices, so a frame with the windows on it is painted first.
REVEAL_WATCHDOG_MS = 20_000
START_AFTER_REVEAL_MS = 100
# A warm cache loads every kernel in about 2 s; a warmup still running after this is compiling
# (a first start, or the first after an update), and the splash says so.
COMPILING_AFTER_S = 5.0


class BlinkMainWindow(QMainWindow):
    def __init__(
        self,
        registry,
        set_update_version=None,
        main_thread_gc=False,
        splash: Optional[StartupSplash] = None,
    ):
        super().__init__()
        self.resize(1280, 800)
        set_native_dark_mode(self)

        registry.configure_system()

        # The GUI process runs the cyclic GC on this thread only, once startup is over (see
        # _freeze_startup_objects, _start_timers and poll_queue). A pass on a worker thread can
        # free a Qt wrapper there; shiboken then deletes the C++ object from this thread later -
        # a second time, if Qt got to it first (deleteLater, WA_DeleteOnClose).
        self._main_thread_gc = main_thread_gc
        self._full_gc_counter = 0

        use_frameless = False  # Set to False to see the standard window frame (useful for debugging)

        self.gui_context = GUIContext()
        self.logger = registry.logger_creator("gui")()
        self.logger_lag = None

        self.gui_context.set_logger(self.logger)
        self.gui_context.set_register_log_target(self.register_log_target)
        self.gui_context.set_deregister_log_target(self.deregister_log_target)

        if set_update_version is not None:

            def set_update_and_close(ver):
                set_update_version(ver)
                self.close()

            self.gui_context.set_update_version = set_update_and_close

        self.gui_context.set_registry(registry)

        fm = self.gui_context.registry.file_manager
        # Standalone is indicated at the end only if necessary
        mode_suffix = " (Standalone)" if fm.standalone_mode else ""
        # Every other window/dialog title gets the same "{project} / {profile} - " prefix via titled().
        set_title_prefix(fm.project_name, fm.profile_name, getattr(fm, "params_label", None))
        self.setWindowTitle(titled(f"{QCoreApplication.applicationName()}{mode_suffix} - {blinkview_version}"))

        self.gui_context.registry.configure_system()

        self.gui_context.set_config_manager(ConfigNodeManager(self.gui_context))

        gui_config = ConfigManager(
            fm.get_config_path("gui"),
            fm.get_session_path("gui", suffix="autosave"),
            {"watches": {}, "plots": {}},
        )

        self.gui_context.set_gui_config_handler(gui_config)
        self.gui_context.set_gui_config_manager(ConfigNodeManager(self.gui_context, gui_config))

        # Another BlinkView instance on the same profile (one per board, see --params) - or a
        # text editor - may save the profile files while we run. Offer to reload when it does.
        self._profile_reload_offered = False
        self._profile_watch_timer = QTimer(self)
        self._profile_watch_timer.setInterval(PROFILE_WATCH_INTERVAL_MS)
        self._profile_watch_timer.timeout.connect(self._poll_profile_changes)
        if not getattr(self.gui_context.registry, "replay_mode", False):
            self._profile_watch_timer.start()

        self.gui_context.set_widget_factory(self.create_widget)

        # Setup the Toolbar and Button
        self.toolbar = QToolBar("Main Toolbar")
        self.toolbar.setObjectName("MainToolbar")  # Required for state saving later

        self.main_menu_btn = QToolButton()
        self.main_menu_btn.setText("Menu")
        self.main_menu_btn.setPopupMode(QToolButton.InstantPopup)

        # Initialize the menu and connect the "On the Fly" signal
        self.app_menu = QMenu(self)
        self.app_menu.aboutToShow.connect(self.populate_main_menu)
        self.main_menu_btn.setMenu(self.app_menu)
        self.toolbar.addWidget(self.main_menu_btn)

        # --- View: Playback toggle + saved layout presets (plans/view-layout-presets.md) ---
        self.view_btn = QToolButton()
        self.view_btn.setText("View")
        self.view_btn.setPopupMode(QToolButton.InstantPopup)
        self.view_menu = QMenu(self)
        self.view_menu.aboutToShow.connect(self.populate_view_menu)
        self.view_btn.setMenu(self.view_menu)
        self.toolbar.addWidget(self.view_btn)
        self.view_presets = ViewPresetStore(registry.file_manager.get_profile_path("view_presets"))
        # Presets can't be applied until the startup restore (load_ui_state) has finished -
        # applying one mid-way would race _restore_docks_and_tabs.
        self._layout_restored = False

        # Offer a matching preset when monitors come back. Waking monitors fire a burst of
        # add/remove events, so wait for the screen set to settle before looking.
        self._last_screens = current_screen_fingerprint()
        self._screen_change_prompt = None
        self._screen_change_timer = QTimer(self)
        self._screen_change_timer.setSingleShot(True)
        self._screen_change_timer.setInterval(SCREEN_CHANGE_SETTLE_MS)
        self._screen_change_timer.timeout.connect(self._on_screens_settled)
        QGuiApplication.instance().screenAdded.connect(self._on_screens_changed)
        QGuiApplication.instance().screenRemoved.connect(self._on_screens_changed)

        self.btn_open_logs = QAction("Live Logs", self)
        self.btn_open_logs.triggered.connect(lambda _: self.create_widget(WidgetName.LOG_VIEWER, "Live Logs"))
        self.toolbar.addAction(self.btn_open_logs)
        self._wire_table_view_context_menu(self.btn_open_logs, "Live Logs (Table)")

        self.btn_open_system_logs = QAction("System Logs", self)
        self.btn_open_system_logs.triggered.connect(
            lambda _: self.create_widget(
                WidgetName.LOG_VIEWER, "System Logs", params={"allowed_device": "SYSTEM", "show_hidden": True}
            )
        )
        self.toolbar.addAction(self.btn_open_system_logs)
        self._wire_table_view_context_menu(
            self.btn_open_system_logs,
            "System Logs (Table)",
            params={"allowed_device": "SYSTEM", "show_hidden": True},
        )

        # --- Telemetry Action ---
        self.btn_open_telemetry = QAction("Telemetry", self)
        # Use an icon if you have one, e.g., QIcon("chart.png")
        self.btn_open_telemetry.triggered.connect(
            lambda _: self.create_widget(WidgetName.TELEMETRY_TABLE, "Live Telemetry")
        )
        self.toolbar.addAction(self.btn_open_telemetry)

        # --- Rotate: starts a new session (plans/session-rotation.md) ---
        # A QToolButton rather than a QAction - it needs a right-click handler (name the new
        # session first). Nothing keeps running in the old session: logs, in-memory data and
        # snapshots are finished there, and every view starts over in the new one.
        self.rotate_button = QToolButton()
        self.rotate_button.setText("Rotate")
        self.rotate_button.clicked.connect(lambda: self.start_session_rotation())
        self.rotate_button.setContextMenuPolicy(Qt.CustomContextMenu)
        self.rotate_button.customContextMenuRequested.connect(self._prompt_session_rotation_name)
        if registry.replay_mode:
            self.rotate_button.setEnabled(False)
            self.rotate_button.setToolTip("Not available while replaying a session")
        else:
            self.rotate_button.setToolTip(
                "Rotate session: finish the current session (log files, stored data and snapshots are "
                "closed there) and start a fresh one - every view starts over empty.\n"
                "Right-click to name the new session first."
            )
        # Toolbar order: Menu, View, Rotate, Playback, Devices | Live Logs, System Logs, Telemetry, Watch, Plot | rate.
        # Rotate/Playback/Devices are created further down than the log buttons, so they're inserted
        # in front of Live Logs rather than appended.
        self.rotate_tool_action = self.toolbar.insertWidget(self.btn_open_logs, self.rotate_button)

        self.watch_button = QToolButton()
        self.watch_button.setText("Watch")
        self.watch_button.clicked.connect(self.show_watch_menu)

        self.toolbar.addWidget(self.watch_button)

        # Saved plot views (wiki:plans/saved-plot-views.md), the same menu shape as Watch.
        self.plot_button = QToolButton()
        self.plot_button.setText("Plot")
        self.plot_button.setToolTip("Open a saved plot view, or start a new one")
        self.plot_button.clicked.connect(self.show_plot_menu)
        self.toolbar.addWidget(self.plot_button)

        # --- Sidebar Setup ---
        self.sources_dock = QDockWidget("Sources", self)
        self.sources_dock.setObjectName("SourcesDock")  # Required for state saving later
        self.sources_dock.setAllowedAreas(Qt.LeftDockWidgetArea | Qt.RightDockWidgetArea)
        self.addDockWidget(Qt.LeftDockWidgetArea, self.sources_dock)

        self.sources_dock.setVisible(False)

        self.pipelines_dock = QDockWidget("Pipelines", self)
        self.pipelines_dock.setObjectName("PipelinesDock")
        self.pipelines_dock.setAllowedAreas(Qt.LeftDockWidgetArea | Qt.RightDockWidgetArea)
        self.addDockWidget(Qt.LeftDockWidgetArea, self.pipelines_dock)

        self.pipelines_dock.setVisible(False)

        # --- Devices Toggle: shows/hides the Sources and Pipelines docks together ---
        # Right-click keeps the Sources context menu (add/edit/enable sources, send commands).
        self.sources_tool_btn = SourcesToolButton(
            self.gui_context.config_manager.create_node("/sources"), self.gui_context
        )
        self.sources_tool_btn.setText("Devices")
        self.sources_tool_btn.setToolTip(
            "Show/hide the Sources and Pipelines sidebars.\nRight-click to manage sources."
        )
        self.sources_tool_btn.clicked.connect(self._set_device_docks_visible)
        self.sources_dock.visibilityChanged.connect(self._sync_device_docks_button)
        self.pipelines_dock.visibilityChanged.connect(self._sync_device_docks_button)
        self._sync_device_docks_button()
        self.devices_tool_action = self.toolbar.insertWidget(self.btn_open_logs, self.sources_tool_btn)
        self.toolbar.insertSeparator(self.btn_open_logs)

        self.toolbar.addSeparator()

        # Create the MPS Label
        self.mps_label = QLabel("0 msg/s")
        self.mps_label.setMinimumWidth(100)
        # Use a monospace font so the toolbar doesn't "jump" when numbers change
        self.mps_label.setFont(QFont("Consolas", 9) if sys.platform == "win32" else QFont("Monospace", 9))
        self.mps_label.setStyleSheet("color: #eee; margin-right: 10px;")  # Dim it slightly to look like a status
        self.toolbar.addWidget(self.mps_label)

        # Counters for calculation
        self._last_stats = {"pushed": 0, "popped": 0, "dropped": 0, "now": time()}
        # self._last_mps_time = perf_counter()

        # --- Set up the Central Tabbed Workspace ---
        self.central_tabs = QTabWidget()
        self.central_tabs.setTabsClosable(True)  # Allow users to close config tabs
        self.central_tabs.tabCloseRequested.connect(self.close_tab)

        # Optional: Make it look a bit more like a modern IDE
        self.central_tabs.setDocumentMode(True)

        self.central_tabs.tabBar().setContextMenuPolicy(Qt.CustomContextMenu)
        self.central_tabs.tabBar().customContextMenuRequested.connect(self.show_tab_context_menu)

        # Sidebars are created later, as part of the staged startup sequence in load_ui_state()
        self.device_sidebar = None
        self.pipelines_sidebar = None

        # Keep a list so Python's garbage collector doesn't destroy our floating windows
        self.window_manager = WindowManager()

        # One global playback control widget per session (mirrors registry.playback_clock's
        # one-per-session lifecycle), shared by every log-viewer tab rather than embedded per-tab.
        self.playback_control = PlaybackControlWidget(self.gui_context)
        # Hidden by default outside replay; setChecked() below runs before toggled is connected,
        # so set visibility explicitly. A saved profile restores it via ui_state_handler - except
        # in replay mode, where it's always shown (scrubbing is the point of a replay).
        show_playback = bool(getattr(registry, "replay_mode", False))
        self.playback_control.setVisible(show_playback)

        self.action_view_playback = QAction("Playback", self)
        self.action_view_playback.setCheckable(True)
        self.action_view_playback.setChecked(show_playback)
        self.action_view_playback.toggled.connect(self.playback_control.setVisible)
        self.toolbar.insertAction(self.devices_tool_action, self.action_view_playback)

        if use_frameless:
            self.main_container = QWidget()
            self.main_layout = QVBoxLayout(self.main_container)
            self.main_layout.setContentsMargins(0, 0, 0, 0)
            self.main_layout.setSpacing(0)

            # Add Custom Title Bar
            self.title_bar = TitleBar(self)
            self.main_layout.addWidget(self.title_bar)

            # Set the container as the actual central widget

            # Wire the Hamburger Menu
            self.title_bar.menu_btn.clicked.connect(self.show_main_menu)

            self.setWindowFlags(Qt.FramelessWindowHint | Qt.Window)
            self.toolbar.setMovable(False)
            self.main_layout.addWidget(self.toolbar)

            self.main_layout.addWidget(self.playback_control)

            self.main_layout.addWidget(self.central_tabs)

            self.setCentralWidget(self.main_container)
        else:
            self.addToolBar(self.toolbar)

            self.main_container = QWidget()
            self.main_layout = QVBoxLayout(self.main_container)
            self.main_layout.setContentsMargins(0, 0, 0, 0)
            self.main_layout.setSpacing(0)
            self.main_layout.addWidget(self.playback_control)
            self.main_layout.addWidget(self.central_tabs)

            self.setCentralWidget(self.main_container)

        # Backend Integration
        self.input_queue = BatchQueue()
        self.put = self.input_queue.put
        # self.timestamp_formatter = ConsoleTimestampFormatter()

        self.log_targets = []

        # self.gui_context.registry.subscribe(self)

        # Signal Handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        self.last_poll_time = perf_counter()

        self._numba_compile_end = 0
        self._numba_compile_start = 0

        # Background Numba warmup (see _start_warmup) - kept alive until it finishes.
        self._warmup_bridge: Optional[_WarmupBridge] = None
        self._warmup_cancel: Optional[threading.Event] = None
        self._warmup_started = 0.0
        self._warmup_label = ""
        self._warmup_clock = QTimer(self)  # the splash's elapsed seconds during a compile
        self._warmup_clock.setInterval(1000)
        self._warmup_clock.timeout.connect(self._update_warmup_status)

        # Up until _reveal(); run.py's, or load_ui_state() makes one. While it is, this window
        # and the restored floating windows are shown at opacity 0.
        self._splash: Optional[StartupSplash] = splash
        self._reveal_watchdog = QTimer(self)
        self._reveal_watchdog.setSingleShot(True)
        self._reveal_watchdog.setInterval(REVEAL_WATCHDOG_MS)
        self._reveal_watchdog.timeout.connect(self._on_reveal_watchdog)

        # UI Poller (Runs here, updates the log window)
        self.gui_context.set_theme(StyleConfig())

        self.logger_fast_timer = self.logger.child("timer_fast")

        self.logger_gc = self.logger.child("gc")

        self.fps_slow = 1
        self.timeout_slow = 1000 // self.fps_slow
        self.timeout_fast = self.gui_context.theme.ui_update_rate_ms
        self.timer_fast = QTimer(self)
        self.timer_fast.timeout.connect(self.poll_queue)

        # 1FPS Structure Syncer
        self.timer_slow = QTimer(self)
        self.timer_slow.timeout.connect(self.gui_context.on_heartbeat)

        self.widget_factories = build_widget_factory_map()

        self.gui_context.set_gui_state_handler(UIStateHandler(self))
        self.gui_context.registry.file_manager.set_gui_context(self.gui_context)

        self.gui_context.set_reattach_tab(self.reattach_tab)

        self.device_toolbars = {}
        self.sources_node = self.gui_context.config_manager.create_node("/sources")
        self.sources_node.on_update(self.sync_device_toolbars)

        self.watches_node = None
        self.plots_node = None

        # Shutdown-time compression progress state (see closeEvent) - kept as instance attrs so
        # the toast/thread/worker aren't garbage-collected mid-flight.
        self._shutdown_ready_to_close = False
        self._shutdown_toast = None
        self._shutdown_thread: Optional[QThread] = None
        self._shutdown_worker: Optional[_ShutdownWorker] = None

        # Session rotation in progress (see start_session_rotation) - same keep-alive reasoning.
        self._session_rotation_thread: Optional[QThread] = None
        self._session_rotation_worker: Optional[_SessionRotationWorker] = None
        self._session_rotation_toast = None
        self._close_after_rotation = False
        # A rotation asked for through Registry.request_session_rotation, waiting for its result.
        self._session_rotation_request: Optional[_SessionRotationRequest] = None
        self._session_rotation_bridge = _SessionRotationBridge(self)
        self._session_rotation_bridge.requested.connect(self._on_session_rotation_requested)
        registry.session_rotation_handler = self._session_rotation_bridge.request
        registry.user_notice_handler = self._show_user_notice
        registry.gui_config = self.gui_context.gui_config
        self._view_request_bridge = _ViewRequestBridge(self)
        self._view_request_bridge.requested.connect(self._on_view_requested)
        registry.open_view_handler = self._view_request_bridge.requested.emit

        # Replay-load progress state (see start_replay) - same "keep it alive / dismissable"
        # reasoning as the shutdown-toast state above.
        self._replay_load_toast = None
        self._replay_load_bridge: Optional[_ReplayLoadBridge] = None
        self._replay_start_ts_ns: Optional[int] = None  # set by start_replay's on_finished
        self._replay_end_ts_ns: Optional[int] = None  # set by start_replay's on_finished

        dev_print("[BlinkMainWindow] Initialization complete.")

    def load_ui_state(self):
        """Staged startup sequence, run once the window is shown (at opacity 0, behind the
        startup splash - plans/startup-splash.md):
        1. move the window to its final position
        2. numba warmup on a background thread, its progress on the splash; the toolbar stays
           disabled until step 7
        3. add the sources/pipelines sidebars
        4. restore other windows and tabs, the floating ones invisible too
        5. reveal: every window turns visible at once, the splash closes
        6. registry.start() - the devices start once the windows are on screen
        7. re-enable the toolbar, start main-window timers
        8. show the ready toast
        9. check for updates

        Steps 3+ only run once the warmup has finished: nothing on the GUI thread may call a
        Numba kernel while it runs (it would block on Numba's compiler lock or compile the kernel
        itself), and the restored widgets do.
        """
        if self._splash is None:
            self._splash = StartupSplash()
            self._splash.center_on_cursor_screen()
            self._splash.show()
        self._splash.close_requested = self.close
        # Toasts raised before the reveal (user notices, replay-load progress) wait for it.
        ToastManager.hold(self)

        self.gui_context.gui_state.restore_window_geometry(
            self.gui_context.registry.file_manager.get_gui_state_path(for_load=True),
            self._on_window_positioned,
        )

    def _on_window_positioned(self):
        if self._splash is not None:
            # Stays where it started (the cursor's screen) - moving it after the main window's
            # geometry is known was a visible jump.
            self._splash.raise_()

        self._start_warmup()

    def _start_warmup(self):
        """Runs registry.warmup() on the TaskManager pool so the splash keeps painting during a
        cold-cache compile (~75 s; measured in plans/background-warmup.md). A warm cache takes the
        same path, it only loads the kernels."""
        registry = self.gui_context.registry
        self._set_startup_controls_enabled(False)

        self._warmup_started = perf_counter()
        self._warmup_label = ""
        if self._splash is not None:
            self._splash.set_progress(0.0)
            self._update_warmup_status()
            self._warmup_clock.start()

        bridge = _WarmupBridge(self)
        bridge.progress.connect(self._on_warmup_progress)
        bridge.finished.connect(self._on_warmup_finished)
        self._warmup_bridge = bridge
        self._warmup_cancel = threading.Event()

        self._numba_compile_start = registry.now_ns()
        future = registry.system_ctx.tasks.run_task(
            registry.warmup, on_progress=bridge.progress.emit, cancel=self._warmup_cancel
        )
        # Worker thread: only emit, the slot runs on the main thread.
        future.add_done_callback(lambda _future: bridge.finished.emit())

    def _update_warmup_status(self):
        if self._splash is None:
            return
        elapsed = perf_counter() - self._warmup_started
        compiling = elapsed >= COMPILING_AFTER_S
        self._splash.set_status(COMPILING_STATUS if compiling else "Loading kernels...")
        self._splash.set_elapsed(elapsed if compiling else None)

    def _on_warmup_progress(self, fraction, label):
        if label:
            self._warmup_label = label
        if self._splash is not None:
            self._splash.set_progress(fraction, self._warmup_label)
            self._update_warmup_status()

    def _on_warmup_finished(self):
        self._numba_compile_end = self.gui_context.registry.now_ns()
        self._warmup_bridge = None
        self._warmup_clock.stop()

        if self.gui_context.is_shutting_down:
            return  # closed mid-warmup (see closeEvent) - don't build the UI we're tearing down
        if self._main_thread_gc:
            self._freeze_startup_objects()
        if self._splash is not None:
            self._splash.set_progress(None)
            self._splash.set_elapsed(None)
            self._splash.set_status("Restoring windows...")
            self._reveal_watchdog.start()
        self._add_sidebars()

    def _freeze_startup_objects(self):
        """Takes everything alive now - modules, classes, the registry, the loaded kernels - out
        of the collector's sight, so poll_queue's full collections don't walk it every time. It
        all lives as long as the process; the widgets a user can close are created after this."""
        gc_start = perf_counter()
        collected = gc.collect()
        gc.freeze()
        self.logger_gc.debug(
            "freeze | %.3f ms | collected %d | frozen %d",
            (perf_counter() - gc_start) * 1000,
            collected,
            gc.get_freeze_count(),
        )

    def _set_startup_controls_enabled(self, enabled):
        """The toolbar (and the frameless title bar's menu) opens widgets and dialogs that need
        compiled kernels and a started registry, so it's disabled until startup has finished."""
        self.toolbar.setEnabled(enabled)
        title_bar = getattr(self, "title_bar", None)
        if title_bar is not None:
            title_bar.menu_btn.setEnabled(enabled)

    def _add_sidebars(self):
        devices_config_node = self.gui_context.config_manager.create_node("/sources")
        self.device_sidebar = DeviceSidebarWidget(devices_config_node, gui_context=self.gui_context)
        self.sources_dock.setWidget(self.device_sidebar)

        self.sources_dock.setVisible(True)

        pipelines_config_node = self.gui_context.config_manager.create_node("/pipelines")
        self.pipelines_sidebar = PipelinesSidebarWidget(pipelines_config_node, gui_context=self.gui_context)
        # self.pipelines_sidebar.device_added.connect(self.on_add_device)
        self.pipelines_dock.setWidget(self.pipelines_sidebar)

        self.pipelines_dock.setVisible(True)

        self._restore_docks_and_tabs()

    def _restore_docks_and_tabs(self):
        self.gui_context.gui_state.load_ui_state(
            self.gui_context.registry.file_manager.get_gui_state_path(for_load=True),
            self._on_layout_restored,
            keep_hidden=self._splash is not None,
        )

    def _on_layout_restored(self):
        self._reveal()
        QTimer.singleShot(START_AFTER_REVEAL_MS, self._start_registry_unless_closing)

    def _start_registry_unless_closing(self):
        if not self.gui_context.is_shutting_down:
            self._start_registry()

    def _reveal(self):
        """Every window turns visible at once and the splash closes. Runs once."""
        splash, self._splash = self._splash, None
        if splash is None:
            return
        self._reveal_watchdog.stop()

        self.setWindowOpacity(1.0)
        # This window last, so it is the one that ends up on top of the reveal
        # (window_manager.bring_to_front_all re-maps them in order where it has to).
        bring_to_front_all([*self.gui_context.gui_state.reveal_hidden_windows(), self])
        ToastManager.release(self)
        splash.finish()

    def _on_reveal_watchdog(self):
        # A restore step dropped its callback, or one is stuck: an app with every window
        # invisible is worse than a half-restored one. registry.start() is still left to the
        # restore chain.
        self.logger.warn(
            "Layout restore did not finish within %d ms - revealing the windows anyway", REVEAL_WATCHDOG_MS
        )
        self._reveal()

    def changeEvent(self, event):
        # Before the reveal this window is invisible but owns the taskbar button: clicking it
        # should bring the splash up, not activate nothing.
        if event.type() == QEvent.ActivationChange and self._splash is not None and self.isActiveWindow():
            self._splash.raise_()
        super().changeEvent(event)

    def _start_registry(self):
        self._layout_restored = True
        self.gui_context.registry.start()
        self._set_startup_controls_enabled(True)
        self._start_timers()

    def _start_timers(self):
        registry = self.gui_context.registry
        self.timer_slow.start(self.timeout_slow)

        # Set last_poll_time to the future to avoid false lag detection on the first tick
        self.last_poll_time = registry.now_ns() + self.timeout_fast * 1_000_000
        self.timer_fast.start(self.timeout_fast)

        if self._main_thread_gc:
            # Automatic until here: the warmup's compiler garbage is far too much to pile up
            # between two passes. From now on poll_queue is the only collector.
            gc.disable()

        self._show_ready_toast()

    def _show_ready_toast(self):
        registry = self.gui_context.registry
        compile_time = (self._numba_compile_end - self._numba_compile_start) / 1_000_000_000.0
        compile_msg = ""

        if compile_time > 2:
            compile_msg = f" | {compile_time:.0f} sec"

        if registry.warmup_success:
            message = f"System ready{compile_msg}"
            toast_type = ToastType.SUCCESS
            duration = 5.0
        else:
            message = f"Compilation failed: {registry.warmup_error}"
            toast_type = ToastType.ERROR
            duration = 15.0

        ToastManager.show(message, toast_type, duration, parent=self)

        QTimer.singleShot(1000, lambda: check_for_updates_silently(self.gui_context, parent=self))

    def _set_device_docks_visible(self, visible: bool):
        self.sources_dock.setVisible(visible)
        self.pipelines_dock.setVisible(visible)

    def _sync_device_docks_button(self, _visible=None):
        """Button stays checked while either dock is open, so closing one dock via its own X
        doesn't untick it - a click then hides the other one too."""
        either_open = not self.sources_dock.isHidden() or not self.pipelines_dock.isHidden()
        self.sources_tool_btn.setChecked(either_open)

    def register_log_target(self, target):
        """Adds a target that expects a 'process_log_batch(list)' method."""
        if target not in self.log_targets:
            self.log_targets.append(target)

    def deregister_log_target(self, target):
        if target in self.log_targets:
            print(f"[BlinkMainWindow] Deregistering log target: {hex(id(target))}")
            self.log_targets.remove(target)

    def show_main_menu(self):
        menu = QMenu(self)
        menu.addAction("New Project")
        menu.addAction("Settings")
        menu.addSeparator()
        menu.addAction("Exit", self.close)

        # Show menu below the hamburger button
        btn = self.title_bar.menu_btn
        menu.exec(btn.mapToGlobal(btn.rect().bottomLeft()))

    def fetch_system_schema(self, callback):
        """Simulates fetching the entire system schema for the settings page."""
        system_ctx = self.gui_context.registry.system_ctx

        def fetch():
            try:
                print("[Fetching] system schema")
                schema = self.gui_context.registry.config.get_by_path()
                print(f"[Fetching] system schema: {schema}")
                callback(schema)
            except Exception as e:
                print(f"[Fetching] error fetching system schema: {e}")

        system_ctx.tasks.run_task(fetch)

    def _wire_table_view_context_menu(self, action, tab_name, params=None):
        """Adds a right-click context menu to a toolbar action's button that opens the
        table-based log viewer as an alternative to the action's normal (text viewer) behavior."""
        button = self.toolbar.widgetForAction(action)
        if button is None:
            return

        button.setContextMenuPolicy(Qt.CustomContextMenu)

        def show_menu(pos):
            menu = QMenu(self)
            table_action = menu.addAction("Open as Table")
            table_action.triggered.connect(
                lambda: self.create_widget(WidgetName.LOG_TABLE_VIEWER, tab_name, params=params or {})
            )
            menu.exec_(button.mapToGlobal(pos))

        button.customContextMenuRequested.connect(show_menu)

    # --- Core Tab Management Helpers ---

    def focus_tab_if_exists(self, tab_name):
        """Checks if a tab exists, focuses it if it does, and returns True."""
        for i in range(self.central_tabs.count()):
            if self.central_tabs.tabText(i) == tab_name:
                self.central_tabs.setCurrentIndex(i)
                return True
        return False

    def add_tab_focused(self, widget, tab_name):
        """Adds a new tab and immediately switches focus to it."""
        tab_index = self.central_tabs.addTab(widget, tab_name)
        self.central_tabs.setCurrentIndex(tab_index)

    def populate_main_menu(self):
        """Generates the main application menu dynamically."""
        menu = self.app_menu
        menu.clear()

        # Core Config Actions
        settings_act = menu.addAction("Settings")
        settings_act.triggered.connect(
            lambda: self.gui_context.config_manager.show(
                "/", "System", drop_keys=["plugins", "version", "pipelines", "sources"]
            )
        )

        plugins_act = menu.addAction("Plugins")
        plugins_act.triggered.connect(lambda: self.gui_context.config_manager.show("/plugins", "Plugins"))

        params_act = menu.addAction("Profile Parameters...")
        params_act.setToolTip("This instance's profile parameters: change them live, save them as a set")
        params_act.triggered.connect(self.show_profile_params_dialog)

        changed = any(m.poll_external_change() for m in self._profile_config_managers())
        reload_act = menu.addAction("Reload Profile from Disk" + (" (changed)" if changed else ""))
        reload_act.setToolTip("Apply changes saved to this profile by another BlinkView instance or an editor")
        reload_act.triggered.connect(self.reload_profile_from_disk)

        menu.addSeparator()

        # Dynamic Content: Context-Aware Actions
        # Example: Only show 'Close All Tabs' if there are tabs open
        # if self.central_tabs.count() > 0:
        #     close_all_act = menu.addAction("❌ Close All Tabs")
        #     close_all_act.triggered.connect(self.close_all_tabs)  # You'll need to implement this
        #     menu.addSeparator()

        # List Recently Opened Watches (Optional Fun Feature)
        # You can pull this from your gui_config
        # watches = self.watches_node.config or {}
        # if watches:
        #     recent_menu = menu.addMenu("Recent Watches")
        #     for wid, data in list(watches.items())[:5]:  # Show top 5
        #         name = data.get("tab_name", wid)
        #         act = recent_menu.addAction(name)
        #         act.triggered.connect(lambda checked=False, w=wid: self.open_watch(w))

        update_act = menu.addAction("Check for updates")
        update_act.triggered.connect(
            lambda: self.create_widget(WidgetName.UPDATE_WIDGET, "Updates", as_window=True, reattach_on_close=False)
        )

        # set_as_in_development(update_act, self)

        menu.addSeparator()
        load_menu = menu.addMenu("Load Session...")
        self._populate_replay_menu(load_menu)

        # Global Exit
        menu.addSeparator()
        exit_act = menu.addAction("Quit")
        exit_act.triggered.connect(self.close)

    def show_profile_params_dialog(self):
        from blinkview.ui.native_dark_mode import set_native_dark_mode
        from blinkview.ui.widgets.profile_params_dialog import ProfileParamsDialog

        dialog = getattr(self, "_profile_params_dialog", None)
        if dialog is None:
            dialog = self._profile_params_dialog = ProfileParamsDialog(self.gui_context, self)
            set_native_dark_mode(dialog)
        dialog.refresh()
        dialog.show()
        dialog.raise_()
        dialog.activateWindow()
        return dialog

    # --- Profile changed on disk (another instance / an editor) ---

    def _profile_config_managers(self) -> list:
        managers = [self.gui_context.registry.config, self.gui_context.gui_config]
        return [m for m in managers if m is not None and hasattr(m, "poll_external_change")]

    def _poll_profile_changes(self):
        """Offers a reload once per pending change (the menu action stays available)."""
        if self._profile_reload_offered:
            return
        if not any(m.poll_external_change() for m in self._profile_config_managers()):
            return
        self._profile_reload_offered = True
        ToastManager.show(
            "This profile was changed on disk (another BlinkView instance or an editor).",
            ToastType.INFO,
            duration=15,
            action_text="Reload",
            action_callback=self.reload_profile_from_disk,
            parent=self,
        )

    def reload_profile_from_disk(self):
        """Applies the on-disk profile (and GUI config, e.g. watches) to this running instance.
        Runs off the UI thread like any config edit - pipelines may restart."""
        self._profile_reload_offered = False
        managers = self._profile_config_managers()
        return self.gui_context.registry.system_ctx.tasks.run_task(lambda: [m.reload_from_disk() for m in managers])

    # --- View menu / layout presets (plans/view-layout-presets.md) ---

    def populate_view_menu(self):
        menu = self.view_menu
        menu.clear()

        params = self._params_label()
        # This params set's presets first, then untagged ones, then other sets' (labelled).
        names = sorted(
            self.view_presets.names(),
            key=lambda n: {params: 0, None: 1}.get(self.view_presets.params_of(n), 2),
        )
        current_screens = current_screen_fingerprint()
        ready = self._layout_restored

        if names:
            for name in names:
                preset = self.view_presets.get(name) or {}
                saved_screens = preset.get("screens") or []
                label = f"{name}  ({len(saved_screens)} screen{'s' if len(saved_screens) != 1 else ''})"
                saved_params = preset.get("params")
                if saved_params is not None and saved_params != params:
                    label += f"  [{saved_params}]"
                if not screens_match(saved_screens, current_screens):
                    label += "  - different screens"
                act = menu.addAction(label)
                act.setEnabled(ready)
                act.triggered.connect(lambda checked=False, n=name: self.apply_view_preset(n))
        else:
            empty_act = menu.addAction("(no saved layouts)")
            empty_act.setEnabled(False)

        menu.addSeparator()
        save_act = menu.addAction("Save Current Layout As...")
        save_act.setEnabled(ready)
        save_act.triggered.connect(self.save_view_preset_as)

        if names:
            update_menu = menu.addMenu("Update with Current Layout")
            update_menu.setEnabled(ready)
            rename_menu = menu.addMenu("Rename")
            delete_menu = menu.addMenu("Delete")
            for name in names:
                update_menu.addAction(name).triggered.connect(lambda checked=False, n=name: self._store_view_preset(n))
                rename_menu.addAction(name).triggered.connect(lambda checked=False, n=name: self.rename_view_preset(n))
                delete_menu.addAction(name).triggered.connect(lambda checked=False, n=name: self.delete_view_preset(n))

        menu.addSeparator()

        offer_act = menu.addAction("Offer Layout When Screens Change")
        offer_act.setCheckable(True)
        offer_act.setChecked(self.view_presets.offer_on_screen_change)
        offer_act.setToolTip("When monitors are connected or disconnected, offer the saved layout matching them")
        offer_act.toggled.connect(lambda on: setattr(self.view_presets, "offer_on_screen_change", on))

    def _params_label(self):
        """This instance's params set label (`--params left`), or None - tags the layout presets
        it saves, so each board's instance is offered its own layout."""
        return getattr(self.gui_context.registry.file_manager, "params_label", None)

    def apply_view_preset(self, name: str):
        preset = self.view_presets.get(name)
        if not preset:
            return

        saved_screens = preset.get("screens") or []
        current_screens = current_screen_fingerprint()
        if not screens_match(saved_screens, current_screens):
            answer = MessageBox.question(
                self,
                "Apply layout",
                f"'{name}' was saved with {len(saved_screens)} screen(s) in a different arrangement "
                f"than the {len(current_screens)} connected now.\n"
                "Windows meant for a missing screen will be docked back as tabs.\n\nApply anyway?",
            )
            if answer != MessageBox.Btn.Yes:
                return

        self.gui_context.gui_state.apply_layout(
            preset.get("state", {}),
            on_complete=lambda: ToastManager.show(f"Layout '{name}' applied", ToastType.SUCCESS, 3, parent=self),
        )

    def save_view_preset_as(self):
        screens = current_screen_fingerprint()
        default = f"{len(screens)} screen{'s' if len(screens) != 1 else ''}"
        params = self._params_label()
        if params:  # presets are shared by all sets - keep this one's from overwriting another's
            default = f"{params} - {default}"
        name, ok = QInputDialog.getText(self, titled("Save layout"), "Layout name:", text=default)
        name = name.strip()
        if not ok or not name:
            return
        if name in self.view_presets:
            answer = MessageBox.question(self, "Save layout", f"A layout named '{name}' already exists. Overwrite it?")
            if answer != MessageBox.Btn.Yes:
                return
        self._store_view_preset(name)

    def _store_view_preset(self, name: str):
        try:
            self.view_presets.save(
                name, self.gui_context.gui_state.get_data(), current_screen_fingerprint(), params=self._params_label()
            )
        except Exception as e:
            ToastManager.show(f"Could not save layout: {e}", ToastType.ERROR, 5, parent=self)
            return
        ToastManager.show(f"Layout '{name}' saved", ToastType.SUCCESS, 3, parent=self)

    def rename_view_preset(self, name: str):
        new_name, ok = QInputDialog.getText(self, titled("Rename layout"), "New name:", text=name)
        new_name = new_name.strip()
        if not ok or not new_name or new_name == name:
            return
        try:
            self.view_presets.rename(name, new_name)
        except (KeyError, ValueError) as e:
            ToastManager.show(f"Could not rename layout: {e}", ToastType.ERROR, 5, parent=self)

    def delete_view_preset(self, name: str):
        answer = MessageBox.question(self, "Delete layout", f"Delete layout '{name}'?")
        if answer == MessageBox.Btn.Yes:
            self.view_presets.delete(name)

    def _on_screens_changed(self, _screen=None):
        # (Re)start the settle timer - only the last event of a burst leads to a check.
        self._screen_change_timer.start()

    def _on_screens_settled(self):
        """Screens stopped changing: if the setup really is different now and a preset was saved
        for exactly this setup, offer it in a toast."""
        screens = current_screen_fingerprint()
        if screens_match(self._last_screens, screens):
            return  # e.g. a monitor flickered off and on again
        self._last_screens = screens

        # A previous offer is for a screen setup that no longer exists.
        prompt, self._screen_change_prompt = self._screen_change_prompt, None
        if prompt is not None and isValid(prompt):
            prompt.dismiss()

        if not self._layout_restored or not self.view_presets.offer_on_screen_change:
            return
        name = self.view_presets.best_match(screens, params=self._params_label())
        if name is None:
            return

        self._screen_change_prompt = ToastManager.show(
            f"Screens changed. Apply layout '{name}'?",
            ToastType.INFO,
            SCREEN_CHANGE_PROMPT_SECONDS,
            action_text="Apply",
            action_callback=lambda: self.apply_view_preset(name),
            parent=self,
        )

    def _populate_replay_menu(self, load_menu):
        """Populates 'Load Session...' with one action per past run in this project.
        If this window is already running in replay_mode, picking one loads it in-place via
        UnifiedLogReplay. Otherwise replay_mode is fixed at Registry construction time, so
        picking one relaunches the app as a new process in replay mode targeting that session."""
        from blinkview.utils.session_lister import (
            format_session_label,
            list_sessions,
            resolve_log_root,
            unified_log_parts,
        )

        log_dir, project_name = resolve_log_root()
        sessions = [s for s in list_sessions(log_dir, project_name) if unified_log_parts(s)]

        if not sessions:
            empty_act = load_menu.addAction("(no previous sessions found)")
            empty_act.setEnabled(False)
            return

        already_replaying = getattr(self.gui_context.registry, "replay_mode", False)

        for session_info in sessions[:25]:
            act = load_menu.addAction(format_session_label(session_info))
            if already_replaying:
                act.triggered.connect(lambda checked=False, s=session_info: self.start_replay(s))
            else:
                act.triggered.connect(lambda checked=False, s=session_info: self._relaunch_as_replay(s))

    def start_replay(self, session_info):
        """Loads a previously-recorded session's unified log into Central Storage.
        Only meaningful when this window's registry was launched with replay_mode=True.

        This path never touches registry.sources (UnifiedLogReplay pushes straight into
        registry.central) - replay mode is never auto-detected from configured sources, so
        load_replay_session must be called explicitly here, now that we already know the
        session's own folder (session_info.path).

        While UnifiedLogReplay is streaming this session's historical rows in, central's normal
        input_queue draining is paused (registry.central.pause_ingest()) so nothing else -
        typically this process's own live SystemLogger messages - can interleave with (and get
        lower sequence numbers than) the historical backfill still in progress. Once the reader
        finishes, CircularLogPool.freeze_cold_storage_from_now() marks that point so everything
        from here on is excluded from this session's cold storage (see
        CircularLogPool._should_archive_to_cold), then ingest resumes."""
        from blinkview.parsers.unified_log_replay import UnifiedLogReplay
        from blinkview.utils.session_lister import unified_log_parts

        registry = self.gui_context.registry

        # A previous run with cold_storage_persist_on_close enabled may have already archived
        # this exact session's data (CentralStorage resolves cold_storage_dir to
        # replay_source_dir/cold while replaying - see CentralStorage._resolve_cold_storage_dir),
        # and CircularLogPool.__init__ remounts it directly (see
        # CircularLogPool._mount_existing_cold_segments) before this method ever runs. In that
        # case, re-parsing the unified log here would silently duplicate every row (fresh
        # sequence numbers layered on top of the already-mounted ones) - skip it entirely and
        # trust what's already mounted. Nothing more is coming for this session either way, so
        # freeze cold storage right away.
        log_pool = registry.central.log_pool if registry.central is not None else None
        if log_pool is not None and log_pool.resumed_from_existing_cold_storage:
            self.logger.info(
                "start_replay: '%s' already resumed from persisted cold storage - skipping unified log parse.",
                session_info.session_id,
            )
            log_pool.freeze_cold_storage_from_now()
            # Captured before load_replay_session opens the self-logging gate, so the cursor
            # lands on the recording's own last row rather than on this process's later logging.
            recording_start_ts_ns, recording_end_ts_ns = log_pool.get_time_bounds()
            registry.load_replay_session(session_info.path)
            # A crashed session has no finished_at - its length comes from the recording itself.
            registry.set_replay_recording_bounds(recording_start_ts_ns, recording_end_ts_ns)
            if registry.playback_clock is not None:
                registry.playback_clock.stop_following_end(recording_end_ts_ns or None)
            return
        else:
            parts = unified_log_parts(session_info)
            if not parts:
                self.logger.warn("start_replay: no unified log found in session '%s'", session_info.session_id)
                return

            bridge = _ReplayLoadBridge(self)
            self._replay_load_bridge = bridge  # keep alive for the duration of the load
            self._replay_load_toast = ToastManager.show_persistent(
                f"Loading file 0 of {len(parts)}...", parent=self, progress=0.0
            )
            bridge.progress.connect(self._on_replay_load_progress)
            bridge.finished.connect(self._on_replay_load_finished)

            registry.central.pause_ingest()

            def on_finished():
                # Runs on the replay reader's own background thread - freezing/resuming ingest
                # is plain Python/threading state, not a Qt call, so it's safe to do directly
                # here rather than marshaling it through the bridge too.
                registry.central.log_pool.freeze_cold_storage_from_now()
                # The recording's last row, read while ingest is still paused - once it resumes,
                # this process's own queued self-logging lands after it and moves the pool's end.
                first_ts_ns, last_ts_ns = registry.central.log_pool.get_time_bounds()
                self._replay_start_ts_ns = first_ts_ns or None
                self._replay_end_ts_ns = last_ts_ns or None
                registry.central.resume_ingest()
                bridge.finished.emit()

            replay_reader = UnifiedLogReplay(
                parts,
                central=registry.central,
                on_part_progress=lambda i, total, label: bridge.progress.emit(i, total, label),
                on_finished=on_finished,
            )
            replay_reader.bind_system(
                registry.system_ctx, SimpleNamespace(get_logger=registry.logger_creator("replay"))
            )
            replay_reader.start()

        registry.load_replay_session(session_info.path)

    @Slot(int, int, str)
    def _on_replay_load_progress(self, current: int, total: int, label: str):
        if self._replay_load_toast is not None:
            self._replay_load_toast.set_message(f"Loading file {current} of {total} ({label})")
            # Reported as each part *starts* (1-based), so current - 1 parts are done.
            if total > 0:
                self._replay_load_toast.set_progress((current - 1) / total)

    @Slot()
    def _on_replay_load_finished(self):
        if self._replay_load_toast is not None:
            self._replay_load_toast.dismiss()
            self._replay_load_toast = None
        self._replay_load_bridge = None

        # The cursor has been following the end of the data while it streamed in (see
        # Registry.load_replay_session) - pin it to the recording's last row now that it's known.
        registry = self.gui_context.registry
        # A crashed session has no finished_at in its metadata.json, so the seek bar's fixed
        # length comes from the recording itself (no-op when the metadata already gave it).
        registry.set_replay_recording_bounds(self._replay_start_ts_ns, self._replay_end_ts_ns)
        clock = registry.playback_clock
        if clock is not None:
            clock.stop_following_end(self._replay_end_ts_ns)
        self._replay_start_ts_ns = None
        self._replay_end_ts_ns = None

    def _relaunch_as_replay(self, session_info):
        """Spawns `blink replay <session_id>` as a new process. Called from a normal (non-replay)
        session, where this window's own registry was already constructed with replay_mode=False
        - that flag is fixed at Registry construction, so an existing live session can't be
        flipped into replay mode in-place."""
        import subprocess
        import sys

        self.logger.info("Relaunching in replay mode for session '%s'", session_info.session_id)
        subprocess.Popen([sys.executable, "-m", "blinkview", "replay", session_info.session_id])

    def create_widget(self, cls_name, name, as_window=False, show=True, params=None, reattach_on_close=False):
        """Routes a string class name to the correct factory method."""

        # Prevent duplicate tabs using the helper
        if params is None:
            params = {}

        if params.get("tab_name") is None:
            params["tab_name"] = name

        if self.focus_tab_if_exists(name):
            return None

        if self.window_manager.raise_window(name):
            return None

        # window or tab doesnt exist, we need to create it

        dev_print(f"[BlinkMainWindow] Opening widget: {cls_name} with name: {name} (as_window={as_window})")
        factory = self.widget_factories.get(cls_name)

        if not factory:
            print(f"Warning: Unknown widget class '{cls_name}'.")
            return None

        # Instantiate core widget
        widget = factory(self.gui_context, params)

        signal_destroy = getattr(widget, "signal_destroy", None)

        # Route to correct container
        if as_window:
            floating_win = DetachedTabWindow(self.gui_context, widget, name, reattach=reattach_on_close)

            if signal_destroy:
                signal_destroy.connect(lambda _: floating_win.force_destroy())

            self.window_manager.register(floating_win, widget)
            if show:
                floating_win.show()
            return floating_win
        else:
            self.add_tab_focused(widget, name)

            if signal_destroy:
                signal_destroy.connect(self.close_tab_by_widget)
            return widget

    def poll_queue(self):
        """Drains the queue, monitors UI lag, and yields to the event loop if budgeted time is exceeded."""
        try:
            # print("[BlinkMainWindow] Polling log queue...")
            registry = self.gui_context.registry
            now_ns = registry.now_ns
            now = now_ns()
            drift_ns = now - self.last_poll_time
            self.last_poll_time = now

            # self.logger_fast_timer.debug(
            #     f"off={drift_ns / 1_000_000 - self.timeout_fast:.3f} last={drift_ns / 1_000_000:.3f}"
            # )

            # If the gap is significantly larger than our ~16.6ms target, the UI is lagging
            if drift_ns / 1_000_000 > self.timeout_fast * 2:  # More than 2 frames late
                msg = f"[UI Monitor] Thread Lag Detected: {drift_ns / 1_000_000:.1f}ms since last poll!"

                print(msg)

                if (logger_lag := self.logger_lag) is None:
                    logger_lag = self.logger_lag = self.logger.child("lag")

                logger_lag.warn("%.1f ms", drift_ns / 1_000_000)

            time_budget = (
                self.timeout_fast * 0.8 / 1000
            )  # Spend at most 80% of the frame time processing logs, converted to seconds

            current_stats = registry.central.input_queue.get_stats()
            elapsed = current_stats["now"] - self._last_stats["now"]

            if elapsed >= 1.0:
                if self._main_thread_gc:
                    self._full_gc_counter += 1

                    gc_level = 1

                    if self._full_gc_counter >= FULL_GC_INTERVAL_S:
                        gc_level = 2
                        self._full_gc_counter = 0

                    gc_start = now_ns()
                    collected = gc.collect(gc_level)
                    gc_duration_ms = (now_ns() - gc_start) / 1_000_000
                    self.logger_gc.debug("gc %d | %.3f ms | collected %d", gc_level, gc_duration_ms, collected)

                # Calculate Deltas
                new_msgs = current_stats["pushed"] - self._last_stats["pushed"]
                out_msgs = current_stats["popped"] - self._last_stats["popped"]
                dropped = current_stats["dropped"] - self._last_stats["dropped"]

                # Calculate Rates
                in_mps = int(new_msgs / elapsed)
                out_mps = int(out_msgs / elapsed)

                # Calculate Backlog (Queue Depth)
                backlog = current_stats["total"]
                capacity_pct = (backlog / current_stats["maxlen"]) * 100

                current_rows, max_rows, max_sequence = registry.central.log_pool.get_counts()

                # Update UI
                # Formatting: "In: 150,000 msg/s | Out: 148,000 msg/s | Buffer: 12%"
                # msg = f"In: {in_mps} | Out: {out_mps} | Backlog: {backlog} ({capacity_pct:.1f}%) | pool: {current_rows} / {max_rows} ({current_rows / max_rows * 100:.1f}%)"
                msg = f"{format_metric(in_mps)} | {current_rows / max_rows * 100:.1f}% of {format_metric(max_rows)} | {format_metric(max_sequence)}"
                self.mps_label.setText(msg)

                # Optional: Highlight drop rate if it's non-zero
                if dropped > 0:
                    drop_mps = int(dropped / elapsed)
                    # self.status_label.setText(f"⚠️ Dropping {drop_mps:,} msg/s")

                # registry.system_ctx.array_pool.audit()

                # 5. Store current snapshot as the 'last' for next time
                self._last_stats = current_stats

            self.gui_context.on_update()

        except Exception as e:
            self.logger.exception("Error while polling queue", exc=e)
            print(f"[BlinkMainWindow] Error while polling queue: {e}")

    def _signal_handler(self, signum, frame):
        print(f"\n[BlinkView] Received signal {signum}. Initiating graceful shutdown...")
        self.close()

    # --- Session rotation (Rotate button) ---------------------------------------------------

    def _prompt_session_rotation_name(self, _pos=None):
        """Right-click on Rotate: name the new session before starting it."""
        if not self.rotate_button.isEnabled():
            return
        current = self.gui_context.registry.file_manager.session_display_name
        name, ok = QInputDialog.getText(self, titled("New session"), "Session name:", text=current)
        if ok and name.strip():
            self.start_session_rotation(name.strip())

    def start_session_rotation(self, display_name: Optional[str] = None) -> bool:
        """Ends the current session and starts a new one (Registry.rotate_session) without
        blocking the UI. Returns False if one can't start now (replay mode, already rotating,
        shutting down).

        Order matters: state that's otherwise only written at close - GUI layout/tabs/widget
        state and GUI config - is saved into the old session *here*, on the UI thread, because
        collecting it walks live widgets. The rotation itself then runs on a worker thread, and
        _on_session_rotated finishes the new session's GUI snapshots back on the UI thread."""
        registry = self.gui_context.registry
        if registry.replay_mode or self._session_rotation_thread is not None or self.gui_context.is_shutting_down:
            return False

        registry.file_manager.save_gui()  # workspace copies + the old session's `final` snapshots

        self.rotate_button.setEnabled(False)
        self._session_rotation_toast = ToastManager.show_persistent("Starting new session...", parent=self)

        thread = QThread(self)
        worker = _SessionRotationWorker(registry, display_name)
        worker.moveToThread(thread)
        thread.started.connect(worker.run)
        worker.finished.connect(self._on_session_rotated)
        worker.failed.connect(self._on_session_rotation_failed)
        worker.finished.connect(thread.quit)
        worker.failed.connect(thread.quit)
        self._session_rotation_thread = thread
        self._session_rotation_worker = worker
        thread.start()
        return True

    @Slot(object)
    def _show_user_notice(self, message: str, action_text: Optional[str] = None, action=None):
        """Registry.user_notice_handler: called on any thread, the dispatcher's signal takes the
        toast to the UI thread. One with a button stays long enough to be clicked."""
        toast_dispatcher.notify(
            message,
            duration=USER_NOTICE_ACTION_SECONDS if action_text else 5.0,
            action_text=action_text,
            action_callback=action,
            parent=self,
        )

    def _on_view_requested(self, kind: str, view_id: str):
        """A view asked for from another thread (see _ViewRequestBridge). An open one is
        brought forward instead of opened twice (create_widget)."""
        # Not through open_watch/open_plot: their node only exists once the menu was opened.
        if kind == "watch":
            watch = self.gui_context.gui_config.get_by_path(f"/watches/{view_id}")
            if isinstance(watch, dict):
                name = watch.get("name", "Default")
                self.create_widget(WidgetName.TELEMETRY_WATCH, f"Watch {name}", params={"id": view_id})
        elif kind == "plot":
            view = self.gui_context.gui_config.get_by_path(f"/{PLOTS_ROOT}/{view_id}")
            if isinstance(view, dict):
                self._open_plot_widget(view_id, view.get("name") or view_id)

    def _on_session_rotation_requested(self, request: _SessionRotationRequest):
        """A rotation asked for from another thread (see _SessionRotationBridge)."""
        request.old_dir = self.gui_context.registry.file_manager.session_dir
        if not self.start_session_rotation(request.display_name):
            request.finish(error="A new session can't be started now (replay, already rotating, or closing)")
            return
        self._session_rotation_request = request

    def _answer_session_rotation_request(self, error: Optional[str] = None):
        request, self._session_rotation_request = self._session_rotation_request, None
        if request is not None:
            request.finish(new_dir=self.gui_context.registry.file_manager.session_dir, error=error)

    @Slot(str)
    def _on_session_rotated(self, new_session_name: str):
        fm = self.gui_context.registry.file_manager
        # GUI config autosaves follow to the new session folder, which also gets its `start`
        # snapshots (copies of the workspace files saved in start_session_rotation).
        gui_config = self.gui_context.gui_config
        if gui_config is not None:
            gui_config.autosave_path = fm.get_session_path("gui", suffix="autosave")
        # The rotation itself is done. A snapshot that raised left the window "rotating" for good:
        # the caller waited out its timeout and every close was put off until a rotation end.
        try:
            fm.snapshot_gui_start()
        except Exception as e:
            print(f"[MainWindow] Could not snapshot the GUI state into the new session: {e!r}")

        self._answer_session_rotation_request()
        self._finish_session_rotation()
        ToastManager.show(f"New session: {new_session_name}", ToastType.SUCCESS, 3, parent=self)

    @Slot(str)
    def _on_session_rotation_failed(self, error: str):
        print(f"[MainWindow] Session rotation failed: {error}")
        self._answer_session_rotation_request(error=error)
        self._finish_session_rotation()
        ToastManager.show(f"Could not start a new session: {error}", ToastType.ERROR, 5, parent=self)

    def _finish_session_rotation(self):
        if self._session_rotation_toast is not None:
            self._session_rotation_toast.dismiss()
            self._session_rotation_toast = None
        if self._session_rotation_thread is not None:
            # quit() directly, not only via the worker.finished -> thread.quit connection: the
            # QThread object lives on this (main) thread, so that connection is queued behind this
            # very slot - wait() would otherwise block until its timeout.
            self._session_rotation_thread.quit()
            self._session_rotation_thread.wait(5000)
        self._session_rotation_thread = None
        self._session_rotation_worker = None
        self.rotate_button.setEnabled(not self.gui_context.registry.replay_mode)

        if self._close_after_rotation:
            self._close_after_rotation = False
            self.close()

    def closeEvent(self, event):
        """Clean up all resources when the Main Window closes.

        Registry.stop() now does real work at shutdown (cold-storage + file-logger zstd
        compression - see core/registry.py's stop(on_progress=...)) that can take a while, so
        this defers the actual close instead of blocking the UI thread on it:
        - First call: ignore the close, show a progress toast, and run Registry.stop() on a
          background thread (see _ShutdownWorker above).
        - While that's running: further close attempts (e.g. the user clicks the close button
          again) are simply ignored - no-op, nothing to restart.
        - Once the worker's finished signal arrives (_on_shutdown_compression_done): do the rest
          of what this method used to do synchronously after registry.stop() returned, then call
          self.close() again to re-enter this method.
        - Final call (_shutdown_ready_to_close): accept immediately - compression has genuinely
          finished by this point, never before, no matter how long it took.
        """
        if self._shutdown_ready_to_close:
            if self._splash is not None:
                self._splash.finish()  # closed before the reveal
                self._splash = None
            event.accept()
            return

        if self.gui_context.is_shutting_down:
            # Shutdown already in progress on the background thread - nothing to do yet.
            event.ignore()
            return

        if self._session_rotation_thread is not None:
            # Registry.stop() must not race a rotation still moving files between sessions -
            # close as soon as it finishes instead (see _finish_session_rotation).
            self._close_after_rotation = True
            event.ignore()
            return

        print("Closing BlinkView...")
        self.gui_context.is_shutting_down = True
        event.ignore()

        if self._splash is not None:
            # Closed before the reveal: the splash stays up until the window has really closed.
            self._reveal_watchdog.stop()
            self._warmup_clock.stop()
            self._splash.set_progress(None)
            self._splash.set_elapsed(None)
            self._splash.set_status("Closing...")

        if self._warmup_cancel is not None:
            # Stops a still-running warmup at its next callback/sub-step, so Registry.stop()'s
            # tasks.shutdown() waits seconds for that worker thread instead of the whole compile.
            self._warmup_cancel.set()

        if self._layout_restored:
            # is_shutting_down is already set: a save that raised (a get_state() that can't be
            # serialised, a locked file) left the registry running and every later close ignored.
            try:
                self.gui_context.registry.file_manager.save_gui()
            except Exception as e:
                print(f"[MainWindow] Could not save the GUI state: {e!r}")
        else:
            # Closed before startup restored the saved layout (e.g. during the warmup): what's on
            # screen isn't the user's layout, so saving it would overwrite theirs.
            print("Startup not finished - keeping the saved layout")

        self._start_shutdown_compression()

    def _start_shutdown_compression(self):
        from blinkview.ui.widgets.toast import ToastManager

        self._shutdown_toast = ToastManager.show_persistent("Compressing files...", parent=self, progress=0.0)

        self._shutdown_thread = QThread(self)
        self._shutdown_worker = _ShutdownWorker(self.gui_context.registry)
        self._shutdown_worker.moveToThread(self._shutdown_thread)
        self._shutdown_thread.started.connect(self._shutdown_worker.run)
        self._shutdown_worker.progress.connect(self._on_shutdown_progress)
        self._shutdown_worker.finished.connect(self._on_shutdown_compression_done)
        self._shutdown_worker.finished.connect(self._shutdown_thread.quit)
        self._shutdown_thread.start()

    @Slot(int, int, str)
    def _on_shutdown_progress(self, current: int, total: int, label: str):
        if self._shutdown_toast is not None:
            self._shutdown_toast.set_message(f"Compressing files... {current} of {total} ({label})")
            # Reported as each file *finishes*, so current files are done.
            if total > 0:
                self._shutdown_toast.set_progress(current / total)

    @Slot()
    def _on_shutdown_compression_done(self):
        if self._shutdown_toast is not None:
            self._shutdown_toast.dismiss()
            self._shutdown_toast = None

        self.timer_fast.stop()
        self.timer_slow.stop()

        self.window_manager.close_all()

        self._shutdown_ready_to_close = True
        self.close()

    @Slot(int)
    def close_tab(self, index: int):
        widget_to_close = self.central_tabs.widget(index)

        if widget_to_close:
            # DEREGISTER IT FIRST
            if hasattr(self, "deregister_log_target"):
                self.deregister_log_target(widget_to_close)

            # Then destroy it
            widget_to_close.close()
            widget_to_close.deleteLater()

        self.central_tabs.removeTab(index)

    def remove_tab_by_widget(self, widget: QWidget):
        """Finds the index of the widget and removes that tab."""
        index = self.central_tabs.indexOf(widget)
        if index != -1:
            print(f"[Main] Removing tab index {index} because widget requested destruction.")
            self.central_tabs.removeTab(index)
            widget.deleteLater()  # Explicitly clean up memory

    def close_tab_by_widget(self, widget: QWidget):
        """Bridge: Finds the tab index for a widget and calls the existing close_tab logic."""
        index = self.central_tabs.indexOf(widget)
        if index != -1:
            self.close_tab(index)
        else:
            # Fallback if the widget isn't in a tab (e.g., it's a window)
            widget.close()
            widget.deleteLater()

    def show_tab_context_menu(self, position):
        """Pops up a menu when the user right-clicks a specific tab."""
        tab_index = self.central_tabs.tabBar().tabAt(position)

        # If they right-clicked empty space on the tab bar, ignore it
        if tab_index < 0:
            return

        menu = QMenu(self)
        detach_action = menu.addAction("↗️ Detach to New Window")

        # Show the menu at the exact mouse coordinates
        global_pos = self.central_tabs.tabBar().mapToGlobal(position)
        action = menu.exec(global_pos)

        if action == detach_action:
            self.detach_tab(tab_index)

    def detach_tab(self, index: int) -> DetachedTabWindow:
        """Removes the widget from the tab and wraps it in a floating window."""
        self.central_tabs.setUpdatesEnabled(False)

        widget = self.central_tabs.widget(index)
        title = self.central_tabs.tabText(index)
        try:
            # Remove it from the tab layout (this does NOT destroy the widget)
            self.central_tabs.removeTab(index)
            widget.setParent(None)

            self.central_tabs.setUpdatesEnabled(True)
            # Wrap it and show it
            floating_win = DetachedTabWindow(self.gui_context, widget, title)
            self.window_manager.register(floating_win, widget)
            floating_win.show()
        finally:
            self.central_tabs.setUpdatesEnabled(True)
        return floating_win

    def reattach_tab(self, widget, title: str):
        """Triggered by the floating window when it is closed."""
        # Add it back to the tab bar
        tab_index = self.central_tabs.addTab(widget, title)

        # Immediately focus the re-attached tab
        self.central_tabs.setCurrentIndex(tab_index)

    def sync_device_toolbars(self, sources_config: dict, schema: dict):
        """Creates or removes toolbars based on the current sources config."""

        # Remove toolbars for sources that no longer exist
        tracked_ids = list(self.device_toolbars.keys())
        for source_id in tracked_ids:
            config = sources_config.get(source_id)

            # If the source was deleted OR it's now disabled, kill the toolbar
            if not config or not config.get("enabled", False):
                toolbar = self.device_toolbars.pop(source_id)
                self.removeToolBar(toolbar)
                toolbar.deleteLater()
                print(f"[UI] Removed toolbar for: {source_id}")

    def show_watch_menu(self):
        """Triggered by the Watch button."""
        self._show_saved_view_menu("watch")

    def show_plot_menu(self):
        """Triggered by the Plot button."""
        self._show_saved_view_menu("plot")

    def _show_saved_view_menu(self, kind: str):
        """The Watch or Plot menu: the saved views of that kind in the GUI config, plus "+ New"."""
        label, root = _SAVED_VIEW_KINDS[kind]
        button = self.watch_button if kind == "watch" else self.plot_button
        node_attr = f"{root}_node"

        # Create the temporary menu
        menu = QMenu(self)
        menu.setAttribute(Qt.WA_DeleteOnClose)

        # Necessary only now: Create the node
        node_didnt_exist = getattr(self, node_attr) is None
        if node_didnt_exist:
            setattr(
                self,
                node_attr,
                self.gui_context.gui_config_manager.create_node(
                    f"/{root}", on_update=lambda config, schema: self._rebuild_menu(menu, config, kind)
                ),
            )
        node = getattr(self, node_attr)

        # Initial Build (likely shows "Loading..." the first time)
        self._rebuild_menu(menu, None if node_didnt_exist else node.config, kind)

        # Position and Show
        pos = button.mapToGlobal(button.rect().bottomLeft())
        menu.exec(pos)

        # Cleanup: When the menu closes, stop listening to updates to prevent
        # the menu from trying to update while it's being garbage collected.
        dev_print(f"[UI] {label} menu closed")
        if node_didnt_exist:
            try:
                node.signal_received.disconnect()
            except (RuntimeError, TypeError):
                pass

    def _rebuild_menu(self, menu: QMenu, config: Optional[dict], kind: str = "watch"):
        """Wipes the menu and populates it with current data."""
        if not menu:
            return
        label, _root = _SAVED_VIEW_KINDS[kind]
        open_fn = self.open_watch if kind == "watch" else self.open_plot
        plural = f"{label.lower()}es" if kind == "watch" else f"{label.lower()} views"

        menu.clear()

        if config is None:
            # loading
            act = menu.addAction(f"Loading {plural}...")
            act.setEnabled(False)
            return

        if not config:
            act = menu.addAction(f"No saved {plural}")
            act.setEnabled(False)
        else:
            for view_id, data in sorted(config.items()):
                name = data.get("name", f"{label} {view_id}")
                action = menu.addAction(name)
                action.triggered.connect(lambda _, vid=view_id: open_fn(vid))

        menu.addSeparator()
        menu.addAction(f"+ New {label}...").triggered.connect(lambda: open_fn(None))

    def open_plot(self, plot_id=None):
        """Opens a saved plot view, or (no plot_id) asks for a name and starts a new, empty one."""
        if plot_id is None:
            name, ok = QInputDialog.getText(
                self, titled("New Plot View"), "Name for the new plot view:", text="New Plot"
            )
            if not ok or not name.strip():
                return None
            name = name.strip()
            plot_id, _write = add_plot_view(
                self.gui_context.gui_config_manager.manager,
                self.gui_context.registry.system_ctx.tasks.run_task,
                name,
            )
        else:
            name = (self.plots_node.get(plot_id) or {}).get("name") or plot_id
        return self._open_plot_widget(plot_id, name)

    def _open_plot_widget(self, plot_id: str, name: str):
        return self.create_widget(WidgetName.TELEMETRY_PLOTTER, plot_view_title(name), params={"id": plot_id})

    def open_watch(self, watch_id=None):
        """Opens a Telemetry Watch tab for the given watch name."""
        # watches = self.watches_node.config
        node = self.watches_node
        if watch_id is None:
            name, ok = QInputDialog.getText(self, titled("New Watch"), "Enter a name for this watch:", text="New Watch")

            # If user clicks 'Cancel' or gives an empty string, abort creation
            if not ok or not name.strip():
                return

            watches = node.get_copy()
            watch_id, conf = TelemetryWatch.new_watch(name)
            watches[watch_id] = conf
            node.send_config(watches)

        else:
            conf = node.get(watch_id)

        name = conf.get("name", "Default")

        self.create_widget(WidgetName.TELEMETRY_WATCH, f"Watch {name}", params={"id": watch_id})
