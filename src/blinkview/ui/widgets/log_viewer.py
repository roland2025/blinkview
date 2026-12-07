# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo


from collections import deque

from qtpy.QtCore import Qt, QTimer
from qtpy.QtGui import QAction
from qtpy.QtWidgets import QComboBox, QLineEdit, QSizePolicy, QSplitter, QToolBar, QVBoxLayout, QWidget

from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.log_fetch import LogSegmentScanner, LogTextFetcher
from blinkview.core.playback_clock import PlaybackMode
from blinkview.core.playback_follow import (
    ClockSnapshot,
    FollowActionKind,
    FollowEvent,
    FollowState,
    PlaybackFollowMachine,
)
from blinkview.core.session_generation import session_generation_of
from blinkview.core.types.formatting import FormattingConfig
from blinkview.ui.constants import WidgetName
from blinkview.ui.gui_context import GUIContext
from blinkview.ui.utils.log_velocity_tracker import LogVelocityTracker
from blinkview.ui.widget_registry import register_widget_factory
from blinkview.ui.widgets.kv_filter_line_edit import KvFilterLineEdit
from blinkview.ui.widgets.log_highlighter import LogHighlighter
from blinkview.ui.widgets.log_view_mode import LogViewMode
from blinkview.ui.widgets.module_filter_sidebar import ModuleFilterSidebar
from blinkview.ui.widgets.searchable_log_area import SearchableLogArea
from blinkview.ui.widgets.telemetry_table import TelemetryTable
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.log_filter import LogFilter
from blinkview.utils.log_level import LogLevel
from blinkview.utils.utc_offset import get_local_utc_offset_seconds


@register_widget_factory(WidgetName.LOG_VIEWER)
class LogViewerWidget(QWidget):
    # Live mode keeps only a small tail of blocks for cheap paint/scroll cost; history mode
    # (entered when the user scrolls away from the tail) fetches a bounded window of rows before
    # and after an anchor sequence, mirroring LogTableStore's live/history split (see
    # qt-log-table-viewer skill Sec 1/14) but producing pre-formatted text lines instead of
    # columnar rows, since SearchableLogArea is a QPlainTextEdit rather than a direct-paint grid.
    #
    # The live/follow row budget (self.max_rows) isn't a fixed constant here - it's derived from
    # the text area's actual visible row count (see _update_viewport_row_budget), since most of
    # the time only ~40-50 rows fit on screen and a fixed larger guess just means needlessly
    # filtering/formatting/rendering rows nobody can see.
    HISTORY_BEFORE = 500
    HISTORY_AFTER = 500

    def __init__(self, gui_context, state=None, parent=None):
        super().__init__(parent)

        self.gui_context: GUIContext = gui_context
        # Last seen Registry.session_generation - see _sync_session_generation().
        self._session_generation = session_generation_of(self.gui_context.registry)

        self.setStyleSheet("""QToolButton {
    border-radius: 4px;
    padding: 2px;
}

/* Auto-Pause Highlight */
QToolButton[autoPaused="true"] {
    background-color: #882222; /* Deep Red */
    color: white;
    border: 1px solid #ff4444;
}

/* Optional: Manual Pause Highlight (Amber) */
QToolButton[manualPaused="true"] {
    background-color: #886622; 
    color: white;
}

QToolButton[filterEnabled="true"] {
    border: 2px solid #ff4444;
}
""")

        self.tab_name = ""
        self.allowed_device = None
        self.filtered_module = None
        self.filtered_module_children = False
        self.log_level = LogLevel.ALL.name_conf
        self.filter_sidebar_state = None

        self.show_telemetry = False
        self.show_module_filter = False
        self.show_ts = True
        self.show_dev = True
        self.show_lvl = True
        self.show_mod = True
        self.show_date = False
        self.show_rx_ts = False
        self.show_proc = False
        self.saved_sizes = None

        self.show_hidden = False

        # Playback-follow state machine (see plans/playback-follow-state-machine.md) - replaces
        # what used to be four loose booleans (follow_playback/is_paused/_playback_anchored/
        # force_live) with one FollowState enum + explicit transition table. Constructed before
        # _set_defaults()/restore() below since restore() seeds force_live through it.
        self._playback = PlaybackFollowMachine(supports_freeze=True)

        self.ts_precision = 3
        self.kv_filter_text = ""
        self.search_text = ""

        self._set_defaults()

        if state:
            self.restore(state)

        self.logger = gui_context.logger.child("log_viewer")

        self.prev_apply = 0  # Timestamp of the last apply_updates call for throttling
        self.prev_history_poll = 0  # Timestamp of the last history-mode tail poll, same throttle window

        # Per-tick fetch cap + live tail size. Bootstrap value only - the text area doesn't exist
        # yet to measure real geometry from, so this is immediately superseded by
        # _update_viewport_row_budget() later in __init__ and on every resize after that.
        self.max_rows = 50

        # Live/history mode state (see class docstring comment above).
        self.view_mode = LogViewMode.LIVE
        self.history_anchor_seq = None
        self.history_oldest_seq = None
        self.history_newest_seq = None
        self.history_reached_start = False
        self._programmatic_scroll = False

        # history_anchor_ts_ns mirrors history_anchor_seq but for a timestamp-anchored window
        # (mutually exclusive with it) - set when this tab's current history window was anchored
        # on the global registry.playback_clock's virtual time rather than a manually-scrolled/
        # paused sequence id.
        self.history_anchor_ts_ns = None
        # Last clock.current_ts_ns this tab actually re-fetched under while following - lets
        # apply_updates() skip a redundant kernel scan every ~100ms when REPLAY is paused and
        # sitting still (see the follow branch below).
        self._last_followed_ts_ns = None

        # Sequence id for each currently-retained live-mode block, in the same order/length as
        # the text area's blocks (both bounded to max_rows) - lets history mode anchor on the
        # exact row the user was looking at without the text widget itself tracking per-line
        # metadata.
        self._live_seqs = deque(maxlen=self.max_rows)

        # Main layout
        self.layout = QVBoxLayout(self)
        self.layout.setContentsMargins(0, 0, 0, 0)
        self.layout.setSpacing(0)

        # Toolbar
        self.toolbar = QToolBar("Log Viewer Toolbar", self)
        self.toolbar.setMovable(False)
        self.layout.addWidget(self.toolbar)

        dev_print(
            f"[LogViewer] Initializing allowed_device={self.allowed_device} filtered_module={self.filtered_module} children={self.filtered_module_children} log_level={self.log_level}"
        )
        self.action_toggle_filter = QAction("⧨ Filter", self)
        self.action_toggle_filter.setCheckable(True)
        self.action_toggle_filter.setChecked(self.show_module_filter)

        self.action_toggle_filter.setToolTip("Toggle Module Filter Sidebar")

        self.action_toggle_filter.toggled.connect(self._toggle_module_filter)
        self.toolbar.addAction(self.action_toggle_filter)

        self.toolbar.addSeparator()

        self.level_combo = QComboBox()

        for lvl in LogLevel.LIST_UI:
            self.level_combo.addItem(lvl.name_conf, lvl)  # lvl is the LevelIdentity object

        self.toolbar.addWidget(self.level_combo)

        self.level_combo.currentIndexChanged.connect(self._handle_level_change)

        self.toolbar.addSeparator()
        # --- SHIFT TOGGLES ---
        self.column_actions = {}

        # Add the Master "ALL" Toggle
        self.action_all = QAction("ALL", self)
        self.action_all.setCheckable(True)
        self.action_all.setChecked(True)
        self.action_all.toggled.connect(self._toggle_all_columns)
        self.toolbar.addAction(self.action_all)

        self.column_actions["show_ts"] = self._add_toggle(
            "Time", self.show_ts, lambda c: self._toggle_col("show_ts", c)
        )

        self.column_actions["show_ts"].setToolTip("Toggle Time (Right-click for Date & Precision)")

        time_button = self.toolbar.widgetForAction(self.column_actions["show_ts"])
        time_button.setContextMenuPolicy(Qt.ActionsContextMenu)

        # 2. Add the Date toggle
        action_date = QAction("Show Date", self)
        action_date.setCheckable(True)
        action_date.setChecked(self.show_date)
        action_date.toggled.connect(lambda c: self._toggle_col("show_date", c))
        self.column_actions["show_date"] = action_date
        time_button.addAction(action_date)

        action_rx_ts = QAction("Show Receive Time", self)
        action_rx_ts.setCheckable(True)
        action_rx_ts.setChecked(self.show_rx_ts)
        action_rx_ts.toggled.connect(lambda c: self._toggle_col("show_rx_ts", c))
        self.column_actions["show_rx_ts"] = action_rx_ts
        time_button.addAction(action_rx_ts)

        # 3. Add a visual separator
        separator = QAction(self)
        separator.setSeparator(True)
        time_button.addAction(separator)

        # 4. Add the Precision Radio Group
        from qtpy.QtWidgets import QActionGroup

        self.precision_group = QActionGroup(self)
        self.precision_group.setExclusive(True)  # Acts like radio buttons

        precisions = [("Seconds (s)", 0), ("Milliseconds (ms)", 3), ("Microseconds (us)", 6), ("Nanoseconds (ns)", 9)]

        for label, prec_val in precisions:
            act = QAction(label, self)
            act.setCheckable(True)
            act.setChecked(self.ts_precision == prec_val)

            # The lambda captures the current `prec_val` during loop iteration
            act.triggered.connect(lambda checked, p=prec_val: self._set_ts_precision(p))

            self.precision_group.addAction(act)
            time_button.addAction(act)

        self.column_actions["show_dev"] = self._add_toggle(
            "DEV", self.show_dev, lambda c: self._toggle_col("show_dev", c)
        )
        self.column_actions["show_lvl"] = self._add_toggle(
            "LVL", self.show_lvl, lambda c: self._toggle_col("show_lvl", c)
        )
        self.column_actions["show_proc"] = self._add_toggle(
            "PROC", self.show_proc, lambda c: self._toggle_col("show_proc", c)
        )
        self.column_actions["show_proc"].setToolTip(
            "Show the process name (resolved from PID history - populated by ADB sources only)"
        )
        self.column_actions["show_mod"] = self._add_toggle(
            "MOD", self.show_mod, lambda c: self._toggle_col("show_mod", c)
        )

        self.toolbar.addSeparator()

        self.search_box = QLineEdit()
        self.search_box.setPlaceholderText("Filter device/module/message...")
        self.search_box.setClearButtonEnabled(True)
        self.search_box.setText(self.search_text)
        self.search_box.setMaximumWidth(240)
        self.toolbar.addWidget(self.search_box)

        # Debounced and baked into the same row-level Numba filter kernels as the kv filter
        # (LogFilter.set_text_filter/bake_text_search), rather than filtering the already-
        # rendered text area - so a redraw actually re-scans the backend for matches.
        self._search_timer = QTimer(self)
        self._search_timer.setSingleShot(True)
        self._search_timer.setInterval(200)
        self.search_box.textChanged.connect(lambda _text: self._search_timer.start())

        self.toolbar.addSeparator()

        self.kv_filter_box = KvFilterLineEdit()
        self.kv_filter_box.setMaximumWidth(240)
        self.kv_filter_box.setText(self.kv_filter_text)
        self.toolbar.addWidget(self.kv_filter_box)

        self.toolbar.addSeparator()

        self.action_clear = QAction("Clear", self)
        self.action_clear.setToolTip("Clear this view")
        self.action_clear.triggered.connect(self.clear_logs)
        self.toolbar.addAction(self.action_clear)
        clear_button = self.toolbar.widgetForAction(self.action_clear)
        clear_button.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        clear_button.customContextMenuRequested.connect(self._restore_cleared_logs)

        self.auto_paused = False
        # Paused with the Pause button or by clog protection: only Resume (or the user's own
        # scroll to the live edge) ends it. A freeze from scrolling away or selecting text still lets the tail poll page a
        # bottom-sitting window forward and catch up to live, which a held pause must not do.
        self._pause_held = False
        self._is_catching_up = True

        # Velocity Tracking
        self.velocity_tracker = LogVelocityTracker(limit_per_sec=1000)

        # Add Pause Action to Toolbar
        self.action_pause = QAction("⏸ Pause", self)
        self.action_pause.setCheckable(True)
        self.action_pause.toggled.connect(self._toggle_pause)
        # Place it before the Clear button
        self.toolbar.insertAction(self.action_clear, self.action_pause)

        # "Live" override - pins this tab to the live tail while the global transport is
        # scrubbing REPLAY, so this window can show live data while other open tabs keep
        # following playback. Only meaningful (and only shown - see apply_updates) while the
        # clock is actually in REPLAY.
        self.action_force_live = QAction("Live", self)
        self.action_force_live.setCheckable(True)
        self.action_force_live.setChecked(self.force_live)
        self.action_force_live.setToolTip("Keep this tab on live data while the global transport is scrubbing REPLAY")
        self.action_force_live.toggled.connect(self._toggle_force_live)
        self.toolbar.insertAction(self.action_clear, self.action_force_live)
        self._sync_force_live_visibility(self._clock())

        spacer = QWidget()
        spacer.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Preferred)

        # Add it to the toolbar (this pushes everything following it to the right)
        self.toolbar.addWidget(spacer)

        self.action_telemetry = QAction("Telemetry Table", self)
        self.action_telemetry.setCheckable(True)
        self.action_telemetry.setChecked(self.show_telemetry)
        self.action_telemetry.toggled.connect(self._toggle_telemetry_sidebar)
        self.toolbar.addAction(self.action_telemetry)

        self.splitter = QSplitter(Qt.Horizontal, self)
        self.layout.addWidget(self.splitter)

        self.log_filter = LogFilter(
            self.gui_context.id_registry,
            self.allowed_device,
            self.filtered_module,
            log_level=self.log_level,
            filtered_module_children=self.filtered_module_children,
        )
        self.log_filter.set_kv_filter(self.kv_filter_text)
        self.kv_filter_box.filterTextCommitted.connect(self._apply_kv_filter_text)

        self.log_filter.set_text_filter(self.search_text)
        self._search_timer.timeout.connect(self._apply_search_text)

        self.filter_sidebar = ModuleFilterSidebar(
            gui_context=self.gui_context, target_filter=self.log_filter, parent=self, show_hidden=self.show_hidden
        )

        self._scanner = LogSegmentScanner(
            self.gui_context.id_registry,
            lambda: self.gui_context.registry.central.log_pool,
            self.log_filter,
            get_sidebar_filter=self.filter_sidebar.get_filter,
            sync_sidebar=self.filter_sidebar.sync_modules,
            get_show_hidden=self.filter_sidebar.action_show_non_essential.isChecked,
            get_pid_history=self._pid_history,
        )
        self._fetcher = LogTextFetcher(
            self._scanner,
            self.gui_context.registry.system_ctx.array_pool,
            tables_provider=self.gui_context.id_registry.bundle,
            procs_provider=lambda: self._pid_history().table(),
        )

        self.filter_sidebar.restore_state(self.filter_sidebar_state)
        self.filter_sidebar.log_filter.filter_changed.connect(self.reload_and_redraw)

        if self.filter_sidebar_state is not None:
            self._filter_enable_toggled(self.filter_sidebar_state.get("enabled", False))

        self.filter_sidebar.action_enable.toggled.connect(self._filter_enable_toggled)

        self.filter_sidebar.setMinimumWidth(200)
        self.splitter.addWidget(self.filter_sidebar)
        self.filter_sidebar.setVisible(self.show_module_filter)

        # Text Area
        self.text_area = SearchableLogArea(self, maxlen=self.max_rows)

        self.text_area.setMinimumWidth(300)

        self.text_area.verticalScrollBar().valueChanged.connect(self._on_scroll_value_changed)
        self.text_area.selection_started.connect(self._on_selection_started)

        self.splitter.addWidget(self.text_area)

        self.highlighter = LogHighlighter(self.text_area.document())

        self.set_log_index()

        self.telemetry_sidebar = TelemetryTable(
            gui_context=self.gui_context,
            state={
                "tab_name": f"{self.tab_name}_sidebar",
                "filtered_device": self.allowed_device,
                "filtered_module": self.filtered_module,
                "filtered_module_children": self.filtered_module_children,
                "show_non_essential": self.show_hidden,
            },
            parent=self,
        )

        self.telemetry_sidebar.setMinimumWidth(250)

        self.splitter.addWidget(self.telemetry_sidebar)

        self.telemetry_sidebar.setVisible(self.show_telemetry)

        self.splitter.setStretchFactor(0, 2)  # Filter
        self.splitter.setStretchFactor(1, 6)  # Logs
        self.splitter.setStretchFactor(2, 4)  # Telemetry

        if self.saved_sizes and len(self.saved_sizes) == 3:
            if any(size <= 100 for size in self.saved_sizes):
                print(f"[LogViewer] Warning: Invalid splitter sizes in view state: {self.saved_sizes}. Using defaults.")
            else:
                self.splitter.setSizes(self.saved_sizes)

        show_filter_btn = self.filtered_module is None or self.filtered_module_children
        self.action_toggle_filter.setVisible(show_filter_btn)

        idx = self.level_combo.findData(LogLevel.from_string(self.log_level))
        if idx != -1:
            self.level_combo.setCurrentIndex(idx)

        # Best-effort initial sizing in case this tab is constructed with real geometry already
        # (e.g. a saved layout); usually a no-op here since the widget isn't shown yet, and
        # resizeEvent corrects it once real geometry is settled.
        self._update_viewport_row_budget()

        self.gui_context.add_updatable(self)

    def _set_defaults(self):
        self.tab_name = self.__class__.__name__
        self.allowed_device = None
        self.filtered_module = None
        self.filtered_module_children = False
        self.log_level = None
        self.show_filter_sidebar = None

        self.show_date = False
        self.show_rx_ts = False
        self.ts_precision = 3

    def restore(self, state: dict):
        self.tab_name = state.get("tab_name", self.tab_name)

        self.show_hidden = state.get("show_hidden", self.show_hidden)

        self.allowed_device = self.gui_context.id_registry.resolve_device(
            state.get("allowed_device", self.allowed_device)
        )

        self.filtered_module = self.gui_context.id_registry.resolve_module(
            state.get("filtered_module", self.filtered_module)
        )

        self.filtered_module_children = state.get("filtered_module_children", self.filtered_module_children)

        default_show_dev = self.show_dev
        if self.filtered_module is not None or self.allowed_device is not None:
            default_show_dev = False  # Hide Device column if constrained to a module or device

        default_show_mod = self.show_mod
        if self.filtered_module is not None and not self.filtered_module_children:
            default_show_mod = False  # Hide Module column if constrained to a SINGLE module (no children)

        self.log_level = state.get("log_level", self.log_level)

        view_state = state.get("view_state", {})
        self.show_ts = view_state.get("show_ts", self.show_ts)
        self.show_dev = view_state.get("show_dev", default_show_dev)
        self.show_lvl = view_state.get("show_lvl", self.show_lvl)
        self.show_mod = view_state.get("show_mod", default_show_mod)
        self.show_date = view_state.get("show_date", self.show_date)
        self.show_rx_ts = view_state.get("show_rx_ts", self.show_rx_ts)
        self.show_proc = view_state.get("show_proc", self.show_proc)
        self.ts_precision = view_state.get("ts_precision", self.ts_precision)

        self.show_telemetry = view_state.get("show_telemetry", self.show_telemetry)
        # Checked in both places: get_state()'s own round-trip nests it under view_state, but a
        # freshly-opened tab spawned from TelemetryTable (see _trigger_module_action) passes it
        # as a top-level param instead - top-level wins so a fresh spawn isn't shadowed by a
        # (nonexistent) view_state default.
        self.force_live = state.get("force_live", view_state.get("force_live", self.force_live))
        self.show_module_filter = view_state.get("show_module_filter", self.show_module_filter)
        self.kv_filter_text = view_state.get("kv_filter_text", self.kv_filter_text)
        self.search_text = view_state.get("search_text", self.search_text)
        self.filter_sidebar_state = state.get("filter_sidebar", self.filter_sidebar_state)

        self.saved_sizes = view_state.get("splitter_sizes")

    def get_state(self):
        return {
            "allowed_device": self.allowed_device.name if self.allowed_device else None,
            "filtered_module": f"{self.filtered_module.name_with_device()}" if self.filtered_module else None,
            "filtered_module_children": self.filtered_module_children,
            "view_state": {
                "show_ts": self.show_ts,
                "show_dev": self.show_dev,
                "show_lvl": self.show_lvl,
                "show_mod": self.show_mod,
                "show_date": self.show_date,
                "show_rx_ts": self.show_rx_ts,
                "show_proc": self.show_proc,
                "ts_precision": self.ts_precision,
                "show_module_filter": self.show_module_filter,
                "show_telemetry": self.show_telemetry,
                "force_live": self.force_live,
                "kv_filter_text": self.log_filter.kv_filter_text,
                "search_text": self.log_filter.text_filter_text,
                "splitter_sizes": self.splitter.sizes(),
            },
            "log_level": self.log_filter.log_level.name_conf,
            "filter_sidebar": self.filter_sidebar.get_state(),
            "show_hidden": self.filter_sidebar.action_show_non_essential.isChecked(),
        }

    def _handle_level_change(self, index):
        # Retrieve the LevelIdentity object from the userData
        level_identity = self.level_combo.itemData(index)
        self.log_filter.set_level(level_identity.name_conf)

        self._scanner.invalidate_mask()

        self._refresh_view()

    def _apply_kv_filter_text(self, text):
        self.log_filter.set_kv_filter(text)
        self._refresh_view()

    def _apply_search_text(self):
        self.log_filter.set_text_filter(self.search_box.text())
        self._refresh_view()

    def set_log_index(self):
        """Updates the syntax highlighter's index based on which columns are active."""
        # The level is always at a fixed position based on which columns are shown
        idx = 0
        if self.show_ts:
            if self.show_date:
                idx += 1
            idx += 1
        if self.show_rx_ts:
            if self.show_date:
                idx += 1
            idx += 1
        if self.show_dev:
            idx += 1
        if self.show_lvl:
            self.highlighter.set_index(idx)
            return
        if self.show_mod:
            idx += 1

        # If level column is hidden, set to an invalid index to avoid formatting
        self.highlighter.set_index(-1)

    def _add_toggle(self, text, initial_state, slot):
        """Updated helper to respect the initial logic state."""
        action = QAction(text, self)
        action.setCheckable(True)
        action.setChecked(initial_state)
        action.toggled.connect(slot)
        self.toolbar.addAction(action)
        return action

    def _toggle_all_columns(self, is_checked):
        """Sets all column toggles to applicable core columns, or clears all when unchecked."""
        # Block signals temporarily so we don't trigger a redraw 4 times
        self.blockSignals(True)

        # Base columns we always want when enabled
        applicable_cols = {"show_ts", "show_lvl"}

        # Add Device only if we aren't already restricted to a specific device or module
        if self.filtered_module is None and self.allowed_device is None:
            applicable_cols.add("show_dev")

        # Add Module only if we aren't restricted to a single module (no children)
        if self.filtered_module is None or self.filtered_module_children:
            applicable_cols.add("show_mod")

        for attr_name, action in self.column_actions.items():
            # If checking 'ALL', enable only if it's in our applicable set (disables date/rx_ts).
            # If unchecking 'ALL', target_state is False for everything.
            target_state = is_checked and (attr_name in applicable_cols)

            action.setChecked(target_state)
            setattr(self, attr_name, target_state)

        self.blockSignals(False)

        self.set_log_index()

        # Now trigger a single refresh for the whole batch
        self._refresh_view()

    def _filter_enable_toggled(self, checked):
        button = self.toolbar.widgetForAction(self.action_toggle_filter)
        if button:
            button.setProperty("filterEnabled", checked)
            button.style().unpolish(button)
            button.style().polish(button)
            button.update()

        self._scanner.invalidate_mask()

    def _toggle_module_filter(self, checked):
        """Toggles the visibility of the surgical Module Filter sidebar."""
        self.show_module_filter = checked
        self.filter_sidebar.setVisible(checked)

    def _toggle_col(self, attr_name, is_checked):
        """Updates individual flag and handles the 'ALL' button state."""
        setattr(self, attr_name, is_checked)

        # Base columns we expect to be checked for "ALL" to be active
        applicable_cols = {"show_ts", "show_lvl"}

        # Add Device only if we aren't already restricted to a specific device or module
        if self.filtered_module is None and self.allowed_device is None:
            applicable_cols.add("show_dev")

        # Add Module only if we aren't restricted to a single module (no children)
        if self.filtered_module is None or self.filtered_module_children:
            applicable_cols.add("show_mod")

        # Check if ALL applicable columns are currently checked
        all_active = all(self.column_actions[col].isChecked() for col in applicable_cols)

        # Block signals so checking the 'ALL' button doesn't trigger _toggle_all_columns
        self.action_all.blockSignals(True)
        self.action_all.setChecked(all_active)
        self.action_all.blockSignals(False)

        self.set_log_index()

        self._refresh_view()

    def _pid_history(self):
        return self.gui_context.registry.pid_history

    def _format_config(self) -> FormattingConfig:
        return FormattingConfig(
            self.show_ts,
            self.show_dev,
            self.show_lvl,
            self.show_mod,
            self.ts_precision,
            show_date=self.show_date,
            show_rx_ts=self.show_rx_ts,
            show_proc=self.show_proc,
        )

    def reload_and_redraw(self):
        """Public method to clear current logs and reload from the source with current filters."""
        self._scanner.invalidate_mask()

        self._refresh_view()

    def _clock(self):
        """Read-only access to the global registry.playback_clock. Only PlaybackControlWidget
        ever calls clock.tick() (it's constructed before any tab, so it always ticks first in
        the same GUIContext heartbeat) - this tab must only read mode/current_ts_ns/is_playing,
        never advance it itself."""
        registry = self.gui_context.registry
        return registry.playback_clock if registry is not None else None

    def _clock_snapshot(self, clock) -> ClockSnapshot:
        if clock is None:
            return ClockSnapshot(mode=PlaybackMode.LIVE, current_ts_ns=0)
        return ClockSnapshot(mode=clock.mode, current_ts_ns=clock.current_ts_ns, is_playing=clock.is_playing)

    @property
    def is_paused(self) -> bool:
        return self._playback.state is FollowState.FROZEN

    @property
    def follow_playback(self) -> bool:
        return self._playback.state is not FollowState.FROZEN

    @property
    def _playback_anchored(self) -> bool:
        # FOLLOWING alone isn't enough - a Tick can transition into FOLLOWING before its own
        # fetch has actually found anything at that instant (_reanchor_history no-ops, leaving
        # view_mode untouched). Only claim "clock-anchored" once a real ts-anchored window is
        # actually on screen, same invariant the old raw _playback_anchored flag preserved by
        # only ever being set True after a successful fetch.
        return self._playback.state is FollowState.FOLLOWING and self.view_mode == LogViewMode.HISTORY

    @property
    def force_live(self) -> bool:
        return self._playback.force_live

    @force_live.setter
    def force_live(self, value: bool):
        self._playback.force_live = value

    def _apply_freeze(self, action):
        """Executes a FollowActionKind.FREEZE action - from_state tells us how to pick the
        anchor: LIVE -> pick one from the live buffer (mirrors the old _enter_history_mode()),
        FOLLOWING -> the ts-anchored window already on screen is kept in place, just marked
        frozen (mirrors the old _playback_anchored freeze-in-place branches)."""
        if action.from_state is FollowState.LIVE:
            self._enter_history_mode(auto=action.auto)
            if self.view_mode != LogViewMode.HISTORY:
                # No live data yet to build a window from - still honor the freeze request.
                self._set_pause_ui(True, auto=action.auto)
        elif action.from_state is FollowState.FOLLOWING:
            self._set_pause_ui(True, auto=action.auto)
        if action.kind is FollowActionKind.FREEZE and action.auto:
            self._pause_held = True

    def apply_updates(self):
        now_ns = self.gui_context.registry.now_ns
        t_start = now_ns()

        if self._sync_session_generation():
            return

        clock = self._clock()

        self._sync_force_live_visibility(clock)

        # Drive the shared playback-follow state machine (see
        # plans/playback-follow-state-machine.md) with this heartbeat's clock snapshot. Its
        # Tick handling never touches FROZEN (a frozen tab only exits via an explicit
        # TogglePause/ScrolledToLiveEdge event, handled elsewhere) - it only ever decides between
        # LIVE and FOLLOWING.
        action = self._playback.handle(FollowEvent.Tick(), self._clock_snapshot(clock))

        if action.kind is FollowActionKind.FETCH_LIVE and action.from_state is not FollowState.LIVE:
            # Edge-triggered transition into LIVE (REPLAY -> LIVE, or force_live catching a
            # FOLLOWING tab): resume the ordinary live tail the same way unpausing does
            # (_redraw_history is also the un-pause path).
            self._last_followed_ts_ns = None
            self._redraw_history()
            return

        if action.kind is FollowActionKind.FETCH_FOLLOWING:
            # Re-anchor to the clock's virtual time whenever it's playing back, throttled on the
            # same cadence as the live tail fetch below.
            if t_start - self.prev_apply < 100_000_000:
                return
            self.prev_apply = t_start
            # Skip the refetch once REPLAY is paused and the clock hasn't moved since the last
            # follow - avoids a full kernel scan every ~100ms per open tab for no visual change.
            # Always refetch while actually playing, even if current_ts_ns happens to be
            # unchanged this particular tick.
            if clock.is_playing or clock.current_ts_ns != self._last_followed_ts_ns:
                # Split the viewport-sized max_rows budget in half for before/after - this
                # re-fetches on every clock tick while playing, so a full HISTORY_BEFORE/
                # HISTORY_AFTER-sized window would mean repeatedly filtering/formatting/
                # re-rendering ~1000 rows for a view nobody's scrolling through yet. Upgraded to
                # the full window the moment the user actually scrolls
                # (see _on_scroll_value_changed).
                follow_cap = self.max_rows // 2
                self._reanchor_history(anchor_ts=action.anchor_ts_ns, before_cap=follow_cap, after_cap=follow_cap)
                self._last_followed_ts_ns = clock.current_ts_ns
            return

        # Pause (manual or clog-triggered) always routes through view_mode == "history" (see
        # _set_pause_ui/_enter_history_mode) - this is the single freeze gate. is_paused is kept
        # as a belt-and-suspenders fallback for the rare case a pause is requested with no live
        # data yet to build a browsable history window from (_toggle_pause's fallback branch).
        if self.is_paused or self.view_mode != LogViewMode.LIVE:
            # A ts-anchored (playback-following) window must never fall into the seq-based tail
            # poll below - history_newest_seq is always a real seq even under ts-anchoring, so
            # polling it would silently convert a following tab into a seq-anchored one racing
            # the pool's live edge (see _poll_history_tail).
            if self.view_mode == LogViewMode.HISTORY and self.history_anchor_ts_ns is None:
                self._poll_history_tail()
            return

        if t_start - self.prev_apply < 100_000_000:
            return

        self.filter_sidebar.sync_modules()

        self.prev_apply = t_start

        tz_offset_sec = get_local_utc_offset_seconds()
        format_cfg = self._format_config()

        result = self._fetcher.fetch_live_tail(
            max_rows=self.max_rows, format_cfg=format_cfg, tz_offset_sec=tz_offset_sec
        )

        # Catch-up logic ...
        was_catching_up = self._is_catching_up
        if self._is_catching_up and result.reached_live_edge:
            self._is_catching_up = False

        if result.total_new_rows > 0:
            if was_catching_up:
                is_clogged = False
                self.velocity_tracker.reset()
            else:
                is_clogged = self.velocity_tracker.update_and_check(result.total_new_rows)

            if is_clogged:
                # Freeze into a browsable history window instead of just dropping this batch
                # silently - the guards above already guarantee we were live/unpaused, so this
                # is the only place a clog can be discovered.
                clog_action = self._playback.handle(FollowEvent.ClogDetected(), self._clock_snapshot(clock))
                self._apply_freeze(clog_action)
            else:
                self.text_area.append_log(result.text)

                if len(result.seqs):
                    self._live_seqs.extend(result.seqs.tolist())

    def _sync_session_generation(self) -> bool:
        """After a session rotation (main window Rotate) the pool holds only the new session's
        rows - rebuild from its tail and drop any per-tab Clear floor, which pointed into the
        previous session. Returns True if this tick was consumed by the rebuild."""
        generation = session_generation_of(self.gui_context.registry)
        if generation == self._session_generation:
            return False
        self._session_generation = generation
        self._set_clear_floor(SEQ_NONE)
        self._last_followed_ts_ns = None
        self._redraw_history()
        return True

    def _refresh_view(self):
        """Reapplies the current filter/level/kv/search/column-visibility settings to whatever's
        currently on screen, without forcing a return to live mode. If paused/browsing history,
        re-fetches the same anchor's window under the new settings and stays put; if live,
        refills from the tail as before. Every settings-change handler should call this instead
        of _redraw_history() directly, so adjusting a filter never silently un-pauses you."""
        if self.view_mode == LogViewMode.HISTORY:
            # allow_empty: a filter that matches nothing must blank the window, not leave the
            # previous filter's rows on screen looking like the edit was ignored.
            self._reanchor_history(
                anchor_seq=self.history_anchor_seq,
                anchor_ts=self.history_anchor_ts_ns,
                allow_empty=True,
                catch_up_to_live=False,
            )
        else:
            self._redraw_history()

    def _redraw_history(self):
        """
        Clears the screen and triggers a full re-fetch from the central memory pool
        using the updated column visibility toggles. Also the mechanism used to explicitly
        return to live mode (unpausing, or catching up while paging history forward) - it always
        refills from the live tail, so any caller effectively resumes tailing. Settings-change
        handlers should call _refresh_view() instead, which only falls back to this when already
        live.

        Wrapped in the _programmatic_scroll guard like _reanchor_history: clear() and
        append_log()'s auto-scroll-to-bottom both move the scrollbar and fire valueChanged just
        like a user scroll would, so without the guard a rapid pause/resume cycle can recurse
        back into _on_scroll_value_changed and overflow the stack (qt-log-table-viewer skill
        Sec 8) - this isn't a catchable Python exception, it crashes the process outright.
        """
        self._programmatic_scroll = True
        try:
            # Detach highlighter to prevent synchronous freezing during bulk insert
            self.highlighter.setDocument(None)
            self.text_area.clear()

            self.view_mode = LogViewMode.LIVE
            self.history_anchor_seq = None
            self.history_anchor_ts_ns = None
            self.history_oldest_seq = None
            self.history_newest_seq = None
            self._live_seqs.clear()
            self.text_area.set_max_block_count(self.max_rows)
            self._set_pause_ui(False)
            # This is the single authoritative "make it live" mechanic - force the machine to
            # LIVE directly (not via .handle(), there's no dedicated event for "someone decided
            # we're live now") rather than trusting every caller to have already transitioned it.
            # Mirrors the pre-machine behavior where _set_pause_ui(False) above unconditionally
            # cleared is_paused regardless of caller - e.g. _refresh_view()'s already-live
            # shortcut, or _reanchor_history()'s "caught up while paging forward" fallback, never
            # went through a transition of their own and would otherwise leave state stuck at
            # FROZEN while the view itself has already gone live.
            self._playback.state = FollowState.LIVE

            # Reset trackers so apply_updates fetches everything again
            # scan_tail clamps to the scanner's Clear floor itself
            self._fetcher.latest_seq_seen = SEQ_NONE
            self.velocity_tracker.reset()
            self._is_catching_up = True

            # Force an immediate UI update rather than waiting for the next timer tick
            self.apply_updates()

            # Reattach highlighter (Qt will now highlight lazily)
            self.highlighter.setDocument(self.text_area.document())
        finally:
            self._programmatic_scroll = False

    def clear_logs(self):
        # clear() moves the scrollbar and fires valueChanged just like a user scroll would -
        # guard it the same way _redraw_history/_reanchor_history do, so a Clear click while
        # browsing history can't reenter _on_scroll_value_changed mid-reset.
        self._programmatic_scroll = True
        try:
            self.text_area.clear()

            self.view_mode = LogViewMode.LIVE
            self.history_anchor_seq = None
            self.history_anchor_ts_ns = None
            self.history_oldest_seq = None
            self.history_newest_seq = None
            self._live_seqs.clear()
            self.text_area.set_max_block_count(self.max_rows)
        finally:
            self._programmatic_scroll = False

        log_pool = self.gui_context.registry.central.log_pool

        self._fetcher.latest_seq_seen = log_pool.latest_sequence()
        self._set_clear_floor(self._fetcher.latest_seq_seen)

        self.velocity_tracker.reset()
        self._is_catching_up = True

    def _set_clear_floor(self, floor_seq: int):
        """Hard lower bound for every fetch in this tab (live tail, filter refresh, history
        paging) - rows at/before the last Clear stay hidden until the floor is lifted."""
        self._scanner.floor_seq = floor_seq
        if floor_seq == SEQ_NONE:
            self.action_clear.setToolTip("Clear this view")
        else:
            self.action_clear.setToolTip("Clear this view (right-click: show cleared rows again)")

    def _restore_cleared_logs(self, _pos=None):
        """Right-click on Clear: lift the floor and rebuild, so the cleared rows reappear."""
        if self._scanner.floor_seq == SEQ_NONE:
            return
        self._set_clear_floor(SEQ_NONE)
        self._redraw_history()

    # --- Live/history mode transitions -----------------------------------------------------

    def _fetch_history_window(self, anchor_seq=None, anchor_ts=None, before_cap=None, after_cap=None):
        """Delegates to LogTextFetcher.fetch_history_window (core/log_fetch.py), which ports this
        method's original logic verbatim - see its docstring for the anchor/bound semantics.

        before_cap/after_cap default to HISTORY_BEFORE/HISTORY_AFTER (manual browsing); the
        playback-follow path in apply_updates() passes half of the viewport-sized max_rows
        budget instead, since it re-fetches on every clock tick while playing.

        Returns (before_count, after_count, oldest_seq, newest_seq, reached_start, text).
        """
        before_cap = self.HISTORY_BEFORE if before_cap is None else before_cap
        after_cap = self.HISTORY_AFTER if after_cap is None else after_cap

        tz_offset_sec = get_local_utc_offset_seconds()
        format_cfg = self._format_config()

        result = self._fetcher.fetch_history_window(
            anchor_seq=anchor_seq,
            anchor_ts=anchor_ts,
            before_cap=before_cap,
            after_cap=after_cap,
            format_cfg=format_cfg,
            tz_offset_sec=tz_offset_sec,
        )
        return (
            result.before_count,
            result.after_count,
            result.oldest_seq,
            result.newest_seq,
            result.reached_start,
            result.text,
        )

    def _on_selection_started(self):
        """Selecting text pauses the view so the selection doesn't scroll/trim away. Unlike
        _apply_freeze's LIVE branch this must not refetch: _enter_history_mode's setPlainText
        would wipe the very selection the user is making, so the live document is frozen in
        place instead. A FOLLOWING window is already static and _apply_freeze keeps it as-is."""
        action = self._playback.handle(FollowEvent.TogglePause(True), self._clock_snapshot(self._clock()))
        if action.kind is not FollowActionKind.FREEZE:
            return
        if action.from_state is FollowState.LIVE:
            self._freeze_live_in_place()
        else:
            self._apply_freeze(action)

    def _freeze_live_in_place(self):
        """Turns the live tail currently on screen into a seq-anchored history window without
        rebuilding the document. _live_seqs is kept 1:1 with the editor's blocks (both capped at
        max_rows - see _live_seq_for_block), so its ends are the window's bounds for later
        paging. The live tail
        is only about a screenful, so older rows are then prepended (see
        _backfill_frozen_history) to give the selection real scrollback to extend into."""
        if not self._live_seqs:
            self._set_pause_ui(True)
            return
        self.view_mode = LogViewMode.HISTORY
        self.history_anchor_seq = self._live_seq_for_block(self.text_area.first_visible_block())
        self.history_anchor_ts_ns = None
        self.history_oldest_seq = self._live_seq_for_block(0)
        self.history_newest_seq = self._live_seqs[-1]
        self.history_reached_start = False
        self._set_pause_ui(True)
        # Deferred one event-loop turn: this runs from inside the editor's selectionChanged
        # (often mid mouse-press), so don't mutate the document under QPlainTextEdit's own
        # in-progress cursor handling.
        QTimer.singleShot(0, lambda: self._extend_history_in_place(older=True))

    def _extend_history_in_place(self, older: bool):
        """Grows the current seq-anchored history window by up to HISTORY_BEFORE older rows
        (prepended) or HISTORY_AFTER newer rows (appended) without rebuilding the document, so
        the user's selection survives - the in-place counterpart of _reanchor_history's paging,
        used while a selection exists. The document isn't trimmed back down: it only grows one
        page per user scroll to an edge, and trimming the top would shift the viewport."""
        if self.view_mode != LogViewMode.HISTORY or self.history_anchor_ts_ns is not None:
            return  # Resumed/re-anchored (e.g. before a deferred call ran), or a ts-anchored window
        edge_seq = self.history_oldest_seq if older else self.history_newest_seq
        if edge_seq is None:
            return

        if older:
            count, _, new_oldest_seq, _, reached_start, text = self._fetch_history_window(
                anchor_seq=edge_seq, before_cap=self.HISTORY_BEFORE, after_cap=0
            )
            self.history_reached_start = reached_start
        else:
            # The "after" scan includes its anchor, so start one past the current newest row
            _, count, _, new_newest_seq, _, text = self._fetch_history_window(
                anchor_seq=edge_seq + 1, before_cap=0, after_cap=self.HISTORY_AFTER
            )
        if count == 0:
            return

        self._programmatic_scroll = True
        try:
            self.text_area.set_max_block_count(self.text_area.document().blockCount() + count + 1)
            if older:
                self.text_area.prepend_lines(text)
                self.history_oldest_seq = new_oldest_seq
            else:
                self.text_area.append_lines(text)
                self.history_newest_seq = new_newest_seq
        finally:
            self._programmatic_scroll = False

    def _enter_history_mode(self, auto: bool = False):
        """Called the moment the user scrolls away from the live tail, or when clog protection
        (auto=True) or the manual Pause button needs to freeze the view. Anchors the new history
        window on whichever live line is currently at the top of the viewport, so the view
        doesn't visually jump."""
        if not self._live_seqs:
            return
        self._reanchor_history(self._live_seq_for_block(self.text_area.first_visible_block()), auto=auto)

    def _live_seq_for_block(self, block_number: int) -> int:
        """Sequence id of the live tail's line at `block_number`. _live_seqs and the editor are
        both capped at max_rows, but the formatted text ends with a newline, so the editor's
        last block is an empty one that also counts against its cap - it shows one row fewer
        than _live_seqs holds. Align from the newest end instead of assuming index 0 matches."""
        line_count = self.text_area.line_count()
        offset = max(0, len(self._live_seqs) - line_count)
        idx = max(0, min(block_number + offset, len(self._live_seqs) - 1))
        return self._live_seqs[idx]

    def _reanchor_history(
        self,
        anchor_seq=None,
        anchor_ts=None,
        auto: bool = False,
        before_cap=None,
        after_cap=None,
        allow_empty: bool = False,
        catch_up_to_live: bool = True,
    ):
        """Rebuilds the history window around anchor_seq or anchor_ts (mutually exclusive) and
        repositions the view on it. Both callers below change the scrollbar's value
        programmatically, which would otherwise re-fire valueChanged and recurse straight back
        into _on_scroll_value_changed - the guard flag suppresses that re-entrancy
        (qt-log-table-viewer skill Sec 8). before_cap/after_cap passthrough to
        _fetch_history_window - see its docstring.

        A fetch that matches nothing normally leaves the view untouched (nothing to anchor on).
        allow_empty (filter re-applies, see _refresh_view) rebuilds an already-open history
        window even then, keeping its anchor so loosening the filter brings the rows back.

        catch_up_to_live=False (filter re-applies) keeps the window even when it reaches the
        pool's newest row: a pause taken at the live edge always does, and a settings edit must
        not end it."""
        was_live = self.view_mode != LogViewMode.HISTORY
        self._programmatic_scroll = True
        try:
            before_count, after_count, oldest_seq, newest_seq, reached_start, text_result = self._fetch_history_window(
                anchor_seq=anchor_seq, anchor_ts=anchor_ts, before_cap=before_cap, after_cap=after_cap
            )

            if before_count == 0 and after_count == 0 and (was_live or not allow_empty):
                return

            self.view_mode = LogViewMode.HISTORY
            self.history_anchor_seq = anchor_seq
            self.history_anchor_ts_ns = anchor_ts
            self.history_oldest_seq = oldest_seq
            self.history_newest_seq = newest_seq
            self.history_reached_start = reached_start
            if was_live and anchor_ts is None:
                # Pause and history mode are the same state (see _set_pause_ui) - only sync the
                # button on the live->history transition edge, not on every page-through reanchor
                # while already browsing history. Skipped for a ts-anchored (playback-following)
                # transition: is_paused must stay False there, or the very next apply_updates()
                # tick's `not self.is_paused` follow-guard would immediately block further
                # following - freezing the tab after just one reanchor until a manual Resume
                # click, which defeats the point of following the clock at all.
                self._set_pause_ui(True, auto=auto)

            self.highlighter.setDocument(None)
            # max(1, ...): Qt reads a block count of 0 as "unlimited"
            self.text_area.set_max_block_count(max(1, before_count + after_count))
            self.text_area.setPlainText(text_result)
            self.highlighter.setDocument(self.text_area.document())

            self.text_area.scroll_to_block(before_count)

            # If this fetch's "after" set already reaches the backend's latest row, there may be
            # too little remaining content to fill the viewport - the scrollbar's range can
            # collapse to "nothing to scroll", meaning valueChanged will never fire again to
            # tell us we've caught up. Check eagerly here instead of only reacting to future
            # scrolls (qt-log-table-viewer skill Sec 9).
            #
            # Only applies when paging forward within an already-open SEQ-anchored history
            # window (was_live is False, anchor_ts is None) - on the initial live->history
            # transition the anchor is deliberately right at/near the tail, so this would
            # otherwise immediately bounce straight back to live and undo the pause the user
            # just asked for. A ts-anchored (playback-following) window's LIVE/REPLAY
            # transitions are solely driven by the global clock (see apply_updates), never by
            # this heuristic, or it would spuriously snap back to live-tail mid-follow.
            if catch_up_to_live and not was_live and anchor_ts is None:
                pool = self.gui_context.registry.central.log_pool
                if newest_seq is not None and newest_seq >= pool.latest_sequence():
                    self._redraw_history()
        finally:
            self._programmatic_scroll = False

    def _poll_history_tail(self):
        """When browsing a filtered history window that's already scrolled to the bottom, a
        sparse filter can mean the fetched window doesn't fill the viewport - the scrollbar's
        range collapses to "nothing to scroll" (min == max), so _on_scroll_value_changed's
        catch-up check (Sec 9) never fires since valueChanged never fires. apply_updates keeps
        ticking even in history mode's early-return branch, so use it to periodically re-check
        for newly-arrived matching rows past the current window instead."""
        if self.history_newest_seq is None or self._pause_held:
            return

        now_ns = self.gui_context.registry.now_ns
        t_start = now_ns()
        if t_start - self.prev_history_poll < 100_000_000:
            return
        self.prev_history_poll = t_start

        scrollbar = self.text_area.verticalScrollBar()
        if scrollbar.value() < scrollbar.maximum() - 1:
            return  # Not at the bottom - the scroll handler already covers catch-up once they get there

        pool = self.gui_context.registry.central.log_pool
        if self.history_newest_seq >= pool.latest_sequence():
            return  # Nothing new has arrived past our last fetch

        if self.text_area.has_selection():
            self._extend_history_in_place(older=False)
        else:
            self._reanchor_history(self.history_newest_seq)

    def _on_scroll_value_changed(self, value):
        if self._programmatic_scroll or self.text_area.is_programmatic_scroll:
            return

        scrollbar = self.text_area.verticalScrollBar()

        if self.view_mode == LogViewMode.LIVE:
            # Any scroll away from the tail - not just reaching the very top of the small live
            # buffer - should drop out of live-follow mode, matching a user's expectation that
            # scrolling up stops the view out from under them.
            if value < scrollbar.maximum() - 1:
                action = self._playback.handle(FollowEvent.ScrolledAway(), self._clock_snapshot(self._clock()))
                self._apply_freeze(action)
            return

        if self._playback_anchored:
            clock = self._clock()
            if clock is not None and clock.is_scrubbing:
                # A drag on the global transport scrubber re-anchors this tab's history window
                # on every follow tick (see apply_updates), and that reanchor's own
                # setPlainText/set_max_block_count calls can trigger a scrollbar valueChanged
                # here that Qt defers past the `_programmatic_scroll` guard window closing
                # (its geometry/range recompute isn't always fully synchronous). While a scrub
                # is actively in progress, this can never be a genuine manual scroll of the log
                # viewer's own text area, so ignore it instead of wrongly detaching/pausing.
                return

            # A manual scroll within a playback-following window locally overrides it for this
            # tab only - the global clock and every other tab keep going. The machine resets
            # back to FOLLOWING either when the clock itself goes back to LIVE (apply_updates'
            # FETCH_LIVE edge) or when the user explicitly clicks Resume while the clock is still
            # REPLAY (_toggle_pause) - not merely by scrolling back to the pool's current edge.
            action = self._playback.handle(FollowEvent.ScrolledAway(), self._clock_snapshot(clock))
            self._apply_freeze(action)

            # The follow window is deliberately small (half of max_rows each side) to keep
            # scrubbing cheap - upgrade to the full HISTORY_BEFORE/HISTORY_AFTER browsable window
            # now that the user is actually looking around in it, then let a subsequent scroll
            # drive the ordinary seq-based paging below (this call's `value`/scrollbar range are
            # about to change under this rebuild, so don't also evaluate the top/bottom checks
            # below against them this same invocation).
            self._reanchor_history(anchor_ts=self.history_anchor_ts_ns)
            return

        if self.text_area.has_selection():
            # Paging/resuming live via _reanchor_history/_redraw_history rebuilds the document,
            # dropping the selection (a drag-select auto-scrolling past the viewport edge lands
            # here too) - grow the window in place instead, and stay frozen at the live edge
            # rather than resuming. Once the selection is cleared, normal paging takes over.
            if value <= scrollbar.minimum() + 1 and not self.history_reached_start:
                self._extend_history_in_place(older=True)
            if value >= scrollbar.maximum() - 1:
                self._extend_history_in_place(older=False)
            return

        if value <= scrollbar.minimum() + 1:
            if not self.history_reached_start and self.history_oldest_seq is not None:
                self._reanchor_history(self.history_oldest_seq)

        # Deliberately not `elif`: under a sparse filter the whole fetched window can be small
        # enough to fit entirely inside the viewport, collapsing the scrollbar so minimum() ==
        # maximum() - value then satisfies both branches at once, and an elif here would let the
        # top branch's (no-op, since reached_start) win every time, silently skipping the live
        # catch-up check below no matter what it would have found.
        if value >= scrollbar.maximum() - 1:
            if self.history_newest_seq is not None:
                pool = self.gui_context.registry.central.log_pool
                if self.history_newest_seq >= pool.latest_sequence():
                    # Truly nothing more can exist past here (matching or not) - resume
                    # live-follow instead of paging forward.
                    live_action = self._playback.handle(
                        FollowEvent.ScrolledToLiveEdge(), self._clock_snapshot(self._clock())
                    )
                    if live_action.kind is FollowActionKind.FETCH_LIVE:
                        self._redraw_history()
                else:
                    # There's newer raw data than our last fetch saw, even if none of it matched
                    # the filter at the time (leaving history_newest_seq == history_anchor_seq -
                    # a `!=` guard here would then never refetch, since history mode's own
                    # apply_updates is frozen and this scroll check is the only place that
                    # re-examines the pool). Always re-scan so a sparse filter's next match - or
                    # confirmation that we're now caught up - gets picked up.
                    self._reanchor_history(self.history_newest_seq)

    def _toggle_telemetry_sidebar(self, checked):
        """Toggles the visibility of the Telemetry sidebar."""
        self.show_telemetry = checked
        self.telemetry_sidebar.setVisible(checked)
        # Update tab_params so the state is saved

    def _toggle_pause(self, checked):
        """Pause and history mode are the same state from the user's perspective: pausing means
        freezing on a browsable window, and scrolling away from the tail already does that.
        Fires from the user clicking the Pause button (checked=Qt's new state). Routes entirely
        through the shared playback-follow machine (see plans/playback-follow-state-machine.md) -
        already-frozen/not-frozen no-ops fall out of the machine's own transition table rather
        than needing to be special-cased here."""
        clock = self._clock()
        action = self._playback.handle(FollowEvent.TogglePause(checked), self._clock_snapshot(clock))

        if action.kind is FollowActionKind.FREEZE:
            self._apply_freeze(action)
            self._pause_held = True
        elif action.kind is FollowActionKind.FETCH_LIVE:
            self._redraw_history()
        elif not checked and self._playback.state is FollowState.FOLLOWING:
            # Rejoining REPLAY-follow: no immediate fetch here (the next apply_updates() tick's
            # FOLLOWING branch re-anchors to wherever the clock has moved to since) - but DO clear
            # _last_followed_ts_ns first. That tick's dedup check skips the refetch when the clock
            # is paused and current_ts_ns hasn't moved since the last follow - which, left
            # unreset, is exactly the ts this tab was still following before the user scrolled
            # away and froze it. Without this the view would stay stuck on the stale scrolled-to
            # window forever whenever Resume is clicked while REPLAY is paused.
            self._last_followed_ts_ns = None
            self._set_pause_ui(False)

    def _toggle_force_live(self, checked: bool):
        """Pins this tab to the live tail regardless of the global clock's REPLAY scrubbing, so
        one window can show live data while other open tabs keep following playback. Turning
        this back off resumes following wherever the clock currently is. is_paused always wins
        here too, same as every other freeze path: a manually-paused tab only actually jumps to
        live once the user clicks Resume (see _toggle_pause) - the machine's own ToggleForceLive
        handling already encodes that (a no-op while FROZEN)."""
        clock = self._clock()
        action = self._playback.handle(FollowEvent.ToggleForceLive(checked), self._clock_snapshot(clock))
        if action.kind is FollowActionKind.FETCH_LIVE:
            self._redraw_history()

    def _sync_force_live_visibility(self, clock):
        """The Live override only means something while the global transport is actually
        scrubbing REPLAY - hide it the rest of the time instead of leaving a dead toggle
        visible. The underlying force_live flag is left untouched by this, so re-entering
        REPLAY later remembers whatever this tab had it set to."""
        self.action_force_live.setVisible(clock is not None and clock.mode is PlaybackMode.REPLAY)

    def _set_pause_ui(self, paused: bool, auto: bool = False):
        """Syncs self.is_paused/self.auto_paused and the Pause button's text/checked/style to
        match. Every path that freezes (manual click, clog protection, scrolling away from the
        tail) or thaws (unpausing, scroll back to the live edge, filter changes) routes through
        here or through _redraw_history() so the button never drifts out of sync with view_mode."""
        # self.is_paused is a read-only property derived from self._playback.state - this only
        # syncs the button's own text/checked/style, never the underlying state itself.
        self.auto_paused = paused and auto

        self.action_pause.blockSignals(True)
        self.action_pause.setChecked(paused)
        self.action_pause.blockSignals(False)

        self.action_pause.setText(("▶ Resume (AUTO)" if self.auto_paused else "▶ Resume") if paused else "⏸ Pause")

        if not paused:
            self._pause_held = False
            self.velocity_tracker.reset()

        # Update the Stylesheet Property
        # We need to find the widget associated with the action in the toolbar
        button = self.toolbar.widgetForAction(self.action_pause)
        if button:
            # Set the properties defined in our CSS
            button.setProperty("autoPaused", self.auto_paused)
            button.setProperty("manualPaused", paused and not self.auto_paused)

            # Force Qt to re-evaluate the stylesheet (required for dynamic properties)
            button.style().unpolish(button)
            button.style().polish(button)
            button.update()

    def resizeEvent(self, event):
        """A resize changes how many lines fit in the viewport without moving the scrollbar's
        value, so tailing live mode can otherwise end up pinned above the new bottom edge after
        e.g. a splitter drag or window resize. History mode is left alone - it has no "tail" to
        chase."""
        super().resizeEvent(event)

        self._update_viewport_row_budget()

        if self.view_mode == LogViewMode.LIVE:
            self.text_area.scroll_to_end()

    def showEvent(self, event):
        """The widget's real geometry (splitter allocation, tab visibility) is often not final
        until it's actually shown - resizeEvent can fire during construction/initial layout with
        a transient, too-small size that never gets corrected afterward (e.g. a tab that starts
        as the active one and simply never resizes again once created). showEvent fires once
        Qt's laid it out for real, so recompute the row budget here too rather than trusting
        __init__'s best-effort bootstrap pass alone."""
        super().showEvent(event)

        self._update_viewport_row_budget()

    def _update_viewport_row_budget(self):
        """Sizes max_rows (live-tail fetch cap/size; halved for the playback-follow window's
        before/after caps, see apply_updates) to the text area's actual visible row count
        (typically ~40-50 lines) rather than a fixed guess, so live-tail and playback-follow
        fetches don't repeatedly filter/format/render several times more rows than the screen
        can even show. HISTORY_BEFORE/HISTORY_AFTER (manual browsing) deliberately stay fixed
        and generous - that window is meant to hold real paging headroom beyond the viewport,
        not just fill it.

        Called on every resize; also called once from __init__, though the widget's real
        geometry usually isn't settled until it's actually shown, so the __init__ bootstrap
        value remains in effect as a safe fallback until the first real resizeEvent corrects it.
        """
        visible_rows = self.text_area.visible_row_count()
        if visible_rows <= 0:
            return  # Not yet laid out/shown - keep the bootstrap fallback for now.

        # A safety margin above the bare visible count avoids refetching on every trivial
        # resize/scroll-position jitter and covers a partially-visible row at each edge.
        self.max_rows = max(20, int(visible_rows * 1.5))
        self.text_area.set_max_block_count(self.max_rows)

        if self._live_seqs.maxlen != self.max_rows:
            self._live_seqs = deque(self._live_seqs, maxlen=self.max_rows)

    def closeEvent(self, event):
        """Clean up by unregistering from the GUI context."""
        self.gui_context.deregister_log_target(self)
        self.gui_context.remove_updatable(self)

        self.gui_context.remove_updatable(self.telemetry_sidebar)
        super().closeEvent(event)

    def _set_ts_precision(self, precision: int):
        if self.ts_precision != precision:
            self.ts_precision = precision
            self._refresh_view()
