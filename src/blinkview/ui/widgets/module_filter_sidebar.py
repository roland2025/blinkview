# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from qtpy.QtCore import QSize, Qt, QTimer
from qtpy.QtWidgets import QLabel, QLineEdit, QSizePolicy, QToolBar, QVBoxLayout, QWidget

from blinkview.ui.gui_context import GUIContext
from blinkview.ui.widgets.module_filter_table import ModuleFilterTable, TempLogFilter
from blinkview.utils.log_filter import LogFilter


class ModuleFilterSidebar(QWidget):
    """
    A self-contained sidebar that wraps the ModuleFilterTable and adds a toolbar.
    """

    def __init__(self, gui_context: GUIContext, target_filter: LogFilter, show_hidden: bool = False, parent=None):
        super().__init__(parent)
        self.gui_context = gui_context
        self.log_filter = TempLogFilter(gui_context, target_filter)

        # Main Layout
        self.layout = QVBoxLayout(self)
        self.layout.setContentsMargins(0, 0, 0, 0)
        self.layout.setSpacing(0)

        # Setup Toolbar
        self.toolbar = QToolBar(self)
        self.toolbar.setMovable(False)
        self.toolbar.setIconSize(QSize(16, 16))
        self.layout.addWidget(self.toolbar)

        # Add the Master "Enable" Toggle
        # We use a checkable action for that 'pushed-in' look
        self.action_enable = self.toolbar.addAction("Enable Filter")
        self.action_enable.setCheckable(True)
        # Match the initial state of your log filter
        self.action_enable.setChecked(self.log_filter.enabled)
        self.action_enable.toggled.connect(self._on_enable_toggled)

        self.action_show_non_essential = self.toolbar.addAction("Show Hidden")
        self.action_show_non_essential.setCheckable(True)
        self.action_show_non_essential.setChecked(show_hidden)
        self.action_show_non_essential.toggled.connect(self._on_show_non_essential_toggled)
        # setChecked above ran before the connect, so the filter would still drop non-essential
        # modules (every System Logs module) once the user enables it.
        self.log_filter.set_show_hidden(show_hidden)

        # Just the glyph in a fixed slot: the search box shares this row, and a full "Sync Paused"
        # label appearing on hover would squeeze it or push it into the toolbar's overflow menu.
        self.pause_label = QLabel("")
        self.pause_label.setAlignment(Qt.AlignCenter)
        self.pause_label.setFixedWidth(self.pause_label.fontMetrics().horizontalAdvance("⏸") + 8)
        self.pause_label.setToolTip("Module list sync is paused while the pointer is over it")
        self.toolbar.addWidget(self.pause_label)

        self.search_edit = QLineEdit(self)
        self.search_edit.setPlaceholderText("Search (space = or)")
        self.search_edit.setClearButtonEnabled(True)
        self.search_edit.setMinimumWidth(60)
        self.search_edit.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Preferred)
        self.toolbar.addWidget(self.search_edit)

        # Each rebuild walks every module (thousands on Android), so wait for a typing pause.
        self._search_timer = QTimer(self)
        self._search_timer.setSingleShot(True)
        self._search_timer.setInterval(150)
        self._search_timer.timeout.connect(self._apply_search)
        self.search_edit.textChanged.connect(self._search_timer.start)

        # Add the Table (The existing logic)
        self.table = ModuleFilterTable(gui_context, self.log_filter, show_hidden, self)
        self.table.setEnabled(self.action_enable.isChecked())
        self.layout.addWidget(self.table)

        self.table.sync_paused.connect(self._set_sync_paused)

    def _set_sync_paused(self, paused: bool):
        self.pause_label.setText("⏸" if paused else "")

    def _on_enable_toggled(self, checked: bool):
        """Toggle whether this tab uses surgical filtering or pass-through."""

        # Visually dim the table when disabled to prevent confusion
        self.table.setEnabled(checked)

        if checked:
            self.sync_modules()
            self.table.check_for_new_modules()

        self.log_filter.set_enabled(checked)

    def get_state(self):
        return {
            "enabled": self.log_filter.enabled,
            "module_filters": self.log_filter.get_state(),
            "show_non_essential": self.action_show_non_essential.isChecked(),
        }

    def restore_state(self, state):
        if state is None:
            return

        self.action_enable.setChecked(state.get("enabled", False))

        show_hidden = state.get("show_non_essential", False)
        self.action_show_non_essential.setChecked(show_hidden)
        self.table.set_show_non_essential(show_hidden)
        # setChecked emits nothing when the value is unchanged, so set the filter directly.
        self.log_filter.set_show_hidden(show_hidden)

        self.log_filter.restore_state(state.get("module_filters", {}))

    def sync_modules(self, module_count: int | None = None):
        """Ensures the underlying Numba masks are sized for all known modules (or `module_count`)."""
        self.log_filter.sync_modules(module_count)

    def get_filter(self):
        return self.log_filter.get_filter()

    def setVisible(self, checked: bool):
        super().setVisible(checked)
        if checked:
            self.sync_modules()
            self.table.check_for_new_modules()

    def _apply_search(self):
        self.table.set_search_text(self.search_edit.text())

    def _on_show_non_essential_toggled(self, checked: bool):
        self.table.set_show_non_essential(checked)
        self.log_filter.set_show_hidden(checked)
