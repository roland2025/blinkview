# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from builtins import print as builtin_print
from dataclasses import dataclass, field
from datetime import datetime
from time import perf_counter
from typing import List, Optional

from qtpy.QtCore import QMimeData, QRect, QSize, Qt, QTimer, Signal
from qtpy.QtGui import QAction, QColor, QCursor, QDrag, QFont, QPainter, QPalette, QPen, QPixmap
from qtpy.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QFrame,
    QGridLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMenu,
    QPushButton,
    QScrollArea,
    QSizePolicy,
    QStackedWidget,
    QToolBar,
    QToolTip,
    QVBoxLayout,
    QWidget,
)
from shiboken6 import isValid

from blinkview.core import dtypes
from blinkview.core.device_identity import ModuleIdentity
from blinkview.core.playback_clock import PlaybackMode
from blinkview.ui.constants import WidgetName
from blinkview.ui.gui_context import GUIContext
from blinkview.ui.widget_registry import register_widget_factory
from blinkview.ui.widgets.config.style_config import StyleConfig
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.ui.widgets.watch_controls import (
    ChoiceControl,
    ControlRuntime,
    ModuleDropLineEdit,
    SliderControl,
    ToggleControl,
)
from blinkview.utils.command_template import CommandTemplateError, render_command, value_decimals
from blinkview.utils.generate_id import generate_id


def add_custom_print(cls):
    def custom_print(self, *args):
        builtin_print(f"[{self.__class__.__name__}] {self.tab_name}:", *args)

    cls.print = custom_print
    return cls


class HistoryComboBox(QComboBox):
    """A ComboBox that allows cycling through items with the scroll wheel."""

    def __init__(self, parent=None):
        super().__init__(parent)
        # We need to catch wheel events even if they happen over the text area
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)

    def wheelEvent(self, event):
        if self.view().isVisible():
            super().wheelEvent(event)
            return

        # angleDelta().y() > 0 is scrolling UP (usually meant to go to 'previous/newer' items)
        # angleDelta().y() < 0 is scrolling DOWN (usually meant to go to 'next/older' items)
        delta = 1 if event.angleDelta().y() < 0 else -1
        current = self.currentIndex()
        count = self.count()

        if count == 0:
            return

        # Handle the transition from typing (index -1) to scrolling
        if current == -1:
            new_index = 0 if delta > 0 else count - 1
        else:
            new_index = current + delta

        # Clamp index within bounds
        if 0 <= new_index < count:
            self.setCurrentIndex(new_index)
            event.accept()


class ShiftingStackedWidget(QStackedWidget):
    """A StackedWidget that shrinks/grows to fit only the current widget."""

    def sizeHint(self):
        if self.currentWidget():
            return self.currentWidget().sizeHint()
        return super().sizeHint()

    def minimumSizeHint(self):
        if self.currentWidget():
            return self.currentWidget().minimumSizeHint()
        return super().minimumSizeHint()


class RequestComboBox(QComboBox):
    """A ComboBox that signals when the dropdown is about to be shown."""

    aboutToShowPopup = Signal(object)

    def showPopup(self):
        # Trigger the fetch before showing the list
        self.aboutToShowPopup.emit(self)
        super().showPopup()


class DragHandle(QLabel):
    """A small button-like handle that triggers the drag for a specific index."""

    def __init__(self, index, parent_view):
        super().__init__(" ⁝⁝ ")
        self.index = index
        self.view = parent_view
        self.setFixedWidth(30)
        self.setAlignment(Qt.AlignCenter)
        self.setCursor(Qt.SizeAllCursor)
        self.setStyleSheet("color: #888; background: #333; border-radius: 3px; margin: 2px;")

    def mousePressEvent(self, event):
        if event.button() == Qt.LeftButton:
            drag = QDrag(self)
            mime = QMimeData()
            mime.setText(str(self.index))
            drag.setMimeData(mime)

            # Simple ghosting effect
            pix = QPixmap(self.size())
            pix.fill(Qt.transparent)
            drag.setPixmap(self.grab())
            drag.exec_(Qt.MoveAction)


class FlashLabel(QLabel):
    def __init__(self, msg, theme: StyleConfig, entry: "RowEntry" = None, initially_flashing=False, parent=None):
        super().__init__(msg, parent)
        self.color_flash_base = theme.color_flash_base
        self.is_flashing = initially_flashing

        self.entry: "RowEntry" = entry

        # self.setSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Preferred)

        self._tooltip_timer = QTimer(self)
        self._tooltip_timer.setSingleShot(True)
        self._tooltip_timer.timeout.connect(self._show_delayed_tooltip)

    # Report a tiny width hint so a very long value can't widen the grid column (and force a
    # horizontal scrollbar on the watch); the column stretch hands us the available width and
    # paintEvent elides whatever doesn't fit.
    _MIN_HINT_WIDTH = 20

    def sizeHint(self):
        return QSize(self._MIN_HINT_WIDTH, super().sizeHint().height())

    def minimumSizeHint(self):
        return QSize(self._MIN_HINT_WIDTH, super().minimumSizeHint().height())

    def paintEvent(self, event):
        painter = QPainter(self)
        try:
            # Binary check - no math inside the paint event
            if self.is_flashing:
                painter.fillRect(self.rect(), self.color_flash_base)

            # Respect the color palette (text color)
            painter.setPen(self.palette().color(QPalette.WindowText))

            # 5px horizontal padding to match the table view look
            rect = self.contentsRect().adjusted(5, 0, -5, 0)
            text = self.fontMetrics().elidedText(self.text(), Qt.ElideRight, rect.width())
            painter.drawText(rect, self.alignment(), text)
        finally:
            painter.end()

    def enterEvent(self, event):
        super().enterEvent(event)
        self._tooltip_timer.start(300)  # Start 300ms countdown on enter

    def leaveEvent(self, event):
        self._tooltip_timer.stop()  # Surgical cancel if they leave before 300ms
        QToolTip.hideText()  # Clean up instantly if it was already showing
        super().leaveEvent(event)

    def _show_delayed_tooltip(self):
        if not self.underMouse():
            return

        if self.entry is None:
            return

        # 1. Gather all associated module names
        modules_str = "<br>".join([f"{m.device.name}.{m.name}" for m in self.entry.modules]) or "None"

        # 2. Format the local timestamp drift cleanly
        if self.entry.last_change_time > 0:
            # Reconstruct an approx wall-time or print the absolute high-res clock
            time_str = datetime.fromtimestamp(
                datetime.now().timestamp() - (perf_counter() - self.entry.last_change_time)
            ).strftime("%H:%M:%S.%f")[:-3]
        else:
            time_str = "Never Updated"

        # 3. Construct a clean, structured multi-line tool-tip string
        tooltip_lines = [
            f"<span style='font-family: monospace; white-space: pre-wrap;'>{self.entry.last_painted_msg or '---'}</span>",
            "",
            f"<b>Metric:</b> {self.entry.label}",
            f"<b>Modules:</b> {modules_str}",
            f"<b>Last Updated:</b> {time_str}",
            f"<b>Sequence ID:</b> {self.entry.last_painted_seq}",
        ]

        # Join using <br> instead of \n to satisfy the rich text layout engine
        QToolTip.showText(QCursor.pos(), "<br>".join(tooltip_lines), self)


@dataclass(slots=True)
class TelemetryEntry:
    """Base class for items in the telemetry list."""

    def to_dict(self) -> dict:
        raise NotImplementedError

    def clear_widgets(self):
        """Reset UI references to prevent updating deleted widgets."""
        pass


@dataclass(slots=True)
class SectionEntry(TelemetryEntry):
    label: str
    collapsed: bool = False
    type: str = "section"

    def to_dict(self) -> dict:
        return {"type": self.type, "label": self.label, "collapsed": self.collapsed}

    def clear_widgets(self):
        # Sections currently don't hold runtime widget refs,
        # but we implement it for consistency.
        pass


@dataclass(slots=True)
class RowEntry(TelemetryEntry):
    label: str
    key: str = field(default_factory=lambda: generate_id("row"))
    modules: List[ModuleIdentity] = field(default_factory=list)

    # UI/Runtime State
    value_label: Optional[FlashLabel] = None
    sub_labels: List[FlashLabel] = field(default_factory=list)  # Track sub-module rows
    is_expanded: bool = False  # Persistent expanded state
    last_painted_seq: dtypes.SEQ_TYPE = dtypes.SEQ_NONE
    last_painted_msg: str = ""
    last_change_time: float = 0.0

    sub_seqs: List[dtypes.SEQ_TYPE] = field(default_factory=list)
    sub_change_times: List[float] = field(default_factory=list)

    type: str = "row"

    def to_dict(self) -> dict:
        return {
            "type": self.type,
            "key": self.key,
            "label": self.label,
            "modules": [m.name_with_device() for m in self.modules],
            "is_expanded": self.is_expanded,  # Keep across layout rebuilds
        }

    def clear_widgets(self):
        self.value_label = None
        self.sub_labels.clear()

    def first_module_name(self):
        try:
            modul = self.modules[0]
            return modul.name_with_device()
        except IndexError:
            return ""


@dataclass(slots=True)
class ButtonEntry(TelemetryEntry):
    label: str
    command_payload: str = ""
    target_device: str = ""  # Now a string to hold the selected device ID/name
    key: str = field(default_factory=lambda: generate_id("btn"))

    # UI Reference
    button_widget: Optional[QPushButton] = None
    type: str = "button"

    def to_dict(self) -> dict:
        return {
            "type": self.type,
            "key": self.key,
            "label": self.label,
            "command_payload": self.command_payload,
            "target_device": self.target_device,
        }

    def clear_widgets(self):
        self.button_widget = None


@dataclass(slots=True)
class GroupStartEntry(TelemetryEntry):
    label: str = "Button Group"
    key: str = field(default_factory=lambda: generate_id("grp_start"))
    type: str = "group_start"

    def to_dict(self) -> dict:
        return {"type": self.type, "key": self.key, "label": self.label}

    def clear_widgets(self):
        pass


@dataclass(slots=True)
class GroupEndEntry(TelemetryEntry):
    key: str = field(default_factory=lambda: generate_id("grp_end"))
    type: str = "group_end"

    def to_dict(self) -> dict:
        return {"type": self.type, "key": self.key}

    def clear_widgets(self):
        pass


def _number_field(data: dict, key: str, default):
    value = data.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default
    return value


def _string_field(data: dict, key: str, default: str = "") -> str:
    value = data.get(key, default)
    return value if isinstance(value, str) else default


def _bool_field(data: dict, key: str, default: bool = False) -> bool:
    value = data.get(key, default)
    return value if isinstance(value, bool) else default


def _choice_options(raw) -> list:
    """A choice's options as [{label, value}] strings; a bare string is its own label."""
    options = []
    for option in raw if isinstance(raw, list) else []:
        if isinstance(option, dict) and "value" in option:
            value = str(option["value"])
            options.append({"label": str(option.get("label") or value), "value": value})
        elif isinstance(option, (str, int, float)) and not isinstance(option, bool):
            options.append({"label": str(option), "value": str(option)})
    return options


def parse_choice_options(text: str) -> list:
    """'Idle=0, Run=1, Boost' (the edit card's field) -> options; 'Boost' is its own value."""
    options = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        label, sep, value = part.partition("=")
        label, value = label.strip(), value.strip()
        options.append({"label": label or value, "value": value if sep else label})
    return options


def format_choice_options(options: list) -> str:
    return ", ".join(o["label"] if o["label"] == o["value"] else f"{o['label']}={o['value']}" for o in options)


@dataclass(slots=True)
class ControlEntry(TelemetryEntry):
    """What sliders, toggles and choices share: a command template the picked value goes into,
    the device it goes to, and an optional module whose latest value the device reports back.
    See wiki:plans/watch-controls.md."""

    label: str
    key: str = ""
    command_payload: str = ""
    target_device: str = ""
    readback: str = ""  # 'device.module'

    readback_module: Optional[ModuleIdentity] = None
    control: Optional[QWidget] = None
    runtime: ControlRuntime = field(default_factory=ControlRuntime)

    def _common_dict(self) -> dict:
        return {
            "type": self.type,
            "key": self.key,
            "label": self.label,
            "command_payload": self.command_payload,
            "target_device": self.target_device,
            "readback": self.readback,
        }

    @staticmethod
    def _common_kwargs(data: dict) -> dict:
        return {
            "key": _string_field(data, "key"),
            "label": _string_field(data, "label"),
            "command_payload": _string_field(data, "command_payload"),
            "target_device": _string_field(data, "target_device"),
            "readback": _string_field(data, "readback"),
        }

    def clear_widgets(self):
        self.control = None


@dataclass(slots=True)
class SliderEntry(ControlEntry):
    min_value: float = 0
    max_value: float = 100
    step: float = 1
    default: Optional[float] = None
    value: Optional[float] = None  # the last value sent
    unit: str = ""
    live: bool = False
    log_scale: bool = False
    mode: str = "slider"  # or "number": the ⇄ switch
    number_only: bool = False
    type: str = "slider"

    def __post_init__(self):
        if not self.key:
            self.key = generate_id("sld")

    def decimals(self) -> int:
        return value_decimals(self.step, self.min_value, self.max_value)

    def to_dict(self) -> dict:
        data = self._common_dict()
        data.update(
            {
                "min": self.min_value,
                "max": self.max_value,
                "step": self.step,
                "unit": self.unit,
                "live": self.live,
                "log_scale": self.log_scale,
                "mode": self.mode,
                "number_only": self.number_only,
            }
        )
        if self.default is not None:
            data["default"] = self.default
        if self.value is not None:
            data["value"] = self.value
        return data

    @classmethod
    def from_dict(cls, data: dict) -> "SliderEntry":
        mode = _string_field(data, "mode", "slider")
        return cls(
            **cls._common_kwargs(data),
            min_value=_number_field(data, "min", 0),
            max_value=_number_field(data, "max", 100),
            step=_number_field(data, "step", 1),
            default=_number_field(data, "default", None),
            value=_number_field(data, "value", None),
            unit=_string_field(data, "unit"),
            live=_bool_field(data, "live"),
            log_scale=_bool_field(data, "log_scale"),
            mode=mode if mode in ("slider", "number") else "slider",
            number_only=_bool_field(data, "number_only"),
        )


@dataclass(slots=True)
class ToggleEntry(ControlEntry):
    on_value: str = "1"
    off_value: str = "0"
    value: bool = False  # the last state sent
    type: str = "toggle"

    def __post_init__(self):
        if not self.key:
            self.key = generate_id("tgl")

    def to_dict(self) -> dict:
        data = self._common_dict()
        data.update({"on_value": self.on_value, "off_value": self.off_value, "value": self.value})
        return data

    @classmethod
    def from_dict(cls, data: dict) -> "ToggleEntry":
        return cls(
            **cls._common_kwargs(data),
            on_value=_string_field(data, "on_value", "1"),
            off_value=_string_field(data, "off_value", "0"),
            value=_bool_field(data, "value"),
        )


@dataclass(slots=True)
class ChoiceEntry(ControlEntry):
    options: list = field(default_factory=list)  # [{"label": ..., "value": ...}]
    value: Optional[str] = None  # the last value sent
    type: str = "choice"

    def __post_init__(self):
        if not self.key:
            self.key = generate_id("chc")

    def to_dict(self) -> dict:
        data = self._common_dict()
        data["options"] = [dict(o) for o in self.options]
        if self.value is not None:
            data["value"] = self.value
        return data

    @classmethod
    def from_dict(cls, data: dict) -> "ChoiceEntry":
        value = data.get("value")
        return cls(
            **cls._common_kwargs(data),
            options=_choice_options(data.get("options")),
            value=None if value is None or isinstance(value, bool) else str(value),
        )


CONTROL_ENTRY_TYPES = {"slider": SliderEntry, "toggle": ToggleEntry, "choice": ChoiceEntry}


class HighlightingContainer(QWidget):
    """Lightweight layout container that supports a single-row geometric overlay."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.highlight_rect = None

    def paintEvent(self, event):
        super().paintEvent(event)  # Safely chains to QWidget natively

        if self.highlight_rect:
            painter = QPainter(self)
            try:
                painter.setRenderHint(QPainter.Antialiasing)
                painter.fillRect(self.highlight_rect, QColor(85, 170, 255, 25))

                pen = QPen(QColor("#55aaff"), 1.0, Qt.SolidLine)
                painter.setPen(pen)
                painter.drawRect(self.highlight_rect.adjusted(0, 0, -1, -1))
            finally:
                painter.end()


class DraggableRowLabel(QLabel):
    """A specialized QLabel that differentiates between clicking to expand
    and dragging a full module path out to external windows."""

    def __init__(self, display_text, entry, parent_watch, parent=None):
        super().__init__(display_text, parent)
        self.entry = entry
        self.watch = parent_watch
        self.drag_start_pos = None

        if len(self.entry.modules) > 1:
            self.setCursor(Qt.PointingHandCursor)

    def mousePressEvent(self, event):
        if event.button() == Qt.LeftButton:
            self.drag_start_pos = event.pos()
        super().mousePressEvent(event)

    def mouseMoveEvent(self, event):
        if not (event.buttons() & Qt.LeftButton) or self.drag_start_pos is None:
            return

        if (event.pos() - self.drag_start_pos).manhattanLength() < QApplication.startDragDistance():
            return

        # Threshold passed -> Initialize the MIME drag
        if self.entry.modules:
            # Join multiple paths into a single string separated by newlines
            paths = [m.name_with_device() for m in self.entry.modules]
            mime_text = "\n".join(paths)

            mime_data = QMimeData()
            mime_data.setText(mime_text)

            padding = 10
            font_metrics = self.fontMetrics()
            text_width = font_metrics.horizontalAdvance(self.entry.label)
            pixmap = QPixmap(text_width + (padding * 2), 24)
            pixmap.fill(Qt.transparent)

            painter = QPainter(pixmap)
            painter.setRenderHint(QPainter.Antialiasing)
            painter.setBrush(QColor(60, 60, 60, 200))
            painter.setPen(QPen(QColor(100, 100, 255), 1))
            painter.drawRoundedRect(pixmap.rect().adjusted(1, 1, -1, -1), 5, 5)

            painter.setPen(Qt.white)
            painter.drawText(pixmap.rect(), Qt.AlignCenter, self.entry.label)
            painter.end()

            drag = QDrag(self)
            drag.setMimeData(mime_data)
            drag.setPixmap(pixmap)
            drag.setHotSpot(pixmap.rect().center())

            self.drag_start_pos = None
            drag.exec_(Qt.CopyAction)

    def mouseReleaseEvent(self, event):
        # If they released without exceeding the drag threshold, handle the tap/click
        if self.drag_start_pos is not None and event.button() == Qt.LeftButton:
            if len(self.entry.modules) > 1:
                self.watch._toggle_row_expanded(self.entry)

        self.drag_start_pos = None
        super().mouseReleaseEvent(event)


@register_widget_factory(WidgetName.TELEMETRY_WATCH)
@add_custom_print
class TelemetryWatch(QWidget):
    signal_destroy = Signal(QWidget)

    signal_devices_updated = Signal(list)
    signal_send_failed = Signal(str, str)  # target, why

    def __init__(self, gui_context, state=None, parent=None):
        super().__init__(parent)

        self.signal_send_failed.connect(self._on_send_failed)

        self.default_target = ""

        self.device_cache = {}

        self._stashed_scroll_pos = 0
        self.command_history = []

        self.setAcceptDrops(True)

        self.container = HighlightingContainer()
        self.font = QFont()
        self.font.setBold(True)
        self.container.setFont(self.font)

        # Use a single QGridLayout for the whole container
        self.layout = QGridLayout(self.container)
        self.layout.setContentsMargins(0, 0, 0, 0)
        self.layout.setVerticalSpacing(1)  # Gap between rows (try 0 for ultra-dense)
        self.layout.setHorizontalSpacing(10)  # Keep some horizontal breathing room
        # self.layout.setSpacing(5)
        self.layout.setAlignment(Qt.AlignTop)

        # --- Drag and Drop Visual Indicator ---
        self.drop_indicator = QFrame(self.container)
        self.drop_indicator.hide()
        # Keep it on top of other widgets
        self.drop_indicator.raise_()

        # Configure columns
        # self.layout.setColumnMinimumWidth(0, 30)  # Handle
        # self.layout.setColumnMinimumWidth(1, 150)  # Label
        self.layout.setColumnStretch(2, 1)  # Content (Fills space)
        # self.layout.setColumnMinimumWidth(3, 80)  # Delete Button

        # --- Toolbar Setup ---
        self.edit_mode = False
        self.toolbar = QToolBar()
        # self.toolbar.setStyleSheet("QWidget { border: 1px solid red; }")
        self.toolbar.setMovable(False)

        self.edit_toolbar = QToolBar()
        self.edit_toolbar.setMovable(False)
        self.edit_toolbar.setVisible(self.edit_mode)

        # Create a Stacked Widget to hold the Name Label and Name Edit
        self.name_stack = ShiftingStackedWidget()

        self.name_stack.setMaximumWidth(300)  # Prevent it from growing too large

        # Normal Mode Label
        self.name_label = QLabel("WATCH")
        self.name_label.setStyleSheet("font-weight: bold; color: #55aaff; margin-left: 5px; font-size: 14px;")
        self.name_stack.addWidget(self.name_label)
        self.name_label.setSizePolicy(QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Preferred)

        # Edit Mode LineEdit
        self.name_edit = QLineEdit()
        self.name_edit.setPlaceholderText("Watch Name...")
        self.name_edit.setMinimumWidth(200)  # Minimum instead of Fixed
        self.name_edit.textEdited.connect(self._handle_rename)
        self.name_stack.addWidget(self.name_edit)

        # Add the STACK to the toolbar instead of the individual widgets
        self.toolbar.addWidget(self.name_stack)

        spacer = QWidget()
        spacer.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        self.toolbar_delete_spacer = self.toolbar.addWidget(spacer)

        self.delete_watch_action = QAction("🗑 Delete", self)
        self.delete_watch_action.triggered.connect(self.prompt_delete_watch)
        self.delete_watch_action.setVisible(False)
        # Optional: Make it look destructive
        self.delete_watch_action.setToolTip("Permanently delete this entire watch tab")

        # Add it to the toolbar
        self.toolbar.addAction(self.delete_watch_action)

        # Spacer to push "Add" buttons to the right
        spacer_2 = QWidget()
        spacer_2.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        self.toolbar_delete_spacer_2 = self.toolbar.addWidget(spacer_2)

        self.toolbar_delete_spacer_2.setVisible(False)

        self.default_target_label = QLabel(" Default Target: ")
        self.default_target_label.setVisible(False)

        self.default_target_combo = RequestComboBox()
        self.default_target_combo.setFixedWidth(120)

        # Connect the "Show" signal to your fetch method
        self.default_target_combo.aboutToShowPopup.connect(self._trigger_device_fetch)

        # Connect the existing text change handler
        self.default_target_combo.currentTextChanged.connect(self._handle_default_target_change)

        self.default_target_combo.currentIndexChanged.connect(self._handle_default_target_change)
        self.default_target_combo.setVisible(False)

        self.default_target_label_action = self.toolbar.addWidget(self.default_target_label)
        self.default_target_combo_action = self.toolbar.addWidget(self.default_target_combo)

        self.default_target_label_action.setVisible(False)
        self.default_target_combo_action.setVisible(False)

        self.command_input = QComboBox()
        self.command_input.setEditable(True)
        self.command_input.setInsertPolicy(QComboBox.InsertPolicy.NoInsert)
        self.command_input.lineEdit().setPlaceholderText("Send generic command...")
        self.command_input.setMinimumWidth(150)
        self.command_input.setMaximumWidth(250)
        self.command_input.setSizePolicy(QSizePolicy.Policy.MinimumExpanding, QSizePolicy.Policy.Fixed)

        # Connect the Enter key
        self.command_input.lineEdit().returnPressed.connect(self._handle_generic_command)

        self.command_input_combo_action = self.toolbar.addWidget(self.command_input)

        self.send_command_btn = QPushButton("➔")
        self.send_command_btn.setFixedWidth(30)
        self.send_command_btn.setToolTip("Send Command")
        self.send_command_btn.setStyleSheet("""
            QPushButton { 
                background-color: #444; 
                color: #55aaff; 
                border: 1px solid #55aaff;
                border-radius: 3px;
                font-weight: bold;
            }
            QPushButton:hover { background-color: #55aaff; color: white; }
            QPushButton:pressed { background-color: #3388dd; }
        """)
        self.send_command_btn.clicked.connect(self._handle_generic_command)

        # Add to toolbar and store the action reference for visibility toggling
        self.send_command_btn_action = self.toolbar.addWidget(self.send_command_btn)

        # Add Actions (Hidden by default)
        self.add_section_action = QAction("+ Section", self)
        self.add_section_action.triggered.connect(self.prompt_add_section)

        self.add_row_action = QAction("+ Row", self)
        self.add_row_action.triggered.connect(self.prompt_add_row)

        self.add_button_action = QAction("+ Button", self)
        self.add_button_action.triggered.connect(self.prompt_add_button)

        self.add_button_group_action = QAction("+ Button Group", self)
        self.add_button_group_action.triggered.connect(self.prompt_add_button_group)

        self.add_slider_action = QAction("+ Slider", self)
        self.add_slider_action.triggered.connect(self.prompt_add_slider)

        self.add_toggle_action = QAction("+ Toggle", self)
        self.add_toggle_action.triggered.connect(self.prompt_add_toggle)

        self.add_choice_action = QAction("+ Choice", self)
        self.add_choice_action.triggered.connect(self.prompt_add_choice)

        self.edit_toolbar.addAction(self.add_section_action)
        self.edit_toolbar.addAction(self.add_row_action)
        self.edit_toolbar.addAction(self.add_button_action)
        self.edit_toolbar.addAction(self.add_button_group_action)
        self.edit_toolbar.addAction(self.add_slider_action)
        self.edit_toolbar.addAction(self.add_toggle_action)
        self.edit_toolbar.addAction(self.add_choice_action)

        # Edit Toggle Action
        self.edit_action = QAction("✎ Edit", self)
        self.edit_action.setCheckable(True)
        self.edit_action.triggered.connect(self.toggle_edit_mode)
        self.toolbar.addAction(self.edit_action)

        # Create the Scroll Area for the container
        self.scroll_area = QScrollArea()
        self.scroll_area.setWidgetResizable(True)
        self.scroll_area.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.scroll_area.setFrameShape(QFrame.NoFrame)
        self.scroll_area.setWidget(self.container)

        # The main layout for the TelemetryWatch widget itself
        self.main_layout = QVBoxLayout(self)
        self.main_layout.setContentsMargins(0, 0, 0, 0)
        self.main_layout.setSpacing(0)
        self.main_layout.addWidget(self.toolbar)
        self.main_layout.addWidget(self.edit_toolbar)
        self.main_layout.addWidget(self.scroll_area)

        self.entries: List = []
        # The config a control's value-only save sent: its echo needs no rebuild (see
        # _save_control_value).
        self._quiet_echo: Optional[dict] = None

        self.prev_apply = 0.0

        self.gui_context: GUIContext = gui_context
        self.tab_name = ""
        self.name = None
        self.watch_id = generate_id("watch")
        self._set_defaults()

        self.node = None

        if state:
            self.restore(state)
        else:
            self.node = self.gui_context.gui_config_manager.create_node(
                "watches", self.watch_id, on_update=self.update_config_schema
            )
            self.rebuild_ui()

        self.node.signal_deleted.connect(lambda: self.signal_destroy.emit(self))

        self.gui_context.add_updatable(self)
        self.auto_scroll_timer = QTimer(self)
        self.auto_scroll_timer.timeout.connect(self._handle_auto_scroll)
        self.scroll_direction = 0
        self.last_drag_pos = None
        self.last_drag_is_internal = False

    def closeEvent(self, event):
        self.gui_context.remove_updatable(self)
        super().closeEvent(event)

    def _set_defaults(self):
        self.tab_name = self.__class__.__name__

    def dragEnterEvent(self, event):
        if event.mimeData().hasText():
            event.acceptProposedAction()

    def dragMoveEvent(self, event):
        mime_text = event.mimeData().text()
        if not mime_text:
            event.ignore()
            return

        self.last_drag_pos = event.pos()
        self.last_drag_is_internal = mime_text.isdigit()

        # --- Handle Auto-scroll ---
        # Map the position relative to the scroll area to check boundaries
        scroll_pos = self.scroll_area.mapFrom(self, self.last_drag_pos)
        margin = 40

        if 0 <= scroll_pos.x() <= self.scroll_area.width():
            if scroll_pos.y() < margin:
                self.scroll_direction = -1
                if not self.auto_scroll_timer.isActive():
                    self.auto_scroll_timer.start(30)  # 30ms tick rate
            elif scroll_pos.y() > self.scroll_area.viewport().height() - margin:
                self.scroll_direction = 1
                if not self.auto_scroll_timer.isActive():
                    self.auto_scroll_timer.start(30)
            else:
                self.scroll_direction = 0
                self.auto_scroll_timer.stop()
        else:
            self.scroll_direction = 0
            self.auto_scroll_timer.stop()

        # --- Update Indicator ---
        index, action = self._calculate_drop_state(self.last_drag_pos, self.last_drag_is_internal)
        self._update_drop_indicator(index, action)
        event.acceptProposedAction()

    def dropEvent(self, event):
        self.auto_scroll_timer.stop()
        self.scroll_direction = 0

        mime_text = event.mimeData().text()
        pos = event.pos()

        # Clear the visual indicator
        self._update_drop_indicator(None, None)

        is_internal = mime_text.isdigit()
        index, action = self._calculate_drop_state(pos, is_internal)

        if is_internal:
            self._handle_internal_move(int(mime_text), index, action)
        else:
            self._handle_external_drop(mime_text, index, action)

        event.acceptProposedAction()

    def dragLeaveEvent(self, event):
        """Hide the indicator and stop scrolling if the user drags outside the widget."""
        self.auto_scroll_timer.stop()
        self.scroll_direction = 0
        self._update_drop_indicator(None, None)
        super().dragLeaveEvent(event)

    def _handle_auto_scroll(self):
        """Called by the timer to continuously scroll while dragging near edges."""
        if self.scroll_direction == 0:
            self.auto_scroll_timer.stop()
            return

        scrollbar = self.scroll_area.verticalScrollBar()
        old_val = scrollbar.value()

        # Scroll by 15 pixels per tick (adjust for speed)
        scrollbar.setValue(old_val + (self.scroll_direction * 15))

        # Re-calculate drop indicator since the container shifted under the mouse
        if scrollbar.value() != old_val and self.last_drag_pos is not None:
            index, action = self._calculate_drop_state(self.last_drag_pos, self.last_drag_is_internal)
            self._update_drop_indicator(index, action)

    def _calculate_drop_state(self, pos, is_internal):
        local_pos = self.container.mapFrom(self, pos)

        if not self.entries:
            return 0, "below"

        visual_row_index = 0
        for i, entry in enumerate(self.entries):
            # Check the primary item label position at the calculated visual row
            item = self.layout.itemAtPosition(visual_row_index, 1)

            if item and item.widget():
                rect = item.widget().geometry()

                # Calculate structural block heights (including expanded sub-lines)
                # so dragging over child lines correctly references the parent group block
                if not self.edit_mode and isinstance(entry, RowEntry) and entry.is_expanded and len(entry.modules) > 1:
                    last_sub_item = self.layout.itemAtPosition(visual_row_index + len(entry.modules), 1)
                    if last_sub_item and last_sub_item.widget():
                        rect = rect.united(last_sub_item.widget().geometry())

                if local_pos.y() <= rect.bottom():
                    # --- FIXED AUTO EXPAND ---
                    if not self.edit_mode and isinstance(entry, SectionEntry) and entry.collapsed:
                        entry.collapsed = False
                        self.rebuild_ui()
                        return i, "above"
                    # -------------------------

                    if is_internal:
                        if local_pos.y() < rect.center().y():
                            return i, "above"
                        else:
                            return i, "below"
                    else:
                        is_row = isinstance(entry, RowEntry)
                        if local_pos.y() < rect.top() + rect.height() * 0.25:
                            return i, "above"
                        elif local_pos.y() > rect.bottom() - rect.height() * 0.25:
                            return i, "below"
                        elif is_row:
                            return i, "into"
                        else:
                            return i, "above"

            # Replicate visual offset accumulation pattern
            visual_row_index += 1
            if not self.edit_mode and isinstance(entry, RowEntry) and entry.is_expanded and len(entry.modules) > 1:
                visual_row_index += len(entry.modules)

        return len(self.entries) - 1, "below"

    def _update_drop_indicator(self, index, action):
        """Draws the visual feedback line or box over the layout."""
        if action is None or index is None or index >= len(self.entries):
            self.drop_indicator.hide()
            return

        # Calculate visual grid row matching the entries sequence index
        visual_row_index = 0
        for i in range(index):
            entry = self.entries[i]
            visual_row_index += 1
            if not self.edit_mode and isinstance(entry, RowEntry) and entry.is_expanded and len(entry.modules) > 1:
                visual_row_index += len(entry.modules)

        item_label = self.layout.itemAtPosition(visual_row_index, 1)
        item_content = self.layout.itemAtPosition(visual_row_index, 2)

        if not item_label or not item_label.widget():
            self.drop_indicator.hide()
            return

        rect = item_label.widget().geometry()
        if item_content and item_content.widget():
            rect = rect.united(item_content.widget().geometry())

        rect.setX(0)
        rect.setWidth(self.container.width())

        self.drop_indicator.raise_()
        self.drop_indicator.show()

        if action == "into":
            self.drop_indicator.setStyleSheet(
                "background-color: rgba(85, 170, 255, 60); border: 2px solid #55aaff; border-radius: 4px;"
            )
            self.drop_indicator.setGeometry(rect)
        elif action == "above":
            self.drop_indicator.setStyleSheet("background-color: #55aaff; border: none;")
            self.drop_indicator.setGeometry(rect.x(), rect.top() - 2, rect.width(), 4)
        elif action == "below":
            self.drop_indicator.setStyleSheet("background-color: #55aaff; border: none;")
            self.drop_indicator.setGeometry(rect.x(), rect.bottom() - 2, rect.width(), 4)

    def _handle_internal_move(self, old_index, target_index, action):
        # A drop onto the dragged entry itself is a no-op for either half of its rect
        # (_calculate_drop_state returns "below" for the lower half).
        if old_index == target_index:
            return

        source_item = self.entries[old_index]

        # --- BLOCK MOVE LOGIC (Sections & Button Groups) ---
        if isinstance(source_item, (SectionEntry, GroupStartEntry)):
            start = old_index
            end = start + 1

            if isinstance(source_item, SectionEntry):
                # Section block: move until the next SectionEntry
                while end < len(self.entries) and not isinstance(self.entries[end], SectionEntry):
                    end += 1
            else:
                # Button Group block: move until the matching GroupEndEntry
                while end < len(self.entries) and not isinstance(self.entries[end], GroupEndEntry):
                    end += 1
                # Include the End marker itself in the block
                if end < len(self.entries):
                    end += 1

            # Dropping a block onto one of its own entries leaves it where it is.
            if start <= target_index < end:
                return

            # Extract the whole block
            block = [self.entries.pop(start) for _ in range(end - start)]
            block_size = len(block)

            # Adjust target_index because the list shrank
            if start < target_index:
                target_index -= block_size

            # Smart Target Positioning
            if action == "below":
                target_item = self.entries[target_index] if target_index < len(self.entries) else None

                # If dropping below a Section, move to the end of that section's children
                if isinstance(target_item, SectionEntry):
                    target_index += 1
                    while target_index < len(self.entries) and not isinstance(self.entries[target_index], SectionEntry):
                        target_index += 1

                # If dropping below a Group Start, move to the end of that group (after the End marker)
                elif isinstance(target_item, GroupStartEntry):
                    target_index += 1
                    while target_index < len(self.entries) and not isinstance(
                        self.entries[target_index], GroupEndEntry
                    ):
                        target_index += 1
                    if target_index < len(self.entries):  # Skip over the End marker
                        target_index += 1
                else:
                    target_index += 1

            # Re-insert the whole block
            for i, item in enumerate(block):
                self.entries.insert(max(0, target_index + i), item)

        else:
            # --- STANDARD SINGLE ROW MOVE ---
            item = self.entries.pop(old_index)

            if old_index < target_index:
                target_index -= 1

            if action == "below":
                target_index += 1

            self.entries.insert(max(0, target_index), item)

        self.save_config()

    def _handle_external_drop(self, module_id: str, target_index, action):
        module = self.gui_context.id_registry.resolve_module(module_id)

        if action == "into" and target_index < len(self.entries):
            target = self.entries[target_index]
            if isinstance(target, RowEntry) and module not in target.modules:
                target.modules.append(module)
                self.save_config()
            return

        # If action is "above" or "below", create a new row
        new_row = RowEntry(label=module.name, modules=[module])

        insert_idx = target_index
        if action == "below":
            insert_idx += 1

        self.entries.insert(insert_idx, new_row)
        self.save_config()
        # self.rebuild_ui(scroll_to_bottom=insert_idx >= len(self.entries) - 1)

    def _handle_rename(self, new_name):
        """Update local state and sync to config."""
        self.name = new_name
        # Optional: update tab_name if you want them linked
        # self.tab_name = new_name
        self.save_config()

    def toggle_edit_mode(self, edit_mode):
        self.edit_mode = edit_mode

        self.edit_toolbar.setVisible(edit_mode)

        self.edit_action.setText("✓ Done Editing" if edit_mode else "✎ Edit")

        self.name_stack.setCurrentIndex(1 if edit_mode else 0)

        if edit_mode:
            self.name_edit.setText(self.name or "")
            self.name_edit.setFocus()
            self.name_edit.selectAll()
        else:
            self.name_label.setText(self.name.upper() if self.name else "UNNAMED WATCH")

        self.default_target_label_action.setVisible(edit_mode)
        self.default_target_combo_action.setVisible(edit_mode)

        self.command_input_combo_action.setVisible(not edit_mode)
        self.send_command_btn_action.setVisible(not edit_mode)

        self.toolbar_delete_spacer_2.setVisible(edit_mode)

        self.delete_watch_action.setVisible(edit_mode)
        if not edit_mode:
            self.save_config()
        self.rebuild_ui()

    def toggle_section(self, section_entry):
        section_entry.collapsed = not section_entry.collapsed
        self.save_config()
        self.rebuild_ui()

    def rebuild_ui(self, scroll_to_bottom=False):
        self.container.setUpdatesEnabled(False)
        scrollbar = self.scroll_area.verticalScrollBar()
        if scrollbar.maximum() > 0:
            self._stashed_scroll_pos = scrollbar.value()

        self._clear_layout()
        theme = self.gui_context.theme

        now = perf_counter()

        current_section_active = False
        is_hidden = False
        in_button_group = False
        current_btn_layout = None

        cmd_combo_visible = len(self.default_target) and self.default_target != "None" and not self.edit_mode
        self.command_input_combo_action.setVisible(cmd_combo_visible)
        self.send_command_btn_action.setVisible(cmd_combo_visible)

        current_layout_row = 0

        for entry in self.entries:
            # --- Section Logic ---
            if isinstance(entry, (SectionEntry, RowEntry)):
                in_button_group = False
                current_btn_layout = None

            if isinstance(entry, SectionEntry):
                current_section_active = True
                is_hidden = False

                if self.edit_mode:
                    handle = DragHandle(current_layout_row, self)
                    self.layout.addWidget(handle, current_layout_row, 0)

                if self.edit_mode:
                    lbl = QLineEdit(entry.label)
                    lbl.setStyleSheet(
                        "QLineEdit { font-weight: bold; color: #55aaff; background-color: #2a2a2a; border: 1px solid #444; padding: 2px; }"
                    )
                    lbl.textEdited.connect(lambda text, e=entry: setattr(e, "label", text))
                else:
                    lbl = QLabel(f"{entry.label.upper()}  {'▾' if not entry.collapsed else '▸'}")
                    lbl.setCursor(Qt.PointingHandCursor)
                    lbl.setStyleSheet("color: #55aaff; font-weight: bold;")
                    lbl.mousePressEvent = lambda event, e=entry: self.toggle_section(e)

                self.layout.addWidget(lbl, current_layout_row, 1)

                line = QFrame()
                line.setFrameShape(QFrame.HLine)
                line.setFrameShadow(QFrame.Plain)
                line.setStyleSheet("color: #55aaff;" if self.edit_mode else "color: #333;")
                self.layout.addWidget(line, current_layout_row, 2)

                if self.edit_mode:
                    del_btn = QPushButton("Remove")
                    del_btn.setStyleSheet("color: #ff5555; font-weight: bold;")
                    del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                    self.layout.addWidget(del_btn, current_layout_row, 3)

                current_layout_row += 1
                if entry.collapsed and not self.edit_mode:
                    is_hidden = True
                continue

            elif isinstance(entry, GroupStartEntry):
                in_button_group = True
                if is_hidden:
                    continue

                if self.edit_mode:
                    handle = DragHandle(current_layout_row, self)
                    self.layout.addWidget(handle, current_layout_row, 0)
                    lbl = QLineEdit(entry.label)
                    lbl.setStyleSheet("font-weight: bold; color: #aaa; background: #222; border: 1px dashed #55aaff;")
                    lbl.textEdited.connect(lambda text, e=entry: setattr(e, "label", text))
                    self.layout.addWidget(lbl, current_layout_row, 1)
                    line = QLabel("┌───────── GROUP START ─────────")
                    line.setStyleSheet("color: #55aaff;")
                    self.layout.addWidget(line, current_layout_row, 2)
                    del_btn = QPushButton("Remove")
                    del_btn.setStyleSheet("color: #ff5555;")
                    del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                    self.layout.addWidget(del_btn, current_layout_row, 3)
                else:
                    lbl = QLabel(entry.label)
                    lbl.setFont(self.font)
                    indent = 20 if current_section_active else 5
                    lbl.setContentsMargins(indent, 0, 0, 0)
                    self.layout.addWidget(lbl, current_layout_row, 1)
                    container = QWidget()
                    current_btn_layout = QHBoxLayout(container)
                    current_btn_layout.setContentsMargins(0, 0, 0, 0)
                    current_btn_layout.setSpacing(5)
                    current_btn_layout.setAlignment(Qt.AlignLeft)
                    self.layout.addWidget(container, current_layout_row, 2)

                current_layout_row += 1
                continue

            elif isinstance(entry, GroupEndEntry):
                in_button_group = False
                current_btn_layout = None
                if is_hidden:
                    continue

                if self.edit_mode:
                    lbl = QLabel("└─")
                    lbl.setStyleSheet("color: #55aaff; font-weight: bold;")
                    lbl.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
                    self.layout.addWidget(lbl, current_layout_row, 1)
                    line = QLabel("└───────── GROUP END ─────────")
                    line.setStyleSheet("color: #55aaff;")
                    self.layout.addWidget(line, current_layout_row, 2)
                    del_btn = QPushButton("Remove")
                    del_btn.setStyleSheet("color: #ff5555;")
                    del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                    self.layout.addWidget(del_btn, current_layout_row, 3)

                current_layout_row += 1
                continue

            elif isinstance(entry, ButtonEntry):
                if is_hidden:
                    continue

                if self.edit_mode:
                    handle = DragHandle(current_layout_row, self)
                    self.layout.addWidget(handle, current_layout_row, 0)
                    lbl = QLineEdit(entry.label)
                    lbl.setStyleSheet(
                        "QLineEdit { color: #ffaa00; font-weight: bold; background: transparent; border: none; border-bottom: 1px solid #444; margin-left: "
                        + ("15px;" if in_button_group else "0px;")
                        + " } QLineEdit:focus { border-bottom: 1px solid #ffaa00; }"
                    )
                    lbl.textEdited.connect(lambda text, e=entry: setattr(e, "label", text))
                    self.layout.addWidget(lbl, current_layout_row, 1)

                    content = QWidget()
                    content.setStyleSheet(
                        "QWidget#CommandCard { background-color: #2b2b2b; border: 1px solid #3d3d3d; border-radius: 4px; }"
                    )
                    content.setObjectName("CommandCard")
                    btn_layout = QHBoxLayout(content)
                    btn_layout.setContentsMargins(8, 4, 8, 4)
                    btn_layout.setSpacing(8)

                    device_combo = RequestComboBox()
                    device_combo.aboutToShowPopup.connect(self._trigger_device_fetch)
                    if entry.target_device:
                        device_combo.addItem(self._get_device_display_name(entry.target_device), entry.target_device)
                    else:
                        device_combo.addItem("None", "")
                    device_combo.currentIndexChanged.connect(
                        lambda idx, e=entry, cb=device_combo: self._handle_button_target_change(cb, e)
                    )

                    payload_input = QLineEdit(entry.command_payload)
                    payload_input.setPlaceholderText("Command (JSON/Raw)...")
                    payload_input.setStyleSheet(
                        "QLineEdit { font-family: 'Consolas', 'Monaco', monospace; background-color: #1e1e1e; color: #9cdcfe; border: 1px solid #333; padding: 2px 5px; }"
                    )
                    payload_input.textEdited.connect(lambda text, e=entry: setattr(e, "command_payload", text))

                    btn_layout.addWidget(QLabel("🎯"))
                    btn_layout.addWidget(device_combo)
                    btn_layout.addWidget(QLabel("⌨"))
                    btn_layout.addWidget(payload_input)
                    self.layout.addWidget(content, current_layout_row, 2)

                    del_btn = QPushButton("Remove")
                    del_btn.setStyleSheet("color: #ff5555; padding: 4px;")
                    del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                    self.layout.addWidget(del_btn, current_layout_row, 3)
                else:
                    content = QPushButton(entry.label)
                    content.setStyleSheet(
                        "QPushButton { background-color: #444; color: #eee; border-radius: 4px; padding: 4px 12px; font-weight: bold; } QPushButton:hover { background-color: #555; } QPushButton:pressed { background-color: #333; }"
                    )
                    content.clicked.connect(lambda checked, e=entry: self.execute_button_command(e))
                    entry.button_widget = content

                    if in_button_group and current_btn_layout is not None:
                        current_btn_layout.addWidget(content)
                    else:
                        lbl = QLabel("")
                        self.layout.addWidget(lbl, current_layout_row, 1)
                        self.layout.addWidget(content, current_layout_row, 2)

                current_layout_row += 1
                continue

            elif isinstance(entry, ControlEntry):
                if is_hidden:
                    continue

                if self.edit_mode:
                    handle = DragHandle(current_layout_row, self)
                    self.layout.addWidget(handle, current_layout_row, 0)
                    lbl = QLineEdit(entry.label)
                    lbl.setStyleSheet(
                        "QLineEdit { color: #66cc99; font-weight: bold; background: transparent; border: none;"
                        " border-bottom: 1px solid #444; margin-left: "
                        + ("15px;" if in_button_group else "0px;")
                        + " } QLineEdit:focus { border-bottom: 1px solid #66cc99; }"
                    )
                    lbl.textEdited.connect(lambda text, e=entry: setattr(e, "label", text))
                    self.layout.addWidget(lbl, current_layout_row, 1)
                    self.layout.addWidget(self._build_control_edit_card(entry), current_layout_row, 2)

                    del_btn = QPushButton("Remove")
                    del_btn.setStyleSheet("color: #ff5555; padding: 4px;")
                    del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                    self.layout.addWidget(del_btn, current_layout_row, 3)
                else:
                    # A toggle or choice fits in a button group's row; a slider needs a row of its own.
                    compact = in_button_group and current_btn_layout is not None and not isinstance(entry, SliderEntry)
                    control = self._build_control(entry, show_label=compact)
                    if compact:
                        current_btn_layout.addWidget(control)
                    else:
                        lbl = QLabel(entry.label)
                        lbl.setFont(self.font)
                        lbl.setContentsMargins(20 if current_section_active else 5, 0, 0, 0)
                        lbl.setContextMenuPolicy(Qt.CustomContextMenu)
                        lbl.customContextMenuRequested.connect(
                            lambda pos, e=entry, w=lbl: self._show_control_context_menu(pos, e, w)
                        )
                        self.layout.addWidget(lbl, current_layout_row, 1)
                        self.layout.addWidget(control, current_layout_row, 2)

                current_layout_row += 1
                continue

            # --- Row Logic ---
            if is_hidden:
                continue

            if self.edit_mode:
                handle = DragHandle(current_layout_row, self)
                self.layout.addWidget(handle, current_layout_row, 0)

            # --- Column 1: Title Label & Expand Action ---
            if self.edit_mode:
                lbl = QLineEdit(entry.label)
                lbl.textEdited.connect(lambda text, e=entry: setattr(e, "label", text))
            else:
                # Add folder icon prefix directly before the title text if multiple modules exist
                display_text = entry.label
                if len(entry.modules) > 1:
                    prefix = "▼ " if entry.is_expanded else "▶ "
                    display_text = prefix + display_text

                # Clean, object-oriented instantiation
                lbl = DraggableRowLabel(display_text, entry, parent_watch=self)
                lbl.setFont(self.font)

                lbl.setContextMenuPolicy(Qt.CustomContextMenu)
                lbl.customContextMenuRequested.connect(
                    lambda pos, e=entry, w=lbl: self._show_row_context_menu(pos, e, w)
                )

            indent = 20 if current_section_active else 5
            lbl.setContentsMargins(indent, 0, 0, 0)
            self.layout.addWidget(lbl, current_layout_row, 1)

            # --- Column 2: Value Displays ---
            if self.edit_mode:
                content = QWidget()
                mod_layout = QHBoxLayout(content)
                mod_layout.setContentsMargins(5, 0, 0, 0)
                mod_layout.setSpacing(5)
                mod_layout.setAlignment(Qt.AlignLeft)

                for mod_idx, mod in enumerate(entry.modules):
                    pill = QFrame()
                    pill.setStyleSheet("background-color: #333; border-radius: 4px;")
                    pill_layout = QHBoxLayout(pill)
                    pill_layout.setContentsMargins(6, 2, 4, 2)
                    pill_layout.setSpacing(4)
                    mod_lbl = QLabel(f"{mod.device.name}.{mod.name}")
                    mod_lbl.setStyleSheet("color: #ccc; font-weight: normal;")
                    btn = QPushButton("✖")
                    btn.setFixedSize(16, 16)
                    btn.setStyleSheet("border: none; color: #ff5555; font-weight: bold;")
                    btn.clicked.connect(
                        lambda checked, r=self.entries.index(entry), m=mod_idx: self.remove_module_from_row(r, m)
                    )
                    pill_layout.addWidget(mod_lbl)
                    pill_layout.addWidget(btn)
                    mod_layout.addWidget(pill)
                mod_layout.addStretch()
            else:
                msg = entry.last_painted_msg if entry.last_painted_msg else "---"
                still_flashing = (now - entry.last_change_time) < theme.fade_duration

                content = FlashLabel(msg, theme, entry, still_flashing)
                content.setFont(self.font)
                content.setAlignment(Qt.AlignLeft | Qt.AlignVCenter)

                # Value label context menu remains intact
                content.setContextMenuPolicy(Qt.CustomContextMenu)
                content.customContextMenuRequested.connect(
                    lambda pos, e=entry, w=content: self._show_row_context_menu(pos, e, w)
                )
                entry.value_label = content

            self.layout.addWidget(content, current_layout_row, 2)

            if self.edit_mode:
                del_btn = QPushButton("Remove")
                del_btn.clicked.connect(lambda checked, idx=self.entries.index(entry): self.remove_item(idx))
                self.layout.addWidget(del_btn, current_layout_row, 3)

            current_layout_row += 1

            entry.sub_labels.clear()

            # --- RENDER SUBMODULES IF EXPANDED ---
            if not self.edit_mode and entry.is_expanded and len(entry.modules) > 1:
                if len(entry.sub_seqs) != len(entry.modules):
                    entry.sub_seqs = [dtypes.SEQ_NONE] * len(entry.modules)
                    entry.sub_change_times = [0.0] * len(entry.modules)

                for idx, mod in enumerate(entry.modules):
                    # Submodule Name label (Indented relative to parent title)
                    sub_name_lbl = QLabel(f"{mod.device.name}.{mod.name}")
                    sub_name_lbl.setStyleSheet("font-weight: normal; font-size: 12px;")
                    sub_name_lbl.setContentsMargins(indent + 15, 0, 0, 0)
                    self.layout.addWidget(sub_name_lbl, current_layout_row, 1)

                    sub_val_lbl = FlashLabel("---", theme)
                    sub_val_lbl.setStyleSheet("font-family: monospace; font-size: 12px;")
                    sub_val_lbl.setAlignment(Qt.AlignLeft | Qt.AlignVCenter)

                    self.layout.addWidget(sub_val_lbl, current_layout_row, 2)
                    entry.sub_labels.append(sub_val_lbl)
                    current_layout_row += 1

        self.container.setUpdatesEnabled(True)

        # Guarded with isValid(): the widget (and this scrollbar) can be destroyed before this
        # 50ms-deferred callback fires - e.g. the containing dialog/tab closing right after a
        # rebuild_ui() call - which would otherwise crash on a deleted C++ QScrollBar.
        if scroll_to_bottom:
            self._stashed_scroll_pos = 0
            QTimer.singleShot(50, lambda: isValid(scrollbar) and scrollbar.setValue(scrollbar.maximum()))
        else:
            QTimer.singleShot(50, lambda: isValid(scrollbar) and scrollbar.setValue(self._stashed_scroll_pos))

    def _toggle_row_expanded(self, entry: RowEntry):
        entry.is_expanded = not entry.is_expanded
        self.save_config()
        self.rebuild_ui()

    def _clear_layout(self):
        for entry in self.entries:
            entry.clear_widgets()

        while self.layout.count() > 0:
            item = self.layout.takeAt(0)
            if item.widget():
                item.widget().deleteLater()

    def remove_item(self, index):
        self.entries.pop(index)
        self.save_config()

    # --- State ---

    def get_state(self) -> dict:
        return {"tab_name": self.tab_name, "id": self.watch_id}

    def restore(self, state: dict):
        # self.print(f"restore: {state}")
        self.tab_name = state.get("tab_name", self.tab_name)
        self.watch_id = state.get("id") or self.watch_id

        self.node = self.gui_context.gui_config_manager.create_node(
            f"/watches/{self.watch_id}", on_update=self.update_config_schema
        )

        self.rebuild_ui()

    def update_config_schema(self, config_: dict, schema_: dict):
        # self.print(f"update_config_schema: {config_}")
        if self._quiet_echo is not None:
            quiet, self._quiet_echo = self._quiet_echo, None
            if config_ == quiet:
                # The echo of a control's own value save: the entries already hold it, and a
                # rebuild would take the control from under the mouse or the keyboard.
                return
        raw_entries = config_.get("entries", [])
        # self.print(f"id: {self.watch_id}")
        self.name = config_.get("name")

        existing_by_key = {}
        existing_controls = {}
        for entry in self.entries:
            # Check if entry has a key attribute (RowEntry, ButtonEntry, GroupStartEntry, GroupEndEntry)
            if isinstance(entry, RowEntry):
                # Sections use labels as their structural identity since they lack random IDs
                existing_by_key[entry.key] = entry
            elif isinstance(entry, ControlEntry):
                existing_controls[(entry.type, entry.key)] = entry

        self.default_target = config_.get("default_target", "")
        self.command_history = list(config_.get("command_history", []))
        self.device_cache = dict(config_.get("device_cache", {}))

        self.command_input.blockSignals(True)
        # Store current text in case the user was in the middle of typing
        current_typing = self.command_input.currentText()

        self.command_input.clear()
        self.command_input.addItems(self.command_history)

        # Only restore the text if the user was actually typing something
        # that ISN'T already in the history list (or if the input is empty)
        if not self.command_input.lineEdit().hasFocus():
            self.command_input.setEditText("")
        else:
            self.command_input.setEditText(current_typing)

        self.command_input.blockSignals(False)

        # Update the UI selector without triggering the change signal
        self.default_target_combo.blockSignals(True)
        self.default_target_combo.clear()
        display_name = self._get_device_display_name(self.default_target)
        self.default_target_combo.addItem(display_name, self.default_target)
        self.default_target_combo.blockSignals(False)

        display_name = self.name.upper() if self.name else "UNNAMED WATCH"
        self.name_label.setText(display_name)

        if not self.name_edit.hasFocus():
            self.name_edit.setText(self.name or "")

        self.entries = []
        for e in raw_entries:
            if e.get("type") == "section":
                self.entries.append(SectionEntry(label=e["label"], collapsed=e.get("collapsed", False)))
            elif e.get("type") == "group_start":
                self.entries.append(GroupStartEntry(key=e["key"], label=e.get("label", "Group")))
            elif e.get("type") == "group_end":
                self.entries.append(GroupEndEntry(key=e["key"]))
            elif e.get("type") == "button":
                self.entries.append(
                    ButtonEntry(
                        key=e["key"],
                        label=e["label"],
                        command_payload=e.get("command_payload", ""),
                        target_device=e.get("target_device", ""),
                    )
                )
            elif e.get("type") in CONTROL_ENTRY_TYPES:
                control_entry = CONTROL_ENTRY_TYPES[e["type"]].from_dict(e)
                old_control = existing_controls.get((control_entry.type, control_entry.key))
                if old_control is not None:
                    control_entry.runtime = old_control.runtime
                    # A new module to read back from: the old one's last value is not its value
                    if old_control.readback != control_entry.readback:
                        control_entry.runtime.readback_seq = dtypes.SEQ_NONE
                        control_entry.runtime.readback_text = None
                control_entry.readback_module = self.gui_context.id_registry.resolve_module(control_entry.readback)
                self.entries.append(control_entry)
            else:
                row_key = e.get("key")
                mods = self.gui_context.id_registry.resolve_modules(e.get("modules", []))
                row_entry = RowEntry(
                    key=row_key, label=e["label"], modules=mods, is_expanded=e.get("is_expanded", False)
                )

                try:
                    old_row = existing_by_key[row_key]
                    row_entry.last_painted_seq = old_row.last_painted_seq
                    row_entry.last_painted_msg = old_row.last_painted_msg
                    row_entry.last_change_time = old_row.last_change_time
                except KeyError:
                    pass
                self.entries.append(row_entry)

        self.rebuild_ui()

    # --- Prompts ---

    def _config_dict(self) -> dict:
        return {
            "name": self.name,
            "tab_name": self.tab_name,
            "id": self.watch_id,
            "default_target": self.default_target,
            "command_history": self.command_history,
            "device_cache": self.device_cache,
            "entries": [e.to_dict() for e in self.entries],
        }

    def save_config(self):
        print(f"command_history: {self.command_history}")
        self.node.send_config(self._config_dict())

    def _save_control_value(self, entry: "ControlEntry"):
        """Saves a control's last value (or its slider/number mode) without the rebuild that
        follows a save: update_config_schema skips the echo of exactly this config."""
        config = self._config_dict()
        self._quiet_echo = config
        self.node.send_config(config)

    def _send_control_value(self, entry: "ControlEntry", value) -> bool:
        """Sends a control's command with `value` in it; False when nothing was sent."""
        target = entry.target_device or self.default_target
        if not target:
            self._show_send_problem(f"Not sent: '{entry.label}' has no target device (set one in Edit)")
            return False
        decimals = entry.decimals() if isinstance(entry, SliderEntry) else 0
        try:
            command = render_command(entry.command_payload, value, decimals)
        except CommandTemplateError as e:
            self._show_send_problem(f"Not sent: bad command template for '{entry.label}': {e}")
            return False
        self._send_command_to_target(command, target)
        return True

    def _build_control(self, entry: "ControlEntry", show_label: bool = False) -> QWidget:
        send, save = self._send_control_value, self._save_control_value
        if isinstance(entry, SliderEntry):
            control = SliderControl(entry, send, save)
        elif isinstance(entry, ToggleEntry):
            control = ToggleControl(entry, send, save, show_label=show_label)
        else:
            control = ChoiceControl(entry, send, save, show_label=show_label)
        if entry.runtime.readback_text is not None:
            control.on_readback(entry.runtime.readback_text)
        control.setContextMenuPolicy(Qt.CustomContextMenu)
        control.customContextMenuRequested.connect(
            lambda pos, e=entry, w=control: self._show_control_context_menu(pos, e, w)
        )
        entry.control = control
        return control

    def _build_control_edit_card(self, entry: "ControlEntry") -> QWidget:
        content = QWidget()
        content.setObjectName("CommandCard")
        content.setStyleSheet(
            "QWidget#CommandCard { background-color: #2b2b2b; border: 1px solid #3d3d3d; border-radius: 4px; }"
        )
        card = QVBoxLayout(content)
        card.setContentsMargins(8, 4, 8, 4)
        card.setSpacing(4)

        first = QHBoxLayout()
        first.setSpacing(8)
        device_combo = RequestComboBox()
        device_combo.aboutToShowPopup.connect(self._trigger_device_fetch)
        if entry.target_device:
            device_combo.addItem(self._get_device_display_name(entry.target_device), entry.target_device)
        else:
            device_combo.addItem("None", "")
        device_combo.currentIndexChanged.connect(
            lambda idx, e=entry, cb=device_combo: self._handle_button_target_change(cb, e)
        )
        payload_input = QLineEdit(entry.command_payload)
        payload_input.setPlaceholderText("Command, e.g. set pwm {value} or {value:.2f}")
        payload_input.setToolTip(
            "{value} is replaced by the picked value; {value:.2f}, {value:#x} and other Python format specs work.\n"
            "Without {value} the value is sent after the command; an empty command sends the value alone."
        )
        payload_input.setStyleSheet(
            "QLineEdit { font-family: 'Consolas', 'Monaco', monospace; background-color: #1e1e1e; color: #9cdcfe;"
            " border: 1px solid #333; padding: 2px 5px; }"
        )
        payload_input.textEdited.connect(lambda text, e=entry: setattr(e, "command_payload", text))
        readback = ModuleDropLineEdit(entry.readback)
        readback.setPlaceholderText("readback: device.module")
        readback.setToolTip(
            "The module whose latest value the device reports; the control follows it when idle.\n"
            "Drop a module from the telemetry table or a watch row here."
        )
        readback.textChanged.connect(lambda text, e=entry: setattr(e, "readback", text.strip()))
        first.addWidget(QLabel("🎯"))
        first.addWidget(device_combo)
        first.addWidget(QLabel("⌨"))
        first.addWidget(payload_input, 2)
        first.addWidget(QLabel("↩"))
        first.addWidget(readback, 1)
        card.addLayout(first)

        second = QHBoxLayout()
        second.setSpacing(6)
        if isinstance(entry, SliderEntry):
            for title, attr, allow_none in (
                ("min", "min_value", False),
                ("max", "max_value", False),
                ("step", "step", False),
                ("default", "default", True),
            ):
                second.addWidget(QLabel(title))
                second.addWidget(self._number_edit(entry, attr, allow_none))
            second.addWidget(QLabel("unit"))
            unit = QLineEdit(entry.unit)
            unit.setFixedWidth(50)
            unit.textEdited.connect(lambda text, e=entry: setattr(e, "unit", text.strip()))
            second.addWidget(unit)
            for title, attr, tip in (
                ("live", "live", "Send while dragging (at most every 100 ms), not only on release"),
                ("log", "log_scale", "Logarithmic scale (needs min > 0)"),
                ("number only", "number_only", "A number box with a Send button, no slider"),
            ):
                box = QCheckBox(title)
                box.setToolTip(tip)
                box.setChecked(getattr(entry, attr))
                box.toggled.connect(lambda checked, e=entry, a=attr: setattr(e, a, checked))
                second.addWidget(box)
        elif isinstance(entry, ToggleEntry):
            for title, attr in (("on", "on_value"), ("off", "off_value")):
                second.addWidget(QLabel(title))
                edit = QLineEdit(getattr(entry, attr))
                edit.setFixedWidth(90)
                edit.setToolTip("Put into the command as {value}")
                edit.textEdited.connect(lambda text, e=entry, a=attr: setattr(e, a, text))
                second.addWidget(edit)
        else:
            second.addWidget(QLabel("options"))
            options = QLineEdit(format_choice_options(entry.options))
            options.setPlaceholderText("Idle=0, Run=1, Boost=2")
            options.setToolTip("label=value pairs, comma separated; a bare word is its own value")
            options.textEdited.connect(lambda text, e=entry: setattr(e, "options", parse_choice_options(text)))
            second.addWidget(options, 1)
        second.addStretch()
        card.addLayout(second)
        return content

    @staticmethod
    def _number_edit(entry: "SliderEntry", attr: str, allow_none: bool) -> QLineEdit:
        current = getattr(entry, attr)
        edit = QLineEdit("" if current is None else str(current))
        edit.setFixedWidth(60)
        if allow_none:
            edit.setPlaceholderText("none")

        def _on_edited(text: str, e=entry, a=attr):
            text = text.strip()
            if not text and allow_none:
                setattr(e, a, None)
                edit.setStyleSheet("")
                return
            try:
                number = int(text)
            except ValueError:
                try:
                    number = float(text)
                except ValueError:
                    edit.setStyleSheet("QLineEdit { border: 1px solid #ff5555; }")
                    return
            setattr(e, a, number)
            edit.setStyleSheet("")

        edit.textEdited.connect(_on_edited)
        return edit

    def _show_control_context_menu(self, pos, entry: "ControlEntry", widget: QWidget):
        menu = QMenu(self)
        title = menu.addAction(f"{entry.label}")
        title.setEnabled(False)
        menu.addSeparator()
        control = entry.control
        if isinstance(entry, SliderEntry) and isinstance(control, SliderControl):
            send_now = menu.addAction(f"Send {control.value_label.text() or entry.runtime.display_value}")
            send_now.triggered.connect(lambda: control.send_value(entry.runtime.display_value))
            if entry.default is not None:
                reset = menu.addAction(f"Reset to default ({entry.default})")
                reset.triggered.connect(lambda: control.send_value(entry.default))
            if not entry.number_only:
                switch = menu.addAction("Number box" if entry.mode == "slider" else "Slider")
                switch.triggered.connect(control.toggle_mode)
        elif isinstance(entry, ToggleEntry) and isinstance(control, ToggleControl):
            resend = menu.addAction("Send again")
            resend.triggered.connect(lambda: control.send_state(control.isChecked()))
        elif isinstance(entry, ChoiceEntry) and isinstance(control, ChoiceControl):
            if entry.runtime.display_value is not None:
                resend = menu.addAction("Send again")
                resend.triggered.connect(lambda: control.send_choice(entry.runtime.display_value))
        if entry.readback:
            menu.addSeparator()
            shown = entry.runtime.readback_text.strip() if entry.runtime.readback_text else "nothing yet"
            reported = menu.addAction(f"Device reports: {shown}")
            reported.setEnabled(False)
            graph = menu.addAction(f"View Graph ({entry.readback})")
            graph.triggered.connect(
                lambda: (
                    entry.readback_module is not None
                    and self.gui_context.create_widget(
                        WidgetName.TELEMETRY_PLOTTER,
                        f"Graph: {entry.label} ({entry.readback})",
                        as_window=True,
                        params={"modules": [entry.readback_module]},
                    )
                )
            )
        menu.exec_(widget.mapToGlobal(pos))

    def _handle_default_target_change(self, index):
        # Get the ID (userData) instead of the text
        self.default_target = self.default_target_combo.currentData() or ""
        self.save_config()

    def prompt_add_row(self):
        # We don't even need a dialog anymore if we don't want to!
        # Just add a generic row and let the user type the name in the QLineEdit.
        self.entries.append(RowEntry(label="New Metric"))
        self.save_config()

    def prompt_add_section(self):
        self.entries.append(SectionEntry(label="NEW SECTION"))
        self.save_config()

    def _clock(self):
        registry = self.gui_context.registry
        return registry.playback_clock if registry is not None else None

    def apply_updates(self, force: bool = False):
        now = perf_counter()
        if not force and now - self.prev_apply < 0.1:
            return
        self.prev_apply = now

        tracker = self.gui_context.registry.module_value_tracker
        if not tracker:
            return

        theme = self.gui_context.theme
        fade_duration = theme.fade_duration

        # While the global playback clock is scrubbing REPLAY, show the latest-per-module
        # message as of the playhead instead of the tracker's "latest ever" snapshot. Like
        # TelemetryTable, this widget has no manual browse/detach state of its own - it always
        # follows the clock while in REPLAY.
        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            # Cheap read of whatever Registry._tick_replay_snapshot last computed on a
            # background thread - never computes on this (UI) thread.
            snapshot_ctx = tracker.get_replay_snapshot()
        else:
            snapshot_ctx = tracker.get_snapshot()

        with snapshot_ctx as snap:
            sequences = memoryview(snap.bundle().sequence_ids)
            # A module registered since the tracker's last tick has an id past the snapshot;
            # it reads as no message yet until the next tick grows the snapshot.
            module_count = snap.bundle().count
            try:
                for entry in self.entries:
                    if isinstance(entry, ControlEntry):
                        self._update_control(entry, snap, sequences, module_count, now)
                        continue
                    if not isinstance(entry, RowEntry) or not entry.value_label:
                        continue

                    label = entry.value_label

                    if len(entry.sub_seqs) != len(entry.modules):
                        entry.sub_seqs = [dtypes.SEQ_NONE] * len(entry.modules)
                        entry.sub_change_times = [0.0] * len(entry.modules)

                        # 1. Update Sub-Labels and track flashes independently if expanded
                    if entry.is_expanded and entry.sub_labels and len(entry.sub_labels) == len(entry.modules):
                        for idx, m in enumerate(entry.modules):
                            current_sub_seq = sequences[m.id] if m.id < module_count else dtypes.SEQ_NONE
                            sub_label = entry.sub_labels[idx]

                            # `!=` (not `>`) so a playback-clock scrub backward - which can
                            # drop current_sub_seq below what was previously painted, including
                            # back to 0 for "no message yet at this ts" - still repaints instead
                            # of leaving a stale forward-in-time value on screen.
                            if current_sub_seq != entry.sub_seqs[idx]:
                                entry.sub_seqs[idx] = current_sub_seq
                                mod_msg = snap.get_message(m.id)
                                sub_label.setText(mod_msg if mod_msg else "---")
                                entry.sub_change_times[idx] = now

                            was_sub_flashing = sub_label.is_flashing
                            sub_label.is_flashing = (now - entry.sub_change_times[idx]) < fade_duration
                            if sub_label.is_flashing or was_sub_flashing != sub_label.is_flashing:
                                sub_label.update()

                    # 2. Main combined row calculation: recomputed fresh from scratch each tick
                    # (rather than only ratcheting best_seq upward) so a clock scrub can move the
                    # winning module - and its displayed value - backward as well as forward.
                    best_seq = dtypes.SEQ_NONE
                    winner_id = None
                    for m in entry.modules:
                        current_seq = sequences[m.id] if m.id < module_count else dtypes.SEQ_NONE
                        if current_seq > best_seq:
                            best_seq = current_seq
                            winner_id = m.id

                    if best_seq != entry.last_painted_seq:
                        new_msg = snap.get_message(winner_id) if winner_id is not None else ""
                        entry.last_painted_seq = best_seq
                        entry.last_painted_msg = new_msg
                        entry.value_label.setText(new_msg if new_msg else "---")
                        entry.last_change_time = now

                    was_flashing = label.is_flashing
                    label.is_flashing = (now - entry.last_change_time) < fade_duration

                    if label.is_flashing or was_flashing != label.is_flashing:
                        label.update()
            finally:
                sequences.release()

    @staticmethod
    def _update_control(entry: "ControlEntry", snap, sequences, module_count: int, now: float):
        """Hands a control its readback module's latest message when it changes, and lets it
        follow that value once the user has left it alone."""
        control = entry.control
        if control is None or not isValid(control):
            return
        module = entry.readback_module
        if module is not None:
            seq = sequences[module.id] if module.id < module_count else dtypes.SEQ_NONE
            if seq != entry.runtime.readback_seq:
                entry.runtime.readback_seq = seq
                control.on_readback(snap.get_message(module.id) if seq != dtypes.SEQ_NONE else None)
        control.follow(now)

    @classmethod
    def new_watch(cls, name, parent: dict = None):
        parent = parent or {}
        id_ = generate_id("watch", list(parent.keys()))
        conf = {
            "id": id_,
            "name": name,
        }
        return id_, conf

    def prompt_delete_watch(self):
        """Confirm and delete the entire watch node."""
        watch_name = self.name or "this watch"
        reply = MessageBox.question(
            self,
            "Delete Watch?",
            f"Are you sure you want to permanently delete '{watch_name}'?\nThis cannot be undone.",
        )

        if reply == MessageBox.Btn.Yes:
            self.node.delete()

    def remove_module_from_row(self, row_index, mod_index):
        """Removes a specific sub-module from a RowEntry."""
        entry = self.entries[row_index]
        if isinstance(entry, RowEntry):
            entry.modules.pop(mod_index)
            self.save_config()
            self.rebuild_ui()

    def execute_button_command(self, entry: ButtonEntry):
        # RESOLUTION HIERARCHY:
        # 1. Button specific target
        # 2. Watch default target
        target = entry.target_device or self.default_target

        if not target or not entry.command_payload:
            self.print(f"Skipping command: No target resolved for '{entry.label}'")
            return

        self.print(f"Sending command to {target}: {entry.command_payload}")
        self._send_command_to_target(entry.command_payload, target)

    def prompt_add_button(self):
        self.entries.append(ButtonEntry(label="New Command"))
        self.save_config()

    def prompt_add_slider(self):
        self.entries.append(SliderEntry(label="New Slider"))
        self.save_config()

    def prompt_add_toggle(self):
        self.entries.append(ToggleEntry(label="New Toggle"))
        self.save_config()

    def prompt_add_choice(self):
        self.entries.append(
            ChoiceEntry(label="New Choice", options=[{"label": "Off", "value": "0"}, {"label": "On", "value": "1"}])
        )
        self.save_config()

    def prompt_add_button_group(self):
        """Injects a group start and end pair."""
        self.entries.append(GroupStartEntry())
        # Optionally pre-fill it with a blank button so they see how it works
        self.entries.append(ButtonEntry(label="Cmd 1"))
        self.entries.append(GroupEndEntry())

        self.save_config()

    def _handle_generic_command(self):
        cmd = self.command_input.currentText().strip()
        if not cmd:
            return

        target = self.default_target
        if not target:
            self.print("Cannot send command: No Default Target set.")
            return

        self._send_command_to_target(cmd, target)

        # Update history list
        if cmd in self.command_history:
            self.command_history.remove(cmd)

        # Newest item at the top (index 0)
        self.command_history.insert(0, cmd)
        self.command_history = self.command_history[:20]

        # Refresh the UI items immediately
        self.command_input.blockSignals(True)
        self.command_input.clear()
        self.command_input.addItems(self.command_history)
        self.command_input.setEditText("")  # Ready for next command
        self.command_input.clearFocus()  # Optional: helps visually confirm 'sent'
        self.command_input.blockSignals(False)

        self.save_config()

    def _trigger_device_fetch(self, combo: RequestComboBox):
        self.print(f"Fetch triggered by widget: {combo}")

        # Optional: Clear the temporary 'ID: xxx' item to show progress
        combo.blockSignals(True)
        combo.setPlaceholderText("Fetching...")
        combo.blockSignals(False)

        self.signal_devices_updated.connect(
            lambda devices: self._update_single_combo(combo, devices), Qt.ConnectionType.SingleShotConnection
        )

        results = self.gui_context.registry.get_reference_values("/sources")
        self._handle_backend_response(results)

    def _handle_backend_response(self, new_devices: List[tuple]):
        """
        new_devices: List of (id, human_readable) tuples
        """
        self.print(f"Backend returned {len(new_devices)} devices. Updating cache...")

        # Update the local cache only. Saving here would echo the config back and
        # apply_config/rebuild_ui would reset the combo whose popup is opening to a
        # single item; the cache is persisted with the next real save.
        for dev_id, dev_name in new_devices:
            self.device_cache[dev_id] = dev_name

        # Notify all waiting single-shot listeners
        self.signal_devices_updated.emit(new_devices)

    def _update_single_combo(self, combo: QComboBox, device_data: List[tuple]):
        """
        device_data: List of (id, human_readable) tuples
        """
        try:
            if not combo or combo.parent() is None:
                return

            combo.blockSignals(True)

            # 1. Store the CURRENT ID (not text) so we can restore it
            # .currentData() retrieves what we previously stored in Qt.UserRole
            previous_id = combo.currentData()

            combo.clear()

            # 2. Add the "None" option
            # Text: "None", Data: "" (empty string or None)
            combo.addItem("None", "")

            # 3. Populate with backend data
            for dev_id, dev_name in device_data:
                combo.addItem(dev_name, dev_id)

            combo.setPlaceholderText("")

            # 4. Restore selection by ID
            idx = combo.findData(previous_id)
            if idx >= 0:
                combo.setCurrentIndex(idx)
            else:
                # If the ID no longer exists, default to "None"
                combo.setCurrentIndex(0)

            combo.blockSignals(False)
        except RuntimeError:
            pass

    def _handle_button_target_change(self, combo: QComboBox, entry: ButtonEntry):
        """Saves the machine-readable ID from a button's dropdown."""
        # currentData() grabs the 'id' string stored in UserRole
        entry.target_device = combo.currentData() or ""
        self.save_config()

    def _get_device_display_name(self, device_id: str) -> str:
        """Returns human readable name from cache, or fallback if unknown."""
        if not device_id or device_id == "None":
            return "None"
        name = self.device_cache.get(device_id)
        if name is None:
            name = self._lookup_live_source_name(device_id)
            if name is not None:
                self.device_cache[device_id] = name
        return name if name is not None else f"ID: {device_id}"

    def _lookup_live_source_name(self, device_id: str) -> str | None:
        """Name of a currently registered source, or None if it is not loaded."""
        try:
            source = self.gui_context.registry.sources.sources.get(device_id)
        except AttributeError:
            return None
        return getattr(source, "name", None) if source is not None else None

    def _send_command_to_target(self, command, target):
        val_with_newline = f"{command}\n"
        try:
            tasks = self.gui_context.registry.system_ctx.tasks
            devices = self.gui_context.registry.sources
            future = tasks.run_task(devices.send_data, target, val_with_newline)
        except Exception as e:
            self._on_send_failed(target, str(e))
            return
        # The send runs on a worker thread; a failure comes back to the GUI thread as a signal
        future.add_done_callback(
            lambda f, t=target: f.exception() is not None and self.signal_send_failed.emit(t, str(f.exception()))
        )

    def _on_send_failed(self, target: str, message: str):
        """Shows a failed send where it was clicked: the watch button or the command input."""
        name = self._get_device_display_name(target)
        self._show_send_problem(f"Send to '{name}' failed: {message}")

    def _show_send_problem(self, text: str):
        self.print(text)
        QToolTip.showText(QCursor.pos(), text, self)

    def _show_row_context_menu(self, pos, entry: RowEntry, widget: QLabel):
        rect = self._calculate_entry_row_rect(entry)
        if rect:
            self.container.highlight_rect = rect
            self.container.update()

        menu = QMenu(self)
        menu.setToolTipsVisible(True)

        # Header
        title = menu.addAction(f"Row: {entry.label}")
        title.setEnabled(False)
        font = title.font()
        font.setBold(True)
        title.setFont(font)
        menu.addSeparator()

        # Action: Copy Value
        copy_val = QAction("Copy Value", self)
        copy_val.triggered.connect(lambda: QApplication.clipboard().setText(widget.text()))
        menu.addAction(copy_val)

        # Action: Copy Name and Value
        copy_name_val = QAction("Copy Name and Value", self)
        copy_name_val.triggered.connect(lambda: QApplication.clipboard().setText(f"{entry.label}: {widget.text()}"))
        menu.addAction(copy_name_val)

        # Module-specific actions (if the row has modules assigned)
        if entry.modules:
            menu.addSeparator()

            # Logic: If 1 module, show direct actions.
            # If multiple, the actions apply to the "Group".
            mod_count = len(entry.modules)
            suffix = f" ({mod_count} Modules)" if mod_count > 1 else ""

            actions = [
                (f"View Logs{suffix}", "view_logs"),
                (f"View Logs (Table){suffix}", "view_logs_table"),
                (f"View Graph{suffix}", "view_graph"),
                (None, None),
                ("Copy Module Name(s)", "copy_names"),
            ]

            for label, action_id in actions:
                if label is None:
                    menu.addSeparator()
                    continue

                action = QAction(label, self)
                action.triggered.connect(lambda checked=False, aid=action_id: self._handle_row_action(aid, entry))
                menu.addAction(action)

        # Execute menu (supports right-click -> drag -> release)
        try:
            menu.exec_(widget.mapToGlobal(pos))
        finally:
            self.container.highlight_rect = None
            self.container.update()

    def _handle_row_action(self, action_id: str, entry: RowEntry):
        """Dispatches actions for the modules assigned to a RowEntry."""
        if not entry.modules:
            return

        match action_id:
            case "view_logs" | "view_logs_table":
                title = f"Logs: {entry.label}"

                # Build an explicit filter dictionary for the sidebar
                module_filters = {}
                reg = self.gui_context.id_registry

                # 1. Explicitly disable EVERY known module to override default inheritance
                for i in range(reg.module_count()):
                    mod = reg.module_from_int(i)
                    if mod:
                        module_filters[mod.name_with_device()] = {"enabled": False, "level": "ALL"}

                # 2. Re-enable ONLY the specific modules assigned to this row
                for mod in entry.modules:
                    module_filters[mod.name_with_device()] = {"enabled": True, "level": "ALL"}

                widget_cls = WidgetName.LOG_TABLE_VIEWER if action_id == "view_logs_table" else WidgetName.LOG_VIEWER

                # Open the log viewer (text or table) with surgical filtering enabled
                self.gui_context.create_widget(
                    widget_cls,
                    title,
                    as_window=True,
                    params={
                        "filtered_module": None,  # Remove the single-module hard constraint
                        "filtered_module_children": False,
                        "filter_sidebar": {
                            "enabled": True,
                            "module_filters": module_filters,
                            "show_non_essential": True,
                        },
                    },
                )

            case "view_graph":
                self.gui_context.create_widget(
                    WidgetName.TELEMETRY_PLOTTER,
                    f"Graph: {entry.label} ({entry.first_module_name()})",
                    as_window=True,
                    params={"modules": entry.modules},
                )

            case "copy_names":
                names = ", ".join([m.name for m in entry.modules])
                QApplication.clipboard().setText(names)

    def _calculate_entry_row_rect(self, entry: TelemetryEntry) -> Optional[QRect]:
        """Calculates the absolute container-space QRect enclosing a given entry and its children."""
        try:
            idx = self.entries.index(entry)
        except ValueError:
            return None

        # Map structural list index to layout grid row index (handling expanded child modules)
        visual_row_index = 0
        for i in range(idx):
            visual_row_index += 1
            if (
                not self.edit_mode
                and isinstance(self.entries[i], RowEntry)
                and self.entries[i].is_expanded
                and len(self.entries[i].modules) > 1
            ):
                visual_row_index += len(self.entries[i].modules)

        # Get geometry of the primary label component (Column 1)
        item_lbl = self.layout.itemAtPosition(visual_row_index, 1)
        if not item_lbl or not item_lbl.widget():
            return None

        combined_rect = item_lbl.widget().geometry()

        # If it's an expanded RowEntry with multiple modules, span down to encapsulate the final sub-label row
        if not self.edit_mode and isinstance(entry, RowEntry) and entry.is_expanded and len(entry.modules) > 1:
            last_sub_item = self.layout.itemAtPosition(visual_row_index + len(entry.modules), 2)
            if last_sub_item and last_sub_item.widget():
                combined_rect = combined_rect.united(last_sub_item.widget().geometry())
        else:
            # Otherwise just combine it with the main value widget in Column 2
            item_val = self.layout.itemAtPosition(visual_row_index, 2)
            if item_val and item_val.widget():
                combined_rect = combined_rect.united(item_val.widget().geometry())

        # Stretch the bounding box across the full width of the container layout view
        combined_rect.setX(0)
        combined_rect.setWidth(self.container.width())

        # Return with a tiny 1px padding adjustment for crisp vertical alignment
        return combined_rect.adjusted(0, -1, 0, 1)
