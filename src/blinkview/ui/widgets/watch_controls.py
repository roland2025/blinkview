# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The widgets of a watch's sliders, toggles and choices: they pick a value and hand it to the
watch, which puts it into the entry's command and sends it (ui/widgets/TelemetryWatch.py). See
wiki:plans/watch-controls.md."""

from dataclasses import dataclass
from time import perf_counter
from typing import Callable, Optional

from qtpy.QtCore import QRect, Qt, QTimer, Signal
from qtpy.QtGui import QColor, QPainter, QPen
from qtpy.QtWidgets import (
    QComboBox,
    QDoubleSpinBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QPushButton,
    QSizePolicy,
    QSlider,
    QStyle,
    QStyleOptionSlider,
    QWidget,
)

from blinkview.utils.command_template import (
    SliderScale,
    format_value,
    match_choice,
    parse_number,
    parse_toggle_state,
)

# How long after the user last touched a control a device's reported value moves it: long
# enough that a value sent a moment ago is not undone by the reply to an older one.
FOLLOW_IDLE_S = 1.5
# A live slider sends at most this often while dragging, so a drag cannot flood a UART.
LIVE_SEND_INTERVAL_MS = 100
# A wheel or arrow-key change sends once the keys stop instead of on every step.
KEY_SEND_DELAY_MS = 300
# Shift-drag moves the handle this much slower.
FINE_DRAG_FACTOR = 0.1

_MARKER_COLOR = QColor(85, 170, 255, 170)

_SWITCH_STYLE = "QPushButton { border: none; color: #888; padding: 0 3px; } QPushButton:hover { color: #55aaff; }"
_SEND_STYLE = (
    "QPushButton { background-color: #444; color: #55aaff; border: 1px solid #55aaff; border-radius: 3px;"
    " font-weight: bold; padding: 0 6px; } QPushButton:hover { background-color: #55aaff; color: white; }"
)
_TOGGLE_STYLE = (
    "QPushButton { background-color: #444; color: #ccc; border-radius: 4px; padding: 4px 12px; font-weight: bold; }"
    " QPushButton:checked { background-color: #2e6b3a; color: #fff; }"
    " QPushButton:hover { border: 1px solid #666; }"
)

SendFn = Callable[[object, object], bool]
SaveFn = Callable[[object], None]


@dataclass(slots=True)
class ControlRuntime:
    """A control's state that is not saved but must outlive a rebuild of the watch's widgets: the
    value shown, the device's reported one and when the user last touched it."""

    display_value: object = None
    readback_seq: int = 0
    readback_text: Optional[str] = None
    last_touch: float = 0.0
    # The last value this window sent, to skip a live send of the same value again.
    last_sent: object = None

    def touch(self):
        self.last_touch = perf_counter()

    def idle(self, now: float) -> bool:
        return now - self.last_touch >= FOLLOW_IDLE_S


class ValueSlider(QSlider):
    """A horizontal slider that also marks the device's reported value, moves at a tenth of the
    speed while Shift is held, and takes the mouse wheel only while it has focus (so scrolling
    the watch over it still scrolls the watch)."""

    def __init__(self, parent=None):
        super().__init__(Qt.Orientation.Horizontal, parent)
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)
        self.marker_position: Optional[int] = None
        self._drag_position = 0.0
        self._drag_last_x = 0.0
        self._wheel_remainder = 0

    def set_marker(self, position: Optional[int]):
        if position != self.marker_position:
            self.marker_position = position
            self.update()

    def _style_option(self) -> QStyleOptionSlider:
        option = QStyleOptionSlider()
        self.initStyleOption(option)
        return option

    def _span(self) -> tuple[int, int]:
        """The x of the handle's centre at the minimum and the width it travels."""
        option = self._style_option()
        groove = self.style().subControlRect(
            QStyle.ComplexControl.CC_Slider, option, QStyle.SubControl.SC_SliderGroove, self
        )
        handle = self.style().subControlRect(
            QStyle.ComplexControl.CC_Slider, option, QStyle.SubControl.SC_SliderHandle, self
        )
        return groove.x() + handle.width() // 2, max(1, groove.width() - handle.width())

    def _position_at(self, x: float) -> float:
        start, span = self._span()
        fraction = min(max((x - start) / span, 0.0), 1.0)
        return self.minimum() + fraction * (self.maximum() - self.minimum())

    def paintEvent(self, event):
        super().paintEvent(event)
        if self.marker_position is None:
            return
        start, span = self._span()
        x = start + QStyle.sliderPositionFromValue(self.minimum(), self.maximum(), self.marker_position, span)
        painter = QPainter(self)
        try:
            painter.setPen(QPen(_MARKER_COLOR, 2))
            painter.drawLine(x, 1, x, self.height() - 2)
            painter.fillRect(QRect(x - 3, 0, 7, 3), _MARKER_COLOR)
        finally:
            painter.end()

    def mousePressEvent(self, event):
        if event.button() != Qt.MouseButton.LeftButton:
            super().mousePressEvent(event)
            return
        x = event.position().x()
        option = self._style_option()
        on_handle = (
            self.style().hitTestComplexControl(
                QStyle.ComplexControl.CC_Slider, option, event.position().toPoint(), self
            )
            == QStyle.SubControl.SC_SliderHandle
        )
        # A click beside the handle jumps it there, then drags from there.
        self._drag_position = float(self.sliderPosition()) if on_handle else self._position_at(x)
        self._drag_last_x = x
        self.setFocus(Qt.FocusReason.MouseFocusReason)
        self.setSliderDown(True)
        self.setSliderPosition(int(round(self._drag_position)))
        event.accept()

    def mouseMoveEvent(self, event):
        if not self.isSliderDown():
            super().mouseMoveEvent(event)
            return
        x = event.position().x()
        _start, span = self._span()
        factor = FINE_DRAG_FACTOR if event.modifiers() & Qt.KeyboardModifier.ShiftModifier else 1.0
        self._drag_position += (x - self._drag_last_x) * factor * (self.maximum() - self.minimum()) / span
        self._drag_position = min(max(self._drag_position, float(self.minimum())), float(self.maximum()))
        self._drag_last_x = x
        self.setSliderPosition(int(round(self._drag_position)))
        event.accept()

    def mouseReleaseEvent(self, event):
        if event.button() == Qt.MouseButton.LeftButton and self.isSliderDown():
            self.setSliderDown(False)
            event.accept()
            return
        super().mouseReleaseEvent(event)

    def wheelEvent(self, event):
        if not self.hasFocus():
            event.ignore()
            return
        # One step per notch; a touchpad's small deltas add up to one.
        self._wheel_remainder += event.angleDelta().y()
        notches = int(self._wheel_remainder / 120)
        if notches:
            self._wheel_remainder -= notches * 120
            action = (
                QSlider.SliderAction.SliderSingleStepAdd if notches > 0 else QSlider.SliderAction.SliderSingleStepSub
            )
            for _ in range(abs(notches)):
                self.triggerAction(action)
        event.accept()


class ModuleDropLineEdit(QLineEdit):
    """A text field a module dragged from the telemetry table or a watch row replaces, instead of
    being inserted at the cursor."""

    def dropEvent(self, event):
        text = event.mimeData().text().strip()
        if not text:
            event.ignore()
            return
        self.setText(text.splitlines()[0].strip())
        event.acceptProposedAction()


class EnterSpinBox(QDoubleSpinBox):
    """A number box that tells when Enter is pressed: that sends, not losing focus or an arrow."""

    returnPressed = Signal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setKeyboardTracking(False)
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)

    def keyPressEvent(self, event):
        super().keyPressEvent(event)
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            self.returnPressed.emit()

    def wheelEvent(self, event):
        # Same as the slider: no stealing the watch's scrolling.
        if not self.hasFocus():
            event.ignore()
            return
        super().wheelEvent(event)


class SliderControl(QWidget):
    """A slider entry's row: the slider, its value and unit, and the ⇄ switch to a number box
    (or only the number box, for `number_only`)."""

    def __init__(self, entry, send: SendFn, save: SaveFn, parent=None):
        super().__init__(parent)
        self.entry = entry
        self.runtime: ControlRuntime = entry.runtime
        self._send = send
        self._save = save
        self.scale = SliderScale(entry.min_value, entry.max_value, entry.step, entry.log_scale)

        if self.runtime.display_value is None:
            start = entry.value if entry.value is not None else entry.default
            self.runtime.display_value = self.scale.snap(start if start is not None else self.scale.min_value)
        else:
            self.runtime.display_value = self.scale.snap(self.runtime.display_value)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(6)

        self.slider = ValueSlider()
        self.slider.setRange(0, self.scale.positions)
        self.slider.setSingleStep(1)
        self.slider.setPageStep(max(1, self.scale.positions // 10))
        self.slider.setToolTip("Drag, or click and use the wheel / arrow keys. Shift-drag for fine steps.")
        self.slider.valueChanged.connect(self._on_slider_changed)
        self.slider.sliderReleased.connect(self._on_slider_released)

        self.value_label = QLabel()
        self.value_label.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        widest = max(
            (format_value(v, self.scale.decimals) for v in (self.scale.min_value, self.scale.max_value)), key=len
        )
        self.value_label.setMinimumWidth(self.value_label.fontMetrics().horizontalAdvance(widest + "0"))

        self.spin = EnterSpinBox()
        self.spin.setDecimals(self.scale.decimals)
        self.spin.setRange(self.scale.min_value, self.scale.max_value)
        self.spin.setSingleStep(self.scale.step)
        self.spin.setMinimumWidth(90)
        self.spin.setMaximumWidth(180)
        self.spin.returnPressed.connect(self._send_spin_value)
        self.spin.valueChanged.connect(lambda _v: self.runtime.touch())

        self.send_button = QPushButton("➔")
        self.send_button.setToolTip("Send this value")
        self.send_button.setStyleSheet(_SEND_STYLE)
        self.send_button.clicked.connect(self._send_spin_value)

        self.unit_label = QLabel(entry.unit)
        self.unit_label.setVisible(bool(entry.unit))

        self.switch_button = QPushButton("⇄")
        self.switch_button.setFixedWidth(22)
        self.switch_button.setStyleSheet(_SWITCH_STYLE)
        self.switch_button.setToolTip("Switch between slider and number box")
        self.switch_button.clicked.connect(self.toggle_mode)
        self.switch_button.setVisible(not entry.number_only)

        # The slider takes the row's width; in number mode (slider hidden) the stretch does, so
        # the ⇄ switch stays at the right edge.
        layout.addWidget(self.slider, 1)
        for widget in (self.value_label, self.spin, self.unit_label, self.send_button):
            layout.addWidget(widget)
        layout.addStretch(0)
        layout.addWidget(self.switch_button)

        # A live drag sends the newest value at most every LIVE_SEND_INTERVAL_MS.
        self._live_timer = QTimer(self)
        self._live_timer.setSingleShot(True)
        self._live_timer.timeout.connect(self._on_live_timer)
        self._live_pending = False
        self._unsaved = False
        # A wheel / arrow change sends once they stop.
        self._key_timer = QTimer(self)
        self._key_timer.setSingleShot(True)
        self._key_timer.setInterval(KEY_SEND_DELAY_MS)
        self._key_timer.timeout.connect(self._send_display_value)

        self._apply_mode()
        self.show_value(self.runtime.display_value)

    # --- Showing ---

    @property
    def number_mode(self) -> bool:
        return self.entry.number_only or self.entry.mode == "number"

    def _apply_mode(self):
        number = self.number_mode
        self.slider.setVisible(not number)
        self.value_label.setVisible(not number)
        self.spin.setVisible(number)
        self.send_button.setVisible(number)

    def show_value(self, number):
        """Moves the slider and the number box to `number` without sending it."""
        number = self.scale.snap(number)
        self.runtime.display_value = number
        for widget in (self.slider, self.spin):
            widget.blockSignals(True)
        try:
            self.slider.setValue(self.scale.to_position(number))
            self.spin.setValue(number)
        finally:
            for widget in (self.slider, self.spin):
                widget.blockSignals(False)
        self.value_label.setText(format_value(number, self.scale.decimals))

    def toggle_mode(self):
        self.entry.mode = "slider" if self.entry.mode == "number" else "number"
        self._apply_mode()
        self.show_value(self.runtime.display_value)
        self._save(self.entry)

    # --- Sending ---

    def send_value(self, number, save: bool = True) -> bool:
        number = self.scale.snap(number)
        self.show_value(number)
        if not self._send(self.entry, number):
            return False
        self.runtime.last_sent = number
        self.entry.value = number
        # A live drag saves once, on release, whether or not that release sends anything more.
        self._unsaved = not save
        if save:
            self._save(self.entry)
        return True

    def _send_display_value(self):
        if self.runtime.display_value != self.runtime.last_sent:
            self.send_value(self.runtime.display_value)

    def _send_spin_value(self):
        self.runtime.touch()
        self.send_value(self.spin.value())

    def _on_slider_changed(self, position: int):
        self.runtime.touch()
        number = self.scale.to_value(position)
        self.runtime.display_value = number
        self.value_label.setText(format_value(number, self.scale.decimals))
        if not self.slider.isSliderDown():
            # Wheel, arrow keys, Page Up/Down: send when they stop
            self._key_timer.start()
            return
        if not self.entry.live:
            return
        if self._live_timer.isActive():
            self._live_pending = True
            return
        # The value is saved once, on release, not on every live send.
        if number != self.runtime.last_sent:
            self.send_value(number, save=False)
        self._live_timer.start(LIVE_SEND_INTERVAL_MS)

    def _on_live_timer(self):
        if not self._live_pending or not self.slider.isSliderDown():
            return
        self._live_pending = False
        if self.runtime.display_value != self.runtime.last_sent:
            self.send_value(self.runtime.display_value, save=False)
        self._live_timer.start(LIVE_SEND_INTERVAL_MS)

    def _on_slider_released(self):
        self.runtime.touch()
        self._live_timer.stop()
        self._live_pending = False
        if self.runtime.display_value != self.runtime.last_sent:
            self.send_value(self.runtime.display_value)
        elif self._unsaved:
            self._unsaved = False
            self._save(self.entry)

    # --- The device's reported value ---

    def on_readback(self, text: Optional[str]):
        self.runtime.readback_text = text
        number = parse_number(text) if text is not None else None
        if number is None:
            self.slider.set_marker(None)
            return
        clamped = min(max(number, self.scale.min_value), self.scale.max_value)
        self.slider.set_marker(self.scale.to_position(clamped))

    def follow(self, now: float):
        """Moves the handle to the device's value once the user has left the control alone."""
        if self.runtime.readback_text is None or not self.runtime.idle(now):
            return
        if self.slider.isSliderDown() or self.spin.hasFocus() or self._key_timer.isActive():
            return
        number = parse_number(self.runtime.readback_text)
        if number is None:
            return
        snapped = self.scale.snap(number)
        if snapped != self.runtime.display_value:
            self.show_value(snapped)


class ToggleControl(QPushButton):
    """A toggle entry: a checkable button that sends the entry's on or off value."""

    def __init__(self, entry, send: SendFn, save: SaveFn, show_label: bool = False, parent=None):
        super().__init__(parent)
        self.entry = entry
        self.runtime: ControlRuntime = entry.runtime
        self._send = send
        self._save = save
        self._show_label = show_label
        self.setCheckable(True)
        self.setStyleSheet(_TOGGLE_STYLE)
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self.setSizePolicy(QSizePolicy.Policy.Maximum, QSizePolicy.Policy.Fixed)

        if self.runtime.display_value is None:
            self.runtime.display_value = bool(entry.value)
        self.show_state(self.runtime.display_value)
        # clicked, not toggled: only the user's click sends
        self.clicked.connect(self._on_clicked)

    def show_state(self, on: bool):
        self.runtime.display_value = bool(on)
        self.blockSignals(True)
        try:
            self.setChecked(bool(on))
        finally:
            self.blockSignals(False)
        state = "ON" if on else "OFF"
        self.setText(f"{self.entry.label}: {state}" if self._show_label else state)

    def send_state(self, on: bool) -> bool:
        self.runtime.touch()
        value = self.entry.on_value if on else self.entry.off_value
        if not self._send(self.entry, value):
            self.show_state(self.runtime.display_value)
            return False
        self.runtime.last_sent = bool(on)
        self.entry.value = bool(on)
        self.show_state(on)
        self._save(self.entry)
        return True

    def _on_clicked(self, checked: bool):
        self.send_state(checked)

    def on_readback(self, text: Optional[str]):
        self.runtime.readback_text = text
        state = parse_toggle_state(text, self.entry.on_value, self.entry.off_value) if text is not None else None
        self.setToolTip("" if state is None else f"Device reports: {'ON' if state else 'OFF'} ({text.strip()})")

    def follow(self, now: float):
        if self.runtime.readback_text is None or not self.runtime.idle(now) or self.isDown():
            return
        state = parse_toggle_state(self.runtime.readback_text, self.entry.on_value, self.entry.off_value)
        if state is not None and state != self.runtime.display_value:
            self.show_state(state)


class ChoiceControl(QWidget):
    """A choice entry: a dropdown of named values, sending the picked one."""

    def __init__(self, entry, send: SendFn, save: SaveFn, show_label: bool = False, parent=None):
        super().__init__(parent)
        self.entry = entry
        self.runtime: ControlRuntime = entry.runtime
        self._send = send
        self._save = save

        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(4)
        if show_label:
            layout.addWidget(QLabel(entry.label))

        self.combo = QComboBox()
        self.combo.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self.combo.setSizePolicy(QSizePolicy.Policy.Maximum, QSizePolicy.Policy.Fixed)
        for option in entry.options:
            self.combo.addItem(option["label"], option["value"])
        layout.addWidget(self.combo)
        if not show_label:
            layout.addStretch()

        if self.runtime.display_value is None:
            self.runtime.display_value = entry.value
        self.show_choice(self.runtime.display_value)
        # activated, not currentIndexChanged: only the user's pick sends
        self.combo.activated.connect(self._on_activated)

    def values(self) -> list:
        return [option["value"] for option in self.entry.options]

    def show_choice(self, value):
        self.runtime.display_value = value
        index = self.values().index(value) if value in self.values() else -1
        self.combo.blockSignals(True)
        try:
            self.combo.setCurrentIndex(index)
        finally:
            self.combo.blockSignals(False)

    def send_choice(self, value) -> bool:
        self.runtime.touch()
        if not self._send(self.entry, value):
            self.show_choice(self.runtime.display_value)
            return False
        self.runtime.last_sent = value
        self.entry.value = value
        self.show_choice(value)
        self._save(self.entry)
        return True

    def _on_activated(self, index: int):
        if 0 <= index < len(self.entry.options):
            self.send_choice(self.entry.options[index]["value"])

    def on_readback(self, text: Optional[str]):
        self.runtime.readback_text = text
        index = match_choice(text, self.values()) if text is not None else None
        label = self.entry.options[index]["label"] if index is not None else None
        self.combo.setToolTip("" if label is None else f"Device reports: {label} ({text.strip()})")

    def follow(self, now: float):
        if self.runtime.readback_text is None or not self.runtime.idle(now) or self.combo.view().isVisible():
            return
        index = match_choice(self.runtime.readback_text, self.values())
        if index is not None and self.entry.options[index]["value"] != self.runtime.display_value:
            self.show_choice(self.entry.options[index]["value"])
