# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Watch sliders, toggles and choices (wiki:plans/watch-controls.md) in a real TelemetryWatch:
the command each sends, the config round trip, the value save that must not rebuild the control
under the user, readback from a real value tracker, and check_watches for the agent's edits."""

from concurrent.futures import Future

import pytest
from qtpy.QtCore import QEvent, QPointF, Qt
from qtpy.QtGui import QMouseEvent
from shiboken6 import isValid

from blinkview.core.config_schema import check_watches
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.ui.utils.config_node_manager import ConfigNodeManager
from blinkview.ui.widgets import watch_controls
from blinkview.ui.widgets.TelemetryWatch import (
    ChoiceEntry,
    GroupEndEntry,
    GroupStartEntry,
    SliderEntry,
    TelemetryWatch,
    ToggleEntry,
    format_choice_options,
    parse_choice_options,
)
from blinkview.ui.widgets.watch_controls import ChoiceControl, SliderControl, ToggleControl
from tests.fakes.real_registry import make_real_gui_context, make_real_registry


def _done_future():
    future = Future()
    future.set_result(None)
    return future


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "watch_controls_test", with_value_tracker=True)
    yield reg
    reg.stop()


@pytest.fixture
def watch(qapp, qtbot, registry):
    """A watch opened the way BlinkMainWindow.open_watch does (see test_telemetry_watch_widget),
    with sends recorded instead of run."""
    gui_context = make_real_gui_context(registry)
    gui_context.set_gui_config_manager(ConfigNodeManager(gui_context))
    gui_context.logger = registry.logger_creator("gui")()

    registry.config.apply_patch("/", [{"op": "add", "path": "/watches", "value": {}}])
    watches_node = gui_context.gui_config_manager.create_node("/watches")
    watch_id, conf = TelemetryWatch.new_watch("Controls")
    watches_node.send_config({watch_id: conf})

    w = TelemetryWatch(gui_context, state={"id": watch_id})
    qtbot.addWidget(w)
    qtbot.waitUntil(lambda: w.name == "Controls", timeout=2000)
    w.default_target = "dev1"
    w.sent = []
    registry.system_ctx.tasks.run_task = _recording_run_task(registry.system_ctx.tasks.run_task, w.sent)
    yield w


def _recording_run_task(real_run_task, sent):
    """Records sends to a device; everything else (config patches, fetches) still runs."""

    def run_task(fn, *args):
        if getattr(fn, "__name__", "") == "send_data":
            sent.append(args)
            return _done_future()
        return real_run_task(fn, *args)

    return run_task


def _add(watch, qtbot, entry):
    watch.entries.append(entry)
    watch.save_config()
    qtbot.waitUntil(lambda: any(e.key == entry.key and e.control is not None for e in watch.entries), timeout=2000)
    return next(e for e in watch.entries if e.key == entry.key)


def _drag(control: SliderControl, *positions):
    control.slider.setSliderDown(True)
    for position in positions:
        control.slider.setSliderPosition(position)
    control.slider.setSliderDown(False)


def _mouse(slider, kind, x, modifiers=Qt.KeyboardModifier.NoModifier):
    """A left-button press, move or release at x, straight to the slider's handler."""
    point = QPointF(x, slider.height() / 2)
    buttons = Qt.MouseButton.NoButton if kind == QEvent.Type.MouseButtonRelease else Qt.MouseButton.LeftButton
    event = QMouseEvent(kind, point, slider.mapToGlobal(point), Qt.MouseButton.LeftButton, buttons, modifiers)
    {
        QEvent.Type.MouseButtonPress: slider.mousePressEvent,
        QEvent.Type.MouseMove: slider.mouseMoveEvent,
        QEvent.Type.MouseButtonRelease: slider.mouseReleaseEvent,
    }[kind](event)


def _saved_entry(watch, key):
    config = watch.gui_context.gui_config_manager.manager.get_by_path(f"/watches/{watch.watch_id}")
    return next(e for e in config["entries"] if e.get("key") == key)


class TestSlider:
    def test_release_sends_the_rendered_command(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="set pwm {value}", max_value=100))

        _drag(entry.control, 10, 30, 42)

        assert watch.sent == [("dev1", "set pwm 42\n")]

    def test_float_step_and_format_spec(self, watch, qtbot):
        entry = _add(
            watch, qtbot, SliderEntry(label="Gain", command_payload="gain {value:.3f}", max_value=2, step=0.05)
        )

        _drag(entry.control, 7)  # 7 * 0.05

        assert watch.sent == [("dev1", "gain 0.350\n")]
        assert entry.control.value_label.text() == "0.35"

    def test_entry_target_wins_over_the_default(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}", target_device="dev2"))

        _drag(entry.control, 5)

        assert watch.sent == [("dev2", "p 5\n")]

    def test_no_target_sends_nothing(self, watch, qtbot):
        watch.default_target = ""
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))

        _drag(entry.control, 5)

        assert watch.sent == []
        assert entry.value is None

    def test_value_save_keeps_the_same_control_and_persists(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))
        control = entry.control
        echoes = []
        watch.node.signal_received.connect(lambda config, _schema: echoes.append(config))
        rebuilds = []
        real_rebuild = watch.rebuild_ui
        watch.rebuild_ui = lambda *a, **k: rebuilds.append(1) or real_rebuild(*a, **k)

        _drag(control, 25)
        qtbot.waitUntil(lambda: any(e["entries"][-1].get("value") == 25 for e in echoes), timeout=2000)

        assert rebuilds == []
        assert isValid(control)
        assert watch.entries[-1].control is control

    def test_live_drag_sends_at_most_every_interval_then_the_final_value(self, watch, qtbot, monkeypatch):
        monkeypatch.setattr(watch_controls, "LIVE_SEND_INTERVAL_MS", 50)
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}", live=True))
        slider = entry.control.slider

        slider.setSliderDown(True)
        for position in (1, 2, 3, 4):
            slider.setSliderPosition(position)
        assert watch.sent == [("dev1", "p 1\n")]

        qtbot.waitUntil(lambda: len(watch.sent) == 2, timeout=1000)
        assert watch.sent[-1] == ("dev1", "p 4\n")

        slider.setSliderPosition(9)
        slider.setSliderDown(False)
        assert watch.sent[-1] == ("dev1", "p 9\n")
        qtbot.waitUntil(lambda: _saved_entry(watch, entry.key).get("value") == 9, timeout=2000)

    def test_live_release_saves_even_when_the_last_live_send_was_the_final_value(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}", live=True))
        slider = entry.control.slider

        slider.setSliderDown(True)
        slider.setSliderPosition(6)  # sent at once: no live send before it
        slider.setSliderDown(False)

        assert watch.sent == [("dev1", "p 6\n")]
        qtbot.waitUntil(lambda: _saved_entry(watch, entry.key).get("value") == 6, timeout=2000)

    def test_release_on_the_value_already_sent_sends_nothing_more(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))
        _drag(entry.control, 5)
        _drag(entry.control, 5)

        assert watch.sent == [("dev1", "p 5\n")]

    def test_keyboard_change_sends_once_the_keys_stop(self, watch, qtbot, monkeypatch):
        monkeypatch.setattr(watch_controls, "KEY_SEND_DELAY_MS", 30)
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))
        entry.control._key_timer.setInterval(30)
        slider = entry.control.slider

        for _ in range(3):
            slider.triggerAction(slider.SliderAction.SliderSingleStepAdd)

        assert watch.sent == []
        qtbot.waitUntil(lambda: watch.sent == [("dev1", "p 3\n")], timeout=1000)

    def test_starts_at_the_last_value_sent_then_the_default(self, watch, qtbot):
        sent_before = _add(watch, qtbot, SliderEntry(label="A", value=30, default=10))
        default_only = _add(watch, qtbot, SliderEntry(label="B", default=10))

        assert sent_before.control.runtime.display_value == 30
        assert default_only.control.runtime.display_value == 10

    def test_number_box_mode_sends_on_enter(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))
        control = entry.control

        control.toggle_mode()
        assert entry.mode == "number"
        assert control.spin.isVisibleTo(control) and not control.slider.isVisibleTo(control)

        control.spin.setValue(77)
        control.spin.returnPressed.emit()

        assert watch.sent == [("dev1", "p 77\n")]
        qtbot.waitUntil(lambda: _saved_entry(watch, entry.key).get("mode") == "number", timeout=2000)

    def test_number_only_hides_the_switch(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", number_only=True))

        assert not entry.control.switch_button.isVisibleTo(entry.control)
        assert entry.control.spin.isVisibleTo(entry.control)

    def test_config_round_trip_keeps_every_field(self, watch, qtbot):
        entry = SliderEntry(
            label="Freq",
            command_payload="f {value}",
            target_device="dev3",
            readback="board.freq",
            min_value=10,
            max_value=10000,
            step=1,
            default=100,
            unit="Hz",
            live=True,
            log_scale=True,
            mode="number",
        )
        loaded = _add(watch, qtbot, entry)

        assert loaded.to_dict() == entry.to_dict()
        assert loaded.readback_module is not None
        assert loaded.readback_module.name_with_device() == "board.freq"

    def test_click_jumps_and_shift_drag_moves_a_tenth_as_far(self, qtbot):
        slider = watch_controls.ValueSlider()
        qtbot.addWidget(slider)
        slider.setRange(0, 1000)
        slider.resize(400, 20)
        start, span = slider._span()
        released = []
        slider.sliderReleased.connect(lambda: released.append(slider.value()))

        _mouse(slider, QEvent.Type.MouseButtonPress, start + span / 2)
        assert slider.isSliderDown()
        assert abs(slider.value() - 500) <= 3
        jumped = slider.value()

        _mouse(slider, QEvent.Type.MouseMove, start + span * 0.6, Qt.KeyboardModifier.ShiftModifier)
        assert abs(slider.value() - (jumped + 10)) <= 1  # a tenth of the 100 positions moved over

        _mouse(slider, QEvent.Type.MouseMove, start + span * 0.7)
        assert abs(slider.value() - (jumped + 110)) <= 1  # full speed again, from where it was

        _mouse(slider, QEvent.Type.MouseButtonRelease, start + span * 0.7)
        assert released == [slider.value()] and not slider.isSliderDown()

    def test_a_mouse_drag_sends_on_release(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", command_payload="p {value}"))
        slider = entry.control.slider
        start, span = slider._span()

        _mouse(slider, QEvent.Type.MouseButtonPress, start)
        _mouse(slider, QEvent.Type.MouseMove, start + span)
        assert watch.sent == []
        _mouse(slider, QEvent.Type.MouseButtonRelease, start + span)

        assert watch.sent == [("dev1", "p 100\n")]

    def test_wheel_without_focus_is_left_to_the_scroll_area(self, watch, qtbot):
        entry = _add(watch, qtbot, SliderEntry(label="PWM"))
        slider = entry.control.slider

        from qtpy.QtCore import QPoint, QPointF
        from qtpy.QtGui import QWheelEvent

        event = QWheelEvent(
            QPointF(5, 5),
            QPointF(5, 5),
            QPoint(),
            QPoint(0, 120),
            Qt.MouseButton.NoButton,
            Qt.KeyboardModifier.NoModifier,
            Qt.ScrollPhase.NoScrollPhase,
            False,
        )
        slider.wheelEvent(event)

        assert not event.isAccepted()
        assert slider.value() == 0


def _log(registry, module, *messages):
    device = module.device
    base = registry.now_ns()
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, len(messages), 4096, has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i, message in enumerate(messages):
            ts = base + i
            src.insert_any(ts, ts, message.encode(), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)
    registry.module_value_tracker.update()


class TestReadback:
    def test_marker_shows_the_device_value_and_the_handle_follows_when_idle(self, watch, qtbot, registry):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", readback="board.pwm"))
        control = entry.control

        _log(registry, entry.readback_module, "40")
        entry.runtime.last_touch = 0.0
        watch.apply_updates(force=True)

        assert control.slider.marker_position == 40
        assert control.runtime.display_value == 40
        assert watch.sent == []  # following the device does not send

    def test_the_handle_stays_while_the_user_is_using_it(self, watch, qtbot, registry):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", readback="board.pwm"))
        control = entry.control

        _drag(control, 70)
        _log(registry, entry.readback_module, "40")
        watch.apply_updates(force=True)

        assert control.slider.marker_position == 40
        assert control.runtime.display_value == 70

    def test_readback_survives_a_rebuild(self, watch, qtbot, registry):
        entry = _add(watch, qtbot, SliderEntry(label="PWM", readback="board.pwm"))
        _log(registry, entry.readback_module, "pwm=55 %")
        watch.apply_updates(force=True)

        watch.rebuild_ui()

        assert entry.control.slider.marker_position == 55

    def test_toggle_follows_the_device(self, watch, qtbot, registry):
        entry = _add(watch, qtbot, ToggleEntry(label="LED", readback="board.led"))
        _log(registry, entry.readback_module, "on")
        entry.runtime.last_touch = 0.0
        watch.apply_updates(force=True)

        assert entry.control.isChecked()

    def test_choice_follows_the_device(self, watch, qtbot, registry):
        options = [{"label": "Idle", "value": "0"}, {"label": "Run", "value": "1"}]
        entry = _add(watch, qtbot, ChoiceEntry(label="Mode", options=options, readback="board.mode"))
        _log(registry, entry.readback_module, "1")
        entry.runtime.last_touch = 0.0
        watch.apply_updates(force=True)

        assert entry.control.combo.currentText() == "Run"


class TestToggleAndChoice:
    def test_toggle_click_sends_on_then_off(self, watch, qtbot):
        entry = _add(
            watch, qtbot, ToggleEntry(label="LED", command_payload="led {value}", on_value="on", off_value="off")
        )

        entry.control.click()
        entry.control.click()

        assert watch.sent == [("dev1", "led on\n"), ("dev1", "led off\n")]
        assert entry.control.text() == "OFF"

    def test_toggle_with_whole_commands_as_values(self, watch, qtbot):
        entry = _add(watch, qtbot, ToggleEntry(label="Motor", on_value="motor start", off_value="motor stop"))

        entry.control.click()

        assert watch.sent == [("dev1", "motor start\n")]

    def test_choice_sends_the_picked_value(self, watch, qtbot):
        options = [{"label": "Idle", "value": "0"}, {"label": "Boost", "value": "2"}]
        entry = _add(watch, qtbot, ChoiceEntry(label="Mode", command_payload="mode {value}", options=options))

        entry.control.combo.activated.emit(1)

        assert watch.sent == [("dev1", "mode 2\n")]
        qtbot.waitUntil(lambda: _saved_entry(watch, entry.key).get("value") == "2", timeout=2000)

    def test_in_a_button_group_toggles_and_choices_share_the_row_but_a_slider_does_not(self, watch, qtbot):
        watch.entries += [
            GroupStartEntry(label="Panel"),
            ToggleEntry(label="LED", key="tgl_a"),
            ChoiceEntry(label="Mode", key="chc_a", options=[{"label": "A", "value": "a"}]),
            SliderEntry(label="PWM", key="sld_a"),
            GroupEndEntry(),
        ]
        watch.save_config()
        qtbot.waitUntil(lambda: len(watch.entries) == 5 and watch.entries[3].control is not None, timeout=2000)

        toggle, choice, slider = (e.control for e in watch.entries[1:4])
        assert isinstance(toggle, ToggleControl) and toggle.text() == "LED: OFF"
        assert isinstance(choice, ChoiceControl)
        assert toggle.parent() is choice.parent()  # the group's row
        assert isinstance(slider, SliderControl)
        assert slider.parent() is watch.container

    def test_edit_mode_builds_cards_for_every_control(self, watch, qtbot):
        for entry in (SliderEntry(label="S"), ToggleEntry(label="T"), ChoiceEntry(label="C")):
            _add(watch, qtbot, entry)

        watch.toggle_edit_mode(True)
        watch.toggle_edit_mode(False)
        qtbot.waitUntil(lambda: all(e.control is not None for e in watch.entries), timeout=2000)


class TestChoiceOptionsText:
    def test_parse_and_format(self):
        options = parse_choice_options("Idle=0, Run = 1, Boost")
        assert options == [
            {"label": "Idle", "value": "0"},
            {"label": "Run", "value": "1"},
            {"label": "Boost", "value": "Boost"},
        ]
        assert format_choice_options(options) == "Idle=0, Run=1, Boost"


def _watch_config(*entries):
    return {"watches": {"w1": {"id": "w1", "name": "W", "entries": list(entries)}}}


class TestCheckWatches:
    def test_valid_controls_pass(self):
        check = check_watches(
            _watch_config(
                {"type": "slider", "key": "s", "label": "S", "min": 0, "max": 1, "step": 0.1, "value": 0.5},
                {"type": "toggle", "key": "t", "label": "T", "on_value": "on", "value": True},
                {"type": "choice", "key": "c", "label": "C", "options": ["a", {"label": "B", "value": "b"}]},
            )
        )
        assert check.errors == [] and check.warnings == []

    @pytest.mark.parametrize(
        "entry, error",
        [
            ({"min": 10, "max": 1}, "must be below"),
            ({"step": 0}, "must be above 0"),
            ({"min": 0, "log_scale": True}, "log_scale"),
            ({"min": "0"}, "/min: expected number"),
            ({"live": "yes"}, "/live: expected boolean"),
            ({"mode": "knob"}, "/mode: expected one of"),
            ({"value": True}, "/value: expected number"),
        ],
    )
    def test_slider_errors(self, entry, error):
        check = check_watches(_watch_config({"type": "slider", "key": "s", "label": "S", **entry}))
        assert any(error in e for e in check.errors), check.errors

    def test_choice_option_without_a_value(self):
        check = check_watches(_watch_config({"type": "choice", "key": "c", "label": "C", "options": [{"label": "A"}]}))
        assert any("options/0" in e for e in check.errors)

    def test_readback_must_name_a_module(self):
        check = check_watches(_watch_config({"type": "toggle", "key": "t", "label": "T", "readback": "nodot"}))
        assert any("readback" in e for e in check.errors)

    def test_unknown_readback_module_is_a_warning(self):
        check = check_watches(
            _watch_config({"type": "toggle", "key": "t", "label": "T", "readback": "board.led"}), known_modules=set()
        )
        assert check.errors == []
        assert any("board.led" in w for w in check.warnings)
