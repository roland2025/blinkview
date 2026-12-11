# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryPlotter's GPU mode (wiki:plans/implot-plotter.md): the renderer as part of the plot's
setup, switching in place, saved views, falling back to pyqtgraph, and real ImPlot frames.

conftest runs Qt on its offscreen platform, which has no OpenGL, so TestFrames skips there. Run it
on a real display with: QT_QPA_PLATFORM=windows pytest tests/test_plotter_implot.py"""

import json

import numpy as np
import pytest
import shiboken6
from qtpy.QtCore import QPoint, Qt
from qtpy.QtTest import QTest

from blinkview.core.config_manager import ConfigManager
from blinkview.core.config_schema import check_plots
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.ui.utils.config_node_manager import ConfigNodeManager
from blinkview.ui.utils.plot_y_range import update_hysteresis_range
from blinkview.ui.widgets import implot_canvas
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.ui.widgets.plotter import (
    RENDERER_IMPLOT,
    RENDERER_PYQTGRAPH,
    VIEW_SAVE_DELAY_MS,
    TelemetryPlotter,
)
from tests.fakes.real_registry import make_real_gui_context, make_real_registry

TIMEOUT_MS = 5_000

needs_implot = pytest.mark.skipif(not implot_canvas.implot_installed(), reason="the 'implot' extra is not installed")


@pytest.fixture
def prepared(monkeypatch):
    """Makes the GPU mode's availability known at once: prepared(reason), None for available."""

    def set_reason(reason):
        monkeypatch.setattr(implot_canvas, "prepare_gpu_mode", lambda on_ready: True)
        monkeypatch.setattr(implot_canvas, "implot_unavailable_reason", lambda: reason)

    return set_reason


@pytest.fixture
def gpu_available(prepared):
    """Lets the plotter build its canvas without a usable GL display. Nothing here shows the
    canvas, so no GL call is made."""
    prepared(None)


@pytest.fixture
def fresh_preparation(monkeypatch):
    """prepare_gpu_mode() as in a new process: nothing known, nothing running."""
    monkeypatch.setattr(implot_canvas, "_availability_checked", False)
    monkeypatch.setattr(implot_canvas, "_unavailable_reason", None)
    monkeypatch.setattr(implot_canvas, "_preparing", False)
    monkeypatch.setattr(implot_canvas, "_notifier", None)


@pytest.fixture
def real_gl(qapp):
    reason = implot_canvas.implot_unavailable_reason()
    if reason is not None:
        pytest.skip(reason)


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "plotter_implot_test")
    yield reg
    reg.stop()


@pytest.fixture
def gui_file(tmp_path):
    path = tmp_path / "test.gui.json"
    path.write_text(json.dumps({"watches": {}, "plots": {}}))
    return path


@pytest.fixture
def gui_context(registry, gui_file, tmp_path):
    gui_config = ConfigManager(gui_file, tmp_path / "test.gui.autosave.json", {"watches": {}, "plots": {}})
    ctx = make_real_gui_context(registry)
    ctx.set_gui_config_handler(gui_config)
    ctx.set_gui_config_manager(ConfigNodeManager(ctx, gui_config))
    return ctx


@pytest.fixture
def make_plotter(qapp, qtbot, gui_context):
    made = []

    def make(state=None):
        w = TelemetryPlotter(gui_context, state=state)
        w.resize(900, 600)
        made.append(w)
        return w

    yield make
    for w in made:
        if shiboken6.isValid(w):
            w.close()
            shiboken6.delete(w)


@pytest.fixture
def no_dialogs(monkeypatch):
    shown = []
    monkeypatch.setattr(MessageBox, "warning", lambda *args, **kwargs: shown.append(args))
    return shown


def _push_samples(registry, module, device, count=200, spacing_ns=20_000_000):
    """Two-channel telemetry rows ('i 2i') for `module`, the newest at about now."""
    base = registry.now_ns() - count * spacing_ns
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, 8192, has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i in range(count):
            ts = base + i * spacing_ns
            src.insert_any(
                ts, ts, f"{float(i % 50)} {float(2 * (i % 50))}".encode("ascii"), level=0, module=module.id, device=device.id
            )
        registry.central.log_pool.batch_append(src)


def _fill(plotter):
    """The plot takes hold of its modules, then one pass of the history store's worker reads
    them (the registry isn't started here, so its periodic worker doesn't run)."""
    plotter._sync_histories()
    plotter.gui_context.registry.telemetry_history.poll()


def _state(registry, **extra):
    module = registry.id_registry.get_device("board").get_module("battery")
    return {"modules": [module.name_with_device()], "view_duration": "10s", "update_freq": "60 Hz", **extra}


class TestHysteresisRange:
    def test_first_range_fits_the_data_with_padding(self):
        state = {}
        assert update_hysteresis_range(state, 0.0, 10.0) is True
        assert state == {"init": True, "min": -0.5, "max": 10.5}

    def test_data_inside_a_range_it_fills_does_not_move_it(self):
        state = {}
        update_hysteresis_range(state, 0.0, 10.0)  # range -0.5..10.5
        assert update_hysteresis_range(state, 0.5, 9.5) is False  # span 9 of 11: over 75 %

    def test_data_leaving_the_range_expands_it(self):
        state = {}
        update_hysteresis_range(state, 0.0, 10.0)
        assert update_hysteresis_range(state, 0.0, 20.0) is True
        assert state["max"] == pytest.approx(21.0)

    def test_data_filling_under_75_percent_shrinks_it(self):
        state = {}
        update_hysteresis_range(state, 0.0, 10.0)
        assert update_hysteresis_range(state, 4.0, 5.0) is True

    @pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
    def test_bad_values_leave_the_state_alone(self, bad):
        state = {}
        assert update_hysteresis_range(state, bad, 1.0) is False
        assert state == {}


class TestSchema:
    def test_known_renderers_pass(self):
        for renderer in ("pyqtgraph", "implot"):
            check = check_plots({"plots": {"p": {"id": "p", "name": "P", "renderer": renderer}}})
            assert check.errors == [] and check.warnings == []

    def test_an_unknown_renderer_is_an_error(self):
        check = check_plots({"plots": {"p": {"id": "p", "name": "P", "renderer": "opengl"}}})
        assert any("/plots/p/renderer" in e for e in check.errors)


class TestDefaultRenderer:
    def test_a_new_plot_is_pyqtgraph_and_saves_no_renderer(self, make_plotter):
        plotter = make_plotter()
        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert plotter._canvas is None
        assert "renderer" not in plotter.get_state()

    def test_an_unknown_renderer_in_state_is_pyqtgraph(self, make_plotter, registry):
        plotter = make_plotter(_state(registry, renderer="opengl"))
        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert plotter._canvas is None

    def test_gpu_view_opened_without_the_extra_falls_back(self, make_plotter, registry, prepared, no_dialogs):
        prepared("not installed")
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert plotter._canvas is None
        assert not plotter.gpu_action.isChecked()
        assert no_dialogs == []  # nobody asked for it here

    def test_a_display_without_opengl_opens_pyqtgraph(self, qapp, qtbot, make_plotter, registry, fresh_preparation):
        """Qt's offscreen platform can't make a GL context; a QOpenGLWindow there crashes in Qt."""
        if qapp.platformName() != "offscreen":
            pytest.skip("needs a Qt platform without OpenGL")

        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        qtbot.waitUntil(lambda: not plotter._gpu_pending, timeout=TIMEOUT_MS)

        assert plotter._canvas is None
        assert plotter.renderer == RENDERER_PYQTGRAPH

    def test_switching_without_the_extra_says_why_and_stays(self, make_plotter, prepared, no_dialogs):
        prepared("not installed")
        plotter = make_plotter()

        plotter.set_renderer(RENDERER_IMPLOT)

        assert plotter._canvas is None
        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert not plotter.gpu_action.isChecked()
        assert len(no_dialogs) == 1


class TestPreparation:
    """The GPU mode's one-time costs (~0.4 s of imports, ~0.5 s for Qt's first GL context) run on
    a thread at the first switch, not at startup and not on the UI thread."""

    def test_the_answer_comes_on_the_gui_thread(self, qapp, qtbot, fresh_preparation):
        import threading

        called_on = []
        assert implot_canvas.prepare_gpu_mode(lambda: called_on.append(threading.current_thread())) is False

        qtbot.waitUntil(lambda: bool(called_on), timeout=TIMEOUT_MS)
        assert called_on == [threading.main_thread()]
        assert implot_canvas.prepare_gpu_mode(lambda: None) is True  # known from now on

    def test_the_plotter_draws_with_pyqtgraph_until_it_is_known(self, qtbot, make_plotter, registry, fresh_preparation, no_dialogs):
        plotter = make_plotter()
        plotter.set_renderer(RENDERER_IMPLOT)

        assert plotter._gpu_pending
        assert plotter._canvas is None
        assert plotter.gpu_action.isChecked()  # the click shows at once
        qtbot.waitUntil(lambda: not plotter._gpu_pending, timeout=TIMEOUT_MS)

    def test_switching_back_while_preparing_cancels(self, qtbot, make_plotter, fresh_preparation):
        plotter = make_plotter()
        plotter.set_renderer(RENDERER_IMPLOT)
        plotter.set_renderer(RENDERER_PYQTGRAPH)

        assert not plotter._gpu_pending
        assert not plotter.gpu_action.isChecked()
        qtbot.waitUntil(lambda: implot_canvas._availability_checked, timeout=TIMEOUT_MS)
        qtbot.wait(50)  # the queued answer
        assert plotter._canvas is None
        assert plotter.renderer == RENDERER_PYQTGRAPH

    def test_the_qt_create_symbol_resolves(self, qapp):
        """create() goes through ctypes, which releases the GIL; Qt's binding would hold it for
        the ~0.5 s of the first context. A missing symbol would silently fall back to that."""
        import ctypes
        import sys

        library, symbol = implot_canvas._CREATE_SYMBOLS.get(sys.platform, implot_canvas._CREATE_SYMBOL_DEFAULT)
        assert getattr(ctypes.CDLL(library), symbol) is not None

    def test_the_context_check_passes_on_a_gl_display(self, real_gl):
        assert implot_canvas._check_gl_context() is None


@needs_implot
@pytest.mark.usefixtures("gpu_available")
class TestSwitching:
    def test_state_with_implot_opens_the_canvas(self, make_plotter, registry):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        assert plotter._canvas is not None
        assert plotter.graph_view.isHidden()
        assert plotter.gpu_action.isChecked()
        assert plotter.get_state()["renderer"] == RENDERER_IMPLOT

    def test_drags_on_the_gl_window_reach_the_plotter(self, qapp, make_plotter, registry, monkeypatch):
        """Modules dragged from the tree land on the native GL window, not on the plotter."""
        from qtpy.QtCore import QMimeData, QPointF
        from qtpy.QtGui import QDragEnterEvent, QDropEvent

        seen = []
        monkeypatch.setattr(TelemetryPlotter, "dragEnterEvent", lambda self, e: seen.append(("enter", self)))
        monkeypatch.setattr(TelemetryPlotter, "dropEvent", lambda self, e: seen.append(("drop", self)))
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        window = plotter._canvas._window
        mime = QMimeData()
        buttons, mods = Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier

        qapp.sendEvent(window, QDragEnterEvent(QPoint(5, 5), Qt.DropAction.CopyAction, mime, buttons, mods))
        qapp.sendEvent(window, QDropEvent(QPointF(5, 5), Qt.DropAction.CopyAction, mime, buttons, mods))

        assert seen == [("enter", plotter), ("drop", plotter)]

    def test_in_the_background_the_canvas_draws_at_most_25_hz(self, make_plotter, registry):
        """The NVIDIA driver presents a background GL window at ~30 fps and busy-waits on faster
        frames: a 60 Hz plot behind another app burnt a whole core."""
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, update_freq="120 Hz"))
        canvas = plotter._canvas
        canvas._on_app_state(Qt.ApplicationState.ApplicationActive)  # no window is active under pytest
        assert canvas._timer.interval() == 1000 // 120

        canvas._on_app_state(Qt.ApplicationState.ApplicationInactive)
        assert canvas._timer.interval() == 1000 // 25
        canvas.set_rate_hz(10)  # already under the cap
        assert canvas._timer.interval() == 1000 // 10
        canvas.set_rate_hz(60)
        assert canvas._timer.interval() == 1000 // 25

        canvas._on_app_state(Qt.ApplicationState.ApplicationActive)
        assert canvas._timer.interval() == 1000 // 60

    def test_switching_back_and_forth_reuses_the_canvas(self, make_plotter, registry):
        """A new GL window's first present froze the UI for 0.1-0.3 s on every switch to GPU."""
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        canvas = plotter._canvas
        canvas.set_x_range(10.0, 20.0)

        plotter.set_renderer(RENDERER_PYQTGRAPH)
        assert plotter._canvas is None
        assert canvas.isHidden()

        plotter.set_renderer(RENDERER_IMPLOT)
        assert plotter._canvas is canvas
        assert not canvas.isHidden()
        assert canvas.view_range() != (10.0, 20.0)  # starts over: the plotter's range, not the old one

    def test_a_failed_canvas_is_not_reused(self, make_plotter, registry, no_dialogs):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        failed = plotter._canvas
        failed.error = "boom"
        plotter._on_canvas_failed("boom")

        plotter.set_renderer(RENDERER_IMPLOT)
        assert plotter._canvas is not None and plotter._canvas is not failed

    def test_the_gl_window_has_no_python_event_override(self):
        """Qt makes the GL context inside the window's event(); a Python override would run that
        under the GIL, ~0.65 s on the first context, with every reader thread stalled."""
        assert "event" not in implot_canvas._PlotWindow.__dict__

    def test_switching_keeps_series_and_buffers(self, make_plotter, registry):
        device = registry.id_registry.get_device("board")
        module = device.get_module("battery")
        _push_samples(registry, module, device)
        plotter = make_plotter(_state(registry))
        _fill(plotter)
        plotter.apply_updates(force=True)
        series_before = list(plotter.series_list)
        history_before = plotter.histories[module]
        assert series_before and series_before[0].curve is not None

        plotter.set_renderer(RENDERER_IMPLOT)

        assert plotter.series_list == series_before
        assert plotter.histories[module] is history_before
        # No pyqtgraph plot is left behind to be drawn or updated.
        assert all(s.curve is None and s.plot_item is None for s in plotter.series_list)
        assert plotter.region is None and plotter.overview_plot is None

        plotter.set_renderer(RENDERER_PYQTGRAPH)

        assert plotter._canvas is None
        assert not plotter.graph_view.isHidden()
        assert all(s.curve is not None for s in plotter.series_list)

    def test_gpu_mode_offers_high_rates_and_pyqtgraph_caps_them(self, make_plotter, registry):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        assert plotter.freq_combo.findText("240 Hz") >= 0
        plotter.freq_combo.setCurrentText("144 Hz")
        assert plotter.update_freq_text == "144 Hz"

        plotter.set_renderer(RENDERER_PYQTGRAPH)

        assert plotter.freq_combo.findText("144 Hz") == -1
        assert plotter.update_freq_text == "60 Hz"
        assert plotter.freq_combo.currentText() == "60 Hz"

    def test_split_mode_in_gpu_mode_builds_no_pyqtgraph_plots(self, make_plotter, registry):
        device = registry.id_registry.get_device("board")
        module = device.get_module("battery")
        _push_samples(registry, module, device)
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        _fill(plotter)
        plotter.apply_updates(force=True)

        plotter.set_split_mode(True)

        assert plotter.is_split is True
        assert all(s.plot_item is None for s in plotter.series_list)

    def test_a_canvas_failure_goes_back_to_pyqtgraph(self, make_plotter, registry, no_dialogs):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        plotter._on_canvas_failed("no GL")

        assert plotter._canvas is None
        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert len(no_dialogs) == 1

    def test_view_range_goes_to_the_canvas(self, make_plotter, registry):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        plotter._apply_view_range(100.0, 110.0)

        assert plotter._current_view_range_s() == (100.0, 110.0)


def _bound(qtbot, plotter):
    qtbot.waitUntil(lambda: plotter._view_loaded, timeout=TIMEOUT_MS)
    return plotter


@needs_implot
@pytest.mark.usefixtures("gpu_available")
class TestSavedView:
    def test_switching_a_bound_plot_saves_the_renderer_and_back_removes_it(self, qtbot, make_plotter, registry, gui_context):
        plotter = make_plotter(_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        _bound(qtbot, plotter)
        view = lambda: gui_context.gui_config.get_by_path(f"/plots/{plotter.plot_id}")  # noqa: E731
        assert "renderer" not in view()

        plotter.set_renderer(RENDERER_IMPLOT)
        qtbot.waitUntil(lambda: view().get("renderer") == RENDERER_IMPLOT, timeout=TIMEOUT_MS)

        plotter.set_renderer(RENDERER_PYQTGRAPH)
        qtbot.waitUntil(lambda: "renderer" not in view(), timeout=TIMEOUT_MS)

    def test_an_outside_edit_switches_the_open_plot(self, qtbot, make_plotter, registry, gui_context, monkeypatch):
        plotter = make_plotter(_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        _bound(qtbot, plotter)
        sent = []
        monkeypatch.setattr(plotter.node, "send_config", lambda config: sent.append(config))

        gui_context.gui_config.apply_patch(
            f"/plots/{plotter.plot_id}", [{"op": "add", "path": "/renderer", "value": RENDERER_IMPLOT}]
        )

        qtbot.waitUntil(lambda: plotter._canvas is not None, timeout=TIMEOUT_MS)
        assert plotter.gpu_action.isChecked()
        qtbot.wait(VIEW_SAVE_DELAY_MS + 100)
        assert sent == []


def _shown_canvas(qtbot, plotter):
    """Shows the plotter and waits for the canvas' GL to start."""
    qtbot.addWidget(plotter)
    plotter.show()
    qtbot.waitExposed(plotter)
    canvas = plotter._canvas
    qtbot.waitUntil(lambda: canvas._renderer is not None or canvas.error is not None, timeout=TIMEOUT_MS)
    assert canvas.error is None
    return canvas


def _frame(qtbot, canvas):
    """Waits for the canvas' next frame (its own timer draws it)."""
    before = canvas.frame_count
    canvas.mark_dirty()
    qtbot.waitUntil(lambda: canvas.frame_count > before, timeout=TIMEOUT_MS)


@needs_implot
@pytest.mark.usefixtures("real_gl")
class TestFrames:
    @pytest.fixture
    def live_plotter(self, make_plotter, registry):
        device = registry.id_registry.get_device("board")
        module = device.get_module("battery")
        _push_samples(registry, module, device)
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, show_overview=True))
        _fill(plotter)
        plotter.apply_updates(force=True)  # discovers the module's channels
        return plotter

    def test_a_frame_draws_the_series(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.apply_updates(force=True)

        _frame(qtbot, canvas)

        assert canvas.error is None
        assert canvas._x_range is not None
        # Both channels drew their visible samples (4 s of 50 Hz data, downsampled to the width).
        points = [canvas.last_frame_points.get(id(s), 0) for s in live_plotter.series_list]
        assert len(points) == 2 and all(n > 50 for n in points), points

    def test_live_range_trails_now(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        _frame(qtbot, canvas)

        lo, hi = canvas._x_range
        now_s = live_plotter.gui_context.registry.now_ns() / 1e9
        assert hi == pytest.approx(now_s - live_plotter.data_update_interval_ns / 1e9, abs=1.0)
        assert hi - lo == pytest.approx(live_plotter.view_duration, rel=0.01)

    def test_split_mode_draws_without_errors(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.set_split_mode(True)

        _frame(qtbot, canvas)

        assert canvas.error is None
        assert live_plotter._canvas is canvas
        assert all(canvas.last_frame_points.get(id(s), 0) > 0 for s in live_plotter.series_list)

    def test_dragging_the_plot_stops_auto_scroll(self, qtbot, live_plotter):
        live_plotter.set_overview_visible(False)
        canvas = _shown_canvas(qtbot, live_plotter)
        window = canvas._window
        center = QPoint(window.width() // 2, window.height() // 2)
        assert live_plotter.is_auto_scroll

        QTest.mouseMove(window, center)
        qtbot.waitUntil(lambda: canvas._hovered, timeout=TIMEOUT_MS)
        QTest.mousePress(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, center)
        qtbot.wait(50)
        for step in range(1, 8):
            QTest.mouseMove(window, center + QPoint(10 * step, 0))
            qtbot.wait(30)
        QTest.mouseRelease(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, center + QPoint(70, 0))

        qtbot.waitUntil(lambda: not live_plotter.is_auto_scroll, timeout=TIMEOUT_MS)
        assert not live_plotter.autoscroll_action.isChecked()

    def test_idle_browsed_plot_stops_drawing(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.set_autoscroll(False)
        _frame(qtbot, canvas)
        qtbot.wait(int(implot_canvas._INPUT_LINGER_S * 1000) + 100)

        assert canvas._needs_frame() is False

    def test_close_frees_the_imgui_contexts(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)

        live_plotter.close()

        assert canvas._ctx is None and canvas._renderer is None


def test_empty_arrays_are_float64():
    # plot_line needs xs and ys of one dtype; the series buffers are float64 too.
    assert implot_canvas._EMPTY.dtype == np.float64
