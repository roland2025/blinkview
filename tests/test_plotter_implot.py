# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryPlotter's GPU mode (wiki:plans/implot-plotter.md): the renderer as part of the plot's
setup, switching in place, saved views, falling back to pyqtgraph, and real ImPlot frames.

conftest runs Qt on its offscreen platform, which has no OpenGL, so TestFrames skips there. Run it
on a real display with: QT_QPA_PLATFORM=windows pytest tests/test_plotter_implot.py"""

import gc
import json
import time
import weakref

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
from blinkview.ui.widgets import plotter as plotter_module
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.ui.widgets.plotter import (
    RENDERER_IMPLOT,
    RENDERER_PYQTGRAPH,
    SOURCE_FOLD,
    SOURCE_PYRAMID,
    SOURCE_RING,
    SOURCE_WINDOW,
    VIEW_SAVE_DELAY_MS,
    TelemetryPlotter,
)
from blinkview.ui.widgets.pyqtgraph_renderer import PyqtgraphRenderer, PyqtgraphSeries
from tests.fakes.real_registry import make_real_gui_context, make_real_registry

TIMEOUT_MS = 5_000

needs_implot = pytest.mark.skipif(not implot_canvas.implot_installed(), reason="the 'implot' extra is not installed")


def _canvas(plotter):
    """The GPU canvas drawing `plotter`, None while pyqtgraph does."""
    backend = plotter.backend
    return backend if isinstance(backend, implot_canvas.ImPlotCanvas) else None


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
    # Earlier tests leave Qt objects in reference cycles (pyqtgraph's own menus among them). A
    # GC run that starts on the preparation thread deletes them there and deadlocks with the GUI
    # thread, so they go here, on the GUI thread, first.
    gc.collect()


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


@pytest.fixture(autouse=True)
def no_dialogs(monkeypatch):
    """A canvas failure's warning is modal: shown for real it would hang the run."""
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
                ts,
                ts,
                f"{float(i % 50)} {float(2 * (i % 50))}".encode("ascii"),
                level=0,
                module=module.id,
                device=device.id,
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
        assert _canvas(plotter) is None
        assert "renderer" not in plotter.get_state()

    def test_an_unknown_renderer_in_state_is_pyqtgraph(self, make_plotter, registry):
        plotter = make_plotter(_state(registry, renderer="opengl"))
        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert _canvas(plotter) is None

    def test_gpu_view_opened_without_the_extra_falls_back(self, make_plotter, registry, prepared, no_dialogs):
        prepared("not installed")
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        assert plotter.renderer == RENDERER_PYQTGRAPH
        assert _canvas(plotter) is None
        assert not plotter.gpu_action.isChecked()
        assert no_dialogs == []  # nobody asked for it here

    def test_a_display_without_opengl_opens_pyqtgraph(self, qapp, qtbot, make_plotter, registry, fresh_preparation):
        """Qt's offscreen platform can't make a GL context; a QOpenGLWindow there crashes in Qt."""
        if qapp.platformName() != "offscreen":
            pytest.skip("needs a Qt platform without OpenGL")

        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        qtbot.waitUntil(lambda: not plotter._renderer_pending, timeout=TIMEOUT_MS)

        assert _canvas(plotter) is None
        assert plotter.renderer == RENDERER_PYQTGRAPH

    def test_switching_without_the_extra_says_why_and_stays(self, make_plotter, prepared, no_dialogs):
        prepared("not installed")
        plotter = make_plotter()

        plotter.set_renderer(RENDERER_IMPLOT)

        assert _canvas(plotter) is None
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

    def test_the_plotter_draws_with_pyqtgraph_until_it_is_known(
        self, qtbot, make_plotter, registry, fresh_preparation, no_dialogs
    ):
        plotter = make_plotter()
        plotter.set_renderer(RENDERER_IMPLOT)

        assert plotter._renderer_pending
        assert _canvas(plotter) is None
        assert plotter.gpu_action.isChecked()  # the click shows at once
        qtbot.waitUntil(lambda: not plotter._renderer_pending, timeout=TIMEOUT_MS)

    def test_switching_back_while_preparing_cancels(self, qtbot, make_plotter, fresh_preparation):
        plotter = make_plotter()
        plotter.set_renderer(RENDERER_IMPLOT)
        plotter.set_renderer(RENDERER_PYQTGRAPH)

        assert not plotter._renderer_pending
        assert not plotter.gpu_action.isChecked()
        qtbot.waitUntil(lambda: implot_canvas._availability_checked, timeout=TIMEOUT_MS)
        qtbot.wait(50)  # the queued answer
        assert _canvas(plotter) is None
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

        assert _canvas(plotter) is not None
        assert plotter._renderers[RENDERER_PYQTGRAPH].graph_view.isHidden()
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
        window = _canvas(plotter)._window
        mime = QMimeData()
        buttons, mods = Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier

        qapp.sendEvent(window, QDragEnterEvent(QPoint(5, 5), Qt.DropAction.CopyAction, mime, buttons, mods))
        qapp.sendEvent(window, QDropEvent(QPointF(5, 5), Qt.DropAction.CopyAction, mime, buttons, mods))

        assert seen == [("enter", plotter), ("drop", plotter)]

    def test_in_the_background_the_canvas_draws_at_most_25_hz(self, make_plotter, registry):
        """The NVIDIA driver presents a background GL window at ~30 fps and busy-waits on faster
        frames: a 60 Hz plot behind another app burnt a whole core."""
        import time

        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, update_freq="120 Hz"))
        canvas = _canvas(plotter)
        canvas._on_app_state(Qt.ApplicationState.ApplicationActive)  # no window is active under pytest
        canvas._last_paint_s = time.perf_counter()
        assert canvas.effective_rate_hz() == 120
        assert canvas._frame_wait_s() == 0.0

        canvas._on_app_state(Qt.ApplicationState.ApplicationInactive)
        assert canvas.effective_rate_hz() == 25
        assert 0.0 < canvas._frame_wait_s() <= 1 / 25
        canvas.set_rate_hz(10)  # already under the cap
        assert canvas.effective_rate_hz() == 10

        canvas._on_app_state(Qt.ApplicationState.ApplicationActive)
        canvas.set_rate_hz(60)
        assert canvas.effective_rate_hz() == 60

    def test_in_the_background_the_plot_ticks_at_the_cap(self, qtbot, make_plotter, registry, monkeypatch):
        """The plot's own tick drives the canvas at any rate: behind another app, at the 25 Hz
        cap's interval, not the plot's."""
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, update_freq="120 Hz"))
        canvas = _canvas(plotter)
        monkeypatch.setattr(plotter, "isVisible", lambda: True)
        monkeypatch.setattr(plotter, "_is_shown", lambda: True)
        monkeypatch.setattr(registry, "now_ns", lambda: 0)

        canvas._on_app_state(Qt.ApplicationState.ApplicationActive)
        start_ns = time.perf_counter_ns()
        plotter._schedule_tick()
        wait_ns = plotter_module.plot_ticker().due_ns(plotter) - start_ns
        assert wait_ns == pytest.approx(1_000_000_000 // 120 + plotter_module.TICK_LAG_NS, abs=1_000_000)

        canvas._on_app_state(Qt.ApplicationState.ApplicationInactive)
        start_ns = time.perf_counter_ns()
        plotter._schedule_tick()
        wait_ns = plotter_module.plot_ticker().due_ns(plotter) - start_ns
        assert wait_ns == pytest.approx(1_000_000_000 // 25 + plotter_module.TICK_LAG_NS, abs=1_000_000)

    def test_switching_back_and_forth_reuses_the_canvas(self, make_plotter, registry):
        """A new GL window's first present froze the UI for 0.1-0.3 s on every switch to GPU."""
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        canvas = _canvas(plotter)
        canvas.set_x_range(10.0, 20.0)

        plotter.set_renderer(RENDERER_PYQTGRAPH)
        assert _canvas(plotter) is None
        assert canvas.isHidden()

        plotter.set_renderer(RENDERER_IMPLOT)
        assert _canvas(plotter) is canvas
        assert not canvas.isHidden()
        assert canvas.view_range() != (10.0, 20.0)  # starts over: the plotter's range, not the old one

    def test_a_failed_canvas_is_not_reused(self, make_plotter, registry, no_dialogs):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))
        failed = _canvas(plotter)
        failed.error = "boom"
        plotter.on_renderer_failed(failed, "boom")

        plotter.set_renderer(RENDERER_IMPLOT)
        assert _canvas(plotter) is not None and _canvas(plotter) is not failed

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
        assert series_before and isinstance(series_before[0].drawn, PyqtgraphSeries)

        plotter.set_renderer(RENDERER_IMPLOT)

        assert plotter.series_list == series_before
        assert plotter.histories[module] is history_before
        # No pyqtgraph plot is left behind to be drawn or updated.
        assert not any(isinstance(s.drawn, PyqtgraphSeries) for s in plotter.series_list)
        pyqtgraph = plotter._renderers[RENDERER_PYQTGRAPH]
        assert pyqtgraph.region is None and pyqtgraph.overview_plot() is None

        plotter.set_renderer(RENDERER_PYQTGRAPH)

        assert _canvas(plotter) is None
        assert not plotter._renderers[RENDERER_PYQTGRAPH].graph_view.isHidden()
        assert all(isinstance(s.drawn, PyqtgraphSeries) for s in plotter.series_list)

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
        assert not any(isinstance(s.drawn, PyqtgraphSeries) for s in plotter.series_list)

    def test_a_canvas_failure_goes_back_to_pyqtgraph(self, make_plotter, registry, no_dialogs):
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT))

        plotter.on_renderer_failed(plotter.backend, "no GL")

        assert _canvas(plotter) is None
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
    def test_switching_a_bound_plot_saves_the_renderer_and_back_removes_it(
        self, qtbot, make_plotter, registry, gui_context
    ):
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

        qtbot.waitUntil(lambda: _canvas(plotter) is not None, timeout=TIMEOUT_MS)
        assert plotter.gpu_action.isChecked()
        qtbot.wait(VIEW_SAVE_DELAY_MS + 100)
        assert sent == []


class TestFreedOnClose:
    """A closed plot is freed by reference counting alone. Left in a reference cycle, its Qt
    objects wait for a cyclic GC run, which can come on any thread: one on the GPU mode's
    preparation thread deleted a plot's QMenu there and deadlocked with the GUI thread."""

    @staticmethod
    def _freed_without_gc(qtbot, gui_context, registry, renderer, show):
        device = registry.id_registry.get_device("board")
        _push_samples(registry, device.get_module("battery"), device)
        gc.collect()
        gc.disable()
        try:
            plotter = TelemetryPlotter(gui_context, state=_state(registry, show_overview=True))
            plotter.resize(900, 600)
            if show:
                plotter.show()
                qtbot.waitExposed(plotter)
            plotter.set_renderer(renderer)
            _fill(plotter)
            plotter.apply_updates(force=True)
            plotter.set_split_mode(True)
            qtbot.wait(50)
            ref = weakref.ref(plotter)
            plotter.close()
            shiboken6.delete(plotter)
            del plotter
            return ref() is None
        finally:
            gc.enable()

    def test_a_pyqtgraph_plot(self, qtbot, gui_context, registry):
        assert self._freed_without_gc(qtbot, gui_context, registry, RENDERER_PYQTGRAPH, show=True)

    @needs_implot
    @pytest.mark.usefixtures("gpu_available")
    def test_a_gpu_plot(self, qtbot, gui_context, registry):
        assert self._freed_without_gc(qtbot, gui_context, registry, RENDERER_IMPLOT, show=False)

    @needs_implot
    @pytest.mark.usefixtures("real_gl", "gpu_available")
    def test_a_shown_gpu_plot(self, qtbot, gui_context, registry):
        assert self._freed_without_gc(qtbot, gui_context, registry, RENDERER_IMPLOT, show=True)


def _shown_canvas(qtbot, plotter):
    """Shows the plotter and waits for the canvas' GL to start."""
    qtbot.addWidget(plotter)
    plotter.show()
    qtbot.waitExposed(plotter)
    canvas = _canvas(plotter)
    qtbot.waitUntil(lambda: canvas._renderer is not None or canvas.error is not None, timeout=TIMEOUT_MS)
    assert canvas.error is None
    return canvas


def _frame(qtbot, canvas):
    """Asks for a frame and waits for it."""
    before = canvas.frame_count
    canvas.mark_dirty()
    canvas.flush()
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
        live_plotter.set_follow_mode("scroll")
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.apply_updates(force=True)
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
        assert _canvas(live_plotter) is canvas
        assert all(canvas.last_frame_points.get(id(s), 0) > 0 for s in live_plotter.series_list)

    @pytest.mark.parametrize("overview", [True, False])
    def test_split_plots_are_the_same_height(self, qtbot, live_plotter, overview):
        # Only the bottom plot shows time labels: its row is that much taller, not its plot shorter
        live_plotter.set_overview_visible(overview)
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.set_split_mode(True)

        for _ in range(4):
            _frame(qtbot, canvas)

        heights = [canvas.plot_for(s).height_px for s in live_plotter.series_list]
        assert len(heights) == 2 and heights[0] > 50, heights
        assert abs(heights[0] - heights[1]) <= 1, heights

    def test_dragging_the_plot_stops_auto_scroll(self, qtbot, live_plotter):
        live_plotter.set_overview_visible(False)
        canvas = _shown_canvas(qtbot, live_plotter)
        window = canvas._window
        center = QPoint(window.width() // 2, window.height() // 2)
        assert live_plotter.is_auto_scroll

        QTest.mouseMove(window, center)
        _frame(qtbot, canvas)
        QTest.mousePress(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, center)
        qtbot.wait(50)
        for step in range(1, 8):
            QTest.mouseMove(window, center + QPoint(10 * step, 0))
            qtbot.wait(30)
        QTest.mouseRelease(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, center + QPoint(70, 0))

        qtbot.waitUntil(lambda: not live_plotter.is_auto_scroll, timeout=TIMEOUT_MS)
        assert not live_plotter.autoscroll_action.isChecked()

    def test_channel_0_is_drawn_on_top_and_listed_first(self, qtbot, live_plotter, monkeypatch):
        # As pyqtgraph's z values: the first channel's curve over the others
        from imgui_bundle import implot

        canvas = _shown_canvas(qtbot, live_plotter)
        calls = []
        plot_line = implot.plot_line

        def recorded(label, x, y, *args):
            calls.append((label, len(x)))
            return plot_line(label, x, y, *args)

        monkeypatch.setattr(implot, "plot_line", recorded)
        _frame(qtbot, canvas)

        main = [label for label, n in calls if n and not label.startswith("##ov")]
        listed = [label for label, n in calls if not n]
        overview = [label for label, n in calls if n and label.startswith("##ov")]
        assert [label.split("##")[1] for label in main] == ["1", "0"]
        assert [label.split("##")[1] for label in listed] == ["0", "1"]
        assert overview == ["##ov1", "##ov0"]

    def test_right_dragging_zooms_around_the_pressed_point(self, qtbot, live_plotter):
        # As pyqtgraph: 2 % per pixel, right zooms x in and up zooms y in
        from imgui_bundle import imgui

        live_plotter.set_overview_visible(False)
        canvas = _shown_canvas(qtbot, live_plotter)
        window = canvas._window
        press = QPoint(window.width() // 3, window.height() // 2)
        QTest.mouseMove(window, press)
        _frame(qtbot, canvas)
        plot = canvas.plot_for(live_plotter.series_list[0])
        x0, y0 = canvas._x_range, plot.y_view

        QTest.mousePress(window, Qt.MouseButton.RightButton, Qt.KeyboardModifier.NoModifier, press)
        qtbot.wait(50)
        for step in range(1, 6):
            QTest.mouseMove(window, press + QPoint(10 * step, -6 * step))
            qtbot.wait(30)
        _, center_x, center_y = canvas._zoom_drag
        QTest.mouseRelease(window, Qt.MouseButton.RightButton, Qt.KeyboardModifier.NoModifier, press + QPoint(50, -30))
        _frame(qtbot, canvas)
        _frame(qtbot, canvas)

        assert not live_plotter.is_auto_scroll
        x1, y1 = canvas._x_range, plot.y_view
        assert (x1[1] - x1[0]) / (x0[1] - x0[0]) == pytest.approx(1.02**-50, rel=0.02)
        assert (y1[1] - y1[0]) / (y0[1] - y0[0]) == pytest.approx(1.02**-30, rel=0.02)
        # The pressed point, a third into the window, stays where it was
        share_x = (center_x - x0[0]) / (x0[1] - x0[0])
        assert 0.2 < share_x < 0.45, share_x
        assert (center_x - x1[0]) / (x1[1] - x1[0]) == pytest.approx(share_x, abs=1e-6)
        share_y = (center_y - y0[0]) / (y0[1] - y0[0])
        assert (center_y - y1[0]) / (y1[1] - y1[0]) == pytest.approx(share_y, abs=1e-6)
        imgui.set_current_context(canvas._ctx)
        assert not imgui.is_popup_open("", imgui.PopupFlags_.any_popup_id)  # no box select, no menu

    def test_shading_is_drawn_behind_the_curves(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.clear()  # the time before the floor turns grey
        live_plotter.apply_updates(force=True)

        _frame(qtbot, canvas)

        assert canvas.error is None
        assert canvas.last_frame_shaded >= 2  # the main plot and the overview

    def test_dragging_the_overview_region_browses(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        window = canvas._window
        live_plotter.apply_updates(force=True)
        _frame(qtbot, canvas)
        lo, _ = live_plotter._current_view_range_s()
        x0, y0, x1, y1 = canvas.last_region_px
        start = QPoint(int((x0 + x1) / 2), int((y0 + y1) / 2))

        QTest.mouseMove(window, start)
        _frame(qtbot, canvas)
        QTest.mousePress(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, start)
        qtbot.wait(50)
        for step in range(1, 8):
            QTest.mouseMove(window, start - QPoint(5 * step, 0))
            qtbot.wait(30)
        QTest.mouseRelease(window, Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier, start - QPoint(35, 0))

        qtbot.waitUntil(lambda: not live_plotter.is_auto_scroll, timeout=TIMEOUT_MS)
        assert live_plotter._current_view_range_s()[0] < lo

    def test_idle_browsed_plot_stops_drawing(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)
        live_plotter.set_autoscroll(False)
        _frame(qtbot, canvas)
        qtbot.wait(int(implot_canvas._INPUT_LINGER_S * 1000) + 100)

        assert canvas.is_idle()

    def test_close_frees_the_imgui_contexts(self, qtbot, live_plotter):
        canvas = _shown_canvas(qtbot, live_plotter)

        live_plotter.close()

        assert canvas._ctx is None and canvas._renderer is None


# Both renderers of a pair draw at this many pixels: pyqtgraph's ViewBox width and the canvas'
# plot width would otherwise differ (no frame has run offscreen).
PAIR_PX = 700


def _push_rows(registry, module, base_ns, count, spacing_ns, value=lambda i: (float(i), float(2 * i))):
    """Two-channel rows of `module`, row i at base_ns + i * spacing_ns, valued value(i)."""
    device = registry.id_registry.get_device("board")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, max(8192, count * 24), has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i in range(count):
            ts = base_ns + i * spacing_ns
            a, b = value(i)
            src.insert_any(ts, ts, f"{a} {b}".encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)


def _pq_shading(plotter, plot_item):
    items = plotter.backend._no_data_items.get(plot_item, [])
    return [(*item.getRegion(), item._loading) for item in items if item.isVisible()]


def _clip(spans, view):
    """Shaded spans as seen in `view`: pyqtgraph pads them past the view, the canvas leaves them
    unbounded."""
    out = []
    for lo, hi, loading in spans:
        lo, hi = max(lo, view[0]), min(hi, view[1])
        if hi > lo:
            out.append((pytest.approx(lo, abs=1e-6), pytest.approx(hi, abs=1e-6), loading))
    return out


def _points(x, y):
    if x is None:
        return np.empty(0), np.empty(0)
    return np.asarray(x), np.asarray(y)


def _assert_same_main(pq, gpu):
    """Each shown series drawn from the same source into the same points, each plot with the
    same shading and y range."""
    canvas = _canvas(gpu)
    view = pq._current_view_range_s()
    assert gpu._current_view_range_s() == pytest.approx(view, abs=1e-9)
    assert len(pq.series_list) == len(gpu.series_list)
    for a, b in zip(pq.series_list, gpu.series_list):
        assert (a.index, a.visible, a.is_discrete) == (b.index, b.visible, b.is_discrete)
        if not a.visible:
            continue
        assert a._drawn_kind == b._drawn_kind
        x, y = _points(*a.drawn.curve.getData())
        gx, gy = _points(b.drawn.x, b.drawn.y)
        assert np.array_equal(x, gx) and np.array_equal(y, gy)
        plot = canvas.plot_for(b)
        assert _clip(plot.shading, view) == _clip(_pq_shading(pq, a.drawn.plot_item), view)
        y_state = pq.plot_range_states.get(a.drawn.plot_item)
        if y_state is not None and y_state.get("init"):
            assert plot.y_view == pytest.approx((y_state["min"], y_state["max"]))


def _assert_same_overview(pq, gpu):
    """The overview's curves, y range, x range and shading."""
    canvas = _canvas(gpu)
    for a, b in zip(pq.series_list, gpu.series_list):
        if not a.visible:
            continue
        x, y = _points(*a.drawn.overview_curve.getData())
        gx, gy = _points(b.drawn.ov_x, b.drawn.ov_y)
        assert np.array_equal(x, gx) and np.array_equal(y, gy)
    ov_view = tuple(pq.backend.overview_plot().getViewBox().viewRange()[0])
    assert canvas.overview.x_range == pytest.approx(ov_view)
    y_state = pq.plot_range_states.get(pq.backend.overview_plot())
    if y_state is not None and y_state.get("init"):
        assert canvas.overview.y_view == pytest.approx((y_state["min"], y_state["max"]))
    assert _clip(canvas.overview.shading, ov_view) == _clip(_pq_shading(pq, pq.backend.overview_plot()), ov_view)


def _serve(pair):
    pair[0].gui_context.registry.telemetry_history.poll()


def _view(pair, lo_s, hi_s):
    """Both plots browse [lo_s, hi_s] (as a pan would) and draw it."""
    for p in pair:
        p._apply_view_range(lo_s, hi_s)
        p._update_plots()
        p._apply_view_transforms()


def _tick(pair):
    """A redraw of both plots past their gates, as the heartbeat's next tick."""
    for p in pair:
        p._last_update_ns = 0
        p.apply_updates()


@needs_implot
@pytest.mark.usefixtures("gpu_available")
class TestSameDrawingAsPyqtgraph:
    """The GPU mode draws what pyqtgraph is given (wiki:plans/implot-plotter.md): two plots of one
    setup, one per renderer, run through the same views of one shared history store. Each
    source's points, the overview, the y ranges and the no-data / loading shading must match.
    Offscreen: the pyqtgraph plot is shown (it sets y ranges only once laid out), the GPU one
    counts as shown without a GL window."""

    @pytest.fixture
    def make_pair(self, qtbot, make_plotter, registry, monkeypatch):
        # A following plot's range comes from the clock, and the two plots are made and drawn a
        # moment apart: one instant for both (a test moving the clock patches over this)
        frozen_ns = registry.now_ns()
        monkeypatch.setattr(registry, "now_ns", lambda: frozen_ns)
        monkeypatch.setattr(PyqtgraphRenderer, "plot_width_px", lambda self, plot: PAIR_PX)
        init = implot_canvas.CanvasPlot.__init__

        def sized(plot):
            init(plot)
            plot.width_px = PAIR_PX

        monkeypatch.setattr(implot_canvas.CanvasPlot, "__init__", sized)

        def make(**state):
            pq = make_plotter(_state(registry, **state))
            gpu = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, **state))
            assert _canvas(gpu) is not None
            pq.show()
            qtbot.waitExposed(pq)
            monkeypatch.setattr(gpu, "_is_shown", lambda: True)
            for p in (pq, gpu):
                p.set_split_mode(p.is_split)  # laid out before any data, as a saved view opens
                _fill(p)
            _serve((pq,))  # the backfill of what the ring doesn't hold
            for p in (pq, gpu):
                p.apply_updates(force=True)
            return pq, gpu

        return make

    @pytest.fixture
    def small_ring(self, registry):
        """20 rows 100 ms apart ending ~0.5 s ago, a ring of 5: finer views older than the ring
        come from a window, views of the newest rows from the ring."""
        store = registry.telemetry_history
        store.max_points = 5
        store.backfill_budget_s = 60.0
        module = registry.id_registry.get_device("board").get_module("battery")
        base_ns = registry.now_ns() - 2_500_000_000
        _push_rows(registry, module, base_ns, 20, 100_000_000, lambda i: (float(i % 7), float(-i)))
        return base_ns / 1e9

    def test_the_ring_s_rows(self, make_pair, small_ring):
        pair = make_pair(follow="scroll")
        for p in pair:
            p.set_autoscroll(False)
        _view(pair, small_ring + 1.55, small_ring + 1.85)

        assert pair[0].series_list[0]._drawn_kind == SOURCE_RING
        _assert_same_main(*pair)

    def test_the_pyramid_with_the_time_before_the_history_shaded(self, make_pair, small_ring):
        pair = make_pair(follow="scroll")
        for p in pair:
            p.set_autoscroll(False)
        _view(pair, small_ring - 5.0, small_ring + 5.0)
        _tick(pair)

        assert pair[0].series_list[0]._drawn_kind == SOURCE_PYRAMID
        assert _pq_shading(pair[0], pair[0].series_list[0].drawn.plot_item)  # before the first row
        _assert_same_main(*pair)
        _assert_same_overview(*pair)

    def test_a_window_of_raw_rows_shaded_loading_until_it_arrives(self, make_pair, small_ring):
        pair = make_pair(follow="scroll")
        for p in pair:
            p.set_autoscroll(False)
        _view(pair, small_ring + 0.35, small_ring + 0.85)

        pq_series = pair[0].series_list[0]
        assert pq_series._drawn_kind == SOURCE_PYRAMID  # standing in
        assert any(loading for _, _, loading in _pq_shading(pair[0], pq_series.drawn.plot_item))
        _assert_same_main(*pair)

        _serve(pair)
        _tick(pair)
        assert pq_series._drawn_kind == SOURCE_WINDOW
        _assert_same_main(*pair)

    def test_a_fold_window_drawn_piecewise_then_whole(self, make_pair, registry, monkeypatch):
        """3000 rows 1 ms apart, a window bound of 20 rows a side and a 64-bucket pyramid: an old
        coarse view neither resolves nor fits a window, so it is folded; one fetch per pass folds
        it in parts, the pyramid standing in for the rest, shaded as loading."""
        import blinkview.core.telemetry_history as history_module
        import blinkview.ui.widgets.plotter as plotter_module

        monkeypatch.setattr(plotter_module, "WINDOW_ROWS_PER_SIDE", 20)
        monkeypatch.setattr(history_module, "FOLD_FETCH_ROWS", 200)
        store = registry.telemetry_history
        store.max_points = 100
        store.pyramid_buckets = 64
        store.backfill_budget_s = 60.0
        module = registry.id_registry.get_device("board").get_module("battery")
        base_ns = registry.now_ns() - 3_000_000_000
        _push_rows(registry, module, base_ns, 3000, 1_000_000, lambda i: (float((i * 7919) % 1000), float(i % 50)))
        pair = make_pair(follow="scroll")
        for p in pair:
            p.set_autoscroll(False)
        _serve(pair)  # the rest of the backfill

        store.fold_max_fetches = 1
        _view(pair, base_ns / 1e9 + 0.5, base_ns / 1e9 + 1.5)
        _assert_same_main(*pair)
        _serve(pair)
        _tick(pair)
        folds = [p.fold_windows[module] for p in pair]
        assert folds[0].folding and folds[0].version == folds[1].version
        assert pair[0].series_list[0]._drawn_kind == SOURCE_FOLD
        assert any(loading for _, _, loading in _pq_shading(pair[0], pair[0].series_list[0].drawn.plot_item))
        _assert_same_main(*pair)

        store.fold_max_fetches = None
        _serve(pair)
        _tick(pair)
        assert not folds[0].folding and not folds[1].folding
        _assert_same_main(*pair)

    def test_a_plot_whose_module_sent_nothing_is_grey_whole(self, make_pair, registry):
        idle = registry.id_registry.get_device("board").get_module("idle")
        # Its series come from a saved setup; it never sent a row
        pair = make_pair(
            modules=[idle.name_with_device()],
            series=[{"module": idle.name_with_device(), "index": 0}],
            show_overview=True,
        )

        pq, gpu = pair
        view = pq._current_view_range_s()
        [(lo, hi, loading)] = _clip(_canvas(gpu).plot_for(gpu.series_list[0]).shading, view)
        assert (lo, hi, loading) == (view[0], view[1], False)
        _assert_same_main(*pair)
        assert _canvas(gpu).overview.shading == ((-np.inf, np.inf, False),)

    def test_a_clear_shades_the_rows_it_hides(self, make_pair, registry):
        module = registry.id_registry.get_device("board").get_module("battery")
        _push_samples(registry, module, registry.id_registry.get_device("board"))
        pair = make_pair(show_overview=True, follow="scroll")
        for p in pair:
            p.clear()
            p.apply_updates(force=True)

        pq, gpu = pair
        floor_s = gpu._clear_floor_ns[module] / 1e9
        assert pq._clear_floor_ns[module] == gpu._clear_floor_ns[module]
        [(_, hi, loading)] = _canvas(gpu).plot_for(gpu.series_list[0]).shading
        assert (hi, loading) == (pytest.approx(floor_s), False)
        _assert_same_main(*pair)
        _assert_same_overview(*pair)

    def test_split_discrete_and_hidden_series(self, make_pair, registry):
        module = registry.id_registry.get_device("board").get_module("battery")
        _push_samples(registry, module, registry.id_registry.get_device("board"))
        pair = make_pair(show_overview=True, follow="scroll")
        for p in pair:
            p.set_autoscroll(False)
            p.set_split_mode(True)
            p.toggle_discrete(p.series_list[1], True)
        pq, gpu = pair
        assert len({id(_canvas(gpu).plot_for(s)) for s in gpu.series_list}) == 2
        _assert_same_main(*pair)
        _assert_same_overview(*pair)

        for p in pair:
            p.toggle_series(p.series_list[0], False)
        assert gpu.series_list[0].visible is False
        _assert_same_main(*pair)
        _assert_same_overview(*pair)

    @pytest.mark.parametrize("follow", ["scroll", "step"])
    def test_following_lands_on_the_same_range(self, make_pair, registry, monkeypatch, follow):
        module = registry.id_registry.get_device("board").get_module("battery")
        _push_samples(registry, module, registry.id_registry.get_device("board"))
        now = [registry.now_ns()]
        monkeypatch.setattr(registry, "now_ns", lambda: now[0])
        pair = make_pair(follow=follow, show_overview=True)
        for step_ns in (0, 300_000_000, 5_000_000_000):
            now[0] += step_ns
            _tick(pair)
            _assert_same_main(*pair)
        _assert_same_overview(*pair)

    def test_replay_follows_the_playhead_to_the_same_range(self, make_pair, registry):
        module = registry.id_registry.get_device("board").get_module("battery")
        _push_samples(registry, module, registry.id_registry.get_device("board"))
        registry.playback_clock.tick(registry.now_ns())
        pair = make_pair(follow="scroll", show_overview=True)
        clock = registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
        for p in pair:
            p.apply_updates(force=True)
        _assert_same_main(*pair)
        lo, hi = pair[1]._current_view_range_s()
        assert lo < clock.current_ts_ns / 1e9 < hi
        assert _canvas(pair[1]).is_idle() is False  # the playhead is drawn on the next frame

        clock.seek(clock.bounds_min_ns + 2_000_000_000)
        _tick(pair)
        _assert_same_main(*pair)


@needs_implot
@pytest.mark.usefixtures("gpu_available")
class TestCanvasNavigation:
    """What the canvas hands back to the plotter: a mouse pan or zoom, a drag of the overview's
    region. Called as the frame would call them (no GL offscreen)."""

    @pytest.fixture
    def gpu(self, make_plotter, registry, monkeypatch):
        module = registry.id_registry.get_device("board").get_module("battery")
        _push_samples(registry, module, registry.id_registry.get_device("board"))
        plotter = make_plotter(_state(registry, renderer=RENDERER_IMPLOT, follow="scroll"))
        monkeypatch.setattr(plotter, "_is_shown", lambda: True)
        _fill(plotter)
        plotter.apply_updates(force=True)
        return plotter

    def test_a_pan_stops_following_and_draws_the_new_range(self, gpu):
        canvas = _canvas(gpu)
        lo, hi = gpu._current_view_range_s()
        drawn = gpu.series_list[0].drawn.x
        canvas._x_range = (lo - 2.0, hi - 2.0)  # what ImPlot's input made of it this frame

        gpu.on_user_range_changed()

        assert not gpu.is_auto_scroll and not gpu.autoscroll_action.isChecked()
        assert gpu.series_list[0]._last_t_min == pytest.approx(lo - 2.0)
        assert gpu.series_list[0].drawn.x is not drawn

    def test_a_pan_in_replay_stops_following_the_playhead(self, gpu, registry):
        registry.playback_clock.tick(registry.now_ns())
        clock = registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
        gpu.apply_updates(force=True)
        lo, hi = gpu._current_view_range_s()
        _canvas(gpu)._x_range = (lo - 1.0, hi - 1.0)

        gpu.on_user_range_changed()

        assert gpu.follow_playback is False
        gpu._last_update_ns = 0
        gpu.apply_updates()
        assert gpu._current_view_range_s() == pytest.approx((lo - 1.0, hi - 1.0))

    def test_dragging_the_region_browses_there(self, gpu):
        lo, hi = gpu._current_view_range_s()

        gpu.on_user_region_changed(lo - 3.0, hi - 3.0)

        assert not gpu.is_auto_scroll
        assert gpu._current_view_range_s() == pytest.approx((lo - 3.0, hi - 3.0))
        assert gpu.series_list[0]._last_t_min == pytest.approx(lo - 3.0)

    def test_a_still_view_asks_for_no_frames(self, gpu):
        canvas = _canvas(gpu)
        gpu.set_autoscroll(False)
        gpu._last_update_ns = 0
        gpu.apply_updates()  # a following view reaches past now; detached, it doesn't
        canvas._dirty = False
        gpu._last_update_ns = 0
        gpu.apply_updates()  # nothing new: no curve redrawn, no range moved
        assert canvas.is_idle()

    def test_switching_keeps_a_browsed_range(self, gpu):
        gpu.set_autoscroll(False)
        lo, hi = gpu._current_view_range_s()
        gpu.on_user_region_changed(lo - 3.0, hi - 3.0)

        gpu.set_renderer(RENDERER_PYQTGRAPH)
        assert gpu._current_view_range_s() == pytest.approx((lo - 3.0, hi - 3.0))
        gpu.set_renderer(RENDERER_IMPLOT)
        assert gpu._current_view_range_s() == pytest.approx((lo - 3.0, hi - 3.0))


def test_empty_arrays_are_float64():
    # plot_line needs xs and ys of one dtype; the series buffers are float64 too.
    assert implot_canvas._EMPTY.dtype == np.float64
