# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryPlotter's GPU mode: the same plot drawn with ImPlot (Dear ImGui) (wiki:plans/implot-plotter.md).

The surface is a QOpenGLWindow inside QWidget.createWindowContainer, never a QOpenGLWidget: a
QOpenGLWidget switches its whole top-level window to GL composition, which made the plotter's
neighbouring widgets glitch when pyqtgraph's useOpenGL was tried.

The canvas only reads the plotter: its series, the buffers its heartbeat fetches, its duration,
auto-scroll and follow state, and the playback clock. Each frame it downsamples what is in view
with the plotter's own kernels, so the x range can move at the display's rate while data is
fetched at the heartbeat's.
"""

from __future__ import annotations

import math
import os
import sys
import threading
import time
from typing import TYPE_CHECKING, Callable, Optional

import numpy as np
from qtpy.QtCore import QEvent, QObject, Qt, QTimer, Signal
from qtpy.QtGui import QColor, QFontInfo, QGuiApplication, QPalette, QSurfaceFormat
from qtpy.QtOpenGL import QOpenGLWindow
from qtpy.QtWidgets import QVBoxLayout, QWidget

from blinkview.core.playback_clock import PlaybackMode
from blinkview.ops.telemetry import (
    PLOT_INTERPOLATION_MODE_DISCRETE,
    PLOT_INTERPOLATION_MODE_LINEAR,
    nb_downsample_inplace,
    nb_slice_and_downsample,
)
from blinkview.ui.utils.plot_y_range import update_hysteresis_range

if TYPE_CHECKING:
    from blinkview.ui.widgets.plotter import SeriesContainer, TelemetryPlotter

_MOUSE_BUTTONS = {Qt.MouseButton.LeftButton: 0, Qt.MouseButton.RightButton: 1, Qt.MouseButton.MiddleButton: 2}

# ImGui settles hover, release and double-click states over the frames after an input, so a
# stationary plot keeps drawing this long after the last mouse event.
_INPUT_LINGER_S = 0.3
# While another app is in front, the NVIDIA driver presents a GL window at ~30 fps and busy-waits
# in the next frame's first GL call: asking for 60 Hz burnt a whole core. 25 Hz stays under it.
_BACKGROUND_MAX_HZ = 25
# Browsing a REPLAY session refetches the visible window; a drag would otherwise fetch every frame.
_REPLAY_REFETCH_INTERVAL_S = 0.1
_OVERVIEW_MAX_HEIGHT = 150
_OVERVIEW_MIN_HEIGHT = 60
_PLAYHEAD_RGBA = (0.0, 220 / 255, 220 / 255, 1.0)  # pyqtgraph playhead's (0, 220, 220)
_REGION_RGBA = (0.35, 0.55, 0.95, 1.0)
_FONT_FILE = os.path.join("assets", "fonts", "DroidSans.ttf")

_EMPTY = np.empty(0, dtype=np.float64)

_unavailable_reason: Optional[str] = None
_availability_checked = False


def implot_installed() -> bool:
    """Whether the 'implot' extra is installed, without importing it (it is a large native module)."""
    from importlib.util import find_spec

    return find_spec("imgui_bundle") is not None and find_spec("OpenGL") is not None


def _surface_format() -> QSurfaceFormat:
    fmt = QSurfaceFormat()
    fmt.setVersion(3, 3)
    fmt.setProfile(QSurfaceFormat.OpenGLContextProfile.CoreProfile)
    return fmt


# Qt platforms without OpenGL. A QOpenGLWindow on one of them crashes in Qt instead of failing.
_NO_GL_PLATFORMS = frozenset({"offscreen", "minimal", "linuxfb", "vnc"})


def _gl_unavailable_reason() -> Optional[str]:
    """Why this display can't run the GPU mode, from the Qt platform name alone. A QOpenGLWindow
    on a platform without GL crashes in Qt instead of failing."""
    from qtpy.QtGui import QGuiApplication

    platform = QGuiApplication.platformName()
    if platform in _NO_GL_PLATFORMS:
        return f"OpenGL is not available on Qt platform '{platform}'"
    return None


# QOpenGLContext::create(), called through ctypes: ctypes releases the GIL for the call, the
# Python binding doesn't.
_CREATE_SYMBOLS = {"win32": ("Qt6Gui.dll", "?create@QOpenGLContext@@QEAA_NXZ")}
_CREATE_SYMBOL_DEFAULT = ("libQt6Gui.so.6", "_ZN14QOpenGLContext6createEv")


def _create_context_releasing_gil(context) -> bool:
    try:
        import ctypes

        import shiboken6

        library, symbol = _CREATE_SYMBOLS.get(sys.platform, _CREATE_SYMBOL_DEFAULT)
        create = getattr(ctypes.CDLL(library), symbol)
        create.restype = ctypes.c_bool
        create.argtypes = [ctypes.c_void_p]
        pointer = shiboken6.getCppPointer(context)[0]
    except Exception:
        return context.create()  # holds the GIL, but still answers
    return create(pointer)


def _check_gl_context() -> Optional[str]:
    """Makes and drops an OpenGL 3.3 context. The first context in a process costs Qt 0.3-0.5 s
    (its GL tests and a static context that outlives this one); later ones ~20-40 ms."""
    from qtpy.QtGui import QOpenGLContext

    context = QOpenGLContext()
    context.setFormat(_surface_format())
    try:
        if not _create_context_releasing_gil(context):
            return "OpenGL 3.3 is not available on this display"
        got = context.format()
        if (got.majorVersion(), got.minorVersion()) < (3, 3):
            return f"Needs OpenGL 3.3; this display offers {got.majorVersion()}.{got.minorVersion()}"
        return None
    finally:
        import shiboken6

        shiboken6.delete(context)


def _compute_unavailable_reason() -> Optional[str]:
    if not implot_installed():
        return "Needs the 'implot' extra (imgui-bundle and PyOpenGL): pip install blinkview[implot]"
    try:
        import OpenGL.GL  # noqa: F401
        from imgui_bundle import imgui, implot  # noqa: F401
        from imgui_bundle.python_backends.opengl_backend_programmable import (  # noqa: F401
            ProgrammablePipelineRenderer,
        )
    except Exception as exc:
        return f"Needs the 'implot' extra (imgui-bundle and PyOpenGL): {type(exc).__name__}: {exc}"
    return _gl_unavailable_reason() or _check_gl_context()


class _PrepareNotifier(QObject):
    """Lives on the GUI thread, so the worker's `done` runs the waiting callbacks there."""

    done = Signal()

    def __init__(self):
        super().__init__()
        self.waiting: list[Callable[[], None]] = []
        self.done.connect(self._run_waiting)

    def _run_waiting(self):
        waiting, self.waiting = self.waiting, []
        for callback in waiting:
            callback()


_notifier: Optional[_PrepareNotifier] = None
_preparing = False


def prepare_gpu_mode(on_ready: Callable[[], None]) -> bool:
    """True when the GPU mode's availability is known (implot_unavailable_reason() answers at
    once). Otherwise finds it out on a thread and calls `on_ready` on the GUI thread when it is
    known, and returns False. Called on the GUI thread.

    The work is ~0.4 s of imports and ~0.5 s for Qt's first GL context, which froze the UI when
    done at the first switch to GPU. On a thread neither holds the GIL for long, so the UI and
    the readers keep running (wiki:plans/implot-plotter.md)."""
    global _notifier, _preparing
    if _availability_checked:
        return True
    if _notifier is None:
        _notifier = _PrepareNotifier()
    _notifier.waiting.append(on_ready)
    if not _preparing:
        _preparing = True
        notifier = _notifier

        def prepare():
            global _unavailable_reason, _availability_checked, _preparing
            try:
                reason = _compute_unavailable_reason()
            except Exception as exc:
                reason = f"{type(exc).__name__}: {exc}"
            _unavailable_reason = reason
            _availability_checked = True
            _preparing = False
            notifier.done.emit()

        threading.Thread(target=prepare, name="implot-prepare", daemon=True).start()
    return False


def implot_unavailable_reason() -> Optional[str]:
    """None when the GPU mode can be used; otherwise why not. Needs the QApplication; the result is
    kept for the rest of the run. Works it out here if prepare_gpu_mode() hasn't, which blocks
    for up to ~1 s: the UI goes through prepare_gpu_mode()."""
    global _unavailable_reason, _availability_checked
    if not _availability_checked:
        _unavailable_reason = _compute_unavailable_reason()
        _availability_checked = True
    return _unavailable_reason


class _PlotWindow(QOpenGLWindow):
    """The GL surface. Paint and input go straight to the canvas."""

    def __init__(self, canvas: "ImPlotCanvas"):
        super().__init__()
        self._canvas = canvas
        fmt = _surface_format()
        # Frames are paced by the canvas' timer. A vsync'd swap would block the UI thread for up
        # to a refresh period on every frame.
        fmt.setSwapInterval(0)
        self.setFormat(fmt)

    # No Python event() override here (drags go through ImPlotCanvas.eventFilter): Qt makes the GL
    # context inside the window's event(), and a Python override would run it while holding the
    # GIL. The first context in a process takes ~0.65 s, which stalled every reader thread.

    def initializeGL(self):
        self._canvas._init_gl()

    def paintGL(self):
        self._canvas._paint()

    def mouseMoveEvent(self, event):
        self._canvas._mouse_pos(event)

    def mousePressEvent(self, event):
        self._canvas._mouse_button(event, True)

    def mouseReleaseEvent(self, event):
        self._canvas._mouse_button(event, False)

    def mouseDoubleClickEvent(self, event):
        # Qt sends press, release, double-click, release; ImGui counts the double itself.
        self._canvas._mouse_button(event, True)

    def wheelEvent(self, event):
        self._canvas._wheel(event)

    def leaveEvent(self, event):
        self._canvas._leave()


class ImPlotCanvas(QWidget):
    """The plotter's drawing surface in GPU mode. `on_failed(reason)` is called (deferred) when GL
    or ImGui cannot run, so the plotter can go back to pyqtgraph."""

    def __init__(self, plotter: "TelemetryPlotter", on_failed: Callable[[str], None]):
        super().__init__(plotter)
        self.plotter = plotter
        self._on_failed = on_failed
        self.error: Optional[str] = None

        self._ctx = None
        self._plot_ctx = None
        self._renderer = None

        self._dirty = True
        self._overview_dirty = True
        self._overview_bins = 0
        self._overview_counts: dict[int, int] = {}
        self._overview_y: dict = {}
        self._y_states: dict = {}

        # The main plots' x range drawn last frame; a range to apply on the next one.
        self._x_range: Optional[tuple[float, float]] = None
        self._x_pending: Optional[tuple[float, float]] = None
        self._hovered = False  # a main plot was hovered last frame
        self._last_input_s = 0.0
        self._last_paint_s = 0.0
        self._replay_fetched_range: Optional[tuple[float, float]] = None
        self._last_replay_fetch_s = 0.0
        self._specs: dict = {}
        self._background = (0.13, 0.13, 0.14, 1.0)
        # What the last frame drew: frames so far, and points per series (by id).
        self.frame_count = 0
        self.last_frame_points: dict[int, int] = {}

        self._window = _PlotWindow(self)
        self._drag_handlers = {
            QEvent.Type.DragEnter: plotter.dragEnterEvent,
            QEvent.Type.DragMove: plotter.dragMoveEvent,
            QEvent.Type.Drop: plotter.dropEvent,
        }
        self._window.installEventFilter(self)
        self._container = QWidget.createWindowContainer(self._window, self)
        self._container.setMinimumSize(100, 80)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self._container)

        self._timer = QTimer(self)
        self._timer.setTimerType(Qt.TimerType.PreciseTimer)
        self._timer.timeout.connect(self._tick)
        self._rate_hz = 60
        app = QGuiApplication.instance()
        self._app_active = app is None or app.applicationState() == Qt.ApplicationState.ApplicationActive
        if app is not None:
            app.applicationStateChanged.connect(self._on_app_state)
        self._apply_rate()

    # --- The plotter's side ---

    def set_rate_hz(self, hz: int):
        """How often a moving plot redraws: the plot's update_freq."""
        self._rate_hz = max(1, hz)
        self._apply_rate()

    def _on_app_state(self, app_state):
        self._app_active = app_state == Qt.ApplicationState.ApplicationActive
        self._apply_rate()

    def _apply_rate(self):
        hz = self._rate_hz if self._app_active else min(self._rate_hz, _BACKGROUND_MAX_HZ)
        self._timer.setInterval(max(1, int(1000 / hz)))

    def mark_dirty(self):
        self._dirty = True

    def mark_overview_dirty(self):
        self._overview_dirty = True
        self._dirty = True

    def reset_layout(self):
        """Series, split or overview changed: y ranges start over."""
        self._y_states.clear()
        self._overview_y = {}
        self._overview_counts.clear()
        self.mark_overview_dirty()

    def restart(self):
        """Taken into use again after being kept hidden: the view starts over like a new canvas's."""
        self._x_range = None
        self._x_pending = None
        self._replay_fetched_range = None
        self._last_paint_s = 0.0
        self.reset_layout()

    def set_x_range(self, start_s: float, end_s: float):
        """Shows [start_s, end_s] from the next frame on. Ignored while the plot follows the live
        edge or the playhead, which set the range themselves every frame."""
        self._x_pending = (start_s, end_s)
        self._dirty = True

    def view_range(self) -> Optional[tuple[float, float]]:
        if self._x_pending is not None:
            return self._x_pending
        return self._x_range

    def shutdown(self):
        """Frees the GL objects and ImGui contexts. The canvas is unusable afterwards."""
        self._timer.stop()
        app = QGuiApplication.instance()
        if app is not None:
            try:
                app.applicationStateChanged.disconnect(self._on_app_state)
            except (RuntimeError, TypeError):
                pass  # already disconnected by an earlier shutdown
        if self._ctx is None:
            return
        from imgui_bundle import imgui, implot

        try:
            if self._renderer is not None and self._window.context() is not None:
                self._window.makeCurrent()
                self._use()
                self._renderer.shutdown()
                self._window.doneCurrent()
        except Exception:
            pass  # the GL context may already be gone with the window; the contexts still go
        self._renderer = None
        implot.destroy_context(self._plot_ctx)
        imgui.destroy_context(self._ctx)
        self._ctx = None
        self._plot_ctx = None

    def showEvent(self, event):
        super().showEvent(event)
        self._dirty = True
        self._timer.start()

    def hideEvent(self, event):
        self._timer.stop()
        super().hideEvent(event)

    # --- Frame pacing ---

    def _tick(self):
        if self._renderer is not None and self._needs_frame():
            self._window.update()

    def _needs_frame(self) -> bool:
        if self._dirty or self._x_pending is not None:
            return True
        if time.perf_counter() - self._last_input_s < _INPUT_LINGER_S:
            return True
        plotter = self.plotter
        if not plotter.series_list:
            return False
        clock = plotter._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            return plotter.follow_playback and clock.is_playing
        return plotter.is_auto_scroll

    # --- GL / ImGui ---

    def _use(self):
        from imgui_bundle import imgui, implot

        imgui.set_current_context(self._ctx)
        implot.set_current_context(self._plot_ctx)

    def _fail(self, reason: str):
        self.error = reason
        self._renderer = None
        QTimer.singleShot(0, lambda: self._on_failed(reason))

    def _init_gl(self):
        try:
            from imgui_bundle import imgui, implot
            from imgui_bundle.python_backends.opengl_backend_programmable import ProgrammablePipelineRenderer

            fmt = self._window.context().format()
            if (fmt.majorVersion(), fmt.minorVersion()) < (3, 3):
                raise RuntimeError(f"needs OpenGL 3.3, the driver gave {fmt.majorVersion()}.{fmt.minorVersion()}")

            if self._ctx is None:
                self._ctx = imgui.create_context()
                self._plot_ctx = implot.create_context()
                self._use()
                imgui.get_io().set_ini_filename("")
                self._apply_style(imgui, implot)
            else:
                # A new GL context (the window was re-created): the old GL objects went with it.
                self._use()
            self._renderer = ProgrammablePipelineRenderer()
        except Exception as exc:
            self._fail(f"{type(exc).__name__}: {exc}")

    def _apply_style(self, imgui, implot):
        imgui.style_colors_dark()
        implot.style_colors_dark()
        style = imgui.get_style()
        style.window_rounding = 0.0
        style.window_border_size = 0.0
        window_color = self.plotter.palette().color(QPalette.ColorRole.Window)
        self._background = window_color.getRgbF()
        style.set_color_(imgui.Col_.window_bg, imgui.ImVec4(*self._background))

        plot_style = implot.get_style()
        plot_style.use_local_time = True
        plot_style.use24_hour_clock = True

        import imgui_bundle

        font_path = os.path.join(os.path.dirname(imgui_bundle.__file__), _FONT_FILE)
        if os.path.exists(font_path):
            pixel_size = QFontInfo(self.plotter.font()).pixelSize() or 13
            imgui.get_io().fonts.add_font_from_file_ttf(font_path, float(pixel_size))

    def _paint(self):
        if self._renderer is None:
            return
        try:
            self._draw()
        except Exception as exc:
            logger = getattr(self.plotter.gui_context, "logger", None)
            if logger is not None:
                logger.exception("ImPlot frame failed", exc=exc)
            self._fail(f"{type(exc).__name__}: {exc}")

    def _draw(self):
        import OpenGL.GL as gl
        from imgui_bundle import imgui

        self._use()
        now = time.perf_counter()
        io = imgui.get_io()
        width, height = self._window.width(), self._window.height()
        dpr = self._window.devicePixelRatio()
        io.display_size = imgui.ImVec2(width, height)
        io.display_framebuffer_scale = imgui.ImVec2(dpr, dpr)
        io.delta_time = min(max(now - self._last_paint_s, 1e-4), 0.5) if self._last_paint_s else 1 / 60
        self._last_paint_s = now
        self._dirty = False
        self.last_frame_points.clear()

        imgui.new_frame()
        imgui.set_next_window_pos(imgui.ImVec2(0, 0))
        imgui.set_next_window_size(io.display_size)
        imgui.push_style_var(imgui.StyleVar_.window_padding, imgui.ImVec2(2, 2))
        imgui.begin(
            "##plotter",
            None,
            imgui.WindowFlags_.no_decoration
            | imgui.WindowFlags_.no_move
            | imgui.WindowFlags_.no_saved_settings
            | imgui.WindowFlags_.no_bring_to_front_on_focus
            | imgui.WindowFlags_.no_scroll_with_mouse,
        )
        imgui.pop_style_var()
        try:
            self._draw_plots(now)
        finally:
            imgui.end()
        imgui.render()

        gl.glViewport(0, 0, int(width * dpr), int(height * dpr))
        gl.glClearColor(*self._background)
        gl.glClear(gl.GL_COLOR_BUFFER_BIT)
        self._renderer.render(imgui.get_draw_data())
        self.frame_count += 1

    # --- What a frame draws ---

    def _draw_plots(self, now: float):
        from imgui_bundle import imgui

        plotter = self.plotter
        if not plotter.series_list:
            imgui.text_disabled("Drop modules here to plot them.")
            self._hovered = False
            return

        clock = plotter._clock()
        in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY
        following = in_replay and plotter.follow_playback
        live_follow = not in_replay and plotter.is_auto_scroll

        # A pan, zoom or fit on a plot stops following, as pyqtgraph's manual range change does.
        if (following or live_follow) and self._hovered and self._navigating(imgui):
            self._detach(in_replay)
            following = live_follow = False

        duration = plotter.view_duration
        if live_follow:
            # Trails the clock like pyqtgraph's auto-scroll, so the newest samples have arrived.
            edge = (plotter.gui_context.registry.now_ns() - plotter.data_update_interval_ns) / 1_000_000_000
            forced = (edge - duration, edge)
            self._x_pending = None
        elif following:
            center = clock.current_ts_ns / 1_000_000_000
            forced = (center - duration / 2, center + duration / 2)
            self._x_pending = None
        else:
            forced, self._x_pending = self._x_pending, None
            if forced is None and self._x_range is None:
                latest = plotter._get_latest_timestamp()
                forced = (latest - duration, latest) if latest > 0 else None

        playhead = np.array([clock.current_ts_ns / 1_000_000_000], dtype=np.float64) if in_replay else None

        if plotter.show_overview:
            avail = imgui.get_content_region_avail()
            height = min(_OVERVIEW_MAX_HEIGHT, max(_OVERVIEW_MIN_HEIGHT, avail.y * 0.25))
            picked = self._draw_overview(height, forced or self._x_range, playhead)
            if picked is not None:
                # Moving the overview's range browses, like dragging pyqtgraph's region.
                if following or live_follow:
                    self._detach(in_replay)
                forced = picked

        self._hovered = False
        toggles: list["SeriesContainer"] = []
        if plotter.is_split:
            self._draw_split(forced, playhead, toggles)
        else:
            self._draw_shared(forced, playhead, toggles)

        if toggles:
            # toggle_series refetches and redraws: not from inside a frame.
            QTimer.singleShot(0, lambda: [plotter.toggle_series(s, not s.visible) for s in toggles])

        if in_replay and not plotter.follow_playback and self._x_range is not None:
            if (
                self._x_range != self._replay_fetched_range
                and now - self._last_replay_fetch_s >= _REPLAY_REFETCH_INTERVAL_S
            ):
                self._replay_fetched_range = self._x_range
                self._last_replay_fetch_s = now
                QTimer.singleShot(0, lambda r=self._x_range: self._refetch_replay(r))

    def _detach(self, in_replay: bool):
        plotter = self.plotter
        if in_replay:
            plotter.follow_playback = False
            plotter._sync_autoscroll_button()
        else:
            plotter.set_autoscroll(False)
        self._x_pending = None

    def _refetch_replay(self, view_range: tuple[float, float]):
        plotter = self.plotter
        clock = plotter._clock()
        if clock is None or clock.mode is not PlaybackMode.REPLAY or plotter._canvas is not self:
            return
        plotter._refetch_replay_window(*view_range)
        self.mark_dirty()

    @staticmethod
    def _navigating(imgui) -> bool:
        return (
            imgui.is_mouse_dragging(0)
            or imgui.is_mouse_dragging(1)
            or imgui.get_io().mouse_wheel != 0.0
            or imgui.is_mouse_double_clicked(0)
        )

    def _spec(self, color: str, playhead: bool = False):
        spec = self._specs.get(color)
        if spec is None:
            from imgui_bundle import imgui, implot

            if playhead:
                spec = implot.Spec(
                    line_color=imgui.ImVec4(*_PLAYHEAD_RGBA),
                    flags=implot.ItemFlags_.no_fit | implot.ItemFlags_.no_legend,
                )
            else:
                spec = implot.Spec(line_color=imgui.ImVec4(*QColor(color).getRgbF()))
            self._specs[color] = spec
        return spec

    def _title(self, series: "SeriesContainer", collisions: bool) -> str:
        return series.module.name_with_device() if collisions else series.name

    def _series_window(self, series: "SeriesContainer", lo: float, hi: float, bins: int):
        """The series' points in [lo, hi], downsampled to `bins` columns, into its main buffers."""
        buf = self.plotter._active_buffer(series.module)
        if buf is None or buf.size == 0:
            return 0, 0.0, 0.0
        mode = PLOT_INTERPOLATION_MODE_DISCRETE if series.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR
        return nb_slice_and_downsample(buf.bundle(), series.index, series.main_x[0], series.main_y[0], lo, hi, bins, mode)

    def _setup_axes(self, key, forced):
        from imgui_bundle import imgui, implot

        implot.setup_axis_scale(implot.ImAxis_.x1, implot.Scale_.time)
        if forced is not None:
            implot.setup_axis_limits(implot.ImAxis_.x1, forced[0], forced[1], imgui.Cond_.always)
        y_state = self._y_states.get(key)
        if y_state is not None and y_state.get("init"):
            implot.setup_axis_limits(implot.ImAxis_.y1, y_state["min"], y_state["max"], imgui.Cond_.always)

    def _plot_members(self, key, members, playhead, collisions: bool, legend: bool, toggles: list):
        """Inside a begin_plot after setup: draws `members` ((index, series) pairs) and keeps the
        plot's y range for the next frame. Returns this frame's x range."""
        from imgui_bundle import imgui, implot

        # Input is applied in setup_finish, so these limits are this frame's, pans included.
        implot.setup_finish()
        limits = implot.get_plot_limits()
        lo, hi = limits.x.min, limits.x.max
        bins = max(16, int(implot.get_plot_size().x))

        y_lo, y_hi, have_data = math.inf, -math.inf, False
        for index, series in members:
            label = f"{self._title(series, collisions)}##{index}"
            spec = self._spec(series.color)
            implot.hide_next_item(not series.visible, imgui.Cond_.always)
            if series.visible:
                n, s_min, s_max = self._series_window(series, lo, hi, bins)
                implot.plot_line(label, series.main_x[0][:n], series.main_y[0][:n], spec)
                self.last_frame_points[id(series)] = n
                if n > 0:
                    have_data = True
                    y_lo = min(y_lo, s_min)
                    y_hi = max(y_hi, s_max)
            else:
                implot.plot_line(label, _EMPTY, _EMPTY, spec)
            if legend and implot.is_legend_entry_hovered(label) and imgui.is_mouse_clicked(0):
                toggles.append(series)

        if playhead is not None:
            implot.plot_inf_lines("##playhead", playhead, self._spec("__playhead__", playhead=True))

        if have_data and update_hysteresis_range(self._y_states.setdefault(key, {}), y_lo, y_hi):
            self._dirty = True  # the new y range is applied on the next frame
        if implot.is_plot_hovered():
            self._hovered = True
        return lo, hi

    def _draw_shared(self, forced, playhead, toggles):
        from imgui_bundle import imgui, implot

        plotter = self.plotter
        collisions = plotter.has_name_collisions()
        members = list(enumerate(plotter.series_list))
        if implot.begin_plot("##main", imgui.ImVec2(-1, -1)):
            self._setup_axes("main", forced)
            implot.setup_legend(implot.Location_.north_west)
            self._x_range = self._plot_members("main", members, playhead, collisions, True, toggles)
            implot.end_plot()

    def _draw_split(self, forced, playhead, toggles):
        from imgui_bundle import imgui, implot

        plotter = self.plotter
        collisions = plotter.has_name_collisions()
        visible = [(i, s) for i, s in enumerate(plotter.series_list) if s.visible]
        if not visible:
            imgui.text_disabled("Every channel is hidden: pick some under Channels.")
            return
        if implot.begin_subplots("##split", len(visible), 1, imgui.ImVec2(-1, -1), implot.SubplotFlags_.link_all_x):
            for index, series in visible:
                key = ("split", id(series))
                if implot.begin_plot(f"{self._title(series, collisions)}##{index}", flags=implot.Flags_.no_legend):
                    self._setup_axes(key, forced)
                    self._x_range = self._plot_members(key, [(index, series)], playhead, collisions, False, toggles)
                    implot.end_plot()
            implot.end_subplots()

    def _compute_overview(self, bins: int):
        """Every visible series' whole buffer, downsampled into its overview buffers."""
        plotter = self.plotter
        self._overview_counts.clear()
        y_lo, y_hi, have_data = math.inf, -math.inf, False
        for series in plotter.series_list:
            if not series.visible:
                continue
            buf = plotter._active_buffer(series.module)
            if buf is None or buf.size == 0:
                continue
            mode = PLOT_INTERPOLATION_MODE_DISCRETE if series.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR
            n, s_min, s_max = nb_downsample_inplace(
                buf.x_data,
                buf.x_data_int64,
                buf.y_data,
                series.index,
                buf.bundle().data_start,
                buf.size,
                series.ov_x[0],
                series.ov_y[0],
                bins,
                mode,
            )
            self._overview_counts[id(series)] = n
            if n > 0:
                have_data = True
                y_lo = min(y_lo, s_min)
                y_hi = max(y_hi, s_max)
        if have_data:
            update_hysteresis_range(self._overview_y, y_lo, y_hi)
        self._overview_bins = bins
        self._overview_dirty = False

    def _draw_overview(self, height: float, view_range, playhead) -> Optional[tuple[float, float]]:
        """The whole buffer with the visible range on it. Returns the range the user dragged it
        to, if they did."""
        from imgui_bundle import imgui, implot

        picked = None
        flags = implot.Flags_.no_legend | implot.Flags_.no_menus | implot.Flags_.no_box_select
        if not implot.begin_plot("##overview", imgui.ImVec2(-1, height), flags):
            return None
        implot.setup_axis_scale(implot.ImAxis_.x1, implot.Scale_.time)
        implot.setup_axis(implot.ImAxis_.x1, None, implot.AxisFlags_.auto_fit)
        if self._overview_y.get("init"):
            implot.setup_axis_limits(
                implot.ImAxis_.y1, self._overview_y["min"], self._overview_y["max"], imgui.Cond_.always
            )
        implot.setup_finish()

        bins = max(16, int(implot.get_plot_size().x))
        if self._overview_dirty or bins != self._overview_bins:
            self._compute_overview(bins)

        for index, series in enumerate(self.plotter.series_list):
            n = self._overview_counts.get(id(series), 0) if series.visible else 0
            if n > 0:
                implot.plot_line(f"##ov{index}", series.ov_x[0][:n], series.ov_y[0][:n], self._spec(series.color))
        if playhead is not None:
            implot.plot_inf_lines("##playhead", playhead, self._spec("__playhead__", playhead=True))

        if view_range is not None:
            limits = implot.get_plot_limits()
            result = implot.drag_rect(
                0,
                view_range[0],
                limits.y.min,
                view_range[1],
                limits.y.max,
                imgui.ImVec4(*_REGION_RGBA),
                implot.DragToolFlags_.no_fit,
            )
            changed, x1, _y1, x2, _y2 = result[:5]
            if changed:
                picked = (min(x1, x2), max(x1, x2))
        implot.end_plot()
        return picked

    # --- Input ---

    def _note_input(self):
        self._last_input_s = time.perf_counter()
        self._window.update()

    def _io(self):
        if self._ctx is None:
            return None
        from imgui_bundle import imgui

        self._use()
        return imgui.get_io()

    def _modifiers(self, io, event):
        from imgui_bundle import imgui

        mods = event.modifiers()
        io.add_key_event(imgui.Key.mod_ctrl, bool(mods & Qt.KeyboardModifier.ControlModifier))
        io.add_key_event(imgui.Key.mod_shift, bool(mods & Qt.KeyboardModifier.ShiftModifier))
        io.add_key_event(imgui.Key.mod_alt, bool(mods & Qt.KeyboardModifier.AltModifier))

    def _mouse_pos(self, event):
        io = self._io()
        if io is not None:
            pos = event.position()
            io.add_mouse_pos_event(pos.x(), pos.y())
            self._note_input()

    def _mouse_button(self, event, down: bool):
        io = self._io()
        button = _MOUSE_BUTTONS.get(event.button())
        if io is None or button is None:
            return
        self._modifiers(io, event)
        pos = event.position()
        io.add_mouse_pos_event(pos.x(), pos.y())
        io.add_mouse_button_event(button, down)
        self._note_input()

    def _wheel(self, event):
        io = self._io()
        if io is None:
            return
        self._modifiers(io, event)
        delta = event.angleDelta()
        io.add_mouse_wheel_event(delta.x() / 120.0, delta.y() / 120.0)
        self._note_input()

    def _leave(self):
        io = self._io()
        if io is not None:
            io.add_mouse_pos_event(-math.inf, -math.inf)
            self._note_input()

    def eventFilter(self, watched, event):
        # Modules dragged from the tree land on the native GL window, not on the plotter widget.
        if watched is self._window:
            handler = self._drag_handlers.get(event.type())
            if handler is not None:
                handler(event)
                return True
        return False
