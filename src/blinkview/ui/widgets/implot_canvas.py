# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryPlotter's GPU mode: the same plot drawn with ImPlot (Dear ImGui) (wiki:plans/implot-plotter.md).

The surface is a QOpenGLWindow inside QWidget.createWindowContainer, never a QOpenGLWidget: a
QOpenGLWidget switches its whole top-level window to GL composition, which made the plotter's
neighbouring widgets glitch when pyqtgraph's useOpenGL was tried.

The canvas is a PlotRenderer (plot_renderer.py): the plotter's ticks pick the view range
(follow, step, REPLAY), draw each series from the shared history store into the series' buffers
and work out the y ranges and the shaded spans, and hand them over (a CanvasPlot per ImPlot plot,
each series' arrays in its _CanvasSeries); the canvas presents them on its next frame. Mouse
navigation happens inside ImPlot's frame; the canvas hands the new range back to the plotter,
which detaches the follow and draws the data for it, as pyqtgraph's manual range change does.
"""

from __future__ import annotations

import math
import os
import struct
import sys
import threading
import time
import weakref
from typing import TYPE_CHECKING, Callable, Optional, Sequence

import numpy as np
from qtpy.QtCore import QEvent, QObject, Qt, QTimer, Signal
from qtpy.QtGui import QColor, QFontInfo, QGuiApplication, QSurfaceFormat
from qtpy.QtOpenGL import QOpenGLWindow
from qtpy.QtWidgets import QVBoxLayout, QWidget

from blinkview.ui.widgets.plot_renderer import (
    LOADING_BRUSH,
    LOADING_TOOLTIP,
    NO_DATA_BRUSH,
    NO_DATA_TOOLTIP,
    PLAYHEAD_RGB,
    RENDERER_IMPLOT,
    PlotLayout,
)

if TYPE_CHECKING:
    from blinkview.ui.widgets.plot_renderer import PlotHost
    from blinkview.ui.widgets.plotter import SeriesContainer

_MOUSE_BUTTONS = {Qt.MouseButton.LeftButton: 0, Qt.MouseButton.RightButton: 1, Qt.MouseButton.MiddleButton: 2}

# ImGui settles hover, release and double-click states over the frames after an input, so a
# stationary plot keeps drawing this long after the last mouse event.
_INPUT_LINGER_S = 0.3
_LINGER_FRAME_MS = 16
# While another app is in front, the NVIDIA driver presents a GL window at ~30 fps and busy-waits
# in the next frame's first GL call: asking for 60 Hz burnt a whole core. 25 Hz stays under it.
_BACKGROUND_MAX_HZ = 25
# A shaded span's tooltip shows once the mouse rests this long, as a Qt item's tooltip does.
_TOOLTIP_DELAY_S = 0.6
_OVERVIEW_MAX_HEIGHT = 150
_OVERVIEW_MIN_HEIGHT = 60
# A right-drag scales a plot by this per pixel, as pyqtgraph's ViewBox does
_DRAG_ZOOM_BASE = 1.02
# pyqtgraph's colors (its 'k' background and 'd' foreground), so both renderers look the same
_PG_BACKGROUND = (0.0, 0.0, 0.0, 1.0)
_PG_FOREGROUND = (150 / 255, 150 / 255, 150 / 255, 1.0)
# showGrid's default alpha, 128 of 255
_PG_GRID = (150 / 255, 150 / 255, 150 / 255, 128 / 255)
_CLEAR = (0.0, 0.0, 0.0, 0.0)
_PLAYHEAD_RGBA = (*(c / 255 for c in PLAYHEAD_RGB), 1.0)
# pyqtgraph's LinearRegionItem brush, blue at 50/255: ImPlot fills a drag rect at a quarter
# of its color's alpha
_REGION_RGBA = (0.0, 0.0, 1.0, 4 * 50 / 255)
_FONT_FILE = os.path.join("assets", "fonts", "DroidSans.ttf")

_EMPTY = np.empty(0, dtype=np.float64)

_unavailable_reason: Optional[str] = None
_availability_checked = False


def _line_height_per_em(path: str) -> float:
    """The font's line height (hhea ascender - descender) in ems. ImGui sizes a font by its line
    height, Qt by its em: Qt's pixel size times this is the ImGui size whose letters are as big."""
    try:
        with open(path, "rb") as f:
            data = f.read()
        tables = {}
        for i in range(struct.unpack_from(">H", data, 4)[0]):
            tag, _checksum, offset, _length = struct.unpack_from(">4sIII", data, 12 + 16 * i)
            tables[tag] = offset
        units_per_em = struct.unpack_from(">H", data, tables[b"head"] + 18)[0]
        ascender, descender = struct.unpack_from(">hh", data, tables[b"hhea"] + 4)
        return (ascender - descender) / units_per_em
    except (OSError, KeyError, struct.error):
        return 1.0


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


def _draw_axis_lines():
    """The current plot's left and bottom axis lines, pyqtgraph's only frame, just outside the
    plot area. Call after setup_finish."""
    from imgui_bundle import imgui, implot

    pos, size = implot.get_plot_pos(), implot.get_plot_size()
    left, bottom = pos.x - 0.5, pos.y + size.y + 0.5
    color = imgui.get_color_u32(imgui.ImVec4(*_PG_FOREGROUND))
    draw_list = imgui.get_window_draw_list()
    draw_list.add_line(imgui.ImVec2(left, pos.y), imgui.ImVec2(left, bottom), color)
    draw_list.add_line(imgui.ImVec2(left, bottom), imgui.ImVec2(pos.x + size.x, bottom), color)


def _differs(a: tuple, b: tuple) -> bool:
    """Two ranges differ by more than float noise: ImPlot hands back the limits it was given,
    give or take its constraints' rounding."""
    tol = max(abs(b[1] - b[0]), 1e-12) * 1e-9
    return abs(a[0] - b[0]) > tol or abs(a[1] - b[1]) > tol


class CanvasPlot:
    """One ImPlot plot as the plotter's data path fills it (the plotter's plot handle): what a
    pyqtgraph PlotItem holds in GPU mode. `y_view` is the y range the plot shows (the plotter's
    hysteresis' or a mouse zoom's), `shading` the (lo_s, hi_s, loading) spans shaded as no data
    or loading, `width_px`/`height_px` the plot area's size at the last frame (0 before one). The
    overview's x range is its own (`x_range`); the main plots share the canvas'. `x_applied`/`y_applied`
    are the ranges last handed to ImPlot and `seen_frame` the last frame that drew the plot."""

    __slots__ = (
        "y_view",
        "shading",
        "width_px",
        "height_px",
        "x_range",
        "x_applied",
        "y_applied",
        "seen_frame",
    )

    def __init__(self):
        self.y_view: Optional[tuple[float, float]] = None
        self.shading: tuple = ()
        self.width_px = 0
        self.height_px = 0
        self.x_range: Optional[tuple[float, float]] = None
        self.x_applied: Optional[tuple[float, float]] = None
        self.y_applied: Optional[tuple[float, float]] = None
        self.seen_frame = -2


class _CanvasSeries:
    """What the canvas draws of a series (SeriesContainer.drawn): views into the series' main and
    overview buffers, None while there is nothing."""

    __slots__ = ("x", "y", "ov_x", "ov_y")

    def __init__(self):
        self.x: Optional[np.ndarray] = None
        self.y: Optional[np.ndarray] = None
        self.ov_x: Optional[np.ndarray] = None
        self.ov_y: Optional[np.ndarray] = None


def _drawn(series: "SeriesContainer") -> _CanvasSeries:
    drawn = series.drawn
    if drawn is None:
        drawn = series.drawn = _CanvasSeries()
    return drawn


class _PlotWindow(QOpenGLWindow):
    """The GL surface. Paint and input go straight to the canvas."""

    def __init__(self, canvas: "ImPlotCanvas"):
        super().__init__()
        # Weak: the canvas holds this window, and a cycle would leave both to a cyclic GC run
        self._canvas = weakref.proxy(canvas)
        fmt = _surface_format()
        # Frames are paced by the plotter's ticks. A vsync'd swap would block the UI thread for up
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
    """The plotter's drawing surface in GPU mode, a PlotRenderer (plot_renderer.py). When GL or
    ImGui cannot run it tells the host (deferred), so the plotter can go back to pyqtgraph."""

    name = RENDERER_IMPLOT
    MAX_RATE_HZ = 240

    @classmethod
    def installed(cls) -> bool:
        return implot_installed()

    @classmethod
    def prepare(cls, on_ready: Callable[[], None]) -> bool:
        return prepare_gpu_mode(on_ready)

    @classmethod
    def unavailable_reason(cls) -> Optional[str]:
        return implot_unavailable_reason()

    def __init__(self, host: "PlotHost"):
        super().__init__(host)
        # Weak, as in PyqtgraphRenderer: no cycle with the plotter
        self._host = weakref.proxy(host)
        self.error: Optional[str] = None

        self._ctx = None
        self._plot_ctx = None
        self._renderer = None

        self._layout = PlotLayout()
        # Something the next frame shows differently from the last one
        self._dirty = True
        # The main plots' x range: the plotter's (follow, step, a set range) or a mouse
        # navigation's. Applied to ImPlot on every frame.
        self._x_range: Optional[tuple[float, float]] = None
        self._plots: dict = {}
        # The main plots' width before a layout change: the first redraw after a split switch
        # runs before the new plots' first frame
        self._width_hint = 0
        # Split view: what the bottom row is given over the others (px), for its time labels,
        # so every plot area is the same height. Measured on the frames, as ImPlot sizes the
        # labels only when it draws them.
        self._labels_h = 0.0
        self.overview = CanvasPlot()
        # The REPLAY playhead the plotter set (ns), None outside REPLAY
        self._playhead_ns: Optional[int] = None
        # The playhead time the last frame drew (ns), None outside REPLAY
        self.drawn_playhead_ns: Optional[int] = None
        self._last_input_s = 0.0
        self._last_move_s = 0.0
        # The mouse moved over a shaded span: one frame once it rests, for the span's tooltip
        self._tooltip_pending = False
        # A right-drag's zoom: the plot pressed on and the (x, y) it scales around
        self._zoom_drag: Optional[tuple] = None
        # That drag has zoomed: its release doesn't open ImPlot's menu, as on pyqtgraph
        self._drag_zoomed = False
        self._last_paint_s = 0.0
        self._specs: dict = {}
        self._shade_colors: dict = {}
        self._background = (0.13, 0.13, 0.14, 1.0)
        # What the last frame drew: frames so far, points per series (by id), shaded spans, and
        # the overview region's rect in window pixels (x0, y0, x1, y1).
        self.frame_count = 0
        self.last_frame_points: dict[int, int] = {}
        self.last_frame_shaded = 0
        self.last_region_px: Optional[tuple[float, float, float, float]] = None

        self._window = _PlotWindow(self)
        # Names, not the host's bound methods, which would hold it strongly
        self._drag_handlers = {
            QEvent.Type.DragEnter: "dragEnterEvent",
            QEvent.Type.DragMove: "dragMoveEvent",
            QEvent.Type.Drop: "dropEvent",
        }
        self._window.installEventFilter(self)
        self._container = QWidget.createWindowContainer(self._window, self)
        self._container.setMinimumSize(100, 80)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self._container)

        # One frame later: a deferred frame (background cap), the frames after an input, a tooltip
        # Coarse, as a deferred frame can be a few ms late: precise timers are scarce on Windows
        # (plotter._PlotTicker). Qt makes its 16 ms linger frames precise by itself.
        self._frame_timer = QTimer(self)
        self._frame_timer.setSingleShot(True)
        self._frame_timer.timeout.connect(self._on_frame_timer)
        # The plotter ticks the canvas (TelemetryPlotter._schedule_tick), at most this often
        self._rate_hz = 60
        app = QGuiApplication.instance()
        self._app_active = app is None or app.applicationState() == Qt.ApplicationState.ApplicationActive
        if app is not None:
            app.applicationStateChanged.connect(self._on_app_state)

    # --- The plotter's side (PlotRenderer) ---

    def widget(self) -> QWidget:
        return self

    def activate(self):
        """Taken into use again after being kept hidden: the view starts over like a new canvas's."""
        self._x_range = None
        self._last_paint_s = 0.0
        self._reset_layout()

    def deactivate(self):
        for s in self._layout.series:
            if isinstance(s.drawn, _CanvasSeries):
                s.drawn = None

    def set_rate_hz(self, hz: int):
        """How often a moving plot redraws: the plot's update_freq."""
        self._rate_hz = max(1, hz)

    def _on_app_state(self, app_state):
        self._app_active = app_state == Qt.ApplicationState.ApplicationActive

    def effective_rate_hz(self) -> int:
        return self._rate_hz if self._app_active else min(self._rate_hz, _BACKGROUND_MAX_HZ)

    def rate_cap_hz(self) -> Optional[int]:
        return self.effective_rate_hz()

    def set_layout(self, layout: PlotLayout):
        """The canvas lays its plots out on each frame from the layout: their y ranges and
        shading start over."""
        self._layout = layout
        for s in layout.series:
            _drawn(s)
        self._reset_layout()

    def set_titles(self, titles: Sequence[str]):
        layout = self._layout
        self._layout = PlotLayout(layout.series, tuple(titles), layout.split, layout.overview, layout.region)
        self._dirty = True

    def plot_for(self, series: "SeriesContainer") -> CanvasPlot:
        """The plot `series` is drawn on: the shared one, or its own in split mode."""
        key = ("split", id(series)) if self._layout.split else "main"
        plot = self._plots.get(key)
        if plot is None:
            plot = self._plots[key] = CanvasPlot()
        return plot

    def overview_plot(self) -> Optional[CanvasPlot]:
        return self.overview if self._layout.overview else None

    def main_width_px(self) -> int:
        """The main plots' width at the last frame, 0 before the first."""
        for plot in self._plots.values():
            if plot.width_px:
                return plot.width_px
        return self._width_hint

    def plot_width_px(self, plot: CanvasPlot) -> int:
        return plot.width_px

    def y_range_ready(self, plot: CanvasPlot) -> bool:
        return True

    def y_view(self, plot: CanvasPlot) -> Optional[tuple[float, float]]:
        return plot.y_view

    def set_y_range(self, plot: CanvasPlot, lo: float, hi: float):
        plot.y_view = (lo, hi)
        self._dirty = True

    def set_shading(self, plot: CanvasPlot, spans: tuple):
        if spans != plot.shading:
            plot.shading = spans
            self._dirty = True

    def set_overview_x(self, lo: float, hi: float):
        self.overview.x_range = (lo, hi)
        self._dirty = True

    def overview_x_range(self) -> Optional[tuple[float, float]]:
        return self.overview.x_range

    def overview_region(self) -> Optional[tuple[float, float]]:
        # The region is drawn where the main plots' range is, on every frame
        return self._x_range if self._layout.overview else None

    def overview_drawn(self):
        pass

    def set_curve(self, series: "SeriesContainer", x: np.ndarray, y: np.ndarray, still: Optional[tuple]):
        """Every frame draws whole curves: `still` doesn't save anything here."""
        drawn = _drawn(series)
        drawn.x, drawn.y = x, y
        self._dirty = True

    def set_overview_curve(self, series: "SeriesContainer", x: np.ndarray, y: np.ndarray):
        drawn = _drawn(series)
        drawn.ov_x, drawn.ov_y = x, y
        self._dirty = True

    def clear_curves(self, series: Sequence["SeriesContainer"]):
        for s in series:
            drawn = s.drawn
            if isinstance(drawn, _CanvasSeries):
                drawn.x = drawn.y = drawn.ov_x = drawn.ov_y = None
        self._dirty = True

    def set_series_visible(self, series: "SeriesContainer", visible: bool):
        self._dirty = True  # shown or hidden on its next frame

    def set_playhead(self, ts_ns: Optional[int]):
        """Drawn on each frame: one when it moved."""
        self._playhead_ns = ts_ns
        if self.drawn_playhead_ns != ts_ns:
            self._dirty = True

    def set_time_labels(self, shown: bool):
        """The bottom plot always labels its time axis: ImPlot's labels cost little."""

    def present(self):
        self.flush()

    def mark_dirty(self):
        self._dirty = True

    def flush(self):
        """Presents what changed since the last frame, if anything did."""
        if self._dirty:
            self.request_frame()

    def request_frame(self):
        """A frame now, or as soon as the background cap allows."""
        if self._renderer is None or not self.isVisible():
            return  # the expose that starts GL, or the next show, draws it
        wait_s = self._frame_wait_s()
        if wait_s <= 0:
            self._window.update()
        elif not self._frame_timer.isActive():
            self._frame_timer.start(max(1, int(wait_s * 1000)))

    def _frame_wait_s(self) -> float:
        if self._app_active:
            return 0.0
        return self._last_paint_s + 1.0 / _BACKGROUND_MAX_HZ - time.perf_counter()

    def _on_frame_timer(self):
        now = time.perf_counter()
        lingering = now - self._last_input_s < _INPUT_LINGER_S
        if self._dirty or lingering:
            self.request_frame()
        if self._frame_timer.isActive():
            return  # a deferred frame
        if lingering:
            self._frame_timer.start(_LINGER_FRAME_MS)
        elif self._tooltip_pending:
            wait_s = self._last_move_s + _TOOLTIP_DELAY_S - now
            if wait_s <= 0:
                self._tooltip_pending = False
                self.request_frame()
            else:
                self._frame_timer.start(max(1, int(wait_s * 1000)))

    def is_idle(self) -> bool:
        """Draws nothing until the plotter or the user changes something."""
        return not self._dirty and not self._frame_timer.isActive()

    def _reset_layout(self):
        """Series, split or overview changed: the plots' ranges and states start over."""
        self._width_hint = self.main_width_px()
        self._plots.clear()
        self.overview = CanvasPlot()
        # A zoom drag's plot is gone
        self._zoom_drag = None
        self._drag_zoomed = False
        self._dirty = True

    def set_x_range(self, start_s: float, end_s: float, region: bool = False):
        """Shows [start_s, end_s] from the next frame on, the overview's region with it."""
        if self._x_range != (start_s, end_s):
            self._x_range = (start_s, end_s)
            self._dirty = True

    def view_range(self) -> Optional[tuple[float, float]]:
        return self._x_range

    def shutdown(self):
        """Frees the GL objects and ImGui contexts. The canvas is unusable afterwards."""
        self._frame_timer.stop()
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
        self.request_frame()

    def hideEvent(self, event):
        self._frame_timer.stop()
        super().hideEvent(event)

    # --- GL / ImGui ---

    def _use(self):
        from imgui_bundle import imgui, implot

        imgui.set_current_context(self._ctx)
        implot.set_current_context(self._plot_ctx)

    def _fail(self, reason: str):
        self.error = reason
        self._renderer = None
        QTimer.singleShot(0, self, lambda: self._host.on_renderer_failed(self, reason))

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
            self._dirty = True
        except Exception as exc:
            self._fail(f"{type(exc).__name__}: {exc}")

    def _apply_style(self, imgui, implot):
        imgui.style_colors_dark()
        implot.style_colors_dark()
        style = imgui.get_style()
        style.window_rounding = 0.0
        style.window_border_size = 0.0
        # As pyqtgraph (antialias=False): hard-edged curves, and fewer vertices for each line
        style.anti_aliased_lines = False
        style.anti_aliased_fill = False
        self._background = _PG_BACKGROUND
        style.set_color_(imgui.Col_.window_bg, imgui.ImVec4(*self._background))
        style.set_color_(imgui.Col_.border, imgui.ImVec4(*_CLEAR))

        plot_style = implot.get_style()
        for slot, color in (
            (implot.Col_.frame_bg, _PG_BACKGROUND),
            (implot.Col_.plot_bg, _PG_BACKGROUND),
            # pyqtgraph has axis lines on the left and bottom only: _draw_axis_lines draws them
            (implot.Col_.plot_border, _CLEAR),
            (implot.Col_.legend_bg, _CLEAR),
            (implot.Col_.legend_border, _CLEAR),
            (implot.Col_.legend_text, _PG_FOREGROUND),
            (implot.Col_.title_text, _PG_FOREGROUND),
            (implot.Col_.axis_text, _PG_FOREGROUND),
            (implot.Col_.axis_tick, _PG_FOREGROUND),
            (implot.Col_.axis_grid, _PG_GRID),
        ):
            plot_style.set_color_(slot, imgui.ImVec4(*color))
        plot_style.use_local_time = True
        plot_style.use24_hour_clock = True

        import imgui_bundle

        font_path = os.path.join(os.path.dirname(imgui_bundle.__file__), _FONT_FILE)
        if os.path.exists(font_path):
            # As big as the Qt font pyqtgraph draws its axes with: Qt's size is the em, ImGui's the
            # line height (Droid Sans' and Segoe UI's capitals are within 2% at the same em).
            pixel_size = QFontInfo(self._host.font()).pixelSize() or 13
            size = pixel_size * _line_height_per_em(font_path)
            # Glyphs on whole pixels, as Qt's hinting puts them: ImGui's default subpixel
            # placement smears small text over two pixel columns, at 100% scaling too.
            config = imgui.ImFontConfig()
            config.pixel_snap_h = True
            config.oversample_h = 1
            config.oversample_v = 1
            imgui.get_io().fonts.add_font_from_file_ttf(font_path, size, config)

    def _paint(self):
        if self._renderer is None:
            return
        try:
            self._draw()
        except Exception as exc:
            self._host.log_exception("ImPlot frame failed", exc)
            self._fail(f"{type(exc).__name__}: {exc}")
            return
        # What the frame changed itself (a navigation's data, a y range): shown on the next one
        self.flush()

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
        self.last_frame_shaded = 0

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
        from imgui_bundle import imgui, implot

        layout = self._layout
        if not layout.series:
            imgui.text_disabled("Drop modules here to plot them.")
            return

        playhead_ns = self.drawn_playhead_ns = self._playhead_ns
        playhead = np.array([playhead_ns / 1_000_000_000], dtype=np.float64) if playhead_ns is not None else None
        tooltip_ok = now - self._last_move_s >= _TOOLTIP_DELAY_S

        toggles: list["SeriesContainer"] = []
        avail_y = imgui.get_content_region_avail().y
        overview_h = min(_OVERVIEW_MAX_HEIGHT, max(_OVERVIEW_MIN_HEIGHT, avail_y * 0.25))
        if layout.split and any(s.visible for s in layout.series):
            # Subplots align their rows' y axes themselves, and ending them ends any aligned group
            # around them: the overview is their first row instead
            self._draw_split(playhead, toggles, tooltip_ok, overview_h if layout.overview else 0.0, avail_y)
        else:
            # The overview's and the main plot's y axes as wide as each other, so their time axes
            # line up (pyqtgraph gives every left axis the same width)
            aligned = implot.begin_aligned_plots("##align")
            try:
                if layout.overview:
                    self._draw_overview(overview_h, playhead, tooltip_ok)
                if layout.split:
                    imgui.text_disabled("Every channel is hidden: pick some under Channels.")
                else:
                    self._draw_shared(playhead, toggles, tooltip_ok)
            finally:
                if aligned:
                    implot.end_aligned_plots()

        if toggles:
            # toggle_series redraws the plot: not from inside a frame.
            host = self._host
            QTimer.singleShot(0, lambda: [host.toggle_series(s, not s.visible) for s in toggles])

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

    def _shade_color(self, loading: bool) -> int:
        color = self._shade_colors.get(loading)
        if color is None:
            from imgui_bundle import imgui

            r, g, b, a = LOADING_BRUSH if loading else NO_DATA_BRUSH
            color = imgui.color_convert_float4_to_u32(imgui.ImVec4(r / 255, g / 255, b / 255, a / 255))
            self._shade_colors[loading] = color
        return color

    def _draw_shading(self, plot: CanvasPlot, tooltip_ok: bool):
        """The plot's no-data and loading spans, behind its curves (items draw in call order)."""
        if not plot.shading:
            return
        from imgui_bundle import imgui, implot

        limits = implot.get_plot_limits()
        x_lo, x_hi, y_lo, y_hi = limits.x.min, limits.x.max, limits.y.min, limits.y.max
        draw_list = implot.get_plot_draw_list()
        implot.push_plot_clip_rect()
        try:
            for lo, hi, loading in plot.shading:
                lo, hi = max(lo, x_lo), min(hi, x_hi)
                if hi <= lo:
                    continue
                draw_list.add_rect_filled(
                    implot.plot_to_pixels(lo, y_hi), implot.plot_to_pixels(hi, y_lo), self._shade_color(loading)
                )
                self.last_frame_shaded += 1
        finally:
            implot.pop_plot_clip_rect()
        if tooltip_ok and implot.is_plot_hovered():
            mouse_x = implot.get_plot_mouse_pos().x
            for lo, hi, loading in reversed(plot.shading):
                if lo <= mouse_x <= hi:
                    imgui.set_tooltip(LOADING_TOOLTIP if loading else NO_DATA_TOOLTIP)
                    break

    def _setup_main(self, plot: CanvasPlot, bottom: bool, legend: bool):
        """Axes of a main plot: time on x (tick labels only on the bottom one, like pyqtgraph's
        split view), a y grid only, the canvas' x range and the plot's y range."""
        from imgui_bundle import implot

        x_flags = implot.AxisFlags_.no_grid_lines
        if not bottom:
            x_flags |= implot.AxisFlags_.no_tick_labels
        implot.setup_axis(implot.ImAxis_.x1, None, x_flags)
        implot.setup_axis_scale(implot.ImAxis_.x1, implot.Scale_.time)
        self._apply_limits(plot, self._x_range)
        if legend:
            implot.setup_legend(implot.Location_.north_west)

    def _apply_limits(self, plot: CanvasPlot, x_range: Optional[tuple[float, float]]):
        """Hands ImPlot the ranges the plotter set, on the frames they changed only: limits set
        with Cond_.always lock the axis against the mouse for that frame. A plot not drawn last
        frame (new, or back after a layout change) gets them again, as ImPlot kept its own."""
        from imgui_bundle import imgui, implot

        fresh = plot.seen_frame != self.frame_count - 1
        plot.seen_frame = self.frame_count
        if x_range is not None and (fresh or plot.x_applied != x_range):
            implot.setup_axis_limits(implot.ImAxis_.x1, x_range[0], x_range[1], imgui.Cond_.always)
            plot.x_applied = x_range
        if plot.y_view is not None and (fresh or plot.y_applied != plot.y_view):
            implot.setup_axis_limits(implot.ImAxis_.y1, plot.y_view[0], plot.y_view[1], imgui.Cond_.always)
            plot.y_applied = plot.y_view

    def _after_setup(self, plot: CanvasPlot):
        """Right after setup_finish, where ImPlot has applied this frame's input: a pan, zoom or
        fit the user made is handed to the plotter, which stops following and draws that range,
        as pyqtgraph's sigRangeChangedManually does."""
        from imgui_bundle import imgui, implot

        limits = implot.get_plot_limits()
        size = implot.get_plot_size()
        plot.width_px, plot.height_px = int(size.x), int(size.y)
        _draw_axis_lines()
        x_now = (limits.x.min, limits.x.max)
        y_now = (limits.y.min, limits.y.max)
        if self._drag_zoom(plot, x_now, y_now):
            return
        moved_x = self._x_range is not None and _differs(x_now, self._x_range)
        moved_y = plot.y_view is not None and _differs(y_now, plot.y_view)
        if not (moved_x or moved_y):
            return
        by_user = implot.is_plot_hovered() or any(imgui.is_mouse_down(b) for b in (0, 1, 2))
        if not by_user:
            return
        plot.y_view = plot.y_applied = y_now
        if moved_x:
            self._x_range = plot.x_applied = x_now
        self._host.on_user_range_changed()

    def _drag_zoom(self, plot: CanvasPlot, x_now: tuple, y_now: tuple) -> bool:
        """pyqtgraph's right-drag: scales the plot around the point pressed on, right and up
        zooming in. ImPlot's own right-drag (a box select) is off on the main plots. The new
        ranges are applied on the next frame, as only setup can set them."""
        from imgui_bundle import imgui, implot

        if imgui.is_mouse_clicked(1) and implot.is_plot_hovered():
            mouse = implot.get_plot_mouse_pos()
            self._zoom_drag = (plot, mouse.x, mouse.y)
        drag = self._zoom_drag
        if drag is None or drag[0] is not plot:
            return False
        if not imgui.is_mouse_down(1):
            self._zoom_drag = None
            self._drag_zoomed = False
            return False
        delta = imgui.get_io().mouse_delta
        if not (delta.x or delta.y) or not (math.isfinite(delta.x) and math.isfinite(delta.y)):
            return False
        _, center_x, center_y = drag
        scale_x = _DRAG_ZOOM_BASE**-delta.x
        scale_y = _DRAG_ZOOM_BASE**delta.y
        self._x_range = (center_x + (x_now[0] - center_x) * scale_x, center_x + (x_now[1] - center_x) * scale_x)
        plot.y_view = (center_y + (y_now[0] - center_y) * scale_y, center_y + (y_now[1] - center_y) * scale_y)
        self._dirty = True
        self._drag_zoomed = True
        self._host.on_user_range_changed()
        return True

    def _main_flags(self, flags: int) -> int:
        """A main plot's flags: no box select, as a right-drag zooms instead, and no menu on
        the release that ends a zoom."""
        from imgui_bundle import implot

        flags |= implot.Flags_.no_box_select
        if self._drag_zoomed:
            flags |= implot.Flags_.no_menus
        return flags

    def _plot_series(self, series: "SeriesContainer", label: str, toggles: list, legend: bool):
        from imgui_bundle import imgui, implot

        spec = self._spec(series.color)
        implot.hide_next_item(not series.visible, imgui.Cond_.always)
        drawn = series.drawn
        x, y = (drawn.x, drawn.y) if drawn is not None else (None, None)
        if series.visible and x is not None:
            implot.plot_line(label, x, y, spec)
            self.last_frame_points[id(series)] = len(x)
        else:
            # Hidden: still a legend entry, to show it again
            implot.plot_line(label, _EMPTY, _EMPTY, spec)
        if legend and implot.is_legend_entry_hovered(label) and imgui.is_mouse_clicked(0):
            toggles.append(series)

    def _draw_shared(self, playhead, toggles: list, tooltip_ok: bool):
        from imgui_bundle import imgui, implot

        series_list = self._layout.series
        titles = self._layout.titles
        # pyqtgraph adds a legend only for more than one series
        legend = len(series_list) > 1
        flags = self._main_flags(0 if legend else implot.Flags_.no_legend)
        plot = self.plot_for(series_list[0])
        if not implot.begin_plot("##main", imgui.ImVec2(-1, -1), flags):
            return
        try:
            self._setup_main(plot, bottom=True, legend=legend)
            implot.setup_finish()
            self._after_setup(plot)
            self._draw_shading(plot, tooltip_ok)
            labels = [f"{title}##{index}" for index, title in enumerate(titles)]
            if legend:
                # The legend lists items in the order they're first given: channel 0 first
                for series, label in zip(series_list, labels):
                    implot.hide_next_item(not series.visible, imgui.Cond_.always)
                    implot.plot_line(label, _EMPTY, _EMPTY, self._spec(series.color))
            # Drawn last to first: channel 0 on top, where pyqtgraph's z values put it
            for series, label in reversed(list(zip(series_list, labels))):
                self._plot_series(series, label, toggles, legend)
            if playhead is not None:
                implot.plot_inf_lines("##playhead", playhead, self._spec("__playhead__", playhead=True))
        finally:
            implot.end_plot()

    def _draw_split(self, playhead, toggles: list, tooltip_ok: bool, overview_h: float, avail_y: float):
        """One plot per shown series, under the overview when overview_h isn't 0."""
        from imgui_bundle import imgui, implot

        titles = self._layout.titles
        visible = [(i, s) for i, s in enumerate(self._layout.series) if s.visible]
        rows = len(visible) + (1 if overview_h else 0)
        labels_h = self._labels_h if len(visible) > 1 else 0.0
        each = max(1.0, (avail_y - overview_h - labels_h) / len(visible))
        row_ratios = [each] * len(visible)
        row_ratios[-1] += labels_h
        if overview_h:
            row_ratios.insert(0, overview_h)
        ratios = implot.SubplotsRowColRatios(row_ratios=row_ratios, col_ratios=[1.0])
        heights = []
        if not implot.begin_subplots("##split", rows, 1, imgui.ImVec2(-1, -1), implot.SubplotFlags_.no_resize, ratios):
            return
        try:
            if overview_h:
                self._draw_overview(overview_h, playhead, tooltip_ok)
            last = len(visible) - 1
            for row, (index, series) in enumerate(visible):
                plot = self.plot_for(series)
                title = titles[index]
                if not implot.begin_plot(f"{title}##{index}", flags=self._main_flags(implot.Flags_.no_legend)):
                    continue
                try:
                    self._setup_main(plot, bottom=row == last, legend=False)
                    implot.setup_finish()
                    self._after_setup(plot)
                    heights.append(plot.height_px)
                    self._draw_shading(plot, tooltip_ok)
                    self._plot_series(series, f"{title}##{index}", toggles, legend=False)
                    if playhead is not None:
                        implot.plot_inf_lines("##playhead", playhead, self._spec("__playhead__", playhead=True))
                finally:
                    implot.end_plot()
        finally:
            implot.end_subplots()
        if len(heights) > 1 and len(heights) == len(visible):
            short_by = heights[0] - heights[-1]
            # ImPlot rounds its row split to whole pixels: a 1 px difference would flip back and
            # forth, redrawing every frame
            if abs(short_by) >= 2:
                self._labels_h = max(0.0, self._labels_h + short_by)
                self._dirty = True

    def _draw_overview(self, height: float, playhead, tooltip_ok: bool):
        """Every series' whole history, with the main view's range on it as a draggable rect. Its
        ranges follow the data and the view only: mouse input is off, as on pyqtgraph's."""
        from imgui_bundle import imgui, implot

        ov = self.overview
        flags = (
            implot.Flags_.no_legend
            | implot.Flags_.no_menus
            | implot.Flags_.no_box_select
            | implot.Flags_.no_inputs
            | implot.Flags_.no_title
        )
        if not implot.begin_plot("##overview", imgui.ImVec2(-1, height), flags):
            return
        try:
            x_flags = implot.AxisFlags_.no_grid_lines
            if ov.x_range is None:
                x_flags |= implot.AxisFlags_.auto_fit
            implot.setup_axis(implot.ImAxis_.x1, None, x_flags)
            implot.setup_axis(implot.ImAxis_.y1, None, implot.AxisFlags_.no_grid_lines)
            implot.setup_axis_scale(implot.ImAxis_.x1, implot.Scale_.time)
            if ov.x_range is not None:
                implot.setup_axis_limits(implot.ImAxis_.x1, ov.x_range[0], ov.x_range[1], imgui.Cond_.always)
            if ov.y_view is not None:
                implot.setup_axis_limits(implot.ImAxis_.y1, ov.y_view[0], ov.y_view[1], imgui.Cond_.always)
            implot.setup_finish()
            ov.width_px = int(implot.get_plot_size().x)
            _draw_axis_lines()

            self._draw_shading(ov, tooltip_ok)
            # Channel 0 on top, as on the main plot
            for index, series in reversed(list(enumerate(self._layout.series))):
                drawn = series.drawn
                if series.visible and drawn is not None and drawn.ov_x is not None:
                    implot.plot_line(f"##ov{index}", drawn.ov_x, drawn.ov_y, self._spec(series.color))
            if playhead is not None:
                implot.plot_inf_lines("##playhead", playhead, self._spec("__playhead__", playhead=True))

            view = self._x_range
            if view is not None:
                limits = implot.get_plot_limits()
                top_left = implot.plot_to_pixels(view[0], limits.y.max)
                bottom_right = implot.plot_to_pixels(view[1], limits.y.min)
                self.last_region_px = (top_left.x, top_left.y, bottom_right.x, bottom_right.y)
                changed, x1, _y1, x2, _y2 = implot.drag_rect(
                    0,
                    view[0],
                    limits.y.min,
                    view[1],
                    limits.y.max,
                    imgui.ImVec4(*_REGION_RGBA),
                    implot.DragToolFlags_.no_fit,
                )[:5]
                if changed:
                    # Moving the region browses, like dragging pyqtgraph's
                    self._host.on_user_region_changed(min(x1, x2), max(x1, x2))
        finally:
            implot.end_plot()

    # --- Input ---

    def _note_input(self, moved: bool = False):
        now = time.perf_counter()
        self._last_input_s = now
        if moved:
            self._last_move_s = now
            self._tooltip_pending = any(plot.shading for plot in (*self._plots.values(), self.overview))
        self.request_frame()
        # The linger frames, then one when a tooltip may show
        if not self._frame_timer.isActive():
            self._frame_timer.start(_LINGER_FRAME_MS)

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
            self._note_input(moved=True)

    def _mouse_button(self, event, down: bool):
        io = self._io()
        button = _MOUSE_BUTTONS.get(event.button())
        if io is None or button is None:
            return
        self._modifiers(io, event)
        pos = event.position()
        io.add_mouse_pos_event(pos.x(), pos.y())
        io.add_mouse_button_event(button, down)
        self._note_input(moved=True)

    def _wheel(self, event):
        io = self._io()
        if io is None:
            return
        self._modifiers(io, event)
        delta = event.angleDelta()
        io.add_mouse_wheel_event(delta.x() / 120.0, delta.y() / 120.0)
        self._note_input(moved=True)

    def _leave(self):
        io = self._io()
        if io is not None:
            io.add_mouse_pos_event(-math.inf, -math.inf)
            self._note_input(moved=True)

    def eventFilter(self, watched, event):
        # Modules dragged from the tree land on the native GL window, not on the plotter widget.
        if watched is self._window:
            handler = self._drag_handlers.get(event.type())
            if handler is not None:
                getattr(self._host, handler)(event)
                return True
        return False
