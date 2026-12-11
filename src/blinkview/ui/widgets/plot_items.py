# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""pyqtgraph items of the TelemetryPlotter (ui/widgets/plotter.py). Imported when a plot is built,
as pyqtgraph itself is."""

import math
import weakref

import numpy as np
import pyqtgraph as pg
from pyqtgraph import functions as fn
from qtpy.QtCore import QRectF, Qt
from qtpy.QtGui import QPainter, QPainterPath, QPen, QPicture, QTransform
from qtpy.QtWidgets import QGraphicsItem

# Room around a repainted tail, in pixels: a 1 px pen, its half-pixel end caps, and the line
# Qt's stroker draws from the last point it drew when the points before were under a pixel apart
TAIL_REPAINT_MARGIN_PX = 3.0


class LiveCurveItem(pg.PlotCurveItem):
    """A curve whose newest points change while the rest stays: set_live_data() repaints only the
    rect of its tail, where setData() repaints the whole curve. Two items (a finished part and a
    tail) can't look the same as one curve: Qt's cosmetic stroker extends each path's ends by half
    a pixel and carries its dropout state from segment to segment, so their joint drew pixels one
    path doesn't (37 of 200 random joints). This item keeps one path, joined from the finished
    part's path, built once, and the tail's, the same elements arrayToQPath gives for the whole
    curve.

    While live, its bounding rect holds still (the data's, grown to the view and to the right
    edge the caller gives): a changed bounding rect makes Qt repaint the whole item."""

    # Set by set_live_data, cleared by setData: (key, points in the finished part, its path)
    _live = None
    _live_rect = None
    # Data rect of the tail last drawn, from the finished part's last point on
    _tail_rect = None
    _live_right = 0.0

    def setData(self, *args, **kwargs):
        if self._live is not None:
            self.prepareGeometryChange()
            self._live = self._live_rect = self._tail_rect = None
        super().setData(*args, **kwargs)

    def live_points(self) -> int:
        """Points of the finished part while live, else 0."""
        return 0 if self._live is None else self._live[1]

    def set_live_data(self, x: np.ndarray, y: np.ndarray, k: int, key, right: float):
        """Sets the curve to x, y, whose first `k` points (2 <= k <= len(x) - 2) are finished:
        kept, with only the tail after them repainted, while `key` is the one they were set
        with and the curve held before starts with the same `k` points. `right`: the newest time
        the caller expects in the view, the bounding rect's right edge. x, y are held as given,
        like setData's."""
        live = self._live
        old_x, old_y = self.xData, self.yData
        keep = (
            live is not None
            and live[0] == key
            and live[1] == k
            and old_x is not None
            and len(old_x) >= k
            and np.array_equal(old_x[:k], x[:k])
            and np.array_equal(old_y[:k], y[:k], equal_nan=True)
        )
        finite_check = not self.opts["skipFiniteCheck"]
        if keep:
            static_path = live[2]
        else:
            static_path = fn.arrayToQPath(x[:k], y[:k], finiteCheck=finite_check)
        path = QPainterPath(static_path)
        path.connectPath(fn.arrayToQPath(x[k:], y[k:], finiteCheck=finite_check))
        tail_rect = _data_rect(x[k - 1 :], y[k - 1 :])

        if keep and _holds(self._live_rect, tail_rect):
            self._set_arrays(x, y, path)
            dirty = tail_rect.united(self._tail_rect)
            self._tail_rect = tail_rect
            px, py = self._pixel_size()
            margin_x, margin_y = px * TAIL_REPAINT_MARGIN_PX, py * TAIL_REPAINT_MARGIN_PX
            self.update(dirty.adjusted(-margin_x, -margin_y, margin_x, margin_y))
            return

        self.prepareGeometryChange()
        self._set_arrays(x, y, path)
        self._live = (key, k, static_path)
        self._live_right = right
        self._tail_rect = tail_rect
        self._live_rect = self._grown_rect()
        self.update()

    def boundingRect(self):
        if self._live_rect is not None:
            return self._live_rect
        return super().boundingRect()

    def viewTransformChanged(self):
        # The rect's pixel padding and the view it is grown to change with the view
        super().viewTransformChanged()
        if self._live is not None:
            self._live_rect = self._grown_rect()

    def _set_arrays(self, x, y, path):
        """What PlotCurveItem.updateData sets for new data, with the path already built."""
        self.xData = x.view(np.ndarray)
        self.yData = y.view(np.ndarray)
        self.invalidateBounds()
        self.path = path
        self.fillPath = None
        self._fillPathList = None
        self._mouseShape = None
        self._lineSegmentsRendered = False

    def _grown_rect(self) -> QRectF:
        self._live_rect = None
        rect = super().boundingRect()
        vb = self.getViewBox()
        if vb is not None:
            rect = rect.united(vb.viewRect())
        if rect.right() < self._live_right:
            rect.setRight(self._live_right)
        return rect

    def _pixel_size(self) -> tuple:
        """Data units per pixel along x and y (0 before the item is in a view)."""
        px, py = self.pixelVectors()
        try:
            return (0.0 if px is None else px.length()), (0.0 if py is None else py.length())
        except OverflowError:
            return 0.0, 0.0


def _holds(outer: QRectF, inner: QRectF) -> bool:
    """QRectF.contains, also for an `inner` of zero height (a flat tail), which it rejects."""
    return (
        outer.left() <= inner.left()
        and inner.right() <= outer.right()
        and outer.top() <= inner.top()
        and inner.bottom() <= outer.bottom()
    )


def _data_rect(x: np.ndarray, y: np.ndarray) -> QRectF:
    """The rect the points span (NaN y left out)."""
    x_lo, x_hi = float(np.min(x)), float(np.max(x))
    finite = y[np.isfinite(y)]
    if finite.size:
        y_lo, y_hi = float(finite.min()), float(finite.max())
    else:
        y_lo = y_hi = 0.0
    return QRectF(x_lo, y_lo, x_hi - x_lo, y_hi - y_lo)


class GridAxisItem(pg.AxisItem):
    """A y axis whose grid lines (setGrid) are drawn by a child item, _GridLines, instead of
    being part of the axis' own picture. With them the axis spans the whole plot, so its cached
    pixmap (_show_y_grid in plotter.py) was a plot-sized one, blitted with alpha on every repaint
    of the plot: ~1.3 ms a tick at 15 Hz on a 4K plot (wiki:reports/plot-scroll-profile).
    Uncached it replayed its labels' text on every repaint, ~3 ms a plot
    (wiki:findings/blinkview/py-plotter-y-grid-uncached-axis-repaint-cost.md). Now the cache
    holds the labels' strip only, and the few lines are filled as they are, each a rect of the
    pixels Qt would stroke for it.

    The lines are pyqtgraph's own: generateDrawSpecs works out the grid's tick lines as for a
    grid it draws itself, and hands them to the child item, in the axis' coordinates."""

    # Set before AxisItem.__init__ clears the picture the first time
    _grid_lines = None
    _grid_specs = ()

    def __init__(self, orientation="left", **kwargs):
        super().__init__(orientation, **kwargs)
        self._grid_lines = _GridLines(self)

    # pyqtgraph clears the picture wherever the axis' drawing changes (range, size, style, pen,
    # ticks): the grid lines are redrawn with it
    @property
    def picture(self):
        return self._axis_picture

    @picture.setter
    def picture(self, picture):
        self._axis_picture = picture
        if picture is None and self._grid_lines is not None:
            self._grid_lines.follow_axis()

    def grid_specs(self) -> list:
        """(pen, start, end) of each grid line, in the axis' coordinates."""
        self._build_picture()
        return self._grid_specs

    def paint(self, p, opt, widget):
        self._build_picture()
        self.picture.play(p)

    def _build_picture(self):
        """AxisItem.paint's picture: the grid lines' item may need them first."""
        if self.picture is not None:
            return
        picture = QPicture()
        painter = QPainter(picture)
        try:
            if self.style["tickFont"]:
                painter.setFont(self.style["tickFont"])
            specs = self.generateDrawSpecs(painter)
            if specs is not None:
                self.drawPicture(painter, *specs)
        finally:
            painter.end()
        self._axis_picture = picture

    def generateDrawSpecs(self, p):
        specs = super().generateDrawSpecs(p)
        if specs is None or not self._grid_shown():
            self._grid_specs = ()
            return specs
        axis_spec, tick_specs, text_specs = specs
        self._grid_specs = tick_specs
        return axis_spec, [], text_specs

    def boundingRect(self):
        if not self._grid_shown():
            return super().boundingRect()
        # The rect pyqtgraph gives an axis with a grid, without the view: the two share their
        # extent along the axis, so the labels it lets through are the same
        return self.mapRectFromParent(self.geometry())

    def grid_rect(self) -> QRectF:
        """The rect pyqtgraph gives an axis with a grid: its own and the view's."""
        view = self.linkedView()
        rect = self.mapRectFromParent(self.geometry())
        if view is None:
            return rect
        return rect | view.mapRectToItem(self, view.boundingRect())

    def _grid_shown(self) -> bool:
        return self.grid is not False and self.linkedView() is not None


class _GridLines(QGraphicsItem):
    """The grid lines of a GridAxisItem, a child of it: drawn after it, over the view, as
    pyqtgraph draws an axis' grid. Clipped to the rect the axis' cached pixmap covered: the
    axis' and the view's, and the pixel around them where Qt puts a line on their edge."""

    def __init__(self, axis: GridAxisItem):
        super().__init__(axis)
        self._axis = weakref.ref(axis)
        self._rect = QRectF()
        # What paint fills for the axis' grid specs at a device transform, and that key
        self._fills = []
        self._fills_key = None

    def follow_axis(self):
        """The axis' drawing changed: repaint, over the rect the axis spans now."""
        axis = self._axis()
        if axis is None:
            return
        rect = axis.grid_rect().adjusted(-1, -1, 1, 1) if axis._grid_shown() else QRectF()
        if rect != self._rect:
            self.prepareGeometryChange()
            self._rect = rect
        self.update()

    def boundingRect(self):
        return self._rect

    def paint(self, p, opt, widget=None):
        axis = self._axis()
        if axis is None:
            return
        specs = axis.grid_specs()
        if not specs:
            return
        p.setRenderHint(QPainter.RenderHint.Antialiasing, False)
        p.setClipRect(self._rect.toAlignedRect(), Qt.ClipOperation.IntersectClip)
        to_device = p.deviceTransform()
        key = (specs, to_device)
        if self._fills_key is None or self._fills_key[0] is not specs or self._fills_key[1] != to_device:
            self._fills = _line_fills(specs, to_device)
            self._fills_key = key
        for rect, color, pen, start, end in self._fills:
            if rect is not None:
                p.fillRect(rect, color)
            else:
                p.setPen(pen)
                p.drawLine(start, end)


def _line_fills(specs, to_device: QTransform) -> list:
    """(rect, color, None, None, None) to fill for each grid line, or (None, None, pen, start,
    end) to stroke one that isn't a horizontal hairline.

    The rect holds the pixels Qt's aliased stroker gives a horizontal hairline. The stroker
    blends them one by one: ~1.2 ms a repaint for a 4K plot's lines (wiki:reports/plot-step-tail),
    more than the blit of the plot-sized pixmap they replace. Filled, ~0.05 ms."""
    from_device, invertible = to_device.inverted()
    plain = invertible and to_device.type() in _NO_ROTATION
    fills = []
    for pen, start, end in specs:
        a, b = to_device.map(start), to_device.map(end)
        if plain and a.y() == b.y() and _hairline(pen):
            left = math.floor(min(a.x(), b.x()))
            width = math.floor(max(a.x(), b.x())) - left + 1
            rect = from_device.mapRect(QRectF(left, math.floor(a.y()), width, 1))
            fills.append((rect, pen.color(), None, None, None))
        else:
            fills.append((None, None, pen, start, end))
    return fills


_NO_ROTATION = (
    QTransform.TransformationType.TxNone,
    QTransform.TransformationType.TxTranslate,
    QTransform.TransformationType.TxScale,
)


def _hairline(pen: QPen) -> bool:
    """A solid pen one device pixel wide, whatever the painter's transform."""
    return (
        pen.style() == Qt.PenStyle.SolidLine
        and pen.brush().style() == Qt.BrushStyle.SolidPattern
        and (pen.widthF() == 0 or (pen.isCosmetic() and pen.widthF() == 1))
    )


class TimeAxisItem(pg.DateAxisItem):
    """A main plot's time axis. While its tick marks are hidden (hide_ticks), along with its
    labels, it draws its line only and a new range just stores it: a scrolling view's range
    changes on every redraw, and DateAxisItem worked out its ticks for each one, ~0.5 ms a tick
    at 15 Hz (wiki:reports/plot-scroll-profile), for marks a reader can't place in time without
    labels. Its height stays pyqtgraph's for hidden labels, so they come back as before. A grid,
    which the ticks draw, keeps them."""

    _ticks_hidden = False

    def hide_ticks(self, hidden: bool):
        if hidden == self._ticks_hidden:
            return
        self._ticks_hidden = hidden
        self.picture = None
        self.update()

    def _line_only(self) -> bool:
        return self._ticks_hidden and not self.style["showValues"] and self.grid is False

    def setRange(self, mn: float, mx: float):
        if not self._line_only():
            super().setRange(mn, mx)
            return
        if not (math.isfinite(mn) and math.isfinite(mx)):
            raise ValueError(f"Not setting range to [{mn}, {mx}]")
        # The line doesn't depend on it: the picture stays, for the ticks shown again
        self.range = [mn, mx]

    def generateDrawSpecs(self, p):
        if not self._line_only():
            return super().generateDrawSpecs(p)
        # Given tick levels, none, are used instead of working them out
        levels = self._tickLevels
        self._tickLevels = []
        try:
            return super().generateDrawSpecs(p)
        finally:
            self._tickLevels = levels
