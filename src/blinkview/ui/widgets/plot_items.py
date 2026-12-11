# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""pyqtgraph items of the TelemetryPlotter (ui/widgets/plotter.py). Imported when a plot is built,
as pyqtgraph itself is."""

import numpy as np
import pyqtgraph as pg
from pyqtgraph import functions as fn
from qtpy.QtCore import QRectF
from qtpy.QtGui import QPainterPath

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
