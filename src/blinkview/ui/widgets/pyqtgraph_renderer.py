# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryPlotter drawn with pyqtgraph: the default renderer (plot_renderer.PlotRenderer).

A GraphicsLayoutWidget with the overview on top and one shared main plot, or one per series in
split view. Most of what is here keeps pyqtgraph's repaints cheap at 15-60 Hz
(wiki:reports/plot-scroll-profile, wiki:reports/plot-step-tail): one paint per tick (present()),
the live tail of a Step follow (LiveCurveItem), the y grid filled instead of stroked
(GridAxisItem), the hidden time axis' ticks left out (TimeAxisItem), and the overview's region
moved only on steps and overview redraws."""

from __future__ import annotations

import math
import weakref
from typing import TYPE_CHECKING, Callable, Optional, Sequence

import numpy as np
import pyqtgraph as pg
from qtpy.QtCore import Qt
from qtpy.QtWidgets import QGraphicsItem

from blinkview.ui.widgets.plot_items import GridAxisItem, LiveCurveItem, TimeAxisItem
from blinkview.ui.widgets.plot_renderer import (
    LOADING_BRUSH,
    LOADING_TOOLTIP,
    NO_DATA_BRUSH,
    NO_DATA_TOOLTIP,
    PLAYHEAD_RGB,
    RENDERER_PYQTGRAPH,
    PlotLayout,
)

if TYPE_CHECKING:
    from blinkview.ui.widgets.plot_renderer import PlotHost
    from blinkview.ui.widgets.plotter import SeriesContainer

# Between a step follow's steps the view holds still and only the newest rows change: each curve
# keeps its finished part, set again only when it has to change, and repaints only the rect of
# its tail, the newest points (plot_items.LiveCurveItem). A whole-curve repaint was most of a
# Step 15 Hz tick on a 4K plot (wiki:reports/plot-scroll-profile). The cut moves on a grid of
# this share of the view, 1-2 grid steps behind the newest point: the tail holds 1-2 % of the
# curve, and the finished part is set again about every 9 redraws of a 60 s view at 15 Hz.
LIVE_TAIL_SHARE = 0.01
# At least this many render bins per grid step on a narrow plot: the bins behind the cut are then
# closed (newer rows exist), so their points no longer change
LIVE_TAIL_MIN_BINS = 8

NO_DATA_Z = -100
LEFT_AXIS_WIDTH = 65


def _show_y_grid(plot_item: pg.PlotItem) -> None:
    """Horizontal grid lines across the plot area, from the left axis (a GridAxisItem). Without
    a cache every curve redraw replays the axis' labels' QPicture: ~3 ms per plot row, most of a
    split plot's repaint. Cached, they re-render only when the y range or size changes; the
    lines themselves are filled on each repaint, which costs less than blitting them."""
    plot_item.showGrid(x=False, y=True)
    plot_item.getAxis("left").setCacheMode(QGraphicsItem.CacheMode.DeviceCoordinateCache)


def _show_time_axis(plot_item: pg.PlotItem, ticks: bool, labels: bool):
    axis = plot_item.getAxis("bottom")
    axis.setStyle(showValues=labels)
    axis.hide_ticks(not ticks)


class PyqtgraphSeries:
    """A series' pyqtgraph items (SeriesContainer.drawn)."""

    __slots__ = ("curve", "overview_curve", "plot_item")

    def __init__(self, plot_item: pg.PlotItem, curve: LiveCurveItem, overview_curve: Optional[pg.PlotCurveItem]):
        self.plot_item = plot_item
        self.curve = curve
        self.overview_curve = overview_curve


class PyqtgraphRenderer:
    name = RENDERER_PYQTGRAPH
    MAX_RATE_HZ = 60
    error: Optional[str] = None

    @classmethod
    def installed(cls) -> bool:
        return True

    @classmethod
    def prepare(cls, on_ready: Callable[[], None]) -> bool:
        return True

    @classmethod
    def unavailable_reason(cls) -> Optional[str]:
        return None

    def __init__(self, host: "PlotHost"):
        # pg.setConfigOptions(useOpenGL=True): never, a QOpenGLWidget makes the whole window's
        # widgets glitch (wiki:plans/implot-plotter.md)
        pg.setConfigOptions(antialias=False)
        pg.setConfigOptions(enableExperimental=True)

        # Weak, so a closed plotter is freed at once, not by a cyclic GC run: that may come on a
        # worker thread and delete the plotter's Qt objects there, which can deadlock or crash
        self._host = weakref.proxy(host)
        self.graph_view = pg.GraphicsLayoutWidget()
        # QGraphicsView accepts dragEnter via its scene but then ignores every dragMove (no scene
        # item takes drops), so drags over the plot area show "forbidden" and never reach the
        # plotter's dropEvent. Opt it out so drag events propagate up to the plotter.
        self.graph_view.setAcceptDrops(False)
        self.graph_view.viewport().setAcceptDrops(False)

        self._layout = PlotLayout()
        # The first series' plot: the x range's owner (split plots are x-linked to it)
        self._primary: Optional[pg.PlotItem] = None
        self._overview: Optional[pg.PlotItem] = None
        # Every plot item, overview included: their deferred range work runs in present()
        self._plot_items: list = []
        self.region: Optional[pg.LinearRegionItem] = None
        # One playhead line per main plot (split view: one per series) and the overview's
        self._playhead_lines: list = []
        self._overview_playhead_line: Optional[pg.InfiniteLine] = None
        # plot item -> its no-data shading items (set_shading); rebuilt with the plots
        self._no_data_items: dict = {}
        # Set while this renderer moves a range itself, so the range and region signals it causes
        # aren't taken for the user's
        self._is_system_updating = False

    # --- Lifecycle ---

    def widget(self):
        return self.graph_view

    def activate(self):
        pass

    def deactivate(self):
        """Empties the scene and forgets its items: another renderer draws instead."""
        self.graph_view.clear()
        for s in self._layout.series:
            if isinstance(s.drawn, PyqtgraphSeries):
                s.drawn = None
        self._forget_plots()

    def shutdown(self):
        pass

    def _forget_plots(self):
        self._layout = PlotLayout()
        self._primary = None
        self._overview = None
        self._plot_items = []
        self.region = None
        self._playhead_lines = []
        self._overview_playhead_line = None
        self._no_data_items = {}

    # --- Layout ---

    def set_layout(self, layout: PlotLayout):
        series_list = layout.series
        if not series_list:
            self.graph_view.clear()
            self._forget_plots()
            self._layout = layout
            return

        # A series still drawn by this renderer keeps the view's x range across the rebuild
        first = series_list[0].drawn
        saved_range = first.plot_item.viewRange()[0] if isinstance(first, PyqtgraphSeries) else None

        self.graph_view.clear()
        # graph_view.clear() destroyed every item: drop the references too, rebuilt below
        self._forget_plots()
        self._layout = layout
        current_row = 0

        if layout.overview:
            overview = self._overview = self.graph_view.addPlot(
                row=current_row,
                col=0,
                axisItems={"bottom": pg.DateAxisItem(orientation="bottom")},
            )
            overview.setMaximumHeight(200)
            overview.enableAutoRange(axis="y", enable=False)
            # Its ranges follow the data and the view (the region still drags): a mouse zoom or
            # pan left a range the next redraw never restored.
            overview.setMouseEnabled(x=False, y=False)
            overview.setMenuEnabled(False)
            overview.hideButtons()
            overview.getAxis("left").setWidth(LEFT_AXIS_WIDTH)

            self.region = pg.LinearRegionItem(list(layout.region))
            self.region.setZValue(10)
            overview.addItem(self.region)
            self.region.sigRegionChanged.connect(self._on_region_changed)

            self._overview_playhead_line = self._make_playhead_line()
            overview.addItem(self._overview_playhead_line)
            current_row += 1

        shared_plot = None
        legend = None
        if not layout.split:
            shared_plot = self.graph_view.addPlot(
                row=current_row,
                col=0,
                axisItems={"left": GridAxisItem(orientation="left"), "bottom": TimeAxisItem(orientation="bottom")},
            )
            _show_y_grid(shared_plot)
            shared_plot.enableAutoRange(axis="y", enable=False)
            shared_plot.getAxis("left").setWidth(LEFT_AXIS_WIDTH)
            if len(series_list) > 1:
                legend = shared_plot.addLegend()
            shared_plot.sigRangeChangedManually.connect(self._on_main_plot_range_changed)
            line = self._make_playhead_line()
            shared_plot.addItem(line)
            self._playhead_lines.append(line)

        count = len(series_list)
        first_plot = None
        for i, s in enumerate(series_list):
            title_text = layout.titles[i]
            if layout.split:
                p = self.graph_view.addPlot(
                    row=current_row + i,
                    col=0,
                    axisItems={
                        "left": GridAxisItem(orientation="left"),
                        "bottom": TimeAxisItem(orientation="bottom"),
                    },
                )
                p.setTitle(title_text)
                p.enableAutoRange(axis="y", enable=False)
                _show_y_grid(p)
                p.getAxis("left").setWidth(LEFT_AXIS_WIDTH)
                if first_plot is not None:
                    p.setXLink(first_plot)
                p.sigRangeChangedManually.connect(self._on_main_plot_range_changed)
                p.setVisible(s.visible)
                line = self._make_playhead_line()
                p.addItem(line)
                self._playhead_lines.append(line)
            else:
                p = shared_plot
            if first_plot is None:
                first_plot = p

            curve = LiveCurveItem(pen=s.color, name=title_text, clipToView=True, skipFiniteCheck=True)
            # Channel 0 on top
            curve.setZValue(count - i)
            p.addItem(curve)
            curve.setVisible(s.visible)

            overview_curve = None
            if layout.overview:
                overview_curve = pg.PlotCurveItem(pen=s.color)
                overview_curve.setZValue(count - i)
                self._overview.addItem(overview_curve)
                overview_curve.setVisible(s.visible)
            s.drawn = PyqtgraphSeries(p, curve, overview_curve)

        self._primary = first_plot
        if saved_range:
            first_plot.setXRange(saved_range[0], saved_range[1], padding=0)
        self._plot_items = list(dict.fromkeys(s.drawn.plot_item for s in series_list))
        if self._overview is not None:
            self._plot_items.append(self._overview)
        if legend:
            self._setup_legend_callbacks(legend)

    def _make_playhead_line(self) -> pg.InfiniteLine:
        """A vertical marker for the REPLAY playhead, hidden until set_playhead() gives it a
        time."""
        line = pg.InfiniteLine(angle=90, movable=False, pen=pg.mkPen(PLAYHEAD_RGB, width=1))
        line.setZValue(50)
        line.hide()
        return line

    def _setup_legend_callbacks(self, legend):
        """Connects legend clicks to the plotter's toggle_series."""
        host = self._host

        def on_click(ev, s, sample):
            if ev.button() != Qt.MouseButton.LeftButton:
                ev.ignore()
                return
            ev.accept()
            host.toggle_series(s, not s.visible)
            # The sample paints its eye icon from the curve's visibility; nothing else repaints it until the view
            # moves (pyqtgraph's own handler, replaced here, calls update() too).
            sample.update()

        for sample, label in legend.items:
            for series in self._layout.series:
                if series.name == label.text:
                    label.mouseClickEvent = lambda ev, s=series, smp=sample: on_click(ev, s, smp)
                    sample.mouseClickEvent = lambda ev, s=series, smp=sample: on_click(ev, s, smp)

    def set_titles(self, titles: Sequence[str]):
        self._layout = PlotLayout(
            self._layout.series, tuple(titles), self._layout.split, self._layout.overview, self._layout.region
        )
        for s, title in zip(self._layout.series, titles):
            if not isinstance(s.drawn, PyqtgraphSeries):
                continue
            s.drawn.curve.opts["name"] = title
            if self._layout.split:
                s.drawn.plot_item.setTitle(title)
            elif (legend := s.drawn.plot_item.legend) is not None and (label := legend.getLabel(s.drawn.curve)):
                label.setText(title)

    def plot_for(self, series: "SeriesContainer"):
        drawn = series.drawn
        return drawn.plot_item if drawn is not None else None

    def overview_plot(self):
        return self._overview

    def main_width_px(self) -> int:
        return self.plot_width_px(self._primary) if self._primary is not None else 0

    def plot_width_px(self, plot) -> int:
        try:
            width = plot.getViewBox().width()
        except AttributeError:
            return 0
        return int(width) if width > 0 else 0

    # --- X ---

    def view_range(self) -> Optional[tuple[float, float]]:
        if self._primary is None:
            return None
        x_min, x_max = self._primary.viewRange()[0]
        return x_min, x_max

    def set_x_range(self, lo: float, hi: float, region: bool = False):
        self._is_system_updating = True
        try:
            if region and self.region is not None:
                self.region.blockSignals(True)
                self.region.setRegion([lo, hi])
                self.region.blockSignals(False)
            # Always the main plots, the overview or not
            if self._primary is not None:
                self._primary.setXRange(lo, hi, padding=0)
        finally:
            self._is_system_updating = False

    def overview_region(self) -> Optional[tuple[float, float]]:
        if self.region is None:
            return None
        lo, hi = self.region.getRegion()
        return lo, hi

    def overview_x_range(self) -> Optional[tuple[float, float]]:
        if self._overview is None:
            return None
        vb = self._overview.getViewBox()
        if vb.state["autoRange"][0]:
            return None
        lo, hi = vb.viewRange()[0]
        return lo, hi

    def set_overview_x(self, lo: float, hi: float):
        if self._overview is not None:
            self._overview.getViewBox().setXRange(lo, hi, padding=0)

    def overview_drawn(self):
        if self.region is not None and self._primary is not None:
            rlow, rhigh = self._primary.viewRange()[0]
            self.region.blockSignals(True)
            self.region.setRegion([rlow, rhigh])
            self.region.blockSignals(False)

    def _on_main_plot_range_changed(self, *_args):
        """A main plot's range changed by the mouse: the overview's region moves with it and the
        plotter draws the new range."""
        if self._is_system_updating:
            return
        try:
            rlow, rhigh = self._primary.viewRange()[0]
            if math.isnan(rlow) or math.isnan(rhigh):
                return
            if self.region is not None:
                self._is_system_updating = True
                try:
                    self.region.setRegion([rlow, rhigh])
                finally:
                    self._is_system_updating = False
            self._host.on_user_range_changed()
        except Exception as e:
            print(f"Range change error: {e}")

    def _on_region_changed(self, *_args):
        if self._is_system_updating or self.region is None:
            return
        lo, hi = self.region.getRegion()
        self._host.on_user_region_changed(lo, hi)

    # --- Y ---

    def y_range_ready(self, plot) -> bool:
        # A plot not laid out yet (height 0) makes pyqtgraph's tick maths divide by zero; the
        # next redraw catches it
        return plot.getViewBox().height() > 1.0

    def y_view(self, plot) -> Optional[tuple[float, float]]:
        lo, hi = plot.getViewBox().viewRange()[1]
        return lo, hi

    def set_y_range(self, plot, lo: float, hi: float):
        plot.setYRange(lo, hi, padding=0, update=True)

    # --- Data ---

    def set_curve(self, series: "SeriesContainer", x: np.ndarray, y: np.ndarray, still: Optional[tuple]):
        """With `still` the curve's points before a cut are its finished part, kept while the
        render starts with the same points, and only the tail after them is repainted
        (LIVE_TAIL_SHARE). Without, or with too few points to cut, the whole curve is.

        The cut lies on a time grid 1-2 steps behind the newest point. The renders' bins lie on
        fixed time grids (the pyramid's power-of-two bins, the ring's stable bin edges), so a bin
        with newer rows after it keeps its points, and the left edge's neighbour holds while the
        view does; only the open last bin, the right edge's neighbour and a discrete series' end
        cap move. What can still change an earlier point (rows arriving out of time order, the
        raw ring dropping rows under the left edge, a pyramid level's ring moving past it) shows
        as a render that starts differently, which the curve compares (~20 us a series)."""
        curve = series.drawn.curve
        n = len(x)
        if still is not None and n >= 4:
            t_min, t_max, num_bins = still[0], still[1], still[2]
            grid = (t_max - t_min) * max(LIVE_TAIL_SHARE, LIVE_TAIL_MIN_BINS / max(num_bins, 1))
            cut_s = (math.floor(float(x[-1]) / grid) - 1) * grid
            # The finished part ends at the first point at or past the cut
            end = int(np.searchsorted(x, cut_s))
            if 1 <= end <= n - 3:
                curve.set_live_data(x, y, end + 1, (still, cut_s), t_max)
                return
        curve.setData(x, y)

    def set_overview_curve(self, series: "SeriesContainer", x: np.ndarray, y: np.ndarray):
        series.drawn.overview_curve.setData(x, y)

    def clear_curves(self, series: Sequence["SeriesContainer"]):
        for s in series:
            drawn = s.drawn
            if drawn is None:
                continue
            drawn.curve.setData([], [])
            if drawn.overview_curve is not None:
                drawn.overview_curve.setData([], [])

    def set_series_visible(self, series: "SeriesContainer", visible: bool):
        drawn = series.drawn
        if drawn is None:
            return
        drawn.curve.setVisible(visible)
        if drawn.overview_curve is not None:
            drawn.overview_curve.setVisible(visible)
        if self._layout.split:
            drawn.plot_item.setVisible(visible)

    def set_shading(self, plot, spans: tuple):
        """Unbounded ends are padded a view's width past the view, not left infinite: the item
        paints its whole rect, however far off screen it reaches."""
        items = self._no_data_items.setdefault(plot, [])
        if not spans and not items:
            return
        view = None
        regions = []
        for lo, hi, loading in spans:
            if lo == -math.inf or hi == math.inf:
                if view is None:
                    view_lo, view_hi = plot.getViewBox().viewRange()[0]
                    pad = max(view_hi - view_lo, 1.0)
                    view = view_lo, view_hi
                if lo == -math.inf:
                    lo = min(view[0], hi) - pad
                if hi == math.inf:
                    hi = view[1] + pad
            regions.append((lo, hi, loading))
        while len(items) < len(regions):
            item = pg.LinearRegionItem(
                values=regions[len(items)][:2], brush=NO_DATA_BRUSH, pen=pg.mkPen(None), movable=False
            )
            item.setZValue(NO_DATA_Z)
            item.setAcceptedMouseButtons(Qt.MouseButton.NoButton)
            item.setToolTip(NO_DATA_TOOLTIP)
            item._loading = False
            plot.addItem(item, ignoreBounds=True)
            items.append(item)
        for item, (lo, hi, region_loading) in zip(items, regions):
            if tuple(item.getRegion()) != (lo, hi):
                item.setRegion((lo, hi))
            if item._loading != region_loading:
                item._loading = region_loading
                item.setBrush(pg.mkBrush(LOADING_BRUSH if region_loading else NO_DATA_BRUSH))
                item.setToolTip(LOADING_TOOLTIP if region_loading else NO_DATA_TOOLTIP)
            if not item.isVisible():
                item.show()
        for item in items[len(regions) :]:
            if item.isVisible():
                item.hide()

    def set_playhead(self, ts_ns: Optional[int]):
        """Moving a line is cheap enough to do on every tick, the playhead still or not."""
        lines = self._playhead_lines
        if self._overview_playhead_line is not None:
            lines = (*lines, self._overview_playhead_line)
        if ts_ns is not None:
            playhead_x = ts_ns / 1_000_000_000.0
            for line in lines:
                line.setPos(playhead_x)
                if not line.isVisible():
                    line.show()
        else:
            for line in lines:
                if line.isVisible():
                    line.hide()

    def set_time_labels(self, shown: bool):
        """In split view only the bottom plot labels its axis. Ticks go with the labels
        (TimeAxisItem.hide_ticks)."""
        series_list = self._layout.series
        if series_list:
            if self._layout.split:
                last = len(series_list) - 1
                for i, s in enumerate(series_list):
                    if s.drawn is not None:
                        _show_time_axis(s.drawn.plot_item, shown, shown and i == last)
            elif series_list[0].drawn is not None:
                _show_time_axis(series_list[0].drawn.plot_item, shown, shown)
        if self._overview is not None:
            self._overview.getAxis("bottom").setStyle(showValues=True)

    # --- Presenting ---

    def set_rate_hz(self, hz: int):
        pass

    def rate_cap_hz(self) -> Optional[int]:
        return None

    def present(self):
        """Runs the plots' deferred range work now. pyqtgraph's ViewBox leaves auto-ranging and
        applying a range to its transform to prepareForPaint(), and the changes made there
        scheduled a second paint: two repaints per tick (~30 % CPU at 60 Hz, ~17 % with one;
        wiki:plans/implot-plotter.md)."""
        for item in self._plot_items:
            item.getViewBox().prepareForPaint()
