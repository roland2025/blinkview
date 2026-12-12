# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""What TelemetryPlotter hands the renderer that draws it, and what it gets back
(wiki:plans/plot-renderer-interface.md).

The plotter owns everything about what is shown: the series, the x range (following, stepping,
REPLAY), each series' points, drawn from the shared history store into the series' own buffers,
the y ranges (their hysteresis included), the spans shaded as having no data or still loading,
the playhead. A renderer draws that and hands back what the user did with the mouse. Adding a
backend is one class implementing PlotRenderer, listed in RENDERER_CLASSES.

Both renderers' modules import heavy libraries (pyqtgraph, imgui-bundle), so they are imported
only when a plot first uses them (renderer_class)."""

from __future__ import annotations

import importlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Hashable, Optional, Protocol, Sequence

if TYPE_CHECKING:
    import numpy as np
    from qtpy.QtWidgets import QWidget

    from blinkview.ui.widgets.plotter import SeriesContainer

# What draws a plot (wiki:plans/implot-plotter.md). pyqtgraph is the default and is left out of
# a plot's saved setup, so views saved before the GPU mode existed compare equal.
RENDERER_PYQTGRAPH = "pyqtgraph"
RENDERER_IMPLOT = "implot"
RENDERERS = (RENDERER_PYQTGRAPH, RENDERER_IMPLOT)

RENDERER_CLASSES = {
    RENDERER_PYQTGRAPH: ("blinkview.ui.widgets.pyqtgraph_renderer", "PyqtgraphRenderer"),
    RENDERER_IMPLOT: ("blinkview.ui.widgets.implot_canvas", "ImPlotCanvas"),
}


def renderer_class(name: str) -> type["PlotRenderer"]:
    """The class of renderer `name`, its module imported on first use."""
    module_name, class_name = RENDERER_CLASSES[name]
    return getattr(importlib.import_module(module_name), class_name)


# Time a plot holds no data for (never loaded, or older than the raw ring when zoomed in): shaded,
# so it doesn't read as a stretch where the device sent nothing. RGBA, 0-255.
NO_DATA_BRUSH = (128, 128, 128, 48)
# The same while the store is still loading that time (its backfill): it fills in from the right.
LOADING_BRUSH = (70, 130, 200, 48)
NO_DATA_TOOLTIP = "No data loaded for this time"
LOADING_TOOLTIP = "Loading older data for this time"
# The playhead's colour while in REPLAY
PLAYHEAD_RGB = (0, 220, 220)


@dataclass(frozen=True)
class PlotLayout:
    """What a renderer lays out: one main plot for every series, or one each (`split`), under an
    overview of their whole history when `overview` is set. `titles[i]` names `series[i]` in a
    legend or a split plot's title. `region`: where the overview's view region starts, before
    the plotter sets a range."""

    series: tuple = ()
    titles: tuple = ()
    split: bool = False
    overview: bool = False
    region: tuple = field(default=(0.0, 60.0))


class PlotHost(Protocol):
    """What a renderer may call on the plotter it draws for (a QWidget: the renderer's widget's
    parent, whose font and drag-and-drop handlers it may use)."""

    def on_user_range_changed(self) -> None:
        """The user panned or zoomed a main plot; view_range() holds the new range already."""

    def on_user_region_changed(self, lo: float, hi: float) -> None:
        """The user dragged the overview's region to [lo, hi] (seconds)."""

    def on_renderer_failed(self, renderer: "PlotRenderer", reason: str) -> None:
        """`renderer` cannot draw (no GL, a frame failed). Called from the event loop, not from
        inside a frame."""

    def toggle_series(self, series: "SeriesContainer", visible: bool) -> None:
        """The user showed or hid a series (a legend click). Not from inside a paint."""

    def log_exception(self, message: str, exc: BaseException) -> None: ...


# A plot as a renderer hands it out: a key the plotter groups series by and passes back
PlotHandle = Hashable


class PlotRenderer(Protocol):
    """Draws a TelemetryPlotter. Times are seconds (floats) unless named _ns.

    Per series, a renderer keeps what it needs in `series.drawn` (None until it lays the series
    out): only the renderer drawing the plot reads or writes it, and deactivate() clears it."""

    # Its key in RENDERER_CLASSES
    name: str
    # The highest redraw rate it offers (Hz): pyqtgraph is redrawn by the ~60 Hz GUI heartbeat's
    # rate at most, the GPU canvas up to the display's.
    MAX_RATE_HZ: int
    # Why it stopped drawing, None while it works
    error: Optional[str]

    # --- Availability (before any instance exists) ---

    @classmethod
    def installed(cls) -> bool:
        """Its libraries are installed (cheap: nothing imported)."""

    @classmethod
    def prepare(cls, on_ready: Callable[[], None]) -> bool:
        """True when unavailable_reason() answers at once. Otherwise finds that out off the UI
        thread, calls `on_ready` on the GUI thread when done, and returns False."""

    @classmethod
    def unavailable_reason(cls) -> Optional[str]:
        """None when it can draw here, else why not."""

    # --- Lifecycle; the constructor takes the PlotHost ---

    def widget(self) -> "QWidget":
        """What the plotter puts in its layout."""

    def activate(self) -> None:
        """Taken into use again after deactivate(): starts over as a new one would."""

    def deactivate(self) -> None:
        """Out of use, its widget hidden, kept for a later switch back: drops what it drew."""

    def shutdown(self) -> None:
        """Frees what it holds; unusable afterwards."""

    # --- Layout ---

    def set_layout(self, layout: PlotLayout) -> None:
        """Lays the plots out afresh: every series is drawn again, every plot's y range and
        shading are set again before they show."""

    def set_titles(self, titles: Sequence[str]) -> None:
        """The series' titles changed (a rename)."""

    def plot_for(self, series: "SeriesContainer") -> Optional[PlotHandle]:
        """The plot `series` is drawn on (shared by every series unless split); None when the
        series isn't laid out."""

    def overview_plot(self) -> Optional[PlotHandle]:
        """The overview, None while it isn't shown."""

    def main_width_px(self) -> int:
        """The main plots' width in pixels, what their curves are downsampled to; 0 when not
        known yet."""

    def plot_width_px(self, plot: PlotHandle) -> int:
        """A plot's width in pixels, 0 when not known yet."""

    # --- X ---

    def view_range(self) -> Optional[tuple[float, float]]:
        """The main plots' x range: the last set_x_range() or a user's pan or zoom since. None
        before there is one (nothing laid out, or nothing set since activate())."""

    def set_x_range(self, lo: float, hi: float, region: bool = False) -> None:
        """Shows [lo, hi] on the main plots. The overview's region may lag behind it until a
        set_x_range with `region` or overview_drawn(): moving it repaints the overview, which
        pyqtgraph saves on a scroll's every redraw."""

    def overview_region(self) -> Optional[tuple[float, float]]:
        """The range the overview's region marks; None without one."""

    def overview_x_range(self) -> Optional[tuple[float, float]]:
        """The overview's x range, None while it fits itself to the data."""

    def set_overview_x(self, lo: float, hi: float) -> None: ...

    def overview_drawn(self) -> None:
        """The overview's curves were set: its region catches up with view_range()."""

    # --- Y ---

    def y_range_ready(self, plot: PlotHandle) -> bool:
        """A y range can be set on it now (pyqtgraph: not before the plot is laid out)."""

    def y_view(self, plot: PlotHandle) -> Optional[tuple[float, float]]:
        """The y range the plot shows (the last set_y_range, or the user's zoom)."""

    def set_y_range(self, plot: PlotHandle, lo: float, hi: float) -> None: ...

    # --- Data ---

    def set_curve(self, series: "SeriesContainer", x: "np.ndarray", y: "np.ndarray", still: Optional[tuple]) -> None:
        """Draws series' main curve as x, y: views into the series' own buffers, held until the
        next set_curve. `still` is set while the view holds still and only its newest rows change
        (a LIVE Step follow): the key the points were rendered for. Under an unchanged key the
        older points stay the same unless they compare different, so a renderer may repaint only
        the newest ones."""

    def set_overview_curve(self, series: "SeriesContainer", x: "np.ndarray", y: "np.ndarray") -> None: ...

    def clear_curves(self, series: Sequence["SeriesContainer"]) -> None:
        """Empties these series' curves (a Clear, a new session or setup)."""

    def set_series_visible(self, series: "SeriesContainer", visible: bool) -> None: ...

    def set_shading(self, plot: PlotHandle, spans: tuple) -> None:
        """(lo, hi, loading) spans to shade: no data, or (loading) still being loaded. lo may be
        -inf and hi +inf: to the plot's edge, however it moves."""

    def set_playhead(self, ts_ns: Optional[int]) -> None:
        """The REPLAY playhead's time, None outside REPLAY."""

    def set_time_labels(self, shown: bool) -> None:
        """Whether the time axes show labels: off while the view scrolls on every redraw, where
        pyqtgraph would rebuild them each time. Without labels a renderer may leave the ticks
        out too."""

    # --- Presenting ---

    def set_rate_hz(self, hz: int) -> None:
        """The plot's redraw rate (its update_freq)."""

    def rate_cap_hz(self) -> Optional[int]:
        """The highest rate it presents at right now, which the plot's ticks keep to (the GPU
        canvas: lower while the app is in the background); None for no cap."""

    def present(self) -> None:
        """The end of a change (a tick, a navigation): what it changed is shown, with one paint."""
