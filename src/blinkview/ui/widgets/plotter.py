# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, List, Optional

import numpy as np

from blinkview.core import dtypes
from blinkview.core.buffers import ModuleBuffer, ReplayWindowBuffer
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.numpy_log import (
    allocate_discovery_workspace,
    allocate_telemetry_workspace,
    fetch_telemetry_arrays,
    fetch_telemetry_window,
    get_telemetry_anchor,
)
from blinkview.core.playback_clock import PlaybackMode
from blinkview.core.session_generation import session_generation_of
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.telemetry import (
    PLOT_INTERPOLATION_MODE_DISCRETE,
    PLOT_INTERPOLATION_MODE_LINEAR,
    nb_downsample_inplace,
    nb_slice_and_downsample,
)

if TYPE_CHECKING:
    import pyqtgraph as pg

    from blinkview.core.warmup import NumbaWarmupHelper

from qtpy.QtCore import QTimer, Signal
from qtpy.QtGui import QAction, QColor
from shiboken6 import isValid
from qtpy.QtWidgets import (
    QComboBox,
    QGraphicsItem,
    QInputDialog,
    QLabel,
    QMenu,
    QSizePolicy,
    QTabWidget,
    QToolBar,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from blinkview.core.config_schema import PLOTS_ROOT, parse_plot_duration, parse_plot_rate_hz
from blinkview.core.device_identity import ModuleIdentity
from blinkview.ui.constants import WidgetName
from blinkview.ui.gui_context import GUIContext
from blinkview.ui.utils.plot_y_range import update_hysteresis_range
from blinkview.ui.utils.window_title import titled
from blinkview.ui.widget_registry import register_widget_factory
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.generate_id import generate_id

# The fields of a saved plot view (wiki:plans/saved-plot-views.md) that describe the plot's
# setup, as opposed to its "id" and "name". A view config may leave any of them out.
VIEW_SETUP_KEYS = ("modules", "is_split", "series", "view_duration", "show_overview", "update_freq", "renderer")

# What draws the plot (wiki:plans/implot-plotter.md). pyqtgraph is the default and is left out of
# the saved setup, so views saved before the GPU mode existed compare equal.
RENDERER_PYQTGRAPH = "pyqtgraph"
RENDERER_IMPLOT = "implot"
RENDERERS = (RENDERER_PYQTGRAPH, RENDERER_IMPLOT)

# pyqtgraph is redrawn by the ~60 Hz GUI heartbeat; the GPU mode has its own timer and can go faster.
_FREQ_ITEMS = ["1 Hz", "2 Hz", "5 Hz", "10 Hz", "15 Hz", "20 Hz", "30 Hz", "60 Hz"]
_FREQ_ITEMS_GPU = [*_FREQ_ITEMS, "120 Hz", "144 Hz", "240 Hz"]
_PYQTGRAPH_MAX_HZ = 60

# A bound plot writes its setup this long after the last change, so a drop of several modules
# or a quick run through the duration combo is one write.
VIEW_SAVE_DELAY_MS = 300

# Room, as a share of its span, the overview's x range leaves right of the newest data when it
# refits: with a 10 min buffer it refits every ~6 s instead of every redraw (_fit_overview_x).
OVERVIEW_X_MARGIN = 0.01


def _freq_items(renderer: str) -> list:
    return _FREQ_ITEMS_GPU if renderer == RENDERER_IMPLOT else _FREQ_ITEMS


def _show_y_grid(plot_item: "pg.PlotItem") -> None:
    """Horizontal grid lines, drawn by the left axis across the whole plot area. Without a
    cache every curve redraw replays the axis' QPicture under it: ~3 ms per plot row, most of
    a split plot's repaint. Cached, it re-renders only when the y range or size changes."""
    plot_item.showGrid(x=False, y=True)
    plot_item.getAxis("left").setCacheMode(QGraphicsItem.CacheMode.DeviceCoordinateCache)


def plot_view_title(name: str) -> str:
    return f"Plot {name}"


def add_plot_view(config_manager, run_task, name: str, setup: Optional[dict] = None) -> tuple:
    """Adds a saved plot view named `name` under /plots of `config_manager` (the GUI config),
    through `run_task` (the registry's TaskManager.run_task, off the UI thread). Returns
    (plot_id, Future of the write).

    A GUI config written before saved views existed has no /plots, and a patch adding
    /plots/<id> does not apply there, so the first view adds /plots itself. The check runs in
    the same task as the write."""
    plots = config_manager.get_by_path(f"/{PLOTS_ROOT}")
    plot_id = generate_id("plot", list(plots) if isinstance(plots, dict) else [])
    view = {"id": plot_id, "name": name, **(setup or {})}

    def write():
        current = config_manager.get_by_path(f"/{PLOTS_ROOT}")
        if isinstance(current, dict):
            patch = [{"op": "add", "path": f"/{PLOTS_ROOT}/{plot_id}", "value": view}]
        else:
            patch = [{"op": "add", "path": f"/{PLOTS_ROOT}", "value": {plot_id: view}}]
        config_manager.apply_patch("/", patch)

    return plot_id, run_task(write)


@dataclass
class SeriesContainer:
    """The permanent record of a data channel."""

    module: ModuleIdentity  # NEW: Track which module this series belongs to
    index: int
    name: str
    color: str
    visible: bool = True
    is_discrete: bool = False
    curve: Optional["pg.PlotDataItem"] = None
    overview_curve: Optional["pg.PlotDataItem"] = None
    plot_item: Optional["pg.PlotItem"] = None
    last_seq: dtypes.SEQ_TYPE = SEQ_NONE

    main_x: List[np.ndarray] = field(default_factory=list)
    main_y: List[np.ndarray] = field(default_factory=list)
    ov_x: List[np.ndarray] = field(default_factory=list)
    ov_y: List[np.ndarray] = field(default_factory=list)
    buf_idx: int = 0  # Toggle between 0 and 1

    _last_t_min: float = 0.0
    _last_t_max: float = 0.0
    _last_bins: int = 0

    _last_y_min: float = 0.0
    _last_y_max: float = 0.0
    _has_y_range: bool = False

    def __post_init__(self):
        # Placeholder size—actual allocation usually happens
        # when max_points is known, but let's assume 50k
        for _ in range(2):
            self.main_x.append(np.zeros(50000, dtype=dtypes.PLOT_TS_TYPE))
            self.main_y.append(np.zeros(50000, dtype=dtypes.PLOT_VAL_TYPE))
            self.ov_x.append(np.zeros(10000, dtype=dtypes.PLOT_TS_TYPE))  # Overview is small
            self.ov_y.append(np.zeros(10000, dtype=dtypes.PLOT_VAL_TYPE))


@register_widget_factory(WidgetName.TELEMETRY_PLOTTER)
class TelemetryPlotter(QWidget):
    # Per-side sample cap for a REPLAY-follow fetch (ops/telemetry.py's window kernels via
    # fetch_telemetry_window) - independent of max_points (which bounds the LIVE ring).
    # Rendering is already downsample-bounded regardless of raw sample count (see
    # nb_slice_and_downsample), so this exists purely to bound log_pool fetch cost for a
    # high-sample-rate module over a wide view_duration, not to bound render cost.
    REPLAY_FETCH_CAP = 5000

    # Fixed 10Hz fetch/redraw cadence while actively following playback - deliberately
    # independent of the user's configured update-rate combo (_update_interval_ns, which could
    # be set much slower for steady-state LIVE viewing), since scrubbing needs to feel responsive
    # regardless of that setting.
    REPLAY_FOLLOW_UPDATE_INTERVAL_NS = 100_000_000

    # Closes the tab or window (wired by BlinkMainWindow.create_widget): the saved view this
    # plot is bound to was deleted.
    signal_destroy = Signal(QWidget)

    def __init__(self, gui_context, state=None, parent=None):
        super().__init__(parent)

        # Saved plot view binding (wiki:plans/saved-plot-views.md). An ad hoc plot has no
        # plot_id and keeps its setup only in the window layout.
        self.plot_id: Optional[str] = None
        self.view_name: Optional[str] = None
        self.node = None
        self._view_loaded = False  # the node has delivered the view's config at least once
        self._applying_view = False
        self._last_sent_setup: Optional[dict] = None
        self._view_save_timer = QTimer(self)
        self._view_save_timer.setSingleShot(True)
        self._view_save_timer.setInterval(VIEW_SAVE_DELAY_MS)
        self._view_save_timer.timeout.connect(self._flush_view_save)

        import pyqtgraph as pg

        # Store references so other methods can use them easily
        self._pg = pg

        # pg.setConfigOptions(useOpenGL=True)
        pg.setConfigOptions(antialias=False)
        pg.setConfigOptions(enableExperimental=True)

        self.gui_context: GUIContext = gui_context
        # Last seen Registry.session_generation - see _sync_session_generation().
        self._session_generation = session_generation_of(self.gui_context.registry)

        self.logger = None
        self.logger_apply = None
        self.logger_update = None
        # self.logger = gui_context.logger.child(f"plotter_{id(self):x}")

        self.max_points = self.gui_context.settings.get("plot.max_points", 50000)

        self.tab_name: str = ""
        self.is_split: bool = False

        self.log_seq = SEQ_NONE
        self.latest_seq = SEQ_NONE

        self.plot_data_changed = False

        self._discovery_workspace = allocate_discovery_workspace()

        self._last_overview_update_ns = 0
        self._overview_update_interval_ns = 1_000_000_000  # in nanoseconds

        # Buffers
        self.modules: List[ModuleIdentity] = []
        self.buffers: dict[ModuleIdentity, ModuleBuffer] = {}

        # Playback-clock following state (mirrors log_viewer.py's follow_playback/_clock
        # pattern). replay_buffers holds one ReplayWindowBuffer per module, populated only
        # while registry.playback_clock is in REPLAY - kept entirely separate from `buffers`
        # (the live-tailing ring) so scrubbing the past can never corrupt the live ring's
        # forward watermark. follow_playback controls whether apply_updates() keeps re-centering
        # the replay fetch on the clock every tick; a manual pan away from the followed window
        # clears it (see _on_region_changed/_on_main_plot_range_changed).
        self.follow_playback = True
        self.replay_buffers: dict[ModuleIdentity, ReplayWindowBuffer] = {}
        self._last_followed_ts_ns = None
        self._replay_prev_fetch_ns = 0

        # Vertical line(s) marking registry.playback_clock's current_ts_ns while in REPLAY -
        # one per main plot (split mode has one per channel; shared mode has exactly one) plus
        # the overview strip. Rebuilt in set_split_mode alongside everything else graph_view.
        # clear()s; repositioned every apply_updates tick regardless of the playhead_active
        # stationary-skip gate below, since moving a single pg.InfiniteLine is cheap enough not
        # to need that optimization.
        self._playhead_lines: List["pg.InfiniteLine"] = []
        self._overview_playhead_line: Optional["pg.InfiniteLine"] = None

        # New Single Source of Truth for Series
        self.series_list: List[SeriesContainer] = []

        # Maps PlotItem instance -> dictionary of range state
        self.plot_range_states = {}

        self.overview_plot: Optional["pg.PlotItem"] = None
        # (first, last) x of what the overview curves drew, for _fit_overview_x
        self._overview_data_x: Optional[tuple] = None
        self.region: Optional["pg.LinearRegionItem"] = None
        self.is_auto_scroll = True  # Keep window on the "last 10 mins"
        self._is_system_updating = False

        self.view_duration_text = "60s"  # seconds
        self.view_duration = 0
        self.show_overview = True

        # GPU mode (wiki:plans/implot-plotter.md): `renderer` is the setup's choice, `_canvas` the
        # ImPlot surface while that choice is in effect. With a canvas no pyqtgraph plot exists.
        self.renderer = RENDERER_PYQTGRAPH
        self._canvas = None
        # The canvas kept hidden after switching back to pyqtgraph: a new GL window's first
        # present froze the UI for 0.1-0.3 s; showing a hidden one again costs nothing.
        self._spare_canvas = None
        # GPU mode wanted, waiting for prepare_gpu_mode(); _gpu_requested: by a click.
        self._gpu_pending = False
        self._gpu_requested = False

        self.update_freq_text = "1 Hz"
        self._update_interval_ns = self.gui_context.theme.ui_update_rate_ms * 1_000_000
        self._last_update_ns = 0

        self._last_region_update_ns = 0

        self._last_data_update_ns = 0
        self.data_update_interval_ns = 250_000_000

        self._set_defaults()

        if state:
            self.restore(state)

        # UI Setup
        self.layout = QVBoxLayout(self)
        self.layout.setContentsMargins(0, 0, 0, 0)
        self.layout.setSpacing(0)

        self.toolbar = QToolBar()
        self.layout.addWidget(self.toolbar)

        self.overview_action = self.toolbar.addAction("Overview")
        self.overview_action.setCheckable(True)
        self.overview_action.setChecked(self.show_overview)
        self.overview_action.triggered.connect(self.set_overview_visible)

        self.split_action = self.toolbar.addAction("Split View")
        self.split_action.setCheckable(True)
        self.split_action.setChecked(self.is_split)
        self.split_action.triggered.connect(self.set_split_mode)

        self.channel_btn = self.toolbar.addAction("Channels")
        self.channel_btn.triggered.connect(self._show_channel_menu)

        self.discrete_btn = self.toolbar.addAction("Discrete")
        self.discrete_btn.triggered.connect(self._show_discrete_menu)

        self.gpu_action = self.toolbar.addAction("GPU")
        self.gpu_action.setCheckable(True)
        self.gpu_action.triggered.connect(
            lambda checked: self.set_renderer(RENDERER_IMPLOT if checked else RENDERER_PYQTGRAPH)
        )

        self.toolbar.addSeparator()
        self.toolbar.addAction("Reset view", self.reset_view)

        self.toolbar.addSeparator()

        # Add an Auto-Scroll toggle to the toolbar. Doubles as the REPLAY follow-playback
        # control while the clock is in REPLAY (see _on_autoscroll_toggled/_sync_autoscroll_button)
        # - is_auto_scroll is a LIVE-only concept, so without this the button/label would sit
        # frozen on "Auto-Scroll: ON" after a manual pan silently detached follow_playback during
        # a REPLAY session, and there'd be no toolbar way to resume following.
        self.autoscroll_action = self.toolbar.addAction("Auto-Scroll: ON")
        self.autoscroll_action.setCheckable(True)
        self.autoscroll_action.setChecked(True)
        self.autoscroll_action.triggered.connect(self._on_autoscroll_toggled)

        # self.toolbar.addWidget(QLabel("Window:"))
        self.duration_combo = QComboBox()
        self.duration_combo.setMinimumWidth(60)
        self.duration_combo.setEditable(True)
        duration_items = [
            "0.1s",
            "0.5s",
            "1s",
            "2s",
            "5s",
            "10s",
            "30s",
            "60s",
            "2m",
            "5m",
            "10m",
            "30m",
            "1h",
            "2h",
            "6h",
            "12h",
            "24h",
        ]
        self.duration_combo.addItems(reversed(duration_items))

        idx = self.duration_combo.findText(self.view_duration_text)
        if idx >= 0:
            self.duration_combo.setCurrentIndex(idx)
        else:
            # Fallback if someone changes the list but forgets the default
            self.duration_combo.setCurrentText(self.view_duration_text)

        self.duration_combo.currentTextChanged.connect(self._on_duration_changed)

        self.toolbar.addWidget(self.duration_combo)
        self.toolbar.addWidget(QLabel("@"))

        self.freq_combo = QComboBox()
        self.freq_combo.setMinimumWidth(65)
        self._fill_freq_combo()
        self.freq_combo.currentTextChanged.connect(self._on_freq_changed)

        self.toolbar.addWidget(self.freq_combo)

        spacer = QWidget()
        spacer.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        self.toolbar.addWidget(spacer)

        self.toolbar.addSeparator()

        self.view_menu_btn = QToolButton()
        self.view_menu_btn.setText("Saved View")
        self.view_menu_btn.setToolTip("Keep this plot's setup under a name, to open again from the Plot menu")
        self.view_menu_btn.setPopupMode(QToolButton.InstantPopup)
        self.view_menu = QMenu(self.view_menu_btn)
        self.view_menu.aboutToShow.connect(self._populate_view_menu)
        self.view_menu_btn.setMenu(self.view_menu)
        self.toolbar.addWidget(self.view_menu_btn)

        self.toolbar.addAction("Clear", self.clear)

        self.graph_view = pg.GraphicsLayoutWidget()
        # QGraphicsView accepts dragEnter via its scene but then ignores every dragMove (no scene
        # item takes drops), so drags over the plot area show "forbidden" and never reach our
        # dropEvent. Opt it out so drag events propagate up to this widget.
        self.graph_view.setAcceptDrops(False)
        self.graph_view.viewport().setAcceptDrops(False)

        self.layout.addWidget(self.graph_view)

        self.setAcceptDrops(True)

        # No redraw here: the pipeline may not exist yet during startup restore (see showEvent).
        self._sync_renderer(rebuild=False)

        self.gui_context.add_updatable(self)

        if self.plot_id:
            self._bind_view(self.plot_id)

    def _set_defaults(self):
        self.tab_name = self.__class__.__name__
        self.is_split = False
        self.is_auto_scroll = True
        self.is_system_updating = True
        self.view_duration_text = "60s"
        self.view_duration = 60
        self.show_overview = True

        self.update_freq_text = "60 Hz"
        self._last_update_ns = 0

    def restore(self, state: dict):
        dev_print(f"[TelemetryPlotter] restoring state '{state}'")
        self.tab_name = state.get("tab_name", self.tab_name)
        # A bound plot's layout state is only {"tab_name", "id"}: the setup comes from the saved
        # view once the node is bound (end of __init__).
        self.plot_id = state.get("id") or None
        self._restore_setup(state)

    def _restore_setup(self, state: dict):
        """Takes the plot's setup (VIEW_SETUP_KEYS) from `state`: a layout state or a saved
        view's config. Fields it leaves out get their defaults."""
        self.is_split = bool(state.get("is_split", False))
        duration_text = state.get("view_duration", "60s")
        duration = self._parse_duration(duration_text) if isinstance(duration_text, str) else None
        if duration is None or duration <= 0:
            duration_text, duration = "60s", 60.0
        self.view_duration_text = duration_text
        self.view_duration = duration
        self.show_overview = bool(state.get("show_overview", True))
        renderer = state.get("renderer", RENDERER_PYQTGRAPH)
        self.renderer = renderer if renderer in RENDERERS else RENDERER_PYQTGRAPH

        self.update_freq_text = state.get("update_freq", "1 Hz")
        self._on_freq_changed(self.update_freq_text)

        # Restore multiple modules
        self.modules = self.gui_context.id_registry.resolve_modules(state.get("modules", []))

        # if self.logger is None:
        #     module_name = self.modules[0].name if self.modules else "unknown"
        #     self.logger = self.gui_context.logger.child(f"plotter_{module_name}")
        #     self.logger_apply = self.logger.child("apply")
        #     self.logger_update = self.logger.child("update")

        self.clear()

        self.log_seq = SEQ_NONE
        self.latest_seq = SEQ_NONE

        self.series_list = []
        series = state.get("series", [])
        for i, s in enumerate(series):
            if not isinstance(s, dict) or not isinstance(s.get("index"), int):
                continue
            mod = self.gui_context.id_registry.resolve_module(s.get("module"))
            if mod:
                self.series_list.append(
                    SeriesContainer(
                        module=mod,
                        index=s["index"],
                        name=s.get("name") or f"{mod.short_name} {s['index']}",
                        color=s.get("color") or self.get_color(i).name(),
                        visible=s.get("visible", True),
                        is_discrete=s.get("is_discrete", False),
                    )
                )
                # A hand-written view may name a module only in its series.
                if mod not in self.modules:
                    self.modules.append(mod)

    def _on_freq_changed(self, text: str):
        """Parses '30 Hz' into a nanosecond interval for the update gate."""
        hz = parse_plot_rate_hz(text)
        if hz:
            self.update_freq_text = text
            self._update_interval_ns = 1_000_000_000 // hz
            if self._canvas is not None:
                self._canvas.set_rate_hz(hz)
            self._schedule_view_save()

        self._update_axis_visibility()

    def _fill_freq_combo(self):
        """The redraw rates this renderer offers, the current one selected."""
        combo = self.freq_combo
        combo.blockSignals(True)
        try:
            combo.clear()
            combo.addItems(list(reversed(_freq_items(self.renderer))))
            idx = combo.findText(self.update_freq_text)
            combo.setCurrentIndex(idx if idx >= 0 else 0)
        finally:
            combo.blockSignals(False)

    # --- Renderer (wiki:plans/implot-plotter.md) ---

    def set_renderer(self, renderer: str):
        """Draws this plot with pyqtgraph or ImPlot from now on, keeping its series and the data
        already fetched. Saved with the plot's setup."""
        if renderer not in RENDERERS:
            return
        # Asked for here, so a GPU mode that turns out unavailable is explained; a view opened
        # with it just falls back.
        self._gpu_requested = renderer == RENDERER_IMPLOT
        self.renderer = renderer
        self._sync_renderer()
        self._schedule_view_save()

    def _sync_renderer(self, rebuild: bool = True):
        """Builds or drops the ImPlot canvas to match self.renderer, then (rebuild) lays the plots
        out again and draws. The first GPU switch in a process waits for prepare_gpu_mode(), with
        pyqtgraph drawing meanwhile."""
        want_canvas = self.renderer == RENDERER_IMPLOT
        if not want_canvas:
            self._gpu_pending = False  # switched back before the GPU mode was ready
        if want_canvas and self._canvas is None:
            from blinkview.ui.widgets.implot_canvas import (
                ImPlotCanvas,
                implot_unavailable_reason,
                prepare_gpu_mode,
            )

            if self._gpu_pending:
                self._sync_gpu_action()
                return
            if not prepare_gpu_mode(self._on_gpu_mode_prepared):
                self._gpu_pending = True
                self._sync_gpu_action()
                return
            reason = implot_unavailable_reason()
            if reason:
                self.renderer = RENDERER_PYQTGRAPH
                if self._gpu_requested:
                    self._gpu_requested = False
                    self._schedule_view_save()  # the click saved the GPU mode already
                    MessageBox.warning(self, "GPU Plotting Unavailable", reason)
                # Otherwise a view or layout saved with the GPU mode, opened where it can't run.
            else:
                self._drop_pyqtgraph_plots()
                if self._spare_canvas is not None:
                    self._canvas, self._spare_canvas = self._spare_canvas, None
                    self._canvas.restart()
                else:
                    self._canvas = ImPlotCanvas(self, on_failed=self._on_canvas_failed)
                self._canvas.set_rate_hz(parse_plot_rate_hz(self.update_freq_text) or 1)
                self.graph_view.hide()
                self.layout.addWidget(self._canvas)
                self._canvas.show()
        elif not want_canvas and self._canvas is not None:
            canvas, self._canvas = self._canvas, None
            self.layout.removeWidget(canvas)
            canvas.hide()
            if canvas.error is None:
                self._spare_canvas = canvas
            else:
                canvas.shutdown()
                canvas.deleteLater()
            self.graph_view.show()
            hz = parse_plot_rate_hz(self.update_freq_text) or 1
            if hz > _PYQTGRAPH_MAX_HZ:
                self.update_freq_text = f"{_PYQTGRAPH_MAX_HZ} Hz"
                self._on_freq_changed(self.update_freq_text)

        self._sync_gpu_action()
        self._fill_freq_combo()
        if rebuild:
            # Rebuilds pyqtgraph's plots, or resets the canvas' ranges, and draws.
            self.set_split_mode(self.is_split)

    def _sync_gpu_action(self):
        from blinkview.ui.widgets.implot_canvas import implot_installed

        self.gpu_action.setChecked(self._canvas is not None or self._gpu_pending)
        if self._gpu_pending:
            tooltip = "Starting the GPU mode..."
        elif implot_installed():
            tooltip = "Draw with ImPlot on the GPU: smooth scrolling up to the display's refresh rate, for less CPU"
        else:
            tooltip = "GPU plotting needs the 'implot' extra: pip install blinkview[implot]"
        self.gpu_action.setToolTip(tooltip)

    def _on_gpu_mode_prepared(self):
        """prepare_gpu_mode() knows now whether the GPU mode runs: switch if still wanted."""
        if not isValid(self) or not self._gpu_pending:
            return
        self._gpu_pending = False
        self._sync_renderer()

    def _on_canvas_failed(self, reason: str):
        """The GPU canvas could not start or draw: back to pyqtgraph for this run."""
        if self._canvas is None:
            return
        self.renderer = RENDERER_PYQTGRAPH
        self._sync_renderer()
        MessageBox.warning(self, "GPU Plotting Failed", f"Back to the standard plot.\n\n{reason}")

    def _drop_pyqtgraph_plots(self):
        """Empties the pyqtgraph scene and forgets its items: the canvas draws instead."""
        self.graph_view.clear()
        self._playhead_lines = []
        self._overview_playhead_line = None
        self.overview_plot = None
        self.region = None
        self.plot_range_states.clear()
        for s in self.series_list:
            s.curve = None
            s.overview_curve = None
            s.plot_item = None

    def reset_view(self):
        self.set_autoscroll(True)
        self.set_split_mode(self.is_split)

    def _parse_duration(self, text: str) -> Optional[float]:
        """Parses strings like '10s', '5m', '2h' into total seconds."""
        # Shared with the agent's check of a saved view, so what it accepts the plot can open
        return parse_plot_duration(text)

    def _on_duration_changed(self, text: str):
        seconds = self._parse_duration(text)
        if seconds is None or seconds <= 0:
            return

        self.view_duration = seconds
        self.view_duration_text = text
        self._schedule_view_save()

        # REPLAY: is_auto_scroll is a LIVE-only concept (see follow_playback's class-level
        # comment) - anchor on the playhead while following, or the current browsed center
        # otherwise, then actually re-fetch the wider/narrower window. Without the refetch here,
        # _update_plots() below would just re-slice whatever _refetch_replay_window last fetched
        # for the OLD duration, so widening the window would show nothing new at the edges.
        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            canvas_range = self._canvas.view_range() if self._canvas is not None else None
            if self.follow_playback:
                center = clock.current_ts_ns / 1_000_000_000.0
            elif canvas_range is not None:
                center = (canvas_range[0] + canvas_range[1]) / 2.0
            elif self.region:
                cur_min, cur_max = self.region.getRegion()
                center = (cur_min + cur_max) / 2.0
            elif self.series_list and self.series_list[0].plot_item:
                cur_min, cur_max = self.series_list[0].plot_item.viewRange()[0]
                center = (cur_min + cur_max) / 2.0
            else:
                center = clock.current_ts_ns / 1_000_000_000.0

            half = self.view_duration / 2.0
            start_time, end_time = center - half, center + half
            self._apply_view_range(start_time, end_time)
            self._refetch_replay_window(start_time, end_time)
            self._update_plots()
            return

        latest_now = self._get_latest_timestamp()

        if latest_now > 0:
            if self.is_auto_scroll:
                self._apply_view_range(latest_now - self.view_duration, latest_now)
            else:
                # --- FIX START ---
                # Safely get the current 'right edge' of the view
                canvas_range = self._canvas.view_range() if self._canvas is not None else None
                if canvas_range is not None:
                    current_max_x = canvas_range[1]
                elif self.region:
                    _, current_max_x = self.region.getRegion()
                elif self.series_list and self.series_list[0].plot_item:
                    # Fallback: Get it directly from the plot's view range
                    _, current_max_x = self.series_list[0].plot_item.viewRange()[0]
                else:
                    current_max_x = latest_now
                # --- FIX END ---

                self._apply_view_range(current_max_x - self.view_duration, current_max_x)

            # Force redraw for the new duration
            self._update_plots()

    def _init_module_channels(self, module: ModuleIdentity, num_channels: int, anchor_seq: dtypes.SEQ_TYPE):
        """Called exactly once per module when data first arrives."""
        # 1. Handle the buffer creation here so it's centralized
        buf = ModuleBuffer(
            max_points=self.max_points,
            num_channels=num_channels,
            last_seq=anchor_seq,
        )
        self.buffers[module] = buf

        # 2. Setup the UI series list
        # Restored (persisted-layout) series can reference channel indices that
        # no longer exist if the discovered channel count for this module has
        # since shrunk (e.g. variable-arity telemetry lines) - drop those so we
        # never index past num_channels in the downsample kernels.
        stale_ids = {id(s) for s in self.series_list if s.module == module and s.index >= num_channels}
        if stale_ids:
            self.series_list = [s for s in self.series_list if id(s) not in stale_ids]

        if not any(s.module == module for s in self.series_list):
            start_idx = len(self.series_list)
            for i in range(num_channels):
                self.series_list.append(
                    SeriesContainer(
                        module=module,
                        index=i,
                        name=f"{module.short_name} {i}" if num_channels > 1 else module.short_name,
                        color=self.get_color(start_idx + i).name(),
                        visible=True,
                    )
                )

        self.set_split_mode(self.is_split)
        return buf  # Return it so apply_updates can use it immediately

    def get_color(self, i: int) -> QColor:
        return QColor.fromHsv((120 + i * 80) % 360, 255, 255)

    @property
    def total_series_count(self) -> int:
        return len(self.series_list)

    def _clock(self):
        """Read-only access to the global registry.playback_clock. Only PlaybackControlWidget
        ever calls clock.tick() (it's constructed before any tab, so it always ticks first in
        the same GUIContext heartbeat) - this widget must only read mode/current_ts_ns/
        is_playing, never advance it itself. Mirrors LogViewerWidget._clock() exactly."""
        registry = self.gui_context.registry
        return registry.playback_clock if registry is not None else None

    def _active_buffer(self, module: ModuleIdentity):
        """Whichever buffer the render/downsample path should read for this module: the
        live-tailing ModuleBuffer ring normally, or this module's ReplayWindowBuffer while the
        global playback clock is in REPLAY. A pure function of clock.mode each call - unlike
        LogViewerWidget's `_playback_anchored` bookkeeping, pyqtgraph's .setData() has no
        equivalent of a text-widget rebuild to guard against re-doing every tick, so there's
        nothing to cache here."""
        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            return self.replay_buffers.get(module)
        return self.buffers.get(module)

    def _make_playhead_line(self) -> "pg.InfiniteLine":
        """A vertical marker for registry.playback_clock.current_ts_ns, added to a plot at
        construction time (set_split_mode) and repositioned every tick (_update_playhead_lines).
        Starts hidden - shown only while the clock is actually in REPLAY."""
        line = self._pg.InfiniteLine(angle=90, movable=False, pen=self._pg.mkPen((0, 220, 220), width=1))
        line.setZValue(50)
        line.hide()
        return line

    def _update_playhead_lines(self):
        """Repositions (and shows/hides) every playhead line to match the clock's current
        virtual time. Deliberately unconditional on playhead_active/force in apply_updates - a
        single InfiniteLine.setPos() per plot is cheap enough not to need that stationary-skip
        optimization, and the line must still track a paused, manually-panned REPLAY session
        (following=False) rather than only while this widget is actively follow-fetching."""
        clock = self._clock()
        in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY

        lines = self._playhead_lines
        if self._overview_playhead_line is not None:
            lines = (*lines, self._overview_playhead_line)

        if in_replay:
            playhead_x = clock.current_ts_ns / 1_000_000_000.0
            for line in lines:
                line.setPos(playhead_x)
                if not line.isVisible():
                    line.show()
        else:
            for line in lines:
                if line.isVisible():
                    line.hide()

    def apply_updates(self, force: bool = False):
        # A plot in a background tab would still fetch and redraw every tick, and several open
        # plots add up; showEvent catches up.
        if not force and not self.isVisible():
            return
        registry = self.gui_context.registry
        now_ns_func = registry.now_ns
        now_ns = now_ns_func()

        # After a session rotation the pool holds only the new session's rows - re-seed every
        # buffer from scratch (SEQ_NONE refetches the newest max_points) and redraw.
        generation = session_generation_of(registry)
        if generation != self._session_generation:
            self._session_generation = generation
            self._reset_buffers(SEQ_NONE)
            force = True

        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.LIVE:
            # Always ready to follow the next REPLAY session - the only place follow_playback
            # resets to True, matching log_viewer.py's REPLAY->LIVE exit branch (a local pan
            # detach during one REPLAY session must not carry over and silently skip the next).
            self.follow_playback = True
        following = clock is not None and clock.mode is PlaybackMode.REPLAY and self.follow_playback

        # Peeked before the throttle gate itself (cheap - a couple of attribute reads on the
        # clock) so the gate can choose its own cadence: the fast 10Hz follow interval only
        # while there's actually something moving to track (playing, or the playhead moved
        # since the last tick that got past this gate), the same slower steady-state cadence as
        # LIVE viewing otherwise. Without this, a REPLAY session paused on a single frame would
        # poll - and re-run this whole method's body, including the per-module LIVE-ring-
        # freshness loop below - at 10Hz forever for nothing to show, which is measurable idle
        # CPU for a view that's supposed to be sitting still.
        current_ts_ns = clock.current_ts_ns if clock is not None else 0
        playhead_active = following and (clock.is_playing or current_ts_ns != self._last_followed_ts_ns)

        # --- THROTTLE GATE ---
        # If we are significantly ahead of our target interval, bail early.
        # The 10ms deadzone ensures we don't miss a cycle due to tiny clock jitters.
        deadzone_ns = 10_000_000
        gate_interval_ns = self.REPLAY_FOLLOW_UPDATE_INTERVAL_NS if playhead_active else self._update_interval_ns
        # BYPASS: Ignore the timer if a manual update was forced
        if not force and (now_ns - self._last_update_ns) < (gate_interval_ns - deadzone_ns):
            return

        self._last_update_ns = now_ns

        updated = force
        log_pool = registry.central.log_pool
        array_pool = registry.system_ctx.array_pool

        # 1. Global High-Watermark (Quickest check to see if log moved at all)
        global_latest_seq = log_pool.latest_sequence()

        # Determine fetch throttle (0 delay if scrolling, 500ms if looking at history)
        fetch_throttle_ns = 0 if self.is_auto_scroll else 500_000_000

        max_points = self.max_points

        for module in self.modules:
            buf = self.buffers.get(module)

            # --- GATE 1: Visibility ---
            # If we have a buffer and series list, but nothing is visible, skip.
            # If buf is None, we must proceed to discovery.
            if buf is not None and len(self.series_list) > 0:
                if not any(s.visible for s in self.series_list if s.module == module):
                    continue

            # --- GATE 2: Sequence & Freshness Gate ---
            # Skip ONLY if we've fetched before AND the log hasn't advanced.
            if buf and buf.last_fetch_ns > 0 and buf.last_seq >= global_latest_seq:
                continue

            # --- GATE 3: History Throttling ---
            if buf and not self.is_auto_scroll:
                if (now_ns - buf.last_fetch_ns) < fetch_throttle_ns:
                    continue

            # Prepare for fetch/discovery
            current_module_seq = buf.last_seq if buf else self.log_seq
            target_cols = buf.num_channels if buf else 0

            # === PEEK LOGIC (Discovery) ===
            if target_cols == 0:
                anchor_seq, channels = get_telemetry_anchor(
                    log_pool, module.id, current_module_seq, self._discovery_workspace, max_points
                )
                if channels > 0:
                    # This initializes buf and updates self.buffers[module]
                    initial_watermark = dtypes.SEQ_TYPE(anchor_seq - 1) if anchor_seq > 0 else dtypes.SEQ_NONE
                    buf = self._init_module_channels(module, channels, initial_watermark)
                    target_cols = channels
                    current_module_seq = buf.last_seq
                else:
                    continue
            # === FETCH LOGIC ===
            # No effective_mask passed - fetch_telemetry_arrays defaults to a permissive
            # (unfiltered) mask, matching this call's pre-existing behavior exactly. The
            # underlying kernels support level/module filtering identical to the log views'
            # (ops/telemetry.py), but wiring a real filter source (shared with a log view tab? a
            # dedicated plotter filter?) into this call is a deliberately separate follow-up.
            with fetch_telemetry_arrays(
                array_pool, log_pool, module.id, current_module_seq, target_cols, buf.temp_floats, max_points
            ) as batch:
                # Advance the log watermark
                buf.last_seq = batch.watermark
                buf.last_fetch_ns = now_ns
                if buf.update(batch):
                    updated = True

        # === REPLAY-FOLLOW FETCH ===
        # Runs independently of the LIVE loop above (which keeps running regardless of clock
        # mode - it's the only path that discovers a never-before-seen module's num_channels,
        # and keeps the live ring warm for a quick return to LIVE). Populates replay_buffers
        # (never `buffers`, so scrubbing the past can never corrupt the live ring's forward
        # watermark) with a window centered on the clock's current virtual time. clock/following/
        # current_ts_ns/playhead_active were already computed above (needed there for the
        # throttle gate itself) - just latch the watermark used for next tick's comparison here.
        if following:
            self._last_followed_ts_ns = current_ts_ns

        self._update_playhead_lines()
        self._sync_autoscroll_button()

        in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY
        follow_half_span_ns = max(1, int(self.view_duration * 1_000_000_000 / 2))
        replay_pending_drawn = False

        if playhead_active and (now_ns - self._replay_prev_fetch_ns) >= self.REPLAY_FOLLOW_UPDATE_INTERVAL_NS:
            self._replay_prev_fetch_ns = now_ns
            if self._fetch_replay_windows(self.modules, current_ts_ns, follow_half_span_ns, now_ns):
                updated = True
        elif in_replay:
            # A module discovered while the playhead is stationary (e.g. dropped in while paused,
            # or while browsing a manually-panned window) would otherwise never get a replay
            # window - the follow fetch above only runs while the playhead moves, and the browse
            # fetch only on pan/zoom. One-shot fetch just those modules for the current view.
            pending = [m for m in self.modules if m in self.buffers and m not in self.replay_buffers]
            if pending:
                view_range = None if following else self._current_view_range_s()
                if view_range is not None:
                    anchor_ts_ns = int(round((view_range[0] + view_range[1]) / 2.0 * 1_000_000_000))
                    half_span_ns = max(1, int(round((view_range[1] - view_range[0]) / 2.0 * 1_000_000_000)))
                else:
                    anchor_ts_ns, half_span_ns = current_ts_ns, follow_half_span_ns
                self._fetch_replay_windows(pending, anchor_ts_ns, half_span_ns, now_ns)
                replay_pending_drawn = True
                updated = True

        # 1. Handle Auto-Scroll (Moves the camera)

        # 2. Main Plot Update (Viewport clipped, high frequency)
        # We call this if data arrived OR if the view moved (Auto-scroll/Manual)

        # No setUpdatesEnabled(False/True) around this: Qt doesn't paint before it returns anyway,
        # and turning updates back on repainted the whole view, overview included, every tick.
        try:
            if following and (force or playhead_active):
                # Centered on the playhead (per product decision - shows a bit of already-
                # buffered "future" rather than trailing behind it like LIVE auto-scroll does).
                center_s = clock.current_ts_ns / 1_000_000_000.0
                half_duration = self.view_duration / 2.0
                self._apply_view_range(center_s - half_duration, center_s + half_duration, force=force)
                updated = True
            elif clock is not None and clock.mode is PlaybackMode.REPLAY:
                pass  # Browsing a manually-panned REPLAY window - view range left alone (Phase 4)
            elif self.is_auto_scroll:
                latency_offset = self.data_update_interval_ns
                # latency_offset = 1_000_000_000
                latest_time = (now_ns - latency_offset) / 1_000_000_000.0
                self._apply_view_range(latest_time - self.view_duration, latest_time, force=force)
                updated = True

            time_since_data = now_ns - self._last_data_update_ns
            # While following playback, redraw only when the playhead actually moved this tick
            # (playing, or scrubbed to a new position) - not on a fixed timer. A paused,
            # stationary REPLAY scrub has nothing new to show, so unlike the LIVE/auto-scroll
            # path below (which still redraws on a timer even absent a fresh fetch), skip the
            # full _update_plots() pass entirely rather than repainting the same frame at 10Hz.
            if following:
                should_redraw = force or playhead_active or replay_pending_drawn
            else:
                should_redraw = force or replay_pending_drawn or time_since_data >= self.data_update_interval_ns
            if should_redraw:
                self._update_plots()
                self._last_data_update_ns = now_ns

            # 3. Overview Update (Full buffer, low frequency)
            if self.show_overview:
                time_since_ov = now_ns - self._last_overview_update_ns

                # FORCE update if the main loop is slower than the overview timer
                # OR if the overview timer has naturally expired.
                is_ov_due = time_since_ov >= (self._overview_update_interval_ns - deadzone_ns * 3)
                main_is_slower = self._update_interval_ns >= self._overview_update_interval_ns

                if force or is_ov_due or main_is_slower:
                    has_new_data = any(
                        buf.is_dirty_overview for buf in (*self.buffers.values(), *self.replay_buffers.values())
                    )
                    # Only draw if there's actually something new to show
                    if force or has_new_data or self.is_auto_scroll:
                        self._update_overview()
                        self._last_overview_update_ns = now_ns

                    for buf in self.buffers.values():
                        buf.is_dirty_overview = False
                    for buf in self.replay_buffers.values():
                        buf.is_dirty_overview = False
        finally:
            self._apply_view_transforms()

        # 4. Final Cleanup: Clear dirty flags only after both consumers had their turn
        for buf in self.buffers.values():
            buf.is_dirty = False
        for buf in self.replay_buffers.values():
            buf.is_dirty = False

    def get_state(self):
        if self.plot_id:
            return {"tab_name": self.tab_name, "id": self.plot_id}
        return self._setup_state()

    def _setup_state(self) -> dict:
        """The plot's setup: what a saved view stores (VIEW_SETUP_KEYS), and an ad hoc plot's
        layout state."""
        series = []
        for s in self.series_list:
            series.append(
                {
                    "module": s.module.name_with_device(),
                    "index": s.index,
                    "name": s.name,
                    "color": s.color,
                    "visible": s.visible,
                    "is_discrete": s.is_discrete,
                }
            )
        state = {
            "modules": [m.name_with_device() for m in self.modules],
            "is_split": self.is_split,
            "series": series,
            "view_duration": self.view_duration_text,
            "show_overview": self.show_overview,
            "update_freq": self.update_freq_text,
        }
        if self.renderer != RENDERER_PYQTGRAPH:
            state["renderer"] = self.renderer
        return state

    # --- Saved plot view (wiki:plans/saved-plot-views.md) ---

    def _bind_view(self, plot_id: str, name: Optional[str] = None):
        """Links this plot to /plots/<plot_id> of the GUI config: the saved setup is applied
        when it arrives, and every change is written back. `name` is given when the view was
        just written from this plot's own setup (save_as_view)."""
        self.plot_id = plot_id
        self._last_sent_setup = self._setup_state() if name else None
        if name:
            self._set_view_name(name)
        self.node = self.gui_context.gui_config_manager.create_node(
            f"/{PLOTS_ROOT}/{plot_id}", on_update=self._on_view_config
        )
        self.node.signal_deleted.connect(self._on_view_deleted)

    def _on_view_config(self, config, _schema):
        # Nothing yet: the first fetch may have run before the write that created the view
        # (both go through the thread pool). That write's broadcast fetches again.
        if not isinstance(config, dict) or not config.get("name"):
            return
        self._view_loaded = True
        if config["name"] != self.view_name:
            self._set_view_name(config["name"])

        # A change of ours not written yet wins; it is written on top of this.
        if self._view_save_timer.isActive():
            return
        setup = {key: config[key] for key in VIEW_SETUP_KEYS if key in config}
        if setup == self._last_sent_setup:
            # Our own write coming back. A change made before the view had loaded wasn't
            # saved (_schedule_view_save waits for it): write it now.
            if self._setup_state() != setup:
                self._schedule_view_save()
            return
        current = self._setup_state()
        if all(current.get(key) == value for key, value in setup.items()):
            return
        self._apply_view_setup(setup)

    def _apply_view_setup(self, setup: dict):
        """Replaces the setup of the open plot with a saved view's (a view just opened, or one
        changed elsewhere: Claude, another window, Reload)."""
        self._applying_view = True
        try:
            # Series rediscover their channels and refetch their history (log_seq is SEQ_NONE).
            self.buffers = {}
            self.replay_buffers = {}
            self._restore_setup(setup)

            combo = self.duration_combo
            combo.blockSignals(True)
            idx = combo.findText(self.view_duration_text)
            if idx >= 0:
                combo.setCurrentIndex(idx)
            else:
                combo.setCurrentText(self.view_duration_text)
            combo.blockSignals(False)
            self.overview_action.setChecked(self.show_overview)
            self.split_action.setChecked(self.is_split)

            if (self.renderer == RENDERER_IMPLOT) != (self._canvas is not None):
                self._sync_renderer()  # also rebuilds the plots
                return
            self._fill_freq_combo()
            if self.series_list or self._canvas is not None:
                self.set_split_mode(self.is_split)
            else:
                # set_split_mode does nothing without series: drop the old plots here. Series
                # are made once a module's data arrives.
                self.graph_view.clear()
                self._playhead_lines = []
                self._overview_playhead_line = None
                self.overview_plot = None
                self.region = None
                self.apply_updates(force=True)
        finally:
            self._applying_view = False

    def _schedule_view_save(self):
        if self.node is None or not self._view_loaded or self._applying_view:
            return
        self._view_save_timer.start()

    def _flush_view_save(self):
        if self.node is None or not self._view_loaded:
            return
        setup = self._setup_state()
        # Keys this plot doesn't know (written by hand or by a newer version) are kept.
        config = {**self.node.config, **setup, "id": self.plot_id, "name": self.view_name}
        if "renderer" not in setup:
            config.pop("renderer", None)  # back to the default renderer, which isn't written
        if config != self.node.config:
            self._last_sent_setup = setup
            self.node.send_config(config)

    def _on_view_deleted(self):
        self.node = None
        self.plot_id = None
        self._view_save_timer.stop()
        self.signal_destroy.emit(self)

    def _set_view_name(self, name: str):
        self.view_name = name
        self._set_title(plot_view_title(name))

    def _set_title(self, title: str):
        """Renames the tab or the detached window holding this plot."""
        self.tab_name = title
        parent = self.parentWidget()
        while parent is not None:
            if isinstance(parent, QTabWidget):
                index = parent.indexOf(self)
                if index >= 0:
                    parent.setTabText(index, title)
                break
            parent = parent.parentWidget()
        window = self.window()
        if window is not self and getattr(window, "widget", None) is self:  # DetachedTabWindow
            window.title = title
            window.setWindowTitle(titled(f"{title} - BlinkView"))

    def _populate_view_menu(self):
        menu = self.view_menu
        menu.clear()
        if self.plot_id:
            current = menu.addAction(f"Saved as '{self.view_name or self.plot_id}'")
            current.setEnabled(False)
            menu.addSeparator()
            menu.addAction("Rename View...", self.prompt_rename_view)
            menu.addAction("Delete View...", self.prompt_delete_view)
        else:
            menu.addAction("Save as View...", self.prompt_save_as_view)

    def prompt_save_as_view(self):
        name, ok = QInputDialog.getText(self, titled("Save Plot View"), "Name for this plot view:")
        if ok and name.strip():
            self.save_as_view(name.strip())

    def save_as_view(self, name: str):
        """Saves this ad hoc plot's setup as a new view and binds the plot to it."""
        if self.plot_id:
            return None
        manager = self.gui_context.gui_config_manager
        plot_id, write = add_plot_view(
            manager.manager, self.gui_context.registry.system_ctx.tasks.run_task, name, self._setup_state()
        )
        self._bind_view(plot_id, name)
        return write

    def prompt_rename_view(self):
        if not self.plot_id:
            return
        name, ok = QInputDialog.getText(self, titled("Rename Plot View"), "New name:", text=self.view_name or "")
        if ok and name.strip():
            self.rename_view(name.strip())

    def rename_view(self, name: str):
        if self.node is None:
            return
        self._set_view_name(name)
        self._view_save_timer.stop()
        self._flush_view_save()

    def prompt_delete_view(self):
        if self.node is None:
            return
        reply = MessageBox.question(
            self,
            "Delete Plot View?",
            f"Permanently delete the plot view '{self.view_name}'?\nThis closes the plot. This cannot be undone.",
        )
        if reply == MessageBox.Btn.Yes:
            self.node.delete()

    def set_split_mode(self, split: bool):
        pg = self._pg
        self.is_split = split
        self._schedule_view_save()
        if self._canvas is not None:
            # The canvas lays the plots out every frame from series_list / is_split / show_overview.
            self._canvas.reset_layout()
            self.apply_updates(force=True)
            return
        if not self.series_list:
            return

        saved_range = None
        if self.series_list and self.series_list[0].plot_item:
            saved_range = self.series_list[0].plot_item.viewRange()[0]

        self.plot_range_states.clear()

        # Clear the layout to start fresh
        self.graph_view.clear()

        # graph_view.clear() destroyed the previous lines along with everything else - drop our
        # Python-side references too, rebuilt below alongside the plots/curves.
        self._playhead_lines = []
        self._overview_playhead_line = None

        # Track the vertical row index in the GraphicsLayout
        current_row = 0
        LEFT_AXIS_WIDTH = 65

        has_name_collisions = self.has_name_collisions()

        # --- 1. Setup Overview Plot (Conditional) ---
        if self.show_overview:
            self.overview_plot = self.graph_view.addPlot(
                row=current_row,
                col=0,
                axisItems={"bottom": pg.DateAxisItem(orientation="bottom")},
            )
            self.overview_plot.setMaximumHeight(200)
            self.overview_plot.enableAutoRange(axis="y", enable=False)
            self._overview_data_x = None
            self.overview_plot.getAxis("left").setWidth(LEFT_AXIS_WIDTH)

            # Setup Region/Slider
            latest_now = self._get_latest_timestamp()
            current_now = latest_now if latest_now > 0 else 60
            start_region = current_now - self.view_duration
            self.region = pg.LinearRegionItem([start_region, current_now])
            self.region.setZValue(10)
            self.overview_plot.addItem(self.region)

            # Connect signals for two-way syncing
            self.region.sigRegionChanged.connect(self._on_region_changed)

            self._overview_playhead_line = self._make_playhead_line()
            self.overview_plot.addItem(self._overview_playhead_line)

            current_row += 1
        else:
            # CRITICAL: Nullify references so other methods know to skip overview logic
            self.overview_plot = None
            self.region = None

        # --- 2. Setup Main Plots ---
        shared_plot = None
        legend = None

        if not self.is_split:
            # SINGLE PLOT MODE
            shared_plot = self.graph_view.addPlot(
                row=current_row, col=0, axisItems={"bottom": pg.DateAxisItem(orientation="bottom")}
            )

            _show_y_grid(shared_plot)
            shared_plot.enableAutoRange(axis="y", enable=False)
            shared_plot.getAxis("left").setWidth(LEFT_AXIS_WIDTH)

            # shared_plot.getAxis("bottom").setStyle(showValues=False)
            # shared_plot.setAutoVisible(y=True)

            if self.total_series_count > 1:
                legend = shared_plot.addLegend()

            # Connect range changes to the overview slider if it exists
            shared_plot.sigRangeChangedManually.connect(self._on_main_plot_range_changed)

            line = self._make_playhead_line()
            shared_plot.addItem(line)
            self._playhead_lines.append(line)

        # --- 3. Create Curves and Split Plots ---
        for i, s in enumerate(self.series_list):
            title_text = s.module.name_with_device() if has_name_collisions else s.name
            if self.is_split:
                # MULTI-PLOT MODE (One per channel)
                p = self.graph_view.addPlot(
                    row=current_row + i, col=0, axisItems={"bottom": pg.DateAxisItem(orientation="bottom")}
                )
                p.setTitle(title_text)
                p.enableAutoRange(axis="y", enable=False)
                _show_y_grid(p)
                p.getAxis("left").setWidth(LEFT_AXIS_WIDTH)
                # p.getAxis("bottom").setStyle(showValues=False)
                # p.setAutoVisible(y=True)

                # Link all split plots to the same X-axis
                if i > 0:
                    p.setXLink(self.series_list[0].plot_item)

                # Only need to connect the first plot to the overview (since they are linked)
                if i == 0 or True:
                    p.sigRangeChangedManually.connect(self._on_main_plot_range_changed)

                s.plot_item = p

                p.setVisible(s.visible)

                line = self._make_playhead_line()
                p.addItem(line)
                self._playhead_lines.append(line)
            else:
                s.plot_item = shared_plot

            # Create/Update Main Curves
            # s.curve = s.plot_item.plot(pen=s.color, name=s.name, clipToView=True, skipFiniteCheck=True, antialias=False)
            s.curve = pg.PlotCurveItem(pen=s.color, name=title_text, clipToView=True, skipFiniteCheck=True)
            s.curve.setZValue(len(self.series_list) - i)
            s.plot_item.addItem(s.curve)
            s.curve.setVisible(s.visible)

            # Create/Update Overview Curves
            if self.show_overview:
                # s.overview_curve = self.overview_plot.plot(pen=s.color)
                s.overview_curve = pg.PlotCurveItem(pen=s.color)
                s.overview_curve.setZValue(len(self.series_list) - i)
                self.overview_plot.addItem(s.overview_curve)
                s.overview_curve.setVisible(s.visible)
            else:
                # CRITICAL: Ensure the update loop doesn't try to draw a non-existent curve
                s.overview_curve = None

        if saved_range and self.series_list and self.series_list[0].plot_item:
            self.series_list[0].plot_item.setXRange(saved_range[0], saved_range[1], padding=0)

            # Reset internal series trackers so they don't think they've
            # already drawn this range on the NEW curve objects
        for s in self.series_list:
            s._last_t_min = -1.0
            s._last_t_max = -1.0

        self._update_playhead_lines()
        self._update_axis_visibility()

        # Finalize UI
        if legend:
            self._setup_legend_callbacks(legend)

        # Initial data push
        self.apply_updates(force=True)

    def _apply_view_transforms(self):
        """Runs the plots' deferred range work now. pyqtgraph's ViewBox leaves auto-ranging and
        applying a range to its transform to prepareForPaint(), and the changes made there
        scheduled a second paint: two repaints per tick (~30 % CPU at 60 Hz, ~17 % with one;
        wiki:plans/implot-plotter.md)."""
        if self._canvas is not None:
            return
        self._fit_overview_x()
        items = {s.plot_item for s in self.series_list if s.plot_item is not None}
        if self.overview_plot is not None:
            items.add(self.overview_plot)
        for item in items:
            item.getViewBox().prepareForPaint()

    def _fit_overview_x(self):
        """Keeps the overview's x range until the data, the region or the playhead reaches its
        edge, then refits it with OVERVIEW_X_MARGIN to spare on the right, where data arrives. Auto-ranged, it moved with every
        new sample, and each move rebuilt its date axis labels: ~1 ms a redraw, a fifth of a
        1 Hz plot's cost (wiki:findings/blinkview/py-pyqtgraph-plot-paints-are-now-dominated-by-the-two-dateaxisi.md).
        It also refits once it is a third wider than a refit would make it, as after a session
        rotation."""
        plot = self.overview_plot
        if plot is None or self._overview_data_x is None:
            return
        lo, hi = self._overview_data_x
        if self.region is not None:
            region_lo, region_hi = self.region.getRegion()
            lo, hi = min(lo, region_lo), max(hi, region_hi)
        line = self._overview_playhead_line
        if line is not None and line.isVisible():
            x = line.value()
            lo, hi = min(lo, x), max(hi, x)
        if not (math.isfinite(lo) and math.isfinite(hi)):
            return

        vb = plot.getViewBox()
        (view_lo, view_hi), _ = vb.viewRange()
        span = hi - lo
        margin = span * OVERVIEW_X_MARGIN if span > 0 else 1.0
        if (
            not vb.state["autoRange"][0]
            and view_lo <= lo
            and hi <= view_hi
            and 0.75 * (view_hi - view_lo) <= span + margin
        ):
            return
        vb.setXRange(lo, hi + margin, padding=0)

    def _update_plots(self):
        if self._canvas is not None:
            # The canvas downsamples what is in view on each frame it draws.
            self._canvas.mark_dirty()
            return
        series_list = self.series_list
        if not series_list:
            return

        plot_item_primary = series_list[0].plot_item
        if plot_item_primary is None:
            return

        view_range = plot_item_primary.viewRange()
        t_min, t_max = view_range[0]

        if self.is_auto_scroll:
            t_max += (self.data_update_interval_ns / 1_000_000_000.0) * 1.2

        num_bins = self._get_target_resolution(plot_item_primary)

        # Format: { plot_object: [current_min, current_max, has_data_flag] }
        frame_bounds = {}

        self.graph_view.blockSignals(True)
        try:
            for module in self.modules:
                buf = self._active_buffer(module)
                if not buf or buf.size == 0:
                    continue

                bundle = buf.bundle()
                buf_newest_ts = buf.x_data[buf.head - 1] if buf.size > 0 else 0

                for s in series_list:
                    if s.module != module or not s.visible:
                        continue

                    view_moved = s._last_t_min != t_min or s._last_t_max != t_max or s._last_bins != num_bins
                    data_visible = self.is_auto_scroll or buf_newest_ts >= t_min

                    # 1. Update data and cache the bounds ONLY if moved or dirty
                    if view_moved or (buf.is_dirty and data_visible):
                        s.buf_idx = 1 - s.buf_idx

                        n, y_min, y_max = nb_slice_and_downsample(
                            bundle,
                            s.index,
                            s.main_x[s.buf_idx],
                            s.main_y[s.buf_idx],
                            t_min,
                            t_max,
                            num_bins,
                            PLOT_INTERPOLATION_MODE_DISCRETE if s.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR,
                        )
                        s.curve.setData(s.main_x[s.buf_idx][:n], s.main_y[s.buf_idx][:n])

                        s._last_t_min, s._last_t_max, s._last_bins = t_min, t_max, num_bins

                        # CACHE THE LIMITS FOR THIS SERIES
                        if n > 0:
                            s._last_y_min = y_min
                            s._last_y_max = y_max
                        else:
                            s._last_y_min = None
                            s._last_y_max = None

                    # 2. AGGREGATION: ALWAYS contribute cached bounds to the frame,
                    # even if the series didn't physically update this frame.
                    if getattr(s, "_last_y_min", None) is not None:
                        if s.plot_item not in frame_bounds:
                            frame_bounds[s.plot_item] = [s._last_y_min, s._last_y_max, True]
                        else:
                            b = frame_bounds[s.plot_item]
                            if s._last_y_min < b[0]:
                                b[0] = s._last_y_min
                            if s._last_y_max > b[1]:
                                b[1] = s._last_y_max

            # 3. Apply Hysteresis
            for p_item, (y_min, y_max, _) in frame_bounds.items():
                self._apply_hysteresis_to_plot(p_item, y_min, y_max)

        finally:
            self.graph_view.blockSignals(False)

    def _update_overview(self):
        if self._canvas is not None:
            self._canvas.mark_overview_dirty()
            return
        # Fixed resolution for the small strip
        series_list = self.series_list
        if not series_list:
            return

        # Ensure we have a plot to scale
        if not self.overview_plot:
            return

        ov_bins = self._get_target_resolution(self.overview_plot)

        # Aggregator for the overview's Y-axis
        ov_min = float("inf")
        ov_max = float("-inf")
        x_first = float("inf")
        x_last = float("-inf")
        has_data = False

        for module in self.modules:
            buf = self._active_buffer(module)
            # We only skip the DRAW if not dirty, but we still need
            # the range if we're going to scale correctly.
            if not buf or buf.size == 0:
                continue

            # buf.bundle().data_start already encodes each buffer type's own wraparound rule
            # correctly (ModuleBuffer's ring head vs. ReplayWindowBuffer's always-0) - reusing
            # it here instead of recomputing inline avoids baking in a ring-specific assumption.
            data_start = buf.bundle().data_start

            for s in series_list:
                if s.module != module or not s.overview_curve or not s.visible:
                    continue

                # Capture the n, y_min, y_max from Numba
                n_ov, y_min, y_max = nb_downsample_inplace(
                    buf.x_data,
                    buf.x_data_int64,
                    buf.y_data,
                    s.index,
                    data_start,
                    buf.size,
                    s.ov_x[s.buf_idx],
                    s.ov_y[s.buf_idx],
                    ov_bins,
                    PLOT_INTERPOLATION_MODE_DISCRETE if s.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR,
                )

                if n_ov > 0:
                    ov_x = s.ov_x[s.buf_idx]
                    s.overview_curve.setData(ov_x[:n_ov], s.ov_y[s.buf_idx][:n_ov])

                    # Aggregate bounds
                    if y_min < ov_min:
                        ov_min = y_min
                    if y_max > ov_max:
                        ov_max = y_max
                    x_first = min(x_first, float(ov_x[0]))
                    x_last = max(x_last, float(ov_x[n_ov - 1]))
                    has_data = True

        # 🚀 Apply hysteresis to the Overview Plot
        if has_data:
            self._apply_hysteresis_to_plot(self.overview_plot, ov_min, ov_max)
            self._overview_data_x = (x_first, x_last)

        if self.region and self.series_list and self.series_list[0].plot_item:
            v_range = self.series_list[0].plot_item.viewRange()
            rlow, rhigh = v_range[0]

            self.region.blockSignals(True)
            self.region.setRegion([rlow, rhigh])
            self.region.blockSignals(False)

    def _apply_hysteresis_to_plot(self, plot_item, y_min, y_max):
        import math

        # If the widget hasn't been drawn yet (height is 0), calculating ticks would cause a
        # ZeroDivisionError in pyqtgraph; the next update catches it.
        vb = plot_item.getViewBox()
        if vb.height() <= 1.0:
            return

        if math.isnan(y_min) or math.isnan(y_max) or math.isinf(y_min) or math.isinf(y_max):
            return

        state = self.plot_range_states.get(plot_item)
        if state is None:
            state = {"min": 0.0, "max": 0.0, "init": False}
            self.plot_range_states[plot_item] = state

        if update_hysteresis_range(state, y_min, y_max):
            plot_item.setYRange(state["min"], state["max"], padding=0, update=True)

    def _scroll_to_now(self):
        """Moves the window to the current system time, regardless of data arrival."""
        if not self.is_auto_scroll:
            return

        # Get current time in seconds (matching your data's timestamp format)
        # Based on your code, this seems to be the registry's now_ns / 1e9
        now_sec = self.gui_context.registry.now_ns() / 1e9

        # Optional: If you want the plot to 'wait' for the first piece of data
        # before it starts flying off into the future:
        # latest_data = self._get_latest_timestamp()
        # if latest_data == 0: return

        self._apply_view_range(now_sec - self.view_duration, now_sec)

    def clear(self):
        # Reset every buffer to the absolute latest sequence in the pool - only newer rows show.
        log_pool = self.gui_context.registry.central.log_pool
        self._reset_buffers(log_pool.latest_sequence())

    def _reset_buffers(self, floor_seq: int):
        """Empties every live and REPLAY buffer, with `floor_seq` as the new forward-fetch
        watermark: the pool's latest sequence for a Clear (only newer rows show), SEQ_NONE after
        a session rotation (refetch everything the new session already has)."""
        # 1. Synchronize the plotter's global pointer
        self.log_seq = floor_seq
        self.latest_seq = floor_seq

        # 2. Reset all individual module buffers to this new watermark
        for buf in self.buffers.values():
            buf.last_seq = floor_seq
            buf.head = 0
            buf.size = 0
            buf.ptr = 0
            buf.is_dirty = True  # Force a redraw of the empty state

        # 2b. Also reset any REPLAY scrub windows - otherwise, while clock.mode is REPLAY,
        # _active_buffer() would keep serving the untouched ReplayWindowBuffer and a Clear click
        # would appear to do nothing.
        for replay_buf in self.replay_buffers.values():
            replay_buf.size = 0
            replay_buf.is_dirty = True  # Force a redraw of the empty state
            replay_buf.is_dirty_overview = True
        self._last_followed_ts_ns = None  # force the next follow tick to re-fetch, not skip
        self._replay_prev_fetch_ns = 0  # ...and don't let the follow-fetch throttle swallow it

        # 3. Clear visual curves
        for series in self.series_list:
            if series.curve:
                series.curve.setData([], [])
            if series.overview_curve:
                series.overview_curve.setData([], [])

        self.plot_range_states.clear()

        # 4. Refresh both components
        self._update_plots()
        self._update_overview()

    def showEvent(self, event):
        super().showEvent(event)
        registry = self.gui_context.registry
        # Shown during construction, before the pipeline exists: the next tick covers it
        if registry is not None and getattr(registry, "central", None) is not None:
            self.apply_updates(force=True)

    def closeEvent(self, event):
        """Cleanup registration when the widget is closed."""
        self._gpu_pending = False
        for canvas in (self._canvas, self._spare_canvas):
            if canvas is not None:
                canvas.shutdown()
        if self.node is not None:
            if self._view_save_timer.isActive():
                self._view_save_timer.stop()
                self._flush_view_save()
            self.node.deregister()
        self.gui_context.deregister_log_target(self)
        self.gui_context.remove_updatable(self)
        super().closeEvent(event)

    def _show_channel_menu(self):
        """Generates a popup menu to toggle specific series visibility."""
        is_name_collisions = self.has_name_collisions()
        menu = QMenu(self)
        for series in self.series_list:
            title = series.module.name_with_device() if is_name_collisions else series.name
            action = QAction(title, menu, checkable=True)
            action.setChecked(series.visible)
            # Use a lambda with default argument to capture current 'series'
            action.triggered.connect(lambda checked, s=series: self.toggle_series(s, checked))
            menu.addAction(action)

        # Position menu under the toolbar button
        button_widget = self.toolbar.widgetForAction(self.channel_btn)
        menu.exec(button_widget.mapToGlobal(button_widget.rect().bottomLeft()))

    def _setup_legend_callbacks(self, legend):
        """Connects legend clicks to our toggle_series logic."""
        for sample, label in legend.items:
            # The 'label' is a LabelItem; its 'item' is the underlying GraphicsWidget
            # We override the click event to trigger our custom logic
            for series in self.series_list:
                if series.name == label.text:
                    # Capture the series in a closure
                    label.mouseClickEvent = lambda ev, s=series: self.toggle_series(s, not s.visible)
                    sample.mouseClickEvent = lambda ev, s=series: self.toggle_series(s, not s.visible)

    def toggle_series(self, series: SeriesContainer, visible: bool):
        series.visible = visible

        if series.curve:
            series.curve.setVisible(visible)

        if series.overview_curve:
            series.overview_curve.setVisible(visible)

        if self.is_split and series.plot_item:
            series.plot_item.setVisible(visible)

        self._schedule_view_save()
        # Force a refresh of both to account for the new/hidden data
        self.apply_updates(force=True)

    def rename_channel(self, index: int, new_name: str):
        """Example of why persistence is great: you just update the container."""
        if 0 <= index < len(self.series_list):
            s = self.series_list[index]
            s.name = new_name
            self._schedule_view_save()
            # If the UI exists, update the legend/label immediately
            if s.curve:
                s.curve.opts["name"] = new_name
                # Note: pyqtgraph legends might need a refresh call here

    def set_autoscroll(self, enabled: bool):
        if self.is_auto_scroll == enabled:
            return

        self.is_auto_scroll = enabled
        self._sync_autoscroll_button()

        # Dynamically toggle labels based on mode
        self._update_axis_visibility()

        if enabled:
            self._update_plots()

    def _on_autoscroll_toggled(self, checked: bool):
        """Handles a click on the toolbar's Auto-Scroll/Follow button. While the clock is in
        REPLAY, this button controls follow_playback instead of is_auto_scroll (see class-level
        comment on autoscroll_action) - is_auto_scroll only means anything for LIVE mode's tail-
        chasing."""
        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            self.follow_playback = checked
            if checked:
                # Force the very next apply_updates tick to re-fetch/re-center immediately
                # rather than waiting for current_ts_ns to change - it may not have moved at
                # all since the user detached, e.g. they panned and released without the clock
                # advancing. Mirrors LogViewerWidget's Resume click.
                self._last_followed_ts_ns = None
            self._sync_autoscroll_button()
        else:
            self.set_autoscroll(checked)

    def _sync_autoscroll_button(self):
        """Keeps the toolbar button's checked state/label matching whichever state it's
        actually controlling right now - is_auto_scroll while LIVE/no clock, follow_playback
        while REPLAY. Called every apply_updates tick (cheap - two no-op-if-unchanged Qt calls)
        so a manual pan that silently detaches follow_playback (_on_main_plot_range_changed/
        _on_region_changed) can't leave the button showing 'Follow: ON' after the view has
        actually stopped following; those two call sites also call this immediately for instant
        feedback instead of waiting up to a tick."""
        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            checked = self.follow_playback
            label = f"Follow: {'ON' if checked else 'OFF'}"
        else:
            checked = self.is_auto_scroll
            label = f"Auto-Scroll: {'ON' if checked else 'OFF'}"

        if self.autoscroll_action.isChecked() != checked:
            self.autoscroll_action.setChecked(checked)
        if self.autoscroll_action.text() != label:
            self.autoscroll_action.setText(label)

    def _update_axis_visibility(self):
        """Shows labels only when paused (not auto-scrolling) to save CPU."""
        show_labels = (not self.is_auto_scroll) or self._update_interval_ns >= 250_000_000

        # 1. Update the main plots
        if self.series_list:
            # In split mode, we only ever want labels on the bottom-most plot anyway
            if self.is_split:
                for i, s in enumerate(self.series_list):
                    if s.plot_item:
                        is_bottom = i == len(self.series_list) - 1
                        # Show values only if it's the bottom plot AND we are paused
                        s.plot_item.getAxis("bottom").setStyle(showValues=(show_labels and is_bottom))
            elif self.series_list[0].plot_item:
                # Single plot mode. No plot item yet: restored series before their first data.
                self.series_list[0].plot_item.getAxis("bottom").setStyle(showValues=show_labels)

        # 2. Update the overview plot (Usually keep labels on here for context, or hide if you're hardcore)
        if self.overview_plot:
            self.overview_plot.getAxis("bottom").setStyle(showValues=True)

    def _apply_view_range(self, start_time: float, end_time: float, force=False):
        """Safely updates both the region and the main plots without triggering feedback loops."""
        if end_time - start_time < 0.1:
            start_time = end_time - 0.1

        if self._canvas is not None:
            self._canvas.set_x_range(start_time, end_time)
            return

        self._is_system_updating = True
        try:
            # 1. Update the overview slider ONLY if it exists
            if self.region:
                now_ns = self.gui_context.registry.now_ns()
                # 33ms is the "sweet spot" for visual smoothness vs CPU usage
                if force:  # or (now_ns - self._last_region_update_ns) > 950_000_000:
                    self.region.blockSignals(True)
                    self.region.setRegion([start_time, end_time])
                    self.region.blockSignals(False)
                    self._last_region_update_ns = now_ns

            # 2. ALWAYS update the main plots (the bottom views)
            # This ensures auto-scroll works even if the overview is hidden
            if self.series_list and self.series_list[0].plot_item:
                self.series_list[0].plot_item.setXRange(start_time, end_time, padding=0)
        finally:
            self._is_system_updating = False

    def _get_latest_timestamp(self) -> float:
        """Finds the most recent timestamp across all active module buffers."""
        latest = 0.0
        for buf in self.buffers.values():
            if buf.size > 0:
                ts = buf.x_data[buf.head - 1]
                if ts > latest:
                    latest = ts
        return latest

    def dragEnterEvent(self, event):
        # We accept the drop if the mime data contains text
        # (Assuming your sidebar drags the module identifier as text)
        if event.mimeData().hasText():
            event.acceptProposedAction()

    def dragMoveEvent(self, event):
        if event.mimeData().hasText():
            event.acceptProposedAction()

    def dropEvent(self, event):
        raw_text = event.mimeData().text().strip()
        if not raw_text:
            return

        # Split lines to automatically handle single or multiple modules
        mod_identifiers = raw_text.split("\n")
        any_added = False

        for mod_identifier in mod_identifiers:
            mod_identifier = mod_identifier.strip()
            if not mod_identifier:
                continue

            module = self.gui_context.id_registry.resolve_module(mod_identifier)

            if not module:
                print(f"Cannot resolve module: {mod_identifier}")
                continue

            if module in self.modules:
                print(f"Module {module.short_name} already in plot.")
                continue

            # Add to tracking list
            self.modules.append(module)
            any_added = True

        if any_added:
            # Trigger your layout updates / plot redraws here if needed
            event.acceptProposedAction()
            self._schedule_view_save()

    def _get_target_resolution(self, plot_item) -> int:
        """Returns the number of bins required based on pixel width."""
        try:
            # Get width in pixels. Fallback to 1920 if not yet rendered.
            width = plot_item.getViewBox().width()
            return int(width) if width > 0 else 1000
        except AttributeError:
            return 1000

    def set_overview_visible(self, visible: bool):
        """Toggles the visibility of the history overview plot."""
        self.show_overview = visible
        self.overview_action.setChecked(visible)
        # Re-triggering split mode will rebuild the GraphicsLayout without the overview row
        self.set_split_mode(self.is_split)

    def _refetch_replay_window(self, t_min_s: float, t_max_s: float):
        """Fetches a telemetry window covering [t_min_s, t_max_s] into each visible module's
        ReplayWindowBuffer - used for the one-shot "browse window" fetch when the user manually
        pans/zooms during REPLAY (see _on_region_changed/_on_main_plot_range_changed). Reuses
        REPLAY_FETCH_CAP as a raw-sample safety bound; the span itself is exactly the requested
        range rather than a separate fixed "browse span" constant, so a manual zoom-out just
        fetches proportionally more without a hardcoded ceiling on how far the user can look."""
        anchor_ts_ns = int(round((t_min_s + t_max_s) / 2.0 * 1_000_000_000))
        half_span_ns = max(1, int(round((t_max_s - t_min_s) / 2.0 * 1_000_000_000)))
        self._fetch_replay_windows(self.modules, anchor_ts_ns, half_span_ns)

    def _fetch_replay_windows(self, modules, anchor_ts_ns: int, half_span_ns: int, now_ns: int = 0) -> bool:
        """Fetches a [anchor - half_span, anchor + half_span] telemetry window into each given
        (already discovered, visible) module's ReplayWindowBuffer, creating it on first use.
        Returns True if any buffer received new data."""
        registry = self.gui_context.registry
        log_pool = registry.central.log_pool
        array_pool = registry.system_ctx.array_pool
        updated = False

        for module in modules:
            live_buf = self.buffers.get(module)
            if live_buf is None:
                continue  # not yet discovered on the live edge - nothing to fetch/plot
            if len(self.series_list) > 0 and not any(s.visible for s in self.series_list if s.module == module):
                continue

            replay_buf = self.replay_buffers.get(module)
            if replay_buf is None:
                replay_buf = ReplayWindowBuffer(
                    # +2: room for fetch_telemetry_window's plus_one edge samples, on top of
                    # the before_cap+after_cap budget - see plus_one's docstring for why.
                    capacity=self.REPLAY_FETCH_CAP * 2 + 2,
                    num_channels=live_buf.num_channels,
                )
                self.replay_buffers[module] = replay_buf

            # See apply_updates' fetch_telemetry_arrays call - no effective_mask passed here
            # either, same permissive-default/no-behavior-change reasoning. plus_one=True so
            # the line always reaches the left/right edge of the view (see its docstring),
            # regardless of how sparse the data is - unlike a fixed-time fetch-span padding.
            with fetch_telemetry_window(
                array_pool,
                log_pool,
                module.id,
                num_channels=live_buf.num_channels,
                temp_floats=replay_buf.temp_floats,
                anchor_ts_ns=anchor_ts_ns,
                before_span_ns=half_span_ns,
                after_span_ns=half_span_ns,
                before_cap=self.REPLAY_FETCH_CAP,
                after_cap=self.REPLAY_FETCH_CAP,
                plus_one=True,
            ) as batch:
                if replay_buf.update(batch):
                    updated = True
                replay_buf.last_fetch_ns = now_ns

        return updated

    def _current_view_range_s(self):
        """The primary plot's visible x-range in seconds, or None if there's no plot yet."""
        if self._canvas is not None:
            return self._canvas.view_range()
        if self.series_list and self.series_list[0].plot_item is not None:
            (x_min, x_max), _ = self.series_list[0].plot_item.getViewBox().viewRange()
            if x_max > x_min:
                return x_min, x_max
        return None

    def _on_region_changed(self):
        if self._is_system_updating or not self.region:
            return

        clock = self._clock()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            self.follow_playback = False
            self._sync_autoscroll_button()
        else:
            self.set_autoscroll(False)

        minX, maxX = self.region.getRegion()

        # FIX: Same here, only apply to the primary linked plot
        if self.series_list and self.series_list[0].plot_item:
            self.series_list[0].plot_item.setXRange(minX, maxX, padding=0)

        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            self._refetch_replay_window(minX, maxX)

        self._update_plots()  # Fills the new view range
        self._apply_view_transforms()

    def _on_main_plot_range_changed(self):
        import math

        if self._is_system_updating:
            return
        try:
            # 1. Capture the new range
            v_range = self.series_list[0].plot_item.viewRange()
            rlow, rhigh = v_range[0]
            if math.isnan(rlow) or math.isnan(rhigh):
                return

            # 2. Stop following because the user is manually interacting
            clock = self._clock()
            in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY
            if in_replay:
                self.follow_playback = False
                self._sync_autoscroll_button()
            elif self.is_auto_scroll:
                self.set_autoscroll(False)

            # 3. Sync the Overview Slider (ONLY if it exists)
            if self.region:
                self._is_system_updating = True
                try:
                    self.region.setRegion([rlow, rhigh])
                finally:
                    self._is_system_updating = False

            # 3b. Fetch whatever the user just navigated to (REPLAY only - LIVE mode's ring
            # already holds everything fetched so far, no re-fetch needed for a plain pan).
            if in_replay:
                self._refetch_replay_window(rlow, rhigh)

            # 4. ALWAYS update the plots to fill the new X-range with data
            self._update_plots()
            self._apply_view_transforms()

        except Exception as e:
            print(f"Range change error: {e}")

    def _show_discrete_menu(self):
        """Generates a popup menu to toggle discrete (staircase) mode per series.
        If only one series exists, it toggles instantly and skips the menu.
        """
        if not self.series_list:
            return

        # FAST PATH: If there's only one item, toggle it immediately and exit
        if len(self.series_list) == 1:
            single_series = self.series_list[0]
            # Toggle the boolean state to its opposite value
            self.toggle_discrete(single_series, not single_series.is_discrete)
            return

        is_name_collisions = self.has_name_collisions()

        # MULTI-CHANNEL PATH: Generate the popup menu
        menu = QMenu(self)
        for series in self.series_list:
            title = series.module.name_with_device() if is_name_collisions else series.name
            action = QAction(title, menu, checkable=True)
            action.setChecked(series.is_discrete)
            # Use a lambda with default argument to capture current 'series'
            action.triggered.connect(lambda checked, s=series: self.toggle_discrete(s, checked))
            menu.addAction(action)

        # Position menu under the toolbar button
        button_widget = self.toolbar.widgetForAction(self.discrete_btn)
        if button_widget:
            menu.exec(button_widget.mapToGlobal(button_widget.rect().bottomLeft()))

    def toggle_discrete(self, series: SeriesContainer, is_discrete: bool):
        """Updates the discrete mode flag and forces a redraw."""
        series.is_discrete = is_discrete
        self._schedule_view_save()

        # Force a refresh so your downsampler runs with the new flag immediately
        self.apply_updates(force=True)

    def has_name_collisions(self):
        all_names = [s.name for s in self.series_list]
        return len(all_names) != len(set(all_names))

    @staticmethod
    @register_warmup(weight=13.0)
    def warmup(helper: "NumbaWarmupHelper"):
        """Triggers compilation for telemetry discovery and extraction (nb_slice_and_downsample,
        nb_downsample_inplace). Requires data in the pool, provided by
        NumbaWarmupHelper.exercise_logging_kernels()."""

        dev_print("[Warmup] TelemetryPlotter ...")

        discovery_ws = allocate_discovery_workspace()
        warmup_max_points = 50000

        # Trigger: Anchor discovery
        start_seq, num_channels = get_telemetry_anchor(helper.log_pool, helper.floats_mod.id, SEQ_NONE, discovery_ws)
        warmup_channels_total = num_channels if num_channels > 0 else 1

        # ~13 s cold as one callback, so report each phase: the ring would otherwise sit still for
        # that long. 1-channel and multi-channel buffers compile separate 'C'/'F' specializations
        # (a single-column array counts as C-contiguous), so later iterations compile again too.
        steps = 1 + 3 * warmup_channels_total
        helper.report_substep(1, steps)

        for warmup_channels in range(warmup_channels_total):
            temp_floats = allocate_telemetry_workspace(warmup_channels)
            module_buffer = ModuleBuffer(max_points=1024, num_channels=warmup_channels)

            start_seq = dtypes.SEQ_TYPE(start_seq)

            helper.report_substep(1 + 3 * warmup_channels, steps)
            if warmup_channels > 0:
                with fetch_telemetry_arrays(
                    helper.array_pool,
                    helper.log_pool,
                    helper.floats_mod.id,
                    start_seq,
                    warmup_channels,
                    temp_floats,
                    warmup_max_points,
                ) as batch:
                    module_buffer.update(batch)

                helper.report_substep(2 + 3 * warmup_channels, steps)
                # Trigger: playback-scrub window extraction (nb_extract_telemetry_segment_window_
                # backward/forward, via fetch_telemetry_window) - separate code path from the
                # forward-watermark fetch above, exercised here so REPLAY-mode scrubbing doesn't
                # hit a live JIT compile on the GUI thread the first time a user scrubs.
                # plus_one=True like the real call sites - also required to reach the forward
                # kernel at all: the warmup data all sits before anchor_ts_ns, so without an edge
                # row to look for, the after-loop's no-overlap skip never calls it.
                with fetch_telemetry_window(
                    helper.array_pool,
                    helper.log_pool,
                    helper.floats_mod.id,
                    num_channels=warmup_channels,
                    temp_floats=temp_floats,
                    anchor_ts_ns=helper.time_ns(),
                    before_span_ns=60_000_000_000,
                    after_span_ns=60_000_000_000,
                    before_cap=64,
                    after_cap=64,
                    plus_one=True,
                ):
                    pass

            helper.report_substep(3 + 3 * warmup_channels, steps)
            buf_bundle = module_buffer.bundle()

            t_now = helper.time_ns() / 1e9
            t_min, t_max = t_now - 60, t_now
            num_bins = 200  # Small bin count is fine for warmup

            # Pre-allocate scratchpads for output
            # Note: size is usually num_bins * 2 to account for min-max pairs or extra points
            out_x = np.zeros(num_bins * 8, dtype=dtypes.PLOT_TS_TYPE)
            out_y = np.zeros(num_bins * 8, dtype=dtypes.PLOT_VAL_TYPE)

            # Exercise Main Plot Downsampler (Linear)
            _ = nb_slice_and_downsample(
                buf_bundle,
                col_idx=0,
                out_x=out_x,
                out_y=out_y,
                t_min_s=t_min,
                t_max_s=t_max,
                num_bins=num_bins,
                mode=PLOT_INTERPOLATION_MODE_LINEAR,
            )

            _ = nb_downsample_inplace(
                x_plot=module_buffer.x_data,
                x_ts=module_buffer.x_data_int64,
                y_2d=module_buffer.y_data,
                col_idx=0,
                start_idx=0,
                count=module_buffer.size,
                out_x=out_x,
                out_y=out_y,
                num_bins=num_bins,
                mode=PLOT_INTERPOLATION_MODE_LINEAR,
            )

        dev_print("[Warmup] TelemetryPlotter ... done")
