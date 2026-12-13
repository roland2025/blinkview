# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import contextlib
import math
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, List, Optional

import numpy as np

from blinkview.core import dtypes
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.playback_clock import PlaybackMode
from blinkview.core.session_generation import session_generation_of
from blinkview.core.telemetry_history import (
    FOLD_MIN_LEVEL,
    HIDDEN_HOLD_INTERVAL_NS,
    PYRAMID_MIN_NS_PER_PIXEL,
    WINDOW_ROWS_PER_SIDE,
    ModuleHistory,
    TelemetryFoldWindow,
    TelemetryWindow,
    warmup_histories,
)
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.telemetry import (
    PLOT_INTERPOLATION_MODE_DISCRETE,
    PLOT_INTERPOLATION_MODE_LINEAR,
    nb_downsample_inplace,
    nb_slice_and_downsample,
)
from blinkview.ops.telemetry_pyramid import pyramid_level_width_ns, pyramid_view_level

if TYPE_CHECKING:
    from blinkview.core.warmup import NumbaWarmupHelper
    from blinkview.ui.widgets.plot_renderer import PlotRenderer

from qtpy.QtCore import QObject, Qt, QTimer, Signal
from qtpy.QtGui import QAction, QActionGroup, QColor
from qtpy.QtWidgets import (
    QComboBox,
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
from shiboken6 import isValid

from blinkview.core.config_schema import (
    PLOT_FOLLOW_DEFAULT,
    PLOT_FOLLOW_MODES,
    PLOT_FOLLOW_SCROLL,
    PLOT_FOLLOW_STEP,
    PLOTS_ROOT,
    parse_plot_duration,
    parse_plot_rate_hz,
)
from blinkview.core.device_identity import ModuleIdentity
from blinkview.ui.constants import WidgetName
from blinkview.ui.gui_context import GUIContext
from blinkview.ui.utils.plot_y_range import update_hysteresis_range
from blinkview.ui.utils.window_title import titled
from blinkview.ui.widget_registry import register_widget_factory
from blinkview.ui.widgets.message_box import MessageBox
from blinkview.ui.widgets.plot_renderer import (
    RENDERER_IMPLOT,
    RENDERER_PYQTGRAPH,
    RENDERERS,
    PlotLayout,
    renderer_class,
)
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.generate_id import generate_id

# The fields of a saved plot view (wiki:plans/saved-plot-views.md) that describe the plot's
# setup, as opposed to its "id" and "name". A view config may leave any of them out.
VIEW_SETUP_KEYS = (
    "modules",
    "is_split",
    "series",
    "view_duration",
    "show_overview",
    "update_freq",
    "follow",
    "renderer",
)

# The redraw rates a plot offers, up to its renderer's MAX_RATE_HZ
_FREQ_ITEMS = ["1 Hz", "2 Hz", "5 Hz", "10 Hz", "15 Hz", "20 Hz", "30 Hz", "60 Hz", "120 Hz", "144 Hz", "240 Hz"]

# A bound plot writes its setup this long after the last change, so a drop of several modules
# or a quick run through the duration combo is one write.
VIEW_SAVE_DELAY_MS = 300

# A plot's own ticks land this long after each multiple of its redraw interval, where the gate
# lets a redraw through. The GUI heartbeat's 16 ms ticks fall unevenly on those multiples: at
# 30 Hz every ~11th frame came 48 ms after the last instead of 32.
TICK_LAG_NS = 1_000_000
# How often a plot that is visible but not on screen (a minimized window) ticks
OFFSCREEN_TICK_NS = 250_000_000


class _PlotTicker(QObject):
    """One precise timer for every plot's own tick, aimed at the plot due first. On Windows Qt
    backs a precise timer, and any timer of 20 ms or less, with a multimedia timer, of which a
    process gets few: a timer for each plot used them up, and Qt downgraded the rest to coarse
    ones ("Failed to create a precise timer ..."). Deadlines are perf_counter_ns."""

    # A plot due within this much of the earliest one ticks on the same timeout
    SLACK_NS = 500_000

    def __init__(self):
        super().__init__()
        self._timer = QTimer(self)
        self._timer.setTimerType(Qt.TimerType.PreciseTimer)
        self._timer.setSingleShot(True)
        self._timer.timeout.connect(self._fire)
        self._due: dict[int, tuple["TelemetryPlotter", int]] = {}
        # Plots whose deletion drops their entry, one connection each
        self._watched: set[int] = set()

    def schedule(self, plot: "TelemetryPlotter", wait_ns: int):
        key = id(plot)
        if key not in self._watched:
            # A plot deleted without a hide or close: its entry goes with it
            self._watched.add(key)
            plot.destroyed.connect(lambda _=None, key=key: self._deleted(key))
        self._due[key] = (plot, time.perf_counter_ns() + wait_ns)
        self._arm()

    def cancel(self, plot: "TelemetryPlotter"):
        self._forget(id(plot))

    def due_ns(self, plot: "TelemetryPlotter") -> Optional[int]:
        """The plot's next tick (perf_counter_ns), None when none is scheduled."""
        entry = self._due.get(id(plot))
        return entry[1] if entry is not None else None

    def _deleted(self, key: int):
        self._watched.discard(key)
        self._forget(key)

    def _forget(self, key: int):
        if self._due.pop(key, None) is not None:
            self._arm()

    def _arm(self):
        if not self._due:
            self._timer.stop()
            return
        wait_ns = min(due for _, due in self._due.values()) - time.perf_counter_ns()
        self._timer.start(max(0, math.ceil(wait_ns / 1_000_000)))

    def _fire(self):
        limit_ns = time.perf_counter_ns() + self.SLACK_NS
        due = [key for key, (_, at_ns) in self._due.items() if at_ns <= limit_ns]
        plots = [self._due.pop(key)[0] for key in due]
        for plot in plots:
            # Each schedules its next tick; one failing doesn't stop the others'
            try:
                plot._on_tick()
            except Exception as exc:
                logger = getattr(plot.gui_context, "logger", None)
                if logger is not None:
                    logger.exception("Plot tick failed", exc=exc)
        self._arm()


_ticker: Optional[_PlotTicker] = None


def plot_ticker() -> _PlotTicker:
    global _ticker
    if _ticker is None:
        _ticker = _PlotTicker()
    return _ticker


# How far a "step" follow moves the view ahead of the data or the playhead (follow_step_s): the
# view holds still in between, so most redraws keep its time axis labels and transform: ~20-25 %
# less CPU per plot
# (wiki:findings/blinkview/py-stepping-the-main-plot-s-x-range-what-it-saves-at-1-hz-and-6.md).
# A share of the window suits long windows only; up to 2 min a 5 % step jumps too often, so those
# windows step by the round amounts below, chosen by eye per window length. The step never
# shrinks as the window grows: shorter windows than the first take half their length up to its
# step, longer ones than the last a share of the window from its step up.
FOLLOW_STEP_SHARE = 0.05
# (longest window, step) in seconds
FOLLOW_STEPS_S = ((10.0, 2.0), (30.0, 5.0), (120.0, 10.0))


def follow_step_s(duration_s: float, interval_s: float) -> float:
    """The step of a step follow for a window `duration_s` long redrawn every `interval_s`: at
    least one redraw, or the view would move on every redraw, and at most half the window, or the
    anchor would land near its left edge."""
    if duration_s < FOLLOW_STEPS_S[0][0]:
        step = min(duration_s / 2.0, FOLLOW_STEPS_S[0][1])
    else:
        step = max(duration_s * FOLLOW_STEP_SHARE, FOLLOW_STEPS_S[-1][1])
        for longest_s, step_s in FOLLOW_STEPS_S:
            if duration_s <= longest_s:
                step = step_s
                break
    return min(max(step, interval_s), duration_s / 2.0)


FOLLOW_LABELS = {PLOT_FOLLOW_SCROLL: "Scroll", PLOT_FOLLOW_STEP: "Step"}

# Room, as a share of its span, the overview's x range leaves right of the newest data when it
# refits: with a 10 min buffer it refits every ~6 s instead of every redraw (_fit_overview_x).
OVERVIEW_X_MARGIN = 0.01

# Where a module's series are drawn from for a view (TelemetryPlotter._pick_source)
SOURCE_RING = 0
SOURCE_PYRAMID = 1
SOURCE_WINDOW = 2
SOURCE_FOLD = 3


def _freq_items(renderer: str) -> list:
    max_hz = renderer_class(renderer).MAX_RATE_HZ
    return [item for item in _FREQ_ITEMS if parse_plot_rate_hz(item) <= max_hz]


def _release_histories(gui_context, histories: dict, hold_interval: list, windows: dict, fold_windows: dict):
    """Gives back a plot's holds on the shared history store (made at hold_interval[0]) and its
    windows; also run from `destroyed`, for a plot deleted without a closeEvent."""
    registry = gui_context.registry
    store = getattr(registry, "telemetry_history", None) if registry is not None else None
    if store is not None:
        for history in histories.values():
            store.release(history, hold_interval[0])
        for window in (*windows.values(), *fold_windows.values()):
            store.close_window(window)
    histories.clear()
    windows.clear()
    fold_windows.clear()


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
    last_seq: dtypes.SEQ_TYPE = SEQ_NONE
    # What the renderer drawing the plot keeps for this series (its curves, the plot it is on),
    # None until laid out; the plotter never looks inside (plot_renderer.PlotRenderer)
    drawn: Any = field(default=None, compare=False, repr=False)

    main_x: List[np.ndarray] = field(default_factory=list)
    main_y: List[np.ndarray] = field(default_factory=list)
    ov_x: List[np.ndarray] = field(default_factory=list)
    ov_y: List[np.ndarray] = field(default_factory=list)
    buf_idx: int = 0  # Toggle between 0 and 1

    _last_t_min: float = 0.0
    _last_t_max: float = 0.0
    _last_bins: int = 0
    # Version of the source (ModuleHistory or TelemetryWindow) the curve was drawn from; -1 when
    # cleared.
    _drawn_version: int = -1
    # Which source (SOURCE_*) the curve was drawn from; -1 when cleared
    _drawn_kind: int = -1
    # Oldest time the history the curve was drawn from holds (0: a REPLAY window or nothing)
    _covered_ns: int = 0
    # ModuleHistory.history_version the curve was drawn from: older rows loaded since redraw it
    _drawn_history_version: int = -1
    # Drawn from the pyramid, whose not-yet-loaded time shows as loading (not from the raw ring)
    _drawn_from_pyramid: bool = False
    # Newest sample time when the curve was last drawn: rows after it can only land in a view
    # that ends past it.
    _last_drawn_newest: float = float("-inf")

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

        self.gui_context: GUIContext = gui_context
        # Last seen Registry.session_generation - see _sync_session_generation().
        self._session_generation = session_generation_of(self.gui_context.registry)

        self.logger = None
        self.logger_apply = None
        self.logger_update = None
        # self.logger = gui_context.logger.child(f"plotter_{id(self):x}")

        self.tab_name: str = ""
        self.is_split: bool = False

        self.plot_data_changed = False

        self._last_overview_update_ns = 0
        self._overview_update_interval_ns = 1_000_000_000  # in nanoseconds

        self.modules: List[ModuleIdentity] = []
        # LIVE data comes from the registry's shared TelemetryHistoryStore
        # (wiki:plans/plot-history-pyramid.md): one hold per module shown, fed by its worker.
        # Mutated in place only: the `destroyed` fallback below holds this dict.
        self.histories: dict[ModuleIdentity, ModuleHistory] = {}
        # Modules whose series exist; a module's channel count comes from the store's discovery.
        self._channels_ready: set[ModuleIdentity] = set()
        # A Clear hides rows older than this per module, without emptying the ring other plots share.
        self._clear_floor_ns: dict[ModuleIdentity, int] = {}
        # ModuleHistory.version the overview last drew, per module
        self._ov_drawn_versions: dict[ModuleIdentity, int] = {}
        # The fetch interval every hold in `histories` asked the store for: the redraw interval
        # while shown, a slow one while hidden. A list, mutated in place, for the `destroyed`
        # fallback below.
        self._hold_interval: list[int] = [HIDDEN_HOLD_INTERVAL_NS]
        # Raw rows of a module for a view neither the ring nor the pyramid draws at its resolution
        # (zoomed in on older time, LIVE or REPLAY), fetched by the store's worker on request
        # (_pick_source). Mutated in place only, for the `destroyed` fallback below.
        self.windows: dict[ModuleIdentity, TelemetryWindow] = {}
        # TelemetryWindow.version each window had when the plot last drew: a newer one has rows a
        # view is waiting for
        self._window_seen: dict[ModuleIdentity, int] = {}
        # A module's buckets at a view's own resolution, folded by the store's worker on request:
        # a coarse view older than the shared pyramid resolves, with too many rows for a window.
        # Mutated in place only, as `windows`.
        self.fold_windows: dict[ModuleIdentity, TelemetryFoldWindow] = {}
        self._fold_seen: dict[ModuleIdentity, int] = {}
        owned = (self.histories, self._hold_interval, self.windows, self.fold_windows)
        self.destroyed.connect(lambda *_args, ctx=gui_context, owned=owned: _release_histories(ctx, *owned))

        # Playback-clock following state (mirrors log_viewer.py's follow_playback/_clock
        # pattern). REPLAY draws from the same shared history as LIVE (and the same windows for
        # views finer than it), placed around the clock's time instead of the newest rows.
        # follow_playback controls whether apply_updates() keeps re-centering the view on the
        # clock every tick; a manual pan away from the followed window clears it (see
        # on_user_range_changed/on_user_region_changed).
        self.follow_playback = True
        self._last_followed_ts_ns = None
        # The playhead last handed to the renderer (ns), None outside REPLAY: set on every tick
        # that redraws, regardless of the playhead_active stationary-skip gate below
        self._playhead_ns: Optional[int] = None

        # New Single Source of Truth for Series
        self.series_list: List[SeriesContainer] = []

        # The y hysteresis' state of each plot the renderer hands out (a plot handle -> "init",
        # "min", "max"): cleared when the plots are laid out again
        self.plot_range_states = {}

        # (first, last) x of what the overview curves drew, for _fit_overview_x
        self._overview_data_x: Optional[tuple] = None
        self.is_auto_scroll = True  # Keep window on the "last 10 mins"
        # Set when following starts or changes mode: the next step view is placed afresh, not kept
        # because it still holds the anchor (a view panned a little left still does).
        self._follow_resnap = False

        self.view_duration_text = "60s"  # seconds
        self.view_duration = 0
        self.show_overview = True

        # What draws the plot (wiki:plans/plot-renderer-interface.md): `renderer` is the setup's
        # choice, `backend` the PlotRenderer drawing now, which is that one once it is available.
        # Every renderer used so far is kept in `_renderers`: switching back to one shows it again
        # (for the GPU canvas that avoids a new GL window's first present, which froze the UI for
        # 0.1-0.3 s). The default renderer comes first: always available, and what draws while
        # another is being prepared.
        self.renderer = RENDERER_PYQTGRAPH
        self.backend: "PlotRenderer" = renderer_class(RENDERER_PYQTGRAPH)(self)
        self._renderers: dict[str, "PlotRenderer"] = {RENDERER_PYQTGRAPH: self.backend}
        # The wanted renderer is being prepared (renderer_class(...).prepare); _renderer_requested:
        # it was asked for by a click, so a failure is explained.
        self._renderer_pending = False
        self._renderer_requested = False

        self.update_freq_text = "1 Hz"
        self._update_interval_ns = self.gui_context.theme.ui_update_rate_ms * 1_000_000
        self._last_update_ns = 0

        self._last_data_update_ns = 0
        # How far behind now a LIVE scroll's right edge trails, so rows still in the pipeline
        # don't leave a gap there; also the redraw interval of a REPLAY view browsed by hand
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

        # The Follow toggle: auto-scroll in LIVE, follow-playback while the clock is in REPLAY
        # (see _on_autoscroll_toggled/_sync_autoscroll_button) - is_auto_scroll is a LIVE-only
        # concept, so without this the button/label would sit frozen on "Follow: Scroll" after a
        # manual pan silently detached follow_playback during a REPLAY session, and there'd be no
        # toolbar way to resume following.
        self.autoscroll_action = self.toolbar.addAction(self._follow_label(True))
        self.autoscroll_action.setCheckable(True)
        self.autoscroll_action.setChecked(True)
        self.autoscroll_action.triggered.connect(self._on_autoscroll_toggled)
        # Right-click picks how it follows (scroll or step).
        follow_button = self.toolbar.widgetForAction(self.autoscroll_action)
        follow_button.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        follow_button.customContextMenuRequested.connect(self._show_follow_menu)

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

        self.layout.addWidget(self.backend.widget())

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
        self.follow_mode = PLOT_FOLLOW_DEFAULT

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
        follow = state.get("follow", PLOT_FOLLOW_DEFAULT)
        self.follow_mode = follow if follow in PLOT_FOLLOW_MODES else PLOT_FOLLOW_DEFAULT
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

        # A restored or newly applied setup shows the module's whole history, not since a Clear
        self._clear_floor_ns.clear()
        self._reset_view_data()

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
            self.backend.set_rate_hz(hz)
            if plot_ticker().due_ns(self) is not None:
                self._schedule_tick()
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

    # --- Renderer (wiki:plans/implot-plotter.md, wiki:plans/plot-renderer-interface.md) ---

    def set_renderer(self, renderer: str):
        """Draws this plot with pyqtgraph or ImPlot from now on, keeping its series and the data
        already fetched. Saved with the plot's setup."""
        if renderer not in RENDERERS:
            return
        # Asked for here, so a GPU mode that turns out unavailable is explained; a view opened
        # with it just falls back.
        self._renderer_requested = renderer != RENDERER_PYQTGRAPH
        self.renderer = renderer
        self._sync_renderer()
        self._schedule_view_save()

    def _sync_renderer(self, rebuild: bool = True):
        """Switches to the renderer self.renderer names, then (rebuild) lays the plots out again
        and draws. A renderer that needs preparing (the GPU mode's first switch in a process)
        is switched to once that is done, with the current one drawing meanwhile; one that turns
        out unavailable leaves the current one drawing. A view not following anything keeps its
        range."""
        carried = self._current_view_range_s()
        if self.renderer == self.backend.name:
            self._renderer_pending = False  # switched back before the other one was ready
        else:
            cls = renderer_class(self.renderer)
            if self._renderer_pending:
                self._sync_gpu_action()
                return
            if not cls.prepare(self._on_renderer_prepared):
                self._renderer_pending = True
                self._sync_gpu_action()
                return
            reason = cls.unavailable_reason()
            if reason:
                self.renderer = self.backend.name
                if self._renderer_requested:
                    self._renderer_requested = False
                    self._schedule_view_save()  # the click saved the other renderer already
                    MessageBox.warning(self, "GPU Plotting Unavailable", reason)
                # Otherwise a view or layout saved with it, opened where it can't run.
            else:
                self._switch_backend(cls)
                if not rebuild:
                    # Laid out now all the same, so restored series show before their first data
                    self.backend.set_layout(self._plot_layout())

        self._sync_gpu_action()
        self._fill_freq_combo()
        if rebuild:
            # Lays the new renderer's plots out and draws.
            self.set_split_mode(self.is_split)
            following = self.follow_playback if self._in_replay() else self.is_auto_scroll
            if carried is not None and not following and carried != self._current_view_range_s():
                self._apply_view_range(*carried, force=True)
                self._update_plots()
                self._apply_view_transforms()

    def _switch_backend(self, cls: type["PlotRenderer"]):
        """Hides the current renderer, kept for a switch back unless it failed, and shows one of
        `cls`: the one kept from before, started over, or a new one."""
        old = self.backend
        old.deactivate()
        widget = old.widget()
        self.layout.removeWidget(widget)
        widget.hide()
        if old.error is not None:
            del self._renderers[old.name]
            old.shutdown()
            widget.deleteLater()
        # Their handles were the old renderer's plots
        self.plot_range_states.clear()
        self._overview_data_x = None

        new = self._renderers.get(cls.name)
        if new is None:
            new = self._renderers[cls.name] = cls(self)
        else:
            new.activate()
        self.backend = new
        new.set_rate_hz(parse_plot_rate_hz(self.update_freq_text) or 1)
        self.layout.addWidget(new.widget())
        new.widget().show()
        hz = parse_plot_rate_hz(self.update_freq_text) or 1
        if hz > cls.MAX_RATE_HZ:
            self.update_freq_text = f"{cls.MAX_RATE_HZ} Hz"
            self._on_freq_changed(self.update_freq_text)

    def _sync_gpu_action(self):
        gpu = renderer_class(RENDERER_IMPLOT)
        pending = self._renderer_pending and self.renderer == RENDERER_IMPLOT
        self.gpu_action.setChecked(self.backend.name == RENDERER_IMPLOT or pending)
        if pending:
            tooltip = "Starting the GPU mode..."
        elif gpu.installed():
            tooltip = "Draw with ImPlot on the GPU: smooth scrolling up to the display's refresh rate, for less CPU"
        else:
            tooltip = "GPU plotting needs the 'implot' extra: pip install blinkview[implot]"
        self.gpu_action.setToolTip(tooltip)

    def _on_renderer_prepared(self):
        """The wanted renderer's preparation knows now whether it runs: switch if still wanted."""
        if not isValid(self) or not self._renderer_pending:
            return
        self._renderer_pending = False
        self._sync_renderer()

    # --- What a renderer calls back (plot_renderer.PlotHost) ---

    def on_renderer_failed(self, renderer: "PlotRenderer", reason: str):
        """The renderer could not start or draw: back to the default one for this run."""
        if renderer is not self.backend or renderer.name == RENDERER_PYQTGRAPH:
            return
        self.renderer = RENDERER_PYQTGRAPH
        self._sync_renderer()
        MessageBox.warning(self, "GPU Plotting Failed", f"Back to the standard plot.\n\n{reason}")

    def on_user_range_changed(self):
        """The user panned or zoomed a main plot, whose renderer holds the new range already: stop
        following and draw that range."""
        if self._in_replay():
            self.follow_playback = False
            self._sync_autoscroll_button()
        elif self.is_auto_scroll:
            self.set_autoscroll(False)
        # Fills the new range; a view finer than the store's history asks for a window
        self._update_plots()
        self._apply_view_transforms()

    def on_user_region_changed(self, lo: float, hi: float):
        """The overview's region was dragged to [lo, hi]: browse there."""
        if self._in_replay():
            self.follow_playback = False
            self._sync_autoscroll_button()
        else:
            self.set_autoscroll(False)
        self.backend.set_x_range(lo, hi)
        self._update_plots()
        self._apply_view_transforms()

    def log_exception(self, message: str, exc: BaseException):
        logger = getattr(self.gui_context, "logger", None)
        if logger is not None:
            logger.exception(message, exc=exc)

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
        # otherwise. _update_plots asks for a window if the new span needs one.
        clock = self._clock()
        # The overview's region where there is one (pyqtgraph's may lag a scroll by up to a
        # second), else the main plots' range
        shown_range = self.backend.overview_region() or self.backend.view_range()
        if clock is not None and clock.mode is PlaybackMode.REPLAY:
            if self.follow_playback or shown_range is None:
                center = clock.current_ts_ns / 1_000_000_000.0
            else:
                center = (shown_range[0] + shown_range[1]) / 2.0

            half = self.view_duration / 2.0
            self._apply_view_range(center - half, center + half)
            self._update_plots()
            self._present()
            return

        latest_now = self._get_latest_timestamp()

        if latest_now > 0:
            if self.is_auto_scroll:
                self._apply_view_range(latest_now - self.view_duration, latest_now)
            else:
                current_max_x = shown_range[1] if shown_range is not None else latest_now
                self._apply_view_range(current_max_x - self.view_duration, current_max_x)

            # Force redraw for the new duration
            self._update_plots()
            self._present()

    def _init_module_channels(self, module: ModuleIdentity, num_channels: int):
        """Called once per module, when the store has found its channel count."""
        self._channels_ready.add(module)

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

    def _active_buffer(self, module: ModuleIdentity) -> Optional[ModuleHistory]:
        """The shared history this plot draws `module` from, in LIVE and REPLAY alike (views it
        can't draw at their resolution come from a window, see _pick_source)."""
        return self._live_history(module)

    def _store(self):
        registry = self.gui_context.registry
        return getattr(registry, "telemetry_history", None) if registry is not None else None

    def _is_shown(self) -> bool:
        """On screen: visible, in a window that isn't minimized (isVisible() stays True there)."""
        return self.isVisible() and not self.window().isMinimized()

    def _hold_interval_ns(self, visible: bool) -> int:
        """How often this plot needs its modules fetched: at its redraw rate while shown in LIVE.
        Hidden it draws nothing, and in REPLAY it draws the past, which the newest rows rarely
        reach; the worker keeps its modules fed slowly then, so the pyramid has no gap later (a
        return to LIVE draws rows up to that old for one redraw)."""
        if visible and not self._in_replay():
            return self._update_interval_ns
        return max(self._update_interval_ns, HIDDEN_HOLD_INTERVAL_NS)

    def _sync_histories(self, visible: Optional[bool] = None):
        """Holds the store's history of exactly the modules this plot shows, at the interval it
        needs them fetched at. Runs while hidden too."""
        histories = self.histories
        modules = self.modules
        interval = self._hold_interval_ns(self._is_shown() if visible is None else visible)
        same_modules = len(histories) == len(modules) and all(m in histories for m in modules)
        if same_modules and interval == self._hold_interval[0]:
            return
        store = self._store()
        if store is None:
            return
        held_interval = self._hold_interval[0]
        if interval != held_interval:
            for history in histories.values():
                store.set_hold_interval(history, held_interval, interval)
            self._hold_interval[0] = interval
        if same_modules:
            return
        for module in [m for m in histories if m not in modules]:
            store.release(histories.pop(module), interval)
            self._channels_ready.discard(module)
            self._clear_floor_ns.pop(module, None)
            self._ov_drawn_versions.pop(module, None)
            self._close_windows([module])
        for module in modules:
            if module not in histories:
                histories[module] = store.acquire(module.id, interval)

    def _live_history(self, module: ModuleIdentity) -> Optional[ModuleHistory]:
        """The module's shared ring, or None before its series exist or while it still holds the
        previous session's rows (the worker resets it on its next pass)."""
        history = self.histories.get(module)
        if history is None or module not in self._channels_ready or history.generation != self._session_generation:
            return None
        return history

    def _pick_source(
        self, module: ModuleIdentity, history: ModuleHistory, t_min_ns: int, t_max_ns: int, num_px: int, floor_ns: int
    ) -> tuple:
        """Where `module`'s series are drawn from for the view [t_min_ns, t_max_ns] on num_px
        pixels: the pyramid when it draws the whole view from buckets of its own render level,
        the raw ring when the view lies within it, else a window of the view's raw rows, which
        the store's worker fetches when asked here. Until they arrive the pyramid stands in, and
        the time still to come is shaded as loading. A view with more rows than a window holds
        asks for a fold window instead: its range folded into buckets of the view's resolution,
        drawn as far as folded, the pyramid standing in for the rest.

        Returns (SOURCE_*, window or None, loading spans in ns)."""
        lo_ns = max(t_min_ns, floor_ns)
        with history.lock:
            newest_ns = history.newest_ns()
            if t_max_ns - t_min_ns >= PYRAMID_MIN_NS_PER_PIXEL * num_px:
                if history.pyramid_resolves(t_min_ns, t_max_ns, num_px, max(lo_ns, history.covered_from_ns())):
                    return SOURCE_PYRAMID, None, ()
                # From here on the pyramid draws the view at its own level, as a fold would: only
                # the older part needs folding, or shading while it is
                own_from_ns = history.own_level_from_ns(t_max_ns - t_min_ns, num_px)
            else:
                ring_lo = history.ring_oldest_ns()
                holds_all = not history.loading and not history.gaps and ring_lo <= history.covered_from_ns()
                if lo_ns >= ring_lo or holds_all:
                    return SOURCE_RING, None, ()
                # Every pyramid level is coarser than this view
                own_from_ns = newest_ns + 1
            # Raw rows are worth it only if the view's fit a window
            too_many_rows = (t_max_ns - t_min_ns) * history.row_rate / 1e9 > 2 * WINDOW_ROWS_PER_SIDE
        hi_ns = min(t_max_ns, newest_ns)
        if hi_ns <= lo_ns:
            return SOURCE_PYRAMID, None, ()

        generation = self._session_generation
        if not too_many_rows:
            window = self._window_for(module, history)
            if window is None:
                return SOURCE_PYRAMID, None, ()
            self._ask_window(window, lo_ns, hi_ns, generation, newest_ns)
            with window.lock:
                if window.holds(lo_ns, hi_ns, generation):
                    return SOURCE_WINDOW, window, ()
                if window.pending:
                    if window.generation != generation or window.size == 0:
                        return SOURCE_PYRAMID, window, ((lo_ns, hi_ns),)
                    spans = []
                    if lo_ns < window.lo_ns:
                        spans.append((lo_ns, min(hi_ns, window.lo_ns)))
                    if hi_ns > window.hi_ns:
                        spans.append((max(lo_ns, window.hi_ns), hi_ns))
                    return SOURCE_PYRAMID, window, tuple(spans)
            # More rows than a window holds (the request already asked for this view, the module
            # ran faster then than now): folded instead

        fold = self._fold_window_for(module, history)
        if fold is None:
            return SOURCE_PYRAMID, None, ()
        level = max(pyramid_view_level(t_max_ns - t_min_ns, num_px), FOLD_MIN_LEVEL)
        need_hi_ns = self._ask_fold(fold, lo_ns, min(hi_ns, own_from_ns - 1), hi_ns, level, generation, newest_ns)
        with fold.lock:
            if fold.generation != generation or fold.pyramid is None or fold.hi_ns < lo_ns or need_hi_ns < fold.lo_ns:
                return SOURCE_PYRAMID, fold, ((lo_ns, need_hi_ns),)
            if fold.level > level:
                # Folded for a wider view: still finer than the pyramid, until the finer fold
                return SOURCE_FOLD, fold, ((lo_ns, need_hi_ns),)
            return SOURCE_FOLD, fold, fold.loading_spans(lo_ns, need_hi_ns)

    def _ask_fold(
        self,
        fold: TelemetryFoldWindow,
        lo_ns: int,
        need_hi_ns: int,
        hi_ns: int,
        level: int,
        generation: int,
        newest_ns: int,
    ) -> int:
        """Asks the store to fold the view [lo_ns, hi_ns] with a view's width of margin each side
        at the view's level, as _ask_window asks for rows: not while the newest request covers
        [lo_ns, need_hi_ns] (the part the shared pyramid can't draw at this level) with a quarter
        span to spare at this level or a finer one, so panning or zooming out within it, or the
        live end moving on, folds nothing again.

        Not past the bucket of the module's newest row: rows still to come there would be missing
        from the fold, while the shared pyramid draws that recent time at the view's level (or,
        for a view finer than the pyramid, coarser by at most that bucket). Returns the end of
        what the fold is to draw, the part shaded as loading until it does."""
        span = max(hi_ns - lo_ns, 1)
        margin = span // 4
        want_lo = lo_ns - span
        want_hi = min(hi_ns + span, newest_ns - newest_ns % pyramid_level_width_ns(level) - 1)
        fold_hi = max(lo_ns, min(need_hi_ns, want_hi))
        req_lo, req_hi, req_level, req_generation = fold.requested
        if (
            req_generation == generation
            and req_level <= level
            and req_lo <= lo_ns - margin
            and min(need_hi_ns + margin, want_hi) <= req_hi
        ):
            with fold.lock:
                if fold.pending or fold.generation != generation:
                    return fold_hi
                # Cut down to the ring's size short of the view: a request centred on this view
                # may hold it
                capped_off = not fold.covers(lo_ns, fold_hi) and (want_lo, want_hi) != (req_lo, req_hi)
            if not capped_off:
                return fold_hi
        store = self._store()
        if store is not None:
            store.request_fold_window(fold, want_lo, want_hi, level, generation, lo_ns, fold_hi)
        return fold_hi

    def _fold_window_for(self, module: ModuleIdentity, history: ModuleHistory) -> Optional[TelemetryFoldWindow]:
        """The plot's fold window of `module`, opened on first use."""
        fold = self.fold_windows.get(module)
        if fold is not None and fold.num_channels == history.num_channels:
            return fold
        store = self._store()
        if store is None:
            return None
        if fold is not None:
            store.close_window(fold)
        fold = self.fold_windows[module] = store.open_fold_window(module.id, history.num_channels)
        return fold

    def _render_fold(
        self,
        s,
        history: ModuleHistory,
        fold: TelemetryFoldWindow,
        out_x: np.ndarray,
        out_y: np.ndarray,
        t_min_ns: int,
        t_max_ns: int,
        num_px: int,
        floor_ns: int,
    ) -> tuple:
        """Draws series `s` over the view from the fold window where it is folded and from the
        shared pyramid elsewhere, each part on its share of the pixels, into one curve. Caller
        holds both locks."""
        pieces = fold.pieces(t_min_ns, t_max_ns)
        if len(pieces) == 1:
            lo, hi, folded = pieces[0]
            source = fold if folded else history
            return source.render(s.index, out_x, out_y, lo, hi, num_px, floor_ns, s.is_discrete)
        span = max(t_max_ns - t_min_ns, 1)
        last = len(pieces) - 1
        n = 0
        for i, (lo, hi, folded) in enumerate(pieces):
            source = fold if folded else history
            part_px = max(1, -(-num_px * (hi - lo) // span))
            part_x = out_x[n:]
            part_y = out_y[n:]
            points, _, _ = source.render(s.index, part_x, part_y, lo, hi, part_px, floor_ns, s.is_discrete)
            if not points:
                continue
            # Each part's line runs on to its neighbouring bucket outside it; inside the curve
            # those points would double back over the next part
            start = int(np.searchsorted(part_x[:points], lo / 1e9, side="left")) if i > 0 else 0
            end = int(np.searchsorted(part_x[:points], hi / 1e9, side="right")) if i < last else points
            if end <= start:
                continue
            if start:
                part_x[: end - start] = part_x[start:end].copy()
                part_y[: end - start] = part_y[start:end].copy()
            n += end - start
        if not n:
            return 0, 0.0, 0.0
        return n, float(out_y[:n].min()), float(out_y[:n].max())

    def _ask_window(self, window: TelemetryWindow, lo_ns: int, hi_ns: int, generation: int, newest_ns: int):
        """Asks the store for the rows of [lo_ns, hi_ns] with a view's width of margin on each
        side, unless the newest request already covers the view with a quarter of that to spare:
        panning or zooming within it fetches nothing, and a view that moves on steadily (REPLAY
        playing) asks for the next window before it runs out of rows."""
        span = max(hi_ns - lo_ns, 1)
        margin = span // 4
        req_lo, req_hi, req_generation = window.requested
        if req_generation == generation and req_lo <= lo_ns - margin and hi_ns + margin <= req_hi:
            with window.lock:
                if window.pending or window.generation != generation:
                    return
                window_newest = window.newest_ns()
                # Fetched up to the module's newest row then, and newer rows in the view since
                stale_end = window.at_end and newest_ns > window_newest and hi_ns > window_newest
                # Capped short of the view: a request centred on this view may hold it
                capped_off = not window.holds(lo_ns, hi_ns, generation) and (lo_ns - span, hi_ns + span) != (
                    req_lo,
                    req_hi,
                )
            if not (stale_end or capped_off):
                return
        store = self._store()
        if store is not None:
            store.request_window(window, lo_ns - span, hi_ns + span, generation)

    def _window_for(self, module: ModuleIdentity, history: ModuleHistory) -> Optional[TelemetryWindow]:
        """The plot's window of `module`, opened on first use."""
        window = self.windows.get(module)
        if window is not None and window.num_channels == history.num_channels:
            return window
        store = self._store()
        if store is None:
            return None
        if window is not None:
            store.close_window(window)
        window = self.windows[module] = store.open_window(module.id, history.num_channels)
        return window

    def _close_windows(self, modules=None):
        """Gives back the windows of `modules` (all when None): what they hold or will be sent
        belongs to a view this plot no longer shows (a Clear, a new session or setup)."""
        store = self._store()
        for windows, seen in ((self.windows, self._window_seen), (self.fold_windows, self._fold_seen)):
            for module in list(windows) if modules is None else modules:
                window = windows.pop(module, None)
                seen.pop(module, None)
                if window is not None and store is not None:
                    store.close_window(window)

    def _window_rows_arrived(self) -> bool:
        """The worker answered a window request, or folded more of a fold window's range, since
        the plot last drew."""
        for windows, seen in ((self.windows, self._window_seen), (self.fold_windows, self._fold_seen)):
            for module, window in windows.items():
                if window.version != seen.get(module, 0):
                    return True
        return False

    def _release_histories(self):
        _release_histories(self.gui_context, self.histories, self._hold_interval, self.windows, self.fold_windows)
        self._window_seen.clear()
        self._fold_seen.clear()
        self._channels_ready.clear()

    def _in_replay(self) -> bool:
        clock = self._clock()
        return clock is not None and clock.mode is PlaybackMode.REPLAY

    def _update_playhead_lines(self):
        """Hands the renderer the playback clock's current time while in REPLAY (None outside).
        Deliberately unconditional on playhead_active/force in apply_updates - moving the
        playhead is cheap enough not to need that stationary-skip optimization, and it must still
        track a paused, manually-panned REPLAY session (following=False) rather than only while
        this widget is actively follow-fetching."""
        clock = self._clock()
        in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY
        self._playhead_ns = clock.current_ts_ns if in_replay else None
        self.backend.set_playhead(self._playhead_ns)

    def apply_updates(self, force: bool = False):
        visible = self._is_shown()
        self._sync_histories(visible)
        # A plot in a background tab would still redraw every tick, and several open plots add
        # up; showEvent catches up.
        if not force and not visible:
            return
        registry = self.gui_context.registry
        now_ns_func = registry.now_ns
        now_ns = now_ns_func()

        # After a session rotation the store refills each ring from the new session; what this
        # plot drew, its Clear floors and its windows belong to the old one.
        generation = session_generation_of(registry)
        if generation != self._session_generation:
            self._session_generation = generation
            self._clear_floor_ns.clear()
            self._reset_view_data()
            force = True

        # A module's first data is drawn at once, not at the next redraw (1 s at the default rate)
        if not force:
            for module, history in self.histories.items():
                if history.num_channels and module not in self._channels_ready:
                    force = True
                    break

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
        # re-run this whole method's body at 10Hz forever for nothing to show, which is
        # measurable idle CPU for a view that's supposed to be sitting still.
        current_ts_ns = clock.current_ts_ns if clock is not None else 0
        playhead_active = following and (clock.is_playing or current_ts_ns != self._last_followed_ts_ns)

        # Rows the worker fetched for a view of this plot: drawn on this tick, not at the next
        # redraw, since that view is shaded as loading until then. Not while the playhead moves:
        # each follow redraw moves the view and asks for new rows, so passing the gate on their
        # arrival would redraw at the tick rate instead of the follow interval.
        arrived = self._window_rows_arrived()
        arrival_passes_gate = arrived and not playhead_active

        # --- THROTTLE GATE ---
        # Redraws fall on the first tick past each multiple of the interval: the store's worker
        # fetches the plot's modules just before those multiples (telemetry_history.POLL_LEAD_NS),
        # so a redraw shows rows a few tens of ms old, not up to a whole interval old. At least
        # half an interval apart, so a forced redraw just before a multiple isn't followed by
        # another at once.
        deadzone_ns = 10_000_000
        gate_interval_ns = self.REPLAY_FOLLOW_UPDATE_INTERVAL_NS if playhead_active else self._update_interval_ns
        # BYPASS: Ignore the timer if a manual update was forced
        if not force and not arrival_passes_gate:
            last_ns = self._last_update_ns
            if now_ns - last_ns < gate_interval_ns // 2 or now_ns // gate_interval_ns == last_ns // gate_interval_ns:
                return

        self._last_update_ns = now_ns

        # The store's worker found these modules' channel counts: make their series. Never
        # fetched here; the worker does every read.
        for module in self.modules:
            if module in self._channels_ready:
                continue
            history = self.histories.get(module)
            if history is not None and history.num_channels > 0:
                self._init_module_channels(module, history.num_channels)

        if following:
            self._last_followed_ts_ns = current_ts_ns

        self._update_playhead_lines()
        self._sync_autoscroll_button()

        in_replay = clock is not None and clock.mode is PlaybackMode.REPLAY

        # Where the view goes while following the playhead
        follow_range = None
        if following and (force or playhead_active):
            follow_range = self._follow_view_range(current_ts_ns / 1_000_000_000.0, centered=True)

        # No setUpdatesEnabled(False/True) around this: Qt doesn't paint before it returns anyway,
        # and turning updates back on repainted the whole view, overview included, every tick.
        try:
            if following and (force or playhead_active):
                # Scroll: centered on the playhead (per product decision - shows a bit of already-
                # buffered "future" rather than trailing behind it like LIVE auto-scroll does).
                if follow_range is not None:
                    self._apply_view_range(*follow_range, force=force or self.follow_mode == PLOT_FOLLOW_STEP)
            elif clock is not None and clock.mode is PlaybackMode.REPLAY:
                pass  # Browsing a manually-panned REPLAY window - view range left alone
            elif self.is_auto_scroll:
                latency_offset = self.data_update_interval_ns
                latest_time = (now_ns - latency_offset) / 1_000_000_000.0
                live_range = self._follow_view_range(latest_time, centered=False)
                if live_range is not None:
                    # A step moves the overview's region with it: steps are rare, unlike a
                    # scroll's moves, which the overview's own 1 Hz redraw catches up with.
                    self._apply_view_range(*live_range, force=force or self.follow_mode == PLOT_FOLLOW_STEP)

            time_since_data = now_ns - self._last_data_update_ns
            # While following playback, redraw only when the playhead actually moved this tick
            # (playing, or scrubbed to a new position), rows for a view arrived, or older rows
            # were loaded into what is shown - not on a fixed timer: a paused, stationary REPLAY
            # scrub has nothing new to show.
            if following:
                should_redraw = force or playhead_active or arrived or self._history_grew()
            elif not in_replay:
                # LIVE draws the rows on the tick they arrive, at the plot's rate in every follow
                # mode: the worker fetches them at that rate, and _update_plots skips the series
                # with nothing new in view. A scroll used to draw rows at most every
                # data_update_interval_ns, so a rate above 4 Hz only moved the axis.
                should_redraw = True
            else:
                should_redraw = force or arrived or time_since_data >= self.data_update_interval_ns
            if should_redraw:
                self._update_plots()
                self._last_data_update_ns = now_ns

            # The overview covers each module's whole history, at a low rate
            if self.show_overview:
                time_since_ov = now_ns - self._last_overview_update_ns

                # FORCE update if the main loop is slower than the overview timer
                # OR if the overview timer has naturally expired.
                is_ov_due = time_since_ov >= (self._overview_update_interval_ns - deadzone_ns * 3)
                main_is_slower = self._update_interval_ns >= self._overview_update_interval_ns

                if force or is_ov_due or main_is_slower:
                    has_new_data = any(
                        history.version != self._ov_drawn_versions.get(module)
                        for module, history in self.histories.items()
                    )
                    # Only draw if there's actually something new to show
                    if force or has_new_data or self.is_auto_scroll:
                        self._update_overview()
                        self._last_overview_update_ns = now_ns
        finally:
            self._apply_view_transforms()

    def _history_grew(self) -> bool:
        """Older rows were loaded into a history a series is drawn from since it was drawn: a
        still view (REPLAY paused) shows them without waiting for the playhead to move."""
        for s in self.series_list:
            history = self.histories.get(s.module)
            if (
                history is not None
                and s.visible
                and s._drawn_kind == SOURCE_PYRAMID
                and s._drawn_history_version != history.history_version
            ):
                return True
        return False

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
            "follow": self.follow_mode,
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
            # Series are made again from each module's channel count; the shared rings keep their
            # history, so the plot shows it at once.
            self._channels_ready.clear()
            self._close_windows()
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

            if self.renderer != self.backend.name:
                self._sync_renderer()  # also rebuilds the plots
                return
            self._fill_freq_combo()
            # Without series this drops the old plots; series are made once a module's data
            # arrives.
            self.set_split_mode(self.is_split)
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
        """Lays the plots out again: one shared plot or one per series (split), under the
        overview when it is shown. Every curve is drawn again, and the y ranges and shading start
        over."""
        self.is_split = split
        self._schedule_view_save()

        self.plot_range_states.clear()
        self._overview_data_x = None
        # Reset internal series trackers so they don't think they've already drawn this range
        # on the new plots
        for s in self.series_list:
            s._last_t_min = -1.0
            s._last_t_max = -1.0
            s._last_drawn_newest = float("-inf")

        self.backend.set_layout(self._plot_layout())
        self._update_playhead_lines()
        self._update_axis_visibility()

        # Initial data push
        self.apply_updates(force=True)

    def _plot_layout(self) -> PlotLayout:
        # The overview's region starts on the newest data, before anything sets the view's range
        latest_now = self._get_latest_timestamp()
        current_now = latest_now if latest_now > 0 else 60
        return PlotLayout(
            series=tuple(self.series_list),
            titles=self._series_titles(),
            split=self.is_split,
            overview=self.show_overview,
            region=(current_now - self.view_duration, current_now),
        )

    def _series_titles(self) -> tuple:
        """Each series' legend title: its module's device too when two series share a name."""
        collisions = self.has_name_collisions()
        return tuple(s.module.name_with_device() if collisions else s.name for s in self.series_list)

    def _apply_view_transforms(self):
        """The end of a tick or a navigation: the overview's x range catches up, and the renderer
        shows what changed with one paint (pyqtgraph applies its pending range changes to its
        transforms first, which a paint would otherwise do and follow with a second paint;
        wiki:plans/implot-plotter.md)."""
        self._fit_overview_x()
        self.backend.present()

    def _present(self):
        """Shows what changed outside a tick."""
        self.backend.present()

    def _fit_overview_x(self):
        """Keeps the overview's x range until the data, the region or the playhead reaches its
        edge, then refits it with OVERVIEW_X_MARGIN to spare on the right, where data arrives. Auto-ranged, it moved with every
        new sample, and each move rebuilt its date axis labels: ~1 ms a redraw, a fifth of a
        1 Hz plot's cost (wiki:findings/blinkview/py-pyqtgraph-plot-paints-are-now-dominated-by-the-two-dateaxisi.md).
        It also refits once it is a third wider than a refit would make it, as after a session
        rotation."""
        if self._overview_data_x is None:
            return
        backend = self.backend
        if backend.overview_plot() is None:
            return
        region = backend.overview_region()
        playhead = self._playhead_ns / 1e9 if self._playhead_ns is not None else None
        view = backend.overview_x_range()
        lo, hi = self._overview_data_x
        if region is not None:
            lo, hi = min(lo, region[0]), max(hi, region[1])
        if playhead is not None:
            lo, hi = min(lo, playhead), max(hi, playhead)
        if not (math.isfinite(lo) and math.isfinite(hi)):
            return

        span = hi - lo
        margin = span * OVERVIEW_X_MARGIN if span > 0 else 1.0
        if view is not None and view[0] <= lo and hi <= view[1] and 0.75 * (view[1] - view[0]) <= span + margin:
            return
        backend.set_overview_x(lo, hi + margin)

    def _update_plots(self):
        series_list = self.series_list
        if not series_list:
            return

        # The renderer's plots get the curves, y ranges and shading worked out here
        backend = self.backend
        plot_of = backend.plot_for
        if plot_of(series_list[0]) is None:
            return  # not laid out yet
        view = backend.view_range()
        if view is None:
            # A new renderer with nothing following: the newest data, where an overview region
            # starts
            latest = self._get_latest_timestamp() or self.gui_context.registry.now_ns() / 1e9
            backend.set_x_range(latest - self.view_duration, latest)
            view = backend.view_range()
        t_min, t_max = view
        # Before it is laid out on screen a plot doesn't know its width: assume 1000 px
        num_bins = backend.main_width_px() or 1000

        # REPLAY looks at the past on purpose: a Clear (which hides the rows before it) is for
        # following the newest rows, and so is the room for rows arriving before the next redraw
        in_replay = self._in_replay()

        if self.is_auto_scroll and not in_replay:
            t_max += (self.data_update_interval_ns / 1_000_000_000.0) * 1.2

        # Only a still view whose newest rows arrive keeps its older points (PlotRenderer.set_curve's
        # `still`): a scroll moves every curve on every redraw, and REPLAY redraws a view the
        # playhead moved
        still_view = self.is_auto_scroll and not in_replay and self.follow_mode == PLOT_FOLLOW_STEP

        t_min_ns = int(round(t_min * 1e9))
        t_max_ns = int(round(t_max * 1e9))

        # Format: { plot_object: [current_min, current_max, has_data_flag] }
        frame_bounds = {}
        # plot item -> (newest "drawn from" time of its series, gaps, loading, spans still being
        # fetched, newest Clear floor): what to shade as not loaded
        no_data = {}
        # plot item -> whether one of its shown series has rows: one without any is all no data
        has_rows = {}

        # Read before the draws: a window answered during them only causes one more redraw
        for module, window in self.windows.items():
            self._window_seen[module] = window.version
        for module, fold in self.fold_windows.items():
            self._fold_seen[module] = fold.version

        set_curve = backend.set_curve
        for module in self.modules:
            history = self._live_history(module)
            if history is None or history.size == 0:
                for s in series_list:
                    if s.module == module and s.visible and plot_of(s) is not None:
                        has_rows.setdefault(plot_of(s), False)
                continue
            floor_ns = 0 if in_replay else self._clear_floor_ns.get(module, 0)
            kind, window, loading_spans = self._pick_source(module, history, t_min_ns, t_max_ns, num_bins, floor_ns)
            if kind == SOURCE_WINDOW or kind == SOURCE_FOLD:
                lock, version = window.lock, window.version
            else:
                lock, version = history.lock, history.version

            for s in series_list:
                if s.module != module or not s.visible:
                    continue
                p_item = plot_of(s)

                view_moved = s._last_t_min != t_min or s._last_t_max != t_max or s._last_bins != num_bins
                # Not following, new rows show only if the last drawn ones ended inside the
                # view; a window's new rows are the view's own
                data_visible = (
                    self.is_auto_scroll or s._last_drawn_newest < t_max or kind == SOURCE_WINDOW or kind == SOURCE_FOLD
                )
                is_dirty = s._drawn_version != version or s._drawn_kind != kind
                # Older rows can land anywhere in the view, not only after the newest drawn
                # (a fold window draws from the pyramid where it isn't folded yet)
                backfilled = (kind == SOURCE_PYRAMID or kind == SOURCE_FOLD) and (
                    s._drawn_history_version != history.history_version
                )

                # Redraw and cache the bounds only if the view moved or new data arrived
                if view_moved or s._drawn_kind != kind or (is_dirty and data_visible) or backfilled:
                    s.buf_idx = 1 - s.buf_idx
                    out_x = s.main_x[s.buf_idx]
                    out_y = s.main_y[s.buf_idx]

                    # The worker writes the history and the window under these locks: held
                    # for the kernel only, never for setData. A fold window's curve takes
                    # both (the worker never holds both, so they can't deadlock).
                    with history.lock if kind == SOURCE_FOLD else contextlib.nullcontext(), lock:
                        if kind == SOURCE_FOLD:
                            newest_ns = history.newest_ns()
                            covered_ns = 0
                            drawn_history_version = history.history_version
                            n, y_min, y_max = self._render_fold(
                                s, history, window, out_x, out_y, t_min_ns, t_max_ns, num_bins, floor_ns
                            )
                        elif kind == SOURCE_PYRAMID:
                            newest_ns = history.newest_ns()
                            covered_ns = history.covered_from_ns()
                            drawn_history_version = history.history_version
                            n, y_min, y_max = history.render(
                                s.index, out_x, out_y, t_min_ns, t_max_ns, num_bins, floor_ns, s.is_discrete
                            )
                        else:
                            if kind == SOURCE_RING:
                                newest_ns = history.newest_ns()
                                covered_ns = history.ring_oldest_ns()
                                drawn_history_version = history.history_version
                                bundle = history.bundle(floor_ns) if floor_ns else history.bundle()
                            else:
                                newest_ns = window.newest_ns()
                                covered_ns = 0
                                drawn_history_version = -1
                                bundle = window.bundle(floor_ns) if floor_ns else window.bundle()
                            n, y_min, y_max = nb_slice_and_downsample(
                                bundle,
                                s.index,
                                out_x,
                                out_y,
                                t_min,
                                t_max,
                                num_bins,
                                PLOT_INTERPOLATION_MODE_DISCRETE if s.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR,
                            )
                    # The render differs for a new view, source, discrete flag, backfill or
                    # Clear: older points drawn for another key are drawn again
                    still = (
                        (t_min, t_max, num_bins, kind, s.is_discrete, drawn_history_version, floor_ns)
                        if still_view
                        else None
                    )
                    set_curve(s, out_x[:n], out_y[:n], still)

                    s._last_t_min, s._last_t_max, s._last_bins = t_min, t_max, num_bins
                    s._last_drawn_newest = newest_ns / 1e9
                    s._drawn_version = version
                    s._drawn_kind = kind
                    s._drawn_history_version = drawn_history_version
                    s._covered_ns = covered_ns
                    s._drawn_from_pyramid = kind == SOURCE_PYRAMID

                    if n > 0:
                        s._last_y_min = y_min
                        s._last_y_max = y_max
                    else:
                        s._last_y_min = None
                        s._last_y_max = None

                has_rows[p_item] = True
                shading = no_data.get(p_item)
                if shading is None:
                    shading = no_data[p_item] = [0, (), False, (), 0]
                if s._drawn_kind != SOURCE_WINDOW and s._covered_ns:
                    shading[0] = max(shading[0], s._covered_ns)
                    shading[1] += history.gaps
                    shading[2] = shading[2] or (s._drawn_from_pyramid and history.loading)
                if loading_spans:
                    shading[3] += loading_spans
                shading[4] = max(shading[4], floor_ns)

                # Cached bounds count for the frame even when the series wasn't redrawn now
                if getattr(s, "_last_y_min", None) is not None:
                    if p_item not in frame_bounds:
                        frame_bounds[p_item] = [s._last_y_min, s._last_y_max, True]
                    else:
                        b = frame_bounds[p_item]
                        if s._last_y_min < b[0]:
                            b[0] = s._last_y_min
                        if s._last_y_max > b[1]:
                            b[1] = s._last_y_max

        for p_item, (y_min, y_max, _) in frame_bounds.items():
            self._apply_hysteresis_to_plot(p_item, y_min, y_max)

        for p_item in {plot_of(s) for s in series_list} - {None}:
            covered, gaps, loading, fetching, floor = no_data.get(p_item, (0, (), False, (), 0))
            self._shade_no_data(
                p_item, covered, gaps, loading, fetching, floor_ns=floor, empty=has_rows.get(p_item) is False
            )

    def _shade_no_data(
        self,
        plot_item,
        covered_ns: int,
        gaps: tuple,
        loading: bool = False,
        fetching: tuple = (),
        floor_ns: int = 0,
        empty: bool = False,
    ):
        """Shades the time a plot's data doesn't reach: before `covered_ns`, the newest time one
        of its series is drawn from (rows the store never loaded, or older than the raw ring when
        zoomed in), and the `gaps` the worker skipped. A blank stretch outside them is time the
        device sent nothing. With `loading`, the store is still backfilling that time, and it is
        shaded so, rather than as never loaded. `fetching`: spans (ns) of a view whose raw rows
        the worker is fetching, shaded as loading. `floor_ns`: a Clear's floor, before which the
        rows are hidden. With `empty`, none of the plot's shown series has a row (in this
        session), so the whole view is shaded."""
        regions = []
        if empty or covered_ns > 0 or floor_ns > 0:
            if empty:
                # Never loading: a module that never sent keeps its history `loading` for good
                regions.append((-math.inf, math.inf, False))
            else:
                # The rows a Clear hides read as "sent nothing" when left blank; no backfill
                # brings them back, so they are not loading either
                before_loading = loading and covered_ns > floor_ns
                covered_ns = max(covered_ns, floor_ns)
                covered_s = covered_ns / 1e9
                regions.append((-math.inf, covered_s, before_loading))
                for gap_lo, gap_hi in gaps:
                    if gap_hi > covered_ns:
                        regions.append((max(gap_lo, covered_ns) / 1e9, gap_hi / 1e9, loading))
        for span_lo, span_hi in fetching:
            regions.append((span_lo / 1e9, span_hi / 1e9, True))

        self.backend.set_shading(plot_item, tuple(regions))

    def _update_overview(self):
        # Fixed resolution for the small strip
        series_list = self.series_list
        if not series_list:
            return

        backend = self.backend
        ov_plot = backend.overview_plot()
        if ov_plot is None:
            return
        ov_bins = self._get_target_resolution(ov_plot)
        # A series the renderer hasn't laid out (a setup just applied) has no overview curve yet
        plot_of = backend.plot_for

        # Aggregator for the overview's Y-axis
        ov_min = float("inf")
        ov_max = float("-inf")
        x_first = float("inf")
        x_last = float("-inf")
        has_data = False
        covered_max = 0
        floor_max = 0
        gaps = ()
        loading = False
        # As _update_plots: shaded whole when none of the shown series has a row
        shown = has_rows = False
        # As _update_plots: REPLAY ignores a Clear
        in_replay = self._in_replay()
        # Read before the draws: a fold landing during them only causes one more redraw
        for module, history in self.histories.items():
            self._ov_drawn_versions[module] = history.version

        for module in self.modules:
            history = self._live_history(module)
            if history is None or history.size == 0:
                shown = shown or any(s.module == module and plot_of(s) is not None and s.visible for s in series_list)
                continue
            floor_ns = 0 if in_replay else self._clear_floor_ns.get(module, 0)

            for s in series_list:
                if s.module != module or plot_of(s) is None or not s.visible:
                    continue
                shown = has_rows = True
                floor_max = max(floor_max, floor_ns)
                out_x = s.ov_x[s.buf_idx]
                out_y = s.ov_y[s.buf_idx]
                mode = PLOT_INTERPOLATION_MODE_DISCRETE if s.is_discrete else PLOT_INTERPOLATION_MODE_LINEAR

                # The module's whole history, from the pyramid unless it is short enough for the
                # raw ring to hold it at a pixel's resolution. Held for the kernel only, like
                # _update_plots.
                with history.lock:
                    newest_ns = history.newest_ns()
                    covered_ns = history.covered_from_ns()
                    lo_ns = max(covered_ns, floor_ns)
                    if newest_ns - lo_ns >= PYRAMID_MIN_NS_PER_PIXEL * ov_bins or history.ring_oldest_ns() > lo_ns:
                        n_ov, y_min, y_max = history.render(
                            s.index, out_x, out_y, lo_ns, newest_ns, ov_bins, floor_ns, s.is_discrete
                        )
                    else:
                        bundle = history.bundle(floor_ns) if floor_ns else history.bundle()
                        n_ov, y_min, y_max = nb_downsample_inplace(
                            bundle.x_data,
                            bundle.x_data_int64,
                            bundle.y_data,
                            s.index,
                            bundle.data_start,
                            bundle.data_size,
                            out_x,
                            out_y,
                            ov_bins,
                            mode,
                        )
                    if covered_ns > covered_max:
                        covered_max = covered_ns
                    gaps += history.gaps
                    loading = loading or history.loading

                if n_ov > 0:
                    backend.set_overview_curve(s, out_x[:n_ov], out_y[:n_ov])

                    # Aggregate bounds
                    if y_min < ov_min:
                        ov_min = y_min
                    if y_max > ov_max:
                        ov_max = y_max
                    x_first = min(x_first, float(out_x[0]))
                    x_last = max(x_last, float(out_x[n_ov - 1]))
                    has_data = True

        if has_data:
            self._apply_hysteresis_to_plot(ov_plot, ov_min, ov_max, track_view=True)
            self._overview_data_x = (x_first, x_last)
        self._shade_no_data(ov_plot, covered_max, gaps, loading, floor_ns=floor_max, empty=shown and not has_rows)
        backend.overview_drawn()

    def _apply_hysteresis_to_plot(self, plot_item, y_min, y_max, track_view: bool = False):
        """Fits the y range to [y_min, y_max] with 5 % padding: at once when the data leaves the
        range, lazily when it shrinks (update_hysteresis_range). With `track_view` the range the
        plot really shows is what the data is compared with, not the one last set here (the
        overview: anything else that moved its range was never undone)."""
        backend = self.backend
        if not backend.y_range_ready(plot_item):
            return
        if math.isnan(y_min) or math.isnan(y_max) or math.isinf(y_min) or math.isinf(y_max):
            return

        state = self.plot_range_states.get(plot_item)
        if state is None:
            state = {"min": 0.0, "max": 0.0, "init": False}
            self.plot_range_states[plot_item] = state
        if track_view and state["init"]:
            shown = backend.y_view(plot_item)
            if shown is not None:
                state["min"], state["max"] = shown
        if update_hysteresis_range(state, y_min, y_max):
            backend.set_y_range(plot_item, state["min"], state["max"])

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
        """Only rows newer than the ones shown now are drawn. The ring is shared with other plots
        of the module, so the plot keeps a time floor per module instead of emptying it."""
        now_ns = self.gui_context.registry.now_ns()
        for module, history in self.histories.items():
            newest_ns = 0
            if self._live_history(module) is not None:
                with history.lock:
                    newest_ns = history.newest_ns()
            # Nothing drawn yet: rows already in the pool but not yet in the ring stay hidden too
            self._clear_floor_ns[module] = newest_ns + 1 if newest_ns else now_ns
        self._reset_view_data()

    def _reset_view_data(self):
        """Forgets what the plot drew and gives back its windows: after a Clear, a session
        rotation or a new setup."""
        self._close_windows()
        self._last_followed_ts_ns = None  # the next follow tick places the view again

        for series in self.series_list:
            series._drawn_version = -1
            series._drawn_kind = -1
        self.backend.clear_curves(self.series_list)
        self._ov_drawn_versions.clear()

        self.plot_range_states.clear()

        self._update_plots()
        self._update_overview()
        self._present()

    def showEvent(self, event):
        super().showEvent(event)
        registry = self.gui_context.registry
        # Shown during construction, before the pipeline exists: the next tick covers it
        if registry is not None and getattr(registry, "central", None) is not None:
            self.apply_updates(force=True)
        self._schedule_tick()

    def hideEvent(self, event):
        plot_ticker().cancel(self)
        super().hideEvent(event)

    def _schedule_tick(self):
        """Arms the plot's own tick for just after the next multiple of its redraw interval, as
        the gate in apply_updates counts them. A renderer's own cap (the GPU canvas' in the
        background) sets a longer one."""
        registry = self.gui_context.registry
        if registry is None or not self.isVisible():
            return
        interval_ns = self._update_interval_ns
        cap_hz = self.backend.rate_cap_hz()
        if cap_hz:
            interval_ns = max(interval_ns, 1_000_000_000 // cap_hz)
        if not self._is_shown():
            interval_ns = max(interval_ns, OFFSCREEN_TICK_NS)
        wait_ns = interval_ns - registry.now_ns() % interval_ns + TICK_LAG_NS
        plot_ticker().schedule(self, wait_ns)

    def _on_tick(self):
        try:
            self.apply_updates()
        finally:
            self._schedule_tick()

    def closeEvent(self, event):
        """Cleanup registration when the widget is closed."""
        self._renderer_pending = False
        plot_ticker().cancel(self)
        for renderer in self._renderers.values():
            renderer.shutdown()
        if self.node is not None:
            if self._view_save_timer.isActive():
                self._view_save_timer.stop()
                self._flush_view_save()
            self.node.deregister()
        self._release_histories()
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

        if self.series_list:
            menu.addSeparator()
            rename_menu = menu.addMenu("Rename")
            for i, series in enumerate(self.series_list):
                title = series.module.name_with_device() if is_name_collisions else series.name
                action = rename_menu.addAction(f"{title}...")
                action.triggered.connect(lambda checked=False, i=i: self.prompt_rename_channel(i))

        # Position menu under the toolbar button
        button_widget = self.toolbar.widgetForAction(self.channel_btn)
        menu.exec(button_widget.mapToGlobal(button_widget.rect().bottomLeft()))

    def toggle_series(self, series: SeriesContainer, visible: bool):
        series.visible = visible
        self.backend.set_series_visible(series, visible)

        self._schedule_view_save()
        # Force a refresh of both to account for the new/hidden data
        self.apply_updates(force=True)

    def prompt_rename_channel(self, index: int):
        if not 0 <= index < len(self.series_list):
            return
        s = self.series_list[index]
        name, ok = QInputDialog.getText(
            self, titled("Rename Channel"), f"New name for {s.module.name_with_device()} [{s.index}]:", text=s.name
        )
        if ok:
            self.rename_channel(index, name)

    def rename_channel(self, index: int, new_name: str):
        """Sets a series' legend name; an empty name goes back to the default one."""
        if 0 <= index < len(self.series_list):
            s = self.series_list[index]
            s.name = new_name.strip() or f"{s.module.short_name} {s.index}"
            self._schedule_view_save()
            self.backend.set_titles(self._series_titles())

    def set_autoscroll(self, enabled: bool):
        if self.is_auto_scroll == enabled:
            return

        self.is_auto_scroll = enabled
        self._sync_autoscroll_button()

        # Dynamically toggle labels based on mode
        self._update_axis_visibility()

        if enabled:
            # Back to following at once, not on the next tick, with the region along
            self._follow_resnap = True
            self.apply_updates(force=True)

    def _on_autoscroll_toggled(self, checked: bool):
        """Handles a click on the toolbar's Follow button. While the clock is in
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
                self._follow_resnap = True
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
        else:
            checked = self.is_auto_scroll
        label = self._follow_label(checked)

        if self.autoscroll_action.isChecked() != checked:
            self.autoscroll_action.setChecked(checked)
        if self.autoscroll_action.text() != label:
            self.autoscroll_action.setText(label)

    def _follow_label(self, following: bool) -> str:
        return f"Follow: {FOLLOW_LABELS[self.follow_mode] if following else 'OFF'}"

    def _show_follow_menu(self, pos):
        menu = QMenu(self)
        group = QActionGroup(menu)
        for mode in PLOT_FOLLOW_MODES:
            action = menu.addAction(FOLLOW_LABELS[mode])
            action.setCheckable(True)
            action.setChecked(mode == self.follow_mode)
            action.setActionGroup(group)
            action.triggered.connect(lambda _checked=False, m=mode: self.set_follow_mode(m))
        button = self.toolbar.widgetForAction(self.autoscroll_action)
        menu.exec(button.mapToGlobal(pos))

    def set_follow_mode(self, mode: str):
        """Follows by scrolling (the view moves on every redraw) or in steps (_follow_view_range),
        and starts following if it wasn't."""
        if mode not in PLOT_FOLLOW_MODES:
            return
        changed = mode != self.follow_mode
        self.follow_mode = mode
        if not self.autoscroll_action.isChecked():
            self._on_autoscroll_toggled(True)
        self._sync_autoscroll_button()
        self._update_axis_visibility()
        if changed:
            self._schedule_view_save()
            self._follow_resnap = True
            self.apply_updates(force=True)

    def _follow_view_range(self, anchor_s: float, centered: bool) -> Optional[tuple]:
        """The x range that follows `anchor_s` (the newest data's time, or the playhead): the
        scrolling one ends at it (or is centred on it); a step one is the current view while that
        still holds it, else one moved so it sits a step from the right edge (or the left edge,
        when it went back). None when the view stays. Right after following starts
        (_follow_resnap) a step view is always placed afresh."""
        duration = self.view_duration
        resnap = self._follow_resnap
        self._follow_resnap = False
        if self.follow_mode != PLOT_FOLLOW_STEP:
            if centered:
                return anchor_s - duration / 2.0, anchor_s + duration / 2.0
            return anchor_s - duration, anchor_s

        view = None if resnap else self._current_view_range_s()
        if view is not None:
            view_lo, view_hi = view
            same_width = abs((view_hi - view_lo) - duration) <= duration * 1e-6
            if same_width and view_lo <= anchor_s <= view_hi:
                return None
        step = follow_step_s(duration, self._update_interval_ns / 1_000_000_000.0)
        if view is not None and anchor_s < view[0]:
            return anchor_s - step, anchor_s - step + duration
        return anchor_s + step - duration, anchor_s + step

    def _update_axis_visibility(self):
        """Shows labels only when paused (not auto-scrolling) to save CPU. A step follow keeps
        them: its view, and so its labels, change only at a step. While they are hidden so, the
        tick marks are too (TimeAxisItem.hide_ticks)."""
        show_labels = (
            (not self.is_auto_scroll) or self._update_interval_ns >= 250_000_000 or self.follow_mode == PLOT_FOLLOW_STEP
        )

        self.backend.set_time_labels(show_labels)

    def _apply_view_range(self, start_time: float, end_time: float, force=False):
        """Shows [start_time, end_time] on the main plots without counting as the user's pan;
        `force` moves the overview's region along at once (a scroll leaves that to the overview's
        next draw)."""
        if end_time - start_time < 0.1:
            start_time = end_time - 0.1
        self.backend.set_x_range(start_time, end_time, region=force)

    def _get_latest_timestamp(self) -> float:
        """Finds the most recent timestamp across the modules' shared rings (seconds)."""
        latest = 0.0
        for module in self.histories:
            history = self._live_history(module)
            if history is None:
                continue
            with history.lock:
                newest_ns = history.newest_ns()
                ts = float(history.x_data[history.head - 1]) if newest_ns else 0.0
            if newest_ns >= self._clear_floor_ns.get(module, 0) and ts > latest:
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

    def _get_target_resolution(self, plot) -> int:
        """The bins to draw `plot` with: one per pixel of its width, 1000 before it is laid out."""
        return self.backend.plot_width_px(plot) or 1000

    def set_overview_visible(self, visible: bool):
        """Toggles the visibility of the history overview plot."""
        self.show_overview = visible
        self.overview_action.setChecked(visible)
        # Re-triggering split mode will rebuild the GraphicsLayout without the overview row
        self.set_split_mode(self.is_split)

    def _current_view_range_s(self):
        """The main plots' visible x-range in seconds, or None if there's no plot yet."""
        view = self.backend.view_range()
        return view if view is not None and view[1] > view[0] else None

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
        """Compiles the raw downsamplers (nb_slice_and_downsample, nb_downsample_inplace) a plot
        runs over the ring and over a window's rows (same arrays, so the same specializations).
        The store's worker kernels (window fetch included) and the pyramid render are
        TelemetryHistoryStore.warmup's. Needs CircularLogPool.warmup's rows."""

        dev_print("[Warmup] TelemetryPlotter ...")

        # Several seconds cold as one callback, so report each part: the ring would otherwise sit
        # still for that long. 1-channel and multi-channel buffers compile separate 'C'/'F'
        # specializations (a single-column array counts as C-contiguous).
        histories = warmup_histories(helper)
        for index, history in enumerate(histories):
            helper.report_substep(index, len(histories))
            buf_bundle = history.bundle()

            t_now = helper.time_ns() / 1e9
            t_min, t_max = t_now - 60, t_now
            num_bins = 200
            out_x = np.zeros(num_bins * 8, dtype=dtypes.PLOT_TS_TYPE)
            out_y = np.zeros(num_bins * 8, dtype=dtypes.PLOT_VAL_TYPE)

            for mode in (PLOT_INTERPOLATION_MODE_LINEAR, PLOT_INTERPOLATION_MODE_DISCRETE):
                nb_slice_and_downsample(buf_bundle, 0, out_x, out_y, t_min, t_max, num_bins, mode)
                nb_downsample_inplace(
                    buf_bundle.x_data,
                    buf_bundle.x_data_int64,
                    buf_bundle.y_data,
                    0,
                    buf_bundle.data_start,
                    buf_bundle.data_size,
                    out_x,
                    out_y,
                    num_bins,
                    mode,
                )

        dev_print("[Warmup] TelemetryPlotter ... done")
