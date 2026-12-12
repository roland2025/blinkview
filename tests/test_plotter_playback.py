# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""End-to-end coverage for TelemetryPlotter's playback-clock wiring, driving the real widget
(not just the kernels/buffers in isolation) through a real Registry/GUIContext. This is the
level that caught a real bug during development: the old REPLAY window buffer was initially
missing is_dirty/is_dirty_overview, which only surfaced once apply_updates()/_update_plots()
actually ran together against real data - each piece in isolation looked fine.

REPLAY draws from the shared history store like LIVE (wiki:plans/plot-history-pyramid.md phase
4); a view finer than the history asks the store's worker for a window of raw rows, which the
tests serve with store.poll() (the registry isn't started, so the periodic worker doesn't run)."""

import contextlib
import threading

import pytest

import blinkview.core.telemetry_history as history_module
import blinkview.ui.widgets.plotter as plotter_module
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.playback_clock import PlaybackMode
from blinkview.ops.telemetry_pyramid import pyramid_exact_from_ns, pyramid_render_level
from blinkview.ui.widgets.plotter import SOURCE_FOLD, SOURCE_PYRAMID, SOURCE_RING, SOURCE_WINDOW, TelemetryPlotter
from tests.fakes.real_registry import make_real_gui_context, make_real_registry


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "plotter_playback_test")
    yield reg
    reg.stop()


@pytest.fixture
def plotter(qapp, qtbot, registry):
    gui_context = make_real_gui_context(registry)

    device = registry.id_registry.get_device("plottertest")
    module = device.get_module("floats")

    base = registry.now_ns()
    array_pool = registry.system_ctx.array_pool
    log_pool = registry.central.log_pool
    src = array_pool.create(PooledLogBatch, 20, 4096, has_levels=True, has_modules=True, has_devices=True)
    with src:
        for i in range(20):
            ts = base + i * 100_000_000  # 100ms apart
            src.insert_any(ts, ts, f"{float(i)}".encode("ascii"), level=0, module=module.id, device=device.id)
        log_pool.batch_append(src)

    # PlaybackClock only refreshes its cached bounds_min_ns/bounds_max_ns inside tick() (called
    # continuously by PlaybackControlWidget in the real app) - without at least one tick here,
    # bounds still reflect the empty pool from clock construction time (before this fixture's
    # data was inserted), so clock.bounds_min_ns below would be 0 and enter_replay()/seek() would
    # clamp into that stale range instead of anchoring within the real data.
    registry.playback_clock.tick(registry.now_ns())

    w = TelemetryPlotter(gui_context)
    qtbot.addWidget(w)
    w.modules = [module]
    w.resize(800, 600)
    w.module = module  # stash for tests
    _fill(w)
    yield w


def _fill(plotter):
    """The plot takes hold of its modules, then one pass of the history store's worker reads
    them (the registry isn't started here, so its periodic worker doesn't run)."""
    plotter._sync_histories()
    plotter.gui_context.registry.telemetry_history.poll()


@pytest.fixture
def small_ring_plotter(qapp, qtbot, registry, monkeypatch):
    """The `plotter` fixture's rows (20, 100 ms apart) with a ring of 5: views of the older
    rows finer than the pyramid come from a window. Counts as shown, so the regular ticks
    (apply_updates without force) run, without a showEvent's forced update."""
    registry.telemetry_history.max_points = 5
    registry.telemetry_history.backfill_budget_s = 60.0
    gui_context = make_real_gui_context(registry)
    module = registry.id_registry.get_device("plottertest").get_module("floats")
    _push(registry, module, registry.now_ns(), 20, 100_000_000)
    registry.playback_clock.tick(registry.now_ns())
    w = TelemetryPlotter(gui_context)
    qtbot.addWidget(w)
    w.modules = [module]
    w.resize(800, 600)
    w.module = module
    monkeypatch.setattr(w, "_is_shown", lambda: True)
    _fill(w)
    _fill(w)  # the backfill of the 15 rows before the ring
    w.apply_updates(force=True)
    yield w


def _push(registry, module, base_ns, count, spacing_ns):
    """Rows 0..count-1 of `module`, row i at base_ns + i * spacing_ns with the value i."""
    device = registry.id_registry.get_device("plottertest")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, max(4096, count * 16), has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i in range(count):
            ts = base_ns + i * spacing_ns
            src.insert_any(ts, ts, f"{float(i)}".encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)


def _serve(plotter):
    """The store's worker answers the plot's window requests (one pass)."""
    plotter.gui_context.registry.telemetry_history.poll()


def _zoom_in(plotter, duration_s=0.5):
    """A view finer than the pyramid's finest buckets, on the scroll follow."""
    plotter.view_duration = duration_s
    plotter.set_follow_mode("scroll")


def _counting_window_fetches(monkeypatch):
    """Counts the store's window fetches."""
    calls = []
    real = history_module.fetch_telemetry_window

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        calls.append(kwargs["anchor_ts_ns"])
        with real(*args, **kwargs) as batch:
            yield batch

    monkeypatch.setattr(history_module, "fetch_telemetry_window", fetch)
    return calls


def _visible_shading(plotter, plot_item, loading=None):
    return [
        item.getRegion()
        for item in plotter.backend._no_data_items.get(plot_item, [])
        if item.isVisible() and (loading is None or item._loading == loading)
    ]


def test_live_data_comes_from_the_shared_history_store(plotter):
    for _ in range(3):
        plotter.apply_updates(force=True)

    history = plotter._active_buffer(plotter.module)
    store = plotter.gui_context.registry.telemetry_history
    shared = store.acquire(plotter.module.id)
    store.release(shared)
    assert history is shared
    assert history.size > 0
    assert any(s.module == plotter.module for s in plotter.series_list)


def test_background_tab_skips_the_regular_tick_and_catches_up_when_shown(plotter, qtbot):
    from qtpy.QtWidgets import QTabWidget, QWidget

    tabs = QTabWidget()
    qtbot.addWidget(tabs)
    tabs.addTab(QWidget(), "front")
    tabs.addTab(plotter, "plot")
    tabs.show()
    assert not plotter.isVisible()

    for _ in range(3):
        plotter._last_update_ns = 0  # past the throttle gate, so only visibility can skip
        plotter.apply_updates()
    assert not plotter.series_list
    # Hidden, the plot still holds its module: the store keeps feeding it
    assert plotter.module in plotter.histories

    tabs.setCurrentWidget(plotter)
    assert any(s.module == plotter.module for s in plotter.series_list)
    _, y = plotter.series_list[0].drawn.curve.getData()
    assert y is not None and len(y) > 0

    # The fixture's qtbot teardown owns the plotter; the tab widget would delete it first
    tabs.removeTab(tabs.indexOf(plotter))
    plotter.setParent(None)


def test_forced_update_runs_while_hidden(plotter):
    assert not plotter.isVisible()
    plotter.apply_updates(force=True)
    assert plotter.module in plotter._channels_ready


def test_replay_draws_from_the_shared_history_without_changing_it(plotter):
    for _ in range(3):
        plotter.apply_updates(force=True)
    live_buf = plotter.histories[plotter.module]
    live_size_before = live_buf.size

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    clock.play(speed=1.0)
    assert clock.mode is PlaybackMode.REPLAY

    for _ in range(3):
        clock.tick(plotter.gui_context.registry.now_ns())
        plotter.apply_updates(force=True)

    assert plotter._active_buffer(plotter.module) is live_buf
    series = plotter.series_list[0]
    # A 60 s view of 2 s of rows: the pyramid resolves it, no window needed
    assert series._drawn_kind == SOURCE_PYRAMID
    _, y = series.drawn.curve.getData()
    assert sorted(set(y.tolist())) == [float(i) for i in range(20)]
    assert plotter.windows == {}
    assert live_buf.size == live_size_before


def test_manual_pan_during_replay_detaches_follow(plotter):
    for _ in range(3):
        plotter.apply_updates(force=True)

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)

    assert plotter.follow_playback is True
    plotter.backend._on_main_plot_range_changed()
    assert plotter.follow_playback is False


def test_clear_in_replay_gives_back_the_windows(small_ring_plotter):
    plotter = small_ring_plotter
    _zoom_in(plotter)
    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)
    window = plotter.windows[plotter.module]
    _serve(plotter)
    assert window.size > 0

    plotter.clear()

    # Its rows belong to what was drawn before; the view still needs rows, so a new window asks
    assert window.closed
    store = plotter.gui_context.registry.telemetry_history
    assert window not in store._windows_snapshot
    assert plotter.windows[plotter.module] is not window
    assert plotter.windows[plotter.module].pending


def test_paused_stationary_replay_does_not_refetch_or_redraw(plotter, monkeypatch):
    """A paused REPLAY scrub the user isn't touching must do zero work per tick - no window
    request and no _update_plots() call - not just skip the fetch while still re-applying the
    view range and redrawing on a fixed timer."""
    for _ in range(3):
        plotter.apply_updates(force=True)

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)  # initial view range/redraw

    fetch_calls = 0
    store = plotter.gui_context.registry.telemetry_history
    orig_request = store.request_window

    def counting_request(*args, **kwargs):
        nonlocal fetch_calls
        fetch_calls += 1
        return orig_request(*args, **kwargs)

    monkeypatch.setattr(store, "request_window", counting_request)

    redraw_calls = 0
    orig_update_plots = plotter._update_plots

    def counting_update_plots(*args, **kwargs):
        nonlocal redraw_calls
        redraw_calls += 1
        return orig_update_plots(*args, **kwargs)

    monkeypatch.setattr(plotter, "_update_plots", counting_update_plots)

    for _ in range(5):
        # Bypass the top-of-tick throttle gate so each call actually reaches the follow logic,
        # simulating several heartbeat ticks passing with the clock paused and untouched.
        plotter._last_update_ns = 0
        plotter.apply_updates(force=False)

    assert clock.is_playing is False
    assert fetch_calls == 0
    assert redraw_calls == 0


def test_paused_stationary_replay_falls_back_to_the_configured_live_cadence(plotter):
    """The REPLAY-follow throttle gate must only demand the fast 10Hz cadence while the
    playhead is actually moving (playing, or scrubbed since the last tick that got past the
    gate) - a paused, stationary REPLAY session should poll at the same, typically much slower,
    cadence as ordinary LIVE viewing rather than spinning the whole apply_updates() body
    (including the per-module live-ring-freshness loop) at 10Hz forever for nothing to show."""
    plotter._update_interval_ns = 1_000_000_000  # simulate a realistic 1Hz LIVE cadence

    for _ in range(3):
        plotter.apply_updates(force=True)

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)  # settle into the stationary follow state

    # A tick arriving well past the fast 100ms follow interval, but nowhere near the slow 1Hz
    # LIVE cadence, must be rejected by the gate while stationary.
    now_ns = plotter.gui_context.registry.now_ns()
    plotter._last_update_ns = now_ns - 150_000_000
    before = plotter._last_update_ns
    plotter.apply_updates(force=False)
    assert plotter._last_update_ns == before  # gate rejected it - stayed on the slow cadence


def test_playhead_line_appears_only_in_replay_and_tracks_current_ts(plotter):
    plotter.apply_updates(force=True)  # discovers the module, builds plots/curves/playhead lines

    assert plotter.backend._playhead_lines
    assert plotter.backend._overview_playhead_line is not None
    for line in plotter.backend._playhead_lines:
        assert line.isVisible() is False  # LIVE mode - no playhead to show

    clock = plotter.gui_context.registry.playback_clock
    target_ts = clock.bounds_min_ns + 1_000_000_000
    clock.enter_replay(target_ts)
    plotter.apply_updates(force=True)

    for line in plotter.backend._playhead_lines:
        assert line.isVisible() is True
        assert line.value() == pytest.approx(target_ts / 1_000_000_000.0)
    assert plotter.backend._overview_playhead_line.isVisible() is True

    clock.go_live()
    plotter.apply_updates(force=True)

    for line in plotter.backend._playhead_lines:
        assert line.isVisible() is False
    assert plotter.backend._overview_playhead_line.isVisible() is False


def test_autoscroll_button_tracks_follow_playback_during_replay_and_lets_you_resume(plotter):
    """The toolbar's Follow button is also the REPLAY follow control (see
    _sync_autoscroll_button/_on_autoscroll_toggled) - it must reflect follow_playback (not the
    LIVE-only is_auto_scroll) while in REPLAY, update immediately on a manual detach rather than
    waiting for the next tick, and let a click resume following."""
    plotter.apply_updates(force=True)
    assert plotter.autoscroll_action.text() == "Follow: Step"
    assert plotter.autoscroll_action.isChecked() is True

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)

    assert plotter.follow_playback is True
    assert plotter.autoscroll_action.text() == "Follow: Step"
    assert plotter.autoscroll_action.isChecked() is True

    # Manual pan detaches follow_playback - the button must update right away, not on the next
    # apply_updates tick.
    plotter.backend._on_main_plot_range_changed()
    assert plotter.follow_playback is False
    assert plotter.autoscroll_action.text() == "Follow: OFF"
    assert plotter.autoscroll_action.isChecked() is False

    # Clicking the button while detached resumes following.
    plotter._on_autoscroll_toggled(True)
    assert plotter.follow_playback is True
    assert plotter.autoscroll_action.text() == "Follow: Step"
    assert plotter.autoscroll_action.isChecked() is True

    clock.go_live()
    plotter.apply_updates(force=True)
    assert plotter.autoscroll_action.text() == "Follow: Step"
    assert plotter.autoscroll_action.isChecked() is True


def test_step_follow_in_replay_holds_the_view_until_the_playhead_reaches_its_edge(plotter):
    """Follow: Step in REPLAY: the playhead moves across a still view, which steps ahead once
    the playhead passes its right edge."""
    plotter.set_follow_mode("step")
    for _ in range(3):
        plotter.apply_updates(force=True)
    clock = plotter.gui_context.registry.playback_clock
    start_ns = clock.bounds_min_ns + 500_000_000
    clock.enter_replay(start_ns)
    plotter.apply_updates(force=True)
    view = plotter._current_view_range_s()
    assert view[0] <= start_ns / 1e9 <= view[1]

    clock.seek(start_ns + 500_000_000)
    plotter.apply_updates(force=True)
    assert plotter._current_view_range_s() == view
    _, y = plotter.series_list[0].drawn.curve.getData()
    assert y is not None and len(y) > 0

    # Put the view behind the playhead: the next tick steps it ahead
    playhead_s = clock.current_ts_ns / 1e9
    duration = plotter.view_duration
    plotter.series_list[0].drawn.plot_item.setXRange(playhead_s - duration - 5, playhead_s - 5, padding=0)
    plotter.apply_updates(force=True)
    low, high = plotter._current_view_range_s()
    step = plotter_module.follow_step_s(duration, plotter._update_interval_ns / 1e9)
    assert high == pytest.approx(playhead_s + step)
    assert high - low == pytest.approx(duration)


def test_step_follow_in_replay_draws_each_curve_whole(plotter):
    """A live tail (plot_items.LiveCurveItem) is a LIVE step follow's: the newest rows arrive at
    its right edge. A playhead moves through older rows, and the curve is set whole."""
    plotter.set_follow_mode("step")
    plotter.apply_updates(force=True)
    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    clock.play(speed=1.0)
    for _ in range(3):
        clock.tick(plotter.gui_context.registry.now_ns())
        plotter.apply_updates(force=True)
        curve = plotter.series_list[0].drawn.curve
        assert curve.live_points() == 0
        x, _ = curve.getData()
        assert x is not None and len(x) > 0


def test_scroll_in_replay_keeps_the_time_axis_range_while_its_labels_are_hidden(plotter, qapp):
    """A fast scroll hides the time labels and tick marks in REPLAY as in LIVE; the axis keeps the
    view's range without working out ticks, and shows the labels for it when they come back."""
    plotter.show()
    plotter.set_follow_mode("scroll")
    plotter._on_freq_changed("15 Hz")
    plotter.apply_updates(force=True)
    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 500_000_000)
    clock.play(speed=1.0)
    axis = plotter.series_list[0].drawn.plot_item.getAxis("bottom")
    for _ in range(3):
        clock.seek(clock.current_ts_ns + 200_000_000)
        plotter.apply_updates(force=True)
        qapp.processEvents()
        assert not axis.style["showValues"] and axis._ticks_hidden
        assert axis.range == axis.linkedView().viewRange()[0]

    plotter.set_follow_mode("step")
    qapp.processEvents()
    assert axis.style["showValues"] and not axis._ticks_hidden
    assert axis.range == axis.linkedView().viewRange()[0]


def test_replay_follow_window_reaches_one_sample_past_each_displayed_edge(small_ring_plotter):
    """Regression test: the REPLAY-follow fetch used to request exactly the span later applied
    as the view range, so nb_slice_and_downsample_linear's edge-snap logic (which needs one real
    sample just past each visible boundary to interpolate the line through) had nothing to snap
    to, and the line stopped short of the view's edges. The window's fetch (plus_one) brings the
    nearest sample outside its span however sparse the rows are. The view (0.5 s, 100 ms between
    samples) is finer than the pyramid and older than the small ring, so it comes from a
    window."""
    plotter = small_ring_plotter
    plotter.view_duration = 0.5
    plotter.set_follow_mode("scroll")  # the window checked below is the one centred on the playhead

    clock = plotter.gui_context.registry.playback_clock
    target_ts = clock.bounds_min_ns + 1_000_000_000  # exactly sample index 10
    clock.enter_replay(target_ts)
    plotter.apply_updates(force=True)
    _serve(plotter)
    plotter.apply_updates()

    series = plotter.series_list[0]
    assert series._drawn_kind == SOURCE_WINDOW
    lo_s, hi_s = plotter._current_view_range_s()
    window = plotter.windows[plotter.module]
    x_ns = window.x_data_int64[: window.size]
    assert x_ns.min() < lo_s * 1e9
    assert x_ns.max() > hi_s * 1e9
    x, _ = series.drawn.curve.getData()
    assert x[0] <= lo_s + 1e-6 and x[-1] >= hi_s - 1e-6  # the line fills the view


def test_a_browsed_replay_window_also_reaches_past_each_edge(small_ring_plotter):
    """Same plus_one requirement for a view the user moved to by hand during REPLAY."""
    plotter = small_ring_plotter
    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)

    base_s = clock.bounds_min_ns / 1_000_000_000.0
    t_min_s, t_max_s = base_s + 0.75, base_s + 1.25  # boundaries between samples
    plotter.series_list[0].drawn.plot_item.setXRange(t_min_s, t_max_s, padding=0)
    plotter.backend._on_main_plot_range_changed()
    assert plotter.follow_playback is False
    _serve(plotter)
    plotter.apply_updates()

    assert plotter.series_list[0]._drawn_kind == SOURCE_WINDOW
    window = plotter.windows[plotter.module]
    x_ns = window.x_data_int64[: window.size]
    assert x_ns.min() < t_min_s * 1e9
    assert x_ns.max() > t_max_s * 1e9


def test_returning_to_live_resets_follow_playback_for_the_next_replay_session(plotter):
    plotter.apply_updates(force=True)
    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)
    plotter.backend._on_main_plot_range_changed()  # detach
    assert plotter.follow_playback is False

    clock.go_live()
    plotter.apply_updates(force=True)

    assert plotter.follow_playback is True


class _FakeDrop:
    def __init__(self, text):
        self._text = text

    def mimeData(self):
        return self

    def text(self):
        return self._text

    def acceptProposedAction(self):
        pass


def _push_second_module(plotter, base_ts_ns):
    registry = plotter.gui_context.registry
    device = registry.id_registry.get_device("plottertest")
    module = device.get_module("dropped")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, 20, 4096, has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i in range(20):
            ts = base_ts_ns + i * 100_000_000
            src.insert_any(ts, ts, f"{float(i)}".encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)
    return module


@pytest.mark.parametrize("browsing", [False, True], ids=["paused_following", "browsing_panned_window"])
def test_module_dropped_during_stationary_replay_gets_replay_data(plotter, browsing, monkeypatch):
    """Dropping a module onto the plotter while REPLAY is stationary used to add it to the legend
    (live-edge discovery) but never fetch its replay window: the follow fetch only runs while the
    playhead moves and the browse fetch only on pan/zoom, so its curve stayed empty."""
    # The regular ticks below skip a hidden plot; showing it would run a forced update in
    # showEvent, which would do the pending fetch this test is about.
    monkeypatch.setattr(plotter, "isVisible", lambda: True)
    for _ in range(3):
        plotter.apply_updates(force=True)

    clock = plotter.gui_context.registry.playback_clock
    clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
    plotter.apply_updates(force=True)
    if browsing:
        plotter.backend._on_main_plot_range_changed()
        assert plotter.follow_playback is False
    assert clock.is_playing is False

    module = _push_second_module(plotter, clock.bounds_min_ns)
    plotter.dropEvent(_FakeDrop(module.name_with_device()))
    assert module in plotter.modules

    for _ in range(2):
        plotter._last_update_ns = 0  # let each tick past the throttle gate, clock untouched
        plotter.apply_updates(force=False)
        _fill(plotter)

    series = [s for s in plotter.series_list if s.module == module]
    assert series
    _, y = series[0].drawn.curve.getData()
    assert y is not None and len(y) > 0


class TestWindowsThroughTheWorker:
    """Views finer than the store's history (phase 4): the plot asks the store's worker for the
    raw rows and draws them when they arrive, never fetching on the UI thread."""

    def _old_view(self, plotter, first_s, span_s):
        clock = plotter.gui_context.registry.playback_clock
        base_s = clock.bounds_min_ns / 1e9
        plotter.series_list[0].drawn.plot_item.setXRange(base_s + first_s, base_s + first_s + span_s, padding=0)
        return base_s + first_s, base_s + first_s + span_s

    def test_live_zoom_into_time_older_than_the_ring_draws_its_raw_rows(self, small_ring_plotter, monkeypatch):
        plotter = small_ring_plotter
        fetches = _counting_window_fetches(monkeypatch)
        plotter.set_autoscroll(False)
        lo_s, hi_s = self._old_view(plotter, 0.35, 0.5)
        plotter._update_plots()

        series = plotter.series_list[0]
        window = plotter.windows[plotter.module]
        assert window.pending
        assert fetches == []  # the UI thread only asks
        # Meanwhile the pyramid stands in, and the view is shaded as loading
        assert series._drawn_kind == SOURCE_PYRAMID
        loading = _visible_shading(plotter, series.drawn.plot_item, loading=True)
        assert any(lo <= lo_s + 1e-6 and hi >= hi_s - 1e-6 for lo, hi in loading)

        _serve(plotter)
        assert len(fetches) == 1
        plotter._last_update_ns = plotter.gui_context.registry.now_ns()  # the redraw gate is shut
        plotter.apply_updates()
        assert series._drawn_kind == SOURCE_WINDOW
        _, y = series.drawn.curve.getData()
        assert {4.0, 5.0, 6.0, 7.0, 8.0} <= set(y.tolist())
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True) == []

        # Panning within the fetched rows asks for nothing more
        requests = window.request_id
        self._old_view(plotter, 0.45, 0.5)
        plotter._update_plots()
        assert window.request_id == requests
        assert series._drawn_kind == SOURCE_WINDOW

        # Past them, it asks again; the latest view counts
        self._old_view(plotter, 1.0, 0.3)
        plotter._update_plots()
        self._old_view(plotter, 0.0, 0.3)
        plotter._update_plots()
        assert window.request_id == requests + 2
        _serve(plotter)
        assert len(fetches) == 2
        plotter.apply_updates()
        _, y = series.drawn.curve.getData()
        assert {0.0, 1.0, 2.0} <= set(y.tolist())

    def test_a_view_within_the_ring_draws_from_it_without_a_window(self, small_ring_plotter):
        plotter = small_ring_plotter
        plotter.set_autoscroll(False)
        self._old_view(plotter, 1.55, 0.3)
        plotter._update_plots()
        assert plotter.series_list[0]._drawn_kind == SOURCE_RING
        assert plotter.windows == {}

    def test_replay_follow_asks_the_worker_and_draws_each_answer(self, small_ring_plotter, monkeypatch):
        plotter = small_ring_plotter
        fetches = _counting_window_fetches(monkeypatch)
        _zoom_in(plotter)
        clock = plotter.gui_context.registry.playback_clock
        start_ns = clock.bounds_min_ns + 500_000_000
        clock.enter_replay(start_ns)
        plotter.apply_updates(force=True)
        assert fetches == []
        _serve(plotter)
        plotter.apply_updates()
        series = plotter.series_list[0]
        assert series._drawn_kind == SOURCE_WINDOW

        # Scrubbing on: the view follows the playhead, a new window is asked for only once the
        # view nears the end of the last one, and the UI thread fetches nothing itself
        requests = []
        for step in range(1, 9):
            clock.seek(start_ns + step * 100_000_000)
            before = len(fetches)
            plotter._last_update_ns = 0
            plotter.apply_updates()
            assert len(fetches) == before
            requests.append(plotter.windows[plotter.module].request_id)
            _serve(plotter)
            plotter.apply_updates()
            lo_s, hi_s = plotter._current_view_range_s()
            assert lo_s <= clock.current_ts_ns / 1e9 <= hi_s
            assert series._drawn_kind == SOURCE_WINDOW
            x, _ = series.drawn.curve.getData()
            assert x[0] <= lo_s + 1e-6 and x[-1] >= hi_s - 1e-6
        # 0.8 s of scrubbing with a 0.5 s view and 0.5 s margins: a couple of requests, not one
        # per step
        assert 1 <= requests[-1] - requests[0] <= 4
        assert plotter.follow_playback is True

    def test_browsing_in_replay_holds_the_view_while_the_playhead_moves(self, small_ring_plotter, monkeypatch):
        plotter = small_ring_plotter
        _zoom_in(plotter)
        clock = plotter.gui_context.registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 1_200_000_000)
        plotter.apply_updates(force=True)
        _serve(plotter)

        view = self._old_view(plotter, 0.2, 0.4)
        plotter.backend._on_main_plot_range_changed()
        assert plotter.follow_playback is False
        _serve(plotter)
        plotter.apply_updates()
        series = plotter.series_list[0]
        assert series._drawn_kind == SOURCE_WINDOW
        _, y = series.drawn.curve.getData()
        assert {3.0, 4.0, 5.0} <= set(y.tolist())

        clock.seek(clock.bounds_min_ns + 1_500_000_000)
        plotter._last_update_ns = 0
        plotter.apply_updates()
        assert plotter._current_view_range_s() == pytest.approx(view)

        # The Follow button takes it back to the playhead, which needs another window
        plotter._on_autoscroll_toggled(True)
        plotter.apply_updates(force=True)
        lo_s, hi_s = plotter._current_view_range_s()
        assert lo_s <= clock.current_ts_ns / 1e9 <= hi_s

    def test_the_replay_overview_draws_the_whole_history_from_the_pyramid(self, small_ring_plotter):
        plotter = small_ring_plotter
        _zoom_in(plotter)
        clock = plotter.gui_context.registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 500_000_000)
        plotter.apply_updates(force=True)

        x, y = plotter.series_list[0].drawn.overview_curve.getData()
        assert x[0] * 1e9 == pytest.approx(clock.bounds_min_ns, abs=2_000)
        assert sorted(set(y.tolist())) == [float(i) for i in range(20)]

    def test_a_session_rotation_drops_the_windows_and_asks_again_from_the_new_session(
        self, small_ring_plotter, monkeypatch
    ):
        plotter = small_ring_plotter
        _zoom_in(plotter)
        registry = plotter.gui_context.registry
        clock = registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 500_000_000)
        plotter.apply_updates(force=True)
        old = plotter.windows[plotter.module]
        assert old.pending

        generation = [plotter._session_generation + 1]
        monkeypatch.setattr(plotter_module, "session_generation_of", lambda _registry: generation[0])
        plotter.apply_updates()
        assert old.closed
        assert plotter.module not in plotter.windows or plotter.windows[plotter.module] is not old

    def test_a_zoomed_out_view_too_far_back_for_the_pyramid_draws_raw_rows(self, qtbot, registry, monkeypatch):
        """Each pyramid level is exact only for its newest buckets: a view far enough back would
        be drawn from buckets many times wider than its pixels. When the module is slow enough
        for the view's rows to fit a window, they come from one instead."""
        store = registry.telemetry_history
        store.max_points = 100
        store.pyramid_buckets = 64  # level 1 reaches back ~0.27 s
        store.backfill_budget_s = 60.0
        module = registry.id_registry.get_device("plottertest").get_module("floats")
        base_ns = registry.now_ns() - 3_000_000_000
        _push(registry, module, base_ns, 3000, 1_000_000)
        registry.playback_clock.tick(registry.now_ns())
        plotter = TelemetryPlotter(make_real_gui_context(registry))
        qtbot.addWidget(plotter)
        plotter.modules = [module]
        plotter.resize(800, 600)
        monkeypatch.setattr(plotter, "_is_shown", lambda: True)
        _fill(plotter)
        _fill(plotter)
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)

        series = plotter.series_list[0]
        lo_s, hi_s = (base_ns + 500_000_000) / 1e9, (base_ns + 1_500_000_000) / 1e9
        series.drawn.plot_item.setXRange(lo_s, hi_s, padding=0)
        num_px = plotter._get_target_resolution(series.drawn.plot_item)
        assert 1e9 / num_px >= plotter_module.PYRAMID_MIN_NS_PER_PIXEL  # zoomed out past raw
        plotter._update_plots()
        assert series._drawn_kind == SOURCE_PYRAMID
        assert plotter.windows[module].pending
        _serve(plotter)
        plotter.apply_updates()
        assert series._drawn_kind == SOURCE_WINDOW
        _, y = series.drawn.curve.getData()
        assert min(y) <= 500.0 and max(y) >= 1500.0


def _counting_fold_fetches(monkeypatch):
    """The thread of each of the store's fold fetches."""
    threads = []
    real = history_module.fetch_telemetry_before

    @contextlib.contextmanager
    def fetch(*args, **kwargs):
        if args[7] == history_module.FOLD_FETCH_ROWS:
            threads.append(threading.get_ident())
        with real(*args, **kwargs) as result:
            yield result

    monkeypatch.setattr(history_module, "fetch_telemetry_before", fetch)
    return threads


class _FoldRows:
    """A module of rows 1 ms apart, row i valued (i * 7919) % 1000, the newest at about now, and
    a window bound of 20 rows a side, so a coarse view the shared pyramid doesn't resolve folds."""

    SPACING_NS = 1_000_000
    PYRAMID_BUCKETS = 64
    ROWS = 3000

    def _push_rows(self, registry, module, first, count):
        device = registry.id_registry.get_device("plottertest")
        src = registry.system_ctx.array_pool.create(
            PooledLogBatch, count, count * 8, has_levels=True, has_modules=True, has_devices=True
        )
        with src:
            for i in range(first, first + count):
                ts = self.base_ns + i * self.SPACING_NS
                src.insert_any(ts, ts, f"{(i * 7919) % 1000}".encode(), level=0, module=module.id, device=device.id)
            registry.central.log_pool.batch_append(src)
        self.rows = max(self.rows, first + count)

    @pytest.fixture
    def fold_plotter(self, qapp, qtbot, registry, monkeypatch):
        """ROWS rows; at 3000 and 64 buckets the pyramid's level 1 reaches back ~0.27 s, so a
        view of 0.1 s or more a second back neither resolves nor fits a window."""
        monkeypatch.setattr(plotter_module, "WINDOW_ROWS_PER_SIDE", 20)
        store = registry.telemetry_history
        store.max_points = 100
        store.pyramid_buckets = self.PYRAMID_BUCKETS
        store.backfill_budget_s = 60.0
        module = registry.id_registry.get_device("plottertest").get_module("floats")
        self.base_ns = registry.now_ns() - self.ROWS * self.SPACING_NS
        self.rows = 0
        self._push_rows(registry, module, 0, self.ROWS)
        registry.playback_clock.tick(registry.now_ns())
        plotter = TelemetryPlotter(make_real_gui_context(registry))
        qtbot.addWidget(plotter)
        plotter.modules = [module]
        plotter.resize(800, 600)
        plotter.module = module
        monkeypatch.setattr(plotter, "_is_shown", lambda: True)
        _fill(plotter)
        _fill(plotter)
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)
        return plotter

    def _view(self, plotter, first_s, span_s):
        series = plotter.series_list[0]
        series.drawn.plot_item.setXRange(self.base_ns / 1e9 + first_s, self.base_ns / 1e9 + first_s + span_s, padding=0)
        (t_min, t_max), _ = series.drawn.plot_item.viewRange()
        return int(round(t_min * 1e9)), int(round(t_max * 1e9))

    def _reference(self, plotter, t_min_ns, t_max_ns):
        """nb_pyramid_render of every row folded in order, at the plot's pixels."""
        import numpy as np

        from blinkview.ops.telemetry_pyramid import allocate_pyramid, nb_pyramid_fold, nb_pyramid_render

        k = np.arange(self.rows, dtype=np.int64)
        pyramid = allocate_pyramid(1, 8, 8192)
        nb_pyramid_fold(pyramid, self.base_ns + k * self.SPACING_NS, ((k * 7919) % 1000).astype(float)[:, None])
        out_x, out_y = np.zeros(20_000), np.zeros(20_000)
        num_px = plotter._get_target_resolution(plotter.series_list[0].drawn.plot_item)
        n, _, _ = nb_pyramid_render(pyramid, 0, out_x, out_y, t_min_ns, t_max_ns, num_px, 0, False)
        return out_x[:n], out_y[:n]


class TestFoldWindowsThroughTheWorker(_FoldRows):
    """Coarse views older than the shared pyramid resolves, with more rows than a window holds
    (phase 5): the plot asks the store's worker to fold the view's range into buckets of its own
    resolution and draws them as far as they are folded."""

    def test_an_old_coarse_view_is_drawn_from_its_folded_range(self, fold_plotter, monkeypatch):
        import numpy as np

        plotter = fold_plotter
        threads = _counting_fold_fetches(monkeypatch)
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 0.5, 1.0)
        num_px = plotter._get_target_resolution(series.drawn.plot_item)
        assert 1e9 / num_px >= plotter_module.PYRAMID_MIN_NS_PER_PIXEL  # coarse
        plotter._update_plots()

        fold = plotter.fold_windows[plotter.module]
        assert plotter.windows == {}  # too many rows for one: no raw request at all
        assert fold.pending and threads == []  # the UI thread only asks
        assert series._drawn_kind == SOURCE_PYRAMID
        blocky_points = series.drawn.curve.getData()[0].size
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True)

        _serve(plotter)
        assert threads and not fold.folding
        plotter._last_update_ns = plotter.gui_context.registry.now_ns()  # the redraw gate is shut
        plotter.apply_updates()
        assert series._drawn_kind == SOURCE_FOLD
        x, y = series.drawn.curve.getData()
        ref_x, ref_y = self._reference(plotter, t_min_ns, t_max_ns)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6
        assert x.size > 2 * blocky_points
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True) == []

    def test_a_fold_is_drawn_as_it_goes_with_the_pyramid_standing_in_for_the_rest(self, fold_plotter, monkeypatch):
        import numpy as np

        plotter = fold_plotter
        monkeypatch.setattr(history_module, "FOLD_FETCH_ROWS", 200)
        store = plotter.gui_context.registry.telemetry_history
        store.fold_max_fetches = 1
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 0.5, 1.0)
        plotter._update_plots()
        _serve(plotter)
        plotter.apply_updates()

        fold = plotter.fold_windows[plotter.module]
        assert fold.folding
        assert series._drawn_kind == SOURCE_FOLD
        x, _ = series.drawn.curve.getData()
        # The newest 0.2 s of the view folded; the rest drawn from the pyramid, shaded as loading
        assert x[0] * 1e9 <= t_min_ns + 50_000_000 and x[-1] * 1e9 >= t_max_ns - 50_000_000
        assert np.all(np.diff(x) >= 0)
        loading = _visible_shading(plotter, series.drawn.plot_item, loading=True)
        assert len(loading) == 1
        assert loading[0][0] == pytest.approx(t_min_ns / 1e9) and loading[0][1] * 1e9 < t_max_ns - 150_000_000

        store.fold_max_fetches = None
        _serve(plotter)
        plotter.apply_updates()
        x, y = series.drawn.curve.getData()
        ref_x, ref_y = self._reference(plotter, t_min_ns, t_max_ns)
        assert np.array_equal(y, ref_y)
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True) == []

    def test_panning_or_zooming_out_inside_the_fold_asks_for_nothing_and_zooming_in_asks_again(self, fold_plotter):
        plotter = fold_plotter
        series = plotter.series_list[0]
        self._view(plotter, 0.5, 1.0)
        plotter._update_plots()
        _serve(plotter)
        plotter.apply_updates()
        fold = plotter.fold_windows[plotter.module]
        requests = fold.request_id
        level = fold.level

        self._view(plotter, 0.7, 1.0)
        plotter._update_plots()
        self._view(plotter, 0.25, 1.5)
        plotter._update_plots()
        assert fold.request_id == requests
        assert series._drawn_kind == SOURCE_FOLD

        self._view(plotter, 1.0, 0.1)  # finer buckets now: another fold, at a finer level
        plotter._update_plots()
        assert fold.request_id == requests + 1
        assert fold.requested[2] < level

    def test_a_fine_view_with_more_rows_than_a_window_folds_finer_than_the_pyramid(self, fold_plotter, monkeypatch):
        plotter = fold_plotter
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 1.0, 0.1)
        num_px = plotter._get_target_resolution(series.drawn.plot_item)
        assert 0.1e9 / num_px < plotter_module.PYRAMID_MIN_NS_PER_PIXEL / 2  # finer than level 0
        plotter._update_plots()
        _serve(plotter)
        plotter.apply_updates()
        fold = plotter.fold_windows[plotter.module]
        assert fold.level < 0
        assert series._drawn_kind == SOURCE_FOLD
        _, y = series.drawn.curve.getData()
        values = {float((i * 7919) % 1000) for i in range(1000, 1101)}
        assert set(y.tolist()) <= values | {float((i * 7919) % 1000) for i in (999, 1101)}
        assert min(y) == min(values) and max(y) == max(values)

    def test_a_session_rotation_or_closing_the_plot_gives_the_fold_window_back(self, fold_plotter, monkeypatch):
        plotter = fold_plotter
        store = plotter.gui_context.registry.telemetry_history
        self._view(plotter, 0.5, 1.0)
        plotter._update_plots()
        old = plotter.fold_windows[plotter.module]
        generation = [plotter._session_generation + 1]
        monkeypatch.setattr(plotter_module, "session_generation_of", lambda _registry: generation[0])
        plotter.apply_updates()
        assert old.closed and old not in store._fold_windows_snapshot

        plotter._update_plots()
        plotter.close()
        assert store._fold_windows_snapshot == ()


class TestOwnLevelThroughTheWorker(_FoldRows):
    """The shared pyramid draws a view only at its own render level: a coarse view older than
    that level reaches is folded even where the next level used to draw it (at up to 8 px a
    bucket), while views at the live end stay on the pyramid with no worker trip."""

    # 6 s of rows: level 0 is exact for the newest ~2.1 s, level 1 (the coarsest) holds it all
    PYRAMID_BUCKETS = 2048
    ROWS = 6000

    def _edge_ns(self, plotter, t_min_ns, t_max_ns):
        """Where the view's own level starts in the plot's history, checking that the view is
        coarse and that its level isn't the coarsest held (which holds everything)."""
        history = plotter.histories[plotter.module]
        num_px = plotter._get_target_resolution(plotter.series_list[0].drawn.plot_item)
        assert t_max_ns - t_min_ns >= plotter_module.PYRAMID_MIN_NS_PER_PIXEL * num_px
        with history.lock:
            level = pyramid_render_level(t_max_ns - t_min_ns, num_px)
            assert level < history.pyramid.n_levels - 1
            return pyramid_exact_from_ns(history.pyramid, level)

    def _redraw_served(self, plotter):
        _serve(plotter)
        plotter._last_update_ns = 0
        plotter.apply_updates()

    def _push_until_now(self, plotter):
        registry = plotter.gui_context.registry
        due = (registry.now_ns() - self.base_ns) // self.SPACING_NS
        if due > self.rows:
            self._push_rows(registry, plotter.module, self.rows, due - self.rows)
        _fill(plotter)

    def test_a_view_older_than_its_levels_reach_is_folded_where_the_next_level_held_it(self, fold_plotter):
        import numpy as np

        plotter = fold_plotter
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 1.0, 1.0)
        assert t_max_ns < self._edge_ns(plotter, t_min_ns, t_max_ns)
        # The overview spans the whole history, which the pyramid always draws: never a fold
        plotter._update_overview()
        assert plotter.fold_windows == {}
        plotter._update_plots()
        assert series._drawn_kind == SOURCE_PYRAMID
        assert plotter.windows == {}
        assert plotter.fold_windows[plotter.module].pending
        loading = _visible_shading(plotter, series.drawn.plot_item, loading=True)
        assert any(lo <= t_min_ns / 1e9 + 1e-6 and hi >= t_max_ns / 1e9 - 1e-6 for lo, hi in loading)

        self._redraw_served(plotter)
        assert series._drawn_kind == SOURCE_FOLD
        x, y = series.drawn.curve.getData()
        ref_x, ref_y = self._reference(plotter, t_min_ns, t_max_ns)
        assert np.array_equal(y, ref_y) and np.abs(x - ref_x).max() < 1e-6
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True) == []

    def test_a_view_across_the_levels_edge_waits_only_for_its_older_part_and_keeps_its_fold_as_rows_arrive(
        self, fold_plotter
    ):
        import numpy as np

        plotter = fold_plotter
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 3.3, 1.0)
        edge = self._edge_ns(plotter, t_min_ns, t_max_ns)
        assert t_min_ns < edge < t_max_ns
        plotter._update_plots()
        fold = plotter.fold_windows[plotter.module]
        # The newer part is drawn at its own level already: not shaded as loading
        loading = _visible_shading(plotter, series.drawn.plot_item, loading=True)
        assert loading and max(hi for _, hi in loading) * 1e9 <= edge + 1_000
        # Never past the bucket of the newest row, whose rows are still arriving
        assert fold.requested[1] < self.base_ns + self.rows * self.SPACING_NS

        self._redraw_served(plotter)
        assert series._drawn_kind == SOURCE_FOLD
        requests = fold.request_id
        # The level's edge moves past the whole view: the fold still covers it, nothing refolds
        for _ in range(10):
            self._push_rows(plotter.gui_context.registry, plotter.module, self.rows, 150)
            self._redraw_served(plotter)
            assert series._drawn_kind == SOURCE_FOLD
            assert fold.request_id == requests
            _, y = series.drawn.curve.getData()
            assert np.array_equal(y, self._reference(plotter, t_min_ns, t_max_ns)[1])
        assert self._edge_ns(plotter, t_min_ns, t_max_ns) > t_max_ns
        assert _visible_shading(plotter, series.drawn.plot_item, loading=True) == []

    def test_a_still_view_at_the_edge_flips_to_a_fold_once_as_rows_arrive(self, fold_plotter):
        import numpy as np

        plotter = fold_plotter
        series = plotter.series_list[0]
        t_min_ns, t_max_ns = self._view(plotter, 3.9, 1.0)
        edge = self._edge_ns(plotter, t_min_ns, t_max_ns)
        t_min_ns, t_max_ns = self._view(plotter, (edge - self.base_ns) / 1e9 + 0.005, 1.0)
        assert t_min_ns >= self._edge_ns(plotter, t_min_ns, t_max_ns)
        kinds = []
        for _ in range(20):
            self._redraw_served(plotter)
            kinds.append(series._drawn_kind)
            self._push_rows(plotter.gui_context.registry, plotter.module, self.rows, 2)
        assert kinds[0] == SOURCE_PYRAMID and kinds[-1] == SOURCE_FOLD
        assert sum(a != b for a, b in zip(kinds, kinds[1:])) == 1
        assert plotter.fold_windows[plotter.module].request_id == 1
        self._redraw_served(plotter)
        _, y = series.drawn.curve.getData()
        assert np.array_equal(y, self._reference(plotter, t_min_ns, t_max_ns)[1])

    def test_a_fine_view_at_the_live_end_draws_the_rows_that_arrive_after_its_fold(self, fold_plotter):
        """Too old for the ring (100 rows) and too many rows for a window: folded. The fold stops
        at the newest row's bucket, so the rows that arrive later are folded at the next redraw
        instead of being missing from it."""
        plotter = fold_plotter
        series = plotter.series_list[0]
        newest_s = (self.base_ns + (self.rows - 1) * self.SPACING_NS) / 1e9
        series.drawn.plot_item.setXRange(newest_s - 0.4, newest_s + 0.1, padding=0)
        plotter._update_plots()
        self._redraw_served(plotter)
        assert series._drawn_kind == SOURCE_FOLD
        fold = plotter.fold_windows[plotter.module]
        assert fold.requested[1] < newest_s * 1e9

        self._push_rows(plotter.gui_context.registry, plotter.module, self.rows, 50)
        _fill(plotter)
        plotter._update_plots()
        self._redraw_served(plotter)
        x, y = series.drawn.curve.getData()
        newest_ns = self.base_ns + (self.rows - 1) * self.SPACING_NS
        assert x[-1] * 1e9 >= newest_ns - 2 * self.SPACING_NS
        assert {float((i * 7919) % 1000) for i in range(self.rows - 50, self.rows - 2)} <= set(y.tolist())

    def test_live_and_recent_views_stay_on_the_pyramid_with_no_worker_trip(self, fold_plotter):
        plotter = fold_plotter
        series = plotter.series_list[0]
        plotter.view_duration = 0.8
        plotter.set_follow_mode("scroll")
        plotter.set_autoscroll(True)
        for _ in range(10):
            self._push_until_now(plotter)
            plotter.apply_updates(force=True)
            (t_min, t_max), _ = series.drawn.plot_item.viewRange()
            self._edge_ns(plotter, int(t_min * 1e9), int(t_max * 1e9))
            assert series._drawn_kind == SOURCE_PYRAMID

        # Paused a little back, within the level's reach
        plotter.set_autoscroll(False)
        newest_s = (self.base_ns + self.rows * self.SPACING_NS) / 1e9
        series.drawn.plot_item.setXRange(newest_s - 2.0, newest_s - 1.0, padding=0)
        plotter._update_plots()
        assert series._drawn_kind == SOURCE_PYRAMID
        assert plotter.fold_windows == {} and plotter.windows == {}
        assert plotter.gui_context.registry.telemetry_history._fold_windows_snapshot == ()

    def test_replay_folds_an_old_paused_view_once_and_none_near_the_live_end(self, fold_plotter):
        plotter = fold_plotter
        series = plotter.series_list[0]
        registry = plotter.gui_context.registry
        clock = registry.playback_clock
        registry.playback_clock.tick(registry.now_ns())
        plotter.view_duration = 1.0
        newest_ns = self.base_ns + (self.rows - 1) * self.SPACING_NS
        clock.enter_replay(newest_ns - 600_000_000)
        plotter.apply_updates(force=True)
        assert series._drawn_kind == SOURCE_PYRAMID
        assert plotter.fold_windows == {}

        clock.seek(self.base_ns + 1_500_000_000)
        plotter.apply_updates(force=True)
        fold = plotter.fold_windows[plotter.module]
        for _ in range(5):
            self._redraw_served(plotter)
            assert series._drawn_kind == SOURCE_FOLD
        assert fold.request_id == 1


class TestNoDataShadingInReplay:
    def test_a_module_that_sent_nothing_is_shaded_whole(self, qtbot, registry, plotter):
        idle = registry.id_registry.get_device("plottertest").get_module("idle")
        state = {
            "modules": [plotter.module.name_with_device(), idle.name_with_device()],
            "is_split": True,
            "series": [
                {"module": plotter.module.name_with_device(), "index": 0},
                {"module": idle.name_with_device(), "index": 0},
            ],
        }
        w = TelemetryPlotter(make_real_gui_context(registry), state=state)
        qtbot.addWidget(w)
        w.resize(800, 600)
        w.set_split_mode(True)
        _fill(w)
        clock = registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
        w.apply_updates(force=True)

        sensor_plot, idle_plot = (s.drawn.plot_item for s in w.series_list)
        (view_lo, view_hi), _ = idle_plot.viewRange()
        assert _visible_shading(w, idle_plot, loading=True) == []
        [(lo, hi)] = _visible_shading(w, idle_plot)
        assert lo <= view_lo and hi >= view_hi
        x, _ = w.series_list[0].drawn.curve.getData()
        assert x is not None and len(x) > 0
        assert all(hi <= x[0] + 1e-6 for _, hi in _visible_shading(w, sensor_plot))

    def test_a_clear_does_not_shade_the_rows_replay_shows(self, plotter):
        plotter.apply_updates(force=True)
        plotter.clear()
        history = plotter.histories[plotter.module]
        with history.lock:
            covered_s = history.covered_from_ns() / 1e9

        clock = plotter.gui_context.registry.playback_clock
        clock.enter_replay(clock.bounds_min_ns + 1_000_000_000)
        plotter.apply_updates(force=True)

        plot_item = plotter.series_list[0].drawn.plot_item
        [(_, hi)] = _visible_shading(plotter, plot_item)
        assert hi == pytest.approx(covered_s, abs=1e-6)
