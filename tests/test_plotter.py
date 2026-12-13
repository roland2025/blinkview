# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import time

import numpy as np
import pytest
import shiboken6
from qtpy.QtCore import Qt, QTimer

from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.ui.widgets import plot_renderer, pyqtgraph_renderer
from blinkview.ui.widgets import plotter as plotter_module
from blinkview.ui.widgets.plotter import SeriesContainer, TelemetryPlotter
from tests.fakes.real_registry import make_real_gui_context, make_real_registry


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "plotter_test")
    yield reg
    reg.stop()


def _push_samples(registry, module, device, count=20, spacing_ns=100_000_000):
    base = registry.now_ns()
    array_pool = registry.system_ctx.array_pool
    log_pool = registry.central.log_pool
    src = array_pool.create(PooledLogBatch, count, 4096, has_levels=True, has_modules=True, has_devices=True)
    with src:
        for i in range(count):
            ts = base + i * spacing_ns
            src.insert_any(ts, ts, f"{float(i)}".encode("ascii"), level=0, module=module.id, device=device.id)
        log_pool.batch_append(src)


def _fill(plotter):
    """The plot takes hold of its modules, then one pass of the history store's worker reads
    them (the registry isn't started here, so its periodic worker doesn't run)."""
    plotter._sync_histories()
    plotter.gui_context.registry.telemetry_history.poll()


@pytest.fixture
def plotter(qapp, qtbot, registry):
    gui_context = make_real_gui_context(registry)
    device = registry.id_registry.get_device("plottertest")
    module = device.get_module("floats")
    _push_samples(registry, module, device)

    w = TelemetryPlotter(gui_context)
    qtbot.addWidget(w)
    w.modules = [module]
    w.resize(800, 600)
    w.module = module
    w.device = device
    _fill(w)
    yield w


class TestGetColor:
    def test_returns_distinct_colors_for_different_indices(self, qapp, qtbot, registry):
        gui_context = make_real_gui_context(registry)
        w = TelemetryPlotter(gui_context)
        qtbot.addWidget(w)

        assert w.get_color(0).name() != w.get_color(1).name()


class TestFrequencyParsing:
    def test_on_freq_changed_parses_hz_into_nanosecond_interval(self, plotter):
        plotter._on_freq_changed("30 Hz")
        assert plotter._update_interval_ns == 1_000_000_000 // 30

    def test_on_freq_changed_ignores_unparseable_text(self, plotter):
        before = plotter._update_interval_ns
        plotter._on_freq_changed("garbage")
        assert plotter._update_interval_ns == before


class TestParseDuration:
    @pytest.mark.parametrize(
        "text,expected",
        [
            ("10s", 10.0),
            ("5", 5.0),
            ("2m", 120.0),
            ("1h", 3600.0),
            ("0.5s", 0.5),
        ],
    )
    def test_parses_valid_durations(self, plotter, text, expected):
        assert plotter._parse_duration(text) == expected

    def test_invalid_text_returns_none(self, plotter):
        assert plotter._parse_duration("not-a-duration") is None


class TestGetStateAndRestore:
    def test_round_trips_basic_fields(self, qapp, qtbot, registry):
        gui_context = make_real_gui_context(registry)
        device = registry.id_registry.get_device("restore_test")
        module = device.get_module("floats")
        _push_samples(registry, module, device)

        w = TelemetryPlotter(gui_context)
        qtbot.addWidget(w)
        w.modules = [module]
        w.is_split = True
        w.show_overview = False

        state = w.get_state()
        assert state["is_split"] is True
        assert state["show_overview"] is False
        assert state["modules"] == [module.name_with_device()]

        w2 = TelemetryPlotter(gui_context, state=state)
        qtbot.addWidget(w2)

        assert w2.is_split is True
        assert w2.show_overview is False
        assert w2.modules == [module]

    def test_restore_rebuilds_series_list_from_state(self, qapp, qtbot, registry):
        gui_context = make_real_gui_context(registry)
        device = registry.id_registry.get_device("restore_series_test")
        module = device.get_module("floats")

        state = {
            "tab_name": "MyPlot",
            "is_split": False,
            "modules": [module.name_with_device()],
            "series": [
                {"module": module.name_with_device(), "index": 0, "name": "custom", "visible": True},
            ],
        }

        w = TelemetryPlotter(gui_context, state=state)
        qtbot.addWidget(w)

        assert w.tab_name == "MyPlot"
        assert len(w.series_list) == 1
        assert w.series_list[0].name == "custom"
        assert w.series_list[0].module == module


class TestSplitMode:
    def test_switching_to_split_creates_one_plot_per_series(self, plotter):
        plotter.apply_updates(force=True)  # discover module -> populate series_list
        plotter.set_split_mode(True)

        assert plotter.is_split is True
        for s in plotter.series_list:
            assert s.drawn.plot_item is not None

    def test_switching_back_to_shared_reuses_a_single_plot(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_split_mode(True)
        plotter.set_split_mode(False)

        assert plotter.is_split is False
        plot_items = {s.drawn.plot_item for s in plotter.series_list}
        assert len(plot_items) == 1

    def test_has_name_collisions_true_when_names_repeat(self, plotter):
        plotter.series_list = [
            SeriesContainer(module=plotter.module, index=0, name="dup", color="#fff"),
            SeriesContainer(module=plotter.module, index=1, name="dup", color="#000"),
        ]
        assert plotter.has_name_collisions() is True

    def test_has_name_collisions_false_when_names_unique(self, plotter):
        plotter.series_list = [
            SeriesContainer(module=plotter.module, index=0, name="a", color="#fff"),
            SeriesContainer(module=plotter.module, index=1, name="b", color="#000"),
        ]
        assert plotter.has_name_collisions() is False


class TestOnePaintPerTick:
    """pyqtgraph's ViewBox applies a range change to its transform only in prepareForPaint(), and
    that change scheduled a second paint; setUpdatesEnabled(True) added a full-view one. At 60 Hz
    the view repainted 124 times a second (wiki:plans/implot-plotter.md)."""

    @pytest.fixture
    def shown(self, qtbot, plotter):
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter.apply_updates(force=True)
        qtbot.wait(50)
        return plotter

    def _view_boxes(self, plotter):
        items = {s.drawn.plot_item for s in plotter.series_list if s.drawn is not None}
        if plotter.backend.overview_plot() is not None:
            items.add(plotter.backend.overview_plot())
        assert items
        return [item.getViewBox() for item in items]

    def test_a_tick_leaves_no_transform_for_the_paint_to_apply(self, qtbot, shown):
        qtbot.wait(20)  # now moved: the auto-scrolled range changes
        shown.apply_updates(force=True)

        # Not _autoRangeNeedsUpdate: updateMatrix() itself re-queues an auto-range, which the paint
        # then finds unchanged; only a pending transform makes the paint schedule another one.
        assert not any(vb._matrixNeedsUpdate for vb in self._view_boxes(shown))
        assert shown.backend.graph_view.updatesEnabled()

    def test_a_scrolling_tick_paints_the_view_once(self, qtbot, shown):
        from qtpy.QtCore import QEvent, QObject

        paints = []

        class Counter(QObject):
            def eventFilter(self, obj, event):
                if event.type() == QEvent.Type.Paint:
                    paints.append(event.region().boundingRect())
                return False

        counter = Counter()
        shown.backend.graph_view.viewport().installEventFilter(counter)
        qtbot.wait(20)
        shown.apply_updates(force=True)
        qtbot.wait(100)

        assert len(paints) == 1, paints


class TestOwnTick:
    """The plot ticks itself just after each multiple of its interval: the GUI heartbeat's 16 ms
    ticks fell unevenly on a 33 ms one, and every ~11th frame at 30 Hz came 48 ms late."""

    @pytest.fixture
    def shown(self, qtbot, plotter):
        plotter.show()
        qtbot.waitExposed(plotter)
        return plotter

    def test_the_tick_lands_just_after_the_next_multiple(self, shown, registry, monkeypatch):
        shown._on_freq_changed("30 Hz")
        interval_ns = 1_000_000_000 // 30
        now_ns = 1_000 * interval_ns + 5_000_000  # 5 ms past a multiple
        monkeypatch.setattr(registry, "now_ns", lambda: now_ns)

        before_ns = time.perf_counter_ns()
        shown._schedule_tick()
        after_ns = time.perf_counter_ns()

        due_ns = plotter_module.plot_ticker().due_ns(shown)
        wait_ns = interval_ns - 5_000_000 + plotter_module.TICK_LAG_NS
        assert before_ns + wait_ns <= due_ns <= after_ns + wait_ns

    def test_a_tick_redraws_and_arms_the_next(self, shown):
        shown._on_freq_changed("30 Hz")
        ticks = []
        shown.apply_updates = lambda force=False: ticks.append(force)
        plotter_module.plot_ticker().cancel(shown)

        shown._on_tick()

        assert ticks == [False]
        assert plotter_module.plot_ticker().due_ns(shown) is not None

    def test_frames_come_evenly_at_30_hz(self, qtbot, shown, registry):
        shown._on_freq_changed("30 Hz")
        shown.set_follow_mode("scroll")
        shown._update_plots = lambda *a, **k: None  # timing only
        passes = []
        original = shown._apply_view_transforms  # once on every pass through the gate
        shown._apply_view_transforms = lambda: (passes.append(registry.now_ns()), original())

        qtbot.wait(1000)

        gaps_ms = np.diff(passes) / 1e6
        assert len(gaps_ms) >= 25, gaps_ms
        assert gaps_ms.max() < 40, gaps_ms  # a missed multiple is 66 ms, a heartbeat slip 48 ms

    def test_hiding_stops_the_tick(self, shown):
        shown._schedule_tick()
        shown.hide()
        assert plotter_module.plot_ticker().due_ns(shown) is None

    def test_plots_share_one_timer(self, qtbot, registry, shown):
        # A timer each used up Windows' few precise (multimedia) timers
        other = TelemetryPlotter(make_real_gui_context(registry))
        qtbot.addWidget(other)
        other.show()
        qtbot.waitExposed(other)
        ticker = plotter_module.plot_ticker()
        assert ticker.due_ns(shown) is not None and ticker.due_ns(other) is not None
        timers = [t for t in ticker.findChildren(QTimer)]
        assert len(timers) == 1 and timers[0].isActive()

    def test_a_deleted_plot_leaves_the_ticker(self, qtbot, registry):
        other = TelemetryPlotter(make_real_gui_context(registry))
        other.show()
        qtbot.waitExposed(other)
        ticker = plotter_module.plot_ticker()
        assert ticker.due_ns(other) is not None
        key = id(other)
        shiboken6.delete(other)
        assert key not in ticker._due and key not in ticker._watched


class TestOverviewXRange:
    """The overview keeps its x range until its content reaches an edge: each move rebuilt its
    date axis labels, ~1 ms a redraw (_fit_overview_x)."""

    @pytest.fixture
    def fit(self, qtbot, plotter):
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter.apply_updates(force=True)
        assert plotter.backend.overview_plot() is not None

        def fit(data, region):
            plotter._overview_data_x = data
            plotter.backend.region.blockSignals(True)
            plotter.backend.region.setRegion(region)
            plotter.backend.region.blockSignals(False)
            plotter._fit_overview_x()
            return tuple(plotter.backend.overview_plot().getViewBox().viewRange()[0])

        return fit

    def test_content_inside_the_range_keeps_it(self, fit):
        first = fit((100.0, 200.0), (150.0, 200.0))
        assert first == pytest.approx((100.0, 201.0))

        assert fit((100.0, 200.5), (150.5, 200.5)) == first

    def test_content_past_the_edge_refits_with_a_margin_on_the_right(self, fit):
        fit((100.0, 200.0), (150.0, 200.0))

        assert fit((100.0, 202.0), (152.0, 202.0)) == pytest.approx((100.0, 203.02))

    def test_the_region_counts_as_content(self, fit):
        fit((100.0, 200.0), (150.0, 200.0))

        assert fit((100.0, 200.0), (40.0, 100.0)) == pytest.approx((40.0, 201.6))

    def test_content_that_shrank_refits(self, fit):
        # A session rotation: the new session's data is a sliver at the right
        fit((100.0, 200.0), (150.0, 200.0))

        assert fit((190.0, 200.0), (195.0, 200.0)) == pytest.approx((190.0, 200.1))


class TestFollowStep:
    """Follow: Step holds the view still and moves it a step ahead when the data (or the
    playhead) reaches its right edge: most redraws then keep the time axis labels and the
    transform (_follow_view_range)."""

    @pytest.fixture
    def shown(self, qtbot, plotter):
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter.apply_updates(force=True)
        assert plotter._current_view_range_s() is not None
        return plotter

    def test_the_button_names_the_mode(self, plotter):
        assert plotter.autoscroll_action.text() == "Follow: Step"
        plotter.set_follow_mode("scroll")
        assert plotter.autoscroll_action.text() == "Follow: Scroll"
        plotter.set_autoscroll(False)
        assert plotter.autoscroll_action.text() == "Follow: OFF"

    def test_picking_a_mode_starts_following(self, plotter):
        plotter.set_autoscroll(False)
        plotter.set_follow_mode("step")
        assert plotter.is_auto_scroll
        assert plotter.autoscroll_action.isChecked()

    def test_right_click_on_the_button_opens_the_mode_menu(self, plotter):
        from qtpy.QtCore import Qt

        button = plotter.toolbar.widgetForAction(plotter.autoscroll_action)
        assert button.contextMenuPolicy() == Qt.ContextMenuPolicy.CustomContextMenu

    def test_a_scrolling_view_moves_on_every_tick(self, qtbot, shown):
        shown.set_follow_mode("scroll")
        shown.apply_updates(force=True)
        first = shown._current_view_range_s()
        qtbot.wait(20)
        shown.apply_updates(force=True)
        assert shown._current_view_range_s() != first

    @pytest.mark.parametrize("mode", ["scroll", "step"])
    def test_rows_are_drawn_on_every_tick_at_the_plot_rate(self, shown, mode):
        # A scroll used to draw rows at most every 250 ms, whatever rate the plot was set to
        shown.set_follow_mode(mode)
        shown._on_freq_changed("30 Hz")
        shown.apply_updates(force=True)
        draws = []
        original = shown._update_plots
        shown._update_plots = lambda *a, **k: (draws.append(1), original(*a, **k))
        for _ in range(3):
            shown._last_update_ns = 0  # past the tick gate, well within 250 ms of the last draw
            shown.apply_updates()
        assert len(draws) == 3

    def test_a_step_view_holds_while_the_data_is_inside_it(self, qtbot, shown):
        shown.set_follow_mode("step")
        first = shown._current_view_range_s()
        qtbot.wait(20)
        shown.apply_updates(force=True)
        assert shown._current_view_range_s() == first

    @pytest.mark.parametrize(
        "duration_s, step_s",
        [
            (600.0, 30.0),  # past 2 min: 5 % of the window, from 10 s up
            (180.0, 10.0),
            (120.0, 10.0),
            (60.0, 10.0),
            (45.0, 10.0),
            (30.0, 5.0),
            (20.0, 5.0),
            (10.0, 2.0),
            (5.0, 2.0),  # under 10 s: half the window, up to 2 s
            (2.0, 1.0),
        ],
    )
    def test_the_step_per_window_length(self, duration_s, step_s):
        assert plotter_module.follow_step_s(duration_s, 1 / 60) == pytest.approx(step_s)

    def test_the_step_never_shrinks_as_the_window_grows(self):
        durations = [d / 10 for d in range(5, 6000)]
        steps = [plotter_module.follow_step_s(d, 1 / 60) for d in durations]
        assert all(a <= b for a, b in zip(steps, steps[1:]))

    def test_the_step_is_at_least_one_redraw_and_at_most_half_the_window(self):
        assert plotter_module.follow_step_s(10.0, 3.0) == pytest.approx(3.0)
        assert plotter_module.follow_step_s(1.0, 1.0) == pytest.approx(0.5)

    def test_a_step_view_moves_a_step_past_the_anchor(self, shown):
        shown.set_follow_mode("step")
        shown.view_duration = 10.0
        shown.series_list[0].drawn.plot_item.setXRange(100.0, 110.0, padding=0)
        shown._update_interval_ns = 1_000_000_000

        assert shown._follow_view_range(105.0, centered=False) is None
        assert shown._follow_view_range(110.2, centered=False) == pytest.approx((102.2, 112.2))

    def _pan_left(self, plotter, by_s):
        """What a drag does: the view moves, then the manual-range handler stops following."""
        item = plotter.series_list[0].drawn.plot_item
        lo, hi = item.viewRange()[0]
        item.setXRange(lo - by_s, hi - by_s, padding=0)
        plotter.backend._on_main_plot_range_changed()
        assert not plotter.is_auto_scroll
        return lo - by_s, hi - by_s

    def _assert_placed_a_step_ahead(self, plotter, panned):
        view = plotter._current_view_range_s()
        assert abs(view[0] - panned[0]) > 0.3
        assert view[1] - view[0] == pytest.approx(plotter.view_duration)
        # the anchor (now less the data latency) sits one step from the right edge
        anchor_s = (plotter.gui_context.registry.now_ns() - plotter.data_update_interval_ns) / 1e9
        step_s = plotter_module.follow_step_s(plotter.view_duration, plotter._update_interval_ns / 1e9)
        assert view[1] - anchor_s == pytest.approx(step_s, abs=0.2)
        assert plotter.backend.region.getRegion() == pytest.approx(view, abs=1e-6)

    def test_resuming_after_a_small_pan_places_the_view_afresh(self, shown):
        """A view panned a little left still holds the newest data, so the step follow kept it
        where the pan left it, with the overview's region there too."""
        panned = self._pan_left(shown, 1.0)
        shown._on_autoscroll_toggled(True)  # the Follow button
        self._assert_placed_a_step_ahead(shown, panned)

    def test_picking_step_from_the_menu_after_a_pan_places_the_view_afresh(self, shown):
        panned = self._pan_left(shown, 1.0)
        shown.set_follow_mode("step")  # already the mode: only following starts
        self._assert_placed_a_step_ahead(shown, panned)

    def test_switching_from_scroll_to_step_places_the_view_afresh(self, shown):
        shown.set_follow_mode("scroll")
        shown.apply_updates(force=True)
        scrolled = shown._current_view_range_s()
        shown.set_follow_mode("step")
        self._assert_placed_a_step_ahead(shown, scrolled)

    def test_a_step_moves_the_overview_region_with_the_view(self, shown):
        shown.view_duration = 10.0
        item = shown.series_list[0].drawn.plot_item
        lo, _ = item.viewRange()[0]
        item.setXRange(lo - 60.0, lo - 50.0, padding=0)  # a step view far behind the data, still following

        shown._last_update_ns = 0
        shown.apply_updates()

        view = shown._current_view_range_s()
        assert view[1] > shown.gui_context.registry.now_ns() / 1e9 - 1.0
        assert shown.backend.region.getRegion() == pytest.approx(view, abs=1e-6)

    def test_going_back_past_the_left_edge_steps_back(self, shown):
        shown.set_follow_mode("step")
        shown.view_duration = 10.0
        shown._update_interval_ns = 1_000_000_000 // 60
        shown.series_list[0].drawn.plot_item.setXRange(100.0, 110.0, padding=0)

        assert shown._follow_view_range(99.0, centered=False) == pytest.approx((97.0, 107.0))

    def test_a_new_window_length_refits(self, shown):
        shown.set_follow_mode("step")
        shown.view_duration = 20.0
        shown._update_interval_ns = 1_000_000_000 // 60
        shown.series_list[0].drawn.plot_item.setXRange(100.0, 110.0, padding=0)

        assert shown._follow_view_range(105.0, centered=False) == pytest.approx((90.0, 110.0))

    def test_scroll_ends_at_or_centres_on_the_anchor(self, shown):
        shown.set_follow_mode("scroll")
        shown.view_duration = 10.0
        assert shown._follow_view_range(105.0, centered=False) == pytest.approx((95.0, 105.0))
        assert shown._follow_view_range(105.0, centered=True) == pytest.approx((100.0, 110.0))

    def test_the_mode_is_saved_with_the_view(self, plotter):
        assert plotter._setup_state()["follow"] == "step"
        plotter.set_follow_mode("scroll")
        assert plotter._setup_state()["follow"] == "scroll"

        plotter._restore_setup({"follow": "scroll"})
        assert plotter.follow_mode == "scroll"
        plotter._restore_setup({"follow": "jump"})
        assert plotter.follow_mode == "step"
        plotter._restore_setup({"follow": "scroll"})
        plotter._restore_setup({})
        assert plotter.follow_mode == "step"

    def test_a_step_view_shows_its_time_labels_at_any_rate(self, plotter):
        plotter.set_follow_mode("step")
        plotter._on_freq_changed("60 Hz")
        plotter.apply_updates(force=True)
        assert plotter.series_list[0].drawn.plot_item.getAxis("bottom").style["showValues"]


class TestToggleSeries:
    def test_toggle_series_hides_curve_and_overview_curve(self, plotter):
        plotter.apply_updates(force=True)
        series = plotter.series_list[0]

        plotter.toggle_series(series, False)

        assert series.visible is False
        assert series.drawn.curve.isVisible() is False
        assert series.drawn.overview_curve.isVisible() is False

    def test_toggle_series_shows_again(self, plotter):
        plotter.apply_updates(force=True)
        series = plotter.series_list[0]
        plotter.toggle_series(series, False)

        plotter.toggle_series(series, True)

        assert series.visible is True
        assert series.drawn.curve.isVisible() is True


class TestRenameChannel:
    @pytest.fixture
    def two_channel_plotter(self, qapp, qtbot, registry):
        gui_context = make_real_gui_context(registry)
        device = registry.id_registry.get_device("plottertest")
        module = device.get_module("pairs")
        base = registry.now_ns()
        src = registry.system_ctx.array_pool.create(
            PooledLogBatch, 20, 4096, has_levels=True, has_modules=True, has_devices=True
        )
        with src:
            for i in range(20):
                ts = base + i * 100_000_000
                src.insert_any(ts, ts, f"{i}.0 {2 * i}.0".encode("ascii"), level=0, module=module.id, device=device.id)
            registry.central.log_pool.batch_append(src)

        w = TelemetryPlotter(gui_context)
        qtbot.addWidget(w)
        w.modules = [module]
        w.resize(800, 600)
        _fill(w)
        w.apply_updates(force=True)
        assert len(w.series_list) == 2
        return w

    def test_shared_plot_legend_shows_the_new_name(self, two_channel_plotter):
        w = two_channel_plotter
        w.set_split_mode(False)
        s = w.series_list[0]

        w.rename_channel(0, "rtt skipped")

        assert s.name == "rtt skipped"
        assert s.drawn.plot_item.legend.getLabel(s.drawn.curve).text == "rtt skipped"

    def test_split_plot_title_shows_the_new_name(self, two_channel_plotter):
        w = two_channel_plotter
        w.set_split_mode(True)
        s = w.series_list[1]

        w.rename_channel(1, "rtt mean")

        assert s.drawn.plot_item.titleLabel.text == "rtt mean"

    def test_empty_name_goes_back_to_the_default(self, two_channel_plotter):
        w = two_channel_plotter
        w.rename_channel(0, "custom")

        w.rename_channel(0, "   ")

        assert w.series_list[0].name == "pairs 0"

    def test_saved_state_keeps_the_new_name(self, two_channel_plotter):
        w = two_channel_plotter
        w.rename_channel(0, "renamed")

        assert w.get_state()["series"][0]["name"] == "renamed"

    def test_prompt_renames_and_cancel_does_not(self, two_channel_plotter, monkeypatch):
        w = two_channel_plotter
        answers = iter([("from dialog", True), ("ignored", False)])
        monkeypatch.setattr(plotter_module.QInputDialog, "getText", lambda *a, **k: next(answers))

        w.prompt_rename_channel(0)
        assert w.series_list[0].name == "from dialog"

        w.prompt_rename_channel(0)
        assert w.series_list[0].name == "from dialog"


class TestToggleDiscrete:
    def test_single_series_toggles_immediately_without_a_menu(self, plotter):
        plotter.apply_updates(force=True)
        series = plotter.series_list[0]
        assert series.is_discrete is False

        plotter._show_discrete_menu()

        assert series.is_discrete is True

    def test_toggle_discrete_flips_the_flag(self, plotter):
        plotter.apply_updates(force=True)
        series = plotter.series_list[0]

        plotter.toggle_discrete(series, True)

        assert series.is_discrete is True

    def test_show_discrete_menu_is_a_noop_with_no_series(self, plotter):
        plotter.series_list = []
        plotter._show_discrete_menu()  # must not raise


class TestAutoscroll:
    def test_set_autoscroll_is_a_noop_when_already_matching(self, plotter):
        assert plotter.is_auto_scroll is True
        plotter.set_autoscroll(True)  # already True - should be a no-op, not raise

    def test_set_autoscroll_updates_flag_and_button(self, plotter):
        plotter.set_autoscroll(False)
        assert plotter.is_auto_scroll is False
        assert plotter.autoscroll_action.text() == "Follow: OFF"

    def test_on_autoscroll_toggled_in_live_mode_delegates_to_set_autoscroll(self, plotter):
        plotter._on_autoscroll_toggled(False)
        assert plotter.is_auto_scroll is False


class TestFollowOff:
    """Not following, the view holds still. Rows that land in it are drawn on the tick after
    the store's worker folded them in, at the plot's rate. Rows past its right edge, which
    nobody sees, cause no redraw."""

    @pytest.fixture
    def still(self, qtbot, plotter, registry):
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter._on_freq_changed("60 Hz")
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)
        newest_s = plotter._get_latest_timestamp()
        plotter.series_list[0].drawn.plot_item.setXRange(newest_s - 5.0, newest_s + 5.0, padding=0)
        plotter.apply_updates(force=True)
        return plotter, int(newest_s * 1_000_000_000)

    @staticmethod
    def _push_at(plotter, registry, ts_ns, value):
        device = plotter.device
        src = registry.system_ctx.array_pool.create(
            PooledLogBatch, 1, 4096, has_levels=True, has_modules=True, has_devices=True
        )
        with src:
            src.insert_any(
                ts_ns, ts_ns, f"{value}".encode("ascii"), level=0, module=plotter.module.id, device=device.id
            )
            registry.central.log_pool.batch_append(src)

    @staticmethod
    def _tick(plotter):
        _fill(plotter)
        plotter._last_update_ns = 0  # past the frame-rate gate, without force
        plotter.apply_updates()

    @staticmethod
    def _drawn_newest_y(plotter):
        _, y = plotter.series_list[0].drawn.curve.getData()
        return float(y[-1])

    def test_rows_in_view_are_drawn_on_the_tick_they_arrive(self, still, registry):
        plotter, newest_ns = still
        for k in range(1, 4):
            self._push_at(plotter, registry, newest_ns + k * 100_000_000, 100.0 + k)
            self._tick(plotter)
            assert self._drawn_newest_y(plotter) == 100.0 + k

    def test_rows_past_the_view_are_not_redrawn(self, still, registry):
        plotter, newest_ns = still
        series = plotter.series_list[0]
        self._push_at(plotter, registry, newest_ns + 6_000_000_000, 1.0)
        self._tick(plotter)  # the newest drawn row now lies past the view
        drawn = series._drawn_version

        self._push_at(plotter, registry, newest_ns + 7_000_000_000, 2.0)
        self._tick(plotter)

        assert plotter.histories[plotter.module].version > drawn
        assert series._drawn_version == drawn


class TestAxisVisibility:
    def test_update_axis_visibility_does_not_raise_without_series(self, plotter):
        plotter.series_list = []
        plotter._update_axis_visibility()  # must not raise

    def test_split_mode_only_shows_labels_on_bottom_plot_when_paused(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_split_mode(True)
        plotter.set_autoscroll(False)  # show_labels becomes True (not auto-scrolling)

        plotter._update_axis_visibility()

        bottom = plotter.series_list[-1].drawn.plot_item.getAxis("bottom")
        assert bottom.style["showValues"] is True


class TestYGrid:
    """The y grid's lines are stroked by a child of the left axis (plot_items.GridAxisItem), so the
    axis' cached pixmap holds its labels' strip only, not one the size of the plot."""

    @pytest.fixture
    def shown(self, qtbot, plotter):
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter.apply_updates(force=True)
        return plotter

    @staticmethod
    def _plots(plotter):
        return list(dict.fromkeys(s.drawn.plot_item for s in plotter.series_list))

    @staticmethod
    def _grid_ys(axis):
        """Scene y of each grid line, with its alpha."""
        lines = []
        for pen, start, end in axis.grid_specs():
            assert start.y() == end.y()
            lines.append((round(axis.mapToScene(start).y(), 3), pen.color().alpha()))
        return lines

    @staticmethod
    def _tick_ys(axis):
        """Scene y of each tick value pyqtgraph's grid would draw a line at."""
        from qtpy.QtCore import QPointF

        vb = axis.linkedView()
        lo, hi = vb.viewRange()[1]
        ys = set()
        for _, values in axis.tickValues(lo, hi, axis.size().height()):
            for v in values:
                ys.add(round(vb.mapViewToScene(QPointF(0, v)).y(), 3))
        return ys

    @pytest.mark.parametrize("split", [False, True])
    def test_lines_are_at_the_y_ticks_across_the_view(self, shown, split):
        shown.set_split_mode(split)
        shown.apply_updates(force=True)
        for plot in self._plots(shown):
            axis = plot.getAxis("left")
            vb_rect = plot.vb.sceneBoundingRect()
            lines = self._grid_ys(axis)
            assert lines
            assert {y for y, _ in lines} == self._tick_ys(axis)
            # Major lines stronger than minor ones, as pyqtgraph's grid draws them
            assert max(a for _, a in lines) > min(a for _, a in lines) > 0
            for pen, start, end in axis.grid_specs():
                xs = sorted((axis.mapToScene(start).x(), axis.mapToScene(end).x()))
                assert xs[0] <= vb_rect.left() + 1
                assert xs[1] >= vb_rect.right() - 1

    def test_axis_keeps_its_own_strip_and_the_lines_cover_the_view(self, shown):
        from qtpy.QtWidgets import QGraphicsItem

        from blinkview.ui.widgets.plot_items import GridAxisItem

        plot = self._plots(shown)[0]
        axis = plot.getAxis("left")
        assert isinstance(axis, GridAxisItem)
        assert axis.cacheMode() == QGraphicsItem.CacheMode.DeviceCoordinateCache
        assert axis.mapRectToScene(axis.boundingRect()).width() <= axis.width() + 1
        lines = axis._grid_lines
        assert lines.isVisible()
        assert lines.mapRectToScene(lines.boundingRect()).contains(plot.vb.sceneBoundingRect())

    def test_a_new_y_range_moves_the_lines(self, shown):
        plot = self._plots(shown)[0]
        axis = plot.getAxis("left")
        plot.setYRange(-10, 10, padding=0)
        before = self._grid_ys(axis)
        plot.setYRange(-1000, 3000, padding=0)
        after = self._grid_ys(axis)
        assert after != before
        assert {y for y, _ in after} == self._tick_ys(axis)

    def test_a_resized_plot_moves_the_lines_rect(self, qtbot, shown):
        plot = self._plots(shown)[0]
        lines = plot.getAxis("left")._grid_lines
        before = lines.mapRectToScene(lines.boundingRect())
        shown.resize(shown.width() + 120, shown.height() + 80)
        qtbot.waitUntil(lambda: lines.mapRectToScene(lines.boundingRect()) != before)
        assert lines.mapRectToScene(lines.boundingRect()).contains(plot.vb.sceneBoundingRect())

    def test_grid_off_draws_no_lines(self, shown):
        plot = self._plots(shown)[0]
        axis = plot.getAxis("left")
        plot.showGrid(x=False, y=False)
        assert axis.grid_specs() == ()
        assert axis._grid_lines.boundingRect().isEmpty()
        plot.showGrid(x=False, y=True)
        assert axis.grid_specs()

    @pytest.mark.parametrize("split", [False, True])
    def test_looks_as_the_axis_drew_its_grid_itself(self, qapp, monkeypatch, shown, split):
        """Same pixels as pyqtgraph's axis drawing its grid itself, uncached. (Cached, as the
        plots had it, lines moved by a device pixel at fractional DPRs.)"""
        from qtpy.QtWidgets import QGraphicsItem

        from blinkview.ui.widgets.plot_items import GridAxisItem

        shown.set_split_mode(split)
        shown.apply_updates(force=True)
        plots = self._plots(shown)
        # Only the grid: the curves, legend and shading are not part of the comparison
        for plot in plots:
            for item in plot.vb.addedItems:
                item.setVisible(False)
            if plot.legend is not None:
                plot.legend.setVisible(False)
        qapp.processEvents()
        got = shown.backend.graph_view.grab().toImage()

        monkeypatch.setattr(GridAxisItem, "_grid_shown", lambda self: False)
        for plot in plots:
            axis = plot.getAxis("left")
            axis.setCacheMode(QGraphicsItem.CacheMode.NoCache)
            axis.prepareGeometryChange()
            axis.picture = None
            axis.update()
        qapp.processEvents()
        want = shown.backend.graph_view.grab().toImage()
        for plot in plots:
            axis = plot.getAxis("left")
            assert axis._grid_lines.boundingRect().isEmpty()
            assert axis.boundingRect().contains(axis.mapRectFromScene(plot.vb.sceneBoundingRect()))
        assert got == want

    @pytest.mark.parametrize("scale", [1.0, 1.25, 1.5, 2.0])
    def test_filled_lines_have_the_stroked_lines_pixels(self, qapp, scale):
        """The lines are filled rects (plot_items._line_fills): the pixels Qt's aliased stroker
        gives them, at any DPR's scale and any offset."""
        import numpy as np
        import pyqtgraph as pg
        from qtpy.QtCore import QPointF
        from qtpy.QtGui import QImage, QPainter, QTransform

        from blinkview.ui.widgets.plot_items import _line_fills

        pen = pg.AxisItem("left").tickPen()
        rng = np.random.default_rng(7)
        specs = []
        for _ in range(60):
            y = float(rng.uniform(2, 40))
            xa, xb = float(rng.uniform(1, 20)), float(rng.uniform(30, 70))
            if rng.random() < 0.4:  # on the pixel grid, where rounding could go either way
                y, xa, xb = round(y * 4) / 4, round(xa * 2) / 2, round(xb * 2) / 2
            if rng.random() < 0.5:
                xa, xb = xb, xa
            specs.append((pen, QPointF(xa, y), QPointF(xb, y)))

        def draw(offset, fill):
            img = QImage(200, 120, QImage.Format.Format_ARGB32_Premultiplied)
            img.fill(0)
            painter = QPainter(img)
            painter.setRenderHint(QPainter.RenderHint.Antialiasing, False)
            painter.setTransform(QTransform(scale, 0, 0, scale, *offset))
            if fill:
                fills = _line_fills(specs, painter.deviceTransform())
                assert all(rect is not None for rect, *_ in fills)
                for rect, color, *_ in fills:
                    painter.fillRect(rect, color)
            else:
                for p, start, end in specs:
                    painter.setPen(p)
                    painter.drawLine(start, end)
            painter.end()
            return img

        for offset in [(0.0, 0.0), (0.5, 0.5), (0.37, 0.81), (3.0, 1.25)]:
            assert draw(offset, fill=True) == draw(offset, fill=False), offset

    def test_a_line_on_the_views_edge_is_drawn_as_pyqtgraph_draws_it(self, qapp, qtbot):
        """Qt strokes a line on the view's top edge on the pixel row above the view: the lines'
        rect reaches a pixel past the view."""
        import pyqtgraph as pg
        from qtpy.QtWidgets import QGraphicsItem

        from blinkview.ui.widgets.plot_items import GridAxisItem

        widgets = []
        for axis_cls in (pg.AxisItem, GridAxisItem):
            w = pg.GraphicsLayoutWidget()
            qtbot.addWidget(w)
            w.resize(900, 700)
            p = w.addPlot(
                axisItems={"left": axis_cls(orientation="left"), "bottom": pg.DateAxisItem(orientation="bottom")}
            )
            p.showGrid(x=False, y=True)
            p.getAxis("left").setWidth(65)
            if axis_cls is GridAxisItem:
                p.getAxis("left").setCacheMode(QGraphicsItem.CacheMode.DeviceCoordinateCache)
            p.setYRange(-0.003, 0.004, padding=0)
            w.show()
            qtbot.waitExposed(w)
            widgets.append((w, p))
        qapp.processEvents()
        _, (_, p) = widgets
        axis = p.getAxis("left")
        top = p.vb.sceneBoundingRect().top()
        assert top == round(top)
        line_ys = [round(axis.mapToScene(spec[1]).y(), 6) for spec in axis.grid_specs()]
        assert top in line_ys, (top, sorted(line_ys))
        assert widgets[0][0].grab().toImage() == widgets[1][0].grab().toImage()


class TestHiddenTimeAxis:
    """While a fast scroll hides the main plots' time labels, their tick marks go too, and a new
    range is only stored: no ticks are worked out for each redraw (plot_items.TimeAxisItem)."""

    @pytest.fixture
    def scroll(self, qtbot, registry):
        return TestLiveTail.live_plot(qtbot, registry, "scroll")

    @staticmethod
    def _bottoms(plotter):
        return list(dict.fromkeys(s.drawn.plot_item.getAxis("bottom") for s in plotter.series_list))

    @staticmethod
    def _count_tick_values(monkeypatch):
        import pyqtgraph as pg

        calls = []
        tick_values = pg.DateAxisItem.tickValues

        def counted(self, *args):
            calls.append(self)
            return tick_values(self, *args)

        monkeypatch.setattr(pg.DateAxisItem, "tickValues", counted)
        return calls

    @staticmethod
    def _specs(axis):
        from qtpy.QtGui import QPainter, QPicture

        picture = QPicture()
        painter = QPainter(picture)
        try:
            return axis.generateDrawSpecs(painter)
        finally:
            painter.end()

    @pytest.mark.parametrize("split", [False, True])
    def test_scrolling_works_out_no_ticks(self, qapp, monkeypatch, scroll, split):
        scroll.set_split_mode(split)
        scroll.apply_updates(force=True)
        qapp.processEvents()
        axes = self._bottoms(scroll)
        assert all(not a.style["showValues"] and a._ticks_hidden for a in axes)
        calls = self._count_tick_values(monkeypatch)
        ranges = []
        for _ in range(5):
            TestLiveTail._tick(scroll)
            qapp.processEvents()
            ranges.append(list(axes[0].range))
        assert not [a for a in calls if a in axes]
        # The view moved, and the axes kept its range
        assert ranges[0] != ranges[-1]
        for axis in axes:
            assert axis.range == axis.linkedView().viewRange()[0]
            _, ticks, texts = self._specs(axis)
            assert ticks == [] and texts == []
        assert len(axes) == (2 if split else 1)

    @pytest.mark.parametrize("split", [False, True])
    def test_labels_come_back_for_the_current_range(self, qapp, scroll, split):
        scroll.set_split_mode(split)
        scroll.apply_updates(force=True)
        qapp.processEvents()
        hidden_heights = [a.height() for a in self._bottoms(scroll)]
        for _ in range(3):
            TestLiveTail._tick(scroll)
        scroll.set_follow_mode("step")
        scroll.apply_updates(force=True)
        qapp.processEvents()
        axes = self._bottoms(scroll)
        bottom = axes[-1]
        assert bottom.style["showValues"]
        assert bottom.range == bottom.linkedView().viewRange()[0]
        _, ticks, texts = self._specs(bottom)
        assert ticks and texts
        # The labels' room is pyqtgraph's: as tall as a plain axis showing them
        import pyqtgraph as pg

        plain = pg.DateAxisItem(orientation="bottom")
        assert bottom.height() == plain.height() > hidden_heights[-1]
        # Split plots above the bottom one keep their tick marks without labels
        for axis in axes[:-1]:
            assert not axis.style["showValues"]
            _, ticks, texts = self._specs(axis)
            assert ticks and not texts

    def test_a_paused_plot_shows_them(self, qapp, scroll):
        scroll.set_autoscroll(False)
        qapp.processEvents()
        (axis,) = self._bottoms(scroll)
        assert axis.style["showValues"] and not axis._ticks_hidden
        _, ticks, texts = self._specs(axis)
        assert ticks and texts

    def test_an_x_grid_keeps_the_ticks(self, monkeypatch, qapp, scroll):
        plot = scroll.series_list[0].drawn.plot_item
        plot.showGrid(x=True, y=True)
        axis = plot.getAxis("bottom")
        assert axis._ticks_hidden
        calls = self._count_tick_values(monkeypatch)
        TestLiveTail._tick(scroll)
        qapp.processEvents()
        assert axis in calls
        _, ticks, _ = self._specs(axis)
        assert ticks


class TestApplyViewRange:
    def test_enforces_a_minimum_span(self, plotter):
        plotter.apply_updates(force=True)
        plotter._apply_view_range(100.0, 100.05, force=True)

        low, high = plotter.series_list[0].drawn.plot_item.viewRange()[0]
        assert pytest.approx(high - low, abs=0.01) == 0.1


class TestOnDurationChanged:
    def test_autoscroll_mode_recomputes_view_range_from_latest_timestamp(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(True)

        plotter._on_duration_changed("30s")

        assert plotter.view_duration == 30.0
        low, high = plotter.series_list[0].drawn.plot_item.viewRange()[0]
        assert pytest.approx(high - low, abs=1.0) == 30.0

    def test_manual_mode_keeps_the_current_right_edge(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)

        plotter._on_duration_changed("10s")

        assert plotter.view_duration == 10.0

    def test_invalid_duration_is_ignored(self, plotter):
        before = plotter.view_duration
        plotter._on_duration_changed("garbage")
        assert plotter.view_duration == before

    def test_zero_duration_is_ignored(self, plotter):
        before = plotter.view_duration
        plotter._on_duration_changed("0s")
        assert plotter.view_duration == before


class TestScrollToNow:
    def test_noop_when_not_auto_scrolling(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(False)
        low_before, high_before = plotter.series_list[0].drawn.plot_item.viewRange()[0]

        plotter._scroll_to_now()

        low_after, high_after = plotter.series_list[0].drawn.plot_item.viewRange()[0]
        assert (low_before, high_before) == (low_after, high_after)

    def test_moves_view_to_current_time_when_auto_scrolling(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(True)

        plotter._scroll_to_now()

        low, high = plotter.series_list[0].drawn.plot_item.viewRange()[0]
        now_sec = plotter.gui_context.registry.now_ns() / 1e9
        assert pytest.approx(high, abs=1.0) == now_sec


class TestGetLatestTimestamp:
    def test_returns_zero_with_no_buffers(self, plotter):
        assert plotter._get_latest_timestamp() == 0.0

    def test_returns_the_newest_buffer_timestamp(self, plotter):
        plotter.apply_updates(force=True)
        assert plotter._get_latest_timestamp() > 0


class TestGetTargetResolution:
    def test_falls_back_to_default_when_width_is_not_positive(self, plotter):
        plotter.apply_updates(force=True)
        plot_item = plotter.series_list[0].drawn.plot_item
        vb = plot_item.getViewBox()
        original_width = vb.width
        vb.width = lambda: 0
        try:
            assert plotter._get_target_resolution(plot_item) == 1000
        finally:
            vb.width = original_width

    def test_falls_back_to_default_on_attribute_error(self, plotter):
        class BadPlotItem:
            def getViewBox(self):
                raise AttributeError("no viewbox")

        assert plotter._get_target_resolution(BadPlotItem()) == 1000


class TestSetOverviewVisible:
    def test_hides_the_overview_plot(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_overview_visible(False)

        assert plotter.show_overview is False
        assert plotter.overview_action.isChecked() is False
        assert plotter.backend.overview_plot() is None


class TestDragAndDrop:
    class FakeMimeData:
        def __init__(self, text, has_text=True):
            self._text = text
            self._has_text = has_text

        def hasText(self):
            return self._has_text

        def text(self):
            return self._text

    class FakeDropEvent:
        def __init__(self, text):
            self._mime = TestDragAndDrop.FakeMimeData(text)
            self.accepted = False

        def mimeData(self):
            return self._mime

        def acceptProposedAction(self):
            self.accepted = True

    def test_drop_event_adds_a_resolvable_module(self, plotter, registry):
        device = registry.id_registry.get_device("drop_test_device")
        module = device.get_module("dropped")

        event = self.FakeDropEvent(module.name_with_device())
        plotter.modules = []

        plotter.dropEvent(event)

        assert module in plotter.modules
        assert event.accepted is True

    def test_drop_event_ignores_unresolvable_identifiers(self, plotter):
        # resolve_module splits on "." to get (device, module) - a string with no dot at all
        # can't be unpacked and resolve_module returns None for it (real modules always resolve
        # by auto-creating whatever device.module path is given, so a dotted string always
        # "succeeds" - this is the one shape that genuinely fails).
        event = self.FakeDropEvent("nodothere")
        before = list(plotter.modules)

        plotter.dropEvent(event)

        assert plotter.modules == before
        assert event.accepted is False

    def test_drop_event_skips_a_module_already_present(self, plotter):
        before = list(plotter.modules)
        event = self.FakeDropEvent(plotter.module.name_with_device())

        plotter.dropEvent(event)

        assert plotter.modules == before

    def test_drop_event_with_empty_text_does_nothing(self, plotter):
        event = self.FakeDropEvent("   ")
        plotter.dropEvent(event)
        assert event.accepted is False

    def test_drag_enter_accepts_text_mime_data(self, plotter):
        class FakeDragEvent:
            def __init__(self):
                self.accepted = False

            def mimeData(self):
                return TestDragAndDrop.FakeMimeData("something")

            def acceptProposedAction(self):
                self.accepted = True

        event = FakeDragEvent()
        plotter.dragEnterEvent(event)
        assert event.accepted is True

    def test_real_drag_over_plot_area_reaches_plotter_and_plots(self, plotter, qtbot, registry):
        """Real Qt drag events aimed at the pyqtgraph viewport (where the user actually drops).
        QGraphicsView used to accept dragEnter but ignore every dragMove, so the OS showed a
        'forbidden' cursor and the drop never reached TelemetryPlotter.dropEvent."""
        from qtpy.QtCore import QMimeData, QPoint, QPointF, Qt
        from qtpy.QtGui import QDragEnterEvent, QDragMoveEvent, QDropEvent
        from qtpy.QtWidgets import QApplication

        device = registry.id_registry.get_device("drop_real_device")
        module = device.get_module("nested.value")
        _push_samples(registry, module, device)

        plotter.show()
        qtbot.waitExposed(plotter)
        target = plotter.backend.graph_view.viewport()
        mime = QMimeData()
        mime.setText(module.name_with_device())
        pos = QPoint(target.width() // 2, target.height() // 2)

        enter = QDragEnterEvent(pos, Qt.CopyAction, mime, Qt.LeftButton, Qt.NoModifier)
        QApplication.sendEvent(target, enter)
        move = QDragMoveEvent(pos, Qt.CopyAction, mime, Qt.LeftButton, Qt.NoModifier)
        QApplication.sendEvent(target, move)
        drop = QDropEvent(QPointF(pos), Qt.CopyAction, mime, Qt.LeftButton, Qt.NoModifier)
        QApplication.sendEvent(target, drop)

        assert enter.isAccepted()
        assert move.isAccepted()
        assert drop.isAccepted()
        assert module in plotter.modules

        _fill(plotter)
        plotter.apply_updates(force=True)
        assert any(s.module == module for s in plotter.series_list)


class TestApplyHysteresisToPlot:
    def test_zero_height_viewbox_is_a_noop(self, plotter):
        plotter.apply_updates(force=True)
        plot_item = plotter.series_list[0].drawn.plot_item
        vb = plot_item.getViewBox()
        original_height = vb.height
        vb.height = lambda: 0.0
        try:
            plotter.plot_range_states.clear()
            plotter._apply_hysteresis_to_plot(plot_item, 0.0, 1.0)
            assert plot_item not in plotter.plot_range_states
        finally:
            vb.height = original_height

    def test_nan_bounds_are_a_noop(self, plotter):
        plotter.apply_updates(force=True)
        plot_item = plotter.series_list[0].drawn.plot_item
        plotter.plot_range_states.clear()

        plotter._apply_hysteresis_to_plot(plot_item, float("nan"), 1.0)

        assert plot_item not in plotter.plot_range_states

    def test_inf_bounds_are_a_noop(self, plotter):
        plotter.apply_updates(force=True)
        plot_item = plotter.series_list[0].drawn.plot_item
        plotter.plot_range_states.clear()

        plotter._apply_hysteresis_to_plot(plot_item, float("-inf"), 1.0)

        assert plot_item not in plotter.plot_range_states

    def test_valid_bounds_initialize_state_and_set_range(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_split_mode(False)
        plot_item = plotter.series_list[0].drawn.plot_item
        plotter.plot_range_states.clear()

        plotter._apply_hysteresis_to_plot(plot_item, 0.0, 10.0)

        assert plot_item in plotter.plot_range_states
        assert plotter.plot_range_states[plot_item]["init"] is True


class TestClearLiveMode:
    def test_clear_empties_the_curves_and_shows_only_newer_rows(self, plotter, registry):
        plotter.apply_updates(force=True)
        history = plotter.histories[plotter.module]
        assert history.size > 0
        newest_s = plotter._get_latest_timestamp()
        plotter.set_autoscroll(False)
        plotter.series_list[0].drawn.plot_item.setXRange(newest_s - 5.0, newest_s + 5.0, padding=0)

        plotter.clear()

        # The ring is shared with other plots of the module: Clear hides its rows, keeps them
        assert history.size > 0
        for s in plotter.series_list:
            if s.drawn is not None:
                assert s.drawn.curve.xData is None or len(s.drawn.curve.xData) == 0

        TestFollowOff._push_at(plotter, registry, int((newest_s + 1.0) * 1e9), 42.0)
        _fill(plotter)
        plotter.apply_updates(force=True)

        _, y = plotter.series_list[0].drawn.curve.getData()
        assert y is not None and set(y.tolist()) == {42.0}


class TestOnRegionChanged:
    def test_ignored_while_system_is_updating(self, plotter):
        plotter.apply_updates(force=True)
        plotter.backend._is_system_updating = True
        plotter.set_autoscroll(True)

        plotter.backend._on_region_changed()  # must be a no-op

        assert plotter.is_auto_scroll is True

    def test_live_mode_manual_region_change_detaches_autoscroll(self, plotter):
        plotter.apply_updates(force=True)
        plotter.set_autoscroll(True)
        plotter.backend._is_system_updating = False

        plotter.backend._on_region_changed()

        assert plotter.is_auto_scroll is False


class TestInitModuleChannelsDropsStaleSeries:
    def test_stale_series_referencing_removed_channels_are_dropped(self, plotter):
        plotter.apply_updates(force=True)
        num_channels = plotter.histories[plotter.module].num_channels

        # Simulate a persisted series referencing a channel index that no longer exists.
        plotter.series_list.append(
            SeriesContainer(module=plotter.module, index=num_channels + 5, name="stale", color="#123456")
        )

        plotter._init_module_channels(plotter.module, num_channels)

        assert all(s.index < num_channels for s in plotter.series_list if s.module == plotter.module)


class TestStoreHolds:
    """A plot asks the history store for its modules at its redraw interval while shown, at a slow
    one while hidden (wiki:plans/plot-history-pyramid.md, worker cadence)."""

    def _tabs(self, qtbot, registry, rates=("10 Hz", "2 Hz")):
        from qtpy.QtWidgets import QTabWidget

        device = registry.id_registry.get_device("plottertest")
        module = device.get_module("floats")
        tabs = QTabWidget()
        qtbot.addWidget(tabs)
        plots = []
        for rate in rates:
            plot = TelemetryPlotter(make_real_gui_context(registry))
            plot.modules = [module]
            plot._on_freq_changed(rate)
            tabs.addTab(plot, rate)
            plots.append(plot)
        tabs.resize(800, 600)
        tabs.show()
        qtbot.waitExposed(tabs)
        for plot in plots:
            plot.apply_updates()
        return tabs, plots, module

    def test_a_shown_plot_holds_at_its_rate_and_a_hidden_one_slowly(self, qtbot, registry):
        from blinkview.core.telemetry_history import HIDDEN_HOLD_INTERVAL_NS

        tabs, (shown, hidden), module = self._tabs(qtbot, registry)
        store = registry.telemetry_history
        history = shown.histories[module]
        assert hidden.histories[module] is history
        assert history.hold_intervals == {100_000_000: 1, HIDDEN_HOLD_INTERVAL_NS: 1}
        assert history.hold_interval_ns == 100_000_000

        tabs.setCurrentIndex(1)
        for plot in (shown, hidden):
            plot.apply_updates()
        assert history.hold_intervals == {500_000_000: 1, HIDDEN_HOLD_INTERVAL_NS: 1}
        assert history.hold_interval_ns == 500_000_000

        hidden._on_freq_changed("20 Hz")
        hidden.apply_updates()
        assert history.hold_intervals == {50_000_000: 1, HIDDEN_HOLD_INTERVAL_NS: 1}

        hidden.close()
        assert history.hold_intervals == {HIDDEN_HOLD_INTERVAL_NS: 1}
        shown.close()
        assert store.held_module_ids() == []

    def test_a_plot_in_replay_holds_slowly_and_at_its_rate_again_in_live(self, qtbot, registry):
        from blinkview.core.telemetry_history import HIDDEN_HOLD_INTERVAL_NS

        tabs, (shown, hidden), module = self._tabs(qtbot, registry)
        history = shown.histories[module]
        clock = registry.playback_clock
        clock.tick(registry.now_ns())
        clock.enter_replay(registry.now_ns())
        for plot in (shown, hidden):
            plot.apply_updates()
        # Drawing the past, the shown plot needs the newest rows no sooner than a hidden one
        assert history.hold_intervals == {HIDDEN_HOLD_INTERVAL_NS: 2}

        clock.go_live()
        for plot in (shown, hidden):
            plot.apply_updates()
        assert history.hold_intervals == {100_000_000: 1, HIDDEN_HOLD_INTERVAL_NS: 1}

    def test_a_plot_in_a_minimized_window_holds_like_a_hidden_one(self, qtbot, registry):
        from blinkview.core.telemetry_history import HIDDEN_HOLD_INTERVAL_NS

        tabs, (shown, hidden), module = self._tabs(qtbot, registry)
        history = shown.histories[module]
        tabs.showMinimized()
        qtbot.waitUntil(tabs.isMinimized, timeout=5_000)
        assert shown.isVisible()  # what a minimized window's widgets still say
        shown.apply_updates()
        assert history.hold_intervals == {HIDDEN_HOLD_INTERVAL_NS: 2}

        tabs.showNormal()
        qtbot.waitUntil(lambda: not tabs.isMinimized(), timeout=5_000)
        shown.apply_updates()
        assert history.hold_intervals == {100_000_000: 1, HIDDEN_HOLD_INTERVAL_NS: 1}

    def test_a_deleted_plot_gives_its_hold_back_at_the_interval_it_held(self, qtbot, registry):
        import shiboken6

        tabs, (shown, hidden), module = self._tabs(qtbot, registry, rates=("5 Hz", "1 Hz"))
        history = shown.histories[module]
        shiboken6.delete(shown)
        assert history.hold_intervals == {1_000_000_000: 1}
        assert history.ref_count == 1

    def test_redraws_fall_on_the_first_tick_past_each_multiple_of_the_interval(self, qtbot, plotter, monkeypatch):
        registry = plotter.gui_context.registry
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter._on_freq_changed("5 Hz")
        interval = 200_000_000
        base = (registry.now_ns() // interval + 10) * interval
        clock = [base + 3_000_000]
        monkeypatch.setattr(registry, "now_ns", lambda: clock[0])
        plotter.apply_updates(force=True)
        assert plotter._last_update_ns == clock[0]

        redraws = []
        for tick in range(1, 60):  # 16 ms GUI ticks, about 0.95 s
            clock[0] = base + 3_000_000 + tick * 16_000_000
            before = plotter._last_update_ns
            plotter.apply_updates()
            if plotter._last_update_ns != before:
                redraws.append(clock[0] - base)
        # One redraw per interval, each on the first tick past a multiple of it
        assert [t // interval for t in redraws] == [1, 2, 3, 4]
        assert all(t % interval < 16_000_000 for t in redraws)

    def test_a_forced_redraw_just_before_a_multiple_is_not_followed_by_another_at_once(
        self, qtbot, plotter, monkeypatch
    ):
        registry = plotter.gui_context.registry
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter._on_freq_changed("1 Hz")
        base = (registry.now_ns() // 1_000_000_000 + 10) * 1_000_000_000
        clock = [base - 5_000_000]
        monkeypatch.setattr(registry, "now_ns", lambda: clock[0])
        plotter.apply_updates(force=True)
        clock[0] = base + 11_000_000
        plotter.apply_updates()
        assert plotter._last_update_ns == base - 5_000_000
        clock[0] = base + 1_000_000_000 + 2_000_000
        plotter.apply_updates()
        assert plotter._last_update_ns == clock[0]


def _plot_of(qtbot, registry, series, split=False):
    """A plot of `series` ((module, channel) pairs) laid out before any data, as a saved view
    opens, then one pass of the store's worker."""
    modules = list(dict.fromkeys(module for module, _ in series))
    state = {
        "modules": [m.name_with_device() for m in modules],
        "is_split": split,
        "series": [{"module": m.name_with_device(), "index": i} for m, i in series],
    }
    w = TelemetryPlotter(make_real_gui_context(registry), state=state)
    qtbot.addWidget(w)
    w.resize(800, 600)
    w.set_split_mode(split)
    _fill(w)
    w.apply_updates(force=True)
    return w


def _shading(plotter, plot_item):
    """(lo, hi, loading) of each shown no-data region."""
    return [
        (*item.getRegion(), item._loading)
        for item in plotter.backend._no_data_items.get(plot_item, [])
        if item.isVisible()
    ]


def _shaded_whole(plotter, plot_item) -> bool:
    (view_lo, view_hi), _ = plot_item.viewRange()
    return any(lo <= view_lo and hi >= view_hi and not loading for lo, hi, loading in _shading(plotter, plot_item))


class TestNoDataShading:
    """Grey marks time a plot shows no rows of: none loaded, hidden by a Clear, or none at all
    for its modules (wiki:plans/plot-history-pyramid.md, "No-data shading")."""

    @pytest.fixture
    def modules(self, registry):
        device = registry.id_registry.get_device("plottertest")
        sensor = device.get_module("floats")
        _push_samples(registry, sensor, device)
        return sensor, device.get_module("idle")

    def test_a_split_plot_whose_module_sent_nothing_is_shaded_whole(self, qtbot, registry, modules):
        sensor, idle = modules
        plotter = _plot_of(qtbot, registry, [(sensor, 0), (idle, 0)], split=True)
        sensor_plot, idle_plot = (s.drawn.plot_item for s in plotter.series_list)
        assert sensor_plot is not idle_plot

        assert _shaded_whole(plotter, idle_plot)
        history = plotter.histories[sensor]
        with history.lock:
            covered_s = history.covered_from_ns() / 1e9
        [(_, hi, _)] = _shading(plotter, sensor_plot)
        assert hi == pytest.approx(covered_s, abs=1e-6)

    def test_a_plot_whose_only_module_sent_nothing_is_shaded_whole_in_the_overview_too(self, qtbot, registry, modules):
        _, idle = modules
        plotter = _plot_of(qtbot, registry, [(idle, 0)])
        plot_item = plotter.series_list[0].drawn.plot_item
        assert plot_item is not None

        assert _shaded_whole(plotter, plot_item)
        plotter._update_overview()
        assert _shaded_whole(plotter, plotter.backend.overview_plot())

    def test_a_shared_plot_is_shaded_by_its_series_with_rows_not_over_them(self, qtbot, registry, modules):
        sensor, idle = modules
        plotter = _plot_of(qtbot, registry, [(sensor, 0), (idle, 0)])
        plot_item = plotter.series_list[0].drawn.plot_item
        assert all(s.drawn.plot_item is plot_item for s in plotter.series_list)

        x, _ = plotter.series_list[0].drawn.curve.getData()
        assert x is not None and len(x) > 0
        [(_, hi, _)] = _shading(plotter, plot_item)
        assert hi <= x[0] + 1e-6
        plotter._update_overview()
        [(_, ov_hi, _)] = _shading(plotter, plotter.backend.overview_plot())
        assert ov_hi <= x[0] + 1e-6

    def test_after_a_session_rotation_the_plot_is_shaded_whole_until_rows_arrive(self, qtbot, registry, modules):
        sensor, _ = modules
        plotter = _plot_of(qtbot, registry, [(sensor, 0)])
        plot_item = plotter.series_list[0].drawn.plot_item
        assert not _shaded_whole(plotter, plot_item)

        registry.rotate_session()
        plotter.apply_updates(force=True)  # the store's rings still hold the old session's rows
        assert _shaded_whole(plotter, plot_item)
        assert _shaded_whole(plotter, plotter.backend.overview_plot())
        _fill(plotter)  # the worker empties them
        plotter.apply_updates(force=True)
        assert _shaded_whole(plotter, plot_item)

        _push_samples(registry, sensor, registry.id_registry.get_device("plottertest"), count=5)
        _fill(plotter)
        plotter.apply_updates(force=True)
        assert not _shaded_whole(plotter, plot_item)
        assert not _shaded_whole(plotter, plotter.backend.overview_plot())

    def test_clear_shades_the_rows_it_hides(self, qtbot, registry, modules):
        sensor, _ = modules
        plotter = _plot_of(qtbot, registry, [(sensor, 0)])
        plot_item = plotter.series_list[0].drawn.plot_item

        plotter.clear()
        plotter.apply_updates(force=True)
        floor_s = plotter._clear_floor_ns[sensor] / 1e9
        for item in (plot_item, plotter.backend.overview_plot()):
            [(_, hi, loading)] = _shading(plotter, item)
            assert hi == pytest.approx(floor_s, abs=1e-6)
            assert not loading

    def test_time_a_clear_hides_is_not_shaded_as_loading(self, plotter):
        plotter.apply_updates(force=True)
        plot_item = plotter.series_list[0].drawn.plot_item

        plotter._shade_no_data(plot_item, 2_000_000_000, (), loading=True, floor_ns=3_000_000_000)
        [(_, hi, loading)] = _shading(plotter, plot_item)
        assert (hi, loading) == (3.0, False)

        # The floor older than the loaded rows: the time before them is still loading
        plotter._shade_no_data(plot_item, 2_000_000_000, (), loading=True, floor_ns=1_000_000_000)
        [(_, hi, loading)] = _shading(plotter, plot_item)
        assert (hi, loading) == (2.0, True)


class TestLiveTail:
    """Between a step follow's steps each main curve keeps its finished part, set only when it has
    to change, and repaints only the rect of its tail, the newest points (_draw_curve,
    plot_items.LiveCurveItem)."""

    SPACING_NS = 10_000_000

    @pytest.fixture
    def step(self, qtbot, registry):
        """A shown plot of two channels, 6 s of rows 10 ms apart up to now, on a step follow."""
        return self.live_plot(qtbot, registry, "step")

    @classmethod
    def live_plot(cls, qtbot, registry, follow):
        gui_context = make_real_gui_context(registry)
        device = registry.id_registry.get_device("plottertest")
        module = device.get_module("waves")
        plotter = TelemetryPlotter(gui_context)
        qtbot.addWidget(plotter)
        plotter.modules = [module]
        plotter.resize(900, 600)
        plotter.module, plotter.device = module, device
        plotter._newest_ns = registry.now_ns() - 6_000_000_000
        cls._push(plotter, 600)
        _fill(plotter)
        plotter.show()
        qtbot.waitExposed(plotter)
        plotter.set_follow_mode(follow)
        plotter._on_freq_changed("15 Hz")
        plotter.apply_updates(force=True)
        assert len(plotter.series_list) == 2
        return plotter

    @classmethod
    def _push(cls, plotter, count):
        """`count` rows after the newest one, two channels of waves."""
        import math

        registry = plotter.gui_context.registry
        src = registry.system_ctx.array_pool.create(
            PooledLogBatch, count, count * 32, has_levels=True, has_modules=True, has_devices=True
        )
        with src:
            for _ in range(count):
                plotter._newest_ns += cls.SPACING_NS
                ts = plotter._newest_ns
                phase = ts / 1e8
                line = f"{math.sin(phase) * 50:.3f} {math.cos(phase * 0.7) * 30:.3f}"
                ids = {"module": plotter.module.id, "device": plotter.device.id}
                src.insert_any(ts, ts, line.encode("ascii"), level=0, **ids)
            registry.central.log_pool.batch_append(src)

    @classmethod
    def _tick(cls, plotter, rows=3):
        if rows:
            cls._push(plotter, rows)
        _fill(plotter)
        plotter._last_update_ns = 0  # past the frame-rate gate, without force
        plotter.apply_updates()

    @staticmethod
    def _rendered(s):
        """The arrays the last redraw rendered."""
        x, y = s.drawn.curve.getData()
        assert np.shares_memory(x, s.main_x[s.buf_idx])
        return x, y

    @staticmethod
    def _finished_paths(plotter):
        """The path object of each series' finished part (None when drawn whole)."""
        return [None if s.drawn.curve._live is None else s.drawn.curve._live[2] for s in plotter.series_list]

    @staticmethod
    def _paint_regions(plotter):
        from qtpy.QtCore import QEvent, QObject

        regions = []

        class Counter(QObject):
            def eventFilter(self, obj, event):
                if event.type() == QEvent.Type.Paint:
                    regions.append(event.region().boundingRect())
                return False

        counter = Counter(plotter)
        plotter.backend.graph_view.viewport().installEventFilter(counter)
        return regions

    def test_a_step_follow_keeps_a_finished_part_of_each_curve(self, step):
        self._tick(step)
        for s in step.series_list:
            k = s.drawn.curve.live_points()
            x, y = self._rendered(s)
            assert 2 <= k <= len(x) - 2
            # The cut sits 1-2 % of the view behind the newest point
            assert x[-1] - x[k - 1] <= 2 * pyqtgraph_renderer.LIVE_TAIL_SHARE * step.view_duration * 1.05

    def test_the_joined_path_paints_the_same_pixels_as_one_built_whole(self, step):
        self._tick(step)
        assert all(s.drawn.curve.live_points() for s in step.series_list)
        joined = step.backend.graph_view.grab().toImage()

        for s in step.series_list:
            s.drawn.curve.setData(*s.drawn.curve.getData())
            assert not s.drawn.curve.live_points()
        whole = step.backend.graph_view.grab().toImage()

        assert joined == whole
        for s in step.series_list:
            s.drawn.curve.hide()
        assert step.backend.graph_view.grab().toImage() != whole  # the comparison covers the curves

    def test_rows_after_the_cut_repaint_only_the_tail(self, qtbot, step):
        self._tick(step)
        qtbot.wait(50)
        paths = self._finished_paths(step)
        regions = self._paint_regions(step)
        self._tick(step, rows=1)
        qtbot.waitUntil(lambda: bool(regions), timeout=2000)
        qtbot.wait(50)

        assert self._finished_paths(step) == paths
        viewport = step.backend.graph_view.viewport().rect()
        painted = sum(r.width() * r.height() for r in regions)
        assert painted < 0.15 * viewport.width() * viewport.height(), regions

    def test_partial_repaints_leave_the_same_pixels_as_a_full_one(self, qtbot, step):
        """What the window shows after many tail-only repaints (the backing store) is what a
        whole repaint draws: no stale pixels around the tail."""
        from qtpy.QtWidgets import QApplication

        for _ in range(12):
            self._tick(step, rows=2)
            qtbot.wait(20)
        assert all(s.drawn.curve.live_points() for s in step.series_list)
        view = step.backend.graph_view
        shown = QApplication.primaryScreen().grabWindow(step.window().winId()).toImage()
        origin = view.mapTo(step.window(), view.rect().topLeft())
        shown = shown.copy(origin.x(), origin.y(), view.width(), view.height())
        full = view.grab().toImage().convertToFormat(shown.format())
        assert shown == full

    def test_rows_within_the_cut_grid_keep_the_finished_part(self, step):
        self._tick(step)
        s = step.series_list[0]
        # Just past a move of the cut: the next ones are a grid step (60 rows) away
        cut = s.drawn.curve._live[0][1]
        for _ in range(80):
            self._tick(step, rows=1)
            if s.drawn.curve._live[0][1] != cut:
                break
        cut = s.drawn.curve._live[0][1]
        paths = self._finished_paths(step)
        newest = []
        for _ in range(5):
            self._tick(step, rows=1)
            assert s.drawn.curve._live[0][1] == cut
            assert self._finished_paths(step) == paths
            newest.append(float(s.drawn.curve.getData()[0][-1]))
        assert newest == sorted(set(newest))  # each new row drawn

    def test_the_finished_part_moves_with_the_cut_grid(self, step):
        self._tick(step)
        s = step.series_list[0]
        cut, k = s.drawn.curve._live[0][1], s.drawn.curve.live_points()
        paths = self._finished_paths(step)
        grid_rows = int(step.view_duration * 0.02 * 1e9 / self.SPACING_NS)
        self._tick(step, rows=grid_rows)
        assert s.drawn.curve._live[0][1] > cut and s.drawn.curve.live_points() > k
        assert all(a is not b for a, b in zip(self._finished_paths(step), paths))

    def test_a_step_draws_the_finished_part_again(self, step):
        self._tick(step)
        # The view ends just before now (less the data latency): the next redraw steps
        anchor_s = (step.gui_context.registry.now_ns() - step.data_update_interval_ns) / 1e9
        step.series_list[0].drawn.plot_item.setXRange(anchor_s - 60.05, anchor_s - 0.05, padding=0)
        paths = self._finished_paths(step)
        first_view = step._current_view_range_s()
        self._tick(step)
        assert step._current_view_range_s() != first_view
        assert all(a is not b for a, b in zip(self._finished_paths(step), paths))

    def test_a_new_window_length_draws_the_finished_part_again(self, step):
        self._tick(step)
        paths = self._finished_paths(step)
        step.duration_combo.setCurrentText("30s")
        self._tick(step)
        assert all(a is not b for a, b in zip(self._finished_paths(step), paths))
        assert all(s.drawn.curve._live[0][0][1] - s.drawn.curve._live[0][0][0] < 31 for s in step.series_list)

    def test_an_earlier_point_that_changed_draws_the_finished_part_again(self, step):
        """Whatever changes a point before the cut (here: values rewritten in the pyramid) shows as
        a render that starts differently."""
        self._tick(step)
        s = step.series_list[0]
        paths = self._finished_paths(step)
        history = step.histories[step.module]
        assert s._drawn_kind == plotter_module.SOURCE_PYRAMID
        with history.lock:
            pyramid = history.pyramid
            for values in (pyramid.mn, pyramid.mx, pyramid.first, pyramid.last):
                values[:, s.index] += 1000.0
            history.version += 1
        self._tick(step, rows=0)
        assert self._finished_paths(step)[0] is not paths[0]
        assert s.drawn.curve.getData()[1].min() > 900.0

    def test_a_backfill_into_the_view_draws_the_finished_part_again(self, step):
        self._tick(step)
        paths = self._finished_paths(step)
        history = step.histories[step.module]
        with history.lock:
            history.history_version += 1  # older rows were loaded
        self._tick(step)
        assert all(a is not b for a, b in zip(self._finished_paths(step), paths))

    def test_a_discrete_series_draws_its_finished_part_again(self, step):
        self._tick(step)
        s = step.series_list[0]
        paths = self._finished_paths(step)
        step.toggle_discrete(s, True)
        self._tick(step)
        assert self._finished_paths(step)[0] is not paths[0]
        assert s.drawn.curve._live[0][0][4] is True

    def test_clear_draws_the_curves_whole_until_rows_after_it_fill_a_cut(self, step):
        self._tick(step)
        step.clear()
        assert not any(s.drawn.curve.live_points() for s in step.series_list)
        self._tick(step, rows=400)
        assert all(s.drawn.curve.live_points() for s in step.series_list)
        floor_s = step._clear_floor_ns[step.module] / 1e9
        assert step.series_list[0].drawn.curve.getData()[0][0] >= floor_s - 1.0

    def test_a_new_session_draws_the_curves_whole(self, step, registry):
        self._tick(step)
        registry.rotate_session()
        step.apply_updates(force=True)
        assert not any(s.drawn.curve.live_points() for s in step.series_list)

    def test_a_scroll_draws_the_curves_whole(self, step):
        self._tick(step)
        assert all(s.drawn.curve.live_points() for s in step.series_list)
        step.set_follow_mode("scroll")
        self._tick(step)
        for s in step.series_list:
            assert not s.drawn.curve.live_points()
            assert len(s.drawn.curve.getData()[0]) > 100
        step.set_follow_mode("step")
        self._tick(step)
        assert all(s.drawn.curve.live_points() for s in step.series_list)

    def test_replay_draws_the_curves_whole(self, step, registry):
        self._tick(step)
        clock = registry.playback_clock
        clock.tick(registry.now_ns())
        clock.enter_replay(step._newest_ns - 3_000_000_000)
        step.apply_updates(force=True)
        for s in step.series_list:
            assert not s.drawn.curve.live_points()
            assert len(s.drawn.curve.getData()[0]) > 0

    def test_not_following_draws_the_curves_whole(self, step):
        self._tick(step)
        step.set_autoscroll(False)
        newest_s = step._newest_ns / 1e9
        step.series_list[0].drawn.plot_item.setXRange(newest_s - 5.0, newest_s + 1.0, padding=0)
        step.backend._on_main_plot_range_changed()
        assert not any(s.drawn.curve.live_points() for s in step.series_list)

    def test_one_legend_entry_per_series(self, step):
        self._tick(step)
        legend = step.series_list[0].drawn.plot_item.legend
        assert legend is not None
        assert [label.text for _, label in legend.items] == [s.name for s in step.series_list]

    def test_a_legend_click_repaints_its_eye_icon(self, step):
        """The sample paints its eye icon from the curve's visibility: without its own update() the old icon stayed
        until the view moved."""
        self._tick(step)
        sample, label = step.series_list[0].drawn.plot_item.legend.items[0]
        repaints = []
        sample.update = lambda *a: repaints.append(a)

        class Click:
            def __init__(self, button):
                self._button = button
                self.accepted = None

            def button(self):
                return self._button

            def accept(self):
                self.accepted = True

            def ignore(self):
                self.accepted = False

        s = step.series_list[0]
        left = Click(Qt.MouseButton.LeftButton)
        label.mouseClickEvent(left)
        assert left.accepted and not s.visible and not s.drawn.curve.isVisible()
        assert repaints

        right = Click(Qt.MouseButton.RightButton)
        sample.mouseClickEvent(right)
        assert right.accepted is False and not s.visible

        sample.mouseClickEvent(Click(Qt.MouseButton.LeftButton))
        assert s.visible and len(repaints) == 2

    def test_hiding_a_series_hides_its_curve(self, step):
        self._tick(step)
        s = step.series_list[0]
        step.toggle_series(s, False)
        assert not s.drawn.curve.isVisible()
        step.toggle_series(s, True)
        assert s.drawn.curve.isVisible()
        self._tick(step)
        assert s.drawn.curve.live_points()

    def test_split_plots_keep_a_finished_part_in_each_plot(self, step):
        step.set_split_mode(True)
        self._tick(step)
        assert len({s.drawn.plot_item for s in step.series_list}) == 2
        assert all(s.drawn.curve.live_points() for s in step.series_list)
        # Back to one plot: the rebuilt curves start whole and keep a finished part again
        step.set_split_mode(False)
        self._tick(step)
        assert all(s.drawn.curve.live_points() for s in step.series_list)


class TestRendererInterface:
    """The plotter talks to its renderer only through PlotRenderer, so each renderer class must
    have every member of it (a missing one shows only once that renderer draws)."""

    @pytest.mark.parametrize("name", plot_renderer.RENDERERS)
    def test_each_renderer_has_every_member(self, name):
        cls = plot_renderer.renderer_class(name)
        members = {n for n in vars(plot_renderer.PlotRenderer) if not n.startswith("_")}
        members |= set(plot_renderer.PlotRenderer.__annotations__)
        members.discard("error")  # an instance attribute of the GPU canvas
        assert members
        assert sorted(n for n in members if not hasattr(cls, n)) == []
        assert cls.name == name
