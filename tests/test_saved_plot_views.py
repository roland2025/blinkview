# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Saved plot views (wiki:plans/saved-plot-views.md): a TelemetryPlotter bound to /plots/<id>
of a real GUI ConfigManager, written to a file under tmp_path - saving, reopening, writing
changes back, following an outside edit, deletion."""

import json

import pytest
import shiboken6

from blinkview.core.config_manager import ConfigManager
from blinkview.ui.utils.config_node_manager import ConfigNodeManager
from blinkview.ui.widgets.plotter import VIEW_SAVE_DELAY_MS, TelemetryPlotter, add_plot_view
from tests.fakes.real_registry import make_real_gui_context, make_real_registry

TIMEOUT_MS = 5_000


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "saved_plot_views_test")
    yield reg
    reg.stop()


@pytest.fixture
def gui_file(tmp_path):
    """A GUI config written before saved plot views existed: no 'plots' key."""
    path = tmp_path / "test.gui.json"
    path.write_text(json.dumps({"watches": {}}))
    return path


@pytest.fixture
def gui_context(registry, gui_file, tmp_path):
    gui_config = ConfigManager(gui_file, tmp_path / "test.gui.autosave.json", {"watches": {}, "plots": {}})
    ctx = make_real_gui_context(registry)
    ctx.set_gui_config_handler(gui_config)
    ctx.set_gui_config_manager(ConfigNodeManager(ctx, gui_config))
    return ctx


@pytest.fixture
def make_plotter(qapp, qtbot, gui_context):
    made = []

    def make(state=None):
        w = TelemetryPlotter(gui_context, state=state)
        w.resize(800, 600)
        made.append(w)
        return w

    yield make
    for w in made:
        if shiboken6.isValid(w):
            w.close()
            shiboken6.delete(w)


def _plots(gui_context):
    return gui_context.gui_config.get_by_path("/plots")


def _on_disk(gui_file):
    return json.loads(gui_file.read_text()).get("plots")


def _ad_hoc_state(registry):
    module = registry.id_registry.get_device("board").get_module("battery")
    return {
        "modules": [module.name_with_device()],
        "is_split": True,
        "view_duration": "5m",
        "show_overview": False,
        "update_freq": "30 Hz",
        "series": [
            {
                "module": "board.battery",
                "index": 0,
                "name": "vbat",
                "color": "#4e79a7",
                "visible": True,
                "is_discrete": False,
            },
            {
                "module": "board.battery",
                "index": 1,
                "name": "soc",
                "color": "#f28e2b",
                "visible": False,
                "is_discrete": True,
            },
        ],
    }


def _bound(qtbot, plotter):
    qtbot.waitUntil(lambda: plotter._view_loaded, timeout=TIMEOUT_MS)
    return plotter


class TestSaveAsView:
    def test_writes_the_setup_into_a_gui_config_without_plots(self, make_plotter, registry, gui_context, gui_file):
        plotter = make_plotter(_ad_hoc_state(registry))

        plotter.save_as_view("Battery").result(timeout=5)

        plot_id = plotter.plot_id
        view = _plots(gui_context)[plot_id]
        assert view["name"] == "Battery"
        assert view["id"] == plot_id
        assert view["is_split"] is True
        assert view["view_duration"] == "5m"
        assert view["update_freq"] == "30 Hz"
        assert [s["name"] for s in view["series"]] == ["vbat", "soc"]
        assert _on_disk(gui_file)[plot_id] == view

    def test_a_second_view_is_added_next_to_the_first(self, make_plotter, registry, gui_context):
        first = make_plotter(_ad_hoc_state(registry))
        first.save_as_view("One").result(timeout=5)
        second = make_plotter(_ad_hoc_state(registry))
        second.save_as_view("Two").result(timeout=5)

        assert sorted(v["name"] for v in _plots(gui_context).values()) == ["One", "Two"]

    def test_binds_the_plot_and_renames_it(self, qtbot, make_plotter, registry):
        plotter = make_plotter(_ad_hoc_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        _bound(qtbot, plotter)

        assert plotter.tab_name == "Plot Battery"
        assert plotter.get_state() == {"tab_name": "Plot Battery", "id": plotter.plot_id}

    def test_an_ad_hoc_plot_never_touches_plots(self, qtbot, make_plotter, registry, gui_context, gui_file):
        plotter = make_plotter(_ad_hoc_state(registry))
        plotter.set_split_mode(False)
        plotter.toggle_discrete(plotter.series_list[0], True)
        qtbot.wait(VIEW_SAVE_DELAY_MS + 100)

        assert _plots(gui_context) is None
        assert _on_disk(gui_file) is None
        assert "modules" in plotter.get_state()


class TestReopen:
    def test_a_view_opened_by_id_gets_its_saved_setup(self, qtbot, make_plotter, registry, gui_context):
        setup = _ad_hoc_state(registry)
        plot_id, write = add_plot_view(gui_context.gui_config, registry.system_ctx.tasks.run_task, "Battery", setup)
        write.result(timeout=5)

        plotter = _bound(qtbot, make_plotter({"tab_name": "Plot Battery", "id": plot_id}))

        assert plotter.is_split is True
        assert plotter.show_overview is False
        assert plotter.duration_combo.currentText() == "5m"
        assert plotter.freq_combo.currentText() == "30 Hz"
        assert plotter.split_action.isChecked() and not plotter.overview_action.isChecked()
        # Saved colors are applied, not the palette's (the old restore() quirk).
        assert [(s.name, s.color, s.visible, s.is_discrete) for s in plotter.series_list] == [
            ("vbat", "#4e79a7", True, False),
            ("soc", "#f28e2b", False, True),
        ]

    def test_a_hand_written_view_with_only_series_gets_its_modules(self, qtbot, make_plotter, registry, gui_context):
        plot_id, write = add_plot_view(
            gui_context.gui_config,
            registry.system_ctx.tasks.run_task,
            "Motor",
            {"series": [{"module": "board.motor", "index": 0, "name": "rpm"}]},
        )
        write.result(timeout=5)

        plotter = _bound(qtbot, make_plotter({"id": plot_id}))

        assert [m.name_with_device() for m in plotter.modules] == ["board.motor"]
        assert plotter.series_list[0].visible is True


class TestDataArrivesLater:
    def test_series_found_in_the_data_are_saved(self, qtbot, make_plotter, registry, gui_context):
        """A view naming only a module (opened before the board logged): once its data
        arrives, the channels found become series, and those are saved with the view."""
        device = registry.id_registry.get_device("board")
        module = device.get_module("cells")
        plot_id, write = add_plot_view(
            gui_context.gui_config, registry.system_ctx.tasks.run_task, "Cells", {"modules": ["board.cells"]}
        )
        write.result(timeout=5)
        plotter = _bound(qtbot, make_plotter({"id": plot_id}))
        assert plotter.series_list == []

        _push_samples(registry, module, device)
        plotter.apply_updates(force=True)
        registry.telemetry_history.poll()  # the worker's pass; the registry isn't started here
        plotter.apply_updates(force=True)

        assert [s.name for s in plotter.series_list] == ["cells 0", "cells 1"]
        qtbot.waitUntil(lambda: len(_plots(gui_context)[plot_id].get("series", [])) == 2, timeout=TIMEOUT_MS)


def _push_samples(registry, module, device, count=20, spacing_ns=100_000_000):
    """Two-channel telemetry rows ('1.0 2.0') for `module`."""
    from blinkview.core.numpy_batch_manager import PooledLogBatch

    base = registry.now_ns()
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, 4096, has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for i in range(count):
            ts = base + i * spacing_ns
            src.insert_any(
                ts, ts, f"{float(i)} {float(2 * i)}".encode("ascii"), level=0, module=module.id, device=device.id
            )
        registry.central.log_pool.batch_append(src)


class TestWriteBack:
    @pytest.fixture
    def bound(self, qtbot, make_plotter, registry):
        plotter = make_plotter(_ad_hoc_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        return _bound(qtbot, plotter)

    def test_a_change_is_written_after_the_debounce(self, qtbot, bound, gui_context):
        bound.toggle_discrete(bound.series_list[0], True)
        assert _plots(gui_context)[bound.plot_id]["series"][0]["is_discrete"] is False  # not yet

        qtbot.waitUntil(
            lambda: _plots(gui_context)[bound.plot_id]["series"][0]["is_discrete"] is True, timeout=TIMEOUT_MS
        )

    def test_several_changes_are_one_write(self, qtbot, bound, monkeypatch):
        sent = []
        original = bound.node.send_config
        monkeypatch.setattr(bound.node, "send_config", lambda config: (sent.append(config), original(config)))

        bound.set_split_mode(False)
        bound.toggle_series(bound.series_list[1], True)
        bound.rename_channel(0, "battery voltage")
        qtbot.wait(VIEW_SAVE_DELAY_MS + 200)

        assert len(sent) == 1
        assert sent[0]["is_split"] is False
        assert [s["name"] for s in sent[0]["series"]] == ["battery voltage", "soc"]

    def test_duration_change_is_saved(self, qtbot, bound, gui_context):
        bound.duration_combo.setCurrentText("10m")

        qtbot.waitUntil(lambda: _plots(gui_context)[bound.plot_id]["view_duration"] == "10m", timeout=TIMEOUT_MS)

    def test_keys_the_plot_does_not_know_are_kept(self, qtbot, bound, gui_context):
        gui_context.gui_config.apply_patch(f"/plots/{bound.plot_id}", [{"op": "add", "path": "/note", "value": "x"}])
        qtbot.waitUntil(lambda: bound.node.config.get("note") == "x", timeout=TIMEOUT_MS)

        bound.set_split_mode(False)
        qtbot.waitUntil(lambda: _plots(gui_context)[bound.plot_id]["is_split"] is False, timeout=TIMEOUT_MS)

        assert _plots(gui_context)[bound.plot_id]["note"] == "x"

    def test_rename_writes_the_name_and_retitles(self, qtbot, bound, gui_context):
        bound.rename_view("Pack")

        qtbot.waitUntil(lambda: _plots(gui_context)[bound.plot_id]["name"] == "Pack", timeout=TIMEOUT_MS)
        assert bound.tab_name == "Plot Pack"

    def test_a_pending_change_is_written_on_close(self, qtbot, bound, gui_context):
        plot_id = bound.plot_id
        bound.set_split_mode(False)
        bound.close()

        qtbot.waitUntil(lambda: _plots(gui_context)[plot_id]["is_split"] is False, timeout=TIMEOUT_MS)


class TestOutsideEdit:
    def test_an_edit_elsewhere_updates_the_open_plot(self, qtbot, make_plotter, registry, gui_context, monkeypatch):
        plotter = make_plotter(_ad_hoc_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        _bound(qtbot, plotter)
        sent = []
        monkeypatch.setattr(plotter.node, "send_config", lambda config: sent.append(config))

        gui_context.gui_config.apply_patch(
            f"/plots/{plotter.plot_id}",
            [
                {"op": "replace", "path": "/view_duration", "value": "30s"},
                {"op": "replace", "path": "/update_freq", "value": "5 Hz"},
                {"op": "replace", "path": "/is_split", "value": False},
                {"op": "replace", "path": "/series/0/name", "value": "pack voltage"},
            ],
        )

        qtbot.waitUntil(lambda: plotter.duration_combo.currentText() == "30s", timeout=TIMEOUT_MS)
        assert plotter.freq_combo.currentText() == "5 Hz"
        assert plotter.is_split is False and not plotter.split_action.isChecked()
        assert plotter.series_list[0].name == "pack voltage"
        qtbot.wait(VIEW_SAVE_DELAY_MS + 100)
        assert sent == []  # applying it is not a change of ours to write back

    def test_deleting_the_view_closes_the_plot(self, qtbot, make_plotter, registry, gui_context):
        plotter = make_plotter(_ad_hoc_state(registry))
        plotter.save_as_view("Battery").result(timeout=5)
        _bound(qtbot, plotter)
        plot_id = plotter.plot_id

        with qtbot.waitSignal(plotter.signal_destroy, timeout=TIMEOUT_MS):
            plotter.node.delete()

        assert plotter.plot_id is None
        qtbot.waitUntil(lambda: plot_id not in (_plots(gui_context) or {}), timeout=TIMEOUT_MS)
