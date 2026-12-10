# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""TelemetryHistoryStore (core/telemetry_history.py, wiki:plans/plot-history-pyramid.md phase 1):
the shared per-module raw ring, its worker pass, the lock between the worker and a plot's render,
and the whole chain from a real source to a drawn plot."""

import json
import threading
import time

import numpy as np
import pytest

import blinkview.core.telemetry_history as history_module
from blinkview.core import dtypes
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.task_manager import TaskManager
from blinkview.core.telemetry_history import TelemetryHistoryStore
from blinkview.ops.telemetry import PLOT_INTERPOLATION_MODE_LINEAR, nb_slice_and_downsample
from tests.fakes.real_registry import make_real_gui_context, make_real_registry

BASE_NS = 1_700_000_000_000_000_000
SPACING_NS = 1_000


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "telemetry_history_test")
    yield reg
    reg.stop()


@pytest.fixture
def module(registry):
    device = registry.id_registry.get_device("board")
    return device.get_module("cells")


def _push(registry, module, first, count, channels=2, message=None):
    """Rows `first`..`first + count - 1`: row k at BASE_NS + k * SPACING_NS, every channel = k."""
    device = registry.id_registry.get_device("board")
    src = registry.system_ctx.array_pool.create(
        PooledLogBatch, count, max(4096, count * 16 * channels), has_levels=True, has_modules=True, has_devices=True
    )
    with src:
        for k in range(first, first + count):
            ts = BASE_NS + k * SPACING_NS
            text = message if message is not None else " ".join([f"{float(k)}"] * channels)
            src.insert_any(ts, ts, text.encode("ascii"), level=0, module=module.id, device=device.id)
        registry.central.log_pool.batch_append(src)


def _store(registry, max_points=50_000, generation=None):
    return TelemetryHistoryStore(
        registry.central.log_pool,
        registry.system_ctx.array_pool,
        max_points=max_points,
        generation_fn=(lambda: generation[0]) if generation is not None else (lambda: 0),
    )


def _rows(history, floor_ns=0):
    with history.lock:
        b = history.bundle(floor_ns)
        end = b.data_start + b.data_size
        return b.x_data_int64[b.data_start : end].copy(), b.y_data[b.data_start : end, :].copy()


class TestAcquireRelease:
    def test_one_entry_per_module_shared_by_every_holder(self, registry, module):
        store = _store(registry)
        first = store.acquire(module.id)
        assert store.acquire(module.id) is first
        assert store.held_module_ids() == [module.id]

    def test_the_last_release_drops_the_history(self, registry, module):
        store = _store(registry)
        first = store.acquire(module.id)
        store.acquire(module.id)
        store.release(first)
        assert store.held_module_ids() == [module.id]
        store.release(first)
        assert store.held_module_ids() == []
        assert store.acquire(module.id) is not first

    def test_a_release_too_many_is_ignored(self, registry, module):
        store = _store(registry)
        history = store.acquire(module.id)
        store.release(history)
        store.release(history)
        again = store.acquire(module.id)
        store.release(history)  # the dropped entry: must not release the new one
        assert store.held_module_ids() == [module.id]
        assert again.ref_count == 1


class TestPoll:
    def test_discovers_the_channels_and_fills_the_ring(self, registry, module):
        _push(registry, module, 0, 10)
        store = _store(registry)
        history = store.acquire(module.id)
        assert history.num_channels == 0

        store.poll()

        assert history.num_channels == 2
        times, values = _rows(history)
        assert times.tolist() == [BASE_NS + k * SPACING_NS for k in range(10)]
        assert values[:, 0].tolist() == [float(k) for k in range(10)]
        assert values[:, 1].tolist() == [float(k) for k in range(10)]
        assert history.version > 0

    def test_new_rows_are_appended_and_bump_the_version(self, registry, module):
        _push(registry, module, 0, 5)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        version = history.version

        store.poll()
        assert history.version == version  # nothing new: no fold

        _push(registry, module, 5, 3)
        store.poll()
        assert history.version > version
        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(8)]

    def test_rows_of_other_modules_are_not_folded(self, registry, module):
        other = registry.id_registry.get_device("board").get_module("other")
        _push(registry, module, 0, 4)
        _push(registry, other, 100, 4)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        assert _rows(history)[1][:, 0].tolist() == [0.0, 1.0, 2.0, 3.0]

    def test_the_ring_keeps_the_newest_max_points(self, registry, module):
        store = _store(registry, max_points=8)
        history = store.acquire(module.id)
        _push(registry, module, 0, 5)
        store.poll()
        for first in (5, 10, 15):  # wraps the ring several times, in pieces
            _push(registry, module, first, 5)
            store.poll()
        assert _rows(history)[1][:, 0].tolist() == [float(k) for k in range(12, 20)]
        assert history.newest_ns() == BASE_NS + 19 * SPACING_NS

    def test_a_module_without_numeric_rows_has_no_channels_and_is_retried_later(self, registry, module, monkeypatch):
        _push(registry, module, 0, 3, message="hello")
        store = _store(registry)
        history = store.acquire(module.id)
        calls = []
        real_anchor = history_module.get_telemetry_anchor

        def counting_anchor(*args, **kwargs):
            calls.append(1)
            return real_anchor(*args, **kwargs)

        monkeypatch.setattr(history_module, "get_telemetry_anchor", counting_anchor)
        store.poll()
        store.poll()
        assert history.num_channels == 0
        assert len(calls) == 1  # the second pass is inside the retry interval

        history.next_discovery_ns = 0
        _push(registry, module, 3, 2)
        store.poll()
        assert history.num_channels == 2

    def test_a_backlog_is_folded_in_chunks_with_the_same_result(self, registry, module, monkeypatch):
        _push(registry, module, 0, 1000)
        whole = _store(registry, max_points=600)
        whole_history = whole.acquire(module.id)
        whole.poll()

        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 64)
        chunked = _store(registry, max_points=600)
        chunked_history = chunked.acquire(module.id)
        chunked.poll()

        assert chunked_history.version > whole_history.version  # one fold per chunk
        for a, b in zip(_rows(whole_history), _rows(chunked_history)):
            np.testing.assert_array_equal(a, b)
        assert _rows(chunked_history)[1][:, 0].tolist() == [float(k) for k in range(400, 1000)]

    def test_a_fetch_error_is_logged_once_and_the_pass_goes_on(self, registry, module, monkeypatch):
        other = registry.id_registry.get_device("board").get_module("other")
        _push(registry, module, 0, 3)
        _push(registry, other, 0, 3)
        logged = []

        class Logger:
            def exception(self, fmt, *args, exc=None):
                logged.append(exc)

        store = _store(registry)
        store.logger = Logger()
        broken = store.acquire(module.id)
        fine = store.acquire(other.id)
        real_feed = store._feed

        def feed(entry, latest_seq):
            if entry is broken:
                raise RuntimeError("boom")
            real_feed(entry, latest_seq)

        monkeypatch.setattr(store, "_feed", feed)
        store.poll()
        store.poll()

        assert len(logged) == 1
        assert fine.num_channels == 2


class TestSessionRotation:
    def test_a_new_generation_empties_the_ring_and_refills_it_from_the_new_session(self, registry, module):
        generation = [0]
        _push(registry, module, 0, 5)
        store = _store(registry, generation=generation)
        history = store.acquire(module.id)
        store.poll()
        assert history.generation == 0

        registry.central.rotate_session()
        _push(registry, module, 50, 2)
        generation[0] = 1
        store.poll()

        assert history.generation == 1
        assert _rows(history)[1][:, 0].tolist() == [50.0, 51.0]


class TestBundleFloor:
    def test_a_floor_skips_the_older_rows(self, registry, module):
        _push(registry, module, 0, 10)
        store = _store(registry)
        history = store.acquire(module.id)
        store.poll()
        times, values = _rows(history, floor_ns=BASE_NS + 6 * SPACING_NS)
        assert values[:, 0].tolist() == [6.0, 7.0, 8.0, 9.0]
        assert _rows(history, floor_ns=BASE_NS + 10 * SPACING_NS)[0].size == 0


class TestWorker:
    def test_the_periodic_worker_fills_a_held_module_and_stops(self, registry, module):
        tasks = TaskManager(max_workers=1)
        store = _store(registry)
        try:
            history = store.acquire(module.id)
            store.start(tasks, interval_s=0.01)
            _push(registry, module, 0, 4)
            deadline = time.monotonic() + 5
            while history.size < 4 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert history.size == 4

            store.stop()
            _push(registry, module, 4, 4)
            time.sleep(0.1)
            assert history.size == 4
        finally:
            store.stop()
            tasks.shutdown()


class TestConcurrentFoldAndRender:
    def test_a_reader_rendering_in_a_loop_never_sees_a_torn_ring(self, registry, module, monkeypatch):
        """The worker folds while a reader renders under the lock, as a plot does. Every row k
        holds k in both channels at BASE_NS + k * SPACING_NS: any row mixing two writes, or a
        head/size that doesn't match the data, breaks one of the checks."""
        monkeypatch.setattr(history_module, "FOLD_CHUNK_ROWS", 97)  # many short holds
        store = _store(registry, max_points=4096)
        history = store.acquire(module.id)
        tasks = TaskManager(max_workers=1)
        store.start(tasks, interval_s=0.002)

        stop = threading.Event()
        written = [0]

        def writer():
            k = 0
            while not stop.is_set():
                _push(registry, module, k, 500)
                k += 500
                written[0] = k
                time.sleep(0.001)

        out_x = np.zeros(4096, dtype=dtypes.PLOT_TS_TYPE)
        out_y = np.zeros(4096, dtype=dtypes.PLOT_VAL_TYPE)
        renders = 0
        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if history.num_channels == 0:
                    time.sleep(0.001)
                    continue
                with history.lock:
                    bundle = history.bundle()
                    end = bundle.data_start + bundle.data_size
                    times = bundle.x_data_int64[bundle.data_start : end].copy()
                    values = bundle.y_data[bundle.data_start : end, :].copy()
                    t_min = (BASE_NS + int(times[0] - BASE_NS) // 2) / 1e9 if times.size else 0.0
                    t_max = (BASE_NS + written[0] * SPACING_NS) / 1e9
                    n, y_min, y_max = nb_slice_and_downsample(
                        bundle, 0, out_x, out_y, t_min, t_max, 300, PLOT_INTERPOLATION_MODE_LINEAR
                    )
                if times.size == 0:
                    continue
                renders += 1
                k = (times - BASE_NS) // SPACING_NS
                assert np.all(np.diff(k) > 0), "rows out of order inside the ring"
                np.testing.assert_array_equal(values[:, 0], k.astype(np.float64))
                np.testing.assert_array_equal(values[:, 1], values[:, 0])
                if n:
                    assert values[0, 0] <= y_min <= y_max <= values[-1, 0]
        finally:
            stop.set()
            thread.join(5)
            store.stop()
            tasks.shutdown()

        assert renders > 50
        assert history.version > 50


def _write_e2e_profile(tmp_path, log_file):
    (tmp_path / "test_config.json").write_text(
        json.dumps(
            {
                "version": "0.2",
                "sources": {
                    "src_file": {
                        "enabled": True,
                        "type": "file_tail",
                        "name": "file",
                        "file_path": str(log_file),
                        "from_start": True,
                        "poll_interval": 20,
                        "delay": 20,
                    },
                },
                "pipelines": {
                    "pipe_app": {
                        "enabled": True,
                        "type": "serial_default",
                        "name": "demo",
                        "sources_": ["src_file"],
                        "delay": 20,
                        "frame_parser": {"type": "default", "steps": [{"type": "module_name_normalizer"}]},
                    },
                },
                "plugins": {},
                "reorder": {"enabled": True, "type": "default"},
                "central": {"enabled": True, "type": "default"},
            }
        )
    )


def test_end_to_end_source_to_drawn_plot(qapp, qtbot, tmp_path):
    """A file_tail source -> a parsing pipeline -> central storage -> the store's periodic worker
    (the registry is started) -> the shared ring -> a TelemetryPlotter's curves."""
    from blinkview.ui.widgets.plotter import TelemetryPlotter

    log_file = tmp_path / "app.log"
    lines = [f"sensor: {float(k)} {float(2 * k)}" for k in range(20)]
    # The first line only lines up the pipeline's start resync.
    log_file.write_bytes(("prime\n" + "\n".join(lines) + "\n").encode())
    _write_e2e_profile(tmp_path, log_file)

    reg = make_real_registry(tmp_path, "telemetry_history_e2e", start=True)
    try:
        module = reg.id_registry.get_device("demo").get_module("sensor")
        plotter = TelemetryPlotter(make_real_gui_context(reg))
        qtbot.addWidget(plotter)
        plotter.resize(800, 600)
        plotter.modules = [module]
        plotter.show()
        qtbot.waitExposed(plotter)

        def drawn(series_index):
            series = plotter.series_list[series_index]
            _, y = series.overview_curve.getData()
            return [] if y is None else sorted(set(y.tolist()))

        def all_drawn():
            plotter.apply_updates(force=True)
            return len(plotter.series_list) == 2 and len(drawn(0)) == 20

        qtbot.waitUntil(all_drawn, timeout=15_000)
        assert drawn(0) == [float(k) for k in range(20)]
        assert drawn(1) == [float(2 * k) for k in range(20)]
        assert plotter.histories[module] is reg.telemetry_history.acquire(module.id)
        reg.telemetry_history.release(plotter.histories[module])

        plotter.close()
        assert reg.telemetry_history.held_module_ids() == []
    finally:
        reg.stop()
