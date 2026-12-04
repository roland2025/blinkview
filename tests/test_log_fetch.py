# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from types import SimpleNamespace

import numpy as np
import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.dtypes import LEVEL_TYPE, SEQ_NONE
from blinkview.core.id_registry.registry import IDRegistry
from blinkview.core.log_fetch import LogRowTextFetcher, LogSegmentScanner, LogTextFetcher
from blinkview.core.types.formatting import FormattingConfig
from blinkview.ui.widgets.module_filter_table import TempLogFilter
from blinkview.utils.log_filter import LogFilter
from blinkview.utils.log_level import LogLevel
from tests.fakes.devices import esp32_wifi
from tests.fakes.log_bundle import make_log_bundle as make_bundle
from tests.fakes.log_pool import FakeIndicesHandle, FakeLogPool, FakeSegment


def _permissive_sidebar():
    return False, np.zeros(0, dtype=np.uint8)


def make_scanner(id_registry, log_pool, log_filter, *, show_hidden=True):
    return LogSegmentScanner(
        id_registry,
        lambda: log_pool,
        log_filter,
        get_sidebar_filter=_permissive_sidebar,
        get_show_hidden=lambda: show_hidden,
    )


class RecordingConsumer:
    """Trivial consume callback recording each (segment, matched_seqs) call, for scan-mechanics
    tests that don't care about a real terminal format."""

    def __init__(self):
        self.calls = []

    def __call__(self, segment, indices_array, match_count):
        seqs = segment.bundle.sequences[indices_array[:match_count]].copy()
        self.calls.append((segment, seqs))

    @property
    def all_seqs(self):
        return [int(s) for _, seqs in self.calls for s in seqs]


class TestScanTail:
    def test_basic_match_chronological_order_and_watermark(self, id_registry, log_filter):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=[1, 2, 3],
            devices=[device.id] * 3,
            levels=[LogLevel.INFO.value] * 3,
            modules=[module.id] * 3,
            sequences=[1, 2, 3],
            messages=["a", "b", "c"],
        )
        pool = FakeLogPool(latest_seq=3, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter)

        consumer = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=consumer)

        assert result.total_new_rows == 3
        assert result.reached_live_edge is True
        assert result.highest_seq_seen == 3
        # consume is invoked in scan order (newest segment/row block first); within a single
        # segment's match_count the kernel itself yields chronological (ascending seq) order.
        assert consumer.all_seqs == [1, 2, 3]

    def test_no_new_data_past_watermark_scans_nothing(self, id_registry, log_filter):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=[1, 2, 3],
            devices=[device.id] * 3,
            levels=[LogLevel.INFO.value] * 3,
            modules=[module.id] * 3,
            sequences=[1, 2, 3],
            messages=["a", "b", "c"],
        )
        pool = FakeLogPool(latest_seq=3, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter)

        result = scanner.scan_tail(start_seq=3, max_rows=10, consume=RecordingConsumer())

        assert result.total_new_rows == 0
        assert result.highest_seq_seen == 3  # unchanged watermark: no segment passed the check

    def test_capped_by_max_rows_reports_not_reached_live_edge(self, id_registry, log_filter):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=list(range(10)),
            devices=[device.id] * 10,
            levels=[LogLevel.INFO.value] * 10,
            modules=[module.id] * 10,
            sequences=list(range(1, 11)),
            messages=[f"m{i}" for i in range(10)],
        )
        pool = FakeLogPool(latest_seq=10, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter)

        consumer = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=4, consume=consumer)

        assert result.total_new_rows == 4
        assert result.reached_live_edge is False
        # The newest 4 rows should be kept (a live tail keeps the newest matches under a cap).
        assert consumer.all_seqs == [7, 8, 9, 10]

    def test_kv_and_text_filter_are_applied(self, id_registry, log_filter):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=[1, 2, 3],
            devices=[device.id] * 3,
            levels=[LogLevel.INFO.value] * 3,
            modules=[module.id] * 3,
            sequences=[1, 2, 3],
            messages=["status=ok id=1", "status=fail id=2", "status=ok id=3"],
        )
        pool = FakeLogPool(latest_seq=3, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter)

        log_filter.set_kv_filter("status=ok")
        consumer = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=consumer)

        assert result.total_new_rows == 2
        assert consumer.all_seqs == [1, 3]

    def test_module_filter_with_descendant_expansion(self, id_registry):
        device = id_registry.get_device("esp32")
        wifi = device.get_module("wifi")
        ble = device.get_module("ble")

        log_filter = LogFilter(id_registry, log_level=LogLevel.ALL.name_conf, filtered_module=wifi)
        bundle = make_bundle(
            timestamps=[1, 2],
            devices=[device.id, device.id],
            levels=[LogLevel.INFO.value, LogLevel.INFO.value],
            modules=[wifi.id, ble.id],
            sequences=[1, 2],
            messages=["wifi log", "ble log"],
        )
        pool = FakeLogPool(latest_seq=2, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter)

        consumer = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=consumer)

        assert result.total_new_rows == 1
        assert consumer.all_seqs == [1]

    def test_permissive_sidebar_and_show_hidden_degenerates_to_flat_level_mask(self, id_registry):
        """Protects the ConsoleSubscriber migration's equivalence claim: get_sidebar_filter
        always (False, empty) + get_show_hidden always True must reduce to a flat
        level-threshold-only mask, matching ConsoleSubscriber's original
        np.full(mod_count, log_level) one-liner."""
        device, module = esp32_wifi(id_registry)
        log_filter = LogFilter(id_registry, log_level=LogLevel.WARN.name_conf)
        bundle = make_bundle(
            timestamps=[1, 2],
            devices=[device.id, device.id],
            levels=[LogLevel.INFO.value, LogLevel.WARN.value],
            modules=[module.id, module.id],
            sequences=[1, 2],
            messages=["info", "warn"],
        )
        pool = FakeLogPool(latest_seq=2, segments=[FakeSegment(bundle)])
        scanner = make_scanner(id_registry, pool, log_filter, show_hidden=True)

        mod_count = scanner.ensure_effective_mask()
        expected = np.full(mod_count, LEVEL_TYPE(log_filter.log_level.value), dtype=LEVEL_TYPE)
        assert np.array_equal(scanner._effective_mask, expected)

        consumer = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=consumer)
        assert result.total_new_rows == 1  # only the WARN row passes a WARN threshold
        assert consumer.all_seqs == [2]


class _ModuleArrivesMidScanPool(FakeLogPool):
    """Holds one row of a known module. When the scan takes its snapshot, i.e. after the scanner
    baked its effective mask, a new module registers and two more rows land: what a concurrent
    ingest does when a scan runs longer than the reorder delay."""

    def __init__(self, id_registry, device, known_module, mid_append=False):
        super().__init__(latest_seq=1, segments=[FakeSegment(self._bundle(device, [known_module.id]))])
        self.id_registry = id_registry
        self.device = device
        self.known_module = known_module
        self.new_module = None
        # Caught mid-append: the rows are in the segment, but its cached last sequence and the
        # pool's latest sequence still describe the one-row segment.
        self.mid_append = mid_append

    @staticmethod
    def _bundle(device, modules):
        n = len(modules)
        return make_bundle(
            timestamps=list(range(1, n + 1)),
            devices=[device.id] * n,
            levels=[LogLevel.INFO.value] * n,
            modules=modules,
            sequences=list(range(1, n + 1)),
            messages=["known a", "late module", "known b"][:n],
        )

    def _land_new_module(self):
        if self.new_module is not None:
            return
        # Enough new modules that the newest id lands well past the baked mask's end.
        for i in range(64):
            self.new_module = self.device.get_module(f"late{i}")
        modules = [self.known_module.id, self.new_module.id, self.known_module.id]
        segment = FakeSegment(self._bundle(self.device, modules))
        if self.mid_append:
            segment.last_sequence_id = 1
        else:
            self._latest_seq = 3
        self._segments = [segment]

    def finish_append(self):
        for segment in self._segments:
            segment.last_sequence_id = int(segment.bundle.sequences[segment.size - 1])
        self._latest_seq = 3

    def get_reversed_snapshot_since(self, last_known_seq):
        self._land_new_module()
        return super().get_reversed_snapshot_since(last_known_seq)

    def get_reversed_snapshot(self):
        self._land_new_module()
        return super().get_reversed_snapshot()

    def get_snapshot(self):
        self._land_new_module()
        return super().get_snapshot()


def test_scan_tail_over_a_pool_without_rows_advances_to_its_latest_sequence(id_registry, log_filter):
    # A cleared or fully evicted pool keeps its sequence; a watermark left behind it would make a
    # caller rescan on every tick.
    scanner = make_scanner(id_registry, FakeLogPool(latest_seq=5), log_filter)

    result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=RecordingConsumer())

    assert result.highest_seq_seen == 5


class TestModuleNewerThanMask:
    """A module registered after ensure_effective_mask has no slot in the mask. A scan stops at the
    newest row stored before the bake, so it neither reads past the mask's end nor hides rows a
    caller's watermark then moves past for good."""

    def _setup(self, id_registry, log_filter, mid_append=False):
        device, module = esp32_wifi(id_registry)
        pool = _ModuleArrivesMidScanPool(id_registry, device, module, mid_append)
        scanner = make_scanner(id_registry, pool, log_filter)
        return scanner, pool

    def test_incremental_scan_tail_delivers_every_row_once(self, id_registry, log_filter):
        scanner, pool = self._setup(id_registry, log_filter)

        first = RecordingConsumer()
        result = scanner.scan_tail(start_seq=SEQ_NONE, max_rows=10, consume=first)
        assert pool.new_module.id >= len(scanner.effective_mask)
        assert first.all_seqs == [1]
        assert result.highest_seq_seen == 1

        second = RecordingConsumer()
        scanner.scan_tail(start_seq=result.highest_seq_seen, max_rows=10, consume=second)
        assert second.all_seqs == [2, 3]

    @pytest.mark.parametrize("mid_append", [False, True], ids=["appended", "mid_append"])
    def test_history_paging_forward_delivers_every_row_once(self, id_registry, log_filter, mid_append):
        scanner, pool = self._setup(id_registry, log_filter, mid_append)

        after = RecordingConsumer()
        result = scanner.scan_history_window(
            before_cap=10, after_cap=10, consume_before=RecordingConsumer(), consume_after=after
        )
        assert pool.new_module.id >= len(scanner.effective_mask)
        assert after.all_seqs == [1]
        assert result.newest_seq == 1

        pool.finish_append()

        after = RecordingConsumer()
        scanner.scan_history_window(
            anchor_seq=result.newest_seq + 1,
            before_cap=10,
            after_cap=10,
            consume_before=RecordingConsumer(),
            consume_after=after,
        )
        assert after.all_seqs == [2, 3]


class TestScanHistoryWindow:
    def _make_scanner(self, id_registry, log_filter, count=20):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=list(range(count)),
            devices=[device.id] * count,
            levels=[LogLevel.INFO.value] * count,
            modules=[module.id] * count,
            sequences=list(range(1, count + 1)),
            messages=[f"m{i}" for i in range(count)],
        )
        pool = FakeLogPool(latest_seq=count, segments=[FakeSegment(bundle)])
        return make_scanner(id_registry, pool, log_filter)

    def test_seq_anchor_before_after_and_reached_start(self, id_registry, log_filter):
        scanner = self._make_scanner(id_registry, log_filter, count=20)

        before = RecordingConsumer()
        after = RecordingConsumer()
        result = scanner.scan_history_window(
            anchor_seq=10, before_cap=500, after_cap=500, consume_before=before, consume_after=after
        )

        assert result.before_count == 9  # seqs 1..9
        assert result.after_count == 11  # seqs 10..20
        assert result.oldest_seq == 1
        assert result.newest_seq == 20
        assert result.reached_start is True
        # segment_filter_reversed scans newest-to-oldest internally but already yields
        # chronological (ascending) order per segment/call - with a single segment here, both
        # "before" and "after" consumer calls see ascending seqs; multi-segment ordering is what
        # the caller's own batch-list-reversal (LogTextFetcher) handles.
        assert before.all_seqs == list(range(1, 10))
        assert after.all_seqs == list(range(10, 21))

    def test_ts_anchor_asymmetric_inclusive_bounds(self, id_registry, log_filter):
        scanner = self._make_scanner(id_registry, log_filter, count=10)

        before = RecordingConsumer()
        after = RecordingConsumer()
        # timestamps equal row index (0..9); anchor at ts=5 should exclude seq for ts=5 from
        # "before" and include it in "after".
        result = scanner.scan_history_window(
            anchor_ts=5, before_cap=500, after_cap=500, consume_before=before, consume_after=after
        )

        assert 6 not in before.all_seqs  # seq for ts=5 is 6 (seqs are 1-indexed)
        assert 6 in after.all_seqs

    def test_reached_start_false_when_full_page_within_one_segment(self, id_registry, log_filter):
        scanner = self._make_scanner(id_registry, log_filter, count=20)

        before = RecordingConsumer()
        after = RecordingConsumer()
        result = scanner.scan_history_window(
            anchor_seq=10, before_cap=3, after_cap=3, consume_before=before, consume_after=after
        )

        assert result.before_count == 3
        assert result.reached_start is False  # hit quota exactly - must not falsely claim start


class TestLogTextFetcher:
    def _make_fetcher(self, id_registry, array_pool, log_pool, log_filter):
        scanner = make_scanner(id_registry, log_pool, log_filter)
        return LogTextFetcher(scanner, array_pool, tables_provider=id_registry.bundle)

    def test_fetch_live_tail_produces_chronological_formatted_text(self, id_registry, array_pool, log_filter):
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=[1, 2, 3],
            devices=[device.id] * 3,
            levels=[LogLevel.INFO.value] * 3,
            modules=[module.id] * 3,
            sequences=[1, 2, 3],
            messages=["first", "second", "third"],
        )
        pool = FakeLogPool(latest_seq=3, segments=[FakeSegment(bundle)])
        fetcher = self._make_fetcher(id_registry, array_pool, pool, log_filter)

        format_cfg = FormattingConfig(True, True, True, True)
        result = fetcher.fetch_live_tail(max_rows=10, format_cfg=format_cfg, tz_offset_sec=0)

        assert result.total_new_rows == 3
        assert list(result.seqs) == [1, 2, 3]
        lines = [ln for ln in result.text.split("\n") if ln]
        assert len(lines) == 3
        assert "first" in lines[0]
        assert "second" in lines[1]
        assert "third" in lines[2]
        assert fetcher.latest_seq_seen == 3

    @pytest.mark.parametrize("fetcher_type", [LogTextFetcher, LogRowTextFetcher])
    def test_a_module_registered_before_the_scan_bound_prints_its_name(
        self, id_registry, array_pool, log_filter, fetcher_type
    ):
        """The fetcher is set up, then a module registers and its row is stored, then the scan
        reads its bound: the row is in the scan, so its module must be in the name tables."""
        device, module = esp32_wifi(id_registry)

        class ModuleArrivesBeforeTheBound(FakeLogPool):
            def latest_sequence(self):
                if self._latest_seq == 1:
                    late = device.get_module("late")
                    bundle = make_bundle(
                        timestamps=[1, 2],
                        devices=[device.id] * 2,
                        levels=[LogLevel.INFO.value] * 2,
                        modules=[module.id, late.id],
                        sequences=[1, 2],
                        messages=["known", "late row"],
                    )
                    self._segments = [FakeSegment(bundle)]
                    self._latest_seq = 2
                return self._latest_seq

        pool = ModuleArrivesBeforeTheBound(latest_seq=1)
        fetcher = fetcher_type(make_scanner(id_registry, pool, log_filter), array_pool, id_registry.bundle)

        result = fetcher.fetch_live_tail(
            max_rows=10, format_cfg=FormattingConfig(True, True, True, True), tz_offset_sec=0
        )

        late_line = result.text.splitlines()[1]
        assert "late row" in late_line
        assert "late" in late_line.replace("late row", "")
        assert "unknown" not in late_line

    def test_fetch_history_window_spans_before_after_boundary(self, id_registry, array_pool, log_filter):
        device, module = esp32_wifi(id_registry)
        count = 10
        bundle = make_bundle(
            timestamps=list(range(count)),
            devices=[device.id] * count,
            levels=[LogLevel.INFO.value] * count,
            modules=[module.id] * count,
            sequences=list(range(1, count + 1)),
            messages=[f"row{i}" for i in range(count)],
        )
        pool = FakeLogPool(latest_seq=count, segments=[FakeSegment(bundle)])
        fetcher = self._make_fetcher(id_registry, array_pool, pool, log_filter)

        format_cfg = FormattingConfig(True, True, True, True)
        result = fetcher.fetch_history_window(
            anchor_seq=5, before_cap=500, after_cap=500, format_cfg=format_cfg, tz_offset_sec=0
        )

        assert result.before_count == 4
        assert result.after_count == 6
        lines = [ln for ln in result.text.split("\n") if ln]
        assert lines[0].endswith("row0")
        assert lines[-1].endswith("row9")

    def test_chained_live_then_history_agree_on_overlapping_row(self, id_registry, array_pool, log_filter):
        """End-to-end chained scenario: ensure_effective_mask -> fetch_live_tail ->
        fetch_history_window against the same pool/registry, asserting a row visible in the
        live tail also appears correctly in a history window anchored just past it - guards the
        scanner/wrapper split introduced by this refactor (per project convention: a chained
        real-kernel test catches dropped-at-a-seam bugs isolated per-stage tests miss)."""
        device, module = esp32_wifi(id_registry)
        bundle = make_bundle(
            timestamps=[1, 2, 3],
            devices=[device.id] * 3,
            levels=[LogLevel.INFO.value] * 3,
            modules=[module.id] * 3,
            sequences=[1, 2, 3],
            messages=["alpha", "beta", "gamma"],
        )
        pool = FakeLogPool(latest_seq=3, segments=[FakeSegment(bundle)])
        fetcher = self._make_fetcher(id_registry, array_pool, pool, log_filter)

        fetcher.ensure_effective_mask()
        format_cfg = FormattingConfig(True, True, True, True)
        live_result = fetcher.fetch_live_tail(max_rows=10, format_cfg=format_cfg, tz_offset_sec=0)
        assert "beta" in live_result.text

        history_result = fetcher.fetch_history_window(
            anchor_seq=3, before_cap=500, after_cap=500, format_cfg=format_cfg, tz_offset_sec=0
        )
        assert "beta" in history_result.text
        assert history_result.before_count == 2  # seq 1, 2
        assert history_result.after_count == 1  # seq 3 (the anchor)


class FakeWarmupHelper:
    """Duck-typed stand-in for NumbaWarmupHelper exposing only what
    LogSegmentScanner.warmup/LogTextFetcher.warmup touch (registry/log_pool/array_pool/
    floats_mod/warmup_mod) - building a real NumbaWarmupHelper requires a full SystemContext
    (tasks/settings/factories) that isn't needed just to smoke-test these two callbacks."""

    def __init__(self):
        self.array_pool = NumpyArrayPool()
        self.registry = IDRegistry(self.array_pool)
        self.warmup_mod = self.registry.resolve_module("numba.warmup")
        self.floats_mod = self.registry.resolve_module("tool.floats")

        bundle = make_bundle(
            timestamps=[1, 2],
            devices=[0, 0],
            levels=[LogLevel.ALL.value, LogLevel.ALL.value],
            modules=[self.warmup_mod.id, self.floats_mod.id],
            sequences=[1, 2],
            messages=["1.0 2.0", "3.0"],
        )
        self.log_pool = FakeLogPool(latest_seq=2, segments=[FakeSegment(bundle)])


def test_warmup_smoke():
    """Confirms LogSegmentScanner.warmup/LogTextFetcher.warmup run without error against a
    minimal fake NumbaWarmupHelper-shaped environment."""
    helper = FakeWarmupHelper()
    LogSegmentScanner.warmup(helper)
    LogTextFetcher.warmup(helper)


class TestEffectiveMaskRegistrationRace:
    """ensure_effective_mask sizes the mask from module_count() and then reads id lists and the
    sidebar mask, which can already cover a module registered in between."""

    def test_device_tab_skips_a_module_registered_while_its_ids_are_read(self, id_registry, monkeypatch):
        device, module = esp32_wifi(id_registry)
        log_filter = LogFilter(id_registry, allowed_device=device, log_level=LogLevel.ALL.name_conf)
        scanner = make_scanner(id_registry, FakeLogPool(), log_filter)
        original = type(device).get_all_module_ids
        late = []

        def register_first(self):
            # The device registers in its own table before the registry publishes the count.
            if not late:
                late.append(self.get_module("late"))
            return original(self)

        monkeypatch.setattr(type(device), "get_all_module_ids", register_first)
        count = scanner.ensure_effective_mask()

        assert late[0].id >= count
        assert len(scanner.effective_mask) == count
        assert scanner.effective_mask[module.id] == LogLevel.ALL.value

    def test_sidebar_mask_shorter_than_the_module_count_is_padded(self, id_registry):
        device, module = esp32_wifi(id_registry)
        hidden = device.get_module("hidden")
        hidden.set_essential(False)
        synced = module.id + 1  # the sidebar has synced up to and including `module`
        sidebar = np.full(synced, LogLevel.ALL.value, dtype=np.uint8)
        sidebar[module.id] = LogLevel.WARN.value
        log_filter = LogFilter(id_registry, allowed_device=device, log_level=LogLevel.ALL.name_conf)
        scanner = LogSegmentScanner(
            id_registry,
            lambda: FakeLogPool(),
            log_filter,
            get_sidebar_filter=lambda: (True, sidebar),
            get_show_hidden=lambda: False,
        )

        count = scanner.ensure_effective_mask()

        assert hidden.id >= synced
        assert len(scanner.effective_mask) == count
        assert scanner.effective_mask[module.id] == LogLevel.WARN.value
        # Not in the sidebar yet: what the tab shows without one (non-essential, Show Hidden off).
        assert scanner.effective_mask[hidden.id] == LogLevel.OFF.value

    def test_a_module_registered_after_the_sidebar_synced_inherits_its_disabled_device(self, id_registry):
        device, module = esp32_wifi(id_registry)
        log_filter = LogFilter(id_registry, log_level=LogLevel.ALL.name_conf)
        sidebar = TempLogFilter(SimpleNamespace(id_registry=id_registry), log_filter)
        sidebar.enabled = True
        sidebar.set_show_hidden(True)
        sidebar.sync_modules()
        sidebar.set_subtree_enabled(device.root.id, False)
        scanner = LogSegmentScanner(
            id_registry,
            lambda: FakeLogPool(),
            log_filter,
            get_sidebar_filter=sidebar.get_filter,
            get_show_hidden=lambda: True,
            sync_sidebar=sidebar.sync_modules,
        )

        late = device.get_module("late")  # after the sidebar's own sync, before the scan
        scanner.ensure_effective_mask()
        sidebar.sync_modules()  # the sidebar's next sync: same count, so no re-bake follows
        scanner.ensure_effective_mask()

        assert scanner.effective_mask[module.id] == LogLevel.OFF.value
        assert scanner.effective_mask[late.id] == LogLevel.OFF.value
