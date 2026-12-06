# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from types import SimpleNamespace

import pytest

from blinkview.core.constants import SysCat
from blinkview.core.logger import PrintLogger
from blinkview.core.pipeline_manager import PipelineManager


class FakeConfigSub:
    def __init__(self):
        self.subscribed = []
        self.unsubscribed = []

    def subscribe(self, path, item):
        self.subscribed.append((path, item))

    def unsubscribe(self, path, item):
        self.unsubscribed.append((path, item))


class FakeTarget:
    """Stand-in for a reorder/central/reference-target component."""

    def __init__(self, name="target"):
        self.name = name
        self.subscribed = []
        self.unsubscribed = []
        self.enabled = True

    def subscribe(self, ref):
        self.subscribed.append(ref)

    def unsubscribe(self, ref):
        self.unsubscribed.append(ref)


class FakeRegistry:
    def __init__(self):
        self.config = FakeConfigSub()
        self.reorder = None
        self.central = FakeTarget("central")
        self._targets = {}

    def logger_creator(self, category, name):
        return lambda: PrintLogger(f"test.{category}.{name}")

    def get_reference_target(self, ref_id):
        return self._targets.get(ref_id)

    def link_referrers(self, item_id, item):
        pass  # covered against the real Registry in test_pipeline_runtime_relink.py


class FakePipeline:
    def __init__(self, config, reference_id=None):
        self.config = config
        self.reference_id = reference_id
        self.enabled = config.get("enabled", False)
        self.sources_ = config.get("sources_", [])
        self.targets_ = config.get("targets_", [])
        self.started = False
        self.stopped = False
        self.cleared_links = False
        self.restarted = False
        self.thread_needs_restart = False
        self.subscribed = []
        self.unsubscribed = []
        self.reader = None
        self.parser = None
        self.applied_configs = []

    def start(self):
        # Mirrors BaseDaemon.start(): a real daemon no-ops when not enabled.
        if self.enabled:
            self.started = True

    def stop(self):
        self.stopped = True

    def unsubscribe(self, ref):
        self.unsubscribed.append(ref)

    def clear_all_links(self):
        self.cleared_links = True

    def restart(self):
        self.restarted = True

    def subscribe(self, ref):
        self.subscribed.append(ref)

    def apply_config(self, config):
        self.applied_configs.append(config)
        old_sources, old_targets, old_enabled = set(self.sources_), set(self.targets_), self.enabled
        self.sources_ = config.get("sources_", self.sources_)
        self.targets_ = config.get("targets_", self.targets_)
        self.enabled = config.get("enabled", self.enabled)
        return set(self.sources_) != old_sources or set(self.targets_) != old_targets or self.enabled != old_enabled

    def get_config_schema(self):
        return {"schema": "for-" + str(self.reference_id)}


class FakeFactories:
    def __init__(self):
        self.built = []
        self.next_pipeline = None

    def build(self, category, config, shared, local_ctx):
        self.built.append((category, config, shared, local_ctx))
        pipeline = self.next_pipeline or FakePipeline(config)
        self.next_pipeline = None
        return pipeline

    def get_base_schema(self, category):
        return {"base_schema_for": category}


class FakeDevice:
    def __init__(self, name):
        self.name = name


class FakeIdRegistry:
    def get_device(self, name):
        return FakeDevice(name)


def make_manager():
    manager = PipelineManager()
    manager.logger = PrintLogger("test.pipeline_manager")
    registry = FakeRegistry()
    factories = FakeFactories()
    manager.shared = SimpleNamespace(registry=registry, factories=factories, id_registry=FakeIdRegistry())
    return manager, registry, factories


class TestDefaults:
    def test_starts_with_no_pipelines_and_needs_delayed_init(self):
        manager = PipelineManager()
        assert manager.pipelines == {}
        assert manager.needs_delayed_init is True


class TestApplyConfigCreatesPipelines:
    def test_first_apply_builds_pipeline_but_does_not_start_it(self):
        manager, registry, factories = make_manager()

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        assert "dev1" in manager.pipelines
        pipeline = manager.pipelines["dev1"]
        assert pipeline.started is False
        category, config, shared, local_ctx = factories.built[0]
        assert category == "parser"
        assert config == {"name": "dev1", "enabled": True}
        assert shared is manager.shared
        assert local_ctx.device_id.name == "dev1"

    def test_first_apply_clears_needs_delayed_init(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})
        assert manager.needs_delayed_init is False

    def test_new_pipeline_gets_reference_id_but_no_per_item_config_subscription(self):
        """The manager applies each item's config itself; a second "/pipelines/<id>"
        subscriber applied it first and hid the sources_ change from the manager's diff."""
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        pipeline = manager.pipelines["dev1"]
        assert pipeline.reference_id == "dev1"
        assert registry.config.subscribed == []

    def test_second_apply_starts_newly_added_enabled_pipeline(self):
        manager, registry, factories = make_manager()
        manager.apply_config({})  # first call just clears needs_delayed_init

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        pipeline = manager.pipelines["dev1"]
        assert pipeline.started is True

    def test_second_apply_does_not_start_a_disabled_pipeline(self):
        manager, registry, factories = make_manager()
        manager.apply_config({})

        manager.apply_config({"dev1": {"name": "dev1", "enabled": False}})

        pipeline = manager.pipelines["dev1"]
        assert pipeline.started is False


class TestApplyConfigRemovesPipelines:
    def test_removed_pipeline_is_stopped_and_unlinked(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})
        pipeline = manager.pipelines["dev1"]

        manager.apply_config({})

        assert "dev1" not in manager.pipelines
        assert pipeline.stopped is True
        assert pipeline.cleared_links is True


class TestApplyConfigUpdatesPipelines:
    def test_existing_pipeline_gets_apply_config_called(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": []}})
        pipeline = manager.pipelines["dev1"]

        manager.apply_config({"dev1": {"name": "dev1", "enabled": False, "sources_": []}})

        assert pipeline.applied_configs[-1] == {"name": "dev1", "enabled": False, "sources_": []}

    def test_unchanged_pipeline_is_not_reapplied(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": []}})
        pipeline = manager.pipelines["dev1"]
        applied_before = len(pipeline.applied_configs)

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": []}})

        assert len(pipeline.applied_configs) == applied_before

    def test_mutating_the_applied_dict_does_not_hide_the_next_change(self):
        """The manager keeps its own copy: a caller or an item editing the dict it was handed
        must not make a later, real change look like the one already applied."""
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": []}})
        pipeline = manager.pipelines["dev1"]
        update = {"dev1": {"name": "dev1", "enabled": False, "sources_": []}}
        manager.apply_config(update)
        update["dev1"]["enabled"] = True
        pipeline.applied_configs[-1]["enabled"] = True
        applied_before = len(pipeline.applied_configs)

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": []}})

        assert len(pipeline.applied_configs) == applied_before + 1

    def test_source_change_rewires_upstream_subscriptions(self):
        manager, registry, factories = make_manager()
        upstream_old = FakeTarget("old_source")
        upstream_new = FakeTarget("new_source")
        registry._targets["old_src"] = upstream_old
        registry._targets["new_src"] = upstream_new

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["old_src"]}})
        pipeline = manager.pipelines["dev1"]

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["new_src"]}})

        assert pipeline in upstream_old.unsubscribed
        assert pipeline in upstream_new.subscribed

    def test_target_change_rewires_downstream_subscriptions(self):
        manager, registry, factories = make_manager()
        downstream_old = FakeTarget("old_target")
        downstream_new = FakeTarget("new_target")
        registry._targets["old_tgt"] = downstream_old
        registry._targets["new_tgt"] = downstream_new

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "targets_": ["old_tgt"]}})
        pipeline = manager.pipelines["dev1"]

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "targets_": ["new_tgt"]}})

        assert downstream_old in pipeline.unsubscribed
        assert downstream_new in pipeline.subscribed

    def test_enabling_a_disabled_pipeline_subscribes_its_unchanged_sources(self):
        manager, registry, factories = make_manager()
        upstream = FakeTarget("src")
        registry._targets["src"] = upstream

        manager.apply_config({"dev1": {"name": "dev1", "enabled": False, "sources_": ["src"]}})
        pipeline = manager.pipelines["dev1"]
        assert pipeline not in upstream.subscribed

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["src"]}})

        assert pipeline in upstream.subscribed

    def test_disabling_a_pipeline_unsubscribes_its_sources(self):
        manager, registry, factories = make_manager()
        upstream = FakeTarget("src")
        registry._targets["src"] = upstream

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["src"]}})
        pipeline = manager.pipelines["dev1"]

        manager.apply_config({"dev1": {"name": "dev1", "enabled": False, "sources_": ["src"]}})

        assert pipeline in upstream.unsubscribed

    def test_none_config_is_treated_as_empty(self):
        """A profile JSON without a "pipelines" key passes None; must not crash the manager."""
        manager, registry, factories = make_manager()
        manager.apply_config(None)
        assert manager.pipelines == {}
        assert manager.needs_delayed_init is False

    def test_thread_needs_restart_triggers_restart_on_change(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["a"]}})
        pipeline = manager.pipelines["dev1"]
        pipeline.thread_needs_restart = True

        manager.apply_config({"dev1": {"name": "dev1", "enabled": True, "sources_": ["b"]}})

        assert pipeline.restarted is True

    def test_error_in_one_pipeline_does_not_block_others(self):
        manager, registry, factories = make_manager()
        manager.apply_config(
            {
                "dev1": {"name": "dev1", "enabled": True},
                "dev2": {"name": "dev2", "enabled": True},
            }
        )
        pipeline1 = manager.pipelines["dev1"]

        def boom(config):
            raise RuntimeError("kaboom")

        pipeline1.apply_config = boom

        # must not raise, and dev2 should still get processed normally
        manager.apply_config(
            {
                "dev1": {"name": "dev1", "enabled": True},
                "dev2": {"name": "dev2", "enabled": True, "sources_": ["x"]},
            }
        )
        pipeline2 = manager.pipelines["dev2"]
        assert pipeline2.applied_configs[-1] == {"name": "dev2", "enabled": True, "sources_": ["x"]}


class TestStartStop:
    def test_start_starts_every_pipeline(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})
        manager.pipelines["dev1"].started = False

        manager.start()

        assert manager.pipelines["dev1"].started is True

    def test_stop_stops_every_pipeline(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        manager.stop()

        assert manager.pipelines["dev1"].stopped is True


class TestApplyTarget:
    def test_skips_disabled_pipelines(self):
        manager, registry, factories = make_manager()
        pipeline = FakePipeline({"enabled": False})

        manager.apply_target("dev1", pipeline)

        assert pipeline.subscribed == []

    def test_subscribes_to_declared_sources_and_targets(self):
        manager, registry, factories = make_manager()
        source_ref = FakeTarget("source")
        target_ref = FakeTarget("target")
        registry._targets["src1"] = source_ref
        registry._targets["tgt1"] = target_ref

        pipeline = FakePipeline({"enabled": True})
        pipeline.sources_ = ["src1"]
        pipeline.targets_ = ["tgt1"]

        manager.apply_target("dev1", pipeline)

        assert pipeline in source_ref.subscribed
        assert target_ref in pipeline.subscribed


class RecordingLogger:
    def __init__(self):
        self.warnings = []
        self.errors = []

    def warn(self, fmt, *args):
        self.warnings.append(fmt % args if args else fmt)

    def exception(self, fmt, *args, exc=None):
        self.errors.append((fmt % args if args else fmt, exc))

    error = exception

    def debug(self, *a, **k):
        pass

    info = debug


class InfraLinkedPipeline(FakePipeline):
    """Declares the infra targets a real parser does (parsers/parser.py), so
    PipelineManager.subscribe links it to reorder/central."""

    def __init__(self, config):
        super().__init__(config)
        self.targets = [SysCat.REORDER, SysCat.STORAGE]


class TestApplyTargetUnknownReference:
    """get_reference_target returns None for an id that doesn't resolve (a typo, or a source
    deleted while a pipeline still names it). apply_target skips that link with a warning, as
    the update path does, instead of raising or subscribing None."""

    def test_unknown_source_id_is_skipped_and_the_other_links_still_made(self):
        manager, registry, factories = make_manager()
        manager.logger = RecordingLogger()
        source_ref = FakeTarget("source")
        target_ref = FakeTarget("target")
        registry._targets["src1"] = source_ref
        registry._targets["tgt1"] = target_ref
        pipeline = FakePipeline({"enabled": True, "sources_": ["missing", "src1"], "targets_": ["tgt1"]})

        manager.apply_target("dev1", pipeline)

        assert pipeline in source_ref.subscribed
        assert pipeline.subscribed == [target_ref]
        assert any("missing" in w for w in manager.logger.warnings)

    def test_unknown_target_id_is_not_subscribed(self):
        manager, registry, factories = make_manager()
        manager.logger = RecordingLogger()
        target_ref = FakeTarget("target")
        registry._targets["tgt1"] = target_ref
        pipeline = FakePipeline({"enabled": True, "targets_": ["nope", "tgt1"]})

        manager.apply_target("dev1", pipeline)

        assert pipeline.subscribed == [target_ref]
        assert any("nope" in w for w in manager.logger.warnings)

    @pytest.mark.parametrize("links", [{"sources_": ["missing"]}, {"targets_": ["missing"]}])
    def test_pipeline_added_at_runtime_with_unknown_id_is_still_linked_to_central(self, links):
        manager, registry, factories = make_manager()
        manager.logger = RecordingLogger()
        manager.apply_config({})  # first call just clears needs_delayed_init
        config = {"name": "dev1", "enabled": True, **links}
        factories.next_pipeline = InfraLinkedPipeline(config)

        manager.apply_config({"dev1": config})

        pipeline = manager.pipelines["dev1"]
        assert manager.logger.errors == []
        assert pipeline.subscribed == [registry.central]
        assert pipeline.started is True


class TestGetSchemaAndGet:
    def test_get_schema_returns_the_pipelines_own_schema(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        assert manager.get_schema("dev1") == {"schema": "for-dev1"}

    def test_get_schema_falls_back_to_base_schema_for_unknown_pipeline(self):
        manager, registry, factories = make_manager()

        assert manager.get_schema("missing") == {"base_schema_for": "parser"}

    def test_get_returns_pipeline_by_id_or_none(self):
        manager, registry, factories = make_manager()
        manager.apply_config({"dev1": {"name": "dev1", "enabled": True}})

        assert manager.get("dev1") is manager.pipelines["dev1"]
        assert manager.get("missing") is None
