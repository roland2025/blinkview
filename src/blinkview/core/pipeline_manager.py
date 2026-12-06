# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from copy import deepcopy
from threading import Lock
from types import SimpleNamespace
from typing import Dict

from blinkview.core.bindable import bindable
from blinkview.core.configurable import configurable
from blinkview.core.constants import FactoryCategory, SysCat
from blinkview.core.system_context import SystemContext
from blinkview.parsers.parser import BaseParser
from blinkview.utils.dev_mode import dev_print


@configurable
@bindable
class PipelineManager:
    shared: SystemContext

    def __init__(self):
        self.lock = Lock()

        # Maps device_name -> DevicePipeline
        self.pipelines: Dict[str, BaseParser] = {}
        # item_id -> the config last applied to it. Every edit under /pipelines hands this manager
        # the whole block, and re-applying an unchanged one is not free (a CAN parser reloads its
        # DBC file, a key/value parser rebuilds its rules), so those are skipped.
        self._applied_configs: Dict[str, dict] = {}

        self.needs_delayed_init = True  # Flag to indicate if delayed initialization is needed

    # ==========================================
    # PIPELINE CONSTRUCTION
    # ==========================================

    def apply_config(self, config: dict) -> bool:
        config = config or {}  # profile JSON without a "pipelines" key
        changed = self.apply_base_config(config)

        registry = self.shared.registry
        factories = self.shared.factories

        # --- HANDLE REMOVALS ---
        current_ids = set(self.pipelines.keys())
        new_ids = set(config.keys())

        for item_id in current_ids - new_ids:
            self.logger.info("Removing deleted pipeline: '%s'", item_id)
            item = self.pipelines.pop(item_id)
            self._applied_configs.pop(item_id, None)

            # Stop the thread and sever all pub/sub links
            item.stop()
            if hasattr(item, "clear_all_links"):
                item.clear_all_links()

        # --- HANDLE ADDITIONS AND UPDATES ---
        for item_id, item_config in config.items():
            try:
                item = self.pipelines.get(item_id)

                name = item_config.get("name", item_id)
                if item is None:
                    # Logic for creating a brand new pipeline
                    self.logger.info("Creating new pipeline: '%s' (%s)", name, item_id)

                    device_id = self.shared.id_registry.get_device(name)
                    local_ctx = SimpleNamespace(
                        get_logger=registry.logger_creator("parser", device_id.name),
                        device_id=device_id,
                    )

                    applied = deepcopy(item_config)
                    item = factories.build(FactoryCategory.PARSER, item_config, self.shared, local_ctx)
                    self.pipelines[item_id] = item
                    self._applied_configs[item_id] = applied
                    item.reference_id = item_id
                    # No per-item "/pipelines/<id>" config subscription: this manager already
                    # applies each item's config below. A second subscriber applying it first
                    # left the old/new link diff empty, so re-pointing sources_ never rewired.

                    if not self.needs_delayed_init and item.enabled:
                        self.apply_target(item_id, item)
                        registry.link_referrers(item_id, item)
                        item.start()

                    self.subscribe(name, item)

                    dev_print(f"[PipelineManager] apply_config: {self.pipelines.keys()}")
                elif item_config == self._applied_configs.get(item_id):
                    continue
                else:
                    # Update existing pipeline and check for changes.
                    # A disabled pipeline holds no links, so enable/disable rewires too.
                    old_sources = self._get_link_set(item, "sources_") if item.enabled else set()
                    old_targets = self._get_link_set(item, "targets_") if item.enabled else set()

                    hydrate = getattr(item, "hydrate_config", None)
                    applied = deepcopy(item_config)
                    config_changed = item.apply_config(hydrate(item_config) if hydrate else item_config)
                    self._applied_configs[item_id] = applied

                    if config_changed:
                        new_sources = self._get_link_set(item, "sources_") if item.enabled else set()
                        new_targets = self._get_link_set(item, "targets_") if item.enabled else set()

                        self.logger.info("Pipeline '%s' config changed; rebuilding topology.", item_id)

                        # Sever old links so we don't double-subscribe or leak data
                        # Re-bind the source/target links based on the updated config
                        # 3. Reconcile Sources (Upstream)
                        # Remove sources no longer present
                        for s_id in old_sources - new_sources:
                            upstream = registry.get_reference_target(s_id)
                            if upstream:
                                upstream.unsubscribe(item)

                        # Add new sources
                        for s_id in new_sources - old_sources:
                            upstream = registry.get_reference_target(s_id)
                            if upstream:
                                upstream.subscribe(item)

                        # 4. Reconcile Targets (Downstream)
                        # Remove targets no longer present
                        for t_id in old_targets - new_targets:
                            downstream = registry.get_reference_target(t_id)
                            if downstream:
                                item.unsubscribe(downstream)

                        # Add new targets
                        for t_id in new_targets - old_targets:
                            downstream = registry.get_reference_target(t_id)
                            if downstream:
                                item.subscribe(downstream)

                        # Handle potential thread restart if specific fields changed
                        if getattr(item, "thread_needs_restart", False):
                            item.restart()

            except Exception as e:
                self.logger.exception("Failed to process pipeline '%s'", item_id, exc=e)

        # ---FINALIZATION ---
        if not self.needs_delayed_init:
            # Ensure any new or updated items that should be running are started
            self.start()

        self.needs_delayed_init = False
        return changed

    def _get_link_set(self, item, attr_name: str) -> set:
        """Helper to normalize sources_/targets_ into a set of strings."""
        val = getattr(item, attr_name, [])
        if isinstance(val, str):
            return {val}
        return set(val) if val else set()

    def apply_targets(self):
        for item_id, item in self.pipelines.items():
            self.apply_target(item_id, item)

    def apply_target(self, item_id, item):
        if not item.enabled:
            return

        registry = self.shared.registry
        dev_print(f"Applying targets for pipeline '{item_id}'")
        # An id that doesn't resolve (a typo, or a source deleted while this pipeline still
        # names it) is skipped, as the update path does; raising here would leave the pipeline
        # without its other links and, on a runtime add, without its central/reorder link.
        if hasattr(item, "sources_"):
            dev_print(f"Pipeline '{item_id}' has sources: {item.sources_}")
            # check if its a list or a single string
            self.logger.warn("Source '%s' has sources: %s", item_id, item.sources_)
            sources = [item.sources_] if isinstance(item.sources_, str) else item.sources_
            for source in sources:
                dev_print(f"Source '{item_id}' has source: {source}")
                self.logger.debug("Source '%s' has source: %s", item_id, source)
                upstream = registry.get_reference_target(source)
                if upstream is None:
                    self.logger.warn("Pipeline '%s': unknown source '%s', not linked", item_id, source)
                    continue
                upstream.subscribe(item)

        if hasattr(item, "targets_"):
            self.logger.warn("Applying targets for source '%s': %s", item_id, item.targets_)
            targets = [item.targets_] if isinstance(item.targets_, str) else item.targets_

            for target in targets:
                target_ref = registry.get_reference_target(target)
                self.logger.debug("Source '%s' has target: %s", item_id, target)
                if target_ref is None:
                    self.logger.warn("Pipeline '%s': unknown target '%s', not linked", item_id, target)
                    continue
                item.subscribe(target_ref)

    def subscribe(self, name_debug, ref, pipeline=None):
        if ref is None:
            return

        # Map the fixed infrastructure
        mapped_targets = {}
        mapped_sources = {}
        is_reorderer = self.shared.registry.reorder is not None and self.shared.registry.reorder.enabled
        if is_reorderer:
            mapped_targets[SysCat.REORDER] = self.shared.registry.reorder
            mapped_sources[SysCat.REORDER] = self.shared.registry.reorder

        mapped_targets[SysCat.STORAGE] = self.shared.registry.central
        mapped_sources[SysCat.STORAGE] = self.shared.registry.central

        if pipeline is not None:
            # Map the device-specific pipeline dynamically
            # Check Reader capabilities
            if pipeline.reader is not None:
                if hasattr(pipeline.reader, "put"):
                    mapped_targets[SysCat.DEVICE] = pipeline.reader
                if hasattr(pipeline.reader, "subscribe"):
                    mapped_sources[SysCat.DEVICE] = pipeline.reader

            if pipeline.parser is not None:
                # Check Parser capabilities (Fixed the reader-assignment bug)
                if hasattr(pipeline.parser, "put"):
                    mapped_targets[SysCat.PARSER] = pipeline.parser
                if hasattr(pipeline.parser, "subscribe"):
                    mapped_sources[SysCat.PARSER] = pipeline.parser

        # Connect Targets (Where 'ref' sends data TO)
        for target_key in getattr(ref, "targets", []):
            target_obj = mapped_targets.get(target_key)
            if target_obj:
                # If the component provides its own subscribe method, use it
                if hasattr(ref, "subscribe"):
                    ref.subscribe(target_obj)
                    # Otherwise, if it's a raw queue-like object, we might need a different link
                    self.logger.debug(
                        "[%s] Linked '%s' -> '%s' [%s.%s -> %s.%s]",
                        name_debug,
                        ref.__class__.__name__,
                        target_obj.__class__.__name__,
                        ref.__class__.__module__,
                        ref.__class__.__name__,
                        target_obj.__class__.__module__,
                        target_obj.__class__.__name__,
                    )
                    break

        # Connect Sources (Where 'ref' gets data FROM)
        dev_print(f"sources: {getattr(ref, 'sources', [])}")
        for source_key in getattr(ref, "sources", []):
            print(f"{name_debug}: {source_key}")
            source_obj = mapped_sources.get(source_key)
            if source_obj and hasattr(source_obj, "subscribe"):
                source_obj.subscribe(ref)
                self.logger.debug(
                    "[%s] Linked '%s' -> '%s' [%s.%s -> %s.%s]",
                    name_debug,
                    source_obj.__class__.__name__,
                    ref.__class__.__name__,
                    source_obj.__class__.__module__,
                    source_obj.__class__.__name__,
                    ref.__class__.__module__,
                    ref.__class__.__name__,
                )
                break

    def start(self):
        with self.lock:
            for pipeline in self.pipelines.values():
                pipeline.start()

    def stop(self):
        with self.lock:
            for pipeline in self.pipelines.values():
                pipeline.stop()

    def get_schema(self, name: str):

        dev_print(f"[PipelineManager] get_schema: {self.pipelines.keys()}")
        try:
            return self.pipelines[name].get_config_schema()
        except KeyError:
            print(f"[DynamicConfigWidget] No schema found for pipeline '{name}'")
            return self.shared.factories.get_base_schema(FactoryCategory.PARSER)

    def get(self, id_: str):
        dev_print(f"PipelineManager: Retrieving pipeline with ID '{id_}' all: {list(self.pipelines.keys())}")
        return self.pipelines.get(id_)
