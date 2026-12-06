# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Real end-to-end tests for editing pipeline/source topology at runtime through
ConfigManager.apply_patch - the same path the sidebar/config dialogs use - and confirming the
data actually reaches central storage, without restarting the Registry.

Regression: re-pointing an existing pipeline's sources_ to a newly added binary_file source
never streamed until an app restart. The pipeline was also subscribed to its own
"/pipelines/<id>" config path, registered before the manager's "/pipelines" subscription, so it
applied the new sources_ first and the manager's old/new link diff came out empty."""

import json
import threading
import time

import pytest

from blinkview.core.base_daemon import BaseDaemon
from tests.fakes.real_registry import make_real_registry


def _poll_for_message(log_pool, device_id, needle: bytes, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        with log_pool.get_snapshot() as segments:
            for seg in segments:
                for _ts, msg, _rx_ts, _level, _module, device, *_rest in seg:
                    if device == device_id and needle in bytes(msg):
                        return
        time.sleep(0.02)
    pytest.fail(f"never saw a row for device {device_id} containing {needle!r} within {timeout}s")


def _binary_source(path, name, enabled=True):
    return {
        "enabled": enabled,
        "type": "binary_file",
        "name": name,
        "file_path": str(path),
        "loop": True,
    }


def _write_profile(tmp_path, sources, pipelines, reorder_enabled=True):
    (tmp_path / "test_config.json").write_text(
        json.dumps(
            {
                "version": "0.2",
                "sources": sources,
                "pipelines": pipelines,
                "plugins": {},
                "reorder": {"enabled": reorder_enabled, "type": "default"},
                "central": {"enabled": True, "type": "default"},
            }
        )
    )


@pytest.fixture
def data_files(tmp_path):
    old = tmp_path / "old.bin"
    new = tmp_path / "new.bin"
    old.write_bytes(b"".join(b"from old source %d\n" % i for i in range(50)))
    new.write_bytes(b"".join(b"from new source %d\n" % i for i in range(50)))
    return old, new


class TestRelinkExistingPipeline:
    def test_repointing_sources_to_a_new_source_streams_without_restart(self, tmp_path, data_files):
        old, new = data_files
        _write_profile(
            tmp_path,
            sources={"src_old": _binary_source(old, "old", enabled=False)},
            pipelines={"pipe_1": {"enabled": True, "type": "default", "name": "p", "sources_": ["src_old"]}},
        )
        reg = make_real_registry(tmp_path, "relink", start=True)
        try:
            reg.config.apply_patch("/sources", [{"op": "add", "path": "/src_new", "value": _binary_source(new, "new")}])
            reg.config.apply_patch("/pipelines/pipe_1", [{"op": "replace", "path": "/sources_/0", "value": "src_new"}])

            pipe = reg.pipelines.get("pipe_1")
            assert pipe in reg.sources.get("src_new").subscribers
            assert pipe not in reg.sources.get("src_old").subscribers

            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()


class TestEnableDisabledPipeline:
    def test_enabling_a_pipeline_disabled_at_startup_streams_without_restart(self, tmp_path, data_files):
        _old, new = data_files
        _write_profile(
            tmp_path,
            sources={"src_1": _binary_source(new, "bin")},
            pipelines={"pipe_1": {"enabled": False, "type": "default", "name": "p", "sources_": ["src_1"]}},
        )
        reg = make_real_registry(tmp_path, "enable", start=True)
        try:
            reg.config.apply_patch("/pipelines/pipe_1", [{"op": "replace", "path": "/enabled", "value": True}])

            assert reg.pipelines.get("pipe_1") in reg.sources.get("src_1").subscribers
            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()


class TestProfileMissingManagerKeys:
    def test_profile_without_sources_and_pipelines_keys_still_builds_both_managers(self, tmp_path, data_files):
        """A profile JSON lacking the keys used to crash both managers' apply_config(None),
        leaving registry.sources/pipelines None - so every later edit was silently ignored."""
        _old, new = data_files
        (tmp_path / "test_config.json").write_text(
            json.dumps(
                {
                    "version": "0.2",
                    "plugins": {},
                    "reorder": {"enabled": True, "type": "default"},
                    "central": {"enabled": True, "type": "default"},
                }
            )
        )
        reg = make_real_registry(tmp_path, "nokeys", start=True)
        try:
            assert reg.sources is not None
            assert reg.pipelines is not None

            reg.config.apply_patch(
                "/", [{"op": "add", "path": "/sources", "value": {"src_1": _binary_source(new, "bin")}}]
            )
            reg.config.apply_patch(
                "/",
                [
                    {
                        "op": "add",
                        "path": "/pipelines",
                        "value": {"pipe_1": {"enabled": True, "type": "default", "name": "p", "sources_": ["src_1"]}},
                    }
                ],
            )

            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()


class TestPipelineAddedWithUnknownReference:
    """A pipeline added at runtime whose sources_/targets_ names an id that doesn't resolve
    (typo, or a source deleted while the pipeline still names it): apply_target raised on the
    None lookup, apply_config swallowed it before the pipeline was linked to central storage,
    and the pipeline was started anyway with nowhere to send its rows."""

    def test_unknown_source_id_still_links_the_pipeline_to_central(self, tmp_path):
        _write_profile(tmp_path, sources={}, pipelines={}, reorder_enabled=False)
        reg = make_real_registry(tmp_path, "unknown_source", start=True)
        try:
            reg.config.apply_patch(
                "/pipelines",
                [
                    {
                        "op": "add",
                        "path": "/pipe_1",
                        "value": {"enabled": True, "type": "default", "name": "p", "sources_": ["missing"]},
                    }
                ],
            )

            pipe = reg.pipelines.get("pipe_1")
            assert pipe is not None
            assert reg.central in pipe.subscribers
            assert None not in pipe.subscribers
            assert pipe.is_running
        finally:
            reg.stop()

    def test_unknown_source_id_does_not_stop_the_other_sources_from_streaming(self, tmp_path, data_files):
        _old, new = data_files
        _write_profile(tmp_path, sources={"src_1": _binary_source(new, "bin")}, pipelines={})
        reg = make_real_registry(tmp_path, "unknown_and_known_source", start=True)
        try:
            reg.config.apply_patch(
                "/pipelines",
                [
                    {
                        "op": "add",
                        "path": "/pipe_1",
                        "value": {"enabled": True, "type": "default", "name": "p", "sources_": ["missing", "src_1"]},
                    }
                ],
            )

            pipe = reg.pipelines.get("pipe_1")
            assert pipe in reg.sources.get("src_1").subscribers
            assert reg.reorder in pipe.subscribers
            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()


class TestRelinkRecreatedItems:
    """A source or pipeline built at runtime was linked only through its own sources_/targets_;
    the items that named it were linked from their side at startup and never again."""

    def test_a_source_deleted_and_added_back_streams_again(self, tmp_path, data_files):
        _old, new = data_files
        src = _binary_source(new, "bin")
        _write_profile(
            tmp_path,
            sources={"src_1": src},
            pipelines={"pipe_1": {"enabled": True, "type": "default", "name": "p", "sources_": ["src_1"]}},
        )
        reg = make_real_registry(tmp_path, "readd_source", start=True)
        try:
            pipe = reg.pipelines.get("pipe_1")
            old_src = reg.sources.get("src_1")

            reg.config.apply_patch("/sources", [{"op": "remove", "path": "/src_1"}])
            assert old_src not in pipe._subscriptions
            reg.config.apply_patch("/sources", [{"op": "add", "path": "/src_1", "value": src}])

            new_src = reg.sources.get("src_1")
            assert new_src is not old_src
            assert pipe in new_src.subscribers
            assert pipe._subscriptions == [new_src]

            reg.central.log_pool.clear()
            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()

    def test_a_pipeline_added_before_its_source_streams_once_the_source_is_added(self, tmp_path, data_files):
        _old, new = data_files
        _write_profile(tmp_path, sources={}, pipelines={})
        reg = make_real_registry(tmp_path, "source_after_pipeline", start=True)
        try:
            reg.config.apply_patch(
                "/pipelines",
                [
                    {
                        "op": "add",
                        "path": "/pipe_1",
                        "value": {"enabled": True, "type": "default", "name": "p", "sources_": ["src_1"]},
                    }
                ],
            )
            reg.config.apply_patch("/sources", [{"op": "add", "path": "/src_1", "value": _binary_source(new, "bin")}])

            assert reg.pipelines.get("pipe_1") in reg.sources.get("src_1").subscribers
            _poll_for_message(reg.central.log_pool, reg.id_registry.get_device("p").id, b"from new source")
        finally:
            reg.stop()

    def test_a_source_whose_targets_name_a_new_pipeline_sends_to_it(self, tmp_path):
        """Only the Benchmark source declares targets_; a stand-in keeps it from streaming."""
        _write_profile(tmp_path, sources={}, pipelines={})
        reg = make_real_registry(tmp_path, "target_added_later", start=True)
        try:
            sender = BaseDaemon()
            sender.enabled = True
            sender.targets_ = ["pipe_b"]
            reg.sources.sources["bench_1"] = sender

            reg.config.apply_patch(
                "/pipelines",
                [{"op": "add", "path": "/pipe_b", "value": {"enabled": True, "type": "default", "name": "b"}}],
            )

            assert reg.pipelines.get("pipe_b") in sender.subscribers
        finally:
            reg.sources.sources.pop("bench_1", None)
            reg.stop()


class TestRemovePipelineOfAnAdbSource:
    def test_deleting_the_pipeline_does_not_hang_the_config_thread(self, tmp_path):
        """Regression: the pipeline's clear_all_links held its subscriber lock while it unsubscribed
        from the AdbReader, whose unsubscribe detaches the process monitor it hung on the pipeline,
        which unsubscribes from the pipeline: the Settings Apply / MCP thread hung for good."""
        _write_profile(
            tmp_path,
            # Disabled: the reader is built and linked but never talks to an adb server
            sources={"adb_1": {"enabled": False, "type": "adb", "name": "phone"}},
            pipelines={"pipe_1": {"enabled": True, "type": "default", "name": "p", "sources_": ["adb_1"]}},
        )
        reg = make_real_registry(tmp_path, "remove_adb_pipeline", start=True)
        worker = None
        try:
            reader = reg.sources.get("adb_1")
            pipe = reg.pipelines.get("pipe_1")
            assert pipe in reader._process_monitors  # the monitor whose detach called back in

            worker = threading.Thread(
                target=reg.config.apply_patch, args=("/pipelines", [{"op": "remove", "path": "/pipe_1"}]), daemon=True
            )
            worker.start()
            worker.join(timeout=15)

            assert not worker.is_alive(), "removing the pipeline deadlocked"
            assert pipe not in reader.subscribers
            assert reader._process_monitors == {}
            assert not pipe._children
        finally:
            # A deadlocked worker still holds the pipeline's lock, and stop() would hang on it too
            if worker is None or not worker.is_alive():
                reg.stop()
