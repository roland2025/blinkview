# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""read_logs' next_seq against a real CircularLogPool whose rows change between the scans of one
call."""

from pathlib import Path
from types import SimpleNamespace

from blinkview.core import agent_log_read
from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.id_registry.registry import IDRegistry
from blinkview.core.log_fetch import LogTextFetcher
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.numpy_log import CircularLogPool


def _messages(result):
    return [line.rsplit(" ", 1)[-1] for line in result["text"].splitlines()]


def test_cursor_after_rows_evicted_between_tail_and_page_skips_the_page(monkeypatch):
    """More new rows than max_lines sends step() from the tail scan to a forward page. When rows are
    evicted in between, the page comes back under the cap; its rows run up to the page's own bound,
    so the next call must start there."""
    array_pool = NumpyArrayPool(max_bytes=64 * 1024 * 1024)
    pool = CircularLogPool(array_pool, max_pieces=8, final_buffer_bytes=64 * 1024)
    reg = IDRegistry(array_pool)
    device = reg.get_device("board")
    module = device.get_module("log")

    def append(first, last):
        batch = array_pool.create(
            PooledLogBatch, last - first + 1, 4096, has_levels=True, has_modules=True, has_devices=True
        )
        with batch:
            for v in range(first, last + 1):
                batch.insert_any(1000 + v, 1000 + v, f"line{v}".encode(), level=0, module=module.id, device=device.id)
            pool.batch_append(batch)

    append(1, 4)
    pool._rotate_segment()
    append(5, 8)

    real_page = LogTextFetcher.fetch_history_window

    def evict_then_page(self, **kwargs):
        monkeypatch.setattr(LogTextFetcher, "fetch_history_window", real_page)
        pool._rotate_segment()
        append(9, 10)
        with pool._lock:  # the two oldest segments fall out of the hot tier
            for _ in range(2):
                pool.segments.popleft().release()
        return real_page(self, **kwargs)

    monkeypatch.setattr(LogTextFetcher, "fetch_history_window", evict_then_page)
    registry = SimpleNamespace(
        id_registry=reg,
        central=SimpleNamespace(log_pool=pool),
        system_ctx=SimpleNamespace(array_pool=array_pool),
        file_manager=SimpleNamespace(session_dir=Path("session")),
        pid_history=None,
    )
    args = {"device": "board", "after_seq": 0, "max_lines": 3, "utc": True}

    first = agent_log_read.read_logs(registry, args)
    second = agent_log_read.read_logs(registry, {**args, "after_seq": first["next_seq"]})

    assert _messages(first) == ["line9", "line10"]
    assert _messages(second) == []
