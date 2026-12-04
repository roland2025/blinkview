# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""IDRegistry.module_count() must never run ahead of _parent_array/_essential_array/modules.

Ids are reserved before register_new_modules grows the arrays. When module_count() returned the
reservation counter, a UI-thread reader in that window read past _parent_array in Numba (an access
violation under a real two-thread race), hit a broadcast ValueError in TempLogFilter.ensure_capacity,
or a KeyError in module_from_int. Each test holds a registering thread inside register_new_modules,
at the 1024 -> 2048 capacity boundary, and reads from the main thread the way the UI does.
"""

import threading
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.id_registry.registry import IDRegistry

HOLD_TIMEOUT_S = 10.0


@pytest.fixture
def full_registry():
    """A registry whose module count equals its array capacity, so the next module must grow the arrays."""
    reg = IDRegistry(NumpyArrayPool())
    dev = reg.get_device("d")
    while reg.module_count() < reg._parent_capacity:
        dev.get_module(f"m{reg.module_count()}")
    assert reg.module_count() == len(reg._parent_array) == 1024
    return reg, dev


@contextmanager
def held_registration(monkeypatch, target, *args):
    """Runs target(*args) on a thread and holds it at the start of its first register_new_modules call,
    after its ids are reserved and before the arrays grow. Yields the thread; releases it on exit."""
    entered, release = threading.Event(), threading.Event()
    original = IDRegistry.register_new_modules

    def held(self, data):
        if not entered.is_set():
            entered.set()
            release.wait(HOLD_TIMEOUT_S)
        return original(self, data)

    monkeypatch.setattr(IDRegistry, "register_new_modules", held)
    thread = threading.Thread(target=target, args=args, daemon=True)
    thread.start()
    assert entered.wait(HOLD_TIMEOUT_S)
    try:
        yield thread
    finally:
        release.set()
        thread.join(HOLD_TIMEOUT_S)
        assert not thread.is_alive()


def test_module_count_excludes_reserved_ids(monkeypatch, full_registry):
    reg, dev = full_registry

    # Two new path parts: two ids reserved past the full arrays.
    with held_registration(monkeypatch, dev.get_module, "new.child"):
        assert reg._module_id_counter == 1026
        count = reg.module_count()
        assert count == 1024
        assert len(reg._parent_array) >= count
        assert len(reg._essential_array) >= count
        assert all(i in reg.modules for i in range(count))
        reg.module_from_int(count - 1)

    assert reg.module_count() == 1026
    assert dev.get_module("new.child").id == 1025


def test_descendants_in_registration_window(monkeypatch, full_registry):
    reg, dev = full_registry

    with held_registration(monkeypatch, dev.get_module, "new.child"):
        ids = reg.get_descendant_ids(dev.root.id)
        # m0..m1023 hang off root with ids 1..1023; nothing beyond the registered range may appear.
        assert sorted(ids.tolist()) == list(range(1, 1024))
        assert len(reg.get_descendant_modules(dev.root.id)) == 1023

    assert len(reg.get_descendant_ids(dev.root.id)) == 1025


def test_filter_table_ensure_capacity_in_registration_window(monkeypatch, full_registry):
    from blinkview.ui.widgets.module_filter_table import TempLogFilter

    reg, dev = full_registry
    table = TempLogFilter(SimpleNamespace(id_registry=reg), SimpleNamespace(filtered_module=None))

    with held_registration(monkeypatch, dev.get_module, "new.child"):
        table.ensure_capacity(reg.module_count())
        assert table._initialized_count == 1024

    table.ensure_capacity(reg.module_count())
    assert table._initialized_count == 1026


def test_new_path_not_visible_before_registration(monkeypatch, full_registry):
    """path_lookup is read without the device lock; a module found there must already be registered,
    or rows logged with its id would fall outside every module_count()-sized mask."""
    reg, dev = full_registry

    with held_registration(monkeypatch, dev.get_module, "new.child"):
        assert dev.path_lookup.get("new") is None
        assert dev.path_lookup.get("new.child") is None
        assert "new" not in dev.root.submodules

    assert dev.path_lookup["new.child"].id < reg.module_count()


def test_other_device_waits_for_held_registration(monkeypatch, full_registry):
    """A second device must not register a later id while an earlier one is still only reserved:
    module_count() would then cover the unregistered id."""
    reg, dev = full_registry
    other = reg.get_device("other")
    base = reg.module_count()

    with held_registration(monkeypatch, dev.get_module, "new"):
        blocked = threading.Thread(target=other.get_module, args=("x",), daemon=True)
        blocked.start()
        blocked.join(0.3)
        assert blocked.is_alive()
        assert reg.module_count() == base

    blocked.join(HOLD_TIMEOUT_S)
    assert not blocked.is_alive()
    assert reg.module_count() == reg._module_id_counter == base + 2
    assert all(i in reg.modules for i in range(reg.module_count()))
