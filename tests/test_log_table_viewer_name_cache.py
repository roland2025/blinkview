# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""LogTableStore's id -> name caches for the DEVICE and MODULE columns.

The caches are filled once per id and read on every cell paint, so a wrong entry stays wrong for
the life of the view: a module id cached as '?' while it was not yet registered, or a device name
cached before IDRegistry.rename_device() changed it.
"""

import pytest

from blinkview.ui.widgets.log_table_viewer import LogTableCol, LogTableStore
from blinkview.utils.log_filter import LogFilter
from blinkview.utils.log_level import LogLevel
from tests.fakes.registry import FakeGuiContext
from tests.test_log_table_viewer import FakeFilterSidebar, _populate_row


@pytest.fixture
def gui_context(id_registry):
    return FakeGuiContext(id_registry)


@pytest.fixture
def model(qapp, gui_context):
    log_filter = LogFilter(gui_context.id_registry, log_level=LogLevel.ALL.name_conf)
    m = LogTableStore(gui_context, log_filter, FakeFilterSidebar())
    m._valid_start = 0
    return m


def _cell(model, dev_id, mod_id, column):
    model.row_count = 1
    _populate_row(model, 0, ts=0, dev_id=dev_id, level=0, mod_id=mod_id, seq=1, message="x")
    return model.get_cell(0, column)


def test_module_missing_during_first_fill_resolves_once_registered(model, gui_context):
    """Before 1ef97c1, two devices registering at once could leave an id reserved but not yet in
    IDRegistry.modules while a later id was already there. Painting the later id's row filled the
    cache past the gap and stored '?' for the missing id for good."""
    reg = gui_context.id_registry
    dev_a, dev_b = reg.get_device("a"), reg.get_device("b")
    pending = dev_a.get_module("pending")
    later = dev_b.get_module("later")
    assert pending.id < later.id

    del reg.modules[pending.id]
    # The row painted inside the gap may show '?' this once; it must not stay that way.
    _cell(model, dev_b.id, later.id, LogTableCol.MODULE)

    reg.modules[pending.id] = pending
    assert _cell(model, dev_a.id, pending.id, LogTableCol.MODULE) == "pending"
    assert _cell(model, dev_b.id, later.id, LogTableCol.MODULE) == "later"


def test_device_rename_shows_new_name(model, gui_context):
    reg = gui_context.id_registry
    device = reg.get_device("board")
    module = device.get_module("app")

    assert _cell(model, device.id, module.id, LogTableCol.DEVICE) == "board"

    reg.rename_device(device, "Bench")
    assert _cell(model, device.id, module.id, LogTableCol.DEVICE) == "Bench"


def test_unknown_ids_are_not_cached(model, gui_context):
    """An id past the registry is shown as '?' but must resolve once it is registered."""
    reg = gui_context.id_registry
    assert _cell(model, 5, 50, LogTableCol.DEVICE) == "?"
    assert _cell(model, 5, 50, LogTableCol.MODULE) == "?"

    devices = [reg.get_device(f"d{i}") for i in range(6)]
    module = devices[5].get_module("m")
    while module.id < 50:
        module = devices[5].get_module(f"m{module.id}")

    assert _cell(model, 5, 50, LogTableCol.DEVICE) == "d5"
    assert _cell(model, 5, 50, LogTableCol.MODULE) == module.name
