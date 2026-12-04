# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import pytest

from blinkview.ops.kv_filter import EMPTY_KV_CONDITIONS
from blinkview.ops.text_filter import EMPTY_TEXT_SEARCH
from blinkview.utils.log_filter import LogFilter
from blinkview.utils.log_level import LogLevel


@pytest.fixture
def log_filter(id_registry):
    return LogFilter(id_registry, log_level=LogLevel.ALL.name_conf)


def test_starts_with_no_kv_conditions(log_filter):
    assert log_filter.kv_conditions == []
    assert log_filter.bake_kv_arrays() is EMPTY_KV_CONDITIONS


def test_set_kv_filter_parses_multiple_pairs(log_filter):
    log_filter.set_kv_filter("status=ok user_id=42")
    assert log_filter.kv_conditions == [(b"status", b"ok"), (b"user_id", b"42")]


def test_set_kv_filter_supports_quoted_values_with_spaces(log_filter):
    log_filter.set_kv_filter('msg="hello world" status=ok')
    assert log_filter.kv_conditions == [(b"msg", b"hello world"), (b"status", b"ok")]


def test_set_kv_filter_ignores_malformed_quoting(log_filter):
    log_filter.set_kv_filter('status=ok "unbalanced')
    assert log_filter.kv_conditions == []


def test_set_kv_filter_ignores_tokens_without_equals(log_filter):
    log_filter.set_kv_filter("status=ok justaword")
    assert log_filter.kv_conditions == [(b"status", b"ok")]


def test_set_kv_filter_empty_text_clears_conditions(log_filter):
    log_filter.set_kv_filter("status=ok")
    assert log_filter.kv_conditions

    log_filter.set_kv_filter("")
    assert log_filter.kv_conditions == []
    assert log_filter.bake_kv_arrays() is EMPTY_KV_CONDITIONS


def test_bake_kv_arrays_is_cached_until_conditions_change(log_filter):
    log_filter.set_kv_filter("status=ok")
    baked_first = log_filter.bake_kv_arrays()
    baked_second = log_filter.bake_kv_arrays()
    assert baked_first is baked_second

    log_filter.set_kv_filter("status=bad")
    baked_third = log_filter.bake_kv_arrays()
    assert baked_third is not baked_first


def test_bake_kv_arrays_flattens_conditions(log_filter):
    log_filter.set_kv_filter("status=ok id=42")
    arrays = log_filter.bake_kv_arrays()

    assert arrays.num_conditions == 2
    k0 = arrays.cond_keys_buf[arrays.cond_keys_off[0] : arrays.cond_keys_off[0] + arrays.cond_keys_len[0]]
    assert k0.tobytes() == b"status"


def test_starts_with_no_text_filter(log_filter):
    assert log_filter.text_filter_text == ""
    assert log_filter.bake_text_search() is EMPTY_TEXT_SEARCH


def test_set_text_filter_stores_text(log_filter):
    log_filter.set_text_filter("connection lost")
    assert log_filter.text_filter_text == "connection lost"


def test_set_text_filter_empty_reverts_to_empty_search(log_filter):
    log_filter.set_text_filter("something")
    assert log_filter.bake_text_search() is not EMPTY_TEXT_SEARCH

    log_filter.set_text_filter("")
    assert log_filter.bake_text_search() is EMPTY_TEXT_SEARCH


def test_bake_text_search_is_cached_until_text_changes(log_filter):
    log_filter.set_text_filter("lost")
    baked_first = log_filter.bake_text_search()
    baked_second = log_filter.bake_text_search()
    assert baked_first is baked_second

    log_filter.set_text_filter("found")
    baked_third = log_filter.bake_text_search()
    assert baked_third is not baked_first


def test_bake_text_search_invalidates_when_registry_grows(log_filter):
    log_filter.set_text_filter("esp32")
    baked_first = log_filter.bake_text_search()

    log_filter.registry.get_device("esp32")  # registry grows -> a new device could now match
    baked_second = log_filter.bake_text_search()

    assert baked_second is not baked_first
    assert baked_second.dev_mask[0]


def test_bake_text_search_matches_device_and_module_names(log_filter):
    device = log_filter.registry.get_device("esp32")
    module = device.get_module("wifi")

    log_filter.set_text_filter("wifi")
    arrays = log_filter.bake_text_search()

    assert not arrays.dev_mask[device.id]
    assert arrays.mod_mask[module.id]


class _GrowingDict(dict):
    """A registry dict a pipeline thread is adding to while it is iterated."""

    def __iter__(self):
        raise RuntimeError("dictionary changed size during iteration")

    def items(self):
        raise RuntimeError("dictionary changed size during iteration")

    keys = values = items


def test_bake_text_search_does_not_iterate_the_registry_dicts(log_filter):
    registry = log_filter.registry
    module = registry.get_device("phone").get_module("wifi")
    registry.devices = _GrowingDict(registry.devices)
    registry.modules = _GrowingDict(registry.modules)

    log_filter.set_text_filter("wifi")
    arrays = log_filter.bake_text_search()

    assert arrays.mod_mask[module.id]


@pytest.mark.parametrize(
    "text,expected",
    [
        ("", True),
        ("status", True),  # still typing the key, no '=' yet
        ("status=", False),  # just typed '=', no value character yet
        ("status=o", True),  # one value character written
        ("status=ok", True),
        ("status=ok id=", False),  # first pair complete, second pair mid-'='
        ("status=ok id=4", True),
        ('msg="hello world" status=', False),
        ("status=ok ", True),  # trailing space after a complete pair
    ],
)
def test_is_kv_query_ready(text, expected):
    assert LogFilter.is_kv_query_ready(text) is expected


def test_bake_text_search_picks_up_a_module_still_being_listed(log_filter):
    """register_new_modules fills registry.modules before appending to module_list. A bake in
    between must not cache a key that already counts the module, or the module never matches."""
    registry = log_filter.registry
    log_filter.set_text_filter("banner")
    device = registry.get_device("esp32")
    banner = device.get_module("banner")

    registry.module_list.remove(banner)  # in the dict, not yet in the list
    try:
        log_filter.bake_text_search()
    finally:
        registry.module_list.append(banner)

    baked = log_filter.bake_text_search()
    assert banner.id < len(baked.mod_mask) and baked.mod_mask[banner.id]
