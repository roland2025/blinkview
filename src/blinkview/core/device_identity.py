# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import re
from threading import RLock
from time import perf_counter_ns
from typing import TYPE_CHECKING

from blinkview.core import dtypes
from blinkview.core.id_registry.tables import IndexedStringTable
from blinkview.ops.id_registry import NO_PARENT

if TYPE_CHECKING:
    from blinkview.core.id_registry import IDRegistry


class ModuleIdentity:
    __slots__ = (
        "id",
        "name",
        "short_name",
        "depth",
        "device",
        "submodules",
        "submodule_list",
        "is_essential",
    )

    def __init__(
        self,
        module_id: int,
        name: str,
        full_path: str,
        depth: int,
        device_identity: "DeviceIdentity",
        is_essential: bool = True,
    ):
        self.id = module_id
        self.name = full_path
        self.short_name = name
        self.depth = depth
        self.device = device_identity

        self.is_essential = (
            is_essential  # used primarily for system modules to automatically filter out user-visible fields
        )

        self.submodules: dict[str, "ModuleIdentity"] = {}
        self.submodule_list: list["ModuleIdentity"] = []

    @property
    def parent(self) -> "ModuleIdentity | None":
        """Dynamic lookup: Breaks circular references."""
        return self.device.id_registry.get_parent(self.id)

    def get_all_descendants(self) -> list["ModuleIdentity"]:
        """Delegates to the registry for the heavy lifting."""
        return self.device.id_registry.get_descendant_modules(self.id)

    def is_within(self, ancestor: "ModuleIdentity") -> bool:
        """True if `ancestor` is this module itself or anywhere on its parent chain."""
        curr = self
        while curr is not None:
            if curr == ancestor:
                return True
            curr = curr.parent
        return False

    def name_with_device(self) -> str:
        return f"{self.device.name}.{self.name}"

    def set_essential(self, is_essential: bool):
        self.is_essential = is_essential
        self.device.id_registry.set_module_essential(self.id, is_essential)

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"ModuleIdentity({self.id}: '{self.device.name}.{self.name}')"


def print_tree_recursive(node: ModuleIdentity, indent=0):
    print("  " * indent + f"{node.name} (ID: {node.id}) full_path: {node.name}")
    for child in node.submodule_list:
        print_tree_recursive(child, indent + 1)


class DeviceIdentity:
    __slots__ = (
        "id",
        "name",
        "key",
        "root",
        "modules",
        "path_lookup",
        "id_registry",
        "module_list",
        "device_ref",
        "_lock",
        "modules_table",
        "logger",
        "default_essential",
    )

    _VALID_NAME_REGEX = re.compile(r"^[a-z0-9_.]+$")

    def __init__(self, device_id: int, name: str, id_registry: "IDRegistry", device_ref=None, default_essential=True):
        self.id = device_id
        self.name = name
        # Immutable IDRegistry.device_lookup/discovery_log key - `name` is display-only and can be
        # changed later through IDRegistry.rename_device().
        self.key = name
        self.device_ref = device_ref
        self.id_registry = id_registry

        self.default_essential = default_essential

        self._lock = RLock()

        self.logger = id_registry.logger.child(name)

        self.modules_table = IndexedStringTable(initial_capacity=1024, use_hashes=True)

        # Create the Super Root
        # This module represents the device itself in the tree.
        root_id = self.id_registry.generate_module_id()
        self.root = ModuleIdentity(
            module_id=root_id,
            name=self.name.lower(),
            full_path="",  # Root has no path prefix
            depth=0,
            device_identity=self,
        )

        # Registries
        self.path_lookup: dict[str, ModuleIdentity] = {"": self.root}

        self.modules_table.register_name(root_id, "")

        self.id_registry.register_new_modules([(self.root, NO_PARENT)])

    def get_module(self, path: str, essential: bool | None = None) -> ModuleIdentity:
        """The module at `path`, registered with its missing parents if new. `essential` is a new
        module's flag (the device's default when None); an existing module keeps its own. Set
        before the module is published: a filter mask baked between registration and a later
        set_essential() keeps the old flag until the next module registers."""
        path = path.lower()

        if (m := self.path_lookup.get(path)) is not None:
            return m

        if not self._VALID_NAME_REGEX.match(path):
            raise ValueError(f"Invalid path: {path.encode()}")
        start_time = perf_counter_ns()
        # print(f"[DeviceIdentity] '{self.name}' => '{path}'")

        parts = path.split(".")

        # Start the traversal from the Super Root
        parent_node = self.root
        traversed_parts = []

        new_registrations = []  # Collect (Module, ParentID)
        last_part = len(parts) - 1

        with self._lock:
            if (m := self.path_lookup.get(path)) is not None:
                return m

            # Reserve and register under the registry lock: IDRegistry.module_count() may only count ids that
            # are registered, so no other device may register a later id while these are still reserved.
            with self.id_registry._lock:
                for part_index, part in enumerate(parts):
                    traversed_parts.append(part)
                    current_full_path = ".".join(traversed_parts)

                    if (target_node := parent_node.submodules.get(part)) is None:
                        global_id = self.id_registry.generate_module_id()

                        target_node = ModuleIdentity(
                            module_id=global_id,
                            name=part,
                            full_path=current_full_path,
                            depth=parent_node.depth + 1,
                            device_identity=self,
                            is_essential=(
                                essential
                                if essential is not None and part_index == last_part
                                else self.default_essential
                            ),
                        )

                        # Register in the local INGEST table for Numba
                        self.modules_table.register_name(global_id, current_full_path)

                        new_registrations.append((target_node, parent_node))

                    parent_node = target_node

                if new_registrations:
                    self.id_registry.register_new_modules([(node, parent.id) for node, parent in new_registrations])

                # Published only after registration: path_lookup is read without the lock, and a module found
                # there before it would carry an id beyond module_count(). Still under the registry lock, so
                # dump_discovery_log (which holds it) finds every logged module here.
                for node, parent in new_registrations:
                    self.path_lookup[node.name] = node
                    parent.submodules[node.short_name] = node
                    parent.submodule_list.append(node)

            if new_registrations:
                end_time = perf_counter_ns()
                for _node, _parent in new_registrations:
                    self.logger.info(
                        "id=%s tm_ms=%.4f len=%s name=%s",
                        _node.id,
                        (end_time - start_time) / 1_000_000,
                        len(new_registrations),
                        _node.name,
                    )

        return target_node

    def get_all_module_ids(self):
        """Returns a NumPy array of all module IDs belonging to this device."""
        # The modules_table tracks all modules registered to this specific device
        # We slice up to the current count to get the active IDs.
        # Ensure it returns the correct ID_TYPE defined in dtypes.
        with self._lock:
            return self.modules_table.get_active_ids().astype(dtypes.ID_TYPE, copy=False)

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"DeviceIdentity({self.id}: '{self.name}')"
