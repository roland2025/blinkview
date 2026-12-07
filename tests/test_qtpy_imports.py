# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src" / "blinkview"


def test_qt_is_imported_only_through_qtpy():
    """AGENTS.md: every Qt import goes through qtpy, so the binding can be swapped in one place."""
    direct = []
    for path in sorted(SRC.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
            if isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            elif isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            else:
                continue
            if any(name.split(".")[0] == "PySide6" for name in names):
                direct.append(f"{path.relative_to(SRC)}:{node.lineno}")

    assert direct == []
