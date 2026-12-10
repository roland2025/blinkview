# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""One Numba cache for the whole test run: the in-process tests and the `blink` processes the
end-to-end tests start. It is the folder this environment's `blink` uses from this checkout
(numba_setup.export_numba_cache), so what the tests compile, a dev run of blink reuses.

Without it the in-process tests compiled into __pycache__ next to the sources while the started
blink processes used .numba_cache: every kernel twice, and after a kernel change the first started
blink compiled cold and could time out. Imported by conftest before anything imports numba, which
reads NUMBA_CACHE_DIR once, on import."""

import os
from pathlib import Path

from blinkview import __version__
from blinkview.core.numba_setup import numba_version_dir_name

REPO_ROOT = Path(__file__).resolve().parents[1]

# A NUMBA_CACHE_DIR set before the run is kept, for in-process tests and started processes alike
NUMBA_CACHE_DIR = os.environ.setdefault(
    "NUMBA_CACHE_DIR", str(REPO_ROOT / ".numba_cache" / __version__ / numba_version_dir_name())
)


def child_env_numba_cache(env: dict) -> dict:
    """Points a started blink at the run's cache. Set rather than inherited: a test that leaked
    another dir into os.environ (a tmp one) would make the child compile every kernel cold."""
    env["NUMBA_CACHE_DIR"] = NUMBA_CACHE_DIR
    return env
