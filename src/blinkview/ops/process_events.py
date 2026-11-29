# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The ADB process monitor's per-batch scan (io/adb_process_monitor.py): which rows are
ActivityManager's (process start and exit lines) and which PIDs the monitor has not seen yet."""

import numpy as np

from blinkview.core import dtypes
from blinkview.core.numba_config import app_njit

# Linux's PID_MAX_LIMIT on 64-bit, the most a device's pid_max can be set to
PID_LIMIT = 4_194_304


def new_seen_bitmap() -> np.ndarray:
    """One bit per possible PID (512 KB), for nb_scan_process_rows."""
    return np.zeros(PID_LIMIT // 8, dtype=np.uint8)


@app_njit()
def nb_scan_process_rows(bundle, am_module, seen_bits, am_rows_out, new_pids_out):
    """Writes the indices of `am_module`'s rows to `am_rows_out` and every PID whose bit in
    `seen_bits` is clear to `new_pids_out`, setting its bit. Returns (am_count, new_count).

    A full `new_pids_out` leaves the remaining new PIDs' bits clear, so a later batch reports
    them. `am_rows_out` should hold the bundle's capacity; rows past its end are dropped."""
    count = bundle.size[0]
    modules = bundle.modules
    pids = bundle.pids
    check_pids = bundle.has_pids
    am_cap = am_rows_out.shape[0]
    new_cap = new_pids_out.shape[0]
    pid_limit = seen_bits.shape[0] * 8

    am_count = 0
    new_count = 0
    for i in range(count):
        if modules[i] == am_module and am_count < am_cap:
            am_rows_out[am_count] = i
            am_count += 1

        if check_pids and new_count < new_cap:
            pid = np.int64(pids[i])
            if 0 < pid < pid_limit:
                byte_idx = pid >> 3
                mask = np.uint8(1 << (pid & 7))
                if (seen_bits[byte_idx] & mask) == 0:
                    seen_bits[byte_idx] |= mask
                    new_pids_out[new_count] = dtypes.ID_TYPE(pid)
                    new_count += 1

    return am_count, new_count
