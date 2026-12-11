# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from typing import NamedTuple

import numpy as np


class TelemetryBufferBundle(NamedTuple):
    x_data: np.ndarray
    x_data_int64: np.ndarray
    y_data: np.ndarray
    data_start: int
    data_size: int


class TelemetryPyramid(NamedTuple):
    """A module's min/max pyramid (ops/telemetry_pyramid.py, wiki:plans/plot-history-pyramid.md).

    Rows [k * buckets, (k + 1) * buckets) are level k's ring, a bucket's slot being its absolute
    bucket number mod `buckets`; the next PYRAMID_MAX_LEVELS rows hold, per level, the bucket a
    fold is still filling, and the last row is a one-sample scratch row. 1-D arrays hold one value
    per bucket of the module, 2-D ones (rows, channels) one per channel, in Fortran order."""

    ids: np.ndarray  # int64 bucket number per row, PYRAMID_EMPTY_ID when the row holds none
    counts: np.ndarray  # int64 samples in the bucket
    t_first: np.ndarray  # int64 ns of the bucket's oldest sample
    t_last: np.ndarray  # int64 ns of its newest sample
    mn: np.ndarray
    mx: np.ndarray
    first: np.ndarray
    last: np.ndarray
    min_first: np.ndarray  # uint8: 1 when the min sample comes no later than the max one
    level_max: np.ndarray  # int64 newest bucket number written, per level
    bounds: np.ndarray  # int64 [oldest, newest] sample ns ever folded; [max, min] while empty
    buckets: int  # slots per level, a power of two
    n_levels: int


class TsWindowBundle(NamedTuple):
    """A [start_ts, end_ts] epoch-ns bound pair for a playback-scrub telemetry extraction -
    same inclusive-upper/inclusive-lower semantics as segment_filter/segment_filter_reversed's
    start_ts/end_ts (ops/segments.py), reused here rather than flattened into two more
    positional kernel params (numba-njit skill Sec 2)."""

    start_ts: np.int64
    end_ts: np.int64
