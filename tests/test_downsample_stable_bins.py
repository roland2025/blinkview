# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""A redraw that only adds data, or moves the view, must draw the bins both redraws cover with the
same points. Bin edges that started at the first sample, with a width from the samples' span,
moved with every new sample: every bin re-picked its min and max, and the curve shimmered."""

import numpy as np
import pytest

from blinkview.core import dtypes
from blinkview.core.buffers import ReplayWindowBuffer
from blinkview.core.types.log_batch import TelemetryBatch
from blinkview.ops.telemetry import (
    PLOT_INTERPOLATION_MODE_LINEAR,
    nb_downsample_inplace,
    nb_slice_and_downsample,
    nb_stable_bin_ns,
)

BASE_NS = 1_796_900_000_000_000_000  # an epoch time: view ranges in float seconds lose ~200 ns here
RATE_HZ = 1000
VIEW_S = 10.0
BINS = 400
# Points this close to either end of what two redraws share can come from a bin only one of them
# fills completely; a bin is at most 1.25x the view's share per pixel.
MARGIN_S = 3 * VIEW_S / BINS


def samples(first, count):
    ts = BASE_NS + np.arange(first, first + count, dtype=np.int64) * (1_000_000_000 // RATE_HZ)
    rng = np.random.default_rng(7)
    y = rng.standard_normal(first + count)[first:]
    return ts, y


def main_points(first, count, t_min_s, t_max_s):
    ts, y = samples(first, count)
    buf = ReplayWindowBuffer(capacity=count, num_channels=1)
    buf.update(
        TelemetryBatch(
            times=(ts / 1e9).astype(dtypes.PLOT_TS_TYPE),
            times_int64=ts,
            values=y.reshape(-1, 1).astype(dtypes.PLOT_VAL_TYPE),
            watermark=0,
        )
    )
    out_x = np.zeros(50_000, dtype=dtypes.PLOT_TS_TYPE)
    out_y = np.zeros(50_000, dtype=dtypes.PLOT_VAL_TYPE)
    n, _, _ = nb_slice_and_downsample(
        buf.bundle(), 0, out_x, out_y, t_min_s, t_max_s, BINS, PLOT_INTERPOLATION_MODE_LINEAR
    )
    assert BINS < n < count  # binned, not copied
    return out_x[:n].copy(), out_y[:n].copy()


def overview_points(first, count, bins=BINS):
    ts, y = samples(first, count)
    out_x = np.zeros(10_000, dtype=dtypes.PLOT_TS_TYPE)
    out_y = np.zeros(10_000, dtype=dtypes.PLOT_VAL_TYPE)
    n, _, _ = nb_downsample_inplace(
        (ts / 1e9).astype(dtypes.PLOT_TS_TYPE),
        ts,
        y.reshape(-1, 1).astype(dtypes.PLOT_VAL_TYPE),
        0,
        0,
        count,
        out_x,
        out_y,
        bins,
        PLOT_INTERPOLATION_MODE_LINEAR,
    )
    assert bins < n < count
    return out_x[:n].copy(), out_y[:n].copy()


def between(points, lo_s, hi_s):
    x, y = points
    keep = (x >= lo_s + MARGIN_S) & (x <= hi_s - MARGIN_S)
    assert keep.sum() > BINS // 2  # the comparison covers a good part of the curve
    return x[keep], y[keep]


def assert_same(a, b):
    np.testing.assert_array_equal(a[0], b[0])
    np.testing.assert_array_equal(a[1], b[1])


BASE_S = BASE_NS / 1e9


def test_new_data_leaves_a_still_view_alone():
    """A step follow: the view holds while data comes in."""
    before = main_points(0, 6_000, BASE_S, BASE_S + VIEW_S)
    after = main_points(0, 6_500, BASE_S, BASE_S + VIEW_S)

    assert_same(between(before, BASE_S, BASE_S + 6.0), between(after, BASE_S, BASE_S + 6.0))


def test_a_view_range_off_by_float_rounding_draws_the_same():
    """The same view, read back from pyqtgraph, differs by a few hundred ns at epoch seconds."""
    before = main_points(0, 6_000, BASE_S, BASE_S + VIEW_S)
    after = main_points(0, 6_000, BASE_S + 3e-7, BASE_S + VIEW_S - 2e-7)

    assert_same(between(before, BASE_S, BASE_S + 6.0), between(after, BASE_S, BASE_S + 6.0))


def test_a_scrolling_view_redraws_what_it_still_shows_the_same():
    """A scroll follow: the view moves on by what came in (not a whole number of bins)."""
    before = main_points(0, 10_000, BASE_S, BASE_S + VIEW_S)
    after = main_points(487, 10_000, BASE_S + 0.487, BASE_S + 0.487 + VIEW_S)

    shared = (BASE_S + 0.487, BASE_S + VIEW_S)
    assert_same(between(before, *shared), between(after, *shared))


def test_the_overview_of_a_rolling_buffer_redraws_what_it_still_holds_the_same():
    """A full ring: the oldest samples drop out as new ones come in."""
    before = overview_points(0, 60_000)
    after = overview_points(500, 60_000)

    shared = (BASE_S + 0.5, BASE_S + 60.0)
    assert_same(between(before, *shared), between(after, *shared))


@pytest.mark.parametrize("span_ns", [1, 999, 10_000_000_000, 600_000_000_000, 12_345_678_901])
@pytest.mark.parametrize("num_bins", [1, 400, 2_497])
def test_a_stable_width_is_at_least_the_share_and_at_most_a_quarter_more(span_ns, num_bins):
    share = span_ns / num_bins
    width = int(nb_stable_bin_ns(span_ns, num_bins))

    assert width >= share
    assert width <= max(4, 1.25 * (share + 1))
    power = 1 << (width.bit_length() - 3)  # width is 4..7 times a power of two
    assert width % power == 0 and 4 <= width // power <= 7


def test_a_stable_width_holds_through_small_changes_of_the_span():
    widths = {int(nb_stable_bin_ns(10_000_000_000 + jitter, BINS)) for jitter in range(-500, 501, 50)}

    assert len(widths) == 1
