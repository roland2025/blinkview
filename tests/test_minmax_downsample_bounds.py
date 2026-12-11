# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""nb_minmax_downsample_inplace writes up to 4 points per bin, and num_bins is the plot's width in
pixels. The overview's output arrays are a fixed 10000 points, so an overview wider than ~2500 px with
more samples than that wrote past them (boundscheck is off: heap corruption). The kernel must keep to
its output arrays whatever num_bins it is given.

The output arrays here are views of a longer array whose tail must stay untouched."""

import numpy as np
import pytest

from blinkview.ops.telemetry import nb_minmax_downsample_inplace

OUT_LEN = 100
SENTINEL = -12345.0


def run(count, num_bins, timestamps=None):
    x_ts = np.arange(count, dtype=np.int64) * 1000 if timestamps is None else timestamps
    x_plot = x_ts.astype(np.float64)
    rng = np.random.default_rng(1)
    y = rng.standard_normal((count, 1))
    backing_x = np.full(OUT_LEN + 4 * num_bins + 64, SENTINEL)
    backing_y = np.full(OUT_LEN + 4 * num_bins + 64, SENTINEL)
    n, y_min, y_max = nb_minmax_downsample_inplace(
        x_plot, x_ts, y, 0, 0, count, backing_x[:OUT_LEN], backing_y[:OUT_LEN], num_bins, 0
    )
    return n, y_min, y_max, backing_x, backing_y, x_plot, y


@pytest.mark.parametrize("count", [3_000, 100_000], ids=["copy-path", "binned-path"])
def test_more_bins_than_the_output_holds_stays_inside_it(count):
    n, y_min, y_max, backing_x, backing_y, _, y = run(count, num_bins=1000)

    assert n <= OUT_LEN
    assert (backing_x[OUT_LEN:] == SENTINEL).all()
    assert (backing_y[OUT_LEN:] == SENTINEL).all()
    # still the whole span: its first and last sample and its full value range
    assert backing_x[0] == 0.0
    assert backing_x[n - 1] == (count - 1) * 1000.0
    assert y_min == y[:, 0].min()
    assert y_max == y[:, 0].max()


def test_output_points_are_in_time_order():
    n, _, _, backing_x, _, _, _ = run(100_000, num_bins=1000)

    assert (np.diff(backing_x[:n]) > 0).all()


def test_bins_that_fit_are_left_as_asked():
    """A num_bins the output holds is not lowered: the downsampled shape stays the same."""
    count, num_bins = 100_000, 20
    n, *_ = run(count, num_bins)

    assert n > 2 * num_bins


def test_bursty_timestamps_stay_inside_the_output():
    """Many samples on the same few timestamps, with gaps: bins are crossed unevenly."""
    ts = np.repeat(np.arange(0, 50_000_000, 7919, dtype=np.int64), 16)
    n, _, _, backing_x, backing_y, _, _ = run(len(ts), num_bins=5000, timestamps=ts)

    assert n <= OUT_LEN
    assert (backing_x[OUT_LEN:] == SENTINEL).all()
    assert (backing_y[OUT_LEN:] == SENTINEL).all()
