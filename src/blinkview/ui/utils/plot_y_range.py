# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import math


def update_hysteresis_range(state: dict, y_min: float, y_max: float) -> bool:
    """Moves a plot's y range (`state`: "init", "min", "max") to fit [y_min, y_max] plus 5 %, but
    only when the data leaves the range or fills less than 75 % of it. Refitting every redraw
    would make the axis twitch with each new sample. Returns True when the range changed.
    Shared by both plotter renderers (pyqtgraph and ImPlot)."""
    if math.isnan(y_min) or math.isnan(y_max) or math.isinf(y_min) or math.isinf(y_max):
        return False

    data_span = y_max - y_min
    padding = data_span * 0.05 if data_span > 0 else 1.0

    if not state.get("init"):
        should_update = True
    elif y_min < state["min"] or y_max > state["max"]:
        should_update = True
    else:
        should_update = data_span < (state["max"] - state["min"]) * 0.75

    if should_update:
        state["init"] = True
        state["min"] = y_min - padding
        state["max"] = y_max + padding
    return should_update
