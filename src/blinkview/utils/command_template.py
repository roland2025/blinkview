# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The values of a watch's sliders, toggles and choices (ui/widgets/watch_controls.py): putting a
value into the command it sends, the value's precision, reading a device's reported value back,
and where a value sits on a slider. Pure functions, no Qt.

See wiki:plans/watch-controls.md."""

import math
import re
from decimal import Decimal, InvalidOperation
from typing import Optional, Union

Number = Union[int, float]

# Only {value} and {value:<spec>} are replaced, so the braces of a JSON command stay as written.
_PLACEHOLDER = re.compile(r"\{value(?::([^{}]*))?\}")
# Format types that need an int: a float slider value is rounded first instead of failing.
_INT_FORMAT_TYPES = frozenset("dxXobc")
_NUMBER = re.compile(r"[-+]?(?:0[xX][0-9a-fA-F]+|(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)")

# A log slider has this many positions whatever its step: its steps are not evenly spaced.
LOG_POSITIONS = 1000
# QSlider takes an int range.
_MAX_POSITIONS = 2**31 - 1

_TRUE_WORDS = frozenset(("true", "on", "yes", "high", "enabled"))
_FALSE_WORDS = frozenset(("false", "off", "no", "low", "disabled"))


class CommandTemplateError(ValueError):
    """A template whose format spec does not fit the value; the message says which."""


def decimals_of(number: Number) -> int:
    """Decimal places as written: 0.05 -> 2, 1.0 -> 0, 10 -> 0."""
    try:
        exponent = Decimal(repr(number)).normalize().as_tuple().exponent
    except InvalidOperation:
        return 0
    return max(0, -exponent) if isinstance(exponent, int) else 0


def value_decimals(step: Number, min_value: Number, max_value: Number) -> int:
    """How many decimals a slider's values have: 0 means integers. Taken from the step and the
    ends, since a slider from 0.5 in steps of 1 still lands on halves."""
    return max(decimals_of(step), decimals_of(min_value), decimals_of(max_value))


def as_value(number: Number, decimals: int) -> Number:
    """number as the slider's own type: an int with 0 decimals, else a float rounded to them, so
    0.1 + 0.2 shows and sends as 0.3."""
    if decimals <= 0:
        return int(round(number))
    return round(float(number), decimals)


def format_value(number: Number, decimals: int) -> str:
    if decimals <= 0:
        return str(int(round(number)))
    return f"{float(number):.{decimals}f}"


def _render_one(value: Union[Number, str], spec: Optional[str], decimals: int) -> str:
    if isinstance(value, str):
        if not spec:
            return value
        # A toggle's "1"/"0" or a choice's value with a numeric spec
        number = parse_number(value)
        if number is None:
            raise CommandTemplateError(f"'{{value:{spec}}}' needs a number, got {value!r}")
        value = number
    if not spec:
        return format_value(value, decimals)
    if spec[-1] in _INT_FORMAT_TYPES:
        value = int(round(value))
    try:
        return format(value, spec)
    except (ValueError, TypeError) as e:
        raise CommandTemplateError(f"'{{value:{spec}}}': {e}") from None


def render_command(template: str, value: Union[Number, str], decimals: int = 0) -> str:
    """The command a control sends. `{value}` or `{value:<format spec>}` in the template is
    replaced; a template without one gets the value after a space, and an empty template sends
    the value alone (a toggle whose on/off values are whole commands)."""
    template = template or ""
    if not template.strip():
        return _render_one(value, None, decimals)
    if not _PLACEHOLDER.search(template):
        return f"{template} {_render_one(value, None, decimals)}"
    return _PLACEHOLDER.sub(lambda m: _render_one(value, m.group(1), decimals), template)


def parse_number(text: str) -> Optional[float]:
    """The first number in a device's message ('42', 'pwm=42 %', '0x1F'), or None."""
    if not text:
        return None
    match = _NUMBER.search(text)
    if match is None:
        return None
    token = match.group(0)
    try:
        if "x" in token or "X" in token:
            return float(int(token, 16))
        return float(token)
    except ValueError:
        return None


def parse_toggle_state(text: str, on_value: str, off_value: str) -> Optional[bool]:
    """Whether a device's message says a toggle is on: its own on/off value, a word like 'on' or
    'false', or a number (0 is off)."""
    if text is None:
        return None
    stripped = text.strip()
    if not stripped:
        return None
    lowered = stripped.lower()
    if on_value and lowered == on_value.strip().lower():
        return True
    if off_value and lowered == off_value.strip().lower():
        return False
    if lowered in _TRUE_WORDS:
        return True
    if lowered in _FALSE_WORDS:
        return False
    number = parse_number(stripped)
    if number is None:
        return None
    return number != 0


def match_choice(text: str, values: list) -> Optional[int]:
    """The index of the option a device's message names: the same text, else the same number."""
    if text is None:
        return None
    stripped = text.strip()
    if not stripped:
        return None
    for index, value in enumerate(values):
        if stripped == str(value).strip():
            return index
    number = parse_number(stripped)
    if number is None:
        return None
    for index, value in enumerate(values):
        option_number = parse_number(str(value))
        if option_number is not None and option_number == number:
            return index
    return None


class SliderScale:
    """Where a value sits on a slider of int positions 0..positions, linear or logarithmic, and
    the nearest value a step lands on. Ends given the wrong way round are swapped; a step that is
    not positive becomes 1."""

    __slots__ = ("min_value", "max_value", "step", "log_scale", "decimals", "positions")

    def __init__(self, min_value: Number, max_value: Number, step: Number, log_scale: bool = False):
        if not (isinstance(step, (int, float)) and step > 0 and math.isfinite(step)):
            step = 1
        if max_value < min_value:
            min_value, max_value = max_value, min_value
        if max_value == min_value:
            max_value = min_value + step
        self.min_value = min_value
        self.max_value = max_value
        self.step = step
        # A log scale needs both ends above 0.
        self.log_scale = bool(log_scale) and min_value > 0
        self.decimals = value_decimals(step, min_value, max_value)
        if self.log_scale:
            self.positions = LOG_POSITIONS
        else:
            self.positions = max(1, min(_MAX_POSITIONS, int(round((max_value - min_value) / step))))

    def snap(self, number: Number) -> Number:
        """The nearest value min + k * step, kept within min and max."""
        if not isinstance(number, (int, float)) or not math.isfinite(number):
            number = self.min_value
        number = min(max(number, self.min_value), self.max_value)
        k = round((number - self.min_value) / self.step)
        snapped = self.min_value + k * self.step
        if snapped > self.max_value + 1e-12:
            snapped -= self.step
        return as_value(min(max(snapped, self.min_value), self.max_value), self.decimals)

    def to_value(self, position: int) -> Number:
        position = min(max(position, 0), self.positions)
        if self.log_scale:
            ratio = self.max_value / self.min_value
            return self.snap(self.min_value * ratio ** (position / self.positions))
        return self.snap(self.min_value + position * self.step)

    def to_position(self, number: Number) -> int:
        number = min(max(number, self.min_value), self.max_value)
        if self.log_scale:
            ratio = self.max_value / self.min_value
            return int(round(self.positions * math.log(number / self.min_value) / math.log(ratio)))
        return min(self.positions, int(round((number - self.min_value) / self.step)))
