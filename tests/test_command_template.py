# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""The values of watch sliders, toggles and choices (utils/command_template.py): the command a
value becomes, its precision, readback parsing and slider positions."""

import pytest

from blinkview.utils.command_template import (
    LOG_POSITIONS,
    CommandTemplateError,
    SliderScale,
    decimals_of,
    match_choice,
    parse_number,
    parse_toggle_state,
    render_command,
    value_decimals,
)


class TestDecimals:
    @pytest.mark.parametrize(
        "number, expected", [(1, 0), (1.0, 0), (10, 0), (0.5, 1), (0.05, 2), (0.001, 3), (2.50, 1)]
    )
    def test_decimals_as_written(self, number, expected):
        assert decimals_of(number) == expected

    def test_the_ends_count_too(self):
        # A slider from 0.5 in steps of 1 lands on halves
        assert value_decimals(1, 0.5, 10) == 1
        assert value_decimals(1, 0, 100) == 0


class TestRenderCommand:
    def test_plain_placeholder_prints_an_int_without_decimals(self):
        assert render_command("set pwm {value}", 42, 0) == "set pwm 42"

    def test_plain_placeholder_prints_a_float_with_the_steps_decimals(self):
        assert render_command("gain {value}", 0.1 + 0.2, 2) == "gain 0.30"

    def test_format_spec(self):
        assert render_command("gain {value:.3f}", 1.5, 1) == "gain 1.500"
        assert render_command("reg {value:#x}", 255, 0) == "reg 0xff"

    def test_an_int_spec_rounds_a_float(self):
        assert render_command("n {value:d}", 41.6, 1) == "n 42"

    def test_json_braces_stay_as_written(self):
        assert render_command('{"pwm": {value}}', 7, 0) == '{"pwm": 7}'

    def test_every_placeholder_is_replaced(self):
        assert render_command("{value} {value:03d}", 5, 0) == "5 005"

    def test_no_placeholder_appends_the_value(self):
        assert render_command("set pwm", 42, 0) == "set pwm 42"

    def test_empty_template_sends_the_value_alone(self):
        assert render_command("", "led on") == "led on"

    def test_string_value_is_put_in_as_is(self):
        assert render_command("led {value}", "on") == "led on"

    def test_numeric_spec_on_a_string_value_parses_it(self):
        assert render_command("x {value:.1f}", "1") == "x 1.0"

    def test_bad_spec_raises(self):
        with pytest.raises(CommandTemplateError):
            render_command("x {value:zz}", 1.0, 1)
        with pytest.raises(CommandTemplateError):
            render_command("x {value:.1f}", "on")


class TestReadback:
    @pytest.mark.parametrize(
        "text, expected",
        [("42", 42.0), ("-1.5", -1.5), ("pwm=42 %", 42.0), ("0x1F", 31.0), ("1e3", 1000.0), (" .5", 0.5)],
    )
    def test_first_number(self, text, expected):
        assert parse_number(text) == expected

    @pytest.mark.parametrize("text", ["", "idle", None])
    def test_no_number(self, text):
        assert parse_number(text) is None

    @pytest.mark.parametrize(
        "text, expected",
        [("1", True), ("0", False), ("ON", True), ("false", False), ("2.0", True), ("led on", True), ("x", None)],
    )
    def test_toggle_state(self, text, expected):
        assert parse_toggle_state(text, "led on", "led off") == expected

    def test_choice_matches_text_then_number(self):
        assert match_choice("run", ["idle", "run"]) == 1
        assert match_choice("2.0", ["0", "1", "2"]) == 2
        assert match_choice("boost", ["0", "1"]) is None


class TestSliderScale:
    def test_linear_positions_and_values(self):
        scale = SliderScale(0, 100, 5)
        assert scale.positions == 20
        assert scale.to_value(3) == 15
        assert scale.to_position(15) == 3
        assert isinstance(scale.to_value(3), int)

    def test_float_steps_do_not_drift(self):
        scale = SliderScale(0, 1, 0.1)
        assert scale.to_value(3) == 0.3
        assert scale.snap(0.30000000000000004) == 0.3

    def test_snap_clamps_and_rounds_to_a_step(self):
        scale = SliderScale(10, 20, 2)
        assert scale.snap(5) == 10
        assert scale.snap(25) == 20
        assert scale.snap(13.2) == 14

    def test_an_end_off_the_step_grid_is_never_passed(self):
        scale = SliderScale(0, 10, 3)
        assert scale.snap(10) == 9

    def test_wrong_way_round_and_bad_step(self):
        scale = SliderScale(100, 0, -1)
        assert (scale.min_value, scale.max_value, scale.step) == (0, 100, 1)

    def test_log_scale(self):
        scale = SliderScale(1, 1000, 1, log_scale=True)
        assert scale.positions == LOG_POSITIONS
        assert scale.to_value(0) == 1
        assert scale.to_value(LOG_POSITIONS) == 1000
        assert scale.to_value(LOG_POSITIONS // 3) == 10
        assert scale.to_position(100) == 667

    def test_log_scale_needs_a_positive_min(self):
        assert SliderScale(0, 100, 1, log_scale=True).log_scale is False
