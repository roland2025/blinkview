# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""`blink -p NAME` opens an existing profile; a missing one is an error, not a new empty profile."""

import sys
from types import SimpleNamespace

import pytest

from blinkview import __main__ as main_module
from blinkview.utils.project_settings import missing_profile_message


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = tmp_path / "proj"
    (root / ".blinkview" / "profiles" / "default").mkdir(parents=True)
    (root / ".blinkview" / "profiles" / "rtt").mkdir()
    (root / ".blinkview" / "project.json").write_text("{}")
    monkeypatch.setenv("BLINK_PROJECT_ROOT", str(root))
    return root


def test_existing_profile_has_no_message(project):
    assert missing_profile_message("rtt") is None


def test_missing_profile_lists_existing_and_how_to_create(project):
    msg = missing_profile_message("emulator")
    assert "Profile 'emulator' not found in project 'proj'" in msg
    assert "Profiles here: default, rtt" in msg
    assert "blink switch emulator --create" in msg


def test_name_is_sanitized_like_file_manager(project):
    (project / ".blinkview" / "profiles" / "my_board").mkdir()
    assert missing_profile_message("my-board") is None


def test_gui_exits_before_creating_anything(project, monkeypatch, capsys):
    opened = []
    monkeypatch.setattr("blinkview.gui.main", lambda args: opened.append(args))

    with pytest.raises(SystemExit) as e:
        main_module.run_gui(SimpleNamespace(profile="emulator"))

    assert e.value.code == 2
    assert opened == []
    assert not (project / ".blinkview" / "profiles" / "emulator").exists()
    assert "Profile 'emulator' not found" in capsys.readouterr().err


@pytest.mark.parametrize("profile", [None, "rtt"])
def test_gui_opens_without_profile_or_with_existing_one(project, monkeypatch, profile):
    opened = []
    monkeypatch.setattr("blinkview.gui.main", lambda args: opened.append(args))

    main_module.run_gui(SimpleNamespace(profile=profile))

    assert len(opened) == 1


def test_blink_dash_p_missing_profile_exits(project, monkeypatch, capsys):
    """The full argv path: `blink -p emulator` is routed to gui and stops there."""
    opened = []
    monkeypatch.setattr("blinkview.gui.main", lambda args: opened.append(args))
    monkeypatch.setattr(sys, "argv", ["blink", "-p", "emulator"])

    with pytest.raises(SystemExit) as e:
        main_module.main()

    assert e.value.code == 2
    assert opened == []
