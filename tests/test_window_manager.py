# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Tests for src/blinkview/ui/utils/window_manager.py - the deadzone-filtered geometry capture/
restore helpers and the WindowManager class that tracks floating (detached) tool windows for
save/restore across sessions."""

import shiboken6
from qtpy.QtCore import Qt
from qtpy.QtWidgets import QWidget

from blinkview.ui.utils import window_manager
from blinkview.ui.utils.window_manager import (
    WindowManager,
    get_window_geometry_data,
    restore_window_geometry_safe,
)


class FakeContent(QWidget):
    """Stand-in for a floating window's inner tool widget (e.g. LogViewerWidget).
    Must be a real QObject/QWidget - WindowManager.register() connects to its `destroyed`
    signal, which a plain Python object doesn't have."""

    def __init__(self, tab_name="Tool", state=None):
        super().__init__()
        self.tab_name = tab_name
        self._state = state if state is not None else {"filter": "abc"}

    def get_state(self):
        return self._state


class TestGetWindowGeometryData:
    def test_first_capture_has_no_deadzone_and_caches_the_result(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(50, 60, 300, 200)
        assert not hasattr(window, "_last_saved_geo")

        data = get_window_geometry_data(window)

        frame = window.frameGeometry()
        assert data["frame_pos"] == [frame.x(), frame.y()]
        assert data["client_size"] == [window.width(), window.height()]
        assert window._last_saved_geo is data

    def test_small_movement_within_deadzone_returns_the_cached_geometry_unchanged(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(50, 60, 300, 200)
        first = get_window_geometry_data(window)

        # Nudge by less than the 15px deadzone threshold on every axis.
        window.setGeometry(55, 63, 305, 197)
        second = get_window_geometry_data(window)

        assert second is first
        assert window._last_saved_geo is first

    def test_large_movement_outside_deadzone_returns_and_caches_new_geometry(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(50, 60, 300, 200)
        first = get_window_geometry_data(window)

        window.setGeometry(500, 500, 640, 480)
        second = get_window_geometry_data(window)

        assert second is not first
        frame = window.frameGeometry()
        assert second["frame_pos"] == [frame.x(), frame.y()]
        assert second["client_size"] == [640, 480]
        assert window._last_saved_geo is second


class TestRestoreWindowGeometrySafe:
    def test_empty_geo_dict_is_a_no_op(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)

        restore_window_geometry_safe(window, {})

        assert not hasattr(window, "_last_saved_geo")

    def test_geometry_blob_is_restored_via_restoreGeometry(self, qapp, qtbot):
        source = QWidget()
        qtbot.addWidget(source)
        source.setGeometry(75, 85, 250, 175)
        saved = get_window_geometry_data(source)

        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(0, 0, 100, 100)

        restore_window_geometry_safe(window, saved)

        assert window.width() == 250
        assert window.height() == 175

    def test_frame_pos_and_client_size_move_and_resize_the_window(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(0, 0, 100, 100)

        restore_window_geometry_safe(window, {"frame_pos": [200, 150], "client_size": [400, 300]})

        assert window._last_saved_geo == {"frame_pos": [200, 150], "client_size": [400, 300]}
        assert window.width() == 400
        assert window.height() == 300
        # Under offscreen there's no window-manager decoration, so title_bar_height is 0 and the
        # frame should land exactly on frame_pos.
        frame = window.frameGeometry()
        assert [frame.x(), frame.y()] == [200, 150]

    def test_minimized_window_is_unminimized(self, qapp, qtbot):
        """Applying a View layout to a window the user minimized must bring it back -
        restoreGeometry() alone leaves the minimized bit set."""
        from qtpy.QtCore import Qt

        source = QWidget()
        qtbot.addWidget(source)
        source.setGeometry(75, 85, 250, 175)
        saved = get_window_geometry_data(source)

        window = QWidget()
        qtbot.addWidget(window)
        window.show()
        window.setWindowState(Qt.WindowState.WindowMinimized)

        restore_window_geometry_safe(window, saved)

        assert not window.windowState() & Qt.WindowState.WindowMinimized

    def test_off_screen_window_with_reattach_hook_schedules_a_reattach(self, qapp, qtbot, monkeypatch):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(0, 0, 100, 100)

        reattach_calls = []
        window.reattach_to_main = lambda: reattach_calls.append(True)

        monkeypatch.setattr(
            "blinkview.ui.utils.window_manager.QGuiApplication.screenAt", staticmethod(lambda point: None)
        )
        scheduled = []
        monkeypatch.setattr(
            "blinkview.ui.utils.window_manager.QTimer.singleShot", lambda ms, cb: scheduled.append(cb) or cb()
        )

        restore_window_geometry_safe(window, {"frame_pos": [10, 10], "client_size": [50, 50]})

        assert reattach_calls == [True]
        assert len(scheduled) == 1

    def test_off_screen_window_without_reattach_hook_moves_to_primary_screen_center(self, qapp, qtbot, monkeypatch):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(0, 0, 100, 100)
        assert not hasattr(window, "reattach_to_main")

        monkeypatch.setattr(
            "blinkview.ui.utils.window_manager.QGuiApplication.screenAt", staticmethod(lambda point: None)
        )

        restore_window_geometry_safe(window, {"frame_pos": [10, 10], "client_size": [50, 50]})

        from qtpy.QtGui import QGuiApplication

        primary = QGuiApplication.primaryScreen()
        expected_center = primary.availableGeometry().center() - window.rect().center()
        assert (window.x(), window.y()) == (expected_center.x(), expected_center.y())


class TestWindowManagerRegistration:
    def test_register_and_raise_window_by_tab_name(self, qapp, qtbot):
        wm = WindowManager()
        window = QWidget()
        qtbot.addWidget(window)
        content = FakeContent(tab_name="Logs")
        qtbot.addWidget(content)

        wm.register(window, content)

        assert wm.raise_window("Logs") is True
        assert wm.raise_window("Nonexistent") is False

    def test_deregister_removes_a_tracked_window(self, qapp, qtbot):
        wm = WindowManager()
        window = QWidget()
        qtbot.addWidget(window)
        content = FakeContent()
        qtbot.addWidget(content)
        wm.register(window, content)

        wm.deregister(window)

        assert wm.raise_window(content.tab_name) is False

    def test_deregister_of_an_untracked_window_is_a_no_op(self, qapp, qtbot):
        wm = WindowManager()
        window = QWidget()
        qtbot.addWidget(window)

        wm.deregister(window)  # never registered - must not raise

    def test_window_is_auto_deregistered_when_destroyed(self, qapp, qtbot):
        # Uses shiboken6.delete() for an immediate, synchronous C++ destruction (firing
        # `destroyed` right away) instead of deleteLater() + pumping the event loop for a fixed
        # wall-clock time - the latter is vulnerable to unrelated stray QTimers left behind by
        # other test modules (sharing the same process-wide QApplication) firing during the wait
        # and failing THIS test with an unrelated RuntimeError.
        wm = WindowManager()
        window = QWidget()
        content = FakeContent(tab_name="AutoGone")
        qtbot.addWidget(content)
        wm.register(window, content)
        assert wm.raise_window("AutoGone") is True

        shiboken6.delete(window)

        assert wm.raise_window("AutoGone") is False


class TestGetWindowsState:
    def test_returns_serializable_state_for_each_registered_window(self, qapp, qtbot):
        wm = WindowManager()
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(20, 30, 200, 150)
        window.reattach_on_close = True
        content = FakeContent(tab_name="Watch", state={"expr": "x+1"})
        qtbot.addWidget(content)
        wm.register(window, content)

        states = wm.get_windows_state()

        assert len(states) == 1
        state = states[0]
        assert state["class"] == "FakeContent"
        assert state["name"] == "Watch"
        assert state["params"] == {"expr": "x+1"}
        assert state["reattach_on_close"] is True
        assert "frame_pos" in state["window_geometry"]

    def test_falls_back_to_tab_params_when_content_has_no_get_state(self, qapp, qtbot):
        wm = WindowManager()
        window = QWidget()
        qtbot.addWidget(window)

        class NoGetState(QWidget):
            tab_name = "Plain"
            tab_params = {"a": 1}

        content = NoGetState()
        qtbot.addWidget(content)
        wm.register(window, content)

        states = wm.get_windows_state()

        assert states[0]["params"] == {"a": 1}

    def test_skips_a_window_whose_native_object_was_already_deleted(self, qapp, qtbot):
        wm = WindowManager()

        class DeletedWindow:
            def frameGeometry(self):
                raise RuntimeError("wrapped C++ object of type QWidget has been deleted")

        wm._windows[DeletedWindow()] = FakeContent(tab_name="Ghost")

        states = wm.get_windows_state()

        assert states == []


class TestCloseAll:
    def test_closes_and_clears_all_tracked_windows(self, qapp, qtbot):
        wm = WindowManager()
        w1, w2 = QWidget(), QWidget()
        qtbot.addWidget(w1)
        qtbot.addWidget(w2)
        c1, c2 = FakeContent(tab_name="One"), FakeContent(tab_name="Two")
        qtbot.addWidget(c1)
        qtbot.addWidget(c2)
        wm.register(w1, c1)
        wm.register(w2, c2)

        wm.close_all()

        assert wm._windows == {}

    def test_tolerates_a_window_whose_close_raises(self, qapp, qtbot):
        wm = WindowManager()

        class BrokenWindow:
            def close(self):
                raise RuntimeError("already deleted")

            def deleteLater(self):
                pass

        wm._windows[BrokenWindow()] = FakeContent()

        wm.close_all()  # must not raise

        assert wm._windows == {}


class RecordingWindow(QWidget):
    """Records the hide/show of a re-map, so it can be told apart from a plain raise."""

    def __init__(self):
        super().__init__()
        self.calls = []

    def hide(self):
        self.calls.append("hide")
        super().hide()

    def show(self):
        self.calls.append("show")
        super().show()


class PlainWindow:
    """A non-Qt stand-in, as the UI-state tests use: raise_/activateWindow and nothing else."""

    def __init__(self):
        self.raised = False
        self.activated = False

    def raise_(self):
        self.raised = True

    def activateWindow(self):
        self.activated = True


class TestBringToFrontAll:
    """bring_to_front_all(): the startup reveal, bottom-to-top. Where the window manager ignores
    raise/activate requests (window_manager_may_refuse_requests()) each window is re-mapped, which
    is what measurably lands it in front; see that function's docstring."""

    def test_every_window_is_raised_and_activated(self, qapp, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: False)
        windows = [PlainWindow(), PlainWindow()]

        window_manager.bring_to_front_all(windows)

        assert all(w.raised and w.activated for w in windows)

    def test_no_remap_where_requests_are_honored(self, qapp, qtbot, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: False)
        window = RecordingWindow()
        qtbot.addWidget(window)
        window.show()
        window.calls.clear()

        window_manager.bring_to_front_all([window])

        assert window.calls == []
        assert window.isVisible()

    def test_each_window_is_remapped_in_order_main_window_last(self, qapp, qtbot, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: True)
        order = []
        monkeypatch.setattr("blinkview.ui.utils.window_manager.remap_to_front", lambda w: order.append(w.windowTitle()))
        floating, main = RecordingWindow(), RecordingWindow()
        floating.setWindowTitle("floating")
        main.setWindowTitle("main")
        for window in (floating, main):
            qtbot.addWidget(window)
            window.show()

        window_manager.bring_to_front_all([floating, main])

        assert order == ["floating", "main"]

    def test_the_last_window_gets_the_taskbar_alert(self, qapp, qtbot, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: True)
        alerted = []
        monkeypatch.setattr(window_manager.QApplication, "alert", staticmethod(lambda w, *a: alerted.append(w)))
        floating, main = RecordingWindow(), RecordingWindow()
        for window in (floating, main):
            qtbot.addWidget(window)
            window.show()

        window_manager.bring_to_front_all([floating, main])

        assert alerted == [main]

    def test_an_invisible_or_non_qt_window_is_not_remapped(self, qapp, qtbot, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: True)
        remapped = []
        monkeypatch.setattr("blinkview.ui.utils.window_manager.remap_to_front", remapped.append)
        hidden = RecordingWindow()
        qtbot.addWidget(hidden)  # never shown
        stand_in = PlainWindow()

        window_manager.bring_to_front_all([hidden, stand_in])

        assert remapped == []
        assert stand_in.raised and stand_in.activated

    def test_no_windows_at_all_is_a_no_op(self, qapp, monkeypatch):
        monkeypatch.setattr("blinkview.ui.utils.window_manager.window_manager_may_refuse_requests", lambda: True)

        window_manager.bring_to_front_all([])  # a start with neither floating nor main window


class TestRemapToFront:
    """remap_to_front(): hide + show, which gives the window manager a new native window to place,
    and re-applies the geometry that new window starts without."""

    def test_the_window_is_re_mapped_and_stays_visible(self, qapp, qtbot):
        window = RecordingWindow()
        qtbot.addWidget(window)
        window.show()
        window.calls.clear()

        window_manager.remap_to_front(window)

        assert window.calls == ["hide", "show"]
        assert window.isVisible()

    def test_the_last_saved_geometry_is_re_applied(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(40, 50, 320, 240)
        window.show()
        saved = get_window_geometry_data(window)
        window.setGeometry(400, 500, 100, 100)

        window_manager.remap_to_front(window)

        assert window.frameGeometry().x() == saved["frame_pos"][0]
        assert window.frameGeometry().y() == saved["frame_pos"][1]
        assert [window.width(), window.height()] == saved["client_size"]

    def test_a_window_without_saved_geometry_is_just_re_mapped(self, qapp, qtbot):
        window = QWidget()
        qtbot.addWidget(window)
        window.setGeometry(40, 50, 320, 240)
        window.show()
        assert not hasattr(window, "_last_saved_geo")

        window_manager.remap_to_front(window)

        assert window.isVisible()
        assert [window.width(), window.height()] == [320, 240]


class TestStartupSplashFlags:
    """plans/startup-splash.md + window_manager.keep_above_while_starting(): the splash can only
    be a Qt.SplashScreen where the window manager honors raise/activate requests."""

    def test_where_requests_may_be_refused_it_is_a_normal_keep_above_window(self, qapp, monkeypatch):
        monkeypatch.setattr("blinkview.ui.windows.startup_splash.keep_above_while_starting", lambda: True)
        from blinkview.ui.windows.startup_splash import StartupSplash

        flags = StartupSplash().windowFlags()

        assert flags & Qt.WindowStaysOnTopHint
        assert flags & Qt.FramelessWindowHint
        # The window TYPE is what KWin layers by, and a splash type ignores the keep-above hint.
        assert flags & Qt.WindowType_Mask == Qt.Window

    def test_otherwise_it_stays_a_splash_screen_without_its_own_taskbar_button(self, qapp, monkeypatch):
        monkeypatch.setattr("blinkview.ui.windows.startup_splash.keep_above_while_starting", lambda: False)
        from blinkview.ui.windows.startup_splash import StartupSplash

        flags = StartupSplash().windowFlags()

        assert flags & Qt.WindowType_Mask == Qt.SplashScreen
        assert flags & Qt.FramelessWindowHint
        assert not flags & Qt.WindowStaysOnTopHint
