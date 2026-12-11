# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import os
import sys
from pathlib import Path
from typing import Optional

from blinkview.utils.dev_mode import dev_print


def register_desktop_entry():
    if sys.platform != "linux":
        return

    import shutil

    from blinkview import ICON_PATH, __app_id__, __app_name__, __author__

    apps_dir = Path.home() / ".local" / "share" / "applications"
    desktop_file = apps_dir / f"{__app_id__}.desktop"

    # 1. Determine the path
    cmd_name = __app_name__.lower()
    exec_path = shutil.which(cmd_name) or f"{sys.executable} {Path(__file__).absolute()}"

    # 2. Prepare the desired content
    new_content = f"""[Desktop Entry]
Type=Application
Name={__app_name__}
Comment=Managed by {__author__}
Exec={exec_path}
Icon={ICON_PATH}
Terminal=false
Categories=Utility;Development;
StartupWMClass={__app_id__}
""".strip()

    # 3. Only write if necessary
    should_write = True
    if desktop_file.exists():
        existing_content = desktop_file.read_text().strip()
        if existing_content == new_content:
            should_write = False

    if should_write:
        apps_dir.mkdir(parents=True, exist_ok=True)
        desktop_file.write_text(new_content)
        desktop_file.chmod(0o755)
        print(f"DEBUG: Updated desktop entry at {desktop_file}")


def run(args, replay_mode: bool = False, replay_session_info=None):
    from qtpy.QtCore import QLoggingCategory, Qt, QTimer
    from qtpy.QtGui import QIcon
    from qtpy.QtWidgets import (
        QApplication,
    )

    if "QT_API" not in os.environ:
        os.environ["QT_API"] = "pyside6"

    from blinkview import ICON_PATH, __app_id__, __app_name__, __version__

    install_version: Optional[str] = None  # version to install when closing app

    def set_update_version(ver):
        nonlocal install_version
        install_version = ver

    try:
        if sys.platform == "linux":
            os.environ["QT_QPA_PLATFORM"] = "xcb"

        # Force Windows to show the custom icon in the taskbar
        if sys.platform == "win32":
            import ctypes

            try:
                myappid = f"{__app_id__}.{__version__}"
                ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID(myappid)
            except Exception:
                pass  # Fails gracefully on non-Windows systems

            # Use the 'getattr' or 'hasattr' approach to satisfy both Qt 5 and 6
            # because qtpy cannot export what the underlying C++ library removed.

            if hasattr(Qt, "AA_EnableHighDpiScaling"):
                QApplication.setAttribute(Qt.AA_EnableHighDpiScaling)

            if hasattr(Qt, "AA_UseHighDpiPixmaps"):
                QApplication.setAttribute(Qt.AA_UseHighDpiPixmaps)

            # For Qt 6 / PySide6, this is the modern way to handle fractional scaling
            # (like 125% or 175% windows scaling)
            if hasattr(Qt, "HighDpiScaleFactorRoundingPolicy"):
                QApplication.setHighDpiScaleFactorRoundingPolicy(Qt.HighDpiScaleFactorRoundingPolicy.PassThrough)
        else:
            register_desktop_entry()

        # Some monitors' color profiles (e.g. Samsung U32J59x) have a description tag Qt can't
        # parse; Qt skips the profile but logs "qt.gui.icc: fromIccProfile: Failed to parse
        # description" each time it reads it. QT_LOGGING_RULES still overrides this.
        QLoggingCategory.setFilterRules("qt.gui.icc=false")

        # The plotter's GPU mode embeds a native GL window (createWindowContainer); without this
        # its sibling widgets would be turned into native windows too.
        QApplication.setAttribute(Qt.ApplicationAttribute.AA_DontCreateNativeWidgetSiblings)

        app = QApplication(sys.argv)

        app.setApplicationName(__app_name__)
        app.setDesktopFileName(__app_id__)  # no .desktop suffix: Qt strips it and warns

        app.setStyle("Fusion")
        use_qdarktheme = True
        if use_qdarktheme:
            dev_print("DEBUG: About to import qdarktheme...")
            import qdarktheme

            dev_print("DEBUG: qdarktheme imported!")

            qdarktheme.setup_theme("dark", corner_shape="sharp")
            custom_tooltips = """
            QToolTip {
                background-color: #1e1f22; /* Deep charcoal (PyCharm tooltip bg) */
                color: #bcbec4;            /* Soft light gray text */
                border: 1px solid #4e5157; /* Subtle border for definition */
                padding: 5px;              /* Breathe room */
                border-radius: 0px;        /* Sharp corners to match your 'sharp' setting */
            }
            """
            app.setStyleSheet(app.styleSheet() + custom_tooltips)

        dev_print(f"ICON_PATH: {ICON_PATH}")
        # Set the global application icon
        app.setWindowIcon(QIcon(str(ICON_PATH)))

        from blinkview.core.settings_manager import SettingsManager

        settings = SettingsManager()

        from blinkview.utils.install_info import UpdateSource, resolve_update_source

        update_source = resolve_update_source(settings)

        # Only a source checkout needs its repo path (git updates, Numba cache next to the repo);
        # a package install has no repo to point at.
        if update_source == UpdateSource.GIT:
            from blinkview.ui.widgets.update_widget import UpdateWidget

            if not UpdateWidget.ensure_update_path(settings):
                print("Update path setup aborted by user. Exiting.")
                sys.exit(0)

        # Up until BlinkMainWindow reveals every restored window at once (plans/startup-splash.md).
        # After the update-path dialog, so the two don't overlap.
        from blinkview.ui.windows.startup_splash import StartupSplash

        splash = StartupSplash()
        splash.center_on_cursor_screen()
        splash.show()
        splash.paint_now()

        # 2. Export Numba Cache BEFORE importing Registry/Kernels
        from blinkview.core.numba_setup import export_numba_cache

        cache_path = export_numba_cache(settings, update_source)
        dev_print(f"Numba cache exported to: {cache_path}")

        splash.set_status("Loading profile...")
        splash.paint_now()

        from blinkview.core.profile_params import ProfileParamError
        from blinkview.core.registry import Registry

        # Passed straight into the constructor (not set on registry.file_manager afterward) so
        # both FileManager (get_config_path/get_session_path's replay/ scratch redirect - see
        # FileManager._redirect_to_replay_scratch) and IDRegistry (rehydrating itself from any
        # persisted cold storage under this same session - see IDRegistry.__init__) see it from
        # their own construction, not as a later side effect.
        try:
            registry = Registry(
                session_name=args.session,
                profile_name=args.profile,
                log_dir=args.logdir,
                config_path=args.config,
                settings=settings,
                replay_mode=replay_mode,
                replay_source_dir=Path(replay_session_info.path) if replay_session_info is not None else None,
                param_args=getattr(args, "param", None),
                params_files=getattr(args, "params", None),
            )
        except ProfileParamError as e:
            print(f"Error: {e}", file=sys.stderr)
            sys.exit(2)

        splash.set_status("Loading interface...")
        splash.paint_now()

        from blinkview.ui.main_window import BlinkMainWindow

        viewer = BlinkMainWindow(registry, set_update_version=set_update_version, main_thread_gc=True, splash=splash)
        viewer.setWindowOpacity(0)
        viewer.show()

        def finalize_ui_restore():
            # Because this runs AFTER app.exec() starts, Qt's geometry math will be flawless.
            viewer.load_ui_state()

            if replay_session_info is not None:
                viewer.start_replay(replay_session_info)

        # Schedule the restoration to happen on the very first frame of the Event Loop
        QTimer.singleShot(50, finalize_ui_restore)
        exit_code = app.exec()

        # print_used_modules()

        sys.exit(exit_code)
    finally:
        if install_version is not None:
            from blinkview.utils.updater import make_updater

            updater = make_updater()
            updater.install(install_version)


def main():
    import argparse

    from blinkview.ui.cli_args import setup_gui_parser

    parser = argparse.ArgumentParser(description="BlinkView - A Real-Time Telemetry Visualization Tool")
    setup_gui_parser(parser)
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
