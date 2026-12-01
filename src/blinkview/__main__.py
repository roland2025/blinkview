# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

import faulthandler
import sys
from argparse import ArgumentParser

from blinkview.ui.cli_args import setup_gui_parser, setup_replay_parser


def run_init(args):
    from blinkview.utils.project_settings import ProjectSettings, init_agent_project

    if args.agent:
        try:
            init_agent_project(args.path)
        except ValueError as e:
            print(f"Error: {e}")
            sys.exit(1)
        return

    ProjectSettings.init(args.path)


def exit_if_profile_missing(args):
    """An explicit -p must name an existing profile (see missing_profile_message)."""
    if args.profile is None:
        return

    from blinkview.utils.project_settings import missing_profile_message

    msg = missing_profile_message(args.profile)
    if msg:
        print(f"Error: {msg}", file=sys.stderr)
        sys.exit(2)


def run_gui(args):
    exit_if_profile_missing(args)

    from .gui import main

    main(args)


def run_setup(args):
    from .ui.setup import run_setup as main

    main(args)


def run_cli(args):
    from .cli import main

    main()


def run_daemon(args):
    print(f"Starting Daemon on port: {args.port}")


def apply_session_profile(args, session_info):
    """Replays with the profile the session was recorded with (metadata.json config.profile)
    unless --profile/--config was given explicitly. Only if that profile still exists in this
    workspace - FileManager creates a missing profile dir on the fly, so a renamed/deleted
    profile would otherwise silently open as a brand-new empty one."""
    if args.profile is not None or args.config is not None or not session_info.profile:
        return

    from blinkview.utils.project_settings import get_workspace_dir

    if (get_workspace_dir() / "profiles" / session_info.profile).is_dir():
        args.profile = session_info.profile
        print(f"Using session's profile '{session_info.profile}'.")
    else:
        print(f"Session's profile '{session_info.profile}' not found in this workspace - using the active profile.")


def run_replay(args):
    # utils/session_lister.py deliberately avoids importing anything from blinkview.storage/
    # blinkview.parsers (the numba/id_registry cluster, ~600 modules) so --list stays fast.
    from blinkview.utils.session_lister import (
        describe_session,
        format_session_table,
        list_sessions,
        resolve_log_root,
        resolve_session,
        unified_log_parts,
    )

    log_dir, project_name = resolve_log_root(log_dir=args.logdir)

    if (args.json or args.limit is not None) and not args.list:
        print("Error: --json and --limit only apply to --list.", file=sys.stderr)
        sys.exit(2)

    if args.list:
        sessions = [s for s in list_sessions(log_dir, project_name) if unified_log_parts(s)]
        if args.profile is not None:
            sessions = [s for s in sessions if s.profile == args.profile]
        total = len(sessions)
        if args.limit is not None:
            sessions = sessions[: max(args.limit, 0)]

        if args.json:
            import json

            print(json.dumps([describe_session(s) for s in sessions], indent=2))
            return
        if not sessions:
            print(f"No replay sessions found for project '{project_name}' in {log_dir}.")
            return
        print(format_session_table(sessions))
        # stderr: hints, not command output - same reasoning as the update notice in main().
        shown = str(total) if len(sessions) == total else f"{len(sessions)} of {total}"
        print(
            f"\n{shown} session(s), newest first. ~ = no clean finish (still recording, or killed): "
            "estimated from the last write.\n"
            "Open one: blink replay <SESSION ID>    As text: blink export <SESSION ID> --summary -o OUT",
            file=sys.stderr,
        )
        return

    session_info = resolve_session(log_dir, project_name, name=args.name, last=args.last)
    if session_info is None:
        print(f"No matching replay session found (name={args.name!r}, last={args.last}).")
        sys.exit(1)

    parts = unified_log_parts(session_info)
    if not parts:
        print(f"Session '{session_info.session_id}' has no unified log to replay.")
        sys.exit(1)

    apply_session_profile(args, session_info)
    exit_if_profile_missing(args)

    from blinkview.ui.run import run as run_gui

    run_gui(args, replay_mode=True, replay_session_info=session_info)


# --- Parser Setup ---
def enable_fault_handler():
    """Native crashes (Qt, numba, mmap) kill the process without a Python exception; with this enabled a fatal
    signal prints every thread's Python stack (and the C stack of the faulting one) to stderr.

    Best effort: faulthandler needs a real file descriptor on sys.stderr, which does not exist when stderr is
    captured (tests) or missing (a GUI process started without a console)."""
    try:
        faulthandler.enable(all_threads=True)
    except (RuntimeError, OSError, ValueError, AttributeError):  # io.UnsupportedOperation is an OSError
        pass


def main():
    from blinkview.utils.process_exit import terminate_if_threads_stuck

    try:
        _main()
    except SystemExit as e:
        terminate_if_threads_stuck(e.code)
        raise
    terminate_if_threads_stuck()


def _main():
    enable_fault_handler()

    parser = ArgumentParser(description="BlinkView Telemetry Suite - 2026")
    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    from blinkview import __version__

    parser.add_argument("-v", "--version", action="version", version=f"BlinkView {__version__}")

    # INIT Command
    init_parser = subparsers.add_parser("init", help="Setup project")
    init_parser.add_argument(
        "path", nargs="?", default=".", help="Directory to initialize (default: current directory)"
    )
    init_parser.add_argument(
        "--agent",
        "--mcp",
        dest="agent",
        action="store_true",
        help="Also set the project up for an AI agent: a profile with an 'mcp_server' pipeline that may change "
        "the configuration, and `blink mcp` registered in .mcp.json (read by Claude Code).",
    )
    init_parser.set_defaults(func=run_init)

    # PROFILE Command
    profile_parser = subparsers.add_parser("switch", help="Switch profiles")
    from blinkview.utils.project_settings import handle_profile_args, setup_project_parser

    setup_project_parser(profile_parser)
    profile_parser.set_defaults(func=handle_profile_args)

    # GUI Command
    gui_parser = subparsers.add_parser("gui", help="Open Interface")
    setup_gui_parser(gui_parser)

    gui_parser.set_defaults(func=run_gui)

    cli_parser = subparsers.add_parser("cli", help="Command Line Interface")
    cli_parser.set_defaults(func=run_cli)

    # DAEMON Command
    daemon_parser = subparsers.add_parser("daemon", help="Background service")
    daemon_parser.add_argument("--port", type=int, default=8000)
    daemon_parser.set_defaults(func=run_daemon)

    # REPLAY Command
    replay_parser = subparsers.add_parser("replay", help="Load a previously recorded session")
    setup_replay_parser(replay_parser)
    replay_parser.set_defaults(func=run_replay)

    config_parser = subparsers.add_parser("config", help="Get and set project or global options")

    # Link to the handler
    from blinkview.utils.config_handler import handle_config, setup_config_parser

    setup_config_parser(config_parser)
    config_parser.set_defaults(func=handle_config)

    export_parser = subparsers.add_parser(
        "export", prog="blink export", help="Write a recorded session's log out as filtered text"
    )
    from blinkview.utils.session_export import run_export, setup_export_parser

    setup_export_parser(export_parser)
    export_parser.set_defaults(func=run_export)

    tail_parser = subparsers.add_parser(
        "tail", prog="blink tail", help="Follow a running BlinkView's log, filtered (for scripts and AI tools)"
    )
    from blinkview.utils.session_tail import run_tail, setup_tail_parser

    setup_tail_parser(tail_parser)
    tail_parser.set_defaults(func=run_tail)

    recover_parser = subparsers.add_parser(
        "recover", prog="blink recover", help="Finalize sessions whose recording was killed"
    )
    from blinkview.utils.session_recovery import run_recover, setup_recover_parser

    setup_recover_parser(recover_parser)
    recover_parser.set_defaults(func=run_recover)

    borrow_parser = subparsers.add_parser(
        "borrow", prog="blink borrow", help="Borrow a source's port from a running blink (e.g. to flash through it)"
    )
    return_parser = subparsers.add_parser("return", prog="blink return", help="Return a port taken with blink borrow")
    from blinkview.utils.borrow_cli import run_borrow, run_return, setup_borrow_parser, setup_return_parser

    setup_borrow_parser(borrow_parser)
    borrow_parser.set_defaults(func=run_borrow)
    setup_return_parser(return_parser)
    return_parser.set_defaults(func=run_return)

    mcp_parser = subparsers.add_parser(
        "mcp", prog="blink mcp", help="MCP server (stdio) for AI agents to act on a running BlinkView"
    )
    from blinkview.agent_mcp import run_mcp, setup_mcp_parser

    setup_mcp_parser(mcp_parser)
    mcp_parser.set_defaults(func=run_mcp)

    setup_parser = subparsers.add_parser(
        "setup", help="Compile everything ahead of time, so the next start is fast (runs after an update)"
    )
    from blinkview.ui.setup import setup_setup_parser

    setup_setup_parser(setup_parser)
    setup_parser.set_defaults(func=run_setup)

    update_parser = subparsers.add_parser("update", help="Manage BlinkView versions")
    from blinkview.utils.cli_updater import handle_update, setup_update_parser

    setup_update_parser(update_parser)
    update_parser.set_defaults(func=handle_update)

    # --- ARGUMENT INJECTION LOGIC ---
    # This checks if the first arg is a valid command.
    # If not, it inserts 'gui' as the first argument so argparse handles it.
    valid_commands = subparsers.choices.keys()

    # sys.argv[0] is the script name. We check sys.argv[1].
    if len(sys.argv) > 1:
        # If it's not a command and not -v/--version/--help...
        if sys.argv[1] not in valid_commands and sys.argv[1] not in ["-h", "--help", "-v", "--version"]:
            sys.argv.insert(1, "gui")
    elif len(sys.argv) == 1:
        # No arguments at all? Default to gui.
        sys.argv.append("gui")

    args = parser.parse_args()

    # borrow/return run inside build scripts before and after every flash, and tail's stderr is
    # watched by scripts and agents: no notice in their output.
    if args.command not in ("config", "mcp", "borrow", "return", "tail"):
        from blinkview.utils.updater import get_update_notice

        # stderr: a notice, not command output - `blink replay --list > file` (or an export to
        # stdout) must not start with it.
        msg = get_update_notice()
        if msg:
            print(f"[{msg}]\n", file=sys.stderr)

    try:
        # --- Execution ---
        if args.command is None:
            # Fallback if the user just types 'blinkview'
            gui_args = gui_parser.parse_args(sys.argv[1:])
            run_gui(gui_args)
        else:
            # This one line replaces the entire 'match' statement!
            args.func(args)
    except Exception:
        # dump formatexc
        from traceback import print_exc

        print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
