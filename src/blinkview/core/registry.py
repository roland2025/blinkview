# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from pathlib import Path
from queue import Queue
from threading import Lock, RLock
from types import SimpleNamespace
from typing import TYPE_CHECKING, Callable, Optional

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.config_manager import ConfigManager
from blinkview.core.constants import FactoryCategory
from blinkview.core.default_config import default_profile_config
from blinkview.core.factory_category_registry import build_system_factory_registry
from blinkview.core.id_history import IdHistory
from blinkview.core.id_registry import IDRegistry
from blinkview.core.logger import PrintLogger, SystemLogger
from blinkview.core.module_snapshot import LatestModuleValueTracker
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.plugin_manager import PluginManager
from blinkview.core.profile_params import ProfileParamError, load_params_files, params_label, parse_param_args
from blinkview.core.settings_manager import SettingsManager
from blinkview.core.sources import SourcesManager
from blinkview.core.system_context import SystemContext
from blinkview.core.task_manager import TaskManager
from blinkview.storage.file_manager import FileManager
from blinkview.subscribers.subscriber import SubscriberFactory
from blinkview.utils.dev_mode import dev_print, resolve_dev_mode
from blinkview.utils.time_utils import TimeUtils

if TYPE_CHECKING:
    from blinkview.core.central_storage import CentralStorage
    from blinkview.core.pipeline_manager import PipelineManager
    from blinkview.core.playback_clock import PlaybackClock
    from blinkview.core.playback_ranges import PlaybackRangeStore
    from blinkview.core.telemetry_history import TelemetryHistoryStore
    from blinkview.storage.file_logger import FileLogger


def _import_registerable_modules():
    """Triggers the @XFactory.register(...)/@register_factory_category(...) import-time side
    effects that build_system_factory_registry() below depends on. Deliberately kept as a plain
    function call rather than top-level imports: isort/ruff will happily re-sort a top-level
    `from blinkview import io as io` ahead of `from blinkview.core.id_registry import IDRegistry`
    (shorter dotted path sorts first), and doing so reintroduces a real circular import
    (core.types.parsing <-> core.id_registry <-> utils.level_map) that only "works" when
    core.id_registry finishes resolving before blinkview.io/parsers/storage pull in
    core.types.parsing themselves. This function runs after every normal import above has already
    completed, so it can't be silently reordered into the broken position by an autoformatter.

    core.central_storage is imported here too, deliberately duplicating the TYPE_CHECKING import
    above: CentralStorage is only referenced in a string-quoted annotation (no runtime need), so
    an "optimize imports" pass will happily move it under TYPE_CHECKING - which is correct for the
    annotation but silently drops CentralFactory's @register_factory_category(FactoryCategory.
    CENTRAL) registration, since TYPE_CHECKING imports never execute. Import the module here,
    independent of the annotation's import, so the registration survives regardless of what an
    autoformatter decides about the annotation-only reference.

    subscribers.subscriber is imported here too, for the same reason, pre-emptively: the module
    is currently imported at the top for a real, direct use (`SubscriberFactory.build(...)` in
    build_subscriber()), which incidentally also registers TimeSyncerFactory
    (@register_factory_category(FactoryCategory.TIME_SYNC)) defined in that same module - but that
    registration would silently vanish the moment build_subscriber() stops calling
    SubscriberFactory directly and someone removes the now "unused" top-level import. Duplicating
    it here decouples the registration from whatever direct use of SubscriberFactory happens to
    exist elsewhere in this file."""
    from blinkview import io as io
    from blinkview import parsers as parsers
    from blinkview import storage as storage
    from blinkview.core import central_storage as central_storage
    from blinkview.core.reorderer import Reorder as Reorder
    from blinkview.subscribers import subscriber as subscriber
    from blinkview.utils import level_map as level_map


_import_registerable_modules()


def _param_field_type(factories, data: dict, path: str):
    """JSON-schema type of a source/pipeline field, from that item's factory schema (by its
    "type") - for profile parameters on fields the profile leaves null or unset."""
    from blinkview.core.profile_params import get_pointer, schema_field_type

    parts = path.strip("/").split("/")
    category = {"sources": FactoryCategory.SOURCE, "pipelines": FactoryCategory.PARSER}.get(parts[0])
    if category is None or len(parts) < 3:
        return None
    item_type = get_pointer(data, f"/{parts[0]}/{parts[1]}/type", None)
    if not isinstance(item_type, str):
        return None
    return schema_field_type(factories.get_schema(category, item_type), parts[2:])


def _link_ids(item, attr_name: str) -> set:
    """An item's sources_/targets_ as a set of ids (the config allows a lone string)."""
    val = getattr(item, attr_name, None)
    if isinstance(val, str):
        return {val}
    return set(val) if val else set()


class Registry:
    def __init__(
        self,
        session_name: str = None,
        config_path: str = None,
        profile_name: str = None,
        log_dir: str | Path = None,
        settings=None,
        replay_mode: bool = False,
        replay_source_dir: Optional[Path] = None,
        param_args: Optional[list] = None,
        params_files: Optional[list] = None,
    ):
        # ==========================================
        # LAYER 1: Core Services
        # ==========================================

        self.initialized = False
        self.replay_mode = replay_mode

        settings = settings or SettingsManager()
        # Read once per run (SettingsManager doesn't re-read its files anyway): every
        # SystemLogger.stats_child() sees the same value, and it's recorded in metadata.json.
        self.dev_mode = resolve_dev_mode(settings)

        self._temp_log_queue: Queue = Queue()

        np_pool = NumpyArrayPool(max_bytes=64 * 1024 * 1024)

        self.log_lock = RLock()
        self.log_batch: Optional[PooledLogBatch] = None
        self.log_buffer_bytes = 4096
        self.log_capacity = self.log_buffer_bytes * 1024 / 32  # 32 chars per msg

        self.time_utils = TimeUtils()
        self.now = self.time_utils.now
        self.now_ns = self.time_utils.now_ns

        # Wall-clock epoch ns at process start - lower bound for the "live system logs" seek bar
        # (PlaybackControlWidget), which always spans program-start-to-now regardless of what
        # replay session (if any) is loaded, since the system's own self-logging keeps running
        # live throughout a replay.
        self.start_ts_ns = self.now_ns()

        self.logger = self.logger_creator("registry")()

        factories = build_system_factory_registry()

        # Profile parameters (one profile, several identical boards - see core/profile_params.py).
        # The label ("left") names the session when -s isn't given, so instances are told apart.
        cli_params = parse_param_args(param_args)
        params_label_ = params_label(params_files, cli_params)

        self.file_manager = FileManager(
            session_name=session_name or params_label_,
            profile_name=profile_name,
            log_dir=log_dir,
            config_path=config_path,
            replay_mode=replay_mode,
        )
        self.file_manager.record_dev_mode(self.dev_mode)
        if replay_source_dir is not None:
            # Set here (constructor time), before self.id_registry is built below, rather than
            # as a post-construction assignment (ui/run.py used to do
            # `registry.file_manager.replay_source_dir = ...` after Registry() already
            # returned) - IDRegistry rehydrates itself from persisted cold storage as part of
            # its own construction (see IDRegistry.__init__), which only works if this is
            # already set by the time that happens.
            self.file_manager.replay_source_dir = Path(replay_source_dir)

        default_config = default_profile_config()
        try:
            loaded = load_params_files(params_files, self.file_manager.config_dir, self.file_manager.config_file_name)
            params = {**loaded.values, **cli_params}
            resolved_params_files = loaded.paths
            if loaded.session_name and not session_name:
                # A params file's default session name ("Left board") - an explicit -s still wins.
                self.file_manager.rename_new_session(loaded.session_name)
            self.config = ConfigManager(
                self.file_manager.get_config_path(),
                self.file_manager.get_session_path(suffix="autosave"),
                default_config,
                params=params,
                param_type_of=lambda data, path: _param_field_type(factories, data, path),
            )
        except ProfileParamError:
            self.file_manager.discard_empty_session()
            raise
        if params:
            origins = {**loaded.origins, **dict.fromkeys(cli_params, "--param")}
            self.file_manager.record_params(
                self.config.param_values, resolved_params_files, params_label_, loaded.session_name, origins
            )
        self.config.save_full_config(self.file_manager.get_session_path(suffix="start"))
        self.config.get_schema_by_path = self.get_schema_by_path

        self.plugins = PluginManager(self, self.logger_creator("plugins")())

        self.key_to_base_class = {
            "central": factories.get_produced_type(FactoryCategory.CENTRAL),
            "reorder": factories.get_produced_type(FactoryCategory.REORDER),
        }

        # print(f"[Registry] key_to_base_class mapping: {self.key_to_base_class}")

        for key, base_cls in self.key_to_base_class.items():
            if base_cls is not None and hasattr(base_cls, "get_config_schema"):
                # print(f"[Registry] Base class for '{key}' has config schema: {json.dumps(base_cls.get_config_schema(), indent=4)}")
                pass
            else:
                print(f"[Registry] Base class for '{key}' does not have a config schema or is None.")

        self.warmup_helper = None

        self.warmup_success = False
        self.warmup_error = None
        self._warmup_done = False
        self._warmup_lock = Lock()

        # ==========================================
        # LAYER 2: Storage & Sinks
        # ==========================================
        # Initialize the file manager for this session

        # Snapshot the logic immediately
        # self.file_manager.save_snapshot(["src/", "configs/"])

        self.id_registry = IDRegistry(np_pool, replay_source_dir=self.file_manager.replay_source_dir)
        self.pid_history = IdHistory()

        self.system_ctx = SystemContext(
            time_ns=self.now_ns,
            registry=self,
            id_registry=self.id_registry,
            factories=factories,
            tasks=TaskManager(),
            settings=settings,
            array_pool=np_pool,
            pid_history=self.pid_history,
        )
        self.file_manager.set_context(self.system_ctx)
        self.file_manager.start_heartbeat(self.system_ctx.tasks)

        self.system_device = self.id_registry.get_device("SYSTEM", essential=False)
        self.log_device_id = self.system_device.id

        self.sources = None
        self.stall_watchdog = None

        # ==========================================
        # LAYER 4: Hardware Pipelines
        # ==========================================
        self.pipelines: "PipelineManager" = None

        self._is_running = False

        self.central: "CentralStorage" = None
        self.reorder = None
        self.playback_clock: Optional["PlaybackClock"] = None
        self.playback_ranges: Optional["PlaybackRangeStore"] = None
        # Plot history shared by every plot (core/telemetry_history.py); made with central.
        self.telemetry_history: Optional["TelemetryHistoryStore"] = None

        # Mirrors _dump_temp_logs's reasoning, extended past the pre-init PrintLogger queue: every
        # SystemLogger call made anywhere in this process (registry.logger.info/warn/..., routed
        # through log_append -> central storage) carries this process's own real wall-clock "now"
        # - unrelated to whatever historical timeline a loaded replay session is about to stream
        # in. configure_system() alone emits a couple dozen of these (reorder/central config,
        # "Configuring sources", pipeline setup, ...) before MainWindow.start_replay() ever runs -
        # if those land in central storage first, they become the first row(s) of a brand new hot
        # segment with a timestamp far ahead of the historical rows that arrive after them,
        # inverting that segment's start_ts/end_ts and corrupting get_time_bounds() (which then
        # freezes PlaybackClock._clamp() - see playback_control.py's SeekBarWidget). Closed by
        # default whenever replay_mode is set; load_replay_session() opens it once historical data
        # is either already resident (resumed_from_existing_cold_storage) or already being streamed
        # in (the caller always starts that before calling load_replay_session - see
        # MainWindow.start_replay), so nothing but this process's own future self-logging ever
        # gets dropped.
        self._system_log_to_central_enabled = not replay_mode

        # Set by load_replay_session from a loaded session's metadata.json created_at/
        # finished_at - the recorded session's actual fixed length, independent of any named
        # PlaybackRange (not itself a selectable range - see playback_control.py's
        # _seek_bar_bounds, the only reader). None outside REPLAY-of-a-loaded-session, or when
        # the session's metadata.json is missing/incomplete - until the load finishes and
        # set_replay_recording_bounds() fills it in from the recording's own rows.
        self.replay_session_bounds_ns: Optional[tuple[int, int]] = None
        # The loaded session's metadata.json created_at, kept for that fallback.
        self._replay_created_at_ns: Optional[int] = None

        # Bumped at the end of every rotate_session() - views poll it (via
        # core/session_generation.py) to drop data fetched from the previous session.
        self.session_generation = 0

        # Set by the GUI (BlinkMainWindow): runs a whole rotation the way the Rotate button does
        # and returns once it finished - see request_session_rotation().
        self.session_rotation_handler: Optional[Callable[[Optional[str]], tuple[Path, Path]]] = None

        # Set by the GUI (BlinkMainWindow): shows the user a message, see notify_user().
        self.user_notice_handler: Optional[Callable[[str, Optional[str], Optional[Callable[[], None]]], None]] = None

        # Set by the GUI (BlinkMainWindow): its own config (the watch lists), a second
        # ConfigManager next to `config`, and what opens a view of a kind - see open_view().
        self.gui_config: Optional[ConfigManager] = None
        self.open_view_handler: Optional[Callable[[str, str], None]] = None

        self.module_value_tracker: LatestModuleValueTracker = None

        self._subscribers = []

    @property
    def session_name(self) -> str:
        """The session's name as recorded in metadata.json. Read from the FileManager, not kept
        from the constructor's argument: without -s that is None while the session is "Untitled"
        or named by a params file, and a rotation renames it."""
        return self.file_manager.session_display_name

    def _create_and_bind(self, cls, name, config):
        dev_print(f"[Registry] _create_and_bind name={name} cls={cls.__name__}  config={config}")
        local_ctx = SimpleNamespace(get_logger=self.logger_creator(name))
        instance = cls()
        if hasattr(instance, "bind_system"):
            instance.bind_system(self.system_ctx, local_ctx)
        else:
            print(f"[Registry] _create_and_bind name={name} cls={cls.__name__} does not have bind_system method.")
        if hasattr(instance, "apply_config"):
            instance.apply_config(config)
        else:
            print(f"[Registry] _create_and_bind name={name} cls={cls.__name__} does not have apply_config method.")
        return instance

    def reinit_logger(self, target):
        if target is None:
            return

        if hasattr(target, "init_logger") and callable(target.init_logger):
            target.init_logger(self.logger_creator)
            return

        # Safely extract context depending on whether the previous logger was PrintLogger or SystemLogger
        ctx = getattr(target.logger, "ctx", getattr(target.logger, "module_path", ""))

        # Extract the essential flag to pass it over
        is_essential = getattr(target.logger, "is_essential", False)

        target.logger = self.logger_creator(category=ctx, essential=is_essential)()

    def logger_creator(self, category: str, name: str = None, essential: bool = False):
        if not self.initialized:
            return lambda: PrintLogger(category, name, self._temp_log_queue.put, self.now_ns, essential=essential)

        return lambda: SystemLogger(category, name, self, essential=essential)

    def get_device(self, device_name):
        return self.id_registry.get_device(device_name)

    def get_registry_schema(self, key: str):
        if hasattr(self, key):
            obj = getattr(self, key, None)
            if obj is not None and hasattr(obj, "get_config_schema"):
                return obj.get_config_schema()
            else:
                base_cls_type = self.key_to_base_class.get(key, None)
                if base_cls_type is not None:
                    return base_cls_type.get_config_schema()
        return {}

    def get_schema_by_path(self, path: str, drop_keys: list = None):
        # path splitted by /, e.g., "devices/ABC/reader"
        # if root is requested, return the full schema
        root_keys = ("plugins", "central", "reorder")
        schema = {}

        if path == "/":
            schema = {"type": "object", "title": "Configuration", "description": "", "properties": {}}
            # drop keys
            if drop_keys is not None:
                root_keys = [k for k in root_keys if k not in drop_keys]

            required = []
            # if central is not dropped, add to reqiored
            if "central" in root_keys:
                required.append("central")

            if "reorder" in root_keys:
                required.append("reorder")

            schema["required"] = required
            dev_print(f"[Registry] get_schema_by_path: path={path} drop_keys={drop_keys} root_keys={root_keys}")

            for key in root_keys:
                sub_schema = self.get_registry_schema(key)
                # print(f"[Registry] get_schema_by_path: key={key} sub_schema={json.dumps(sub_schema, indent=4)}")
                schema["properties"][key] = sub_schema

        else:
            splitted = path.strip("/").split("/")
            dev_print(f"[Registry] get_schema_by_path: path={path}, splitted={splitted}")
            if len(splitted) == 1:
                schema = self.get_registry_schema(splitted[0])
            elif len(splitted) == 2:
                if splitted[0] == "sources":
                    # e.g., /sources/Camera1
                    # we don't know the device type until runtime, so we return a generic schema with all possible fields
                    return self.sources.get_schema(splitted[1])
                elif splitted[0] == "pipelines":
                    # e.g., /pipelines/Camera1
                    return self.pipelines.get_schema(splitted[1])

        return schema

    def _save_playback_ranges(self):
        """PlaybackRangeStore's on_change callback - fires on every add/remove/rename. Always
        writes to *this* session's own folder (sits right alongside the raw captured log data),
        regardless of whether this session is itself a live capture or a replay of an older one -
        see core/playback_ranges.py's module docstring."""
        if self.playback_ranges is None or self.file_manager is None:
            return
        try:
            self.playback_ranges.save_to_file(self.file_manager.get_playback_ranges_path())
        except OSError as e:
            self.logger.warning("Failed to save playback ranges: %s", e)

    def _iter_replay_source_dirs(self):
        """Yields the resolved parent directory of every configured source's `file_path` (duck-
        typed - BinaryFileReader/FileTailReader shaped - rather than importing those reader
        classes, so it picks up any future file-based reader for free). Shared basis for
        detecting "this session is a replay of a file" and for finding sibling files
        (playback_ranges.json, metadata.json) a previous session saved alongside its own captured
        data."""
        if self.sources is None:
            return

        from blinkview.utils.paths import resolve_config_path

        for source in self.sources.sources.values():
            file_path = getattr(source, "file_path", None)
            if not file_path:
                continue
            try:
                yield resolve_config_path(file_path).parent
            except Exception:
                continue

    def _discover_replay_ranges_path(self) -> Optional[Path]:
        """Best-effort: if any configured source is replaying a file that lives inside a
        previous blinkview session's folder, returns that folder's playback_ranges.json if one
        exists there."""
        for source_dir in self._iter_replay_source_dirs():
            candidate = source_dir / "playback_ranges.json"
            if candidate.exists():
                return candidate
        return None

    def _load_replay_playback_ranges(self):
        """Opportunistically preloads ranges saved during/after a previous capture, when this
        run is replaying that capture's file. Merges (replace=False) rather than overwrites,
        since this session's own (currently empty, freshly-created) ranges file was already the
        load target for anything saved earlier in this same run. Superseded by
        load_replay_session() for actually driving DVR mode, but kept as a standalone method
        since it's simple, self-contained, and already covered by its own tests."""
        if self.playback_ranges is None:
            return

        path = self._discover_replay_ranges_path()
        if path is not None:
            self.playback_ranges.load_from_file(path, replace=False)

    @staticmethod
    def _parse_iso_utc_to_epoch_ns(iso_str) -> Optional[int]:
        """Parses a metadata.json wall-clock timestamp (created_at/finished_at, ISO 8601 with a
        trailing 'Z') into epoch-ns - the same units as log row timestamps/PlaybackClock bounds,
        on the assumption (true for this app's normal ingestion path) that log timestamps are
        real epoch time rather than device-relative. A close-enough default marker, not a
        precise one: clock sync lag between session start and the first actual log row means the
        range's exact edges may be off by a small amount - the user can always re-mark it via
        Mark In/Mark Out."""
        if not iso_str:
            return None
        from datetime import datetime, timezone

        try:
            dt = datetime.fromisoformat(iso_str.rstrip("Z")).replace(tzinfo=timezone.utc)
        except ValueError:
            return None
        return int(dt.timestamp() * 1_000_000_000)

    def load_replay_session(self, session_dir):
        """Wires this registry's DVR playback mode and named ranges to a previously-recorded
        session living at `session_dir`: merges in that session's own saved
        playback_ranges.json (if any), records the whole recording's fixed length from its
        metadata.json created_at/finished_at into replay_session_bounds_ns (if a cleanly-finished
        one exists - without waiting for the replay to actually stream all the way back in) so
        the main seek bar can pin to it (see playback_control.py's _seek_bar_bounds) rather than
        growing unbounded from the app's own background self-logging - not added as a selectable
        named range, since the seek bar already covers "the whole recording" by default, and
        switches PlaybackClock into REPLAY with the cursor following the end of the data as it
        streams in (enter_replay_following_end() - the caller pins it to the recording's last
        row via stop_following_end() once loading finishes).

        Only called explicitly by MainWindow.start_replay() - the production "Load Session..."
        menu / `blink replay` CLI path - once it already knows the session's folder
        (session_info.path from utils/session_lister.py). Replay mode is never auto-detected from
        configured sources; a configured file-based source (BinaryFileReader/FileTailReader) does
        not, on its own, put the registry into REPLAY.
        """
        if self.playback_clock is None:
            return

        # Opens the log_append gate (see __init__'s _system_log_to_central_enabled) - by this
        # point historical data is either already resident (resumed_from_existing_cold_storage)
        # or already being streamed in on its own thread (MainWindow.start_replay always starts
        # its UnifiedLogReplay before calling this), so this process's own system logging from
        # here on is safe to interleave: it can only ever be timestamped later than what's already
        # arrived/arriving, never earlier.
        self._system_log_to_central_enabled = True

        session_dir = Path(session_dir)

        # Everything this registry might write from here on (playback ranges, gui state, the
        # watchlist, ...) gets redirected into session_dir/replay/ instead of session_dir itself
        # or the live workspace profile - see FileManager._redirect_to_replay_scratch. The
        # original session's own files are never opened for writing.
        self.file_manager.replay_source_dir = session_dir

        if self.playback_ranges is not None:
            # Goes through the same replay/ scratch redirect as saving (get_playback_ranges_path,
            # now that replay_source_dir is set above) rather than session_dir/playback_ranges.json
            # directly - otherwise a range added during a previous replay of this same session
            # (which only ever gets written into the scratch copy, never the original file) would
            # be silently lost the next time this session is replayed.
            ranges_path = self.file_manager.get_playback_ranges_path()
            if ranges_path.exists():
                self.playback_ranges.load_from_file(ranges_path, replace=False)

        metadata_path = session_dir / "metadata.json"
        if metadata_path.exists() and self.playback_ranges is not None:
            from blinkview.utils.session_lister import read_session_metadata

            try:
                metadata = read_session_metadata(session_dir)
            except (OSError, ValueError):
                metadata = None

            if metadata is not None:
                start_ts_ns = self._parse_iso_utc_to_epoch_ns(metadata.get("created_at"))
                self._replay_created_at_ns = start_ts_ns
                end_ts_ns = self._parse_iso_utc_to_epoch_ns(metadata.get("finished_at"))
                if start_ts_ns is not None and end_ts_ns is not None and end_ts_ns > start_ts_ns:
                    self.replay_session_bounds_ns = (start_ts_ns, end_ts_ns)

        self.playback_clock.enter_replay_following_end()

    def set_replay_recording_bounds(self, first_ts_ns: Optional[int], last_ts_ns: Optional[int]):
        """Fallback for replay_session_bounds_ns when load_replay_session could not set it: a
        session that crashed (or is still recording) has no finished_at in its metadata.json,
        so its length is taken from the recording itself - `first_ts_ns`/`last_ts_ns` are the
        first and last row of the loaded data, which the caller knows once loading finishes.
        The start stays the session's created_at when that is known. Does nothing when the
        metadata already gave the bounds."""
        if self.replay_session_bounds_ns is not None or not last_ts_ns:
            return
        start_ts_ns = self._replay_created_at_ns
        if start_ts_ns is None or start_ts_ns >= last_ts_ns:
            start_ts_ns = first_ts_ns
        if start_ts_ns and start_ts_ns < last_ts_ns:
            self.replay_session_bounds_ns = (start_ts_ns, last_ts_ns)

    def rotate_session(self, display_name: Optional[str] = None) -> tuple[Path, Path]:
        """Ends the current session and starts a new one at runtime - sources, pipelines and the
        id registry keep running (see plans/session-rotation.md). Returns (old_dir, new_dir).

        Mirrors what startup/stop write for a session's config: the registry config's `final`
        snapshot goes into the old folder, `start` into the new one, and later autosaves follow
        to the new folder. GUI state isn't touched here - collecting it walks live widgets, so
        the UI thread saves it before calling this (MainWindow)."""
        if self.replay_mode:
            raise RuntimeError("Session rotation is not available in replay mode")

        fm = self.file_manager
        self.config.save_full_config(fm.get_session_path(suffix="final"))

        old_dir, new_dir = fm.rotate(display_name)

        self.config.autosave_path = fm.get_session_path(suffix="autosave")
        self.config.save_full_config(fm.get_session_path(suffix="start"))

        # In-memory data: the pool is emptied in place (after FileManager switched folders, so a
        # new cold dir lands under the new session), its contents persisted into the old
        # session's cold storage when that's enabled - same finishing steps as stop().
        if self.central is not None:
            old_cold_dir = self.central.rotate_session()
            if old_cold_dir is not None:
                self._dump_id_registry(old_cold_dir)
                self._compress_persisted_cold_storage(old_cold_dir)

        if self.module_value_tracker is not None:
            self.module_value_tracker.reset()

        # Named ranges belong to the old session's data; they're already saved there on every
        # change (_save_playback_ranges). Clearing writes an empty file into the new session.
        if self.playback_ranges is not None:
            self.playback_ranges.clear()

        self.session_generation += 1

        self.logger.info("[System] Session rotated: %s -> %s", old_dir.name, new_dir.name)
        return old_dir, new_dir

    def request_session_rotation(self, display_name: Optional[str] = None) -> tuple[Path, Path]:
        """rotate_session() for a caller that is not the GUI (the mcp_server pipeline). With a
        GUI the rotation has to start on the UI thread, which saves the GUI state into the old
        session first, so it goes through the handler the GUI installed; blocks until done.
        Never call this on the UI thread."""
        handler = self.session_rotation_handler
        if handler is not None:
            return handler(display_name)
        return self.rotate_session(display_name)

    def open_view(self, kind: str, view_id: str) -> bool:
        """Asks the GUI, from any thread, to open (or bring forward) a view: kind "watch" with
        a watch id. Returns at once; False without a GUI."""
        handler = self.open_view_handler
        if handler is None:
            return False
        handler(kind, view_id)
        return True

    def notify_user(self, message: str, action_text: Optional[str] = None, action: Optional[Callable] = None):
        """Tells the user something from any thread - with a GUI, a toast, optionally with one
        button that runs `action` on the UI thread. Without a GUI nothing is shown: log the
        same thing if it has to be on record."""
        handler = self.user_notice_handler
        if handler is not None:
            handler(message, action_text, action)

    def stop(self, on_progress: Optional[Callable[[int, int, str], None]] = None):
        """Cleanly tear down the session.

        `on_progress(i, total, label)`, if given, is called once per file as shutdown-time
        compression works through cold-storage segments and each file logger's final part -
        `total` is computed upfront (see below) so a caller (BlinkMainWindow's shutdown toast)
        can show real "compressing i of N" progress. Both compression stages only report what
        they directly know (one file just finished) via their own `on_progress(label)`
        callbacks - this method is what turns those into a single running count across both."""
        if self._is_running:
            # Before the pool is released below: the worker reads it
            if self.telemetry_history is not None:
                self.telemetry_history.stop()

            if self.stall_watchdog is not None:
                self.stall_watchdog.stop()
                self.stall_watchdog = None

            if self.sources is not None:
                self.sources.stop()

            if self.pipelines is not None:
                self.pipelines.stop()

            if self.reorder is not None:
                self.reorder.stop()

            cold_dir = None
            if self.central is not None:
                self.central.stop()
                # CentralStorage.stop() only stops the ingestion thread - log data (and any cold-
                # storage mmaps) deliberately survive it, see plans/mmap-coldstore.md, so a plain
                # daemon .stop() (as CentralStorage's own unit tests exercise in isolation) stays
                # queryable. But Registry.stop() is the real end-of-session teardown (BlinkMainWindow
                # .closeEvent, CLI shutdown) - nothing queries this pool again after this point, so
                # release it here. This is what actually lets ColdStorageArchiver's atexit cleanup
                # delete the session's cold-storage files: on Windows a memory-mapped file can't be
                # deleted, and without this, every cold segment's mmap was still open (release_all()
                # was otherwise only ever called by warmup.py's throwaway dummy pool).
                if self.central.log_pool is not None:
                    log_pool = self.central.log_pool
                    # Capture before release_all() clears _archiver - cold segment rows only
                    # carry numeric device_id/module_id columns, so a later run remounting these
                    # persisted files (see CircularLogPool._mount_existing_cold_segments) needs
                    # the name<->id mapping dumped alongside them, or every row would render with
                    # unknown/blank device and module names.
                    persist = getattr(log_pool, "_persist_cold_storage", False)
                    cold_dir = log_pool._archiver._dir if persist and log_pool._archiver is not None else None

                    log_pool.release_all()

                    if cold_dir is not None:
                        self._dump_id_registry(cold_dir)

            # Upfront total across both compression stages, so progress starts at "1 of N" rather
            # than growing as work is discovered.
            wrapped_on_progress = None
            if on_progress is not None:
                from blinkview.core.cold_archive import count_cold_segments

                total = (
                    count_cold_segments(cold_dir) if cold_dir is not None else 0
                ) + self.file_manager.file_logger_count
                counter = {"i": 0}

                def wrapped_on_progress(label):
                    counter["i"] += 1
                    on_progress(counter["i"], total, label)

            if cold_dir is not None:
                self._compress_persisted_cold_storage(cold_dir, on_progress=wrapped_on_progress)

            self.file_manager.stop(on_progress=wrapped_on_progress)

            for sub in self._subscribers.copy():
                stop_fn = getattr(sub, "stop", None)
                if stop_fn is not None:
                    sub.stop()
                self.unsubscribe(sub)

            self._is_running = False
            print("Session stopped.")

        # TaskManager's scheduler thread is started unconditionally in __init__, independent
        # of start()/_is_running, so it must always be shut down here - even if start() was
        # never called - or it leaks as a zombie thread that races interpreter shutdown.
        self.system_ctx.tasks.shutdown()

    def _id_registry_dump_path(self, cold_dir) -> Path:
        return Path(cold_dir) / "id_registry.json"

    def _dump_id_registry(self, cold_dir) -> None:
        """Persists id_registry.discovery_log alongside cold-storage files that survived close
        (cold_storage_persist_on_close) - see IDRegistry.dump_discovery_log's docstring for why
        this is needed at all: cold segment rows only carry numeric device_id/module_id columns,
        with the name mapping living only in this in-memory registry."""
        import json

        try:
            path = self._id_registry_dump_path(cold_dir)
            path.write_text(json.dumps(self.id_registry.dump_discovery_log()))
        except Exception as e:
            # Best-effort side file - never let it abort the rest of stop() (compression, file
            # loggers' final parts).
            self.logger.warning("Failed to persist id_registry alongside cold storage: %s", e)

    def _compress_persisted_cold_storage(self, cold_dir, on_progress=None) -> None:
        """Shrinks a persisted session's on-disk footprint: every raw segment file left in
        cold_dir gets zstd-compressed into a sibling cold-archive/ directory and deleted - see
        core/cold_archive.py. Safe to call here specifically because log_pool.release_all() (the
        caller's preceding step) has already closed every mmap over these files. A later replay of
        this session unpacks them back on demand (CentralStorage._resolve_cold_storage_dir) before
        CircularLogPool mounts them, so nothing about mounting itself needs to change."""
        from blinkview.core.cold_archive import compress_cold_storage_dir

        compress_cold_storage_dir(Path(cold_dir), logger=self.logger, on_progress=on_progress)

    def configure_system(self):
        try:
            # base configuration
            if self.initialized:
                return

            dev_print(f"[Registry] Configuring system with session name: {self.session_name}")

            # print()
            self.plugins.apply_config(self.config.get_by_path("/plugins"))
            dev_print("[Registry] Applied plugin configuration.")

            system_ctx = self.system_ctx
            factories = system_ctx.factories

            try:
                reorder_config = self.config.get_by_path("/reorder")
                if reorder_config:  # is not None and reorder_config.get("enabled", True):
                    if self.dev_mode:
                        self.logger.info("[System] reorder_config: %s", reorder_config)
                    if reorder_config.get("type") is None:
                        reorder_config["type"] = "default"

                    local_ctx = SimpleNamespace(get_logger=self.logger_creator("reorder"))

                    self.reorder = factories.build(FactoryCategory.REORDER, reorder_config, system_ctx, local_ctx)

                    self.config.subscribe("/reorder", self.reorder)

                    self.reorder.reference_id = "reorder"
            except Exception as e:
                print(f"[Registry] Error configuring reorder buffer: {e}")
                self.logger.error("Error configuring reorder buffer:", exc=e)

            try:
                central_storage_config = self.config.get_by_path("/central")
                if central_storage_config:  # is not None and central_storage_config.get("enabled", True):
                    if self.dev_mode:
                        self.logger.info("[System] central_storage_config: %s", central_storage_config)
                    if central_storage_config.get("type") is None:
                        central_storage_config["type"] = "default"

                    local_ctx = SimpleNamespace(
                        get_logger=self.logger_creator("central"),
                        logging_id="session",
                    )

                    self.central = factories.build(
                        FactoryCategory.CENTRAL, central_storage_config, system_ctx, local_ctx
                    )
                    if self.reorder is not None:
                        self.reorder.subscribe(self.central)

                    self.config.subscribe("/central", self.central)

                    self.central.reference_id = "central"

                    from blinkview.core.playback_clock import PlaybackClock
                    from blinkview.core.playback_ranges import PlaybackRangeStore

                    self.playback_clock = PlaybackClock(self.central.log_pool)
                    self.playback_ranges = PlaybackRangeStore(on_change=self._save_playback_ranges)

                    from blinkview.core.telemetry_history import DEFAULT_MAX_POINTS, TelemetryHistoryStore

                    self.telemetry_history = TelemetryHistoryStore(
                        self.central.log_pool,
                        system_ctx.array_pool,
                        max_points=system_ctx.settings.get("plot.max_points", DEFAULT_MAX_POINTS),
                        generation_fn=lambda: self.session_generation,
                        logger=self.logger,
                        # The plots' redraw clock: fetches land just before their redraws
                        now_fn=self.now_ns,
                    )
            except Exception as e:
                # print(f"[Registry] Error configuring central storage: {e}")
                self.logger.exception("Error configuring central storage", exc=e)

            self.initialized = True

            self._dump_temp_logs()

            self.logger.info("[System] System initialized with session name: %s", self.session_name)

            self.reinit_logger(self)
            self.logger.info("[System] Registry logger initialized.")

            self.reinit_logger(self.id_registry)
            self.reinit_logger(self.reorder)
            self.reinit_logger(self.central)

            try:
                dev_print("[Registry] Configuring sources")
                self.sources = self._create_and_bind(SourcesManager, "sources", self.config.get_by_path("/sources"))
                self.config.subscribe("/sources", self.sources)
            except Exception as e:
                print(f"[Registry] Error during sources configuration: {e}")
                self.logger.error("Error during sources configuration", exc=e)

            try:
                from blinkview.core.pipeline_manager import PipelineManager

                self.pipelines = self._create_and_bind(
                    PipelineManager, "pipelines", self.config.get_by_path("/pipelines")
                )

                self.config.subscribe("/pipelines", self.pipelines)
                self.pipelines.apply_targets()
            except Exception as e:
                print(f"[Registry] Error during pipelines configuration: {e}")
                self.logger.error("Error during pipelines configuration", exc=e)

            try:
                if self.sources is not None:
                    self.sources.apply_targets()
            except Exception as e:
                print(f"[Registry] Error during applying source targets: {e}")
                self.logger.error("Error during applying source targets", exc=e)

        except Exception as e:
            print(f"[Registry] Error during system configuration: {e}")
            self.logger.error("Error during system configuration", exc=e)

    def _dump_temp_logs(self):
        """Flushes PrintLogger messages buffered before central storage existed (see
        logger_creator) into it now that log_append is available.

        In replay_mode, these carry real wall-clock "now" timestamps from this process's own
        startup - unrelated to whatever historical timeline UnifiedLogReplay is about to stream
        in (start_replay() runs later, off a QTimer, once the main window is up). Central
        storage's segment bounds (PooledLogBatch.start_ts/end_ts, see numpy_batch_manager.py)
        assume rows arrive in non-decreasing ts order; interleaving today's boot messages ahead
        of yesterday's replayed rows in the same hot segment breaks that assumption and corrupts
        get_time_bounds()/the playback scrubber's range. Dropped rather than deferred - there's
        no timestamp for a startup message that belongs on a replayed device's timeline."""
        if self.replay_mode:
            self._temp_log_queue = None
            return

        get_module = self.system_device.get_module
        log_append = self.log_append
        get_nowait = self._temp_log_queue.get_nowait

        while True:
            try:
                timestamp, module_name, level_id, msg, essential = get_nowait()
                log_append(timestamp, level_id.value, get_module(module_name, essential=essential).id, msg)
            except Exception:
                break

        self._temp_log_queue = None  # Release the temporary log queue

    def warmup(self, on_progress=None, cancel=None):
        """Compiles Numba kernels. Safe to call once, ahead of start(); start() will
        call it itself if it hasn't run yet.

        Thread-safe: the GUI runs this on a background thread, and a start() that comes in
        meanwhile blocks on _warmup_lock until it's done instead of running a second warmup in
        parallel. `on_progress`/`cancel` are passed to NumbaWarmupHelper.run_all(). A cancelled
        warmup still counts as done (run_all() has cleared the callback registry by then, so
        there's nothing left to rerun) but not as successful; any kernel it didn't reach
        compiles on first use instead."""
        from blinkview.core.warmup import WarmupCancelled

        with self._warmup_lock:
            if self._warmup_done:
                return

            try:
                self.warmup_success = False
                self.logger.warn("NUMBA: compiling kernels")

                self.get_warmup().run_all(on_progress=on_progress, cancel=cancel)

                self.logger.warn("NUMBA: compiling done")
                self.warmup_success = True
            except WarmupCancelled:
                self.warmup_error = "cancelled"
                self.warmup_success = False
                self.logger.warn("NUMBA: compiling cancelled")
            except Exception as e:
                self.warmup_error = str(e)
                self.warmup_success = False
                self.logger.exception("Error during compiling kernels", exc=e)
            finally:
                self.warmup_helper = None
                self._warmup_done = True

    def start(self, configure=True):
        if self._is_running:
            return

        self.warmup()

        self.logger.warn("--- Starting Session: %s ---", self.session_name)

        if configure:
            self.configure_system()

        # This allows for plugin registration between __init__ and start()
        # self.pipelines.build_from_config()

        # self.reinit_logger(self.pipelines)

        if self.central is not None:
            dev_print("[Registry] Starting central storage...")
            self.central.start()

        if self.reorder is not None:
            dev_print("[Registry] Starting reorder buffer...")
            self.reorder.start()
        # self.parser_thread.start()
        # Start Hardware Pipelines (Readers + Parsers)

        if self.pipelines is not None and not self.replay_mode:
            self.pipelines.start()

        if self.sources is not None and not self.replay_mode:
            self.sources.start()

        tasks = self.system_ctx.tasks
        # tasks.run_periodic(1, self.buffer_stats)
        flush_interval = self.reorder.delay / 2 / 1000 if self.reorder is not None and self.reorder.enabled else 0.1
        tasks.run_periodic(flush_interval, self.flush_log_queue)

        # Often and capped: each run frees at most 32 MB (or one slab), so a burst's idle slabs are freed over
        # a few seconds instead of in one GIL stall.
        tasks.run_periodic(0.25, self.system_ctx.array_pool.cleanup, max_age_seconds=55.0, max_bytes=32 * 1024 * 1024)

        if self.module_value_tracker is None:
            self.module_value_tracker = LatestModuleValueTracker(
                self.central.log_pool, self.id_registry.modules_table, self.system_ctx.array_pool, self.now_ns
            )

        tasks.run_periodic(1.0 / 60, self.module_value_tracker.update_and_print)
        tasks.run_periodic(0.1, self._tick_replay_snapshot)

        if self.telemetry_history is not None:
            self.telemetry_history.start(tasks)

        if self.sources is not None and not self.replay_mode and self.stall_watchdog is None:
            from blinkview.core.source_stall_watchdog import SourceStallWatchdog

            self.stall_watchdog = SourceStallWatchdog(
                lambda: self.sources.sources.values() if self.sources is not None else (), tasks, logger=self.logger
            )
            self.stall_watchdog.start()

        self._is_running = True
        self.logger.warn("BlinkView is now live.")

    def _tick_replay_snapshot(self):
        """Background-thread counterpart to the REPLAY-scrub fetch path, mirroring
        module_value_tracker.update_and_print's role for LIVE: keeps
        LatestModuleValueTracker's replay scrub cache fresh off the UI thread, so
        TelemetryWatch/TelemetryTableModel's apply_updates only ever needs the cheap
        get_replay_snapshot() read, never build_snapshot_as_of directly. Outside REPLAY it only
        frees the cache, two full snapshots that nothing reads until the clock scrubs again."""
        from blinkview.core.playback_clock import PlaybackMode

        clock, tracker = self.playback_clock, self.module_value_tracker
        if clock is None or tracker is None:
            return
        if clock.mode is not PlaybackMode.REPLAY:
            tracker.drop_replay_cache()
            return
        tracker.update_replay(clock.current_ts_ns)

    #
    # def add_parser_consumer(self, consumer):
    #     self.parser_thread.add_consumer(consumer.put_many)
    #
    # def add_raw_parser_consumer(self, consumer):
    #     self.parser_thread.add_raw_consumer(consumer.put_many)

    def build_subscriber(self, name, subscriber_type: str, config=None, **kwargs):
        print(
            f"[System] Building subscriber name='{name}' type='{subscriber_type}' with config: {config} and kwargs: {kwargs}"
        )
        if config is None:
            config = {"type": subscriber_type, "enabled": True}

        local_ctx = SimpleNamespace(get_logger=self.logger_creator(subscriber_type))
        subscriber = SubscriberFactory.build(config, self.system_ctx, local_ctx, **kwargs)
        subscriber.reference_id = name
        self.pipelines.subscribe(name, subscriber)
        self._subscribers.append(subscriber)
        return subscriber

    def subscribe(self, subscriber):
        self.central.subscribe(subscriber)

        self._subscribers.append(subscriber)

    def unsubscribe(self, subscriber):
        self.central.unsubscribe(subscriber)
        self._subscribers.remove(subscriber)

    add_file_logger: Callable[[any, str, Optional[str]], "FileLogger"]
    now: Callable[[], float]
    now_ns: Callable[[], int]

    def get_reference_values(self, name):
        values = []
        if name == "/sources":
            for item_id, item in self.sources.sources.items():
                values.append((item_id, item.name))
        elif name == "/targets":
            if self.pipelines is not None:
                for item_id, item in self.pipelines.pipelines.items():
                    values.append((item_id, item.name))
            if self.central is not None:
                values.append(("central", "Central Storage"))

            if self.reorder is not None:
                values.append(("reorder", "Reorder Buffer"))
        elif name == "/pipelines":
            if self.pipelines is not None:
                for item_id, item in self.pipelines.pipelines.items():
                    values.append((item_id, item.name))

        dev_print(f"[Registry] get_reference_values '{name}': {values}")
        return values

    def get_source(self, source_id: str):
        if self.sources is not None:
            source = self.sources.get(source_id)
            if source is not None:
                return source

        if source_id == "central" and self.central is not None:
            return self.central

        if source_id == "reorder" and self.reorder is not None:
            return self.reorder

        return None

    def get_target(self, target_id: str):
        if self.pipelines is not None:
            target = self.pipelines.get(target_id)
            if target is not None:
                return target

        if self.central is not None and "central" == target_id:
            return self.central

        if self.reorder is not None and "reorder" == target_id:
            return self.reorder

        return None

    def link_referrers(self, item_id: str, item) -> None:
        """Links a source or pipeline built at runtime to the enabled items that already name it in
        their sources_/targets_. Those links are made from the naming item's side, at startup or
        when its own config changes, so neither happens when only the named item is created: a
        source deleted and added back (an undo, an agent's remove + add) streamed nowhere."""
        if self.get_reference_target(item_id) is not item:
            return  # shadowed: a pipeline with the same id is what the references resolve to

        for manager, items_attr in ((self.sources, "sources"), (self.pipelines, "pipelines")):
            if manager is None:
                continue
            for other in list(getattr(manager, items_attr).values()):
                if other is item or not getattr(other, "enabled", False):
                    continue
                if item_id in _link_ids(other, "sources_"):
                    item.subscribe(other)
                if item_id in _link_ids(other, "targets_"):
                    other.subscribe(item)

    def get_reference_target(self, target_id: str):
        if self.pipelines is not None:
            target = self.pipelines.get(target_id)
            if target is not None:
                return target

        if self.sources is not None:
            source = self.sources.get(target_id)
            if source is not None:
                return source

        if self.central is not None and "central" == target_id:
            return self.central

        if self.reorder is not None and "reorder" == target_id:
            return self.reorder

        return None

    def buffer_stats(self, rate_width=12):
        """
        Prints buffer statistics.
        :param rate_width: The character width for Push/s and Pop/s columns.
        """
        if not hasattr(self, "_prev_buffer_stats"):
            self._prev_buffer_stats = {}

        try:
            # Collect all queues
            queue_map = {}

            def collect(obj_group):
                if not obj_group:
                    return
                # Handle dictionaries (like self.sources.sources)
                if isinstance(obj_group, dict):
                    items = obj_group.values()
                # Handle lists or sets (like self._subscribers)
                elif isinstance(obj_group, (list, set)):
                    items = obj_group
                else:
                    return

                for item in items:
                    q = getattr(item, "input_queue", None)
                    ref_id = getattr(item, "reference_id", None)
                    if q and ref_id:
                        queue_map[ref_id] = q

            collect(self.pipelines.pipelines)
            collect(self.sources.sources)
            collect(self._subscribers)

            if self.reorder:
                queue_map[self.reorder.reference_id] = self.reorder.input_queue
            if self.central:
                queue_map[self.central.reference_id] = self.central.input_queue

            # Build Table Header
            # Using dynamic width for rates;
            # format: < ensures left align for header, > ensures right align for numbers
            header = (
                f"{'Queue Name':<20} | "
                f"{'Count':<7} | "
                f"{'% Full':<8} | "
                f"{'Push/s':>{rate_width}} | "
                f"{'Pop/s':>{rate_width}} | "
                f"{'State':<10}"
            )
            lines = [header, "-" * len(header)]

            for name, q in queue_map.items():
                curr = q.get_stats()
                prev = self._prev_buffer_stats.get(name)

                push_rate = 0.0
                pop_rate = 0.0
                is_dropping = False

                if prev:
                    dt = curr["now"] - prev["now"]
                    if dt > 0:
                        push_rate = (curr["pushed"] - prev["pushed"]) / dt
                        pop_rate = (curr["popped"] - prev["popped"]) / dt
                        is_dropping = curr["dropped"] > prev["dropped"]

                # Whichever bound the queue is closer to: it drops on rows or on bytes
                fill_pct = (curr["total"] / curr["maxlen"]) * 100 if curr["maxlen"] > 0 else 0
                if (max_bytes := curr.get("max_bytes", 0)) > 0:
                    fill_pct = max(fill_pct, curr["bytes"] / max_bytes * 100)

                # Determine State
                if is_dropping:
                    state = "DROP"
                elif fill_pct > 90:
                    state = "CRIT"
                elif fill_pct > 70:
                    state = "WARN"
                elif push_rate > pop_rate * 1.1 and fill_pct > 20:
                    state = "FILL"
                else:
                    state = "OK"

                # Format Row
                # {value:>{rate_width},.1f} adds commas and ensures 1 decimal place
                row = (
                    f"{name[:20]:<20} | "
                    f"{curr['total']:<7} | "
                    f"{fill_pct:>6.1f}% | "
                    f"{push_rate:>{rate_width},.0f} | "
                    f"{pop_rate:>{rate_width},.0f} | "
                    f"{state:<10}"
                )
                lines.append(row)

                # Store for next delta
                self._prev_buffer_stats[name] = curr

            print("\n[BUFFER_STATS]\n" + "\n".join(lines) + "\n")

        except Exception as e:
            self.logger.exception("buffer_stats failed: %s", e)

    def flush_log_queue(self):
        with self.log_lock:
            batch = self.log_batch
            if batch is not None and batch.size > 0:
                with batch:
                    put_fn = self.reorder.put if self.reorder is not None and self.reorder.enabled else self.central.put
                    put_fn(batch)

            self.log_batch = None

    def log_create_batch(self):
        batch = self.system_ctx.array_pool.create(
            PooledLogBatch,
            self.log_capacity,
            self.log_buffer_bytes,
            has_levels=True,
            has_modules=True,
            has_devices=True,
        )
        with self.log_lock:
            self.log_batch = batch
        return batch

    def log_append(self, timestamp, level_id, module_id, msg):
        if not self._system_log_to_central_enabled:
            return

        with self.log_lock:
            batch = self.log_batch
            if batch is None:
                batch = self.log_create_batch()
            encoded = msg.encode()
            if not batch.insert(timestamp, timestamp, encoded, level_id, module_id, self.log_device_id):
                # batch full, flush and create new batch
                self.flush_log_queue()
                batch = self.log_create_batch()
                batch.insert(timestamp, timestamp, encoded, level_id, module_id, self.log_device_id)

    def get_warmup(self):
        if self.warmup_helper is None:
            from blinkview.core.warmup import NumbaWarmupHelper

            self.warmup_helper = NumbaWarmupHelper(self.system_ctx)
        return self.warmup_helper


def run_memory_test():
    import gc
    import os
    from time import sleep

    import psutil

    process = psutil.Process(os.getpid())

    def get_stats():
        gc.collect()  # Ensure we measure actual retained memory
        full_info = process.memory_full_info()
        basic_info = process.memory_info()

        # .private is Windows specific. Fallback to rss if on Linux/macOS
        private_bytes = getattr(basic_info, "private", basic_info.rss)
        uss = full_info.uss
        return private_bytes, uss

    # 1. Baseline
    print("--- Starting Test ---")
    base_private, base_uss = get_stats()

    # 2. Setup and Execution
    # registry = Registry()
    # registry.configure_system()
    # registry.start()

    # SIMULATION: Replace this with your actual registry logic
    sleep(2)

    # 3. Final Measurement
    # registry.stop()
    final_private, final_uss = get_stats()

    # 4. Formatting Output
    def to_mb(b):
        return b / (1024 * 1024)

    print(f"\n{'Metric':<20} | {'Baseline':<12} | {'Final':<12} | {'Delta':<12}")
    print("-" * 65)

    p_delta = final_private - base_private
    print(
        f"{'Private Bytes':<20} | {to_mb(base_private):>8.2f} MB | {to_mb(final_private):>8.2f} MB | {to_mb(p_delta):>+8.2f} MB"
    )

    u_delta = final_uss - base_uss
    print(
        f"{'USS (Unique Set)':<20} | {to_mb(base_uss):>8.2f} MB | {to_mb(final_uss):>8.2f} MB | {to_mb(u_delta):>+8.2f} MB"
    )

    print("-" * 65)
    if p_delta > u_delta * 1.5:
        print("\n[!] WARNING: Private Bytes are significantly higher than USS.")
        print("    This suggests heavy heap fragmentation or memory claimed by C-extensions/Pools")
        print("    that hasn't been mapped to the physical Working Set yet.")


if __name__ == "__main__":
    run_memory_test()
