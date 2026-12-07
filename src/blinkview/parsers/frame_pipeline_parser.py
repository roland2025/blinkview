# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from copy import deepcopy
from threading import get_ident
from types import SimpleNamespace
from typing import TYPE_CHECKING

import numpy as np

from blinkview.core import dtypes
from blinkview.core.configurable import configuration_property, on_config_change, override_property
from blinkview.core.constants import FactoryCategory
from blinkview.core.frame_warmup_registry import (
    FRAME_DECODER_WARMUPS,
    FRAME_SECTION_WARMUPS,
    KIND_DECODER,
    KIND_SECTION,
    frame_warmup_weight,
)
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.types.output import OutputConfig
from blinkview.core.types.parsing import SyncState, create_default_sync
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.dispatch import nb_finish_frames
from blinkview.parsers import adb_decoder  # noqa: F401  (registers the ADB decoder/sections and their warmups)
from blinkview.parsers.frame_decoders import FrameDecoder
from blinkview.parsers.frame_parsers import GenericFrameParser
from blinkview.parsers.parser import BaseParser, ParserFactory
from blinkview.parsers.state import FrameState
from blinkview.storage.file_logger import BinaryBatchProcessor, LogRowBatchProcessor
from blinkview.utils import level_map  # noqa: F401  (registers the log_level_* sections and their warmups)
from blinkview.utils.dev_mode import dev_print
from blinkview.utils.throughput import Speedometer, ThroughputAutoTuner

if TYPE_CHECKING:
    from blinkview.core.device_identity import DeviceIdentity

# Decoder settings the warmup runs with (any config builds the same compiled kernels; these exercise the filters)
WARMUP_DECODER_DEFAULTS = {
    "frame_errors_hidden": False,
    "filter_trim_r": True,
    "filter_printable": True,
    "filter_ansi": True,
    "frame_length_dynamic": True,
    "frame_length": 0,
    "frame_length_minimum": 8,
    "frame_length_maximum": 1024,
}


@configuration_property(
    "frame_decoder",
    type="object",
    required=True,
    ui_order=40,
    _factory=FactoryCategory.FRAME_DECODER,
    _factory_default="line_decoder",
)
@configuration_property(
    "frame_parser",
    title="Frame parser",
    type="object",
    ui_order=50,
    _factory=FactoryCategory.FRAME_PARSER,
    _factory_default="default",
    required=True,
)
@ParserFactory.register("default")
class FramePipelineParser(BaseParser):
    __doc__ = """The default pipeline, designed for maximum flexibility and configurability.

* Supports optional splitting of raw byte streams
* filtering of non-printable characters
* decoding of bytes to strings
* arbitrary transformations
* and final assembly into LogRow objects. 

Each stage is configurable via the factory system, allowing users to mix and match different implementations or skip stages entirely for maximum performance when certain features are not needed."""

    frame_parser: dict
    frame_decoder: dict

    def __init__(self):
        super().__init__()

        self.parser = None
        self.parse = None  # Localized parse function for speed

        self._frame_codec: FrameDecoder = None
        self._frame_parser: GenericFrameParser = None

        self.sync_state: SyncState = None

        # The decoder's stream state, kept across restart() (see _take_frame_state).
        self._frame_state: FrameState | None = None
        self._frame_state_key = None
        self._frame_state_owner = None  # ident of the run() thread using it
        self._restarting = False

        self.logger_batch = None
        self.logger_post = None

    def restart(self):
        self._restarting = True
        try:
            super().restart()
        finally:
            self._restarting = False

    def _take_frame_state(self, pool, codec) -> FrameState:
        """The previous run's decoder state when the thread only restarted for a config edit: a
        restart is no join mid-stream, so a frame split across it is completed instead of the
        resync dropping it (and with it the first whole frame after the restart). A changed
        frame_decoder config, other upstream sources (a re-pointed `sources_`: the old source's
        partial frame is not the start of the new one's), or a previous thread that never stopped,
        gets a fresh state."""
        with self._subscribers_lock:
            upstreams = tuple(sorted(id(source) for source in self._subscriptions))
        key = (deepcopy(getattr(self, "frame_decoder", None)), codec.length_max, upstreams)
        state = self._frame_state
        if state is not None and self._frame_state_owner is None and self._frame_state_key == key:
            return state
        if state is not None and self._frame_state_owner is None:
            state.release()
        state = FrameState(pool, codec.length_max, start_synced=not codec.frame_resync_on_start)
        self._frame_state = state
        self._frame_state_key = key
        return state

    def _return_frame_state(self, state: FrameState):
        if self._frame_state is not state:
            state.release()  # replaced while this thread was stuck: nobody else holds it
            return
        self._frame_state_owner = None
        # Disabling also goes through restart(), with enabled already False.
        if not (self._restarting and self.enabled):
            # Stopped for good (or disabled): the next start joins the stream anew.
            self._frame_state = None
            self._frame_state_key = None
            state.release()

    def apply_config(self, config: dict):
        changed = super().apply_config(config)

        self.logger_post = self.logger.child("post", enabled=False)

        self.logger_batch = self.logger.child("batch", enabled=False)

        if self.sync_state is None:
            self.sync_state: SyncState = create_default_sync(self.shared.time_ns())

            dev_print(f"FramePipelineParser initial sync state: {self.sync_state}")

        factory_build = self.shared.factories.build

        frame_decoder = getattr(self, "frame_decoder", None)
        self.logger.debug("frame_decoder config: %s", frame_decoder)
        if frame_decoder is not None:
            frame_ctx = SimpleNamespace(
                get_logger=self.logger.child_creator("decoder"),
                device_id=self.local.device_id,
            )
            self._frame_codec = factory_build(
                FactoryCategory.FRAME_DECODER, self.frame_decoder, system_ctx=self.shared, local_ctx=frame_ctx
            )

        frame_parser = getattr(self, "frame_parser", None)
        self.logger.debug("frame_parser config: %s", frame_parser)
        if frame_parser is not None:
            parser_ctx = SimpleNamespace(
                get_logger=self.logger.child_creator("parser"),
                device_id=self.local.device_id,
                sync_state=self.sync_state,
            )
            self._frame_parser = factory_build(
                FactoryCategory.FRAME_PARSER, frame_parser, system_ctx=self.shared, local_ctx=parser_ctx
            )
        self.thread_needs_restart = True

        return changed

    @on_config_change("name")
    def name_changed(self, name, old):
        self.logger.info("Device name changed from '%s' to '%s'", old, name)
        # If the device name changes, we may want to update the device identity in the assembler
        dev_id: "DeviceIdentity" = self.local.device_id
        dev_id.id_registry.rename_device(dev_id, name)

    def run(self):
        frame_state = None
        try:
            self.logger.info("Starting parser thread")
            get = self.input_queue.get

            max_timeout = self.delay / 1000.0  # Convert milliseconds to seconds

            time_ns = self.shared.time_ns

            pool = self.shared.array_pool
            pool_create = pool.create

            batch_out = None
            batch_out_time = 0  # Track when the batch was created
            max_timeout_ns = int(max_timeout * 1e9)  # Nanosecond equivalent for fast math

            _len = len
            _str = str

            codec = self._frame_codec

            frame_state = self._take_frame_state(pool, codec)
            self._frame_state_owner = get_ident()
            f_state = frame_state.bundle
            # One decoder call reserves at most this many output rows (the frame trackers' length);
            # a call that stops at exactly this many has run out of trackers, not of batch room.
            max_frames_per_call = f_state.fstatus.shape[0]

            o_config = OutputConfig(compact_buffer=getattr(self, "compact_buffer", True))

            parser = self._frame_parser
            p_config = parser.bundle()

            stop_is_set = self._stop_event.is_set

            # --- Auto-Tuning Trackers ---
            speed_in = Speedometer(logger=self.logger.stats_child("stats_in"))
            speed_out = Speedometer(logger=self.logger.stats_child("stats_out"))

            tuner_out = ThroughputAutoTuner(speed_out, logger=self.logger.stats_child("tuner_out"))

            logger_in = self.logger.child("batch_in")
            logger_out = self.logger.child("batch_out")

            def batch_acquire() -> PooledLogBatch:
                return pool_create(
                    PooledLogBatch,
                    tuner_out.estimated_capacity,
                    max(tuner_out.estimated_buffer_bytes, codec.length_max),
                    has_levels=True,
                    has_modules=True,
                    has_devices=True,
                    has_pids=True,
                    has_tids=True,
                )

            def flush():
                nonlocal batch_out, batch_out_time
                if batch_out is not None:
                    with batch_out:
                        # Empty when the input held no whole frame (ADB sends lines in pieces); it
                        # still has to go back to the pool, or the next batch is a fresh slab.
                        if batch_out.size > 0:
                            tuner_out.update(batch_out.msg_cursor, batch_out.size, target_window_sec=max_timeout)

                            # log_batch(self, batch_out, "OUT")

                            self.distribute(batch_out)
                batch_out = None
                batch_out_time = 0

            # Stage-by-stage path: decode -> one kernel per pipeline section -> finish
            pipeline = parser.pipeline
            fstart, fcur, fend, ftotal, fstatus = (
                f_state.fstart,
                f_state.fcur,
                f_state.fend,
                f_state.ftotal,
                f_state.fstatus,
            )
            compact_buffer = o_config.compact_buffer

            while not stop_is_set():
                # 1. Calculate dynamic timeout based on batch age
                if batch_out is not None and batch_out.size > 0:
                    elapsed_ns = time_ns() - batch_out_time
                    remaining_timeout = max(0.0, max_timeout - (elapsed_ns / 1e9))
                    current_timeout = remaining_timeout
                else:
                    # Will wake up instantly when data arrives OR trigger_shutdown() is called.
                    current_timeout = 120

                batch_in = get(timeout=current_timeout)

                if not batch_in:
                    # No data arrived within the remaining time window
                    flush()
                    continue

                with batch_in:
                    # log_batch(self, batch_in, "IN")

                    # The loop below spreads an input batch over as many output batches as it takes,
                    # so the output is splittable and stays under the tuner's cap. Rows: a rough
                    # frame count at the tuner's msg_size_bytes, kept to one decoder call's worth as
                    # a cautious start; update() learns the real row rate within a second.
                    batch_size_bytes = batch_in.msg_cursor
                    tuner_out.ensure_burst_capacity(
                        batch_size_bytes,
                        burst_rows=min(max_frames_per_call, batch_size_bytes // tuner_out.msg_size_bytes),
                        splittable=True,
                    )

                    if batch_out and batch_out.buffer_capacity() < tuner_out.estimated_buffer_bytes:
                        flush()

                    # 2. Record creation time when a new batch is acquired
                    if batch_out is None:
                        batch_out = batch_acquire()
                        batch_out_time = time_ns()  # Start the clock

                    speed_in.batch(batch_in)
                    in_bundle = batch_in.bundle
                    in_size = batch_in.size

                    frame_state.reset_batch_trackers()
                    out_is_full = True

                    while f_state.in_idx[0] < in_size or out_is_full:
                        if batch_out and (
                            batch_out.size >= batch_out.capacity
                            or batch_out.msg_cursor >= (batch_out.buffer_capacity() * 0.9)
                        ):
                            flush()

                        # 3. Record creation time during inner loop acquisitions too
                        if batch_out is None:
                            batch_out = batch_acquire()
                            batch_out_time = time_ns()  # Start the clock

                        out_bundle = batch_out.bundle

                        start_time = time_ns()
                        out_is_full, n = codec.kernel(f_state, in_bundle, p_config, o_config, out_bundle)
                        if n:
                            for section in pipeline:
                                section.kernel(out_bundle, f_state, n)
                            nb_finish_frames(
                                fstart, fcur, fend, ftotal, fstatus, p_config, compact_buffer, out_bundle, n
                            )

                        end_time = time_ns()

                        self.logger_batch.debug("%.6f", (end_time - start_time) / 1_000_000)

                        start_time = time_ns()
                        parser.post_process(batch_out)
                        end_time = time_ns()

                        self.logger_post.debug("%.6f", (end_time - start_time) / 1_000_000)

                        # out_is_full also means "this call's frame trackers ran out", reported
                        # after exactly max_frames_per_call frames while the batch may still have
                        # room: then call again into the same batch instead of handing on a mostly
                        # empty one. Fewer frames means the batch's rows or buffer are full. The
                        # check at the top of the loop catches a batch that filled at the same time.
                        if out_is_full and n < max_frames_per_call:
                            flush()

                # 4. Final age check: Did the batch expire while we were processing the dribble?
                if batch_out is not None and (time_ns() - batch_out_time) >= max_timeout_ns:
                    flush()

            flush()
        except Exception as e:
            self.logger.exception("run failure", exc=e)
        finally:
            if frame_state is not None:
                self._return_frame_state(frame_state)

    @staticmethod
    def _warmup_config(helper: "NumbaWarmupHelper", frame_config, parser_config):
        """Builds one frame_decoder/frame_parser pair from the given configs and drives a dummy
        batch through the decoder kernel, every section's kernel, nb_finish_frames and the batch
        processors, to trigger compilation of exactly those kernels."""
        frame_codec = None
        frame_parser = None
        try:
            factory_build = helper.shared.factories.build

            device_id = helper.warmup_mod.device

            time_ns = helper.shared.time_ns

            pool = helper.shared.array_pool
            pool_create = pool.create

            frame_ctx = SimpleNamespace(
                get_logger=helper.logger.child_creator("decoder"),
                device_id=device_id,
            )
            frame_codec = factory_build(
                FactoryCategory.FRAME_DECODER, frame_config, system_ctx=helper.shared, local_ctx=frame_ctx
            )

            parser_ctx = SimpleNamespace(
                get_logger=helper.logger.child_creator("parser"),
                device_id=device_id,
                sync_state=create_default_sync(helper.shared.time_ns()),
            )
            frame_parser = factory_build(
                FactoryCategory.FRAME_PARSER, parser_config, system_ctx=helper.shared, local_ctx=parser_ctx
            )

            codec = frame_codec

            frame_state = FrameState(pool, codec.length_max)
            f_state = frame_state.bundle

            o_config = OutputConfig(compact_buffer=True)

            parser = frame_parser
            p_config = parser.bundle()

            def batch_acquire():
                return pool_create(
                    PooledLogBatch,
                    4096,
                    codec.length_max,
                    has_levels=True,
                    has_modules=True,
                    has_devices=True,
                    has_pids=True,
                    has_tids=True,
                )

            def batch_acquire_input():
                return pool_create(PooledLogBatch, 128, 4)  # 128 items, 4 kB buffer for the dummy batch

            # 1. Create a dummy input batch
            # We need a small buffer and at least one 'row' entry
            with (
                batch_acquire_input() as dummy_in,
                batch_acquire() as dummy_out,
            ):
                dummy_in: PooledLogBatch

                msg_1 = b"       0.00 V     -0.010 mA \n"
                msg_1_mv = memoryview(msg_1)

                dummy_in.insert(time_ns(), time_ns(), msg_1_mv)

                msg_1_data_view = np.frombuffer(msg_1, dtype=dtypes.BYTE)

                dummy_in.insert_view(time_ns(), time_ns(), msg_1_data_view, len(msg_1))

                msg_1_bytearray = bytearray(msg_1)

                msg_1_data_view_2 = np.frombuffer(msg_1_bytearray, dtype=dtypes.BYTE)

                dummy_in.insert_view(time_ns(), time_ns(), msg_1_data_view_2, len(msg_1))

                dummy_in.insert(time_ns(), time_ns(), b"N1 main reg input          0.00 V     -0.010 mA \n")
                dummy_in.insert(time_ns(), time_ns(), b"N2 ASI switch")
                dummy_in.insert(time_ns(), time_ns(), b"              0.00 V")
                dummy_in.insert(time_ns(), time_ns(), b"     -0.014 mA \n")
                dummy_in.insert(time_ns(), time_ns(), b"N3 charger input        ")
                dummy_in.append(b" ")

                dummy_in.append_any(b" ")

                # 1. Create a mutable uint8 NumPy array from raw bytes
                msg_2_arr = np.array(list(b"N2 unique reg input        5.00 V      -0.020 mA \n"), dtype=np.uint8)

                # 2. Extract the memoryview from the NumPy array
                msg_2_mv = memoryview(msg_2_arr)

                # 3. Pass it into your structured logging pipeline
                dummy_in.insert(time_ns(), time_ns(), msg_2_mv)

                # 3. Trigger the kernels (this blocks the thread while LLVM does its work)
                _, n = frame_codec.kernel(f_state, dummy_in.bundle, p_config, o_config, dummy_out.bundle)
                for section in parser.pipeline:
                    section.kernel(dummy_out.bundle, f_state, n)
                nb_finish_frames(
                    f_state.fstart,
                    f_state.fcur,
                    f_state.fend,
                    f_state.ftotal,
                    f_state.fstatus,
                    p_config,
                    o_config.compact_buffer,
                    dummy_out.bundle,
                    n,
                )
                frame_parser.post_process(dummy_out)

                bin_processor = BinaryBatchProcessor()
                bin_processor.shared = helper.shared
                bin_processor.process(dummy_in)

                txt_processor = LogRowBatchProcessor()
                txt_processor.shared = helper.shared
                txt_processor.process(dummy_out)
        finally:
            del frame_codec
            del frame_parser

    @staticmethod
    @register_warmup(weight=40.0)  # ~half of a cold warmup: every decoder and section is its own kernel
    def warmup(helper: "NumbaWarmupHelper"):
        """Compiles every frame decoder and every frame parser section in one go.

        Each registered decoder (core/frame_warmup_registry.py) runs with an empty pipeline, which also compiles the
        shared finish kernel and the batch processors. Each registered section then runs behind the default line
        decoder. Sections are independent kernels, so there is no per-pipeline-length compilation to cover."""
        dev_print("[Warmup] FramePipelineParser frame decoders and sections ...")

        no_steps = {"type": "default", "parser_errors_hidden": False, "steps": [], "filter_squash_spaces": False}

        line_decoder = {**WARMUP_DECODER_DEFAULTS, "type": "line_decoder"}
        configs = [
            ({**WARMUP_DECODER_DEFAULTS, **decoder_config}, no_steps) for decoder_config in FRAME_DECODER_WARMUPS
        ]
        configs += [(line_decoder, {**no_steps, "steps": [step_config]}) for step_config in FRAME_SECTION_WARMUPS]

        # Weighted, not "index of len(configs)": the configs cost anything from ~0 to 8 s each.
        weights = [frame_warmup_weight(KIND_DECODER, config["type"]) for config in FRAME_DECODER_WARMUPS]
        weights += [frame_warmup_weight(KIND_SECTION, config["type"]) for config in FRAME_SECTION_WARMUPS]
        total_weight = sum(weights)
        done_weight = 0.0

        for (decoder_config, parser_config), weight in zip(configs, weights):
            helper.report_substep(done_weight, total_weight)
            FramePipelineParser._warmup_config(helper, decoder_config, parser_config)
            done_weight += weight

        dev_print("[Warmup] FramePipelineParser frame decoders and sections ... done")


@ParserFactory.register("serial_default")
class SerialParserThread(FramePipelineParser):
    __doc__ = "Splitting enabled by default for serial logs, with the split character set to newline (ASCII 10). This is a common configuration for serial log streams, where each log entry is typically separated by a newline character. Users can still customize the split character or disable splitting entirely if their log format differs."


@ParserFactory.register("serial_zephyr_minimal")
@override_property(
    "frame_decoder",
    default={"type": "line_decoder", "frame_length_minimum": 4},
)
@override_property(
    "frame_parser",
    default={"type": "default", "steps": [{"type": "log_level_zephyr_minimal"}]},
)
class ZephyrMinimalParser(SerialParserThread):
    __doc__ = "Default zephyr messages (I: something happened)"


@ParserFactory.register("serial_zephyr_deferred")
@override_property(
    "frame_decoder",
    default={
        "type": "line_decoder",
        "filter_trim_r": True,
        "filter_printable": True,
        "filter_ansi": True,
        "frame_length_minimum": 29,
    },
)
@override_property(
    "frame_parser",
    default={
        "type": "default",
        "steps": [
            {"type": "timestamp_zephyr_uptime_formatted"},
            {"type": "log_level_zephyr"},
            {"type": "module_name_normalizer"},
        ],
    },
)
class ZephyrDeferredParser(SerialParserThread):
    __doc__ = "Zephyr deferred messages"


@ParserFactory.register("serial_zephyr_realtime")
@override_property(
    "frame_decoder",
    default={
        "type": "line_decoder",
        "filter_trim_r": True,
        "filter_printable": True,
        "filter_ansi": True,
        "frame_length_minimum": 29,
    },
)
@override_property(
    "frame_parser",
    default={
        "type": "default",
        "steps": [
            {"type": "timestamp_zephyr_realtime"},
            {"type": "log_level_zephyr"},
            {"type": "module_name_normalizer"},
        ],
    },
)
class ZephyrRealTimeParser(SerialParserThread):
    __doc__ = "Zephyr deferred messages with realtime"


@ParserFactory.register("serial_esp_idf_v1")
@override_property(
    "frame_decoder",
    default={
        "type": "line_decoder",
        "filter_trim_r": True,
        "filter_printable": True,
        "filter_ansi": True,
        "frame_length_minimum": 10,
    },
)
@override_property(
    "frame_parser",
    default={
        "type": "default",
        "steps": [
            {"type": "log_level_idf"},
            {"type": "timestamp_idf_v1"},
            {"type": "module_name_normalizer"},
        ],
    },
)
class EspIdfV1Parser(SerialParserThread):
    __doc__ = "ESP-IDF V1 parser"


@ParserFactory.register("adb_logcat_long")
@override_property(
    "frame_decoder",
    default={
        "type": "decode_adb_long_frame",
        "filter_trim_r": True,
        "filter_printable": True,
        "filter_ansi": True,
        "frame_length_minimum": 1,
        "frame_length_maximum": 4096,
    },
)
@override_property(
    "frame_parser",
    default={
        "type": "default",
        "steps": [
            {"type": "timestamp_adb_long_frame"},
            {"type": "process_pid_tid_adb_long_frame"},
            {"type": "log_level_adb_long_frame"},
            {"type": "module_name_adb_long_frame"},
        ],
    },
)
class AdbLogcatLongParser(FramePipelineParser):
    __doc__ = """`adb logcat -v long` output, as the adb source reads it: a "[ sec.ms  pid: tid L/Tag ]"
header line, the message lines, and a blank line between entries. Takes the timestamp, pid/tid,
level and tag from the header."""


@ParserFactory.register("rsyslog_file_format")
@override_property(
    "frame_decoder",
    default={
        "type": "line_decoder",
        "filter_trim_r": True,
        "filter_printable": True,
        "filter_ansi": True,
        "frame_length_minimum": 20,
    },
)
@override_property(
    "frame_parser",
    default={
        "type": "default",
        "steps": [
            {"type": "timestamp_rfc3339"},
            {"type": "skip_words", "count": 1},
            {"type": "module_name_rsyslog"},
        ],
    },
)
class RsyslogFileFormatParser(FramePipelineParser):
    __doc__ = """rsyslog's default "RSYSLOG_FileFormat" template: an RFC3339 timestamp, the
hostname, and a "tag[pid]: " syslog TAG field, e.g. "2026-09-20T10:23:01.456789+00:00 myhost
sshd[1234]: connection closed". For the older low-precision default (RFC3164 "Mon DD HH:MM:SS"
timestamps, "RSYSLOG_TraditionalFileFormat"), swap the "timestamp_rfc3339" step for
"timestamp_rfc3164"."""
