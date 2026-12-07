# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from typing import TYPE_CHECKING

from blinkview.core.batch_queue import BatchQueue
from blinkview.core.configurable import configuration_property, override_property
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.warmup_registry import register_warmup
from blinkview.io.BaseReader import BaseReader, DeviceFactory
from blinkview.io.batch_feeder import BatchFeeder
from blinkview.ops.constants import CHAR_LF
from blinkview.ops.module_stream import FORMAT_ASCII, FORMAT_HEX, NO_DELIMITER, nb_stream_module

if TYPE_CHECKING:
    from blinkview.core.warmup import NumbaWarmupHelper

# module_id_for's answer when the batch's device has no such module (yet).
NO_MODULE = -1


@DeviceFactory.register("module_stream")
# Silence here is the upstream device's, whose own source has the stall settings; nothing to reconnect.
@override_property("stall_warn_s", hidden=True)
@override_property("stall_reconnect_s", hidden=True)
@configuration_property(
    "sources_",
    title="Pipelines",
    type="array",
    required=True,
    items={"type": "string", "_reference": "/pipelines"},
    default=[],
    ui_order=2,
    description="The pipeline whose parsed lines are read. One: a module's id belongs to one device, so only "
    "the first pipeline found to have `module` is streamed.",
)
@configuration_property(
    "module",
    type="string",
    required=True,
    default="",
    ui_order=3,
    description="The module whose lines are passed on, e.g. 'demo.board'. Only the module itself: an app's "
    "own status lines under it (e.g. 'demo.board.status: subscribed') are not part of the device's stream.",
)
@configuration_property(
    "input_format",
    title="Message format",
    type="string",
    enum=["ascii", "hex"],
    default="ascii",
    ui_order=4,
    description="ascii passes each message on as it is; hex decodes the hex digits in it to bytes.",
)
@configuration_property(
    "append_delimiter",
    title="Add delimiter",
    type="boolean",
    default=True,
    ui_order=5,
    description="Add `delimiter` after each message, so a decoder downstream can split them again. "
    "Turn it off when the messages carry their own framing (e.g. hex-dumped COBS frames).",
)
@configuration_property(
    "delimiter",
    type="integer",
    default=10,
    minimum=0,
    maximum=255,
    ui_order=6,
    description="The byte added after each message (10 = newline).",
)
@configuration_property(
    "delay",
    type="integer",
    default=30,
    minimum=1,
    ui_order=7,
    description="The maximum time (in milliseconds) to hold lines before passing them on as a batch. It adds "
    "to the upstream pipeline's own delay.",
)
class ModuleStreamReader(BaseReader):
    __doc__ = """Turns one module's lines from other pipelines back into a byte stream, for a second parser.

For logs tunnelled through another device's log: e.g. a board's Zephyr log that a phone app writes to
logcat under the tag 'demo.board'. Point `sources_` at the logcat pipeline, set `module` to 'demo.board',
and give a Zephyr pipeline this source - it then parses the board's own timestamps, levels and modules.

* Each matching line's message becomes one chunk, stamped with the line's own timestamps: as it is
  (`input_format` ascii) or with its hex digits decoded to bytes (hex), followed by `delimiter`
  when `append_delimiter` is on.
* With a delimiter, the first chunk starts with a lone one: the downstream decoder's start resync
  drops the bytes before the first delimiter, which would otherwise be the first line.
* The original lines stay in their pipeline's device."""

    delay: int
    module: str
    input_format: str
    append_delimiter: bool
    delimiter: int

    def __init__(self):
        super().__init__()
        self.input_queue = BatchQueue()
        self.put = self.input_queue.put

        self._module_id = NO_MODULE
        self._id_for_module = None  # the (module, device id) _module_id was found for

    def module_id_for(self, bundle) -> int:
        """The id of `module`, or NO_MODULE while it is not known yet. It is looked up in the
        device of the bundle's rows - a pipeline's batch holds its own device's rows, so the
        first row's device stands for them all."""
        if not (bundle.has_modules and bundle.has_devices) or bundle.size[0] == 0:
            return NO_MODULE
        # Module ids are per device: a re-pointed `sources_` can bring another device's rows.
        key = (self.module, int(bundle.devices[0]))
        if self._id_for_module != key:
            self._module_id = NO_MODULE
            self._id_for_module = key
        if self._module_id != NO_MODULE:
            return self._module_id

        path = self.module.strip().lower()
        device = self.shared.id_registry.devices.get(key[1])
        # path_lookup, not get_module: a module that no line has named yet is not created. The
        # empty path is the device's root module, which a missing `module` must not stream.
        module = device.path_lookup.get(path) if device is not None and path else None
        if module is None:
            return NO_MODULE  # asked again with the next batch, since lines register modules
        self._module_id = module.id
        return module.id

    def _feed(self, feeder: BatchFeeder, bundle, input_format: int, delimiter: int, lead: bool) -> int:
        """Writes the bundle's rows of `module` into the feeder's batch, handing full batches on.
        Returns the rows written."""
        module_id = self.module_id_for(bundle)
        if module_id == NO_MODULE:
            return 0
        size = int(bundle.size[0])
        row = 0
        written_total = 0
        retried = False
        while row < size:
            batch = feeder.batch
            row, written = nb_stream_module(
                bundle, row, module_id, batch.bundle, input_format, delimiter, lead and written_total == 0
            )
            if written:
                batch.note_appended_rows(written)
                written_total += written
                retried = False
            if row >= size:
                break
            if retried:
                line_bytes = int(bundle.lengths[row])
                self.logger_link.error("Dropped a %d-byte line: it does not fit a new batch", line_bytes)
                row += 1
                retried = False
            else:
                # Hex output is never longer than its text, so the text's size (plus a lead and a
                # trailing delimiter) always fits.
                feeder.make_room(int(bundle.lengths[row]) + 2)
                retried = True
        return written_total

    def run(self):
        stop_is_set = self._stop_event.is_set
        get = self.input_queue.get
        time_ns = self.shared.time_ns

        input_format = FORMAT_HEX if self.input_format == "hex" else FORMAT_ASCII
        delimiter = self.delimiter if self.append_delimiter else NO_DELIMITER
        lead = delimiter != NO_DELIMITER

        self.logger.info("Streaming module '%s' (%s) from %s", self.module, self.input_format, self.sources_)
        self._mark_ready()

        feeder = BatchFeeder(self, msg_size_bytes=64)
        delay_s = self.delay / 1000.0
        # When the feeder's batch got its first row, by this reader's clock. feeder.maybe_flush
        # goes by the batch's first timestamp, which here is the upstream line's, not its arrival.
        first_row_ns = None
        try:
            while not stop_is_set():
                if first_row_ns is None:
                    timeout = 1.0
                else:
                    timeout = max(0.0, delay_s - (time_ns() - first_row_ns) / 1e9)

                batch_in = get(timeout=timeout)
                if batch_in:
                    with batch_in:
                        bundle = batch_in.bundle
                        if bundle is not None and self._feed(feeder, bundle, input_format, delimiter, lead):
                            lead = False

                now = time_ns()
                if not len(feeder.batch):
                    first_row_ns = None
                elif first_row_ns is None:
                    first_row_ns = now
                elif now - first_row_ns >= feeder.delay_ns:
                    feeder.flush()
                    first_row_ns = None
        finally:
            feeder.close()

    @staticmethod
    @register_warmup
    def warmup(helper: "NumbaWarmupHelper"):
        """Compiles nb_stream_module, for both input formats, over a batch shaped like a frame
        pipeline's output (FramePipelineParser.run's batch_acquire) into a reader batch."""
        pool = helper.array_pool
        batch_in = pool.create(
            PooledLogBatch, 4, 64, has_levels=True, has_modules=True, has_devices=True, has_pids=True, has_tids=True
        )
        with batch_in:
            module_id = helper.warmup_mod.id
            batch_in.insert(1, 1, b"0a 1b", module=module_id)
            for input_format in (FORMAT_ASCII, FORMAT_HEX):
                batch_out = pool.create(PooledLogBatch, 4, 64)
                with batch_out:
                    nb_stream_module(batch_in.bundle, 0, module_id, batch_out.bundle, input_format, CHAR_LF, True)
