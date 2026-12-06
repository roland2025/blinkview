# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Fixed-length frame mode (frame_length_dynamic off) through the real FramePipelineParser.run().

In that mode the decoder keeps a pending frame of up to 2 * frame_length bytes (FrameConfig.length_max),
not frame_length_maximum. The stitch buffer and the output batch were sized from frame_length_maximum, so
with the defaults (frame_length 1024, maximum 1024) a frame stitched from several rows wrote past the end
of the stitch buffer, and one that did not fit an empty output batch made every decoder call "full"."""

from types import SimpleNamespace

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.id_registry import IDRegistry
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.parsers.frame_pipeline_parser import FramePipelineParser
from tests.test_frame_parser_equivalence import RX_START, _Capture, _ListQueue, _RecordingLogger, _shared

FRAME_LENGTH = 1024


def fixed_config(frame_length=FRAME_LENGTH, frame_length_maximum=1024):
    return {
        "frame_decoder": {
            "type": "line_decoder",
            "frame_length_dynamic": False,
            "frame_length": frame_length,
            "frame_length_maximum": frame_length_maximum,
            "frame_resync_on_start": False,
        },
        "frame_parser": {"type": "default", "steps": []},
    }


def run_fixed(batches, config):
    id_registry = IDRegistry(NumpyArrayPool())
    shared = _shared(id_registry)
    parser = FramePipelineParser()
    parser.logger = logger = _RecordingLogger("test.fixed_length_frames")
    logger.failures = []
    parser.shared = shared
    parser.local = SimpleNamespace(device_id=id_registry.get_device("fixed"))
    parser.apply_config(parser.hydrate_config(config))

    calls = 0
    overruns = []
    kernel = parser._frame_codec._kernel

    def checked_kernel(f_cfg, f_state, *args):
        nonlocal calls
        calls += 1
        if calls > 20_000:  # a few hundred rows of input: a stalled loop runs into this, not into a hang
            raise RuntimeError("the decoder keeps being called without consuming the input")
        # The kernel's writes to the stitch buffer are bounded by f_cfg.length_max only, and unchecked: a
        # smaller buffer is caught here, before the call corrupts the heap and takes the test process down.
        if f_state.buffer.shape[0] < f_cfg.length_max:
            overruns.append((f_cfg.length_max, f_state.buffer.shape[0]))
            raise RuntimeError("the stitch buffer is smaller than the longest frame the decoder keeps")
        return kernel(f_cfg, f_state, *args)

    parser._frame_codec._kernel = checked_kernel

    capture = _Capture(with_pid_tid=False)
    parser.subscribe(capture)

    pool = shared.array_pool
    rx = RX_START
    in_batches = []
    for rows in batches:
        batch = pool.create(PooledLogBatch, len(rows), sum(len(r) for r in rows))
        for row in rows:
            rx += 1_000_003
            assert batch.insert(rx, rx, row)
        in_batches.append(batch)
    parser.input_queue = _ListQueue(parser, in_batches)

    parser.run()
    assert not logger.failures, logger.failures
    return [r[0] for r in capture.rows], overruns, parser


def lines(*payload_lengths):
    return b"".join(bytes([0x61 + i % 26]) * n + b"\n" for i, n in enumerate(payload_lengths))


def rows_of(data, size, rows_per_batch=4):
    rows = [data[i : i + size] for i in range(0, len(data), size)]
    return [rows[i : i + rows_per_batch] for i in range(0, len(rows), rows_per_batch)]


class TestStitchBuffer:
    def test_a_full_length_frame_split_over_rows_stays_in_the_stitch_buffer(self):
        """A frame_length line arriving in pieces is stitched with its delimiter: frame_length + 1 bytes,
        one more than a stitch buffer of frame_length_maximum holds."""
        data = lines(FRAME_LENGTH, FRAME_LENGTH, 10)
        out, overruns, _ = run_fixed(rows_of(data, 100), fixed_config())

        assert overruns == []
        assert [len(r) for r in out] == [FRAME_LENGTH, FRAME_LENGTH, 10]

    def test_an_over_long_frame_up_to_twice_frame_length_stays_in_the_stitch_buffer(self):
        data = lines(1500, 2000, FRAME_LENGTH)
        out, overruns, _ = run_fixed(rows_of(data, 64), fixed_config())

        assert overruns == []
        assert [len(r) for r in out] == [1500, 2000, FRAME_LENGTH]

    def test_a_frame_over_twice_frame_length_is_dropped_and_the_next_one_kept(self):
        data = lines(2 * FRAME_LENGTH + 100, FRAME_LENGTH)
        out, overruns, _ = run_fixed(rows_of(data, 64), fixed_config())

        assert overruns == []
        assert [len(r) for r in out] == [FRAME_LENGTH]


class TestOutputBatch:
    def test_a_frame_longer_than_frame_length_maximum_does_not_stall_the_parser(self):
        """An untrained tuner's output batch holds 4096 bytes, or frame_length_maximum if that is more. A
        stitched frame longer than both never fit an empty batch: every call returned "full" with no frame
        decoded, forever."""
        data = lines(6000, 5)
        out, overruns, _ = run_fixed(rows_of(data, 50), fixed_config(frame_length=4096))

        assert overruns == []
        assert [len(r) for r in out] == [6000, 5]
