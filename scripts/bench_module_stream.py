# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Manual benchmark of the module_stream source's per-batch work (io/module_stream.py). Run it by
hand; it is not part of the test suite:

    uv run scripts/bench_module_stream.py

For each input batch - shaped like a frame pipeline's output, with levels, modules, devices,
pids and tids - it times what ModuleStreamReader._feed does with it: one nb_stream_module call
and note_appended_rows, into an output batch that is emptied before each input batch and is big
enough for all of it (the BatchFeeder hand-on is left out).

The scenarios vary how much of the input is the streamed module (0 % to 100 %), the input batch's
row count and its messages' format. Each sample runs every input batch of its scenario once; 15
rounds, scenarios reshuffled every round, after an untimed warm round; the median is reported.
Throughput is input rows and input message bytes per second. Per call there is a fixed ~7 us of
Numba dispatch for the two LogBundle arguments, which dominates small batches. With
BLINKVIEW_DISABLE_NUMBA=1 the kernel runs as plain Python and the numbers only show how slow
that is."""

import gc
import platform
import random
import statistics
import time

import numba
import numpy as np

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.ops.constants import CHAR_LF
from blinkview.ops.module_stream import FORMAT_ASCII, FORMAT_HEX, NO_DELIMITER, nb_stream_module

ROUNDS = 15
BATCHES_PER_SAMPLE = 20
MODULE_COUNT = 64
TARGET_MODULE_ID = 7  # any id of the MODULE_COUNT; the others are other tags of the same device

# (label, rows per input batch, share of rows in the streamed module, input format)
SCENARIOS = [
    ("1000 rows,   0 % match", 1000, 0.0, FORMAT_ASCII),
    ("1000 rows,   1 % match", 1000, 0.01, FORMAT_ASCII),
    ("1000 rows,  10 % match", 1000, 0.10, FORMAT_ASCII),
    ("1000 rows,  50 % match", 1000, 0.50, FORMAT_ASCII),
    ("1000 rows, 100 % match", 1000, 1.0, FORMAT_ASCII),
    ("  50 rows,  10 % match", 50, 0.10, FORMAT_ASCII),
    ("  50 rows, 100 % match", 50, 1.0, FORMAT_ASCII),
    ("8000 rows,  10 % match", 8000, 0.10, FORMAT_ASCII),
    ("1000 rows,  10 % hex", 1000, 0.10, FORMAT_HEX),
    ("1000 rows, 100 % hex", 1000, 1.0, FORMAT_HEX),
]


def make_input(pool, rng: random.Random, rows: int, share: float, input_format: int) -> PooledLogBatch:
    """A frame pipeline's output batch: messages of 40-160 bytes (hex: 16-64 bytes as 'xx ' text)."""
    messages = []
    for _ in range(rows):
        if input_format == FORMAT_HEX:
            messages.append(" ".join(f"{rng.randrange(256):02x}" for _ in range(rng.randint(16, 64))).encode())
        else:
            messages.append(bytes(rng.randint(32, 126) for _ in range(rng.randint(40, 160))))
    batch = pool.create(
        PooledLogBatch,
        rows,
        sum(map(len, messages)),
        has_levels=True,
        has_modules=True,
        has_devices=True,
        has_pids=True,
        has_tids=True,
    )
    others = [m for m in range(MODULE_COUNT) if m != TARGET_MODULE_ID]
    for n, msg in enumerate(messages):
        module = TARGET_MODULE_ID if rng.random() < share else rng.choice(others)
        assert batch.insert(n, n, msg, level=3, module=module, device=1, pid=100, tid=101)
    return batch


def make_sample(bundles, out, input_format: int, delimiter: int):
    def sample():
        clear = out.clear
        note = out.note_appended_rows
        out_bundle = out.bundle
        start = time.perf_counter()
        for in_b in bundles:
            clear()
            _, written = nb_stream_module(in_b, 0, TARGET_MODULE_ID, out_bundle, input_format, delimiter, False)
            note(written)
        return time.perf_counter() - start

    return sample


def main():
    pool = NumpyArrayPool()
    rng = random.Random(1)

    cells = {}  # scenario -> sample function
    sizes = {}  # scenario -> (input rows, input message bytes) per sample
    for label, rows, share, input_format in SCENARIOS:
        batches = [make_input(pool, rng, rows, share, input_format) for _ in range(BATCHES_PER_SAMPLE)]
        out = pool.create(PooledLogBatch, rows, int(max(b.msg_cursor for b in batches)) + 2 * rows)
        delimiter = NO_DELIMITER if input_format == FORMAT_HEX else CHAR_LF
        cells[label] = make_sample([b.bundle for b in batches], out, input_format, delimiter)
        sizes[label] = (rows * BATCHES_PER_SAMPLE, sum(int(b.msg_cursor) for b in batches))

    keys = list(cells)
    for key in keys:  # warm round, untimed
        cells[key]()
    samples = {key: [] for key in keys}
    order_rng = random.Random(2)
    gc.disable()
    try:
        for _ in range(ROUNDS):
            order_rng.shuffle(keys)
            for key in keys:
                samples[key].append(cells[key]())
    finally:
        gc.enable()

    print(
        f"Python {platform.python_version()}, numba {numba.__version__}, numpy {np.__version__}, {platform.processor()}"
    )
    print(f"{BATCHES_PER_SAMPLE} input batches per sample, median of {ROUNDS} rounds\n")
    header = f"{'scenario':<24} | {'ns/row':>8} | {'us/batch':>8} | {'M rows/s':>8} | {'MB/s':>8}"
    print(header)
    print("-" * len(header))
    for label, *_ in SCENARIOS:
        in_rows, in_bytes = sizes[label]
        t = statistics.median(samples[label])
        print(
            f"{label:<24} | {t / in_rows * 1e9:>8.1f} | {t / BATCHES_PER_SAMPLE * 1e6:>8.1f} | "
            f"{in_rows / t / 1e6:>8.1f} | {in_bytes / t / 1e6:>8.0f}"
        )


if __name__ == "__main__":
    main()
