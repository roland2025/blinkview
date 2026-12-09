# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""Manual benchmark of LatestModuleValueTracker (core/module_snapshot.py), which keeps the latest
message per module for the telemetry views. Run it by hand; it is not part of the test suite:

    uv run scripts/bench_module_value_tracker.py [live|replay|both] [modules]

The cost that matters is per tick with many modules: an ADB logcat session registers a module per
tag, and one left running for a day had 8,355 of them and spent a third of a core in update()
with no new rows arriving. The default here is 30,000 modules.

live - update(), which the registry runs at 60 Hz. Every module is primed with one message. Each
scenario appends its tick's rows to the log pool (untimed), then times one update() call. Every
6th tick a reader takes and releases a snapshot, as the telemetry table does at ~10 Hz. After the
timed rounds every module's message in the published snapshot is checked against the last row
appended for it.

replay - update_replay(ts), which Registry._tick_replay_snapshot runs at 10 Hz while the playback
clock is in REPLAY, on a pool holding REPLAY_SECONDS of history at REPLAY_RATE rows/s spread over
all modules. Each scenario moves the playhead its own way from the middle of that history and
times one call per position. Afterwards build_snapshot_as_of() is checked at random positions -
each answered incrementally from the previous one, as scrubbing does - against a fresh tracker
that rebuilds the same position from scratch.

TICKS timed ticks per scenario per round, ROUNDS rounds with the scenarios reshuffled, after
WARM_TICKS untimed ticks each. Reported: median and 95th percentile per tick, and the share of one
core that tick costs at its rate (mean x rate)."""

import gc
import platform
import random
import statistics
import sys
import time

import numba
import numpy as np

from blinkview.core.array_pool import NumpyArrayPool
from blinkview.core.id_registry.tables import IndexedStringTable
from blinkview.core.module_snapshot import LatestModuleValueTracker
from blinkview.core.numpy_batch_manager import PooledLogBatch
from blinkview.core.numpy_log import CircularLogPool

DEFAULT_MODULES = 30_000
TICKS = 120
WARM_TICKS = 10
ROUNDS = 3
BATCHES_PER_SCENARIO = 8  # distinct pre-built batches, appended in turn
READER_EVERY = 6  # ticks; 60 Hz / 6 = the telemetry table's ~10 Hz
LIVE_HZ = 60
REPLAY_HZ = 10

# (label, rows per tick, modules the rows are drawn from: None = all of them)
LIVE_SCENARIOS = [
    ("idle", 0, None),
    ("trickle: 1 row", 1, 1),
    ("8 hot modules: 200 rows", 200, 8),
    ("broad: 200 rows", 200, None),
    ("firehose: 5000 rows", 5000, None),
]

REPLAY_SECONDS = 120
REPLAY_RATE = 5000  # rows/s of history, ~20 rows per module over the whole of it
REPLAY_CHECKS = 30
S = 1_000_000_000

# (label, playhead step per tick in ns: None = a random position, window of the history the
# playhead starts in the middle of and wraps around in, as fractions of it). Near the end most
# modules' latest-ever row is already behind the playhead.
REPLAY_SCENARIOS = [
    ("paused", 0, (0.0, 1.0)),
    ("play 1x", S // REPLAY_HZ, (0.0, 1.0)),
    ("play 10x", S, (0.0, 1.0)),
    ("step back 100 ms", -S // REPLAY_HZ, (0.0, 1.0)),
    ("random jumps", None, (0.0, 1.0)),
    ("play 1x, last 5 % of it", S // REPLAY_HZ, (0.95, 1.0)),
]


def random_message(rng: random.Random) -> bytes:
    return bytes(rng.randint(32, 126) for _ in range(rng.randint(30, 120)))


def build(modules: int, max_pieces: int):
    array_pool = NumpyArrayPool(max_bytes=64 * 1024 * 1024)  # what Registry gives the app
    log_pool = CircularLogPool(array_pool, max_pieces=max_pieces, final_buffer_bytes=8 * 1024 * 1024)
    table = IndexedStringTable()
    for module_id in range(modules):
        table.register_name(module_id, f"tag_{module_id}")
    tracker = LatestModuleValueTracker(log_pool, table, array_pool, time.time_ns)
    return array_pool, log_pool, table, tracker


def append_rows(array_pool, log_pool, rows):
    """rows: (ts, module, message) tuples, logged in batches in this order."""
    chunk = 10_000
    for first in range(0, len(rows), chunk):
        part = rows[first : first + chunk]
        batch = array_pool.create(
            PooledLogBatch,
            len(part),
            sum(len(msg) for _, _, msg in part),
            has_levels=True,
            has_modules=True,
            has_devices=True,
        )
        with batch:
            for ts, module, msg in part:
                assert batch.insert(ts, ts, msg, level=3, module=module, device=1)
            log_pool.batch_append(batch)


def timing_row(label: str, rate_label: str, timings: list, hz: int) -> str:
    t = sorted(timings)
    median = statistics.median(t) / 1e3
    p95 = t[int(len(t) * 0.95) - 1] / 1e3
    core = statistics.fmean(t) / 1e9 * hz * 100
    return f"{label:<26} | {rate_label:>12} | {median:>9.1f} | {p95:>8.1f} | {core:>9.2f}%"


def timed_rounds(scenarios: list[str], run, timings: dict):
    """run(label, ticks, timings or None) - warm each scenario, then ROUNDS reshuffled rounds."""
    for label in scenarios:
        run(label, WARM_TICKS, None)
    order = list(scenarios)
    order_rng = random.Random(2)
    gc.collect()
    gc.disable()
    try:
        for _ in range(ROUNDS):
            order_rng.shuffle(order)
            for label in order:
                run(label, TICKS, timings[label])
    finally:
        gc.enable()


# --- live -------------------------------------------------------------------------------------


class Feed:
    """A live scenario's pre-built batches and, per batch, the last message it holds for each
    module - appending a batch moves those into the expected-state map."""

    def __init__(self, pool: NumpyArrayPool, rng: random.Random, rows: int, module_ids: list[int]):
        self.batches = []
        self.last_by_module = []
        for _ in range(BATCHES_PER_SCENARIO if rows else 0):
            messages = [random_message(rng) for _ in range(rows)]
            batch = pool.create(
                PooledLogBatch, rows, sum(map(len, messages)), has_levels=True, has_modules=True, has_devices=True
            )
            last = {}
            for n, msg in enumerate(messages):
                module = rng.choice(module_ids)
                assert batch.insert(n, n, msg, level=3, module=module, device=1)
                last[module] = msg
            self.batches.append(batch)
            self.last_by_module.append(last)
        self._next = 0

    def append(self, log_pool: CircularLogPool, expected: dict[int, bytes]):
        if not self.batches:
            return
        i = self._next
        self._next = (i + 1) % len(self.batches)
        log_pool.batch_append(self.batches[i])
        expected.update(self.last_by_module[i])


def bench_live(modules: int):
    rng = random.Random(1)
    array_pool, log_pool, _, tracker = build(modules, max_pieces=8)

    expected = {}
    primer = [(module, module, random_message(rng)) for module in range(modules)]
    append_rows(array_pool, log_pool, primer)
    expected.update((module, msg) for _, module, msg in primer)
    tracker.update()
    tracker.update()

    all_ids = list(range(modules))
    feeds = {}
    for label, rows, spread in LIVE_SCENARIOS:
        ids = all_ids if spread is None else rng.sample(all_ids, spread)
        feeds[label] = Feed(array_pool, rng, rows, ids)

    def run(label, ticks, timings):
        feed = feeds[label]
        for tick in range(ticks):
            feed.append(log_pool, expected)
            start = time.perf_counter_ns()
            tracker.update()
            elapsed = time.perf_counter_ns() - start
            if timings is not None:
                timings.append(elapsed)
            if tick % READER_EVERY == 0:
                with tracker.get_snapshot() as snap:
                    snap.get_sequence(0)

    timings = {label: [] for label in feeds}
    timed_rounds(list(feeds), run, timings)

    wrong = 0
    with tracker.get_snapshot() as snap:
        for module, msg in expected.items():
            if snap.get_message(module).encode() != msg:
                wrong += 1

    print(f"\nlive: update() at {LIVE_HZ} Hz, {modules} modules, {TICKS} ticks x {ROUNDS} rounds per scenario\n")
    header = f"{'scenario':<26} | {'rows/s':>12} | {'median us':>9} | {'p95 us':>8} | {'core':>10}"
    print(header)
    print("-" * len(header))
    for label, rows, _ in LIVE_SCENARIOS:
        print(timing_row(label, f"{rows * LIVE_HZ:,}", timings[label], LIVE_HZ))
    print(f"\nmodules with a wrong published message: {wrong} of {len(expected)}")


# --- replay -----------------------------------------------------------------------------------


def snapshot_mismatches(snap, reference, modules: int) -> int:
    """Modules whose (sequence, message) differ between two snapshots of the same position."""
    seqs = snap.bundle().sequence_ids[:modules]
    ref_seqs = reference.bundle().sequence_ids[:modules]
    wrong = int(np.count_nonzero(seqs != ref_seqs))
    for module in np.nonzero(seqs == ref_seqs)[0]:
        if ref_seqs[module] and snap.get_message(int(module)) != reference.get_message(int(module)):
            wrong += 1
    return wrong


def bench_replay(modules: int):
    rng = random.Random(3)
    rows_total = REPLAY_SECONDS * REPLAY_RATE
    array_pool, log_pool, table, tracker = build(modules, max_pieces=64)

    messages = [random_message(rng) for _ in range(2000)]
    t0 = 1_700_000_000 * S
    step = S // REPLAY_RATE
    rows = [(t0 + i * step, rng.randrange(modules), messages[rng.randrange(len(messages))]) for i in range(rows_total)]
    append_rows(array_pool, log_pool, rows)
    first_ts, last_ts = t0, t0 + (rows_total - 1) * step
    # The live tracker has seen the whole history, as it has after a replay session loads.
    tracker.update()

    positions = {}  # label -> current playhead
    pos_rng = random.Random(4)

    span = last_ts - first_ts
    scenarios = {label: (stride, window) for label, stride, window in REPLAY_SCENARIOS}

    def run(label, ticks, timings):
        stride, (low, high) = scenarios[label]
        lo, hi = first_ts + int(span * low), first_ts + int(span * high)
        ts = positions.get(label, (lo + hi) // 2)
        for _ in range(ticks):
            if stride is None:
                ts = pos_rng.randrange(lo, hi)
            else:
                ts += stride
                if not lo <= ts <= hi:  # wrap, to keep moving within the window
                    ts = lo if stride > 0 else hi
            start = time.perf_counter_ns()
            tracker.update_replay(ts)
            elapsed = time.perf_counter_ns() - start
            if timings is not None:
                timings.append(elapsed)
        positions[label] = ts

    timings = {label: [] for label in scenarios}
    timed_rounds(list(scenarios), run, timings)

    wrong = 0
    check_rng = random.Random(5)
    for _ in range(REPLAY_CHECKS):
        ts = check_rng.randrange(first_ts - S, last_ts + S)
        fresh = LatestModuleValueTracker(log_pool, table, array_pool, time.time_ns)
        with tracker.build_snapshot_as_of(ts) as snap, fresh.build_snapshot_as_of(ts) as reference:
            wrong += snapshot_mismatches(snap, reference, modules)

    print(
        f"\nreplay: update_replay() at {REPLAY_HZ} Hz, {modules} modules, {rows_total:,} rows over "
        f"{REPLAY_SECONDS} s, {TICKS} ticks x {ROUNDS} rounds per scenario\n"
    )
    header = f"{'scenario':<26} | {'step':>12} | {'median us':>9} | {'p95 us':>8} | {'core':>10}"
    print(header)
    print("-" * len(header))
    for label, stride, _ in REPLAY_SCENARIOS:
        step_label = "random" if stride is None else f"{stride / 1e6:+,.0f} ms"
        print(timing_row(label, step_label, timings[label], REPLAY_HZ))
    print(f"\nmodule values differing from a from-scratch rebuild, over {REPLAY_CHECKS} positions: {wrong}")


def main():
    args = sys.argv[1:]
    mode = args.pop(0) if args and args[0] in ("live", "replay", "both") else "both"
    modules = int(args[0]) if args else DEFAULT_MODULES

    print(
        f"Python {platform.python_version()}, numba {numba.__version__}, numpy {np.__version__}, {platform.processor()}"
    )
    if mode in ("live", "both"):
        bench_live(modules)
    if mode in ("replay", "both"):
        bench_replay(modules)


if __name__ == "__main__":
    main()
