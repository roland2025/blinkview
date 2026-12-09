# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

"""LatestModuleValueTracker.update()'s publishing: a tick with no new rows does no work, and a
tick with new rows recycles the previously published snapshot (copying only changed modules)
instead of allocating one and copying every module - which, with tens of thousands of logcat-tag
modules, cost a third of a core at 60 Hz with nothing arriving. Recycling writes into a snapshot
that was handed out before, so the tests here also check that a snapshot a reader still holds
never changes under it. REPLAY scrubbing (build_snapshot_as_of) recycles its previous cache the
same way, checked against a fresh tracker rebuilding each position from scratch.
scripts/bench_module_value_tracker.py measures both."""

import random

import pytest

from blinkview.core import module_snapshot
from blinkview.core.module_snapshot import LatestModuleValueTracker
from blinkview.core.numpy_batch_manager import PooledLogBatch
from tests.fakes.real_registry import make_real_registry


@pytest.fixture
def registry(tmp_path):
    reg = make_real_registry(tmp_path, "module_snapshot_recycle_test", with_value_tracker=True)
    yield reg
    reg.stop()


def _append(registry, rows):
    """rows: (module, ts, level, message) tuples, logged as one batch in this order."""
    encoded = [(module, ts, level, message.encode("utf-8")) for module, ts, level, message in rows]
    batch = registry.system_ctx.array_pool.create(
        PooledLogBatch,
        len(encoded),
        sum(len(m) for *_, m in encoded),
        has_levels=True,
        has_modules=True,
        has_devices=True,
    )
    with batch:
        for module, ts, level, message in encoded:
            assert batch.insert_any(ts, ts, message, level=level, module=module.id, device=module.device.id)
        registry.central.log_pool.batch_append(batch)


def _modules(registry, count, prefix="m"):
    device = registry.id_registry.get_device("dev")
    return [device.get_module(f"{prefix}{i}") for i in range(count)]


def _count(monkeypatch, owner, name) -> list:
    """Wraps owner.name (a module function or a class's method) to append to the returned list
    on every call - a plain function, so it still binds as a method."""
    real = getattr(owner, name)
    calls = []

    def counting(*args, **kwargs):
        calls.append(None)
        return real(*args, **kwargs)

    monkeypatch.setattr(owner, name, counting)
    return calls


def _empty_slot(b, module_id) -> bool:
    """A module with no data must read as empty in full, not only by its sequence: the telemetry
    table paints its level."""
    return (int(b.levels[module_id]), int(b.lengths[module_id]), int(b.timestamps[module_id])) == (0, 0, 0)


def _assert_matches(snap, expected):
    """expected: module id -> (message, level), the last row logged for each module."""
    for module_id, (message, level) in expected.items():
        assert (snap.get_message(module_id), snap.get_level(module_id)) == (message, level), module_id


def test_update_with_no_new_rows_keeps_the_published_snapshot(registry, monkeypatch):
    tracker = registry.module_value_tracker
    (module,) = _modules(registry, 1)
    _append(registry, [(module, 1000, 1, "hello")])
    tracker.update()
    with tracker.get_snapshot() as published:
        pass

    allocate = _count(monkeypatch, LatestModuleValueTracker, "_allocate_snapshot")
    copy_all = _count(monkeypatch, module_snapshot, "nb_copy_snapshot_state")
    sync = _count(monkeypatch, module_snapshot, "nb_sync_changed_modules")
    tracker.update()
    tracker.update()

    with tracker.get_snapshot() as snap:
        assert snap is published
        assert snap.get_message(module.id) == "hello"
    assert (len(allocate), len(copy_all), len(sync)) == (0, 0, 0)


def test_update_with_a_newly_registered_module_publishes_a_snapshot_covering_it(registry):
    tracker = registry.module_value_tracker
    tracker.update()
    with tracker.get_snapshot() as before:
        old_count = before.bundle().count

    (late,) = _modules(registry, 1, prefix="late")
    tracker.update()

    with tracker.get_snapshot() as snap:
        # Its parent modules register with it.
        assert snap.bundle().count == registry.id_registry.modules_table.count > old_count
        assert snap.get_sequence(late.id) == 0


def test_update_with_new_rows_recycles_the_previous_snapshot(registry, monkeypatch):
    tracker = registry.module_value_tracker
    a, b = _modules(registry, 2)
    _append(registry, [(a, 1000, 1, "a1"), (b, 1000, 1, "b1")])
    tracker.update()
    _append(registry, [(a, 2000, 2, "a2")])
    tracker.update()  # from here on there is a spare snapshot to recycle

    allocate = _count(monkeypatch, LatestModuleValueTracker, "_allocate_snapshot")
    copy_all = _count(monkeypatch, module_snapshot, "nb_copy_snapshot_state")
    for i in range(3):
        _append(registry, [(b, 3000 + i, 3, f"b{i + 2}")])
        tracker.update()

    assert (len(allocate), len(copy_all)) == (0, 0)
    with tracker.get_snapshot() as snap:
        _assert_matches(snap, {a.id: ("a2", 2), b.id: ("b4", 3)})


def test_a_held_snapshot_never_changes_while_updates_continue(registry, monkeypatch):
    tracker = registry.module_value_tracker
    (module,) = _modules(registry, 1)
    _append(registry, [(module, 1000, 1, "v0")])
    tracker.update()
    _append(registry, [(module, 1001, 1, "v1")])
    tracker.update()

    held = tracker.get_snapshot()
    allocate = _count(monkeypatch, LatestModuleValueTracker, "_allocate_snapshot")
    for i in range(2, 6):
        _append(registry, [(module, 1000 + i, 2, f"v{i}")])
        tracker.update()
        assert held.get_message(module.id) == "v1"
        with tracker.get_snapshot() as snap:
            assert snap.get_message(module.id) == f"v{i}"

    # The held snapshot can't be recycled while it is held, so one tick allocates a replacement.
    assert len(allocate) == 1
    held.release()


def test_a_module_with_no_data_reads_empty_after_its_snapshot_is_recycled(registry):
    """Pooled arrays come back holding their last user's bytes. The tracker's first snapshot is
    recycled as the spare from the second tick on, and nb_sync_changed_modules skips a module
    whose sequence is 0 on both sides - so unless allocation zeroes it, a module that registered
    but never logged shows that leftover level."""
    from blinkview.core import dtypes
    from blinkview.ops.module_snapshot import MAX_MSG_BYTES

    array_pool = registry.system_ctx.array_pool
    poison = [
        array_pool.acquire(1024, dtype=dtype)
        for dtype in (dtypes.TS_TYPE, dtypes.SEQ_TYPE, dtypes.LEVEL_TYPE, dtypes.LEN_TYPE)
    ]
    poison.append(array_pool.acquire(1024 * MAX_MSG_BYTES, dtype=dtypes.BYTE))
    for handle in poison:
        handle.array.fill(7)
        handle.release()

    logging_module, silent = _modules(registry, 2)
    tracker = LatestModuleValueTracker(
        registry.central.log_pool, registry.id_registry.modules_table, array_pool, registry.now_ns
    )
    for i in range(3):  # the second and third ticks publish recycled snapshots
        _append(registry, [(logging_module, 1000 + i, 2, f"v{i}")])
        tracker.update()
        with tracker.get_snapshot() as snap:
            b = snap.bundle()
            assert snap.get_sequence(silent.id) == 0
            assert _empty_slot(b, silent.id)
            for module_id in range(b.count):
                assert b.sequence_ids[module_id] != 0 or _empty_slot(b, module_id), module_id


def test_reset_lets_go_of_the_spare_snapshot(registry):
    tracker = registry.module_value_tracker
    (module,) = _modules(registry, 1)
    _append(registry, [(module, 1000, 1, "a")])
    tracker.update()
    _append(registry, [(module, 2000, 1, "b")])
    tracker.update()
    spare = tracker._spare_snapshot
    assert spare is not None

    tracker.reset()

    assert tracker._spare_snapshot is None
    with pytest.raises(RuntimeError):
        spare.retain()  # its last reference is gone: it went back to the pool


def test_streaming_with_held_snapshots_and_capacity_growth_matches_a_reference(registry):
    """Random ticks - some with no rows, some with many - while readers hold snapshots across
    ticks and, halfway, more modules register than the snapshot has room for. After every tick
    the published snapshot must hold each module's last row, and every held snapshot must still
    hold what was published when it was taken."""
    tracker = registry.module_value_tracker
    rng = random.Random(7)
    modules = _modules(registry, 40)
    with tracker.get_snapshot() as first:
        initial_capacity = first.bundle().capacity

    expected = {}  # module id -> (message, level) of its last logged row
    held = []  # (snapshot, what was published when it was taken)
    ts = 1000
    grew = False

    for tick in range(160):
        if tick == 80:
            modules += _modules(registry, initial_capacity + 10, prefix="grow")
            grew = True

        if rng.random() > 0.3:
            rows = []
            for _ in range(rng.randint(1, 30)):
                module = rng.choice(modules)
                ts += 1
                level = rng.randint(0, 5)
                message = f"{module.name}@{ts}"
                rows.append((module, ts, level, message))
                expected[module.id] = (message, level)
            _append(registry, rows)

        tracker.update()

        with tracker.get_snapshot() as snap:
            _assert_matches(snap, expected)

        if rng.random() < 0.2:
            held.append((tracker.get_snapshot(), dict(expected)))
        for entry in list(held):
            snapshot, published = entry
            _assert_matches(snapshot, published)
            if rng.random() < 0.3:
                snapshot.release()
                held.remove(entry)

    for snapshot, _ in held:
        snapshot.release()
    assert grew
    with tracker.get_snapshot() as snap:
        assert snap.bundle().capacity > initial_capacity


# --- REPLAY scrubbing: build_snapshot_as_of recycles its previous cache the same way ----------


def _history(registry, modules, rows, rng, first_ts=1000):
    """rows rows over the given modules, one ts apart; returns the last ts."""
    batch_rows = []
    ts = first_ts
    for _ in range(rows):
        module = rng.choice(modules)
        batch_rows.append((module, ts, rng.randint(1, 5), f"{module.name}@{ts}"))
        ts += 1
    _append(registry, batch_rows)
    return ts - 1


def _as_of_dict(snap, count):
    """module id -> (ts, seq, level, message), every module of `count`; seq 0 must read empty."""
    b = snap.bundle()
    result = {}
    for module_id in range(count):
        seq = int(b.sequence_ids[module_id])
        if seq == 0:
            assert _empty_slot(b, module_id), module_id
            result[module_id] = None
        else:
            result[module_id] = (
                int(b.timestamps[module_id]),
                seq,
                int(b.levels[module_id]),
                snap.get_message(module_id),
            )
    return result


def _fresh_as_of(registry, ts, count):
    fresh = LatestModuleValueTracker(
        registry.central.log_pool, registry.id_registry.modules_table, registry.system_ctx.array_pool, registry.now_ns
    )
    with fresh.build_snapshot_as_of(ts) as snap:
        return _as_of_dict(snap, count)


def test_scrubbing_recycles_the_previous_replay_snapshot(registry, monkeypatch):
    tracker = registry.module_value_tracker
    last_ts = _history(registry, _modules(registry, 10), 200, random.Random(1))
    tracker.update()
    tracker.build_snapshot_as_of(last_ts // 2).release()
    tracker.build_snapshot_as_of(last_ts // 2 + 10).release()  # from here on there is a spare

    allocate = _count(monkeypatch, LatestModuleValueTracker, "_allocate_snapshot")
    copy_all = _count(monkeypatch, module_snapshot, "nb_copy_snapshot_state")
    for ts in (last_ts // 2 + 20, last_ts // 2 - 50, 1000, last_ts):
        tracker.build_snapshot_as_of(ts).release()

    assert (len(allocate), len(copy_all)) == (0, 0)


def test_a_held_replay_snapshot_never_changes_while_scrubbing(registry, monkeypatch):
    tracker = registry.module_value_tracker
    last_ts = _history(registry, _modules(registry, 10), 200, random.Random(2))
    tracker.update()
    count = registry.id_registry.modules_table.count

    held = tracker.build_snapshot_as_of(1050)
    expected = _as_of_dict(held, count)
    tracker.build_snapshot_as_of(1100).release()

    allocate = _count(monkeypatch, LatestModuleValueTracker, "_allocate_snapshot")
    for ts in (1150, 1020, last_ts, 1050 + 1, 1000):
        tracker.build_snapshot_as_of(ts).release()
        assert _as_of_dict(held, count) == expected

    # The held snapshot can't be recycled while it is held, so one call allocates a replacement.
    assert len(allocate) == 1
    held.release()


def test_reset_lets_go_of_the_replay_spare(registry):
    tracker = registry.module_value_tracker
    _history(registry, _modules(registry, 3), 20, random.Random(3))
    tracker.build_snapshot_as_of(1005).release()
    tracker.build_snapshot_as_of(1010).release()
    spare = tracker._scrub_spare
    assert spare is not None

    tracker.reset()

    assert tracker._scrub_spare is None
    with pytest.raises(RuntimeError):
        spare.retain()


def test_random_scrubbing_matches_a_from_scratch_rebuild(registry):
    """Small and large steps both ways, repeats, positions outside the history, and - halfway -
    new modules and new rows arriving, as in LIVE ingestion while another window scrubs. Every
    position must match a fresh tracker rebuilding it with no cache."""
    tracker = registry.module_value_tracker
    rng = random.Random(11)
    modules = _modules(registry, 30)
    last_ts = _history(registry, modules, 600, rng)
    tracker.update()

    ts = 1300
    for step in range(120):
        if step == 60:
            modules += _modules(registry, 15, prefix="late")
            last_ts = _history(registry, modules, 200, rng, first_ts=last_ts + 1)
            tracker.update()

        roll = rng.random()
        if roll < 0.35:
            ts += rng.randint(1, 15)
        elif roll < 0.65:
            ts -= rng.randint(1, 15)
        elif roll < 0.75:
            pass  # same position again
        else:
            ts = rng.randint(900, last_ts + 100)

        count = registry.id_registry.modules_table.count
        with tracker.build_snapshot_as_of(ts) as snap:
            assert _as_of_dict(snap, count) == _fresh_as_of(registry, ts, count), (step, ts)


# --- review follow-ups: coverage after the idle early return, cleanup on errors ---------------


def test_an_idle_tick_advances_coverage_past_a_row_that_raced_the_last_scan(registry, monkeypatch):
    """A row landing between update()'s bounds read and its end_seq read is scanned, but coverage
    is set to the bounds read before it. Once rows stop, only idle ticks follow; they must still
    advance coverage, or REPLAY scrubs past that row never get the confirmed-absent shortcut."""
    from blinkview.core.numpy_log import CircularLogPool

    tracker = registry.module_value_tracker
    (module,) = _modules(registry, 1)
    _append(registry, [(module, 1000, 1, "a")])
    tracker.update()

    real_bounds = CircularLogPool.get_time_bounds
    race = []

    def bounds_then_a_row(pool):
        bounds = real_bounds(pool)
        if race:
            race.pop()
            _append(registry, [(module, 5000, 1, "raced")])
        return bounds

    monkeypatch.setattr(CircularLogPool, "get_time_bounds", bounds_then_a_row)
    race.append(None)
    tracker.update()  # scans the raced row, but coverage comes from the bounds read before it
    assert tracker._first_seen_coverage_ts < 5000
    with tracker.get_snapshot() as snap:
        assert snap.get_message(module.id) == "raced"

    tracker.update()  # no new rows

    assert tracker._first_seen_coverage_ts >= 5000


def _raise_once(monkeypatch, name):
    real = getattr(module_snapshot, name)
    armed = [True]

    def failing(*args, **kwargs):
        if armed:
            armed.pop()
            raise RuntimeError("injected")
        return real(*args, **kwargs)

    monkeypatch.setattr(module_snapshot, name, failing)


def test_an_error_mid_update_releases_the_recycled_snapshot(registry, monkeypatch):
    tracker = registry.module_value_tracker
    (module,) = _modules(registry, 1)
    for i in range(2):
        _append(registry, [(module, 1000 + i, 1, f"v{i}")])
        tracker.update()
    spare = tracker._spare_snapshot
    _append(registry, [(module, 2000, 2, "after")])
    _raise_once(monkeypatch, "nb_update_master_arrays_reverse")

    with pytest.raises(RuntimeError, match="injected"):
        tracker.update()

    with pytest.raises(RuntimeError):
        spare.retain()  # back in the pool, not dropped
    with tracker.get_snapshot() as snap:
        assert snap.get_message(module.id) == "v1"  # the published snapshot is untouched
    tracker.update()
    with tracker.get_snapshot() as snap:
        assert snap.get_message(module.id) == "after"


def test_an_error_mid_scrub_releases_the_recycled_snapshot(registry, monkeypatch):
    tracker = registry.module_value_tracker
    _history(registry, _modules(registry, 5), 100, random.Random(4))
    tracker.update()
    tracker.build_snapshot_as_of(1020).release()
    tracker.build_snapshot_as_of(1040).release()
    spare = tracker._scrub_spare
    _raise_once(monkeypatch, "nb_sync_changed_modules")

    with pytest.raises(RuntimeError, match="injected"):
        tracker.build_snapshot_as_of(1060)

    with pytest.raises(RuntimeError):
        spare.retain()
    count = registry.id_registry.modules_table.count
    with tracker.build_snapshot_as_of(1060) as snap:
        assert _as_of_dict(snap, count) == _fresh_as_of(registry, 1060, count)


def test_the_replay_tick_frees_the_cache_once_the_clock_leaves_replay(tmp_path):
    registry = make_real_registry(tmp_path, "replay_cache_drop_test", with_value_tracker=True)
    try:
        tracker = registry.module_value_tracker
        (module,) = _modules(registry, 1)
        _append(registry, [(module, 1000, 1, "first"), (module, 5000, 2, "second")])
        tracker.update()
        clock = registry.playback_clock
        clock.tick(registry.now_ns())
        clock.enter_replay(clock.bounds_min_ns + 2000)
        registry._tick_replay_snapshot()
        clock.seek(clock.bounds_min_ns + 2500)
        registry._tick_replay_snapshot()
        held = [tracker._scrub_cache, tracker._scrub_spare]
        assert all(s is not None for s in held)

        clock.go_live()
        registry._tick_replay_snapshot()

        assert (tracker._scrub_cache, tracker._scrub_spare) == (None, None)
        for snap in held:
            with pytest.raises(RuntimeError):
                snap.retain()
        with tracker.get_replay_snapshot() as snap:
            assert snap.get_message(module.id) == "second"  # falls back to the live snapshot

        clock.enter_replay(clock.bounds_min_ns + 2000)
        registry._tick_replay_snapshot()
        with tracker.get_replay_snapshot() as snap:
            assert snap.get_message(module.id) == "first"
    finally:
        registry.stop()
