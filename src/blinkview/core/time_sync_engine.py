# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from typing import TYPE_CHECKING

import numpy as np

from blinkview.core import dtypes
from blinkview.core.dtypes import SEQ_NONE
from blinkview.core.types.parsing import SyncState, create_default_sync
from blinkview.core.warmup_registry import register_warmup
from blinkview.ops.blinksync import KEY_BOOT, KEY_MONO, KEY_SEQ, PONG_PREFIX, nb_find_and_parse_next_pong
from blinkview.ops.segments import nb_find_next_module_index, nb_find_next_module_match
from blinkview.ops.timesync import (
    IDX_ARRAY_LENGTH,
    IDX_ASYM_RATIO,
    IDX_BEST_RTT,
    IDX_GATED_RUN,
    IDX_LAST_MEAN,
    IDX_LAST_STD,
    IDX_RTT_PTR,
    IDX_SAMPLE_COUNT,
    IDX_SKIPS,
    IDX_TOTAL_COUNT,
    EngineState,
    nb_sync_kernel,
)
from blinkview.utils.dev_mode import dev_print

if TYPE_CHECKING:
    from blinkview.core.warmup import NumbaWarmupHelper


# The time syncers' `asymmetry_ratio` setting (configuration_property keyword arguments), read by
# TimeSyncEngine.set_asymmetry. Millionths: 0 would mean "not set" to nb_sync_kernel (it takes 50% then),
# hence the minimum of 1.
# The syncer's own `enabled` sits in the pipeline editor right under the pipeline's `enabled`;
# both read "Enabled" otherwise, and the pipeline's is the one users tick.
SYNC_ENABLED_OVERRIDE = dict(
    title="Sync clocks",
    description=(
        "Ping the device and map its clock onto this PC's, so its rows line up in time with the "
        "other sources. The pipeline's own Enabled, above, does not turn this on."
    ),
)

ASYMMETRY_RATIO_PROPERTY = dict(
    type="integer",
    title="Asymmetry ratio",
    description=(
        "Where in the ping's round trip the device read its clock, in millionths of the round trip: "
        "500000 = halfway (the host-to-device and device-to-host delays are equal), lower = earlier "
        "(the ping reaches the device faster than the pong comes back)."
    ),
    required=True,
    default=500_000,
    minimum=1,
    maximum=1_000_000,
    ui_order=41,
)


class TimeSyncEngine:
    __slots__ = ("sync", "engine", "logger", "logger_ref", "logger_sync", "logger_skipped", "anchor_is_boot")

    def __init__(self, sync_state: SyncState, anchor_is_boot: bool = False, logger=None):
        self.sync = sync_state
        self.anchor_is_boot = anchor_is_boot
        self.logger = logger
        # Create child logger only if parent exists
        self.logger_sync = logger.child("sync") if logger else None
        # Skipped pongs get their own module, like accepted ones: a plot of the parent module also drew the
        # syncer's numeric status lines (asymmetry_ratio=500000) as RTTs.
        self.logger_skipped = logger.child("skipped") if logger else None

        # self.logger_ref = logger.child("ref") if logger else None

        scalars = np.zeros(IDX_ARRAY_LENGTH, dtype=np.int64)
        scalars[IDX_BEST_RTT] = np.iinfo(np.int64).max

        self.engine = EngineState(
            scalars=scalars, ppb_hist=np.zeros(15, dtype=np.int64), rtt_hist=np.zeros(50, dtype=np.uint64)
        )

    def set_asymmetry(self, val):
        """`val`: millionths of the round trip (ASYMMETRY_RATIO_PROPERTY). Clamped to 1..1_000_000 here, as the
        config check does not look inside a pipeline's `time_sync`; 0 would read as "not set" (50%)."""
        self.engine.scalars[IDX_ASYM_RATIO] = max(1, min(1_000_000, int(val)))

    def feed(self, pc_tx: int, phone_mono: int, phone_boot: int, pc_rx: int) -> bool:
        # Pass phone_boot to the kernel
        sync = self.sync
        success, quality, mean_ms, stddev_ms = nb_sync_kernel(
            pc_tx, phone_mono, phone_boot, pc_rx, self.engine, sync, self.anchor_is_boot
        )

        if success:
            # One RTT in the window (a cold start, or the first pong after soft_reset) gives std=0, mean=that RTT
            # and a quality docked for the short window: no statistic yet, so the line is left out.
            if (log_s := self.logger_sync) and self.engine.scalars[IDX_TOTAL_COUNT] >= 2:
                idx = self.sync.active_idx[0]
                rtt_ms = (pc_rx - pc_tx) / 1e6
                drift = sync.drift_m[idx] / sync.drift_d[idx]

                log_s.debug(
                    "rtt=%.3fms drift=%.9f q=%.3f mean=%.3fms, std=%.3fms",
                    rtt_ms,
                    drift,
                    quality,
                    mean_ms,
                    stddev_ms,
                )

                # ref_time = sync.ref_time[idx]
                # offset = sync.offset[idx]
                # self.logger_ref.info(f"ref={ref_time} offset={offset}")
        else:
            if log := self.logger_skipped:
                log.debug(
                    "Skipped jittery pong. rtt=%s q=%.3f (mean=%.3fms, std=%.3fms)",
                    (pc_rx - pc_tx) / 1e6,
                    quality,
                    mean_ms,
                    stddev_ms,
                )

        return success

    def soft_reset(self):
        """Clears network jitter history but RETAINS hardware clock drift (PPB) memory."""
        sc = self.engine.scalars
        sc[IDX_SAMPLE_COUNT] = 0
        sc[IDX_BEST_RTT] = np.iinfo(np.int64).max
        sc[IDX_TOTAL_COUNT] = 0
        sc[IDX_RTT_PTR] = 0
        sc[IDX_SKIPS] = 0
        sc[IDX_LAST_MEAN] = 0
        sc[IDX_LAST_STD] = 0
        sc[IDX_GATED_RUN] = 0
        # The published model stays in force: rows keep their synced stamps across the restart, and nb_sync_kernel
        # moves it again once a few new RTTs show which pongs are typical. Clearing `enabled` made the next pong
        # "the first ever" and snapped the model to it, whatever its RTT.

        if log := self.logger:
            log.info("Network RTT history cleared for warm-start. Clock anchors retained.")

    @staticmethod
    @register_warmup
    def warmup(helper: "NumbaWarmupHelper"):
        """Triggers compilation for the TimeSyncEngine (nb_sync_kernel via feed/soft_reset) and
        the module-lookup kernels used alongside timesync projection. Requires data in the pool,
        provided by NumbaWarmupHelper.exercise_logging_kernels()."""
        dev_print("[Warmup] TimeSyncEngine ...")

        now_ns = helper.time_ns()
        sync_state = create_default_sync(now_ns, start_enabled=True)
        engine = TimeSyncEngine(sync_state)

        mock_pc_tx = now_ns
        mock_phone_mono = 1_000_000_000  # 1 second uptime
        mock_pc_rx = now_ns + 30_000_000  # 30ms RTT

        # Ping 1: Initial anchor
        engine.feed(mock_pc_tx, mock_phone_mono, mock_phone_mono, mock_pc_rx)

        # Ping 2: Jitter check and drift accumulation
        engine.feed(
            mock_pc_tx + 1_000_000_000,
            mock_phone_mono + 1_000_000_000,
            mock_phone_mono + 1_000_000_000,
            mock_pc_rx + 1_000_000_000,
        )

        engine.soft_reset()

        with helper.log_pool.get_snapshot() as segments:
            for segment in segments:
                b = segment.bundle
                nb_find_next_module_match(b, dtypes.ID_TYPE(helper.warmup_mod.id), SEQ_NONE)
                nb_find_next_module_index(b, dtypes.ID_TYPE(helper.warmup_mod.id), dtypes.SEQ_TYPE(SEQ_NONE))
                # the time syncers' pong lookup, with the same argument types they pass
                nb_find_and_parse_next_pong(
                    b,
                    dtypes.ID_TYPE(helper.warmup_mod.id),
                    dtypes.SEQ_TYPE(SEQ_NONE),
                    PONG_PREFIX,
                    KEY_SEQ,
                    KEY_MONO,
                    KEY_BOOT,
                )
                break

        dev_print("[Warmup] TimeSyncEngine ... done")
