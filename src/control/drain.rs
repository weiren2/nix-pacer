use crate::config::policy::QuietGateConfig;
use crate::types::{DeferReason, DrainTarget, DrvPath, ScheduleMode, SystemSnapshot};

pub const DEFAULT_GIANT_WAIT_SEC: f64 = 60.0;

/// Highest-priority ready compute job evaluated for anti-starvation drain reservation.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct TopReadyJob<'a> {
    pub drv_path: &'a DrvPath,
    pub min_mem_bytes: u64,
    pub force_solo: bool,
}

/// Coordinates exclusive drain barriers (`DrainTarget::Exclusive`) and anti-starvation
/// reservations (`DrainTarget::ReservedGiant`, RAM-blocked giants and critical-path `force_solo`
/// retries) under one unified `DrainTarget` state machine with a fast host-normalized `quietGate`.
#[derive(Clone, Debug)]
pub struct DrainController {
    quiet_gate: QuietGateConfig,
    giant_wait_sec: f64,
    target: DrainTarget,
    reserved_is_force_solo: bool,
    quiet_wait_since: Option<f64>,
    giant_blocked_since: Option<(DrvPath, f64)>,
}

impl DrainController {
    pub fn new(quiet_gate: QuietGateConfig) -> Self {
        Self {
            quiet_gate,
            giant_wait_sec: DEFAULT_GIANT_WAIT_SEC,
            target: DrainTarget::None,
            reserved_is_force_solo: false,
            quiet_wait_since: None,
            giant_blocked_since: None,
        }
    }

    pub fn with_giant_wait_sec(mut self, giant_wait_sec: f64) -> Self {
        self.giant_wait_sec = giant_wait_sec.max(0.0);
        self
    }

    pub fn target(&self) -> &DrainTarget {
        &self.target
    }

    /// Requests draining active builds for an `Exclusive` derivation.
    /// Returns `true` if `DrainTarget` changed.
    pub fn request_exclusive(&mut self, drv_path: DrvPath) -> bool {
        if matches!(&self.target, DrainTarget::Exclusive(cur) if cur == &drv_path) {
            return false;
        }
        self.target = DrainTarget::Exclusive(drv_path);
        self.reserved_is_force_solo = false;
        self.quiet_wait_since = None;
        self.giant_blocked_since = None;
        true
    }

    pub fn clear(&mut self) -> bool {
        let changed = self.target != DrainTarget::None;
        self.target = DrainTarget::None;
        self.reserved_is_force_solo = false;
        self.quiet_wait_since = None;
        self.giant_blocked_since = None;
        changed
    }

    /// Releases the barrier once its target derivation has launched.
    pub fn on_launched(&mut self, drv_path: &DrvPath) -> bool {
        let matches_target = match &self.target {
            DrainTarget::None => false,
            DrainTarget::Exclusive(t) | DrainTarget::ReservedGiant(t) => t == drv_path,
        };
        if matches_target {
            self.clear()
        } else {
            if self
                .giant_blocked_since
                .as_ref()
                .is_some_and(|(d, _)| d == drv_path)
            {
                self.giant_blocked_since = None;
            }
            false
        }
    }

    /// Clears any barrier or wait timer referencing a derivation removed from the ready queue.
    pub fn on_removed(&mut self, drv_path: &DrvPath) -> bool {
        self.on_launched(drv_path)
    }

    /// Evaluates whether a launch is permitted while the current `DrainTarget` is active.
    pub fn allows_launch(&self, drv_path: &DrvPath, mode: ScheduleMode) -> Result<(), DeferReason> {
        match &self.target {
            DrainTarget::None => Ok(()),
            DrainTarget::Exclusive(t) if t == drv_path => Ok(()),
            DrainTarget::Exclusive(_) => Err(DeferReason::ExclusiveDraining),
            DrainTarget::ReservedGiant(t) if t == drv_path => Ok(()),
            // A `force_solo` reservation must drain `active_count` to 0, so even `Fetch` pauses;
            // a normal RAM-headroom giant reservation keeps `Fetch` fast-laned.
            DrainTarget::ReservedGiant(_)
                if !self.reserved_is_force_solo && mode == ScheduleMode::Fetch =>
            {
                Ok(())
            }
            DrainTarget::ReservedGiant(_) => Err(DeferReason::ReservedGiantDraining),
        }
    }

    /// Evaluates the fast host-normalized `quietGate`:
    /// - Optional `/proc/pressure/cpu` `some.avg10 < maxCpuPsiSome10` (default `5.0`)
    /// - Explicit `maxLoadAvg1m` (`loadavg_1m < max_load_avg_1m`) when configured, otherwise
    ///   5s rolling `/proc/stat` `host_cpu_busy_ratio < maxCpuBusyRatio` (default `0.15`).
    /// - When `host_cpu_busy_ratio` is `None` on tick-0 startup while Linux CPU PSI is present and
    ///   calm, avoids falling back to `loadavg_1m / T` (which conflates D-state I/O-wait tasks
    ///   with CPU busyness). Only falls back to `loadavg_1m / T` when both `/proc/stat` and CPU
    ///   PSI are unavailable (e.g. non-Linux platforms).
    pub fn is_host_quiet(&self, snapshot: &SystemSnapshot) -> bool {
        if let Some(psi_cpu) = &snapshot.psi_cpu
            && psi_cpu.some_avg10 >= self.quiet_gate.resolved_max_cpu_psi_some10()
        {
            return false;
        }

        if let Some(max_load) = self.quiet_gate.max_load_avg_1m {
            return snapshot.loadavg_1m < max_load;
        }

        let max_busy = self.quiet_gate.resolved_max_cpu_busy_ratio();
        if let Some(busy_ratio) = snapshot.host_cpu_busy_ratio {
            busy_ratio < max_busy
        } else if snapshot.psi_cpu.is_some() {
            true
        } else {
            let threads = f64::from(snapshot.host_threads.max(1));
            (snapshot.loadavg_1m / threads) < max_busy
        }
    }

    /// Checks whether an `Exclusive` derivation is ready to launch:
    /// - When `quiet_host == false`: waits only for `active_compute == 0`.
    /// - When `quiet_host == true`: waits for `active_total == 0`, then enforces `is_host_quiet`
    ///   bounded by `quiet_gate.max_wait_seconds` (preserving `quiet_wait_since` on timeout expiry
    ///   so downstream pacing deferrals never restart another wait window).
    pub fn check_exclusive_ready(
        &mut self,
        snapshot: &SystemSnapshot,
        active_compute: usize,
        active_total: usize,
        quiet_host: bool,
        now_sec: f64,
    ) -> Result<(), DeferReason> {
        if !quiet_host {
            self.quiet_wait_since = None;
            return if active_compute > 0 {
                Err(DeferReason::ExclusiveDraining)
            } else {
                Ok(())
            };
        }

        if active_total > 0 {
            self.quiet_wait_since = None;
            return Err(DeferReason::ExclusiveDraining);
        }

        if self.is_host_quiet(snapshot) {
            self.quiet_wait_since = None;
            return Ok(());
        }

        let since = *self.quiet_wait_since.get_or_insert(now_sec);
        if now_sec - since >= self.quiet_gate.max_wait_seconds as f64 {
            Ok(())
        } else {
            Err(DeferReason::QuietHostBusy)
        }
    }

    /// Anti-starvation reservation for both RAM-constrained giants and critical-path
    /// `force_solo` retries. Returns `true` if `DrainTarget` changed.
    pub fn update_reservation(
        &mut self,
        top_ready: Option<TopReadyJob<'_>>,
        effective_ram_bytes: u64,
        admit_budget_bytes: u64,
        active_count: usize,
        now_sec: f64,
    ) -> bool {
        if matches!(self.target, DrainTarget::Exclusive(_)) {
            return false;
        }

        if let DrainTarget::ReservedGiant(ref reserved) = self.target {
            let keep = top_ready.is_some_and(|job| {
                job.drv_path == reserved
                    && (job.force_solo || effective_ram_bytes >= job.min_mem_bytes)
            });
            if !keep {
                self.target = DrainTarget::None;
                self.reserved_is_force_solo = false;
                self.giant_blocked_since = None;
                return true;
            }
            if let Some(job) = top_ready {
                self.reserved_is_force_solo = job.force_solo;
            }
            return false;
        }

        let Some(job) = top_ready else {
            self.giant_blocked_since = None;
            return false;
        };

        let blocked_by_siblings = active_count > 0
            && (job.force_solo
                || (effective_ram_bytes >= job.min_mem_bytes
                    && admit_budget_bytes < job.min_mem_bytes));
        if !blocked_by_siblings {
            self.giant_blocked_since = None;
            return false;
        }

        match &self.giant_blocked_since {
            Some((tracked, since)) if tracked == job.drv_path => {
                if now_sec - *since >= self.giant_wait_sec {
                    self.target = DrainTarget::ReservedGiant(job.drv_path.clone());
                    self.reserved_is_force_solo = job.force_solo;
                    true
                } else {
                    false
                }
            }
            _ => {
                self.giant_blocked_since = Some((job.drv_path.clone(), now_sec));
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{GIB, PsiMetric};

    fn snap_quiet(
        busy: Option<f64>,
        cpu_psi_some10: Option<f64>,
        loadavg_1m: f64,
        host_threads: u16,
    ) -> SystemSnapshot {
        SystemSnapshot {
            host_cpu_busy_ratio: busy,
            psi_cpu: cpu_psi_some10.map(|some_avg10| PsiMetric {
                some_avg10,
                ..Default::default()
            }),
            loadavg_1m,
            host_threads,
            ..Default::default()
        }
    }

    #[test]
    fn exclusive_without_quiet_host_only_waits_for_active_compute_zero() {
        let chrom = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-chromium.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());
        assert!(drain.request_exclusive(chrom.clone()));

        let busy_host = snap_quiet(Some(0.85), Some(20.0), 25.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&busy_host, 1, 1, false, 0.0),
            Err(DeferReason::ExclusiveDraining)
        );
        // Active fetch alone (`active_compute == 0`, `active_total == 1`) and busy host do not
        // block an exclusive build with `quiet_host == false`.
        assert_eq!(
            drain.check_exclusive_ready(&busy_host, 0, 1, false, 1.0),
            Ok(())
        );
    }

    #[test]
    fn exclusive_quiet_host_uses_fast_cpu_busy_psi_fallback_explicit_load_and_timeout() {
        let pgo =
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-firefox-unwrapped.drv");
        let other = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-small.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());

        assert!(drain.request_exclusive(pgo.clone()));
        assert_eq!(drain.target(), &DrainTarget::Exclusive(pgo.clone()));
        assert_eq!(
            drain.allows_launch(&other, ScheduleMode::Fetch),
            Err(DeferReason::ExclusiveDraining)
        );
        assert_eq!(drain.allows_launch(&pgo, ScheduleMode::Exclusive), Ok(()));

        // Still draining active jobs.
        let calm = snap_quiet(Some(0.05), Some(1.0), 20.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&calm, 0, 1, true, 5.0),
            Err(DeferReason::ExclusiveDraining)
        );
        // Fast quietGate passes immediately even while 1m loadavg is still decaying at 20.0!
        assert_eq!(drain.check_exclusive_ready(&calm, 0, 0, true, 6.0), Ok(()));

        // CPU PSI above threshold blocks even when CPU busy ratio is low.
        let psi_high = snap_quiet(Some(0.08), Some(7.5), 1.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&psi_high, 0, 0, true, 10.0),
            Err(DeferReason::QuietHostBusy)
        );

        // Missing CPU PSI skips PSI gate and uses host_cpu_busy_ratio.
        let no_psi_ok = snap_quiet(Some(0.10), None, 15.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&no_psi_ok, 0, 0, true, 12.0),
            Ok(())
        );

        // Tick-0 startup on Linux with calm CPU PSI and no `/proc/stat` window yet:
        // must NOT fall back to `loadavg_1m / T` (D-state I/O-wait tasks falsely block quietGate).
        let tick0_iowait_ok = snap_quiet(None, Some(0.06), 5.51, 32); // 5.51/32 = 17.2% >= 15%
        assert_eq!(
            drain.check_exclusive_ready(&tick0_iowait_ok, 0, 0, true, 15.0),
            Ok(())
        );
        // High CPU PSI still blocks on tick 0 even when host_cpu_busy_ratio is None.
        let tick0_cpu_busy = snap_quiet(None, Some(8.5), 1.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&tick0_cpu_busy, 0, 0, true, 16.0),
            Err(DeferReason::QuietHostBusy)
        );

        // Non-Linux / no-PSI fallback when both host_cpu_busy_ratio and psi_cpu are None:
        // checks loadavg_1m / T < 0.15.
        let fallback_busy = snap_quiet(None, None, 6.4, 32); // 0.20 >= 0.15
        assert_eq!(
            drain.check_exclusive_ready(&fallback_busy, 0, 0, true, 20.0),
            Err(DeferReason::QuietHostBusy)
        );
        let fallback_ok = snap_quiet(None, None, 3.2, 32); // 0.10 < 0.15
        assert_eq!(
            drain.check_exclusive_ready(&fallback_ok, 0, 0, true, 21.0),
            Ok(())
        );

        // Timeout expiry after 180s preserves timer across downstream deferrals.
        let busy = snap_quiet(Some(0.40), Some(1.0), 10.0, 32);
        assert_eq!(
            drain.check_exclusive_ready(&busy, 0, 0, true, 100.0),
            Err(DeferReason::QuietHostBusy)
        );
        assert_eq!(
            drain.check_exclusive_ready(&busy, 0, 0, true, 279.0),
            Err(DeferReason::QuietHostBusy)
        );
        assert_eq!(
            drain.check_exclusive_ready(&busy, 0, 0, true, 280.0),
            Ok(())
        );
        assert_eq!(
            drain.check_exclusive_ready(&busy, 0, 0, true, 281.0),
            Ok(())
        );

        assert!(drain.on_launched(&pgo));
        assert_eq!(drain.target(), &DrainTarget::None);

        // Explicit `max_load_avg_1m` override is honored over `host_cpu_busy_ratio`.
        let mut load_drain = DrainController::new(QuietGateConfig {
            max_load_avg_1m: Some(4.0),
            max_wait_seconds: 180,
            ..Default::default()
        });
        assert_eq!(
            load_drain.check_exclusive_ready(
                &snap_quiet(Some(0.02), None, 5.0, 32),
                0,
                0,
                true,
                0.0
            ),
            Err(DeferReason::QuietHostBusy)
        );
        assert_eq!(
            load_drain.check_exclusive_ready(
                &snap_quiet(Some(0.80), None, 3.5, 32),
                0,
                0,
                true,
                1.0
            ),
            Ok(())
        );
    }

    #[test]
    fn reserved_giant_force_solo_and_exclusive_precedence() {
        let giant = DrvPath::from("/nix/store/11111111111111111111111111111111-chromium.drv");
        let sibling = DrvPath::from("/nix/store/22222222222222222222222222222222-small.drv");
        let fetch = DrvPath::from("/nix/store/33333333333333333333333333333333-src.drv");
        let excl = DrvPath::from("/nix/store/44444444444444444444444444444444-firefox.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());

        let giant_job = TopReadyJob {
            drv_path: &giant,
            min_mem_bytes: 40 * GIB,
            force_solo: false,
        };
        assert!(!drain.update_reservation(Some(giant_job), 60 * GIB, 20 * GIB, 2, 0.0));
        assert!(drain.update_reservation(Some(giant_job), 60 * GIB, 20 * GIB, 2, 60.0));
        assert_eq!(drain.target(), &DrainTarget::ReservedGiant(giant.clone()));
        assert_eq!(
            drain.allows_launch(&sibling, ScheduleMode::Parallel),
            Err(DeferReason::ReservedGiantDraining)
        );
        assert_eq!(drain.allows_launch(&fetch, ScheduleMode::Fetch), Ok(()));
        assert_eq!(drain.allows_launch(&giant, ScheduleMode::Parallel), Ok(()));

        // Exclusive takes precedence over ReservedGiant and is not cleared by external RAM drop.
        assert!(drain.request_exclusive(excl.clone()));
        assert_eq!(drain.target(), &DrainTarget::Exclusive(excl));
        assert!(!drain.update_reservation(Some(giant_job), 30 * GIB, 10 * GIB, 2, 65.0));
        assert!(matches!(drain.target(), DrainTarget::Exclusive(_)));
    }

    #[test]
    fn force_solo_retry_reserves_drain_and_pauses_fetch() {
        let retry_drv = DrvPath::from("/nix/store/55555555555555555555555555555555-flaky.drv");
        let fetch = DrvPath::from("/nix/store/33333333333333333333333333333333-src.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());

        let retry_job = TopReadyJob {
            drv_path: &retry_drv,
            min_mem_bytes: 8 * GIB,
            force_solo: true,
        };
        assert!(!drain.update_reservation(Some(retry_job), 80 * GIB, 60 * GIB, 1, 0.0));
        assert!(drain.update_reservation(Some(retry_job), 80 * GIB, 60 * GIB, 1, 60.0));
        assert_eq!(
            drain.allows_launch(&fetch, ScheduleMode::Fetch),
            Err(DeferReason::ReservedGiantDraining)
        );
        assert_eq!(drain.allows_launch(&retry_drv, ScheduleMode::Flaky), Ok(()));
    }

    #[test]
    fn reserved_giant_at_min_parallel_cores_drains_siblings_and_blocks_lightweight_parallel() {
        let giant_cuda =
            DrvPath::from("/nix/store/66666666666666666666666666666666-cuda-giant.drv");
        let lightweight = DrvPath::from("/nix/store/77777777777777777777777777777777-wrapper.drv");
        let fetch = DrvPath::from("/nix/store/88888888888888888888888888888888-src.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());

        // Min-parallel RAM (e.g. 7c -> 20 GiB) exceeds live admit_budget (14 GiB) while fitting
        // host effective RAM (40 GiB), so ReservedGiant triggers after 60s even though 1c (6 GiB)
        // would have fit.
        let giant_job = TopReadyJob {
            drv_path: &giant_cuda,
            min_mem_bytes: 20 * GIB,
            force_solo: false,
        };
        assert!(!drain.update_reservation(Some(giant_job), 40 * GIB, 14 * GIB, 2, 0.0));
        assert!(drain.update_reservation(Some(giant_job), 40 * GIB, 14 * GIB, 2, 60.0));
        assert_eq!(
            drain.target(),
            &DrainTarget::ReservedGiant(giant_cuda.clone())
        );
        // Lightweight fast-lane builds carry Parallel mode and are blocked by ReservedGiant.
        assert_eq!(
            drain.allows_launch(&lightweight, ScheduleMode::Parallel),
            Err(DeferReason::ReservedGiantDraining)
        );
        // Normal (non-force_solo) ReservedGiant keeps Fetch fast-laned.
        assert_eq!(drain.allows_launch(&fetch, ScheduleMode::Fetch), Ok(()));
        assert_eq!(
            drain.allows_launch(&giant_cuda, ScheduleMode::Parallel),
            Ok(())
        );
    }
}
