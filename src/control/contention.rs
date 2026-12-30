use crate::control::sizer::pool_min_parallel_cores;
use crate::types::SystemSnapshot;

const DEFAULT_ENGAGE_DWELL_SEC: f64 = 2.5;
const DEFAULT_RECOVER_DWELL_SEC: f64 = 15.0;
const DEFAULT_MIN_EXCESS_BUSY_CORES: f64 = 1.0;
const DEFAULT_PSI_CORROBORATE_SOME10: f64 = 2.0;
const DEFAULT_PSI_HOLD_SOME10: f64 = 0.5;
const DEFAULT_USER_PSI_ENGAGE_SOME10: f64 = 5.0;
const DEFAULT_USER_PSI_EXIT_SOME10: f64 = 2.5;
const USER_PSI_MAX_TRIM_RATIO: f64 = 0.50;
const USER_PSI_FULL_TRIM_SOME10: f64 = 50.0;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CpuContentionConfig {
    pub engage_dwell_sec: f64,
    pub recover_dwell_sec: f64,
    pub min_excess_busy_cores: f64,
    pub psi_corroborate_some10: f64,
    pub psi_hold_some10: f64,
    pub user_psi_engage_some10: f64,
    pub user_psi_exit_some10: f64,
}

impl Default for CpuContentionConfig {
    fn default() -> Self {
        Self {
            engage_dwell_sec: DEFAULT_ENGAGE_DWELL_SEC,
            recover_dwell_sec: DEFAULT_RECOVER_DWELL_SEC,
            min_excess_busy_cores: DEFAULT_MIN_EXCESS_BUSY_CORES,
            psi_corroborate_some10: DEFAULT_PSI_CORROBORATE_SOME10,
            psi_hold_some10: DEFAULT_PSI_HOLD_SOME10,
            user_psi_engage_some10: DEFAULT_USER_PSI_ENGAGE_SOME10,
            user_psi_exit_some10: DEFAULT_USER_PSI_EXIT_SOME10,
        }
    }
}

/// Closed-loop CPU contention hysteresis controller orthogonal to memory/IO `PressureBand`.
///
/// Subtracts spare non-build threads (`online_threads - base_green`) before computing excess
/// non-build CPU load, corroborates with cgroup/host CPU PSI so harmless background cores do
/// not trigger false trims, engages promptly (~2.5s dwell) on sustained interactive/service
/// contention, and steps down smoothly (~15s dwell per step) once calm.
#[derive(Clone, Debug)]
pub struct CpuContentionController {
    trim_cores: u16,
    dedicated_build_slice: bool,
    config: CpuContentionConfig,
    engage_since: Option<f64>,
    recover_since: Option<f64>,
}

impl Default for CpuContentionController {
    fn default() -> Self {
        Self::new(false)
    }
}

impl CpuContentionController {
    pub fn new(dedicated_build_slice: bool) -> Self {
        Self::with_config(dedicated_build_slice, CpuContentionConfig::default())
    }

    pub fn with_config(dedicated_build_slice: bool, config: CpuContentionConfig) -> Self {
        Self {
            trim_cores: 0,
            dedicated_build_slice,
            config,
            engage_since: None,
            recover_since: None,
        }
    }

    pub fn trim_cores(&self) -> u16 {
        self.trim_cores
    }

    pub fn dedicated_build_slice(&self) -> bool {
        self.dedicated_build_slice
    }

    pub fn set_dedicated_build_slice(&mut self, dedicated: bool) {
        self.dedicated_build_slice = dedicated;
    }

    pub fn config(&self) -> &CpuContentionConfig {
        &self.config
    }

    /// Updates contention trim at virtual time `now_sec`. Returns `Some((old, new))` when
    /// `trim_cores` changes.
    pub fn update(
        &mut self,
        snapshot: &SystemSnapshot,
        base_green_cores: u16,
        online_threads: u16,
        host_threads: u16,
        now_sec: f64,
    ) -> Option<(u16, u16)> {
        if !now_sec.is_finite() {
            return None;
        }

        let host = host_threads.max(1);
        let base_green = base_green_cores.max(1);
        let effective_online = online_threads.max(1);
        let min_floor = pool_min_parallel_cores(host).min(base_green).max(1);
        let max_trim = base_green.saturating_sub(min_floor);

        let old = self.trim_cores;
        if max_trim == 0 {
            self.trim_cores = 0;
            self.engage_since = None;
            self.recover_since = None;
            return (old != 0).then_some((old, 0));
        }

        let target = self
            .compute_target_trim(snapshot, base_green, effective_online)
            .min(max_trim);
        self.trim_cores = self.trim_cores.min(max_trim);

        if target > self.trim_cores {
            self.recover_since = None;
            let since = self.engage_since.get_or_insert(now_sec);
            if *since > now_sec {
                *since = now_sec;
            }
            if now_sec - *since >= self.config.engage_dwell_sec {
                self.trim_cores = target;
                self.engage_since = None;
            }
        } else if target < self.trim_cores {
            self.engage_since = None;
            let since = self.recover_since.get_or_insert(now_sec);
            if *since > now_sec {
                *since = now_sec;
            }
            if now_sec - *since >= self.config.recover_dwell_sec {
                let diff = self.trim_cores - target;
                let step = diff.div_ceil(2).max(1);
                self.trim_cores = self.trim_cores.saturating_sub(step).max(target);
                self.recover_since = (self.trim_cores > target).then_some(now_sec);
            }
        } else {
            self.engage_since = None;
            self.recover_since = None;
        }

        (self.trim_cores != old).then_some((old, self.trim_cores))
    }

    fn compute_target_trim(
        &self,
        snapshot: &SystemSnapshot,
        base_green: u16,
        online_threads: u16,
    ) -> u16 {
        let spare_non_build = f64::from(online_threads.saturating_sub(base_green));
        let excess_busy = snapshot
            .non_build_busy_cores
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map_or(0.0, |busy| (busy - spare_non_build).max(0.0));

        let user_psi = clean_nonneg_opt(snapshot.user_psi_cpu.as_ref().map(|p| p.some_avg10));
        let system_psi = clean_nonneg_opt(snapshot.system_psi_cpu.as_ref().map(|p| p.some_avg10));
        let global_psi = clean_nonneg_opt(snapshot.psi_cpu.as_ref().map(|p| p.some_avg10));

        // Prefer cgroup-isolated non-build CPU PSI (`user.slice` / `system.slice`). Only fall
        // back to host-wide `/proc/pressure/cpu` when neither slice PSI is present, or when
        // `nix-daemon` shares `system.slice` (`!dedicated_build_slice`) so `system_psi_cpu` is
        // unavailable.
        let corroborating_psi = match (user_psi, system_psi) {
            (Some(u), Some(s)) => u.max(s),
            (Some(u), None) if !self.dedicated_build_slice => global_psi.map_or(u, |g| u.max(g)),
            (Some(u), None) => u,
            (None, Some(s)) => s,
            (None, None) => global_psi.unwrap_or(0.0),
        };

        let psi_threshold = if self.trim_cores > 0 {
            self.config.psi_hold_some10
        } else {
            self.config.psi_corroborate_some10
        };
        let excess_trim = if excess_busy >= self.config.min_excess_busy_cores
            && corroborating_psi >= psi_threshold
        {
            (excess_busy.round() as u16).max(1)
        } else {
            0
        };

        let user_psi_val = user_psi.unwrap_or(0.0);
        let psi_trim = if user_psi_val >= self.config.user_psi_engage_some10 {
            psi_trim_for_some10(base_green, user_psi_val)
        } else if self.trim_cores > 0 && user_psi_val >= self.config.user_psi_exit_some10 {
            psi_trim_for_some10(base_green, self.config.user_psi_engage_some10).min(self.trim_cores)
        } else {
            0
        };

        excess_trim.max(psi_trim)
    }
}

fn clean_nonneg_opt(val: Option<f64>) -> Option<f64> {
    val.filter(|v| v.is_finite() && *v >= 0.0)
}

fn psi_trim_for_some10(base_green: u16, some_avg10: f64) -> u16 {
    let scale = (some_avg10 / USER_PSI_FULL_TRIM_SOME10).clamp(0.0, USER_PSI_MAX_TRIM_RATIO);
    ((f64::from(base_green) * scale).round() as u16).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PsiMetric;

    fn snap(
        non_build_busy_cores: Option<f64>,
        user_psi: Option<f64>,
        system_psi: Option<f64>,
        global_psi: Option<f64>,
    ) -> SystemSnapshot {
        let metric = |v: f64| PsiMetric {
            some_avg10: v,
            ..Default::default()
        };
        SystemSnapshot {
            host_threads: 32,
            non_build_busy_cores,
            user_psi_cpu: user_psi.map(metric),
            system_psi_cpu: system_psi.map(metric),
            psi_cpu: global_psi.map(metric),
            ..Default::default()
        }
    }

    #[test]
    fn spare_cores_and_uncorroborated_background_load_never_trim() {
        let mut ctrl = CpuContentionController::new(true);

        // 32 online threads, 30 base_green -> 2 spare non-build threads.
        // 2.5 busy cores gives excess_busy = 0.5 < 1.0 even with mild PSI -> zero trim.
        let spare_snap = snap(Some(2.5), Some(3.0), Some(0.5), Some(8.0));
        for t in [0.0, 1.0, 3.0, 10.0] {
            assert_eq!(ctrl.update(&spare_snap, 30, 32, 32, t), None);
            assert_eq!(ctrl.trim_cores(), 0);
        }

        // Harmless 8 busy cores (excess = 6.0) with calm user/system PSI (0.2) must NOT trim
        // even when build-slice global /proc/pressure/cpu is high (20.0).
        let uncorroborated = snap(Some(8.0), Some(0.2), Some(0.2), Some(20.0));
        for t in [11.0, 14.0, 20.0] {
            assert_eq!(ctrl.update(&uncorroborated, 30, 32, 32, t), None);
            assert_eq!(ctrl.trim_cores(), 0);
        }

        // Cpuset-isolated daemon (16 build threads on 32 online threads -> 15 base_green,
        // 17 spare threads): 15 busy cores on the non-build CPUs leaves excess_busy = 0.
        assert_eq!(ctrl.update(&uncorroborated, 15, 32, 16, 25.0), None);
        assert_eq!(ctrl.trim_cores(), 0);
    }

    #[test]
    fn asymmetric_engage_and_step_down_recovery_hysteresis() {
        let mut ctrl = CpuContentionController::new(true);
        let contended = snap(Some(10.0), Some(6.0), Some(0.5), Some(12.0));

        // 2.5s engage dwell: t=0, t=2.0 stay 0; t=2.5 engages to excess=8.
        assert_eq!(ctrl.update(&contended, 30, 32, 32, 0.0), None);
        assert_eq!(ctrl.update(&contended, 30, 32, 32, 2.0), None);
        assert_eq!(ctrl.trim_cores(), 0);
        assert_eq!(ctrl.update(&contended, 30, 32, 32, 2.5), Some((0, 8)));
        assert_eq!(ctrl.trim_cores(), 8);

        // Return to calm: must hold full 8-core trim for 15s, then step down smoothly (8->4->2->1->0).
        let calm = snap(Some(1.0), Some(0.2), Some(0.1), Some(0.5));
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 3.0), None);
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 17.5), None);
        assert_eq!(ctrl.trim_cores(), 8);

        assert_eq!(ctrl.update(&calm, 30, 32, 32, 18.0), Some((8, 4)));
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 32.5), None);
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 33.0), Some((4, 2)));
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 48.0), Some((2, 1)));
        assert_eq!(ctrl.update(&calm, 30, 32, 32, 63.0), Some((1, 0)));
    }

    #[test]
    fn engages_on_elevated_user_psi_without_high_busy_cores_and_clamps_to_floor() {
        let mut ctrl = CpuContentionController::new(true);

        // Interactive user stutter (user_psi = 15.0) with low busy cores (1.0 <= spare 2.0).
        let interactive_lag = snap(Some(1.0), Some(15.0), Some(0.1), Some(5.0));
        assert_eq!(ctrl.update(&interactive_lag, 30, 32, 32, 0.0), None);
        assert_eq!(ctrl.update(&interactive_lag, 30, 32, 32, 3.0), Some((0, 9)));

        // Extreme non-build load clamps to max_trim = 30 - pool_min_parallel_cores(32) = 30 - 8 = 22.
        let extreme = snap(Some(30.0), Some(40.0), Some(10.0), Some(50.0));
        assert_eq!(ctrl.update(&extreme, 30, 32, 32, 4.0), None);
        assert_eq!(ctrl.update(&extreme, 30, 32, 32, 7.0), Some((9, 22)));
        assert_eq!(ctrl.trim_cores(), 22);

        // Tiny 1-core host: max_trim = 0 -> never trims below 1.
        let mut tiny = CpuContentionController::new(false);
        assert_eq!(tiny.update(&extreme, 1, 1, 1, 0.0), None);
        assert_eq!(tiny.update(&extreme, 1, 1, 1, 5.0), None);
        assert_eq!(tiny.trim_cores(), 0);
    }

    #[test]
    fn global_psi_fallback_works_when_slice_psi_absent_or_unisolated() {
        // Without dedicated slice, global psi_cpu corroborates service contention in system.slice.
        let mut unisolated = CpuContentionController::new(false);
        let service_load = snap(Some(6.0), Some(0.1), None, Some(4.0));
        assert_eq!(unisolated.update(&service_load, 30, 32, 32, 0.0), None);
        assert_eq!(
            unisolated.update(&service_load, 30, 32, 32, 3.0),
            Some((0, 4))
        );

        // Pure fallback when both user_psi_cpu and system_psi_cpu are None.
        let mut fallback = CpuContentionController::new(true);
        let fallback_load = snap(Some(6.0), None, None, Some(3.0));
        assert_eq!(fallback.update(&fallback_load, 30, 32, 32, 0.0), None);
        assert_eq!(
            fallback.update(&fallback_load, 30, 32, 32, 3.0),
            Some((0, 4))
        );
    }
}
