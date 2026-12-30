mod dispatch;
#[cfg(test)]
mod tests;

use crate::config::policy::BudgetsConfig;
use crate::control::contention::{CpuContentionConfig, CpuContentionController};
use crate::control::pressure::{PressureConfig, PressureController};
use crate::control::sizer::{SizerCandidate, pool_min_parallel_cores};
use crate::types::{
    ActiveBuild, CgroupStats, DeferReason, DrvPath, GIB, HostCapabilities, PressureBand,
    ScheduleMode, SystemSnapshot,
};

pub const MAX_CONCURRENT_FETCHES: u16 = 4;
pub const MAX_CONCURRENT_LIGHTWEIGHT: u16 = 4;
pub const ARC_PACE_MIN_COMMIT_BYTES: u64 = GIB;

/// Computes canonical physical-RAM commit for an active build's cgroup sample across all swap
/// topologies (`anon_commit + zswap + swap_current * zram_ram_factor`).
pub fn sample_ram_commit_bytes(stats: &CgroupStats, snapshot: &SystemSnapshot) -> u64 {
    stats.ram_commit_bytes_with_swap_factor(snapshot.zram_ram_factor())
}

#[derive(Clone, Debug, PartialEq)]
pub struct AdmissionConfig {
    pub arc_alpha_green: f64,
    pub arc_alpha_yellow: f64,
    pub arc_pace_sec: f64,
    pub arc_pace_min_reclaim_bytes: u64,
    pub arc_pace_min_commit_bytes: u64,
    pub yellow_pace_sec: f64,
    pub memory_warmup_sec: f64,
    pub dwell_yellow_to_green_sec: f64,
    pub dwell_red_to_yellow_sec: f64,
    pub dwell_critical_to_red_sec: f64,
    pub critical_preempt_persist_sec: f64,
    pub preempt_cooldown_sec: f64,
    pub preempt_min_victim_bytes: u64,
    pub solo_swap_psi_grace_sec: f64,
    pub max_starvation_wait_sec: f64,
}

impl AdmissionConfig {
    fn arc_alpha_for_band(&self, band: PressureBand) -> f64 {
        match band {
            PressureBand::Green => self.arc_alpha_green,
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.arc_alpha_yellow
            }
        }
    }
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            arc_alpha_green: 0.70,
            arc_alpha_yellow: 0.55,
            arc_pace_sec: 9.0,
            arc_pace_min_reclaim_bytes: 4 * GIB,
            arc_pace_min_commit_bytes: ARC_PACE_MIN_COMMIT_BYTES,
            yellow_pace_sec: 10.0,
            memory_warmup_sec: 5.0,
            dwell_yellow_to_green_sec: 15.0,
            dwell_red_to_yellow_sec: 20.0,
            dwell_critical_to_red_sec: 30.0,
            critical_preempt_persist_sec: 15.0,
            preempt_cooldown_sec: 30.0,
            preempt_min_victim_bytes: GIB,
            solo_swap_psi_grace_sec: 60.0,
            max_starvation_wait_sec: 120.0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadroomSnapshot {
    pub effective_ram_bytes: u64,
    pub unmaterialized_bytes: u64,
    pub admit_budget_bytes: u64,
    pub direct_ram_bytes: u64,
    pub arc_reclaimable_bytes: u64,
    pub solo_swap_headroom_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct LaunchCandidate<'a> {
    pub sizer: SizerCandidate<'a>,
    pub is_lightweight: bool,
    pub quiet_host: bool,
    pub force_solo: bool,
}

impl<'a> LaunchCandidate<'a> {
    pub fn as_sizer_candidate(&self) -> SizerCandidate<'a> {
        self.sizer.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedLaunch {
    pub drv_path: DrvPath,
    pub mode: ScheduleMode,
    pub is_lightweight: bool,
    pub cores: u16,
    pub estimated_commit_bytes: u64,
    pub effective_core_footprint: u16,
    pub uses_arc_reclaim: bool,
    pub solo_with_swap: bool,
    pub forced_progress: bool,
    pub reason: &'static str,
}

#[derive(Clone, Copy, Debug)]
pub struct DispatchInput<'a, 'b> {
    pub ready_fetch: &'a [LaunchCandidate<'b>],
    pub ready_lightweight: &'a [LaunchCandidate<'b>],
    pub ready_compute: &'a [LaunchCandidate<'b>],
    pub unstarted_compute: &'a [SizerCandidate<'b>],
    pub active: &'a [ActiveBuild],
    pub snapshot: &'a SystemSnapshot,
    pub auto_apply_profiles: bool,
    pub now_sec: f64,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct DispatchPlan {
    pub launches: Vec<PlannedLaunch>,
    pub defer_reason: Option<DeferReason>,
}

/// Closed-loop PSI + swap-topology + discounted-ARC + in-RAM conservation admission controller.
/// Uses injectable virtual time (`now_sec: f64`) for deterministic unit and simulation testing.
#[derive(Clone, Debug)]
pub struct AdmissionController {
    budgets: BudgetsConfig,
    caps: HostCapabilities,
    online_threads_override: Option<u16>,
    last_host_threads: u16,
    config: AdmissionConfig,
    pressure: PressureController,
    contention: CpuContentionController,
    critical_since: Option<f64>,
    preempt_in_flight: Option<DrvPath>,
    preempt_cooldown_until: Option<f64>,
    last_launch_at: Option<f64>,
    last_arc_launch_at: Option<f64>,
    solo_psi_grace_since: Option<f64>,
    solo_starvation_since: Option<(DrvPath, f64)>,
}

impl AdmissionController {
    pub fn new(budgets: BudgetsConfig, caps: HostCapabilities) -> Self {
        Self::with_config(budgets, caps, AdmissionConfig::default())
    }

    pub fn with_config(
        budgets: BudgetsConfig,
        caps: HostCapabilities,
        config: AdmissionConfig,
    ) -> Self {
        let pressure = PressureController::with_config(
            caps.psi_mem_io_available,
            PressureConfig {
                dwell_yellow_to_green_sec: config.dwell_yellow_to_green_sec,
                dwell_red_to_yellow_sec: config.dwell_red_to_yellow_sec,
                dwell_critical_to_red_sec: config.dwell_critical_to_red_sec,
            },
        );
        let contention = CpuContentionController::new(caps.dedicated_build_slice);
        let last_host_threads = caps.host_threads;
        Self {
            budgets,
            caps,
            online_threads_override: None,
            last_host_threads,
            config,
            pressure,
            contention,
            critical_since: None,
            preempt_in_flight: None,
            preempt_cooldown_until: None,
            last_launch_at: None,
            last_arc_launch_at: None,
            solo_psi_grace_since: None,
            solo_starvation_since: None,
        }
    }

    pub fn with_online_threads(mut self, online_threads: u16) -> Self {
        self.online_threads_override = (online_threads > 0).then_some(online_threads);
        self
    }

    pub fn with_contention_config(mut self, config: CpuContentionConfig) -> Self {
        self.contention =
            CpuContentionController::with_config(self.caps.dedicated_build_slice, config);
        self
    }

    pub fn capabilities(&self) -> &HostCapabilities {
        &self.caps
    }

    pub fn set_capabilities(&mut self, caps: HostCapabilities) {
        self.pressure
            .set_psi_mem_io_available(caps.psi_mem_io_available);
        self.contention
            .set_dedicated_build_slice(caps.dedicated_build_slice);
        if caps.host_threads > 0 {
            self.last_host_threads = caps.host_threads;
        }
        self.caps = caps;
    }

    pub fn band(&self) -> PressureBand {
        self.pressure.band()
    }

    pub fn arc_alpha(&self) -> f64 {
        self.config.arc_alpha_for_band(self.band())
    }

    fn effective_host_threads(&self, host_threads: u16) -> u16 {
        if host_threads > 0 {
            host_threads
        } else if self.last_host_threads > 0 {
            self.last_host_threads
        } else {
            self.caps.host_threads.max(1)
        }
    }

    fn resolved_online_threads(&self, host_threads: u16) -> u16 {
        self.online_threads_override
            .or_else(|| (self.caps.online_threads > 0).then_some(self.caps.online_threads))
            .unwrap_or_else(|| host_threads.max(1))
    }

    /// Core budget derived solely from memory/IO `PressureBand` before CPU contention trimming.
    pub fn base_core_budget(&self, host_threads: u16) -> u16 {
        let t = self.effective_host_threads(host_threads);
        match self.band() {
            PressureBand::Green => self.budgets.resolved_green_cores(t),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.budgets.resolved_yellow_cores(t)
            }
        }
    }

    fn base_solo_core_budget(&self, host_threads: u16) -> u16 {
        let t = self.effective_host_threads(host_threads);
        match self.band() {
            PressureBand::Green => self.budgets.resolved_solo_cores(t),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.budgets.resolved_yellow_cores(t)
            }
        }
    }

    fn trim_for_host(&self, host_threads: u16) -> u16 {
        let t = self.effective_host_threads(host_threads);
        let base = self.base_core_budget(t);
        let floor = pool_min_parallel_cores(t).min(base).max(1);
        self.contention.trim_cores().min(base.saturating_sub(floor))
    }

    /// Applied CPU contention trim (cores subtracted from `base_core_budget`).
    pub fn cpu_contention_trim(&self) -> u16 {
        self.trim_for_host(0)
    }

    pub fn core_budget(&self, host_threads: u16) -> u16 {
        let t = self.effective_host_threads(host_threads);
        let base = self.base_core_budget(t);
        let floor = pool_min_parallel_cores(t).min(base).max(1);
        base.saturating_sub(self.trim_for_host(t)).max(floor)
    }

    pub fn solo_core_budget(&self, host_threads: u16) -> u16 {
        let t = self.effective_host_threads(host_threads);
        let base = self.base_solo_core_budget(t);
        let floor = pool_min_parallel_cores(t).min(base).max(1);
        base.saturating_sub(self.trim_for_host(t)).max(floor)
    }

    pub fn max_jobs(&self) -> u16 {
        self.budgets.resolved_max_jobs(&self.caps)
    }

    pub fn fetch_cap(&self) -> u16 {
        let base = MAX_CONCURRENT_FETCHES.min(self.max_jobs()).max(1);
        match self.caps.effective_uid_cap() {
            Some(uid_cap) => base.min(uid_cap).max(1),
            None => base,
        }
    }

    /// Maximum concurrent `is_lightweight` fast-lane builds, bounded by `max_jobs` and any static
    /// UID pool cap.
    pub fn lightweight_cap(&self) -> usize {
        let base = usize::from(MAX_CONCURRENT_LIGHTWEIGHT).min(usize::from(self.max_jobs()));
        let capped = match self.caps.effective_uid_cap() {
            Some(uid_cap) => base.min(usize::from(uid_cap)),
            None => base,
        };
        capped.max(1)
    }

    pub fn preempt_in_flight(&self) -> Option<&DrvPath> {
        self.preempt_in_flight.as_ref()
    }

    pub fn update_pressure(
        &mut self,
        snapshot: &SystemSnapshot,
        now_sec: f64,
    ) -> Option<(PressureBand, PressureBand)> {
        if snapshot.host_threads > 0 {
            self.last_host_threads = snapshot.host_threads;
        }
        let config = &self.config;
        let changed = self.pressure.update(
            snapshot,
            |band| snapshot.effective_ram_bytes(config.arc_alpha_for_band(band)),
            now_sec,
        );
        self.sync_pressure_timers(now_sec);

        let host_threads = self.effective_host_threads(snapshot.host_threads);
        let online_threads = self.resolved_online_threads(host_threads);
        let base_green = self.budgets.resolved_green_cores(host_threads);
        self.contention
            .update(snapshot, base_green, online_threads, host_threads, now_sec);

        changed
    }

    fn sync_pressure_timers(&mut self, now_sec: f64) {
        if !matches!(self.band(), PressureBand::Red | PressureBand::Critical) {
            self.solo_psi_grace_since = None;
        }
        if self.band() != PressureBand::Critical
            || self.preempt_in_flight.is_some()
            || self
                .preempt_cooldown_until
                .is_some_and(|until| now_sec < until)
        {
            self.critical_since = None;
        } else {
            self.critical_since.get_or_insert(now_sec);
        }
    }

    /// Scales `arc_pace_min_reclaim_bytes` with host RAM (`min(configured_cap, 0.10 * host_ram)`)
    /// so smaller ZFS hosts pace reclaim proportionally.
    pub fn scaled_arc_pace_min_reclaim_bytes(&self, host_mem_total_bytes: u64) -> u64 {
        let cap = self.config.arc_pace_min_reclaim_bytes;
        if host_mem_total_bytes == 0 {
            return cap;
        }
        cap.min(host_mem_total_bytes / 10)
    }

    /// Computes live admission headroom using unified in-RAM conservation, holding full peak
    /// reserve during warmup and releasing unmaterialized reserve once a job reaches a safe tail
    /// phase.
    pub fn compute_headroom(
        &self,
        snapshot: &SystemSnapshot,
        active: &[ActiveBuild],
    ) -> HeadroomSnapshot {
        let effective_ram_bytes = snapshot.effective_ram_bytes(self.arc_alpha());
        let direct_ram_bytes = snapshot
            .mem
            .mem_available_bytes
            .saturating_sub(snapshot.mem.reserve_bytes());
        let arc_reclaimable_bytes = snapshot.reclaimable_arc_bytes();
        let solo_swap_headroom_bytes = snapshot.mem.swap.solo_swap_headroom_bytes();

        let warmup = self.config.memory_warmup_sec;
        let any_per_job_ram = active
            .iter()
            .any(|j| j.elapsed_sec >= warmup && j.ram_commit_bytes > 0);
        // When per-derivation cgroup attribution is unavailable, split the aggregate `nix-daemon`
        // slice RAM proportionally across mature builds so materialized RAM isn't double-counted.
        let slice_fallback = if !self.caps.cgroup_attribution_available && !any_per_job_ram {
            snapshot.nix_build_slice_ram_commit_bytes.filter(|&v| v > 0)
        } else {
            None
        };

        let mature_pred_total: u128 = if slice_fallback.is_some() {
            active
                .iter()
                .filter(|j| j.elapsed_sec >= warmup)
                .map(|j| u128::from(j.predicted_peak_bytes.max(1)))
                .sum()
        } else {
            0
        };

        let mut unmaterialized_bytes = 0u64;
        for job in active {
            // Force `ram_used = 0` during `memory_warmup_sec`: freshly launched builds have not
            // yet ramped up allocations, so subtracting tiny early RSS would under-reserve peak.
            let ram_used = if job.elapsed_sec < warmup {
                0
            } else if let Some(slice_ram) = slice_fallback {
                (u128::from(slice_ram) * u128::from(job.predicted_peak_bytes.max(1)))
                    .checked_div(mature_pred_total)
                    .unwrap_or(0) as u64
            } else {
                job.ram_commit_bytes
            };
            let remaining_forecast = job.held_ram_forecast_bytes(ram_used);
            unmaterialized_bytes =
                unmaterialized_bytes.saturating_add(remaining_forecast.saturating_sub(ram_used));
        }

        let admit_budget_bytes = effective_ram_bytes.saturating_sub(unmaterialized_bytes);

        HeadroomSnapshot {
            effective_ram_bytes,
            unmaterialized_bytes,
            admit_budget_bytes,
            direct_ram_bytes,
            arc_reclaimable_bytes,
            solo_swap_headroom_bytes,
        }
    }

    /// Evaluates whether a build should be preempted in `Critical` state.
    /// Requires `active_compute >= 2` (excluding fast-lane builds), no preemption already in
    /// flight, post-preemption cooldown elapsed, and continuous `Critical` persistence per
    /// `AdmissionConfig`.
    pub fn check_preemption(&mut self, active: &[ActiveBuild], now_sec: f64) -> Option<DrvPath> {
        let active_compute = active.iter().filter(|j| !j.is_fast_lane()).count();
        if self.band() != PressureBand::Critical || active_compute <= 1 {
            return None;
        }
        if self.preempt_in_flight.is_some() {
            return None;
        }
        if self
            .preempt_cooldown_until
            .is_some_and(|until| now_sec < until)
        {
            self.critical_since = None;
            return None;
        }

        let since = *self.critical_since.get_or_insert(now_sec);
        if now_sec - since < self.config.critical_preempt_persist_sec {
            return None;
        }

        let victim = select_preemption_victim(active, self.config.preempt_min_victim_bytes)?;
        self.preempt_in_flight = Some(victim.clone());
        self.critical_since = None;
        Some(victim)
    }

    /// Marks an in-flight preemption as reaped and starts the post-preemption cooldown before the
    /// `Critical` persistence timer may re-arm.
    pub fn on_preemption_complete(&mut self, drv_path: &DrvPath, now_sec: f64) {
        if self.preempt_in_flight.as_ref() == Some(drv_path) {
            self.preempt_in_flight = None;
        }
        self.preempt_cooldown_until = Some(now_sec + self.config.preempt_cooldown_sec);
        self.critical_since = None;
    }

    /// Records a launched build for Yellow pacing and Green ARC-ramp pacing.
    /// Fast-lane (`Fetch` and `is_lightweight`) launches do not arm Yellow compute pacing or
    /// reset solo starvation/PSI timers.
    pub fn record_launch(
        &mut self,
        mode: ScheduleMode,
        is_lightweight: bool,
        now_sec: f64,
        uses_arc_reclaim: bool,
    ) {
        if uses_arc_reclaim {
            self.last_arc_launch_at = Some(now_sec);
        }
        if mode == ScheduleMode::Fetch || is_lightweight {
            return;
        }
        self.last_launch_at = Some(now_sec);
        self.solo_psi_grace_since = None;
        self.solo_starvation_since = None;
    }

    pub fn record_planned_launch(&mut self, launch: &PlannedLaunch, now_sec: f64) {
        self.record_launch(
            launch.mode,
            launch.is_lightweight,
            now_sec,
            launch.uses_arc_reclaim,
        );
    }
}

/// Selects the preemption victim in `Critical` state:
/// non-exclusive, non-`force_solo`, non-fast-lane (`!is_fast_lane()`) active compute builds with
/// `live_commit_bytes >= min_victim_bytes`, ranking eligible candidates by effective makespan cost
/// `(elapsed_sec - slack_sec.max(0.0)).max(0.0)` ascending (high-slack jobs shed before critical-path
/// bottlenecks), breaking ties by `elapsed_sec` ascending, then `live_commit_bytes` descending, then
/// `drv_path` ascending. Falls back to largest `live_commit_bytes` if none meets `min_victim_bytes`.
/// Never preempts when `active_compute <= 1`.
pub fn select_preemption_victim(active: &[ActiveBuild], min_victim_bytes: u64) -> Option<DrvPath> {
    let active_compute = active.iter().filter(|j| !j.is_fast_lane()).count();
    if active_compute <= 1 {
        return None;
    }

    let eligible: Vec<&ActiveBuild> = active
        .iter()
        .filter(|j| !j.mode.is_exclusive() && !j.force_solo && !j.is_fast_lane() && !j.preempting)
        .collect();
    if eligible.is_empty() {
        return None;
    }

    let heavy_enough: Vec<&ActiveBuild> = eligible
        .iter()
        .copied()
        .filter(|j| j.live_commit_bytes >= min_victim_bytes)
        .collect();

    if !heavy_enough.is_empty() {
        heavy_enough
            .into_iter()
            .min_by(|a, b| {
                effective_makespan_cost_sec(a)
                    .total_cmp(&effective_makespan_cost_sec(b))
                    .then_with(|| {
                        clean_nonneg_sec(a.elapsed_sec).total_cmp(&clean_nonneg_sec(b.elapsed_sec))
                    })
                    .then_with(|| b.live_commit_bytes.cmp(&a.live_commit_bytes))
                    .then_with(|| a.drv_path.cmp(&b.drv_path))
            })
            .map(|j| j.drv_path.clone())
    } else {
        eligible
            .into_iter()
            .max_by(|a, b| {
                a.live_commit_bytes
                    .cmp(&b.live_commit_bytes)
                    .then_with(|| {
                        effective_makespan_cost_sec(b).total_cmp(&effective_makespan_cost_sec(a))
                    })
                    .then_with(|| {
                        clean_nonneg_sec(b.elapsed_sec).total_cmp(&clean_nonneg_sec(a.elapsed_sec))
                    })
                    .then_with(|| b.drv_path.cmp(&a.drv_path))
            })
            .map(|j| j.drv_path.clone())
    }
}

fn clean_nonneg_sec(v: f64) -> f64 {
    if v.is_finite() && v > 0.0 { v } else { 0.0 }
}

fn effective_makespan_cost_sec(build: &ActiveBuild) -> f64 {
    let elapsed = clean_nonneg_sec(build.elapsed_sec);
    let slack = clean_nonneg_sec(build.slack_sec);
    (elapsed - slack).max(0.0)
}
