use std::collections::HashMap;

use crate::config::policy::BudgetsConfig;
use crate::control::drain::DrainController;
use crate::control::pressure::{PressureConfig, PressureController, is_memory_exhausted};
use crate::control::sizer::{
    AllocationReason, BatchPlan, SizerCandidate, SizerContext, effective_admit_mem_bytes,
    effective_core_footprint_for, max_ram_fitting_cores, min_parallel_cores, plan_ready_batch,
    resolve_core_bounds,
};
use crate::types::{
    ActiveBuild, BuildKind, BuildTiming, CgroupStats, DeferReason, DrainTarget, DrvPath, GIB,
    HostCapabilities, ModeSource, PkgProfile, PressureBand, SAFE_TAIL_MIN_HELD_RAM_BYTES,
    ScheduleMode, SwapKind, SystemSnapshot,
};

pub const MAX_CONCURRENT_FETCHES: u16 = 4;
pub const MAX_CONCURRENT_LIGHTWEIGHT: u16 = 4;
pub const ARC_PACE_MIN_COMMIT_BYTES: u64 = GIB;
pub const TAIL_PHASE_MIN_FORECAST_BYTES: u64 = SAFE_TAIL_MIN_HELD_RAM_BYTES;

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

#[derive(Clone, Debug)]
pub struct LaunchCandidate<'a> {
    pub drv_path: &'a DrvPath,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub build_kind: BuildKind,
    pub is_lightweight: bool,
    pub quiet_host: bool,
    pub profile: Option<&'a PkgProfile>,
    pub timing: BuildTiming,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub force_solo: bool,
    pub retry_cores_cap: Option<u16>,
    /// Memory multiplier from `RetryConstraint` (`1.0` normally; `1.25..=2.0` after OOM retries).
    pub retry_mem_multiplier: f64,
    pub critical_path_sec: f64,
    pub downstream_critical_path_sec: f64,
    pub downstream_compute_count: usize,
    pub downstream_compute_work_sec: f64,
    pub should_reprobe: bool,
    pub is_mem_heavy: bool,
}

impl<'a> LaunchCandidate<'a> {
    pub fn as_sizer_candidate(&self) -> SizerCandidate<'a> {
        SizerCandidate {
            drv_path: self.drv_path,
            mode: self.mode,
            mode_source: self.mode_source,
            build_kind: self.build_kind,
            profile: self.profile,
            timing: self.timing,
            manual_min_cores: self.manual_min_cores,
            manual_max_cores: self.manual_max_cores,
            retry_cores_cap: self.retry_cores_cap,
            retry_mem_multiplier: self.retry_mem_multiplier,
            critical_path_sec: self.critical_path_sec,
            downstream_critical_path_sec: self.downstream_critical_path_sec,
            downstream_compute_count: self.downstream_compute_count,
            downstream_compute_work_sec: self.downstream_compute_work_sec,
            should_reprobe: self.should_reprobe,
            is_mem_heavy: self.is_mem_heavy,
        }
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
    config: AdmissionConfig,
    pressure: PressureController,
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
        Self {
            budgets,
            caps,
            config,
            pressure,
            critical_since: None,
            preempt_in_flight: None,
            preempt_cooldown_until: None,
            last_launch_at: None,
            last_arc_launch_at: None,
            solo_psi_grace_since: None,
            solo_starvation_since: None,
        }
    }

    pub fn capabilities(&self) -> &HostCapabilities {
        &self.caps
    }

    pub fn set_capabilities(&mut self, caps: HostCapabilities) {
        self.pressure
            .set_psi_mem_io_available(caps.psi_mem_io_available);
        self.caps = caps;
    }

    pub fn band(&self) -> PressureBand {
        self.pressure.band()
    }

    pub fn arc_alpha(&self) -> f64 {
        self.arc_alpha_for_band(self.band())
    }

    fn arc_alpha_for_band(&self, band: PressureBand) -> f64 {
        match band {
            PressureBand::Green => self.config.arc_alpha_green,
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.config.arc_alpha_yellow
            }
        }
    }

    pub fn core_budget(&self, host_threads: u16) -> u16 {
        let t = if host_threads > 0 {
            host_threads
        } else {
            self.caps.host_threads
        };
        match self.band() {
            PressureBand::Green => self.budgets.resolved_green_cores(t),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.budgets.resolved_yellow_cores(t)
            }
        }
    }

    pub fn solo_core_budget(&self, host_threads: u16) -> u16 {
        let t = if host_threads > 0 {
            host_threads
        } else {
            self.caps.host_threads
        };
        match self.band() {
            PressureBand::Green => self.budgets.resolved_solo_cores(t),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                self.budgets.resolved_yellow_cores(t)
            }
        }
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

    /// Maximum concurrent `is_lightweight` fast-lane builds: `min(4, max_jobs, uid_cap)` (>= 1).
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

    /// Updates the 4-state swap-topology + PSI hysteresis controller.
    /// Returns `Some((old, new))` if the pressure band changed.
    pub fn update_pressure(
        &mut self,
        snapshot: &SystemSnapshot,
        now_sec: f64,
    ) -> Option<(PressureBand, PressureBand)> {
        let alpha_green = self.config.arc_alpha_green;
        let alpha_yellow = self.config.arc_alpha_yellow;
        let changed = self.pressure.update(
            snapshot,
            |band| {
                let alpha = match band {
                    PressureBand::Green => alpha_green,
                    PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                        alpha_yellow
                    }
                };
                snapshot.effective_ram_bytes(alpha)
            },
            now_sec,
        );
        self.sync_pressure_timers(now_sec);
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

    /// Scales `arc_pace_min_reclaim_bytes` with host RAM: `min(configured_cap, 0.10 * host_ram)`
    /// (default cap 4 GiB) so smaller ZFS hosts pace reclaim proportionally.
    pub fn scaled_arc_pace_min_reclaim_bytes(&self, host_mem_total_bytes: u64) -> u64 {
        let cap = self.config.arc_pace_min_reclaim_bytes;
        if host_mem_total_bytes == 0 {
            return cap;
        }
        cap.min(host_mem_total_bytes / 10)
    }

    fn needs_arc_ramp_pacing(
        &self,
        mode: ScheduleMode,
        is_lightweight: bool,
        estimated_commit_bytes: u64,
        direct_remaining_bytes: u64,
        arc_reclaimable_bytes: u64,
        host_mem_total_bytes: u64,
    ) -> bool {
        if mode == ScheduleMode::Fetch
            || is_lightweight
            || estimated_commit_bytes < self.config.arc_pace_min_commit_bytes
        {
            return false;
        }
        let min_reclaim = self.scaled_arc_pace_min_reclaim_bytes(host_mem_total_bytes);
        estimated_commit_bytes > direct_remaining_bytes && arc_reclaimable_bytes > min_reclaim
    }

    /// Computes live admission headroom using unified in-RAM conservation (`ram_commit_bytes`
    /// computed via `CgroupStats::ram_commit_bytes_with_swap_factor(snapshot.zram_ram_factor())`
    /// and `snapshot.mem.reserve_bytes()`), forcing `ram_used = 0` during the initial warmup
    /// window and releasing unmaterialized peak reserve once a job reaches a safe tail phase.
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
            let ram_used = if job.elapsed_sec < warmup {
                0
            } else if let Some(slice_ram) = slice_fallback {
                (u128::from(slice_ram) * u128::from(job.predicted_peak_bytes.max(1)))
                    .checked_div(mature_pred_total)
                    .unwrap_or(0) as u64
            } else {
                job.ram_commit_bytes
            };
            let remaining_forecast = if job.is_in_safe_tail() {
                job.predicted_peak_bytes
                    .min(ram_used.max(TAIL_PHASE_MIN_FORECAST_BYTES))
            } else {
                job.predicted_peak_bytes
            };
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
    /// Requires `active_compute >= 2` (excluding `Fetch` and `is_lightweight` fast-lane builds),
    /// no preemption already in flight, 30s post-preemption cooldown elapsed, and 15s continuous
    /// `Critical` persistence.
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

    /// Marks an in-flight preemption as reaped and starts the mandatory 30s cooldown before the
    /// 15s `Critical` persistence timer may re-arm.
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

    /// Three-phase atomic batch dispatch planner:
    /// 1. Fast-lane (`Fetch` + `Lightweight`) and `Exclusive`/`force_solo` solo gates,
    /// 2. Eligible compute filtering + pure stateless `sizer::plan_ready_batch`,
    /// 3. Ordered commit against running virtual headroom and Yellow/ARC pacing (falling back
    ///    to disk-only solo swap spill + 120s starvation guard on an empty compute host).
    #[allow(clippy::too_many_arguments)]
    pub fn plan_next_launches(
        &mut self,
        ready_fetch: &[LaunchCandidate<'_>],
        ready_lightweight: &[LaunchCandidate<'_>],
        ready_compute: &[LaunchCandidate<'_>],
        unstarted_compute: &[SizerCandidate<'_>],
        active: &[ActiveBuild],
        snapshot: &SystemSnapshot,
        drain: &mut DrainController,
        auto_apply_profiles: bool,
        now_sec: f64,
    ) -> DispatchPlan {
        let active_fetch = active
            .iter()
            .filter(|j| j.mode == ScheduleMode::Fetch)
            .count();
        let active_lightweight = active
            .iter()
            .filter(|j| j.mode != ScheduleMode::Fetch && j.is_lightweight)
            .count();
        let active_compute = active.iter().filter(|j| !j.is_fast_lane()).count();
        let active_total = active.len();

        if active_compute > 0 {
            self.solo_psi_grace_since = None;
            self.solo_starvation_since = None;
        }

        if ready_fetch.is_empty() && ready_lightweight.is_empty() && ready_compute.is_empty() {
            return DispatchPlan::default();
        }

        if active.iter().any(|j| j.mode.is_exclusive() || j.force_solo) {
            return DispatchPlan {
                launches: Vec::new(),
                defer_reason: Some(DeferReason::ExclusiveDraining),
            };
        }

        if active.is_empty() && is_memory_exhausted(snapshot) {
            return DispatchPlan {
                launches: Vec::new(),
                defer_reason: Some(DeferReason::MemoryExhaustedHalt),
            };
        }

        match self.band() {
            PressureBand::Red if !active.is_empty() => {
                return DispatchPlan {
                    launches: Vec::new(),
                    defer_reason: Some(DeferReason::PressureRed),
                };
            }
            PressureBand::Critical if !active.is_empty() => {
                return DispatchPlan {
                    launches: Vec::new(),
                    defer_reason: Some(DeferReason::PressureCritical),
                };
            }
            _ => {}
        }

        let uid_cap = self.caps.effective_uid_cap().map(usize::from);
        if uid_cap.is_some_and(|cap| active_total >= cap) {
            return DispatchPlan {
                launches: Vec::new(),
                defer_reason: Some(DeferReason::UidPoolExhausted),
            };
        }

        let host_threads = if snapshot.host_threads > 0 {
            snapshot.host_threads
        } else {
            self.caps.host_threads.max(1)
        };
        let host_mem_total = if snapshot.mem.mem_total_bytes > 0 {
            snapshot.mem.mem_total_bytes
        } else {
            self.caps.mem_total_bytes
        };
        let headroom = self.compute_headroom(snapshot, active);
        let pool_cores = self.core_budget(host_threads);
        let solo_cores = self.solo_core_budget(host_threads);
        let mut last_defer: Option<DeferReason> = None;

        // Phase 1A: Exclusive build gate (never batched; blocks Fetch/Lightweight via DrainTarget).
        // Prefer the currently targeted Exclusive derivation so a newer higher-CP Exclusive sibling
        // cannot deadlock against `DrainTarget::Exclusive(target)`.
        let targeted_excl = match drain.target() {
            DrainTarget::Exclusive(target_drv) => ready_compute
                .iter()
                .find(|c| c.drv_path == target_drv && c.mode.is_exclusive()),
            _ => None,
        };
        if let Some(excl) =
            targeted_excl.or_else(|| ready_compute.iter().find(|c| c.mode.is_exclusive()))
        {
            let has_other_fit = self.has_other_ram_fitting_ready(
                excl.drv_path,
                ready_fetch,
                ready_lightweight,
                ready_compute,
                active_fetch,
                active_lightweight,
                drain,
                headroom.effective_ram_bytes,
                pool_cores,
                host_threads,
                host_mem_total,
                auto_apply_profiles,
            );
            match self.evaluate_exclusive_or_force_solo(
                excl,
                snapshot,
                active,
                active_compute,
                headroom,
                solo_cores,
                host_threads,
                host_mem_total,
                auto_apply_profiles,
                has_other_fit,
                drain,
                now_sec,
            ) {
                Ok(launch) => {
                    return DispatchPlan {
                        launches: vec![launch],
                        defer_reason: None,
                    };
                }
                Err(reason) => {
                    return DispatchPlan {
                        launches: Vec::new(),
                        defer_reason: Some(reason),
                    };
                }
            }
        }

        // Phase 1B: Top-ready `force_solo` retry on an idle host (never batched).
        if active.is_empty()
            && let Some(top_solo) = ready_compute
                .first()
                .filter(|c| c.force_solo && !c.mode.is_exclusive())
        {
            let has_other_fit = self.has_other_ram_fitting_ready(
                top_solo.drv_path,
                ready_fetch,
                ready_lightweight,
                ready_compute,
                active_fetch,
                active_lightweight,
                drain,
                headroom.effective_ram_bytes,
                pool_cores,
                host_threads,
                host_mem_total,
                auto_apply_profiles,
            );
            match self.evaluate_exclusive_or_force_solo(
                top_solo,
                snapshot,
                active,
                active_compute,
                headroom,
                solo_cores,
                host_threads,
                host_mem_total,
                auto_apply_profiles,
                has_other_fit,
                drain,
                now_sec,
            ) {
                Ok(launch) => {
                    return DispatchPlan {
                        launches: vec![launch],
                        defer_reason: None,
                    };
                }
                Err(reason) => {
                    if matches!(drain.target(), DrainTarget::ReservedGiant(_)) {
                        return DispatchPlan {
                            launches: Vec::new(),
                            defer_reason: Some(reason),
                        };
                    }
                    last_defer.get_or_insert(reason);
                }
            }
        }

        // Phase 1C: Fast-lane dispatch (`Fetch` then `Lightweight`).
        // Both are gated by DrainController, Red/Critical, MemoryExhaustedHalt, uid_cap,
        // per-lane caps, and admit_budget_bytes, and are exempt from Yellow/ARC pacing.
        let mut launches = Vec::new();
        let mut rem_admit_bytes = headroom.admit_budget_bytes;
        let mut rem_direct_bytes = headroom
            .direct_ram_bytes
            .saturating_sub(headroom.unmaterialized_bytes);
        let mut planned_total = active_total;
        let mut planned_fetch = active_fetch;
        let mut planned_lightweight = active_lightweight;

        let fetch_cap = usize::from(self.fetch_cap());
        for cand in ready_fetch {
            if uid_cap.is_some_and(|cap| planned_total >= cap) {
                last_defer.get_or_insert(DeferReason::UidPoolExhausted);
                break;
            }
            if planned_fetch >= fetch_cap {
                last_defer.get_or_insert(DeferReason::FetchCapReached);
                break;
            }
            if let Err(reason) = drain.allows_launch(cand.drv_path, cand.mode) {
                last_defer.get_or_insert(reason);
                continue;
            }
            let predicted = effective_admit_mem_bytes(&cand.as_sizer_candidate(), 1);
            if predicted > rem_admit_bytes && snapshot.mem.mem_total_bytes > 0 {
                last_defer.get_or_insert(DeferReason::MemHeadroomInsufficient);
                continue;
            }
            launches.push(PlannedLaunch {
                drv_path: cand.drv_path.clone(),
                mode: cand.mode,
                is_lightweight: false,
                cores: 1,
                estimated_commit_bytes: predicted,
                effective_core_footprint: 0,
                uses_arc_reclaim: false,
                solo_with_swap: false,
                forced_progress: false,
                reason: "fetch_fast_lane",
            });
            rem_admit_bytes = rem_admit_bytes.saturating_sub(predicted);
            rem_direct_bytes = rem_direct_bytes.saturating_sub(predicted);
            planned_total += 1;
            planned_fetch += 1;
        }

        let lw_cap = self.lightweight_cap();
        for cand in ready_lightweight {
            if uid_cap.is_some_and(|cap| planned_total >= cap) {
                last_defer.get_or_insert(DeferReason::UidPoolExhausted);
                break;
            }
            if planned_lightweight >= lw_cap {
                break;
            }
            if cand.mode != ScheduleMode::Parallel
                || cand.force_solo
                || cand.retry_cores_cap.is_some()
            {
                continue;
            }
            if let Err(reason) = drain.allows_launch(cand.drv_path, cand.mode) {
                last_defer.get_or_insert(reason);
                continue;
            }
            let predicted = effective_admit_mem_bytes(&cand.as_sizer_candidate(), 1);
            if predicted > rem_admit_bytes && snapshot.mem.mem_total_bytes > 0 {
                last_defer.get_or_insert(DeferReason::MemHeadroomInsufficient);
                continue;
            }
            launches.push(PlannedLaunch {
                drv_path: cand.drv_path.clone(),
                mode: cand.mode,
                is_lightweight: true,
                cores: 1,
                estimated_commit_bytes: predicted,
                effective_core_footprint: 0,
                uses_arc_reclaim: false,
                solo_with_swap: false,
                forced_progress: false,
                reason: "lightweight_fast_lane",
            });
            rem_admit_bytes = rem_admit_bytes.saturating_sub(predicted);
            rem_direct_bytes = rem_direct_bytes.saturating_sub(predicted);
            planned_total += 1;
            planned_lightweight += 1;
        }

        if ready_compute.is_empty() {
            return DispatchPlan {
                defer_reason: if launches.is_empty() {
                    last_defer
                } else {
                    None
                },
                launches,
            };
        }

        // Phase 2: Compute capacity gates + candidate filtering + pure batch planning.
        let remaining_uids = uid_cap.map_or(usize::MAX, |cap| cap.saturating_sub(planned_total));
        if remaining_uids == 0 {
            return DispatchPlan {
                defer_reason: if launches.is_empty() {
                    last_defer.or(Some(DeferReason::UidPoolExhausted))
                } else {
                    Some(DeferReason::UidPoolExhausted)
                },
                launches,
            };
        }

        let max_compute_jobs = usize::from(self.max_jobs());
        let slots_avail = max_compute_jobs
            .saturating_sub(active_compute)
            .min(remaining_uids);
        if slots_avail == 0 {
            return DispatchPlan {
                defer_reason: Some(DeferReason::MaxJobsReached),
                launches,
            };
        }

        if self.band() == PressureBand::Yellow
            && self
                .last_launch_at
                .is_some_and(|t| now_sec - t < self.config.yellow_pace_sec)
        {
            return DispatchPlan {
                defer_reason: Some(DeferReason::YellowPacing),
                launches,
            };
        }

        let active_has_heavy = active.iter().any(|j| !j.is_fast_lane() && j.is_mem_heavy);
        let cores_used = active
            .iter()
            .map(|j| u32::from(j.active_core_footprint()))
            .sum::<u32>()
            .min(u32::from(u16::MAX)) as u16;
        let cores_avail = pool_cores.saturating_sub(cores_used);

        let mut eligible_compute: Vec<&LaunchCandidate<'_>> =
            Vec::with_capacity(ready_compute.len());
        let mut sizer_ready: Vec<SizerCandidate<'_>> = Vec::with_capacity(ready_compute.len());

        for cand in ready_compute {
            if cand.mode == ScheduleMode::Fetch
                || cand.is_lightweight
                || cand.mode.is_exclusive()
                || cand.force_solo
            {
                if cand.force_solo && !active.is_empty() {
                    last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                }
                continue;
            }
            if let Err(reason) = drain.allows_launch(cand.drv_path, cand.mode) {
                last_defer.get_or_insert(reason);
                continue;
            }

            let mut sc = cand.as_sizer_candidate();
            let bounds = resolve_core_bounds(
                &sc,
                pool_cores,
                host_threads,
                host_mem_total,
                auto_apply_profiles,
            );
            let min_c = min_parallel_cores(&sc, bounds, pool_cores, headroom.effective_ram_bytes);
            let min_pred = effective_admit_mem_bytes(&sc, min_c);
            let dynamically_heavy =
                cand.is_mem_heavy || self.caps.is_mem_heavy(min_pred, cand.profile);
            sc.is_mem_heavy = dynamically_heavy;

            if self.band() == PressureBand::Yellow && active_has_heavy && dynamically_heavy {
                last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                continue;
            }

            eligible_compute.push(cand);
            sizer_ready.push(sc);
        }

        if eligible_compute.is_empty() {
            // If only non-top `force_solo` retries remain on an empty host, allow solo evaluation.
            if active.is_empty()
                && launches.is_empty()
                && let Some(solo) = ready_compute
                    .iter()
                    .find(|c| c.force_solo && drain.allows_launch(c.drv_path, c.mode).is_ok())
            {
                match self.evaluate_exclusive_or_force_solo(
                    solo,
                    snapshot,
                    active,
                    active_compute,
                    headroom,
                    solo_cores,
                    host_threads,
                    host_mem_total,
                    auto_apply_profiles,
                    false,
                    drain,
                    now_sec,
                ) {
                    Ok(launch) => {
                        return DispatchPlan {
                            launches: vec![launch],
                            defer_reason: None,
                        };
                    }
                    Err(reason) => last_defer = Some(reason),
                }
            }
            return DispatchPlan {
                defer_reason: last_defer,
                launches,
            };
        }

        let sizer_ctx = SizerContext {
            host_threads,
            host_mem_total_bytes: host_mem_total,
            pool_cores,
            solo_cores,
            cores_avail,
            slots_avail,
            active_compute,
            effective_ram_bytes: headroom.effective_ram_bytes,
            admit_budget_bytes: rem_admit_bytes,
            allow_multiple_heavy_in_batch: self.band() != PressureBand::Yellow,
            auto_apply_profiles,
        };

        let batch_plan = plan_ready_batch(&sizer_ready, unstarted_compute, active, &sizer_ctx);

        // Phase 3: Commit planned batch in order against virtual headroom and pacing.
        match batch_plan {
            BatchPlan::WaitForCores { .. } => DispatchPlan {
                launches,
                defer_reason: Some(DeferReason::WaitingForCores),
            },
            BatchPlan::Launch(allocs) => {
                let by_drv: HashMap<&DrvPath, &LaunchCandidate<'_>> = eligible_compute
                    .iter()
                    .copied()
                    .map(|c| (c.drv_path, c))
                    .collect();

                let batch_pool = if allocs
                    .first()
                    .is_some_and(|a| a.reason == AllocationReason::Solo)
                {
                    solo_cores
                } else {
                    pool_cores
                };
                let mut rem_cores = batch_pool.saturating_sub(cores_used);
                let mut armed_yellow_pace = false;
                let mut armed_arc_pace = self
                    .last_arc_launch_at
                    .is_some_and(|t| now_sec - t < self.config.arc_pace_sec);
                let mut planned_has_heavy = active_has_heavy;
                let mut committed_compute = 0usize;

                for alloc in allocs {
                    let Some(&cand) = by_drv.get(&alloc.drv_path) else {
                        continue;
                    };
                    if self.band() == PressureBand::Yellow && armed_yellow_pace {
                        last_defer = Some(DeferReason::YellowPacing);
                        break;
                    }

                    let sc = cand.as_sizer_candidate();
                    let cores = alloc.cores.max(1);
                    let estimated_commit = effective_admit_mem_bytes(&sc, cores);
                    let footprint = effective_core_footprint_for(&sc, cores, batch_pool);

                    if estimated_commit > rem_admit_bytes {
                        last_defer.get_or_insert(DeferReason::MemHeadroomInsufficient);
                        continue;
                    }
                    if (active_compute > 0 || committed_compute > 0) && footprint > rem_cores {
                        last_defer.get_or_insert(DeferReason::CoreBudgetFull);
                        continue;
                    }

                    let is_heavy = self.caps.is_mem_heavy(estimated_commit, cand.profile);
                    if self.band() == PressureBand::Yellow && planned_has_heavy && is_heavy {
                        last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                        continue;
                    }

                    let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                        cand.mode,
                        false,
                        estimated_commit,
                        rem_direct_bytes,
                        headroom.arc_reclaimable_bytes,
                        host_mem_total,
                    );
                    if uses_arc_reclaim && armed_arc_pace {
                        last_defer = Some(DeferReason::ArcRampPacing);
                        if committed_compute > 0 {
                            break;
                        }
                        continue;
                    }

                    let reason = match alloc.reason {
                        AllocationReason::Solo => "solo_fits_ram_budget",
                        AllocationReason::Batch => "batch_fits_ram_budget",
                        AllocationReason::Backfill => "backfill_fits_ram_budget",
                    };
                    launches.push(PlannedLaunch {
                        drv_path: cand.drv_path.clone(),
                        mode: cand.mode,
                        is_lightweight: false,
                        cores,
                        estimated_commit_bytes: estimated_commit,
                        effective_core_footprint: footprint,
                        uses_arc_reclaim,
                        solo_with_swap: false,
                        forced_progress: false,
                        reason,
                    });
                    rem_admit_bytes = rem_admit_bytes.saturating_sub(estimated_commit);
                    rem_direct_bytes = rem_direct_bytes.saturating_sub(estimated_commit);
                    rem_cores = rem_cores.saturating_sub(footprint);
                    committed_compute += 1;
                    if is_heavy {
                        planned_has_heavy = true;
                    }
                    if self.band() == PressureBand::Yellow {
                        armed_yellow_pace = true;
                    }
                    if uses_arc_reclaim {
                        armed_arc_pace = true;
                    }
                }

                if committed_compute > 0 {
                    self.solo_psi_grace_since = None;
                    self.solo_starvation_since = None;
                }

                DispatchPlan {
                    defer_reason: if committed_compute == 0 {
                        last_defer
                    } else {
                        None
                    },
                    launches,
                }
            }
            BatchPlan::Empty => {
                if active_compute == 0 && launches.is_empty() {
                    let top = eligible_compute[0];
                    match self.evaluate_solo_progress(
                        top,
                        snapshot,
                        headroom,
                        solo_cores,
                        host_threads,
                        host_mem_total,
                        auto_apply_profiles,
                        now_sec,
                    ) {
                        Ok(launch) => {
                            return DispatchPlan {
                                launches: vec![launch],
                                defer_reason: None,
                            };
                        }
                        Err(reason) => {
                            return DispatchPlan {
                                launches,
                                defer_reason: Some(reason),
                            };
                        }
                    }
                }

                let reason = if cores_avail == 0 {
                    DeferReason::CoreBudgetFull
                } else {
                    DeferReason::MemHeadroomInsufficient
                };
                DispatchPlan {
                    launches,
                    defer_reason: last_defer.or(Some(reason)),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_exclusive_or_force_solo(
        &mut self,
        cand: &LaunchCandidate<'_>,
        snapshot: &SystemSnapshot,
        active: &[ActiveBuild],
        active_compute: usize,
        headroom: HeadroomSnapshot,
        solo_cores: u16,
        host_threads: u16,
        host_mem_total: u64,
        auto_apply_profiles: bool,
        has_other_ram_fitting_ready: bool,
        drain: &mut DrainController,
        now_sec: f64,
    ) -> Result<PlannedLaunch, DeferReason> {
        drain.allows_launch(cand.drv_path, cand.mode)?;

        if cand.mode.is_exclusive() {
            drain.check_exclusive_ready(
                snapshot,
                active_compute,
                active.len(),
                cand.quiet_host,
                now_sec,
            )?;
        } else if !active.is_empty() {
            return Err(DeferReason::HeavyCoScheduleBlocked);
        }

        if self.band() == PressureBand::Yellow
            && self
                .last_launch_at
                .is_some_and(|t| now_sec - t < self.config.yellow_pace_sec)
        {
            return Err(DeferReason::YellowPacing);
        }

        let sc = cand.as_sizer_candidate();
        let bounds = resolve_core_bounds(
            &sc,
            solo_cores,
            host_threads,
            host_mem_total,
            auto_apply_profiles,
        );

        if let Some(cores) = max_ram_fitting_cores(
            &sc,
            bounds.min_cores,
            bounds.max_cores,
            headroom.admit_budget_bytes,
        ) {
            let estimated_commit = effective_admit_mem_bytes(&sc, cores);
            let footprint = effective_core_footprint_for(&sc, cores, solo_cores);
            let direct_rem = headroom
                .direct_ram_bytes
                .saturating_sub(headroom.unmaterialized_bytes);
            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.mode,
                false,
                estimated_commit,
                direct_rem,
                headroom.arc_reclaimable_bytes,
                host_mem_total,
            );
            if uses_arc_reclaim
                && self
                    .last_arc_launch_at
                    .is_some_and(|t| now_sec - t < self.config.arc_pace_sec)
            {
                return Err(DeferReason::ArcRampPacing);
            }
            self.solo_psi_grace_since = None;
            self.solo_starvation_since = None;
            return Ok(PlannedLaunch {
                drv_path: cand.drv_path.clone(),
                mode: cand.mode,
                is_lightweight: false,
                cores,
                estimated_commit_bytes: estimated_commit,
                effective_core_footprint: footprint,
                uses_arc_reclaim,
                solo_with_swap: false,
                forced_progress: false,
                reason: if cand.mode.is_exclusive() {
                    "exclusive_solo"
                } else {
                    "force_solo"
                },
            });
        }

        if active_compute > 0 || has_other_ram_fitting_ready {
            return Err(DeferReason::MemHeadroomInsufficient);
        }

        self.evaluate_solo_progress(
            cand,
            snapshot,
            headroom,
            solo_cores,
            host_threads,
            host_mem_total,
            auto_apply_profiles,
            now_sec,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn has_other_ram_fitting_ready(
        &self,
        exclude_drv: &DrvPath,
        ready_fetch: &[LaunchCandidate<'_>],
        ready_lightweight: &[LaunchCandidate<'_>],
        ready_compute: &[LaunchCandidate<'_>],
        active_fetch: usize,
        active_lightweight: usize,
        drain: &DrainController,
        effective_ram_bytes: u64,
        pool_cores: u16,
        host_threads: u16,
        host_mem_total: u64,
        auto_apply_profiles: bool,
    ) -> bool {
        if active_fetch < usize::from(self.fetch_cap()) {
            for c in ready_fetch {
                if c.drv_path != exclude_drv
                    && drain.allows_launch(c.drv_path, c.mode).is_ok()
                    && effective_admit_mem_bytes(&c.as_sizer_candidate(), 1) <= effective_ram_bytes
                {
                    return true;
                }
            }
        }
        if active_lightweight < self.lightweight_cap() {
            for c in ready_lightweight {
                if c.drv_path != exclude_drv
                    && drain.allows_launch(c.drv_path, c.mode).is_ok()
                    && effective_admit_mem_bytes(&c.as_sizer_candidate(), 1) <= effective_ram_bytes
                {
                    return true;
                }
            }
        }
        for c in ready_compute {
            if c.drv_path != exclude_drv && drain.allows_launch(c.drv_path, c.mode).is_ok() {
                let sc = c.as_sizer_candidate();
                let bounds = resolve_core_bounds(
                    &sc,
                    pool_cores,
                    host_threads,
                    host_mem_total,
                    auto_apply_profiles,
                );
                let min_c = min_parallel_cores(&sc, bounds, pool_cores, effective_ram_bytes);
                if effective_admit_mem_bytes(&sc, min_c) <= effective_ram_bytes {
                    return true;
                }
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_solo_progress(
        &mut self,
        cand: &LaunchCandidate<'_>,
        snapshot: &SystemSnapshot,
        headroom: HeadroomSnapshot,
        solo_cores: u16,
        host_threads: u16,
        host_mem_total: u64,
        auto_apply_profiles: bool,
        now_sec: f64,
    ) -> Result<PlannedLaunch, DeferReason> {
        let sc = cand.as_sizer_candidate();
        let bounds = resolve_core_bounds(
            &sc,
            solo_cores,
            host_threads,
            host_mem_total,
            auto_apply_profiles,
        );
        let direct_remaining_bytes = headroom
            .direct_ram_bytes
            .saturating_sub(headroom.unmaterialized_bytes);

        // Step 1: solo spill into disk swap headroom ONLY (0 on ZramOnly and swapless hosts).
        if headroom.solo_swap_headroom_bytes > 0 {
            let max_solo_cores = (bounds.max_cores / 2).max(2).min(bounds.max_cores).max(1);
            let solo_min_cores = bounds.min_cores.min(max_solo_cores);
            let ram_plus_swap = headroom
                .admit_budget_bytes
                .saturating_add(headroom.solo_swap_headroom_bytes);

            if let Some(assigned) =
                max_ram_fitting_cores(&sc, solo_min_cores, max_solo_cores, ram_plus_swap)
            {
                self.solo_starvation_since = None;
                if matches!(self.band(), PressureBand::Red | PressureBand::Critical) {
                    let since = *self.solo_psi_grace_since.get_or_insert(now_sec);
                    if now_sec - since < self.config.solo_swap_psi_grace_sec {
                        return Err(if self.band() == PressureBand::Critical {
                            DeferReason::PressureCritical
                        } else {
                            DeferReason::PressureRed
                        });
                    }
                } else {
                    self.solo_psi_grace_since = None;
                }

                let solo_predicted_bytes = effective_admit_mem_bytes(&sc, assigned);
                let effective_core_footprint =
                    effective_core_footprint_for(&sc, assigned, solo_cores);
                let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                    cand.mode,
                    false,
                    solo_predicted_bytes,
                    direct_remaining_bytes,
                    headroom.arc_reclaimable_bytes,
                    host_mem_total,
                );
                return Ok(PlannedLaunch {
                    drv_path: cand.drv_path.clone(),
                    mode: cand.mode,
                    is_lightweight: false,
                    cores: assigned,
                    estimated_commit_bytes: solo_predicted_bytes,
                    effective_core_footprint,
                    uses_arc_reclaim,
                    solo_with_swap: true,
                    forced_progress: false,
                    reason: "solo_with_swap",
                });
            }
        }

        // Step 2: per-derivation starvation guard (120s) when swap headroom cannot satisfy peak.
        self.solo_psi_grace_since = None;
        let since = match &self.solo_starvation_since {
            Some((tracked_drv, started)) if tracked_drv == cand.drv_path => *started,
            _ => {
                self.solo_starvation_since = Some((cand.drv_path.clone(), now_sec));
                now_sec
            }
        };
        let swap_safe = match snapshot.mem.swap.kind() {
            SwapKind::DiskOnly | SwapKind::Hybrid => {
                snapshot.mem.swap.disk_swap_used_ratio().unwrap_or(0.0) < 0.85
            }
            SwapKind::ZramOnly => snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0) < 0.90,
            SwapKind::None => !is_memory_exhausted(snapshot),
        };
        if now_sec - since >= self.config.max_starvation_wait_sec && swap_safe {
            let max_force_cores = match snapshot.mem.swap.kind() {
                SwapKind::None | SwapKind::ZramOnly => 2,
                SwapKind::DiskOnly | SwapKind::Hybrid => 4,
            };
            let forced_cores = bounds.max_cores.clamp(1, max_force_cores);
            let forced_predicted_bytes = effective_admit_mem_bytes(&sc, forced_cores);
            let effective_core_footprint =
                effective_core_footprint_for(&sc, forced_cores, solo_cores);
            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.mode,
                false,
                forced_predicted_bytes,
                direct_remaining_bytes,
                headroom.arc_reclaimable_bytes,
                host_mem_total,
            );
            return Ok(PlannedLaunch {
                drv_path: cand.drv_path.clone(),
                mode: cand.mode,
                is_lightweight: false,
                cores: forced_cores,
                estimated_commit_bytes: forced_predicted_bytes,
                effective_core_footprint,
                uses_arc_reclaim,
                solo_with_swap: headroom.solo_swap_headroom_bytes > 0,
                forced_progress: true,
                reason: "solo_starvation_force_admit",
            });
        }

        Err(DeferReason::MemHeadroomInsufficient)
    }
}

/// Selects the preemption victim in `Critical` state:
/// non-exclusive, non-`force_solo`, non-fast-lane (`!is_fast_lane()`) active compute builds with
/// `live_commit_bytes >= min_victim_bytes` (1 GiB), preferring smallest `elapsed_sec` (least work
/// lost) and tie-breaking by largest `live_commit_bytes`. Falls back to largest `live_commit_bytes`
/// if none exceeds 1 GiB. Never preempts when `active_compute <= 1`.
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
                a.elapsed_sec
                    .total_cmp(&b.elapsed_sec)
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
                    .then_with(|| b.elapsed_sec.total_cmp(&a.elapsed_sec))
                    .then_with(|| b.drv_path.cmp(&a.drv_path))
            })
            .map(|j| j.drv_path.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::policy::QuietGateConfig;
    use crate::types::{
        Accelerator, DaemonConfig, MIB, MemInfo, PkgKey, PsiMetric, SwapInfo, ZfsArc,
    };

    fn drv(name: &str) -> DrvPath {
        DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv"))
    }

    fn workstation_caps(static_uids: Option<u16>) -> HostCapabilities {
        HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            mem_total_bytes: 128 * GIB,
            swap_kind: SwapKind::DiskOnly,
            zfs_present: true,
            psi_mem_io_available: true,
            psi_cpu_available: true,
            dedicated_build_slice: true,
            cgroup_attribution_available: true,
            daemon: DaemonConfig {
                build_users_group: static_uids.map(|_| "nixbld".into()),
                static_build_users: static_uids,
                ..Default::default()
            },
            daemon_cpu_weight: None,
            user_slice_cpu_weight: None,
            daemon_nice: None,
            daemon_cpu_sched_policy: None,
            daemon_io_weight: None,
        }
    }

    fn workstation_snapshot(
        mem_avail_gib: u64,
        arc_gib: u64,
        swap_used_pct: f64,
    ) -> SystemSnapshot {
        let swap_total = 128 * GIB;
        let swap_used = (swap_total as f64 * swap_used_pct) as u64;
        SystemSnapshot {
            timestamp_unix: 1_700_000_000,
            mem: MemInfo {
                mem_total_bytes: 128 * GIB,
                mem_available_bytes: mem_avail_gib * GIB,
                swap: SwapInfo {
                    disk_total_bytes: swap_total,
                    disk_used_bytes: swap_used,
                    ..Default::default()
                },
            },
            psi_memory: PsiMetric::default(),
            psi_io: PsiMetric::default(),
            build_io_psi: None,
            psi_cpu: Some(PsiMetric::default()),
            user_psi_cpu: None,
            system_psi_cpu: None,
            host_cpu_busy_ratio: Some(0.05),
            non_build_busy_cores: None,
            zfs_arc: (arc_gib > 0).then_some(ZfsArc {
                size_bytes: arc_gib * GIB,
                c_min_bytes: 4 * GIB,
                c_max_bytes: 124 * GIB,
                dnode_size_bytes: 4 * GIB,
            }),
            loadavg_1m: 1.0,
            host_threads: 32,
            nix_build_slice_ram_commit_bytes: None,
            nix_build_slice_oom_kills: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn active_job(
        name: &str,
        mode: ScheduleMode,
        is_lightweight: bool,
        cores: u16,
        predicted_gib: u64,
        live_gib: u64,
        ram_gib: u64,
        elapsed_sec: f64,
        is_mem_heavy: bool,
    ) -> ActiveBuild {
        ActiveBuild {
            drv_path: drv(name),
            pkg_key: PkgKey::from(name),
            mode,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: mode.is_exclusive(),
            force_solo: mode.is_exclusive(),
            is_mem_heavy,
            is_lightweight,
            assigned_cores: cores,
            effective_core_footprint: if mode == ScheduleMode::Fetch || is_lightweight {
                0
            } else {
                cores
            },
            predicted_peak_bytes: predicted_gib * GIB,
            live_commit_bytes: live_gib * GIB,
            ram_commit_bytes: ram_gib * GIB,
            est_wall_sec: 120.0,
            started_unix: 1_700_000_000,
            elapsed_sec,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 2,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: 64 * GIB,
            preempting: false,
        }
    }

    fn candidate<'a>(
        drv_path: &'a DrvPath,
        mode: ScheduleMode,
        build_kind: BuildKind,
    ) -> LaunchCandidate<'a> {
        let timing = build_kind.initial_timing();
        let is_lightweight = build_kind == BuildKind::Lightweight && mode == ScheduleMode::Parallel;
        LaunchCandidate {
            drv_path,
            mode,
            mode_source: ModeSource::Default,
            build_kind,
            is_lightweight,
            quiet_host: mode.is_exclusive(),
            profile: None,
            timing,
            manual_min_cores: None,
            manual_max_cores: None,
            force_solo: mode.is_exclusive(),
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec: timing.wall_sec_at(4).max(1.0),
            downstream_critical_path_sec: 0.0,
            downstream_compute_count: 0,
            downstream_compute_work_sec: 0.0,
            should_reprobe: false,
            is_mem_heavy: matches!(
                build_kind,
                BuildKind::Cuda | BuildKind::Rocm | BuildKind::ExclusivePgo
            ),
        }
    }

    fn plan_compute_only(
        ctrl: &mut AdmissionController,
        compute: &[LaunchCandidate<'_>],
        active: &[ActiveBuild],
        snap: &SystemSnapshot,
        drain: &mut DrainController,
        now_sec: f64,
    ) -> DispatchPlan {
        let unstarted: Vec<SizerCandidate<'_>> = compute
            .iter()
            .map(LaunchCandidate::as_sizer_candidate)
            .collect();
        ctrl.plan_next_launches(
            &[],
            &[],
            compute,
            &unstarted,
            active,
            snap,
            drain,
            true,
            now_sec,
        )
    }

    #[test]
    fn fast_lane_fetch_and_lightweight_enforce_all_five_invariants() {
        // Host with max_jobs = 8 and static UID pool = 10.
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(10)));
        assert_eq!(ctrl.fetch_cap(), 4);
        assert_eq!(ctrl.lightweight_cap(), 4);

        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(80, 0, 0.0);
        let d_fetch = drv("src");
        let d_lw1 = drv("lw1");
        let d_lw2 = drv("lw2");

        // All 8 compute slots full (using all 28 compute cores): Fetch & Lightweight STILL admit
        // with 0 core footprint up to remaining UID slots (10 - 8 = 2)!
        let active_full: Vec<ActiveBuild> = (0..8)
            .map(|i| {
                active_job(
                    &format!("c{i}"),
                    ScheduleMode::Parallel,
                    false,
                    4,
                    2,
                    1,
                    1,
                    20.0,
                    false,
                )
            })
            .collect();
        let plan = ctrl.plan_next_launches(
            &[candidate(&d_fetch, ScheduleMode::Fetch, BuildKind::Fetch)],
            &[
                candidate(&d_lw1, ScheduleMode::Parallel, BuildKind::Lightweight),
                candidate(&d_lw2, ScheduleMode::Parallel, BuildKind::Lightweight),
            ],
            &[],
            &[],
            &active_full,
            &snap,
            &mut drain,
            true,
            0.0,
        );
        assert_eq!(plan.launches.len(), 2);
        assert_eq!(plan.launches[0].drv_path, d_fetch);
        assert_eq!(plan.launches[0].effective_core_footprint, 0);
        assert!(!plan.launches[0].is_lightweight);
        assert_eq!(plan.launches[1].drv_path, d_lw1);
        assert_eq!(plan.launches[1].cores, 1);
        assert_eq!(plan.launches[1].effective_core_footprint, 0);
        assert!(plan.launches[1].is_lightweight);

        // lightweight_cap scales down on small hosts (4T/8G -> max_jobs = 2 -> cap = 2).
        let small_caps = HostCapabilities {
            host_threads: 4,
            mem_total_bytes: 8 * GIB,
            swap_kind: SwapKind::DiskOnly,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let small_ctrl = AdmissionController::new(BudgetsConfig::default(), small_caps);
        assert_eq!(small_ctrl.lightweight_cap(), 2);
        assert_eq!(small_ctrl.fetch_cap(), 2);

        // Active Lightweight does NOT break Strict Solo for a lone ready compute build!
        let mut ctrl32 =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let active_lw = vec![active_job(
            "lw-running",
            ScheduleMode::Parallel,
            true,
            1,
            0,
            0,
            0,
            0.5,
            false,
        )];
        let d_big = drv("llvm");
        let solo_plan = plan_compute_only(
            &mut ctrl32,
            &[candidate(
                &d_big,
                ScheduleMode::Parallel,
                BuildKind::BigParallel,
            )],
            &active_lw,
            &snap,
            &mut drain,
            1.0,
        );
        assert_eq!(solo_plan.launches.len(), 1);
        assert_eq!(solo_plan.launches[0].cores, 32);

        // DrainController ReservedGiant blocks Lightweight (while keeping non-force_solo Fetch).
        let d_giant = drv("giant");
        drain.update_reservation(
            Some(crate::control::drain::TopReadyJob {
                drv_path: &d_giant,
                min_mem_bytes: 40 * GIB,
                force_solo: false,
            }),
            60 * GIB,
            20 * GIB,
            1,
            0.0,
        );
        drain.update_reservation(
            Some(crate::control::drain::TopReadyJob {
                drv_path: &d_giant,
                min_mem_bytes: 40 * GIB,
                force_solo: false,
            }),
            60 * GIB,
            20 * GIB,
            1,
            60.0,
        );
        let drained_plan = ctrl32.plan_next_launches(
            &[candidate(&d_fetch, ScheduleMode::Fetch, BuildKind::Fetch)],
            &[candidate(
                &d_lw1,
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
            )],
            &[],
            &[],
            &active_lw,
            &snap,
            &mut drain,
            true,
            61.0,
        );
        assert_eq!(drained_plan.launches.len(), 1);
        assert_eq!(drained_plan.launches[0].drv_path, d_fetch);

        // In Yellow pressure: Lightweight is exempt from YellowPacing AND does not arm it!
        let mut yellow_ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut yellow_drain = DrainController::new(QuietGateConfig::default());
        let mut yellow_snap = workstation_snapshot(80, 0, 0.0);
        yellow_snap.psi_memory.some_avg10 = 12.0;
        yellow_ctrl.update_pressure(&yellow_snap, 0.0);
        assert_eq!(yellow_ctrl.band(), PressureBand::Yellow);

        yellow_ctrl.record_launch(ScheduleMode::Parallel, false, 0.0, false);
        let lw_during_pace = yellow_ctrl.plan_next_launches(
            &[],
            &[candidate(
                &d_lw1,
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
            )],
            &[candidate(
                &d_big,
                ScheduleMode::Parallel,
                BuildKind::Standard,
            )],
            &[],
            &[],
            &yellow_snap,
            &mut yellow_drain,
            true,
            2.0,
        );
        assert_eq!(lw_during_pace.launches.len(), 1);
        assert_eq!(lw_during_pace.launches[0].drv_path, d_lw1);
        assert_eq!(lw_during_pace.defer_reason, Some(DeferReason::YellowPacing));

        // Recording the Lightweight launch must NOT reset the Yellow pacing clock!
        yellow_ctrl.record_planned_launch(&lw_during_pace.launches[0], 9.0);
        let after_pace = plan_compute_only(
            &mut yellow_ctrl,
            &[candidate(
                &d_big,
                ScheduleMode::Parallel,
                BuildKind::Standard,
            )],
            &[],
            &yellow_snap,
            &mut yellow_drain,
            10.5,
        );
        assert_eq!(after_pace.launches.len(), 1);

        // 1 heavy compute + 1 Lightweight in Critical must NEVER trigger preemption!
        let mut crit_ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut crit_snap = workstation_snapshot(10, 0, 0.50);
        crit_snap.psi_memory.full_avg10 = 30.0;
        crit_ctrl.update_pressure(&crit_snap, 0.0);
        assert_eq!(crit_ctrl.band(), PressureBand::Critical);
        let one_heavy_one_lw = vec![
            active_job(
                "h1",
                ScheduleMode::Parallel,
                false,
                8,
                20,
                18,
                18,
                100.0,
                true,
            ),
            active_job("lw", ScheduleMode::Parallel, true, 1, 0, 0, 0, 1.0, false),
        ];
        assert_eq!(crit_ctrl.check_preemption(&one_heavy_one_lw, 20.0), None);
        assert_eq!(select_preemption_victim(&one_heavy_one_lw, GIB), None);
    }

    #[test]
    fn atomic_batch_dispatch_launches_balanced_wave_and_paces_second_item_on_warm_arc() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let d1 = drv("big1");
        let d2 = drv("big2");

        // Ample direct RAM: both BigParallel jobs launch atomically at [15c, 15c] on B_green=30.
        let cold_snap = workstation_snapshot(80, 0, 0.0);
        let cands = vec![
            candidate(&d1, ScheduleMode::Parallel, BuildKind::BigParallel),
            candidate(&d2, ScheduleMode::Parallel, BuildKind::BigParallel),
        ];
        let plan = plan_compute_only(&mut ctrl, &cands, &[], &cold_snap, &mut drain, 0.0);
        assert_eq!(plan.launches.len(), 2);
        assert_eq!(plan.launches[0].cores, 15);
        assert_eq!(plan.launches[1].cores, 15);

        // Warm ZFS ARC (direct_ram == 0, 50 GiB reclaimable): item 0 launches at its balanced
        // 15c width while item 1 stops cleanly on ArcRampPacing for 9s!
        let warm_arc = workstation_snapshot(6, 54, 0.0);
        let warm_plan = plan_compute_only(&mut ctrl, &cands, &[], &warm_arc, &mut drain, 0.0);
        assert_eq!(warm_plan.launches.len(), 1);
        assert_eq!(warm_plan.launches[0].drv_path, d1);
        assert_eq!(warm_plan.launches[0].cores, 15);
        assert!(warm_plan.launches[0].uses_arc_reclaim);
        ctrl.record_planned_launch(&warm_plan.launches[0], 0.0);

        // At t=4s, item 1 is still ARC-paced; at t=9s it admits into the reserved 15 cores.
        let active_one = vec![active_job(
            "big1",
            ScheduleMode::Parallel,
            false,
            15,
            16,
            1,
            1,
            4.0,
            false,
        )];
        let paced = plan_compute_only(
            &mut ctrl,
            &cands[1..],
            &active_one,
            &warm_arc,
            &mut drain,
            4.0,
        );
        assert!(paced.launches.is_empty());
        assert_eq!(paced.defer_reason, Some(DeferReason::ArcRampPacing));

        let unpaced = plan_compute_only(
            &mut ctrl,
            &cands[1..],
            &active_one,
            &warm_arc,
            &mut drain,
            9.0,
        );
        assert_eq!(unpaced.launches.len(), 1);
        assert_eq!(unpaced.launches[0].drv_path, d2);
        assert_eq!(unpaced.launches[0].cores, 15);
    }

    #[test]
    fn stateless_tail_phase_core_release_and_restore_on_install_check_phase() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(80, 0, 0.0);

        // Active 24c build leaves 4c free (below BigParallel's 7c floor -> WaitingForCores).
        let mut running = active_job(
            "orca",
            ScheduleMode::Parallel,
            false,
            24,
            10,
            4,
            4,
            60.0,
            false,
        );
        let d_next = drv("next-big");
        let next_cands = vec![candidate(
            &d_next,
            ScheduleMode::Parallel,
            BuildKind::BigParallel,
        )];

        let waiting = plan_compute_only(
            &mut ctrl,
            &next_cands,
            std::slice::from_ref(&running),
            &snap,
            &mut drain,
            1.0,
        );
        assert!(waiting.launches.is_empty());
        assert_eq!(waiting.defer_reason, Some(DeferReason::WaitingForCores));

        // Entering fixupPhase dynamically drops active_core_footprint() from 24 -> 1 (29c free!).
        running.update_phase(Some("fixupPhase".into()));
        assert_eq!(running.active_core_footprint(), 1);
        let released = plan_compute_only(
            &mut ctrl,
            &next_cands,
            std::slice::from_ref(&running),
            &snap,
            &mut drain,
            2.0,
        );
        assert_eq!(released.launches.len(), 1);
        assert_eq!(released.launches[0].cores, 29);

        // Benign post-fixup hook (`postPatchMkspecs`) keeps safe-tail core release active!
        running.update_phase(Some("postPatchMkspecs".into()));
        assert!(running.is_in_safe_tail());
        assert_eq!(running.active_core_footprint(), 1);
        let hook_released = plan_compute_only(
            &mut ctrl,
            &next_cands,
            std::slice::from_ref(&running),
            &snap,
            &mut drain,
            2.5,
        );
        assert_eq!(hook_released.launches.len(), 1);
        assert_eq!(hook_released.launches[0].cores, 29);

        // Transitioning into installCheckPhase restores active_core_footprint() back to 24!
        running.update_phase(Some("installCheckPhase".into()));
        assert!(!running.is_in_safe_tail());
        assert_eq!(running.active_core_footprint(), 24);
        let restored = plan_compute_only(
            &mut ctrl,
            &next_cands,
            std::slice::from_ref(&running),
            &snap,
            &mut drain,
            3.0,
        );
        assert!(restored.launches.is_empty());
        assert_eq!(restored.defer_reason, Some(DeferReason::WaitingForCores));
    }

    #[test]
    fn solo_giant_uses_disk_swap_only_and_zram_only_caps_force_admit_at_2_cores() {
        let d_cuda = drv("cuda");
        let mut drain = DrainController::new(QuietGateConfig::default());

        // DiskOnly host: CUDA (4G + 2253M/c). E_ram = 1.6G, E_swap = 11.9G -> total 13.5G.
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut tight_disk = workstation_snapshot(8, 0, 0.0);
        tight_disk.mem.swap.disk_total_bytes = 28 * GIB;
        tight_disk.mem.swap.disk_used_bytes = 0;

        let plan = plan_compute_only(
            &mut ctrl,
            &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &tight_disk,
            &mut drain,
            0.0,
        );
        assert_eq!(plan.launches.len(), 1);
        assert_eq!(plan.launches[0].cores, 4);
        assert!(plan.launches[0].solo_with_swap);
        assert!(!plan.launches[0].forced_progress);

        // ZramOnly host: solo_swap_headroom == 0; defers at t=10s and force-admits at 2c at t=130s.
        let zram_caps = HostCapabilities {
            host_threads: 16,
            mem_total_bytes: 16 * GIB,
            swap_kind: SwapKind::ZramOnly,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let mut zram_ctrl = AdmissionController::new(BudgetsConfig::default(), zram_caps);
        let zram_snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 16 * GIB,
                mem_available_bytes: 4 * GIB,
                swap: SwapInfo {
                    zram_total_bytes: 16 * GIB,
                    zram_used_bytes: 2 * GIB,
                    zram_mem_used_bytes: 512 * MIB,
                    ..Default::default()
                },
            },
            host_threads: 16,
            ..Default::default()
        };
        let defer = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            10.0,
        );
        assert!(defer.launches.is_empty());
        assert_eq!(
            defer.defer_reason,
            Some(DeferReason::MemHeadroomInsufficient)
        );

        let forced = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            130.0,
        );
        assert_eq!(forced.launches.len(), 1);
        assert_eq!(forced.launches[0].cores, 2);
        assert!(!forced.launches[0].solo_with_swap);
        assert!(forced.launches[0].forced_progress);
    }

    #[test]
    fn unified_unmat_uses_zram_ram_factor_and_tail_phase_releases_reserve() {
        let ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let zram_snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 32 * GIB,
                mem_available_bytes: 16 * GIB,
                swap: SwapInfo {
                    zram_total_bytes: 8 * GIB,
                    zram_used_bytes: 4 * GIB,
                    zram_mem_used_bytes: GIB,
                    ..Default::default()
                },
            },
            host_threads: 16,
            ..Default::default()
        };

        let cg_stats = CgroupStats {
            anon_bytes: 6 * GIB,
            swap_current_bytes: 4 * GIB,
            ..Default::default()
        };
        let ram_commit = sample_ram_commit_bytes(&cg_stats, &zram_snap);
        assert_eq!(ram_commit, 7 * GIB);

        let mut job = active_job(
            "a",
            ScheduleMode::Parallel,
            false,
            8,
            10,
            10,
            0,
            30.0,
            false,
        );
        job.ram_commit_bytes = ram_commit;
        let hr = ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job));
        assert_eq!(hr.unmaterialized_bytes, 3 * GIB);

        // Tail phase releases unmaterialized peak reserve; installPhase retains it.
        job.predicted_peak_bytes = 32 * GIB;
        job.ram_commit_bytes = 2 * GIB;
        job.update_phase(Some("installPhase".into()));
        assert_eq!(
            ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            30 * GIB
        );
        job.update_phase(Some("fixupPhase".into()));
        assert_eq!(
            ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            0
        );
        // Custom post-fixup hook preserves safe-tail RAM release; installCheckPhase restores it.
        job.update_phase(Some("postPatchMkspecs".into()));
        assert_eq!(
            ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            0
        );
        job.update_phase(Some("installCheckPhase".into()));
        assert_eq!(
            ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            30 * GIB
        );
    }

    #[test]
    fn yellow_blocks_heavy_co_scheduling_and_critical_preemption_works_with_cooldown() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let d_heavy2 = drv("heavy2");

        let mut yellow_snap = workstation_snapshot(80, 40, 0.0);
        yellow_snap.psi_memory.some_avg10 = 12.0;
        ctrl.update_pressure(&yellow_snap, 0.0);
        assert_eq!(ctrl.band(), PressureBand::Yellow);

        let active_heavy = active_job(
            "h1",
            ScheduleMode::Parallel,
            false,
            8,
            24,
            10,
            10,
            30.0,
            true,
        );
        let plan = plan_compute_only(
            &mut ctrl,
            &[candidate(
                &d_heavy2,
                ScheduleMode::Parallel,
                BuildKind::Cuda,
            )],
            std::slice::from_ref(&active_heavy),
            &yellow_snap,
            &mut drain,
            5.0,
        );
        assert!(plan.launches.is_empty());
        assert_eq!(plan.defer_reason, Some(DeferReason::HeavyCoScheduleBlocked));

        let mut crit = workstation_snapshot(10, 0, 0.50);
        crit.psi_memory.full_avg10 = 30.0;
        ctrl.update_pressure(&crit, 10.0);
        assert_eq!(ctrl.band(), PressureBand::Critical);

        let big1 = active_job(
            "big1",
            ScheduleMode::Parallel,
            false,
            8,
            20,
            18,
            18,
            120.0,
            true,
        );
        let big2 = active_job(
            "big2",
            ScheduleMode::Parallel,
            false,
            8,
            20,
            12,
            12,
            40.0,
            true,
        );
        let fetch = active_job("fetch", ScheduleMode::Fetch, false, 1, 0, 0, 0, 2.0, false);
        let excl = active_job(
            "pgo",
            ScheduleMode::Exclusive,
            false,
            16,
            20,
            15,
            15,
            10.0,
            true,
        );

        let active = vec![big1, big2.clone(), fetch, excl];
        assert_eq!(ctrl.check_preemption(&active, 24.9), None);
        let victim = ctrl.check_preemption(&active, 25.0).unwrap();
        assert_eq!(victim, big2.drv_path);

        ctrl.on_preemption_complete(&victim, 27.0);
        assert_eq!(ctrl.check_preemption(&active, 56.0), None);
        assert_eq!(ctrl.check_preemption(&active, 57.0), None);
        assert_eq!(ctrl.check_preemption(&active, 72.0), Some(big2.drv_path));
    }

    #[test]
    fn memory_exhaustion_retry_multiplier_slice_fallback_and_per_drv_starvation_work() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let d_a = drv("giant-a");
        let d_b = drv("giant-b");

        // MemoryExhaustedHalt pauses dispatch when active is empty and RAM/swap are exhausted.
        let exhausted = workstation_snapshot(2, 0, 0.92);
        let halted = plan_compute_only(
            &mut ctrl,
            &[candidate(
                &d_a,
                ScheduleMode::Parallel,
                BuildKind::BigParallel,
            )],
            &[],
            &exhausted,
            &mut drain,
            0.0,
        );
        assert!(halted.launches.is_empty());
        assert_eq!(halted.defer_reason, Some(DeferReason::MemoryExhaustedHalt));

        // Retry memory multiplier scales predicted commit and right-sizes solo cores downward.
        let tight = workstation_snapshot(18, 0, 0.0); // E_ram = 18 - 6.4 = 11.6 GiB
        let mut retry_cand = candidate(&d_a, ScheduleMode::Parallel, BuildKind::BigParallel);
        retry_cand.retry_mem_multiplier = 1.5; // (1G + 1G*c) * 1.5 <= 11.6G -> c <= 6
        let retry_plan = plan_compute_only(&mut ctrl, &[retry_cand], &[], &tight, &mut drain, 1.0);
        assert_eq!(retry_plan.launches.len(), 1);
        assert_eq!(retry_plan.launches[0].cores, 6);
        assert_eq!(
            retry_plan.launches[0].estimated_commit_bytes,
            (7 * GIB * 3) / 2
        );

        // Slice RAM fallback runs ONLY when per-drv cgroup attribution is unavailable.
        let mut slice_snap = workstation_snapshot(64, 0, 0.0);
        slice_snap.nix_build_slice_ram_commit_bytes = Some(8 * GIB);
        let zero_ram_job = active_job(
            "idle",
            ScheduleMode::Parallel,
            false,
            8,
            10,
            0,
            0,
            20.0,
            false,
        );
        assert_eq!(
            ctrl.compute_headroom(&slice_snap, std::slice::from_ref(&zero_ram_job))
                .unmaterialized_bytes,
            10 * GIB
        );
        let mut no_cg_caps = workstation_caps(Some(32));
        no_cg_caps.cgroup_attribution_available = false;
        let ctrl_no_cg = AdmissionController::new(BudgetsConfig::default(), no_cg_caps);
        assert_eq!(
            ctrl_no_cg
                .compute_headroom(&slice_snap, std::slice::from_ref(&zero_ram_job))
                .unmaterialized_bytes,
            2 * GIB
        );

        // Per-derivation solo starvation timer: giant B must NOT inherit giant A's elapsed clock.
        let zram_caps = HostCapabilities {
            host_threads: 16,
            mem_total_bytes: 16 * GIB,
            swap_kind: SwapKind::ZramOnly,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let mut zram_ctrl = AdmissionController::new(BudgetsConfig::default(), zram_caps);
        let zram_snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 16 * GIB,
                mem_available_bytes: 4 * GIB,
                swap: SwapInfo {
                    zram_total_bytes: 16 * GIB,
                    zram_used_bytes: 2 * GIB,
                    zram_mem_used_bytes: 512 * MIB,
                    ..Default::default()
                },
            },
            host_threads: 16,
            ..Default::default()
        };
        let r1 = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_a, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            0.0,
        );
        assert_eq!(r1.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
        // Switching to d_b at t=115 resets the timer to 115.
        let r2 = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            115.0,
        );
        assert_eq!(r2.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
        let r3 = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            130.0,
        );
        assert_eq!(r3.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
        let r4 = plan_compute_only(
            &mut zram_ctrl,
            &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
            &[],
            &zram_snap,
            &mut drain,
            235.0,
        );
        assert_eq!(r4.launches.len(), 1);
        assert!(r4.launches[0].forced_progress);
    }

    #[test]
    fn targeted_exclusive_prevents_deadlock_when_higher_cp_exclusive_arrives() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let snap = workstation_snapshot(96, 0, 0.0);
        let excl_1 = drv("excl-1");
        let excl_2 = drv("excl-2");

        let mut drain = DrainController::new(QuietGateConfig::default());
        assert!(drain.request_exclusive(excl_1.clone()));

        let mut c2 = candidate(&excl_2, ScheduleMode::Exclusive, BuildKind::ExclusivePgo);
        c2.critical_path_sec = 4000.0;
        let mut c1 = candidate(&excl_1, ScheduleMode::Exclusive, BuildKind::ExclusivePgo);
        c1.critical_path_sec = 1800.0;

        // Higher-CP `excl_2` leads `ready_compute`, yet `DrainTarget::Exclusive(excl_1)` is armed:
        // admission must select and launch `excl_1` cleanly instead of deadlocking on `excl_2`.
        let plan = plan_compute_only(&mut ctrl, &[c2, c1], &[], &snap, &mut drain, 0.0);
        assert_eq!(plan.defer_reason, None);
        assert_eq!(plan.launches.len(), 1);
        assert_eq!(plan.launches[0].drv_path, excl_1);
        assert_eq!(plan.launches[0].cores, 32);
    }

    #[test]
    fn idle_host_solo_selection_commits_against_solo_cores_even_when_siblings_ready() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(96, 0, 0.0);

        let d_giant = drv("office-suite");
        let d_helper = drv("perl-xs-helper");

        let mut giant = candidate(&d_giant, ScheduleMode::Parallel, BuildKind::BigParallel);
        giant.timing = BuildTiming {
            serial_sec: 90.0,
            parallel_work_sec: 37_500.0,
            max_useful_cores: None,
        };
        giant.critical_path_sec = giant.timing.wall_sec_at(7);

        let mut helper = candidate(&d_helper, ScheduleMode::Serial, BuildKind::SingleCore);
        helper.timing = BuildTiming {
            serial_sec: 10.6,
            parallel_work_sec: 0.0,
            max_useful_cores: Some(1),
        };
        helper.critical_path_sec = 10.6;

        // Idle host with 2 ready compute derivations: giant chooses Solo at solo_cores (32c,
        // NOT capped to green_cores = 30c) and commits cleanly in Phase 3.
        let plan = plan_compute_only(&mut ctrl, &[giant, helper], &[], &snap, &mut drain, 0.0);
        assert_eq!(plan.defer_reason, None);
        assert_eq!(plan.launches.len(), 1);
        assert_eq!(plan.launches[0].drv_path, d_giant);
        assert_eq!(plan.launches[0].cores, 32);
        assert_eq!(plan.launches[0].effective_core_footprint, 32);
        assert_eq!(plan.launches[0].reason, "solo_fits_ram_budget");
    }
}
