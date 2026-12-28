use crate::config::policy::BudgetsConfig;
use crate::control::drain::DrainController;
use crate::control::pressure::{PressureConfig, PressureController, is_memory_exhausted};
use crate::control::sizer::{
    SizerCandidate, SizerContext, allocate_ready_queue, effective_admit_mem_bytes,
    max_ram_fitting_cores, resolve_core_bounds,
};
use crate::profiler::aggregator::predict_admit_mem_bytes;
use crate::types::{
    ActiveBuild, AdmissionDecision, CgroupStats, ColdPrior, DeferReason, DrvPath, GIB,
    HostCapabilities, MIB, PkgProfile, PressureBand, ScheduleMode, SwapKind, SystemSnapshot,
};

pub const MAX_CONCURRENT_FETCHES: u16 = 4;
pub const ARC_PACE_MIN_COMMIT_BYTES: u64 = GIB;
pub const TAIL_PHASE_MIN_FORECAST_BYTES: u64 = 512 * MIB;

/// Phases strictly after compilation, linking, testing, and installation where outputs are only
/// patched, stripped, or archived. Explicitly excludes `installPhase`, which can run heavy
/// parallel compilation or documentation generation.
pub fn is_safe_tail_phase(phase: Option<&str>) -> bool {
    matches!(
        phase,
        Some("fixupPhase" | "distPhase" | "stripPhase" | "pythonOutputDistPhase")
    )
}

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
pub struct AdmissionCandidate<'a> {
    pub drv_path: &'a DrvPath,
    pub mode: ScheduleMode,
    pub cold_prior: ColdPrior,
    pub quiet_host: bool,
    pub profile: Option<&'a PkgProfile>,
    pub rule_min_cores: Option<u16>,
    pub rule_max_cores: Option<u16>,
    pub force_solo: bool,
    pub retry_cores_cap: Option<u16>,
    /// Memory multiplier from `RetryConstraint` (`1.0` normally; `1.25..=2.0` after OOM retries).
    pub retry_mem_multiplier: f64,
    pub critical_path_sec: f64,
    /// Total launch-eligible ready compute derivations (used for Strict Solo Bottleneck detection).
    pub ready_compute_count: usize,
    /// Subsequent ready compute peers for water-filling lookahead `Q_k`.
    pub lookahead_peers: &'a [SizerCandidate<'a>],
    /// True when another launch-eligible ready job fits directly in `E_ram` (preferred over solo swap spill).
    pub has_other_ram_fitting_ready: bool,
}

impl<'a> AdmissionCandidate<'a> {
    pub fn as_sizer_candidate(&self) -> SizerCandidate<'a> {
        SizerCandidate {
            drv_path: self.drv_path,
            mode: self.mode,
            cold_prior: self.cold_prior,
            profile: self.profile,
            rule_min_cores: self.rule_min_cores,
            rule_max_cores: self.rule_max_cores,
            retry_cores_cap: self.retry_cores_cap,
            retry_mem_multiplier: self.retry_mem_multiplier,
            critical_path_sec: self.critical_path_sec,
        }
    }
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
        estimated_commit_bytes: u64,
        direct_remaining_bytes: u64,
        arc_reclaimable_bytes: u64,
        host_mem_total_bytes: u64,
    ) -> bool {
        if mode == ScheduleMode::Fetch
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
            let remaining_forecast = if is_safe_tail_phase(job.current_phase.as_deref()) {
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
    /// Requires `active_compute >= 2`, no preemption already in flight, 30s post-preemption
    /// cooldown elapsed, and 15s continuous `Critical` persistence.
    pub fn check_preemption(&mut self, active: &[ActiveBuild], now_sec: f64) -> Option<DrvPath> {
        let active_compute = active
            .iter()
            .filter(|j| j.mode != ScheduleMode::Fetch)
            .count();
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
    /// `Fetch` fast-lane launches do not arm Yellow compute pacing or reset solo timers.
    pub fn record_launch(&mut self, mode: ScheduleMode, now_sec: f64, uses_arc_reclaim: bool) {
        if uses_arc_reclaim {
            self.last_arc_launch_at = Some(now_sec);
        }
        if mode == ScheduleMode::Fetch {
            return;
        }
        self.last_launch_at = Some(now_sec);
        self.solo_psi_grace_since = None;
        self.solo_starvation_since = None;
    }

    /// Evaluates whether `cand` can be admitted now using UID-bounded Fetch fast-laning,
    /// queue-aware water-filling core sizing, dynamic `is_mem_heavy` co-schedule gating,
    /// cold-ARC ramp pacing, unified in-RAM conservation, and disk-only solo swap progress.
    pub fn evaluate(
        &mut self,
        cand: &AdmissionCandidate<'_>,
        snapshot: &SystemSnapshot,
        active: &[ActiveBuild],
        drain: &mut DrainController,
        now_sec: f64,
    ) -> AdmissionDecision {
        let active_fetch = active
            .iter()
            .filter(|j| j.mode == ScheduleMode::Fetch)
            .count();
        let active_compute = active.len().saturating_sub(active_fetch);

        if active_compute > 0 {
            self.solo_psi_grace_since = None;
            self.solo_starvation_since = None;
        }

        if let Err(reason) = self.check_launch_gates(
            cand,
            snapshot,
            active,
            active_compute,
            active_fetch,
            drain,
            now_sec,
        ) {
            return AdmissionDecision::Defer(reason);
        }

        let headroom = self.compute_headroom(snapshot, active);
        if cand.mode == ScheduleMode::Fetch {
            return self.evaluate_fetch(cand, snapshot, headroom);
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
        let cores_used = active
            .iter()
            .map(|j| u32::from(j.effective_core_footprint))
            .sum::<u32>()
            .min(u32::from(u16::MAX)) as u16;

        let sizer_cand = cand.as_sizer_candidate();
        let mut queue: Vec<SizerCandidate<'_>> = Vec::with_capacity(1 + cand.lookahead_peers.len());
        queue.push(sizer_cand.clone());
        queue.extend(
            cand.lookahead_peers
                .iter()
                .filter(|p| p.drv_path != cand.drv_path)
                .cloned(),
        );

        // Account for UIDs already occupied by active Fetch workers so water-filling allocates
        // all `B_green` cores across the compute jobs that can actually launch under `uid_cap`.
        let effective_max_compute_jobs = match self.caps.effective_uid_cap() {
            Some(uid_cap) => {
                let remaining_uids = usize::from(uid_cap).saturating_sub(active.len());
                let max_by_uid = active_compute
                    .saturating_add(remaining_uids)
                    .min(usize::from(u16::MAX)) as u16;
                self.max_jobs().min(max_by_uid).max(1)
            }
            None => self.max_jobs(),
        };

        let ready_compute = cand.ready_compute_count.max(queue.len());
        let sizer_ctx = SizerContext {
            host_threads,
            host_mem_total_bytes: host_mem_total,
            pressure_band: self.band(),
            budgets: self.budgets.clone(),
            max_jobs: effective_max_compute_jobs,
            active_compute,
            ready_compute,
            cores_used,
            admit_budget_bytes: headroom.admit_budget_bytes,
        };

        let Some(alloc) = allocate_ready_queue(&queue, &sizer_ctx).into_iter().next() else {
            return AdmissionDecision::Defer(DeferReason::CoreBudgetFull);
        };

        let pool_budget = if alloc.is_strict_solo {
            self.solo_core_budget(host_threads)
        } else {
            self.core_budget(host_threads)
        };
        let cores_avail = pool_budget.saturating_sub(cores_used);
        let min_cores = alloc.floor_cores;
        let target_cores = alloc.target_cores.min(cores_avail);
        if target_cores < min_cores {
            return AdmissionDecision::Defer(DeferReason::CoreBudgetFull);
        }

        match self.try_admit_in_ram(
            cand,
            &sizer_cand,
            min_cores,
            target_cores,
            pool_budget,
            cores_avail,
            headroom,
            host_mem_total,
            active,
            active_compute > 0,
            now_sec,
        ) {
            Ok(decision) => {
                self.solo_psi_grace_since = None;
                self.solo_starvation_since = None;
                return decision;
            }
            Err(DeferReason::MemHeadroomInsufficient) => {}
            Err(other) => return AdmissionDecision::Defer(other),
        }

        if active_compute > 0 || cand.has_other_ram_fitting_ready {
            return AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient);
        }

        let (_, solo_max_cores) = resolve_core_bounds(
            &sizer_cand,
            self.solo_core_budget(host_threads),
            host_threads,
            host_mem_total,
        );
        self.evaluate_solo_progress(
            cand,
            &sizer_cand,
            snapshot,
            min_cores,
            target_cores,
            solo_max_cores,
            pool_budget,
            headroom,
            host_mem_total,
            now_sec,
        )
    }

    fn evaluate_fetch(
        &self,
        cand: &AdmissionCandidate<'_>,
        snapshot: &SystemSnapshot,
        headroom: HeadroomSnapshot,
    ) -> AdmissionDecision {
        let predicted_bytes = predict_admit_mem_bytes(cand.profile, cand.cold_prior, 1);
        if predicted_bytes > headroom.admit_budget_bytes && snapshot.mem.mem_total_bytes > 0 {
            return AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient);
        }

        // Exempt lightweight Fetch jobs from ZFS ARC ramp pacing so warm ARC never stalls fetches.
        AdmissionDecision::Admit {
            cores: 1,
            estimated_commit_bytes: predicted_bytes,
            effective_core_footprint: 0,
            uses_arc_reclaim: false,
            solo_with_swap: false,
            forced_progress: false,
            reason: "fetch_fast_lane",
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn check_launch_gates(
        &self,
        cand: &AdmissionCandidate<'_>,
        snapshot: &SystemSnapshot,
        active: &[ActiveBuild],
        active_compute: usize,
        active_fetch: usize,
        drain: &mut DrainController,
        now_sec: f64,
    ) -> Result<(), DeferReason> {
        drain.allows_launch(cand.drv_path, cand.mode)?;
        if active.iter().any(|j| j.mode.is_exclusive() || j.force_solo) {
            return Err(DeferReason::ExclusiveDraining);
        }
        if cand.mode.is_exclusive() {
            drain.check_exclusive_ready(
                snapshot,
                active_compute,
                active.len(),
                cand.quiet_host,
                now_sec,
            )?;
        } else if cand.force_solo && !active.is_empty() {
            return Err(DeferReason::HeavyCoScheduleBlocked);
        }

        if active.is_empty() && is_memory_exhausted(snapshot) {
            return Err(DeferReason::MemoryExhaustedHalt);
        }

        // Enforce static `nixbld` UID pool ceiling across compute + fetch combined.
        if let Some(uid_cap) = self.caps.effective_uid_cap()
            && active.len() >= usize::from(uid_cap)
        {
            return Err(DeferReason::UidPoolExhausted);
        }

        if cand.mode == ScheduleMode::Fetch {
            if active_fetch >= usize::from(self.fetch_cap()) {
                return Err(DeferReason::FetchCapReached);
            }
        } else if active_compute >= usize::from(self.max_jobs()) {
            return Err(DeferReason::MaxJobsReached);
        }

        match self.band() {
            PressureBand::Red if !active.is_empty() => Err(DeferReason::PressureRed),
            PressureBand::Critical if !active.is_empty() => Err(DeferReason::PressureCritical),
            PressureBand::Yellow if cand.mode != ScheduleMode::Fetch => {
                if self
                    .last_launch_at
                    .is_some_and(|t| now_sec - t < self.config.yellow_pace_sec)
                {
                    return Err(DeferReason::YellowPacing);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_admit_in_ram(
        &self,
        cand: &AdmissionCandidate<'_>,
        sizer_cand: &SizerCandidate<'_>,
        min_cores: u16,
        target_cores: u16,
        pool_budget: u16,
        cores_avail: u16,
        headroom: HeadroomSnapshot,
        host_mem_total_bytes: u64,
        active: &[ActiveBuild],
        has_active_compute: bool,
        now_sec: f64,
    ) -> Result<AdmissionDecision, DeferReason> {
        // In Yellow, never co-schedule two dynamically heavy builds on this host.
        if self.band() == PressureBand::Yellow && active.iter().any(|j| j.is_mem_heavy) {
            let floor_pred = effective_admit_mem_bytes(sizer_cand, min_cores);
            if self.caps.is_mem_heavy(floor_pred, cand.profile) {
                return Err(DeferReason::HeavyCoScheduleBlocked);
            }
        }

        let (cores, estimated_commit, effective_core_footprint) = self.fit_candidate_in_budget(
            cand,
            sizer_cand,
            min_cores,
            target_cores,
            pool_budget,
            cores_avail,
            headroom.admit_budget_bytes,
            has_active_compute,
        )?;

        if self.band() == PressureBand::Yellow
            && active.iter().any(|j| j.is_mem_heavy)
            && self.caps.is_mem_heavy(estimated_commit, cand.profile)
        {
            return Err(DeferReason::HeavyCoScheduleBlocked);
        }

        let direct_remaining_bytes = headroom
            .direct_ram_bytes
            .saturating_sub(headroom.unmaterialized_bytes);
        let uses_arc_reclaim = self.needs_arc_ramp_pacing(
            cand.mode,
            estimated_commit,
            direct_remaining_bytes,
            headroom.arc_reclaimable_bytes,
            host_mem_total_bytes,
        );

        // Pace ARC-backed launches even in `Green` so cold-ARC starts never stampede reclaim.
        if uses_arc_reclaim
            && self
                .last_arc_launch_at
                .is_some_and(|t| now_sec - t < self.config.arc_pace_sec)
        {
            return Err(DeferReason::ArcRampPacing);
        }

        Ok(AdmissionDecision::Admit {
            cores,
            estimated_commit_bytes: estimated_commit,
            effective_core_footprint,
            uses_arc_reclaim,
            solo_with_swap: false,
            forced_progress: false,
            reason: "fits_ram_budget",
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_solo_progress(
        &mut self,
        cand: &AdmissionCandidate<'_>,
        sizer_cand: &SizerCandidate<'_>,
        snapshot: &SystemSnapshot,
        min_cores: u16,
        target_cores: u16,
        max_cores: u16,
        pool_budget: u16,
        headroom: HeadroomSnapshot,
        host_mem_total_bytes: u64,
        now_sec: f64,
    ) -> AdmissionDecision {
        let direct_remaining_bytes = headroom
            .direct_ram_bytes
            .saturating_sub(headroom.unmaterialized_bytes);

        // Step 2: solo spill into disk swap headroom ONLY (0 on ZramOnly and swapless hosts).
        // Uses `admit_budget_bytes` so any active Fetch unmaterialized reserve stays conserved.
        if headroom.solo_swap_headroom_bytes > 0 {
            let max_solo_cores = (target_cores / 2).max(2).min(max_cores).max(1);
            let solo_min_cores = min_cores.min(max_solo_cores);
            let ram_plus_swap = headroom
                .admit_budget_bytes
                .saturating_add(headroom.solo_swap_headroom_bytes);

            if let Some(solo_cores) =
                max_ram_fitting_cores(sizer_cand, solo_min_cores, max_solo_cores, ram_plus_swap)
            {
                self.solo_starvation_since = None;
                if matches!(self.band(), PressureBand::Red | PressureBand::Critical) {
                    let since = *self.solo_psi_grace_since.get_or_insert(now_sec);
                    if now_sec - since < self.config.solo_swap_psi_grace_sec {
                        return AdmissionDecision::Defer(
                            if self.band() == PressureBand::Critical {
                                DeferReason::PressureCritical
                            } else {
                                DeferReason::PressureRed
                            },
                        );
                    }
                } else {
                    self.solo_psi_grace_since = None;
                }

                let solo_predicted_bytes = effective_admit_mem_bytes(sizer_cand, solo_cores);
                let effective_core_footprint =
                    compute_core_footprint(cand, solo_cores, pool_budget);
                let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                    cand.mode,
                    solo_predicted_bytes,
                    direct_remaining_bytes,
                    headroom.arc_reclaimable_bytes,
                    host_mem_total_bytes,
                );
                return AdmissionDecision::Admit {
                    cores: solo_cores,
                    estimated_commit_bytes: solo_predicted_bytes,
                    effective_core_footprint,
                    uses_arc_reclaim,
                    solo_with_swap: true,
                    forced_progress: false,
                    reason: "solo_with_swap",
                };
            }
        }

        // Step 2 did not fit; clear its PSI grace timer before evaluating Step 3 starvation wait.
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
            // Bound forced-progress cores strictly to 2 (diskless/zram) or 4 (disk swap) for OOM
            // safety even if a manual rule requested a higher `minCores`.
            let max_force_cores = match snapshot.mem.swap.kind() {
                SwapKind::None | SwapKind::ZramOnly => 2,
                SwapKind::DiskOnly | SwapKind::Hybrid => 4,
            };
            let forced_cores = max_cores.clamp(1, max_force_cores);
            let forced_predicted_bytes = effective_admit_mem_bytes(sizer_cand, forced_cores);
            let effective_core_footprint = compute_core_footprint(cand, forced_cores, pool_budget);
            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.mode,
                forced_predicted_bytes,
                direct_remaining_bytes,
                headroom.arc_reclaimable_bytes,
                host_mem_total_bytes,
            );
            return AdmissionDecision::Admit {
                cores: forced_cores,
                estimated_commit_bytes: forced_predicted_bytes,
                effective_core_footprint,
                uses_arc_reclaim,
                solo_with_swap: headroom.solo_swap_headroom_bytes > 0,
                forced_progress: true,
                reason: "solo_starvation_force_admit",
            };
        }

        AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
    }

    #[allow(clippy::too_many_arguments)]
    fn fit_candidate_in_budget(
        &self,
        cand: &AdmissionCandidate<'_>,
        sizer_cand: &SizerCandidate<'_>,
        min_cores: u16,
        target_cores: u16,
        pool_budget: u16,
        cores_avail: u16,
        admit_budget_bytes: u64,
        has_active_compute: bool,
    ) -> Result<(u16, u64, u16), DeferReason> {
        let is_oversubscriber = cand.profile.is_some_and(|p| p.is_oversubscriber);
        if is_oversubscriber {
            let assigned_cores = target_cores;
            let footprint = compute_core_footprint(cand, assigned_cores, pool_budget);
            if has_active_compute && footprint > cores_avail {
                return Err(DeferReason::CoreBudgetFull);
            }
            let predicted_bytes = effective_admit_mem_bytes(sizer_cand, assigned_cores);
            if predicted_bytes <= admit_budget_bytes {
                return Ok((assigned_cores, predicted_bytes, footprint));
            }
            return Err(DeferReason::MemHeadroomInsufficient);
        }

        let Some(assigned_cores) =
            max_ram_fitting_cores(sizer_cand, min_cores, target_cores, admit_budget_bytes)
        else {
            return Err(DeferReason::MemHeadroomInsufficient);
        };
        let predicted_bytes = effective_admit_mem_bytes(sizer_cand, assigned_cores);
        let footprint = compute_core_footprint(cand, assigned_cores, pool_budget);
        if has_active_compute && footprint > cores_avail {
            return Err(DeferReason::CoreBudgetFull);
        }

        Ok((assigned_cores, predicted_bytes, footprint))
    }
}

/// Selects the preemption victim in `Critical` state:
/// non-exclusive, non-`force_solo`, non-fetch active builds with
/// `live_commit_bytes >= min_victim_bytes` (1 GiB), preferring smallest `elapsed_sec` (least work
/// lost) and tie-breaking by largest `live_commit_bytes`. Falls back to largest `live_commit_bytes`
/// if none exceeds 1 GiB. Never preempts when `active_compute <= 1`.
pub fn select_preemption_victim(active: &[ActiveBuild], min_victim_bytes: u64) -> Option<DrvPath> {
    let active_compute = active
        .iter()
        .filter(|j| j.mode != ScheduleMode::Fetch)
        .count();
    if active_compute <= 1 {
        return None;
    }

    let eligible: Vec<&ActiveBuild> = active
        .iter()
        .filter(|j| {
            !j.mode.is_exclusive()
                && !j.force_solo
                && j.mode != ScheduleMode::Fetch
                && !j.preempting
        })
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

fn compute_core_footprint(cand: &AdmissionCandidate<'_>, cores: u16, pool_budget: u16) -> u16 {
    if cand.mode == ScheduleMode::Fetch {
        return 0;
    }
    let Some(prof) = cand.profile else {
        return cores;
    };
    if !prof.is_oversubscriber {
        return cores;
    }

    // Prefer measured CPU parallelism directly so a build whose P50 parallelism <= assigned cores
    // never falls through to multiplying by PID/thread ratio.
    let empirical = if let Some(par) = prof.build_parallelism_p50 {
        par.ceil().clamp(0.0, f64::from(u16::MAX)) as u16
    } else if let Some(ratio) = prof.oversubscription_max
        && ratio > 1.0
    {
        (f64::from(cores) * ratio).ceil().min(f64::from(u16::MAX)) as u16
    } else {
        cores
    };

    empirical.clamp(cores, pool_budget.max(cores))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::policy::QuietGateConfig;
    use crate::types::{
        Accelerator, DaemonConfig, MIB, MemInfo, ModeSource, PkgKey, PsiMetric, SwapInfo, ZfsArc,
    };

    fn workstation_caps(static_uids: Option<u16>) -> HostCapabilities {
        HostCapabilities {
            host_threads: 32,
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
            host_cpu_busy_ratio: Some(0.05),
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
        cores: u16,
        predicted_gib: u64,
        live_gib: u64,
        ram_gib: u64,
        elapsed_sec: f64,
        is_mem_heavy: bool,
    ) -> ActiveBuild {
        ActiveBuild {
            drv_path: DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv")),
            pkg_key: PkgKey::from(name),
            mode,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: mode.is_exclusive(),
            force_solo: mode.is_exclusive(),
            is_mem_heavy,
            assigned_cores: cores,
            effective_core_footprint: if mode == ScheduleMode::Fetch {
                0
            } else {
                cores
            },
            predicted_peak_bytes: predicted_gib * GIB,
            live_commit_bytes: live_gib * GIB,
            ram_commit_bytes: ram_gib * GIB,
            started_unix: 1_700_000_000,
            elapsed_sec,
            current_phase: Some("buildPhase".into()),
            attempt: 1,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 2,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: 64 * GIB,
            preempting: false,
        }
    }

    fn candidate<'a>(
        drv: &'a DrvPath,
        mode: ScheduleMode,
        cold_prior: ColdPrior,
    ) -> AdmissionCandidate<'a> {
        AdmissionCandidate {
            drv_path: drv,
            mode,
            cold_prior,
            quiet_host: mode.is_exclusive(),
            profile: None,
            rule_min_cores: None,
            rule_max_cores: None,
            force_solo: false,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec: 100.0,
            ready_compute_count: 1,
            lookahead_peers: &[],
            has_other_ram_fitting_ready: false,
        }
    }

    #[test]
    fn fetch_fast_lane_bypasses_compute_max_jobs_uses_zero_cores_and_enforces_uid_and_fetch_caps() {
        // Host with J_max = 8 and static UID pool = 10.
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(10)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(80, 0, 0.0);
        let drv = DrvPath::from("/nix/store/11111111111111111111111111111111-src.drv");

        // All 8 compute slots full (using all 28 compute cores): Fetch STILL admits with 0 cores!
        let mut active: Vec<ActiveBuild> = (0..8)
            .map(|i| {
                active_job(
                    &format!("c{i}"),
                    ScheduleMode::Parallel,
                    4,
                    2,
                    1,
                    1,
                    20.0,
                    false,
                )
            })
            .collect();
        match ctrl.evaluate(
            &candidate(&drv, ScheduleMode::Fetch, ColdPrior::Fetch),
            &snap,
            &active,
            &mut drain,
            0.0,
        ) {
            AdmissionDecision::Admit {
                cores,
                effective_core_footprint,
                reason,
                ..
            } => {
                assert_eq!(cores, 1);
                assert_eq!(effective_core_footprint, 0);
                assert_eq!(reason, "fetch_fast_lane");
            }
            other => panic!("expected Fetch fast-lane admit, got {other:?}"),
        }

        // Fill the remaining 2 UID slots with fetches -> 10/10 UIDs used -> UidPoolExhausted.
        active.push(active_job(
            "f0",
            ScheduleMode::Fetch,
            1,
            0,
            0,
            0,
            1.0,
            false,
        ));
        active.push(active_job(
            "f1",
            ScheduleMode::Fetch,
            1,
            0,
            0,
            0,
            1.0,
            false,
        ));
        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv, ScheduleMode::Fetch, ColdPrior::Fetch),
                &snap,
                &active,
                &mut drain,
                1.0
            ),
            AdmissionDecision::Defer(DeferReason::UidPoolExhausted)
        );

        // With ample UIDs (32) and J_max = 8, fetch_cap = min(4, 8) = 4.
        let mut ctrl32 =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        assert_eq!(ctrl32.fetch_cap(), 4);
        let four_fetches: Vec<ActiveBuild> = (0..4)
            .map(|i| {
                active_job(
                    &format!("f{i}"),
                    ScheduleMode::Fetch,
                    1,
                    0,
                    0,
                    0,
                    1.0,
                    false,
                )
            })
            .collect();
        assert_eq!(
            ctrl32.evaluate(
                &candidate(&drv, ScheduleMode::Fetch, ColdPrior::Fetch),
                &snap,
                &four_fetches,
                &mut drain,
                2.0
            ),
            AdmissionDecision::Defer(DeferReason::FetchCapReached)
        );

        // On a 4T/8 GiB VM (J_max = 2), fetch_cap scales down to min(4, 2) = 2.
        let small_vm_caps = HostCapabilities {
            host_threads: 4,
            mem_total_bytes: 8 * GIB,
            swap_kind: SwapKind::DiskOnly,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let mut small_ctrl = AdmissionController::new(BudgetsConfig::default(), small_vm_caps);
        assert_eq!(small_ctrl.fetch_cap(), 2);
        assert_eq!(
            small_ctrl.evaluate(
                &candidate(&drv, ScheduleMode::Fetch, ColdPrior::Fetch),
                &snap,
                &four_fetches[..2],
                &mut drain,
                2.5
            ),
            AdmissionDecision::Defer(DeferReason::FetchCapReached)
        );

        // When effective_ram_bytes saturates to 0 (MemAvailable <= reserve_bytes), Fetch MUST
        // defer on MemHeadroomInsufficient rather than bypassing RAM checks.
        let zero_effective_snap = workstation_snapshot(4, 0, 0.0); // 4 GiB < 6.4 GiB reserve -> E_ram = 0
        assert_eq!(zero_effective_snap.effective_ram_bytes(0.70), 0);
        assert_eq!(
            ctrl32.evaluate(
                &candidate(&drv, ScheduleMode::Fetch, ColdPrior::Fetch),
                &zero_effective_snap,
                &[],
                &mut drain,
                3.0
            ),
            AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
        );
    }

    #[test]
    fn active_force_solo_build_blocks_all_siblings_and_is_immune_to_preemption() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(80, 0, 0.0);
        let sibling = DrvPath::from("/nix/store/11111111111111111111111111111111-sib.drv");
        let fetch = DrvPath::from("/nix/store/22222222222222222222222222222222-src.drv");

        let mut solo_retry = active_job("retry", ScheduleMode::Flaky, 4, 8, 6, 6, 10.0, false);
        solo_retry.force_solo = true;

        assert_eq!(
            ctrl.evaluate(
                &candidate(&sibling, ScheduleMode::Parallel, ColdPrior::Standard),
                &snap,
                std::slice::from_ref(&solo_retry),
                &mut drain,
                0.0
            ),
            AdmissionDecision::Defer(DeferReason::ExclusiveDraining)
        );
        assert_eq!(
            ctrl.evaluate(
                &candidate(&fetch, ScheduleMode::Fetch, ColdPrior::Fetch),
                &snap,
                std::slice::from_ref(&solo_retry),
                &mut drain,
                0.0
            ),
            AdmissionDecision::Defer(DeferReason::ExclusiveDraining)
        );

        let normal = active_job("normal", ScheduleMode::Parallel, 8, 12, 8, 8, 120.0, false);
        // Even though `solo_retry` has smaller elapsed_sec (10s < 120s), `force_solo` protects it.
        assert_eq!(
            select_preemption_victim(&[solo_retry, normal.clone()], GIB),
            Some(normal.drv_path)
        );
    }

    #[test]
    fn unified_unmat_uses_zram_ram_factor_and_respects_5s_warmup() {
        let ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));

        // ZramOnly host: 8 GiB zram, 4 GiB used, 1 GiB physical RAM -> zram_ram_factor = 0.25.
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
        // 6 GiB anon + 0.25 * 4 GiB zram = 7 GiB materialized in physical RAM.
        assert_eq!(ram_commit, 7 * GIB);

        let mut job = active_job("a", ScheduleMode::Parallel, 8, 10, 10, 0, 30.0, false);
        job.ram_commit_bytes = ram_commit;
        let hr = ctrl.compute_headroom(&zram_snap, &[job]);
        assert_eq!(hr.unmaterialized_bytes, 3 * GIB);
        assert_eq!(hr.solo_swap_headroom_bytes, 0);

        // Fresh job (< 5s warmup) forces ram_used = 0.
        let j_fresh = active_job("b", ScheduleMode::Parallel, 8, 10, 7, 7, 2.0, false);
        let hr_fresh = ctrl.compute_headroom(&zram_snap, &[j_fresh]);
        assert_eq!(hr_fresh.unmaterialized_bytes, 10 * GIB);
    }

    #[test]
    fn solo_giant_uses_disk_swap_only_and_zram_only_caps_force_admit_at_2_cores() {
        let drv = DrvPath::from("/nix/store/11111111111111111111111111111111-cuda.drv");
        let mut drain = DrainController::new(QuietGateConfig::default());

        // DiskOnly host: CUDA cold prior (4G + 2.2G/c). E_ram = 1.6G, E_swap = 11.9G -> total 13.5G.
        // Fits solo-with-swap at 4 cores (4G + 8.8G = 12.8G <= 13.5G < 4G + 11.0G = 15.0G).
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut tight_disk = workstation_snapshot(8, 0, 0.0);
        tight_disk.mem.swap.disk_total_bytes = 28 * GIB;
        tight_disk.mem.swap.disk_used_bytes = 0;
        match ctrl.evaluate(
            &candidate(&drv, ScheduleMode::Parallel, ColdPrior::Cuda),
            &tight_disk,
            &[],
            &mut drain,
            0.0,
        ) {
            AdmissionDecision::Admit {
                cores,
                solo_with_swap,
                forced_progress,
                ..
            } => {
                assert_eq!(cores, 4);
                assert!(solo_with_swap);
                assert!(!forced_progress);
            }
            other => panic!("expected solo_with_swap admit, got {other:?}"),
        }

        // ZramOnly host with 16 GiB zram and only 4 GiB available RAM: solo_swap_headroom == 0,
        // so it must NOT use zram as solo swap headroom, and after 120s starvation caps force-admit to 2 cores.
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
        assert_eq!(
            zram_ctrl.evaluate(
                &candidate(&drv, ScheduleMode::Parallel, ColdPrior::Cuda),
                &zram_snap,
                &[],
                &mut drain,
                10.0,
            ),
            AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
        );
        match zram_ctrl.evaluate(
            &candidate(&drv, ScheduleMode::Parallel, ColdPrior::Cuda),
            &zram_snap,
            &[],
            &mut drain,
            130.0,
        ) {
            AdmissionDecision::Admit {
                cores,
                solo_with_swap,
                forced_progress,
                ..
            } => {
                assert_eq!(cores, 2);
                assert!(!solo_with_swap);
                assert!(forced_progress);
            }
            other => panic!("expected diskless 2-core forced progress, got {other:?}"),
        }
    }

    #[test]
    fn yellow_blocks_dynamic_heavy_co_scheduling_and_critical_preemption_ignores_fetch_and_exclusive()
     {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let drv = DrvPath::from("/nix/store/11111111111111111111111111111111-heavy2.drv");

        let mut yellow_snap = workstation_snapshot(80, 40, 0.0);
        yellow_snap.psi_memory.some_avg10 = 12.0;
        ctrl.update_pressure(&yellow_snap, 0.0);
        assert_eq!(ctrl.band(), PressureBand::Yellow);

        let active_heavy = active_job("h1", ScheduleMode::Parallel, 8, 24, 10, 10, 30.0, true);
        let mut heavy_cand = candidate(&drv, ScheduleMode::Parallel, ColdPrior::Cuda);
        heavy_cand.ready_compute_count = 2;
        assert_eq!(
            ctrl.evaluate(
                &heavy_cand,
                &yellow_snap,
                std::slice::from_ref(&active_heavy),
                &mut drain,
                5.0
            ),
            AdmissionDecision::Defer(DeferReason::HeavyCoScheduleBlocked)
        );

        let mut crit = workstation_snapshot(10, 0, 0.50);
        crit.psi_memory.full_avg10 = 30.0;
        ctrl.update_pressure(&crit, 10.0);
        assert_eq!(ctrl.band(), PressureBand::Critical);

        let big1 = active_job("big1", ScheduleMode::Parallel, 8, 20, 18, 18, 120.0, true);
        let big2 = active_job("big2", ScheduleMode::Parallel, 8, 20, 12, 12, 40.0, true);
        let fetch = active_job("fetch", ScheduleMode::Fetch, 1, 0, 0, 0, 2.0, false);
        let excl = active_job("pgo", ScheduleMode::Exclusive, 16, 20, 15, 15, 10.0, true);

        // Single compute + fetch must NOT preempt.
        assert_eq!(
            ctrl.check_preemption(&[big1.clone(), fetch.clone()], 30.0),
            None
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
    fn cold_arc_ramp_pacing_and_memory_exhausted_halt_work_as_specified() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(8, 100, 0.0);
        let drv1 = DrvPath::from("/nix/store/11111111111111111111111111111111-a.drv");
        let drv2 = DrvPath::from("/nix/store/22222222222222222222222222222222-b.drv");

        let d1 = ctrl.evaluate(
            &candidate(&drv1, ScheduleMode::Parallel, ColdPrior::Standard),
            &snap,
            &[],
            &mut drain,
            0.0,
        );
        let uses_arc = match d1 {
            AdmissionDecision::Admit {
                uses_arc_reclaim, ..
            } => uses_arc_reclaim,
            other => panic!("expected Admit, got {other:?}"),
        };
        assert!(uses_arc);
        ctrl.record_launch(ScheduleMode::Parallel, 0.0, uses_arc);

        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv2, ScheduleMode::Parallel, ColdPrior::Standard),
                &snap,
                &[],
                &mut drain,
                4.0
            ),
            AdmissionDecision::Defer(DeferReason::ArcRampPacing)
        );
        assert!(matches!(
            ctrl.evaluate(
                &candidate(&drv2, ScheduleMode::Parallel, ColdPrior::Standard),
                &snap,
                &[],
                &mut drain,
                9.0
            ),
            AdmissionDecision::Admit { .. }
        ));

        let exhausted = workstation_snapshot(2, 0, 0.92);
        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv2, ScheduleMode::Parallel, ColdPrior::BigParallel),
                &exhausted,
                &[],
                &mut drain,
                20.0
            ),
            AdmissionDecision::Defer(DeferReason::MemoryExhaustedHalt)
        );
    }

    #[test]
    fn water_filling_lookahead_strict_solo_and_retry_mem_multiplier_work_end_to_end() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snap = workstation_snapshot(80, 0, 0.0);
        let d1 = DrvPath::from("/nix/store/11111111111111111111111111111111-a.drv");
        let d2 = DrvPath::from("/nix/store/22222222222222222222222222222222-b.drv");

        // Strict solo bottleneck gets 32 cores (B_solo).
        match ctrl.evaluate(
            &candidate(&d1, ScheduleMode::Parallel, ColdPrior::Standard),
            &snap,
            &[],
            &mut drain,
            0.0,
        ) {
            AdmissionDecision::Admit { cores, .. } => assert_eq!(cores, 32),
            other => panic!("expected strict solo 32c admit, got {other:?}"),
        }

        // With 1 equal peer in lookahead, splits B_green (28) into 14 + 14.
        let peer = SizerCandidate {
            drv_path: &d2,
            mode: ScheduleMode::Parallel,
            cold_prior: ColdPrior::Standard,
            profile: None,
            rule_min_cores: None,
            rule_max_cores: None,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec: 100.0,
        };
        let mut c = candidate(&d1, ScheduleMode::Parallel, ColdPrior::Standard);
        c.ready_compute_count = 2;
        c.lookahead_peers = std::slice::from_ref(&peer);
        match ctrl.evaluate(&c, &snap, &[], &mut drain, 1.0) {
            AdmissionDecision::Admit { cores, .. } => assert_eq!(cores, 14),
            other => panic!("expected water-filled 14c admit, got {other:?}"),
        }

        // Retry memory multiplier scales predicted commit and right-sizes cores downward.
        let tight = workstation_snapshot(18, 0, 0.0); // E_ram = 18 - 6.4 = 11.6 GiB
        let mut retry_cand = candidate(&d1, ScheduleMode::Parallel, ColdPrior::BigParallel);
        retry_cand.retry_mem_multiplier = 1.5; // BigParallel: (1G + 1G*c) * 1.5 <= 11.6G -> c <= 6
        match ctrl.evaluate(&retry_cand, &tight, &[], &mut drain, 2.0) {
            AdmissionDecision::Admit {
                cores,
                estimated_commit_bytes,
                ..
            } => {
                assert_eq!(cores, 6);
                assert_eq!(estimated_commit_bytes, (7 * GIB * 3) / 2);
            }
            other => panic!("expected retry-multiplied 6c admit, got {other:?}"),
        }
    }

    #[test]
    fn warm_arc_exempts_fetch_and_small_commits_and_scales_reclaim_threshold_with_ram() {
        let mut ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut drain = DrainController::new(QuietGateConfig::default());
        // Warm ZFS ARC leaves MemAvailable <= reserve_bytes (direct_ram_bytes == 0), while 50 GiB
        // reclaimable ARC supplies ample effective_ram_bytes.
        let warm_arc = workstation_snapshot(6, 54, 0.0);
        assert_eq!(ctrl.compute_headroom(&warm_arc, &[]).direct_ram_bytes, 0);

        let big_drv = DrvPath::from("/nix/store/11111111111111111111111111111111-big.drv");
        let fetch_drv = DrvPath::from("/nix/store/22222222222222222222222222222222-src.drv");
        let trivial_drv = DrvPath::from("/nix/store/33333333333333333333333333333333-unit.drv");
        let small_drv = DrvPath::from("/nix/store/44444444444444444444444444444444-serial.drv");

        // Large build (>= 1 GiB) uses ARC reclaim and arms the 9s ARC ramp timer.
        match ctrl.evaluate(
            &candidate(&big_drv, ScheduleMode::Parallel, ColdPrior::Standard),
            &warm_arc,
            &[],
            &mut drain,
            0.0,
        ) {
            AdmissionDecision::Admit {
                uses_arc_reclaim, ..
            } => assert!(uses_arc_reclaim),
            other => panic!("expected ARC-backed admit, got {other:?}"),
        }
        ctrl.record_launch(ScheduleMode::Parallel, 0.0, true);

        // Fetch (128 MiB) must NOT stall on ArcRampPacing 1s later.
        match ctrl.evaluate(
            &candidate(&fetch_drv, ScheduleMode::Fetch, ColdPrior::Fetch),
            &warm_arc,
            &[],
            &mut drain,
            1.0,
        ) {
            AdmissionDecision::Admit {
                uses_arc_reclaim, ..
            } => assert!(!uses_arc_reclaim),
            other => panic!("expected exempt Fetch admit, got {other:?}"),
        }

        // Under Yellow pressure, recording a Fetch launch must NOT trigger 10s YellowPacing
        // for a ready compute build immediately afterward.
        let mut yellow_ctrl =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let mut yellow_drain = DrainController::new(QuietGateConfig::default());
        let yellow_snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 128 * GIB,
                mem_available_bytes: 96 * GIB,
                ..Default::default()
            },
            psi_memory: PsiMetric {
                some_avg10: 12.0,
                ..Default::default()
            },
            host_threads: 32,
            ..Default::default()
        };
        yellow_ctrl.update_pressure(&yellow_snap, 0.0);
        assert_eq!(yellow_ctrl.band(), PressureBand::Yellow);
        assert!(matches!(
            yellow_ctrl.evaluate(
                &candidate(&fetch_drv, ScheduleMode::Fetch, ColdPrior::Fetch),
                &yellow_snap,
                &[],
                &mut yellow_drain,
                0.0,
            ),
            AdmissionDecision::Admit { cores: 1, .. }
        ));
        let compute_drv =
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-yellow-compute.drv");
        yellow_ctrl.record_launch(ScheduleMode::Fetch, 0.0, false);
        assert!(matches!(
            yellow_ctrl.evaluate(
                &candidate(&compute_drv, ScheduleMode::Parallel, ColdPrior::Standard),
                &yellow_snap,
                &[],
                &mut yellow_drain,
                0.5,
            ),
            AdmissionDecision::Admit { .. }
        ));

        // Trivial build (128 MiB < 1 GiB) and Serial build (512 MiB < 1 GiB) are also exempt.
        let mut triv_cand = candidate(&trivial_drv, ScheduleMode::Parallel, ColdPrior::Trivial);
        triv_cand.rule_max_cores = Some(1);
        match ctrl.evaluate(&triv_cand, &warm_arc, &[], &mut drain, 2.0) {
            AdmissionDecision::Admit {
                uses_arc_reclaim,
                cores,
                ..
            } => {
                assert!(!uses_arc_reclaim);
                assert_eq!(cores, 1);
            }
            other => panic!("expected exempt Trivial admit, got {other:?}"),
        }
        match ctrl.evaluate(
            &candidate(&small_drv, ScheduleMode::Serial, ColdPrior::Serial),
            &warm_arc,
            &[],
            &mut drain,
            3.0,
        ) {
            AdmissionDecision::Admit {
                uses_arc_reclaim, ..
            } => assert!(!uses_arc_reclaim),
            other => panic!("expected exempt small Serial admit, got {other:?}"),
        }

        // Host-RAM scaling of `arc_pace_min_reclaim_bytes`: min(4 GiB, 0.10 * host_ram).
        assert_eq!(ctrl.scaled_arc_pace_min_reclaim_bytes(128 * GIB), 4 * GIB);
        assert_eq!(
            ctrl.scaled_arc_pace_min_reclaim_bytes(16 * GIB),
            (16 * GIB) / 10
        );
        assert_eq!(
            ctrl.scaled_arc_pace_min_reclaim_bytes(8 * GIB),
            (8 * GIB) / 10
        );
    }

    #[test]
    fn tail_phase_releases_unmaterialized_reserve_but_install_phase_retains_it() {
        let ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        let snap = workstation_snapshot(64, 0, 0.0);

        // Active heavy build: predicted 32 GiB, currently using 2 GiB RAM.
        let mut job = active_job("heavy", ScheduleMode::Parallel, 16, 32, 2, 2, 120.0, true);

        // In buildPhase: holds full 30 GiB unmaterialized reserve.
        job.current_phase = Some("buildPhase".into());
        assert_eq!(
            ctrl.compute_headroom(&snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            30 * GIB
        );

        // In installPhase: MUST still hold full 30 GiB reserve (heavy docs/install builds!).
        job.current_phase = Some("installPhase".into());
        assert!(!is_safe_tail_phase(job.current_phase.as_deref()));
        assert_eq!(
            ctrl.compute_headroom(&snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            30 * GIB
        );

        // In every safe tail phase: releases unmaterialized peak reserve (ram_used >= 512 MiB -> 0).
        for tail_phase in [
            "fixupPhase",
            "distPhase",
            "stripPhase",
            "pythonOutputDistPhase",
        ] {
            job.current_phase = Some(tail_phase.into());
            assert!(is_safe_tail_phase(job.current_phase.as_deref()));
            assert_eq!(
                ctrl.compute_headroom(&snap, std::slice::from_ref(&job))
                    .unmaterialized_bytes,
                0,
                "expected 0 unmaterialized reserve in {tail_phase} when ram_used=2 GiB"
            );
        }

        // When ram_used < 512 MiB in a tail phase, caps remaining forecast at 512 MiB.
        job.current_phase = Some("fixupPhase".into());
        job.ram_commit_bytes = 100 * MIB;
        assert_eq!(
            ctrl.compute_headroom(&snap, std::slice::from_ref(&job))
                .unmaterialized_bytes,
            412 * MIB
        );

        // Small build (predicted 128 MiB) in fixupPhase never inflates above its predicted peak.
        let mut tiny = active_job("tiny", ScheduleMode::Parallel, 1, 0, 0, 0, 20.0, false);
        tiny.predicted_peak_bytes = 128 * MIB;
        tiny.ram_commit_bytes = 28 * MIB;
        tiny.current_phase = Some("fixupPhase".into());
        assert_eq!(
            ctrl.compute_headroom(&snap, std::slice::from_ref(&tiny))
                .unmaterialized_bytes,
            100 * MIB
        );
    }

    #[test]
    fn slice_fallback_only_runs_without_per_drv_cgroups_and_starvation_timer_is_per_drv() {
        let mut snap = workstation_snapshot(64, 0, 0.0);
        snap.nix_build_slice_ram_commit_bytes = Some(8 * GIB);
        let zero_ram_job = active_job("idle", ScheduleMode::Parallel, 8, 10, 0, 0, 20.0, false);

        // With per-drv cgroups enabled, slice fallback must NOT credit daemon RSS to the job.
        let ctrl_cg =
            AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
        assert_eq!(
            ctrl_cg
                .compute_headroom(&snap, std::slice::from_ref(&zero_ram_job))
                .unmaterialized_bytes,
            10 * GIB
        );

        // Without per-drv cgroups, slice fallback credits slice RAM proportionally.
        let mut no_cg_caps = workstation_caps(Some(32));
        no_cg_caps.cgroup_attribution_available = false;
        let ctrl_no_cg = AdmissionController::new(BudgetsConfig::default(), no_cg_caps);
        assert_eq!(
            ctrl_no_cg
                .compute_headroom(&snap, std::slice::from_ref(&zero_ram_job))
                .unmaterialized_bytes,
            2 * GIB
        );

        // Per-derivation solo starvation timer: giant B must NOT inherit giant A's elapsed timer.
        let zram_caps = HostCapabilities {
            host_threads: 16,
            mem_total_bytes: 16 * GIB,
            swap_kind: SwapKind::ZramOnly,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let mut ctrl = AdmissionController::new(BudgetsConfig::default(), zram_caps);
        let mut drain = DrainController::new(QuietGateConfig::default());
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
        let drv_a = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-giant-a.drv");
        let drv_b = DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-giant-b.drv");

        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv_a, ScheduleMode::Parallel, ColdPrior::Cuda),
                &zram_snap,
                &[],
                &mut drain,
                0.0,
            ),
            AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
        );
        // Switching to drv_b at t=115s resets the starvation clock to 115s.
        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv_b, ScheduleMode::Parallel, ColdPrior::Cuda),
                &zram_snap,
                &[],
                &mut drain,
                115.0,
            ),
            AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
        );
        // At t=130s, drv_b has only waited 15s (not 130s!), so it must still defer.
        assert_eq!(
            ctrl.evaluate(
                &candidate(&drv_b, ScheduleMode::Parallel, ColdPrior::Cuda),
                &zram_snap,
                &[],
                &mut drain,
                130.0,
            ),
            AdmissionDecision::Defer(DeferReason::MemHeadroomInsufficient)
        );
        // At t=235s (120s since t=115s), drv_b force-admits cleanly.
        assert!(matches!(
            ctrl.evaluate(
                &candidate(&drv_b, ScheduleMode::Parallel, ColdPrior::Cuda),
                &zram_snap,
                &[],
                &mut drain,
                235.0,
            ),
            AdmissionDecision::Admit {
                forced_progress: true,
                ..
            }
        ));
    }
}
