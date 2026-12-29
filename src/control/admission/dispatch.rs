use std::collections::HashMap;

use crate::control::drain::DrainController;
use crate::control::pressure::is_memory_exhausted;
use crate::control::sizer::{
    AllocationReason, BatchPlan, CoreAllocation, SizerCandidate, SizerContext,
    effective_admit_mem_bytes, effective_core_footprint_for, max_ram_fitting_cores,
    min_parallel_cores, plan_ready_batch, resolve_core_bounds,
};
use crate::types::{DeferReason, DrainTarget, DrvPath, PressureBand, ScheduleMode, SwapKind};

use super::{
    AdmissionController, DispatchInput, DispatchPlan, HeadroomSnapshot, LaunchCandidate,
    PlannedLaunch,
};

struct DispatchContext<'a, 'b> {
    input: DispatchInput<'a, 'b>,
    active_fetch: usize,
    active_lightweight: usize,
    active_compute: usize,
    active_total: usize,
    active_has_heavy: bool,
    cores_used: u16,
    uid_cap: Option<usize>,
    host_threads: u16,
    host_mem_total: u64,
    headroom: HeadroomSnapshot,
    pool_cores: u16,
    solo_cores: u16,
}

impl DispatchContext<'_, '_> {
    fn initial_direct_rem_bytes(&self) -> u64 {
        self.headroom
            .direct_ram_bytes
            .saturating_sub(self.headroom.unmaterialized_bytes)
    }
}

struct FastLaneState {
    launches: Vec<PlannedLaunch>,
    rem_admit_bytes: u64,
    direct_rem_bytes: u64,
    planned_total: usize,
}

enum FastLaneKind {
    Fetch,
    Lightweight,
}

struct EligibleCompute<'a, 'b> {
    candidates: Vec<&'a LaunchCandidate<'b>>,
    sizer_ready: Vec<SizerCandidate<'b>>,
}

impl AdmissionController {
    fn needs_arc_ramp_pacing(
        &self,
        mode: ScheduleMode,
        is_lightweight: bool,
        estimated_commit_bytes: u64,
        direct_rem_bytes: u64,
        ctx: &DispatchContext<'_, '_>,
    ) -> bool {
        if mode == ScheduleMode::Fetch
            || is_lightweight
            || estimated_commit_bytes < self.config.arc_pace_min_commit_bytes
        {
            return false;
        }
        let min_reclaim = self.scaled_arc_pace_min_reclaim_bytes(ctx.host_mem_total);
        estimated_commit_bytes > direct_rem_bytes
            && ctx.headroom.arc_reclaimable_bytes > min_reclaim
    }

    /// Four-stage atomic batch dispatch planner:
    /// 1. `Exclusive` and idle-host top `force_solo` gates (precedes fast lanes because
    ///    `Exclusive` blocks `Fetch`/`Lightweight` via `DrainTarget`),
    /// 2. Fast-lane (`Fetch` then `Lightweight`) admission,
    /// 3. Eligible compute filtering + stateless `sizer::plan_ready_batch`,
    /// 4. Ordered commit against running virtual headroom and Yellow/ARC pacing (falling back
    ///    to disk-only solo swap spill + starvation guard on an empty compute host).
    pub fn plan_next_launches(
        &mut self,
        input: DispatchInput<'_, '_>,
        drain: &mut DrainController,
    ) -> DispatchPlan {
        let active_fetch = input
            .active
            .iter()
            .filter(|j| j.mode == ScheduleMode::Fetch)
            .count();
        let active_lightweight = input
            .active
            .iter()
            .filter(|j| j.mode != ScheduleMode::Fetch && j.is_lightweight)
            .count();
        let active_compute = input.active.iter().filter(|j| !j.is_fast_lane()).count();
        let active_total = input.active.len();

        if active_compute > 0 {
            self.solo_psi_grace_since = None;
            self.solo_starvation_since = None;
        }

        if input.ready_fetch.is_empty()
            && input.ready_lightweight.is_empty()
            && input.ready_compute.is_empty()
        {
            return DispatchPlan::default();
        }

        if input
            .active
            .iter()
            .any(|j| j.mode.is_exclusive() || j.force_solo)
        {
            return DispatchPlan {
                launches: Vec::new(),
                defer_reason: Some(DeferReason::ExclusiveDraining),
            };
        }

        if input.active.is_empty() && is_memory_exhausted(input.snapshot) {
            return DispatchPlan {
                launches: Vec::new(),
                defer_reason: Some(DeferReason::MemoryExhaustedHalt),
            };
        }

        match self.band() {
            PressureBand::Red if !input.active.is_empty() => {
                return DispatchPlan {
                    launches: Vec::new(),
                    defer_reason: Some(DeferReason::PressureRed),
                };
            }
            PressureBand::Critical if !input.active.is_empty() => {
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

        let host_threads = if input.snapshot.host_threads > 0 {
            input.snapshot.host_threads
        } else {
            self.caps.host_threads.max(1)
        };
        let host_mem_total = if input.snapshot.mem.mem_total_bytes > 0 {
            input.snapshot.mem.mem_total_bytes
        } else {
            self.caps.mem_total_bytes
        };
        let headroom = self.compute_headroom(input.snapshot, input.active);
        let pool_cores = self.core_budget(host_threads);
        let solo_cores = self.solo_core_budget(host_threads);
        let active_has_heavy = input
            .active
            .iter()
            .any(|j| !j.is_fast_lane() && j.is_mem_heavy);
        let cores_used = input
            .active
            .iter()
            .map(|j| u32::from(j.active_core_footprint()))
            .sum::<u32>()
            .min(u32::from(u16::MAX)) as u16;

        let ctx = DispatchContext {
            input,
            active_fetch,
            active_lightweight,
            active_compute,
            active_total,
            active_has_heavy,
            cores_used,
            uid_cap,
            host_threads,
            host_mem_total,
            headroom,
            pool_cores,
            solo_cores,
        };
        let mut last_defer: Option<DeferReason> = None;

        if let Some(plan) = self.plan_exclusive_or_top_solo(&ctx, drain, &mut last_defer) {
            return plan;
        }

        let fast = self.plan_fast_lanes(&ctx, drain, &mut last_defer);
        if ctx.input.ready_compute.is_empty() {
            return DispatchPlan {
                defer_reason: if fast.launches.is_empty() {
                    last_defer
                } else {
                    None
                },
                launches: fast.launches,
            };
        }

        let remaining_uids = ctx
            .uid_cap
            .map_or(usize::MAX, |cap| cap.saturating_sub(fast.planned_total));
        if remaining_uids == 0 {
            return DispatchPlan {
                defer_reason: Some(DeferReason::UidPoolExhausted),
                launches: fast.launches,
            };
        }

        let max_compute_jobs = usize::from(self.max_jobs());
        let slots_avail = max_compute_jobs
            .saturating_sub(ctx.active_compute)
            .min(remaining_uids);
        if slots_avail == 0 {
            return DispatchPlan {
                defer_reason: Some(DeferReason::MaxJobsReached),
                launches: fast.launches,
            };
        }

        if self.band() == PressureBand::Yellow
            && self
                .last_launch_at
                .is_some_and(|t| ctx.input.now_sec - t < self.config.yellow_pace_sec)
        {
            return DispatchPlan {
                defer_reason: Some(DeferReason::YellowPacing),
                launches: fast.launches,
            };
        }

        let eligible = self.filter_eligible_compute(&ctx, drain, &mut last_defer);
        if eligible.candidates.is_empty() {
            // If only non-top `force_solo` retries remain on an empty host, allow solo evaluation.
            if ctx.input.active.is_empty()
                && fast.launches.is_empty()
                && let Some(solo) = ctx.input.ready_compute.iter().find(|c| {
                    c.force_solo && drain.allows_launch(c.sizer.drv_path, c.sizer.mode).is_ok()
                })
            {
                match self.evaluate_exclusive_or_force_solo(solo, &ctx, false, drain) {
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
                launches: fast.launches,
            };
        }

        let cores_avail = ctx.pool_cores.saturating_sub(ctx.cores_used);
        let sizer_ctx = SizerContext {
            host_threads: ctx.host_threads,
            host_mem_total_bytes: ctx.host_mem_total,
            pool_cores: ctx.pool_cores,
            solo_cores: ctx.solo_cores,
            cores_avail,
            slots_avail,
            active_compute: ctx.active_compute,
            effective_ram_bytes: ctx.headroom.effective_ram_bytes,
            admit_budget_bytes: fast.rem_admit_bytes,
            allow_multiple_heavy_in_batch: self.band() != PressureBand::Yellow,
            auto_apply_profiles: ctx.input.auto_apply_profiles,
        };

        let batch_plan = plan_ready_batch(
            &eligible.sizer_ready,
            ctx.input.unstarted_compute,
            ctx.input.active,
            &sizer_ctx,
        );

        match batch_plan {
            BatchPlan::WaitForCores { .. } => DispatchPlan {
                launches: fast.launches,
                defer_reason: Some(DeferReason::WaitingForCores),
            },
            BatchPlan::Launch(allocs) => {
                self.commit_planned_batch(allocs, &eligible.candidates, &ctx, fast, &mut last_defer)
            }
            BatchPlan::Empty => {
                if ctx.active_compute == 0 && fast.launches.is_empty() {
                    let top = eligible.candidates[0];
                    return match self.evaluate_solo_progress(top, &ctx) {
                        Ok(launch) => DispatchPlan {
                            launches: vec![launch],
                            defer_reason: None,
                        },
                        Err(reason) => DispatchPlan {
                            launches: fast.launches,
                            defer_reason: Some(reason),
                        },
                    };
                }

                let reason = if cores_avail == 0 {
                    DeferReason::CoreBudgetFull
                } else {
                    DeferReason::MemHeadroomInsufficient
                };
                DispatchPlan {
                    launches: fast.launches,
                    defer_reason: last_defer.or(Some(reason)),
                }
            }
        }
    }

    fn plan_exclusive_or_top_solo(
        &mut self,
        ctx: &DispatchContext<'_, '_>,
        drain: &mut DrainController,
        last_defer: &mut Option<DeferReason>,
    ) -> Option<DispatchPlan> {
        // Prefer the currently targeted Exclusive derivation so a newer higher-CP Exclusive sibling
        // cannot deadlock against `DrainTarget::Exclusive(target)`.
        let targeted_excl = match drain.target() {
            DrainTarget::Exclusive(target_drv) => ctx
                .input
                .ready_compute
                .iter()
                .find(|c| c.sizer.drv_path == target_drv && c.sizer.mode.is_exclusive()),
            _ => None,
        };
        if let Some(excl) = targeted_excl.or_else(|| {
            ctx.input
                .ready_compute
                .iter()
                .find(|c| c.sizer.mode.is_exclusive())
        }) {
            let has_other_fit = self.has_other_ram_fitting_ready(excl.sizer.drv_path, ctx, drain);
            return Some(
                match self.evaluate_exclusive_or_force_solo(excl, ctx, has_other_fit, drain) {
                    Ok(launch) => DispatchPlan {
                        launches: vec![launch],
                        defer_reason: None,
                    },
                    Err(reason) => DispatchPlan {
                        launches: Vec::new(),
                        defer_reason: Some(reason),
                    },
                },
            );
        }

        if ctx.input.active.is_empty()
            && let Some(top_solo) = ctx
                .input
                .ready_compute
                .first()
                .filter(|c| c.force_solo && !c.sizer.mode.is_exclusive())
        {
            let has_other_fit =
                self.has_other_ram_fitting_ready(top_solo.sizer.drv_path, ctx, drain);
            match self.evaluate_exclusive_or_force_solo(top_solo, ctx, has_other_fit, drain) {
                Ok(launch) => {
                    return Some(DispatchPlan {
                        launches: vec![launch],
                        defer_reason: None,
                    });
                }
                Err(reason) => {
                    if matches!(drain.target(), DrainTarget::ReservedGiant(_)) {
                        return Some(DispatchPlan {
                            launches: Vec::new(),
                            defer_reason: Some(reason),
                        });
                    }
                    last_defer.get_or_insert(reason);
                }
            }
        }

        None
    }

    fn plan_fast_lanes(
        &self,
        ctx: &DispatchContext<'_, '_>,
        drain: &DrainController,
        last_defer: &mut Option<DeferReason>,
    ) -> FastLaneState {
        let mut state = FastLaneState {
            launches: Vec::new(),
            rem_admit_bytes: ctx.headroom.admit_budget_bytes,
            direct_rem_bytes: ctx.initial_direct_rem_bytes(),
            planned_total: ctx.active_total,
        };
        self.admit_fast_lane(FastLaneKind::Fetch, ctx, drain, &mut state, last_defer);
        self.admit_fast_lane(
            FastLaneKind::Lightweight,
            ctx,
            drain,
            &mut state,
            last_defer,
        );
        state
    }

    fn admit_fast_lane(
        &self,
        kind: FastLaneKind,
        ctx: &DispatchContext<'_, '_>,
        drain: &DrainController,
        state: &mut FastLaneState,
        last_defer: &mut Option<DeferReason>,
    ) {
        let (candidates, mut planned_in_lane, lane_cap, cap_defer, is_lightweight, reason) =
            match kind {
                FastLaneKind::Fetch => (
                    ctx.input.ready_fetch,
                    ctx.active_fetch,
                    usize::from(self.fetch_cap()),
                    Some(DeferReason::FetchCapReached),
                    false,
                    "fetch_fast_lane",
                ),
                FastLaneKind::Lightweight => (
                    ctx.input.ready_lightweight,
                    ctx.active_lightweight,
                    self.lightweight_cap(),
                    None,
                    true,
                    "lightweight_fast_lane",
                ),
            };

        for cand in candidates {
            if ctx.uid_cap.is_some_and(|cap| state.planned_total >= cap) {
                last_defer.get_or_insert(DeferReason::UidPoolExhausted);
                break;
            }
            if planned_in_lane >= lane_cap {
                if let Some(defer) = cap_defer {
                    last_defer.get_or_insert(defer);
                }
                break;
            }
            if is_lightweight
                && (cand.sizer.mode != ScheduleMode::Parallel
                    || cand.force_solo
                    || cand.sizer.retry_cores_cap.is_some())
            {
                continue;
            }
            if let Err(defer) = drain.allows_launch(cand.sizer.drv_path, cand.sizer.mode) {
                last_defer.get_or_insert(defer);
                continue;
            }
            let predicted = effective_admit_mem_bytes(&cand.sizer, 1);
            if predicted > state.rem_admit_bytes && ctx.input.snapshot.mem.mem_total_bytes > 0 {
                last_defer.get_or_insert(DeferReason::MemHeadroomInsufficient);
                continue;
            }
            state.launches.push(PlannedLaunch {
                drv_path: cand.sizer.drv_path.clone(),
                mode: cand.sizer.mode,
                is_lightweight,
                cores: 1,
                estimated_commit_bytes: predicted,
                effective_core_footprint: 0,
                uses_arc_reclaim: false,
                solo_with_swap: false,
                forced_progress: false,
                reason,
            });
            state.rem_admit_bytes = state.rem_admit_bytes.saturating_sub(predicted);
            state.direct_rem_bytes = state.direct_rem_bytes.saturating_sub(predicted);
            state.planned_total += 1;
            planned_in_lane += 1;
        }
    }

    fn filter_eligible_compute<'a, 'b>(
        &self,
        ctx: &DispatchContext<'a, 'b>,
        drain: &DrainController,
        last_defer: &mut Option<DeferReason>,
    ) -> EligibleCompute<'a, 'b> {
        let mut candidates = Vec::with_capacity(ctx.input.ready_compute.len());
        let mut sizer_ready = Vec::with_capacity(ctx.input.ready_compute.len());

        for cand in ctx.input.ready_compute {
            if cand.sizer.mode == ScheduleMode::Fetch
                || cand.is_lightweight
                || cand.sizer.mode.is_exclusive()
                || cand.force_solo
            {
                if cand.force_solo && !ctx.input.active.is_empty() {
                    last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                }
                continue;
            }
            if let Err(reason) = drain.allows_launch(cand.sizer.drv_path, cand.sizer.mode) {
                last_defer.get_or_insert(reason);
                continue;
            }

            let mut sc = cand.as_sizer_candidate();
            let bounds = resolve_core_bounds(
                &sc,
                ctx.pool_cores,
                ctx.host_threads,
                ctx.host_mem_total,
                ctx.input.auto_apply_profiles,
            );
            let min_c = min_parallel_cores(
                &sc,
                bounds,
                ctx.pool_cores,
                ctx.headroom.effective_ram_bytes,
            );
            let min_pred = effective_admit_mem_bytes(&sc, min_c);
            let dynamically_heavy =
                cand.sizer.is_mem_heavy || self.caps.is_mem_heavy(min_pred, cand.sizer.profile);
            sc.is_mem_heavy = dynamically_heavy;

            if self.band() == PressureBand::Yellow && ctx.active_has_heavy && dynamically_heavy {
                last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                continue;
            }

            candidates.push(cand);
            sizer_ready.push(sc);
        }

        EligibleCompute {
            candidates,
            sizer_ready,
        }
    }

    fn commit_planned_batch(
        &mut self,
        allocs: Vec<CoreAllocation>,
        eligible: &[&LaunchCandidate<'_>],
        ctx: &DispatchContext<'_, '_>,
        mut fast: FastLaneState,
        last_defer: &mut Option<DeferReason>,
    ) -> DispatchPlan {
        let by_drv: HashMap<&DrvPath, &LaunchCandidate<'_>> = eligible
            .iter()
            .copied()
            .map(|c| (c.sizer.drv_path, c))
            .collect();

        let batch_pool = if allocs
            .first()
            .is_some_and(|a| a.reason == AllocationReason::Solo)
        {
            ctx.solo_cores
        } else {
            ctx.pool_cores
        };
        let mut rem_cores = batch_pool.saturating_sub(ctx.cores_used);
        let mut armed_yellow_pace = false;
        let mut armed_arc_pace = self
            .last_arc_launch_at
            .is_some_and(|t| ctx.input.now_sec - t < self.config.arc_pace_sec);
        let mut planned_has_heavy = ctx.active_has_heavy;
        let mut committed_compute = 0usize;

        for alloc in allocs {
            let Some(&cand) = by_drv.get(&alloc.drv_path) else {
                continue;
            };
            if self.band() == PressureBand::Yellow && armed_yellow_pace {
                *last_defer = Some(DeferReason::YellowPacing);
                break;
            }

            let cores = alloc.cores.max(1);
            let estimated_commit = effective_admit_mem_bytes(&cand.sizer, cores);
            let footprint = effective_core_footprint_for(&cand.sizer, cores, batch_pool);

            if estimated_commit > fast.rem_admit_bytes {
                last_defer.get_or_insert(DeferReason::MemHeadroomInsufficient);
                continue;
            }
            // Bypass the core-budget check on an otherwise idle host so an oversubscriber whose
            // empirical core footprint exceeds `pool_cores` cannot deadlock an empty host.
            if (ctx.active_compute > 0 || committed_compute > 0) && footprint > rem_cores {
                last_defer.get_or_insert(DeferReason::CoreBudgetFull);
                continue;
            }

            let is_heavy = self.caps.is_mem_heavy(estimated_commit, cand.sizer.profile);
            if self.band() == PressureBand::Yellow && planned_has_heavy && is_heavy {
                last_defer.get_or_insert(DeferReason::HeavyCoScheduleBlocked);
                continue;
            }

            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.sizer.mode,
                false,
                estimated_commit,
                fast.direct_rem_bytes,
                ctx,
            );
            if uses_arc_reclaim && armed_arc_pace {
                *last_defer = Some(DeferReason::ArcRampPacing);
                // Once a compute job is already committed in this tick, break to preserve priority
                // order; when none has committed yet, continue so smaller builds that fit in direct
                // RAM can bypass an ARC-paced large build.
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
            fast.launches.push(PlannedLaunch {
                drv_path: cand.sizer.drv_path.clone(),
                mode: cand.sizer.mode,
                is_lightweight: false,
                cores,
                estimated_commit_bytes: estimated_commit,
                effective_core_footprint: footprint,
                uses_arc_reclaim,
                solo_with_swap: false,
                forced_progress: false,
                reason,
            });
            fast.rem_admit_bytes = fast.rem_admit_bytes.saturating_sub(estimated_commit);
            fast.direct_rem_bytes = fast.direct_rem_bytes.saturating_sub(estimated_commit);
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
                *last_defer
            } else {
                None
            },
            launches: fast.launches,
        }
    }

    fn evaluate_exclusive_or_force_solo(
        &mut self,
        cand: &LaunchCandidate<'_>,
        ctx: &DispatchContext<'_, '_>,
        has_other_ram_fitting_ready: bool,
        drain: &mut DrainController,
    ) -> Result<PlannedLaunch, DeferReason> {
        drain.allows_launch(cand.sizer.drv_path, cand.sizer.mode)?;

        if cand.sizer.mode.is_exclusive() {
            drain.check_exclusive_ready(
                ctx.input.snapshot,
                ctx.active_compute,
                ctx.active_total,
                cand.quiet_host,
                ctx.input.now_sec,
            )?;
        } else if !ctx.input.active.is_empty() {
            return Err(DeferReason::HeavyCoScheduleBlocked);
        }

        if self.band() == PressureBand::Yellow
            && self
                .last_launch_at
                .is_some_and(|t| ctx.input.now_sec - t < self.config.yellow_pace_sec)
        {
            return Err(DeferReason::YellowPacing);
        }

        let bounds = resolve_core_bounds(
            &cand.sizer,
            ctx.solo_cores,
            ctx.host_threads,
            ctx.host_mem_total,
            ctx.input.auto_apply_profiles,
        );

        if let Some(cores) = max_ram_fitting_cores(
            &cand.sizer,
            bounds.min_cores,
            bounds.max_cores,
            ctx.headroom.admit_budget_bytes,
        ) {
            let estimated_commit = effective_admit_mem_bytes(&cand.sizer, cores);
            let footprint = effective_core_footprint_for(&cand.sizer, cores, ctx.solo_cores);
            let direct_rem_bytes = ctx.initial_direct_rem_bytes();
            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.sizer.mode,
                false,
                estimated_commit,
                direct_rem_bytes,
                ctx,
            );
            if uses_arc_reclaim
                && self
                    .last_arc_launch_at
                    .is_some_and(|t| ctx.input.now_sec - t < self.config.arc_pace_sec)
            {
                return Err(DeferReason::ArcRampPacing);
            }
            self.solo_psi_grace_since = None;
            self.solo_starvation_since = None;
            return Ok(PlannedLaunch {
                drv_path: cand.sizer.drv_path.clone(),
                mode: cand.sizer.mode,
                is_lightweight: false,
                cores,
                estimated_commit_bytes: estimated_commit,
                effective_core_footprint: footprint,
                uses_arc_reclaim,
                solo_with_swap: false,
                forced_progress: false,
                reason: if cand.sizer.mode.is_exclusive() {
                    "exclusive_solo"
                } else {
                    "force_solo"
                },
            });
        }

        if ctx.active_compute > 0 || has_other_ram_fitting_ready {
            return Err(DeferReason::MemHeadroomInsufficient);
        }

        self.evaluate_solo_progress(cand, ctx)
    }

    fn has_other_ram_fitting_ready(
        &self,
        exclude_drv: &DrvPath,
        ctx: &DispatchContext<'_, '_>,
        drain: &DrainController,
    ) -> bool {
        let effective_ram_bytes = ctx.headroom.effective_ram_bytes;
        if ctx.active_fetch < usize::from(self.fetch_cap()) {
            for c in ctx.input.ready_fetch {
                if c.sizer.drv_path != exclude_drv
                    && drain.allows_launch(c.sizer.drv_path, c.sizer.mode).is_ok()
                    && effective_admit_mem_bytes(&c.sizer, 1) <= effective_ram_bytes
                {
                    return true;
                }
            }
        }
        if ctx.active_lightweight < self.lightweight_cap() {
            for c in ctx.input.ready_lightweight {
                if c.sizer.drv_path != exclude_drv
                    && drain.allows_launch(c.sizer.drv_path, c.sizer.mode).is_ok()
                    && effective_admit_mem_bytes(&c.sizer, 1) <= effective_ram_bytes
                {
                    return true;
                }
            }
        }
        for c in ctx.input.ready_compute {
            if c.sizer.drv_path != exclude_drv
                && drain.allows_launch(c.sizer.drv_path, c.sizer.mode).is_ok()
            {
                let bounds = resolve_core_bounds(
                    &c.sizer,
                    ctx.pool_cores,
                    ctx.host_threads,
                    ctx.host_mem_total,
                    ctx.input.auto_apply_profiles,
                );
                let min_c =
                    min_parallel_cores(&c.sizer, bounds, ctx.pool_cores, effective_ram_bytes);
                if effective_admit_mem_bytes(&c.sizer, min_c) <= effective_ram_bytes {
                    return true;
                }
            }
        }
        false
    }

    fn evaluate_solo_progress(
        &mut self,
        cand: &LaunchCandidate<'_>,
        ctx: &DispatchContext<'_, '_>,
    ) -> Result<PlannedLaunch, DeferReason> {
        let bounds = resolve_core_bounds(
            &cand.sizer,
            ctx.solo_cores,
            ctx.host_threads,
            ctx.host_mem_total,
            ctx.input.auto_apply_profiles,
        );
        let direct_rem_bytes = ctx.initial_direct_rem_bytes();

        // Solo spill may use disk swap headroom only (`0` on `ZramOnly` and swapless hosts).
        if ctx.headroom.solo_swap_headroom_bytes > 0 {
            let max_solo_cores = (bounds.max_cores / 2).max(2).min(bounds.max_cores).max(1);
            let solo_min_cores = bounds.min_cores.min(max_solo_cores);
            let ram_plus_swap = ctx
                .headroom
                .admit_budget_bytes
                .saturating_add(ctx.headroom.solo_swap_headroom_bytes);

            if let Some(assigned) =
                max_ram_fitting_cores(&cand.sizer, solo_min_cores, max_solo_cores, ram_plus_swap)
            {
                self.solo_starvation_since = None;
                if matches!(self.band(), PressureBand::Red | PressureBand::Critical) {
                    let since = *self.solo_psi_grace_since.get_or_insert(ctx.input.now_sec);
                    if ctx.input.now_sec - since < self.config.solo_swap_psi_grace_sec {
                        return Err(if self.band() == PressureBand::Critical {
                            DeferReason::PressureCritical
                        } else {
                            DeferReason::PressureRed
                        });
                    }
                } else {
                    self.solo_psi_grace_since = None;
                }

                let solo_predicted_bytes = effective_admit_mem_bytes(&cand.sizer, assigned);
                let effective_core_footprint =
                    effective_core_footprint_for(&cand.sizer, assigned, ctx.solo_cores);
                let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                    cand.sizer.mode,
                    false,
                    solo_predicted_bytes,
                    direct_rem_bytes,
                    ctx,
                );
                return Ok(PlannedLaunch {
                    drv_path: cand.sizer.drv_path.clone(),
                    mode: cand.sizer.mode,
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

        // Per-derivation starvation guard: once swap headroom cannot satisfy peak and the
        // configured wait elapses, force-admit at low core width while swap/RAM remain safe.
        self.solo_psi_grace_since = None;
        let since = match &self.solo_starvation_since {
            Some((tracked_drv, started)) if tracked_drv == cand.sizer.drv_path => *started,
            _ => {
                self.solo_starvation_since = Some((cand.sizer.drv_path.clone(), ctx.input.now_sec));
                ctx.input.now_sec
            }
        };
        let swap_safe = match ctx.input.snapshot.mem.swap.kind() {
            SwapKind::DiskOnly | SwapKind::Hybrid => {
                ctx.input
                    .snapshot
                    .mem
                    .swap
                    .disk_swap_used_ratio()
                    .unwrap_or(0.0)
                    < 0.85
            }
            SwapKind::ZramOnly => {
                ctx.input.snapshot.mem.swap.zram_used_ratio().unwrap_or(0.0) < 0.90
            }
            SwapKind::None => !is_memory_exhausted(ctx.input.snapshot),
        };
        if ctx.input.now_sec - since >= self.config.max_starvation_wait_sec && swap_safe {
            let max_force_cores = match ctx.input.snapshot.mem.swap.kind() {
                SwapKind::None | SwapKind::ZramOnly => 2,
                SwapKind::DiskOnly | SwapKind::Hybrid => 4,
            };
            let forced_cores = bounds.max_cores.clamp(1, max_force_cores);
            let forced_predicted_bytes = effective_admit_mem_bytes(&cand.sizer, forced_cores);
            let effective_core_footprint =
                effective_core_footprint_for(&cand.sizer, forced_cores, ctx.solo_cores);
            let uses_arc_reclaim = self.needs_arc_ramp_pacing(
                cand.sizer.mode,
                false,
                forced_predicted_bytes,
                direct_rem_bytes,
                ctx,
            );
            return Ok(PlannedLaunch {
                drv_path: cand.sizer.drv_path.clone(),
                mode: cand.sizer.mode,
                is_lightweight: false,
                cores: forced_cores,
                estimated_commit_bytes: forced_predicted_bytes,
                effective_core_footprint,
                uses_arc_reclaim,
                solo_with_swap: ctx.headroom.solo_swap_headroom_bytes > 0,
                forced_progress: true,
                reason: "solo_starvation_force_admit",
            });
        }

        Err(DeferReason::MemHeadroomInsufficient)
    }
}
