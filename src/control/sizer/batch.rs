use std::collections::HashMap;

use crate::types::{ActiveBuild, BuildTiming, DrvPath};

use super::{
    AllocationReason, BatchPlan, CoreAllocation, CoreBounds, SizerCandidate, SizerContext,
    clean_nonneg_sec, effective_admit_mem_bytes, effective_core_footprint_for, effective_timing,
    max_ram_fitting_cores, min_parallel_cores, resolve_core_bounds,
};

const MIN_EFFICIENCY_FOR_SOLO_GUARD: f64 = 0.35;
const SOLO_MIN_SAVING_SEC: f64 = 10.0;
const SOLO_MIN_SAVING_RATIO: f64 = 0.05;
const MAX_CORE_WAIT_SEC: f64 = 90.0;
const CORE_WAIT_SAFETY_MULT: f64 = 1.5;
const CORE_WAIT_MIN_IMPROVEMENT_RATIO: f64 = 0.90;
const CORE_WAIT_MIN_SAVING_SEC: f64 = 15.0;
const BACKFILL_DURATION_TOLERANCE: f64 = 1.05;

#[derive(Clone, Debug)]
struct CandidateSpec<'a> {
    cand: &'a SizerCandidate<'a>,
    bounds: CoreBounds,
    timing: BuildTiming,
    min_c: u16,
    min_footprint: u16,
    min_ram: u64,
}

struct PostWaitStep<'a> {
    finished_mask: &'a [bool],
    finished_count: usize,
    wait_sec: f64,
    freed_cores: u16,
    future_ram: u64,
    becomes_solo: bool,
}

struct PostWaitProjection {
    cores: u16,
    bounds: CoreBounds,
}

struct CoreWaitCandidate {
    conservative_total_sec: f64,
    needed_cores: u16,
    wait_sec: f64,
}

struct WorkBaseline<'a> {
    pool: u16,
    active_rem_max: f64,
    active_rem_min: f64,
    active_rem_work: f64,
    total_slots: usize,
    unstarted_work_by_drv: HashMap<&'a DrvPath, f64>,
    unstarted_min_work_by_drv: HashMap<&'a DrvPath, f64>,
    total_unstarted_work: f64,
    total_unstarted_min_work: f64,
}

impl<'a> WorkBaseline<'a> {
    fn compute(
        specs: &[CandidateSpec<'a>],
        unstarted_all: &[SizerCandidate<'a>],
        active: &[ActiveBuild],
        ctx: &SizerContext,
        pool: u16,
    ) -> Self {
        let mut active_rem_max: f64 = 0.0;
        let mut active_rem_min: f64 = f64::INFINITY;
        let mut active_rem_work: f64 = 0.0;
        for b in active.iter().filter(|b| !b.is_fast_lane()) {
            let rem = clean_nonneg_sec(b.estimate_remaining_sec());
            if rem > 0.0 {
                active_rem_min = active_rem_min.min(rem);
            }
            active_rem_max = active_rem_max.max(rem);
            active_rem_work += f64::from(b.active_core_footprint()) * rem;
        }
        let total_slots = ctx.active_compute.saturating_add(ctx.slots_avail).max(1);

        let mut unstarted_work_by_drv: HashMap<&'a DrvPath, f64> =
            HashMap::with_capacity(unstarted_all.len().max(specs.len()));
        let mut unstarted_min_work_by_drv: HashMap<&'a DrvPath, f64> =
            HashMap::with_capacity(unstarted_all.len().max(specs.len()));
        for u in unstarted_all {
            let u_bounds = resolve_core_bounds(
                u,
                pool,
                ctx.host_threads,
                ctx.host_mem_total_bytes,
                ctx.auto_apply_profiles,
            );
            let u_min_c = min_parallel_cores(u, u_bounds, pool, ctx.effective_ram_bytes);
            let u_timing = effective_timing(u, u_bounds);
            unstarted_work_by_drv.insert(u.drv_path, u_timing.core_work_sec_at(u_min_c));
            unstarted_min_work_by_drv.insert(u.drv_path, clean_nonneg_sec(u_timing.wall_sec_at(1)));
        }
        // Ensure every ready build is represented even if a caller only passed Pending nodes.
        for spec in specs {
            unstarted_work_by_drv
                .entry(spec.cand.drv_path)
                .or_insert_with(|| spec.timing.core_work_sec_at(spec.min_c));
            unstarted_min_work_by_drv
                .entry(spec.cand.drv_path)
                .or_insert_with(|| clean_nonneg_sec(spec.timing.wall_sec_at(1)));
        }
        let total_unstarted_work: f64 = unstarted_work_by_drv.values().sum();
        let total_unstarted_min_work: f64 = unstarted_min_work_by_drv.values().sum();

        Self {
            pool,
            active_rem_max,
            active_rem_min,
            active_rem_work,
            total_slots,
            unstarted_work_by_drv,
            unstarted_min_work_by_drv,
            total_unstarted_work,
            total_unstarted_min_work,
        }
    }
}

struct ScoredBatch {
    makespan: f64,
    mean_wall: f64,
    allocs: Vec<CoreAllocation>,
}

struct CoreStep {
    index: usize,
    gain: f64,
    next_footprint: u16,
    next_mem_bytes: u64,
}

struct DistributedBatch {
    cores: Vec<u16>,
    footprints: Vec<u16>,
    rem_cores: u16,
}

struct BatchTimingSummary {
    critical_path_sec: f64,
    total_core_work_sec: f64,
    min_wall_sec: f64,
    max_wall_sec: f64,
    slowest_downstream_work_sec: f64,
    mean_wall_sec: f64,
    baseline_work_sec: f64,
    min_work_sec: f64,
}

struct BatchScore {
    makespan: f64,
    mean_wall: f64,
}

fn max_footprint_fitting_cores(
    cand: &SizerCandidate<'_>,
    min_c: u16,
    max_c: u16,
    cores_avail: u16,
    pool_cores: u16,
) -> Option<u16> {
    let lo_start = min_c.max(1);
    if lo_start > max_c || effective_core_footprint_for(cand, lo_start, pool_cores) > cores_avail {
        return None;
    }
    if !cand.profile.is_some_and(|p| p.is_oversubscriber) {
        return Some(max_c.min(cores_avail));
    }

    let mut lo = lo_start;
    let mut hi = max_c;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if effective_core_footprint_for(cand, mid, pool_cores) <= cores_avail {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Some(lo)
}

fn next_active_completion_sec(active: &[ActiveBuild]) -> f64 {
    let min_rem = active
        .iter()
        .filter(|b| !b.is_fast_lane())
        .map(ActiveBuild::estimate_remaining_sec)
        .filter(|v| v.is_finite() && *v > 0.0)
        .fold(f64::INFINITY, f64::min);
    if min_rem.is_finite() { min_rem } else { 0.0 }
}

fn estimate_cores_wait_sec(active: &[ActiveBuild], needed_cores: u16, cores_avail: u16) -> f64 {
    let deficit = needed_cores.saturating_sub(cores_avail);
    if deficit == 0 {
        return 0.0;
    }
    let mut finishers: Vec<(f64, u16)> = active
        .iter()
        .filter(|b| !b.is_fast_lane())
        .filter_map(|b| {
            let fp = b.active_core_footprint();
            let rem = b.estimate_remaining_sec();
            (fp > 0 && rem.is_finite() && rem > 0.0).then_some((rem, fp))
        })
        .collect();
    finishers.sort_by(|a, b| a.0.total_cmp(&b.0));

    let mut freed: u16 = 0;
    for (rem, fp) in finishers {
        freed = freed.saturating_add(fp);
        if freed >= deficit {
            return rem;
        }
    }
    next_active_completion_sec(active)
}

fn backfill_small_build(
    candidates: &[CandidateSpec<'_>],
    cores_avail: u16,
    admit_budget_bytes: u64,
    pool_cores: u16,
    next_completion_sec: f64,
    allow_unbounded_single_core: bool,
) -> Option<CoreAllocation> {
    for spec in candidates {
        if spec.min_footprint > cores_avail || spec.min_ram > admit_budget_bytes {
            continue;
        }
        let Some(max_by_cores) = max_footprint_fitting_cores(
            spec.cand,
            spec.min_c,
            spec.bounds.max_cores,
            cores_avail,
            pool_cores,
        ) else {
            continue;
        };
        let Some(fit_c) =
            max_ram_fitting_cores(spec.cand, spec.min_c, max_by_cores, admit_budget_bytes)
        else {
            continue;
        };

        let fits_before_completion = next_completion_sec > 0.0
            && spec.timing.wall_sec_at(fit_c) <= BACKFILL_DURATION_TOLERANCE * next_completion_sec;
        if fits_before_completion {
            return Some(CoreAllocation {
                drv_path: spec.cand.drv_path.clone(),
                cores: fit_c,
                reason: AllocationReason::Backfill,
            });
        }
        if allow_unbounded_single_core && spec.min_c == 1 {
            // Avoid letting a build that only qualified via `min_c == 1` (and won't finish
            // before the next active completion) nibble multiple held cores away from a waiting
            // parallel build.
            return Some(CoreAllocation {
                drv_path: spec.cand.drv_path.clone(),
                cores: 1,
                reason: AllocationReason::Backfill,
            });
        }
    }
    None
}

fn project_post_wait_cores(
    specs: &[CandidateSpec<'_>],
    unstarted_all: &[SizerCandidate<'_>],
    active: &[ActiveBuild],
    ctx: &SizerContext,
    pool: u16,
    step: &PostWaitStep<'_>,
) -> Option<PostWaitProjection> {
    let top = &specs[0];
    if specs.len() == 1 {
        let (target_pool, later_avail_cores) = if step.becomes_solo {
            let solo_pool = ctx.solo_cores.max(1);
            (solo_pool, solo_pool)
        } else {
            (
                pool,
                ctx.cores_avail.saturating_add(step.freed_cores).min(pool),
            )
        };
        let bounds = resolve_core_bounds(
            top.cand,
            target_pool,
            ctx.host_threads,
            ctx.host_mem_total_bytes,
            ctx.auto_apply_profiles,
        );
        let cores = if step.becomes_solo {
            max_ram_fitting_cores(
                top.cand,
                bounds.min_cores,
                bounds.max_cores,
                step.future_ram,
            )?
        } else {
            let max_by_cores = max_footprint_fitting_cores(
                top.cand,
                bounds.min_cores,
                bounds.max_cores,
                later_avail_cores,
                target_pool,
            )?;
            max_ram_fitting_cores(top.cand, bounds.min_cores, max_by_cores, step.future_ram)?
        };
        return Some(PostWaitProjection { cores, bounds });
    }

    let remaining_active: Vec<ActiveBuild> = active
        .iter()
        .enumerate()
        .filter(|(i, _)| !step.finished_mask[*i])
        .map(|(_, b)| {
            let mut advanced = b.clone();
            advanced.elapsed_sec += step.wait_sec;
            advanced
        })
        .collect();
    let future_active_compute = ctx.active_compute.saturating_sub(step.finished_count);
    let future_ctx = SizerContext {
        host_threads: ctx.host_threads,
        host_mem_total_bytes: ctx.host_mem_total_bytes,
        pool_cores: pool,
        solo_cores: ctx.solo_cores,
        cores_avail: if future_active_compute == 0 {
            pool
        } else {
            ctx.cores_avail.saturating_add(step.freed_cores).min(pool)
        },
        slots_avail: ctx.slots_avail.saturating_add(step.finished_count),
        active_compute: future_active_compute,
        effective_ram_bytes: ctx.effective_ram_bytes,
        admit_budget_bytes: step.future_ram,
        allow_multiple_heavy_in_batch: ctx.allow_multiple_heavy_in_batch,
        auto_apply_profiles: ctx.auto_apply_profiles,
    };
    let post_wait_allocs =
        select_batch_allocations(specs, unstarted_all, &remaining_active, &future_ctx, pool);
    let top_alloc = post_wait_allocs
        .iter()
        .find(|a| a.drv_path == *top.cand.drv_path)?;
    let target_pool = if top_alloc.reason == AllocationReason::Solo {
        ctx.solo_cores.max(1)
    } else {
        pool
    };
    let bounds = resolve_core_bounds(
        top.cand,
        target_pool,
        ctx.host_threads,
        ctx.host_mem_total_bytes,
        ctx.auto_apply_profiles,
    );
    Some(PostWaitProjection {
        cores: top_alloc.cores,
        bounds,
    })
}

/// Checks whether waiting up to `MAX_CORE_WAIT_SEC` for one or more active compute builds to
/// finish gives `top` enough extra cores to beat launching immediately at `cores_avail` under a
/// conservative wait-overrun margin.
///
/// When ready siblings exist (`specs.len() > 1`), queries the non-recursive batch selector on the
/// hypothetical post-wait state so the projected core count reflects what `top` will receive
/// alongside its siblings instead of optimistically assuming `top` monopolizes all freed cores.
fn evaluate_active_core_concentration_wait(
    specs: &[CandidateSpec<'_>],
    unstarted_all: &[SizerCandidate<'_>],
    active: &[ActiveBuild],
    ctx: &SizerContext,
    pool: u16,
) -> Option<BatchPlan> {
    let top = &specs[0];
    let max_now_by_cores = max_footprint_fitting_cores(
        top.cand,
        top.min_c,
        top.bounds.max_cores,
        ctx.cores_avail,
        pool,
    )?;
    let c_now = max_ram_fitting_cores(
        top.cand,
        top.min_c,
        max_now_by_cores,
        ctx.admit_budget_bytes,
    )?;
    let wall_now = top.timing.wall_sec_at(c_now);
    if !wall_now.is_finite() || wall_now <= CORE_WAIT_MIN_SAVING_SEC {
        return None;
    }

    let active_compute_count = active.iter().filter(|b| !b.is_fast_lane()).count();
    let mut finishers: Vec<(f64, usize, &ActiveBuild)> = active
        .iter()
        .enumerate()
        .filter(|(_, b)| !b.is_fast_lane())
        .filter_map(|(active_idx, b)| {
            let rem = b.estimate_remaining_sec();
            (rem.is_finite() && rem > 0.0 && rem <= MAX_CORE_WAIT_SEC)
                .then_some((rem, active_idx, b))
        })
        .collect();
    if finishers.is_empty() {
        return None;
    }
    finishers.sort_by(|a, b| a.0.total_cmp(&b.0));

    let all_active_tracked = active_compute_count == ctx.active_compute;
    let mut finished_mask = vec![false; active.len()];
    let mut freed_cores: u16 = 0;
    let mut freed_total_ram: u64 = 0;
    let mut freed_materialized_ram: u64 = 0;
    let mut best_wait: Option<CoreWaitCandidate> = None;

    for (idx, &(wait_sec, active_idx, build)) in finishers.iter().enumerate() {
        let finished_count = idx + 1;
        finished_mask[active_idx] = true;
        freed_cores = freed_cores.saturating_add(build.active_core_footprint());
        let held_ram = build.held_ram_forecast_bytes(build.ram_commit_bytes);
        freed_total_ram = freed_total_ram.saturating_add(held_ram.max(build.ram_commit_bytes));
        freed_materialized_ram = freed_materialized_ram.saturating_add(build.ram_commit_bytes);

        let future_ram = ctx.admit_budget_bytes.saturating_add(freed_total_ram).min(
            ctx.effective_ram_bytes
                .saturating_add(freed_materialized_ram),
        );
        let step = PostWaitStep {
            finished_mask: &finished_mask,
            finished_count,
            wait_sec,
            freed_cores,
            future_ram,
            becomes_solo: all_active_tracked && finished_count == ctx.active_compute,
        };
        let Some(projected) =
            project_post_wait_cores(specs, unstarted_all, active, ctx, pool, &step)
        else {
            continue;
        };
        if projected.cores <= c_now {
            continue;
        }

        let later_timing = effective_timing(top.cand, projected.bounds);
        let wall_later = later_timing.wall_sec_at(projected.cores);
        let conservative_total = CORE_WAIT_SAFETY_MULT * wait_sec + wall_later;
        let expected_saving = wall_now - (wait_sec + wall_later);
        if conservative_total <= CORE_WAIT_MIN_IMPROVEMENT_RATIO * wall_now
            && expected_saving >= CORE_WAIT_MIN_SAVING_SEC
        {
            let better = best_wait
                .as_ref()
                .is_none_or(|best| conservative_total < best.conservative_total_sec - 1e-9);
            if better {
                best_wait = Some(CoreWaitCandidate {
                    conservative_total_sec: conservative_total,
                    needed_cores: projected.cores,
                    wait_sec,
                });
            }
        }
    }

    let best = best_wait?;
    if let Some(backfill) = backfill_small_build(
        &specs[1..],
        ctx.cores_avail,
        ctx.admit_budget_bytes,
        pool,
        best.wait_sec,
        false,
    ) {
        return Some(BatchPlan::Launch(vec![backfill]));
    }
    Some(BatchPlan::WaitForCores {
        waiting_for: top.cand.drv_path.clone(),
        needed_cores: best.needed_cores,
        available_cores: ctx.cores_avail,
        estimated_wait_sec: best.wait_sec,
    })
}

/// Lower bound on completion + downstream critical path of eligible ready jobs not included in the
/// candidate batch `slice`. Deferred jobs cannot launch until `earliest_next` (when a batch or
/// active build finishes), and any prefix sharing a downstream tail floor must finish its work
/// across `(pool_cores, total_slots)` before that tail can run.
fn estimate_deferred_ready_cp(
    specs: &[CandidateSpec<'_>],
    slice: &[&CandidateSpec<'_>],
    earliest_next: f64,
    pool_cores: u16,
    total_slots: usize,
    admit_budget_bytes: u64,
) -> f64 {
    if !earliest_next.is_finite() || earliest_next < 0.0 {
        return 0.0;
    }

    let mut deferred: Vec<&CandidateSpec<'_>> = specs
        .iter()
        .filter(|spec| {
            spec.min_ram <= admit_budget_bytes
                && !slice.iter().any(|b| b.cand.drv_path == spec.cand.drv_path)
        })
        .collect();
    if deferred.is_empty() {
        return 0.0;
    }

    deferred.sort_by(|a, b| {
        b.cand
            .downstream_lower_bound_sec(pool_cores)
            .total_cmp(&a.cand.downstream_lower_bound_sec(pool_cores))
    });

    let pool_cores_f = f64::from(pool_cores.max(1));
    let slots = total_slots.max(1);
    let mut deferred_cp = 0.0_f64;
    let mut cum_core_work = 0.0_f64;
    let mut cum_min_wall = 0.0_f64;
    let mut cum_serial = 0.0_f64;
    let mut cum_parallel_work = 0.0_f64;
    let mut cum_sqrt_prod = 0.0_f64;

    for (idx, spec) in deferred.iter().enumerate() {
        let downstream_tail_sec = spec.cand.downstream_lower_bound_sec(pool_cores);
        let fast_wall = spec
            .timing
            .wall_sec_at(spec.bounds.max_cores.min(pool_cores));
        deferred_cp = deferred_cp.max(earliest_next + fast_wall + downstream_tail_sec);

        cum_core_work += spec.timing.core_work_sec_at(spec.min_c);
        cum_min_wall += fast_wall;
        let serial_sec = clean_nonneg_sec(spec.timing.serial_sec);
        let parallel_work_sec = clean_nonneg_sec(spec.timing.parallel_work_sec);
        cum_serial += serial_sec;
        cum_parallel_work += parallel_work_sec;
        cum_sqrt_prod += (serial_sec * parallel_work_sec).sqrt();

        let effective_slots = slots.min(idx + 1) as f64;
        let core_time = cum_core_work / pool_cores_f;
        let slot_time = cum_min_wall / effective_slots;
        // Combined slot-and-core lower bound for fixed-core builds: averaging the slot-limit
        // (`sum t_j <= effective_slots * T`) and core-limit (`sum c_j * t_j <= pool * T`)
        // inequalities yields a valid lower bound independent of how cores are split across the
        // deferred wave.
        let combined_bound_time = 0.5
            * (cum_serial / effective_slots
                + cum_parallel_work / pool_cores_f
                + 2.0 * cum_sqrt_prod / (effective_slots * pool_cores_f).sqrt());
        let wave_time = core_time.max(slot_time).max(combined_bound_time);
        deferred_cp = deferred_cp.max(earliest_next + wave_time + downstream_tail_sec);
    }

    deferred_cp
}

fn plan_strict_solo(cand: &SizerCandidate<'_>, ctx: &SizerContext) -> BatchPlan {
    let solo_pool = ctx.solo_cores.max(1);
    let bounds = resolve_core_bounds(
        cand,
        solo_pool,
        ctx.host_threads,
        ctx.host_mem_total_bytes,
        ctx.auto_apply_profiles,
    );
    let Some(fit_c) = max_ram_fitting_cores(
        cand,
        bounds.min_cores,
        bounds.max_cores,
        ctx.admit_budget_bytes,
    ) else {
        return BatchPlan::Empty;
    };
    BatchPlan::Launch(vec![CoreAllocation {
        drv_path: cand.drv_path.clone(),
        cores: fit_c,
        reason: AllocationReason::Solo,
    }])
}

/// Stateless batch core planner for ready compute derivations (already ordered by descending
/// `priority_sec(green_budget)`, combining wall time and downstream critical-path/work lower
/// bound). Handles:
/// - Strict solo sizing when the host has no active compute builds and a single ready build,
/// - Core-blocked wait + small-build backfill when `cores_avail < top.min_parallel_cores`,
/// - Active-host core concentration wait when finishing siblings unlock materially more cores,
/// - RAM-blocked skipping so lower-RAM siblings still progress while `ReservedGiant` arms,
/// - Joint core + RAM batch width selection minimizing `(estimated_makespan, mean_batch_wall)`.
pub fn plan_ready_batch(
    ready: &[SizerCandidate<'_>],
    unstarted_all: &[SizerCandidate<'_>],
    active: &[ActiveBuild],
    ctx: &SizerContext,
) -> BatchPlan {
    if ready.is_empty() || ctx.slots_avail == 0 {
        return BatchPlan::Empty;
    }

    if ctx.active_compute == 0 && ready.len() == 1 {
        return plan_strict_solo(&ready[0], ctx);
    }

    let pool = ctx.pool_cores.max(1);
    if ctx.cores_avail == 0 {
        return BatchPlan::Empty;
    }

    let specs: Vec<CandidateSpec<'_>> = ready
        .iter()
        .map(|cand| {
            let bounds = resolve_core_bounds(
                cand,
                pool,
                ctx.host_threads,
                ctx.host_mem_total_bytes,
                ctx.auto_apply_profiles,
            );
            let min_c = min_parallel_cores(cand, bounds, pool, ctx.effective_ram_bytes);
            let min_footprint = effective_core_footprint_for(cand, min_c, pool);
            let min_ram = effective_admit_mem_bytes(cand, min_c);
            let timing = effective_timing(cand, bounds);
            CandidateSpec {
                cand,
                bounds,
                timing,
                min_c,
                min_footprint,
                min_ram,
            }
        })
        .collect();

    let top = &specs[0];
    if ctx.active_compute > 0 && top.min_footprint > 1 && ctx.cores_avail < top.min_footprint {
        let next_comp = next_active_completion_sec(active);
        if let Some(backfill) = backfill_small_build(
            &specs[1..],
            ctx.cores_avail,
            ctx.admit_budget_bytes,
            pool,
            next_comp,
            true,
        ) {
            return BatchPlan::Launch(vec![backfill]);
        }
        return BatchPlan::WaitForCores {
            waiting_for: top.cand.drv_path.clone(),
            needed_cores: top.min_footprint,
            available_cores: ctx.cores_avail,
            estimated_wait_sec: estimate_cores_wait_sec(active, top.min_footprint, ctx.cores_avail),
        };
    }

    if ctx.active_compute > 0
        && let Some(plan) =
            evaluate_active_core_concentration_wait(&specs, unstarted_all, active, ctx, pool)
    {
        return plan;
    }

    let allocs = select_batch_allocations(&specs, unstarted_all, active, ctx, pool);
    if allocs.is_empty() {
        BatchPlan::Empty
    } else {
        BatchPlan::Launch(allocs)
    }
}

fn pack_initial_batch<'a>(
    specs: &'a [CandidateSpec<'a>],
    ctx: &SizerContext,
) -> Vec<&'a CandidateSpec<'a>> {
    let mut packable: Vec<&CandidateSpec<'_>> =
        Vec::with_capacity(specs.len().min(ctx.slots_avail));
    let mut used_cores: u16 = 0;
    let mut used_ram: u64 = 0;
    let mut heavy_count: usize = 0;

    for spec in specs {
        if packable.len() >= ctx.slots_avail {
            break;
        }
        if !ctx.allow_multiple_heavy_in_batch && spec.cand.is_mem_heavy && heavy_count >= 1 {
            continue;
        }
        let next_cores = used_cores.saturating_add(spec.min_footprint);
        let next_ram = used_ram.saturating_add(spec.min_ram);
        if next_cores <= ctx.cores_avail && next_ram <= ctx.admit_budget_bytes {
            used_cores = next_cores;
            used_ram = next_ram;
            if spec.cand.is_mem_heavy {
                heavy_count += 1;
            }
            packable.push(spec);
        }
    }

    packable
}

fn empty_host_fallback(
    specs: &[CandidateSpec<'_>],
    ctx: &SizerContext,
    pool: u16,
) -> Vec<CoreAllocation> {
    if ctx.active_compute != 0 {
        return Vec::new();
    }
    for spec in specs {
        let Some(max_by_cores) =
            max_footprint_fitting_cores(spec.cand, 1, spec.bounds.max_cores, ctx.cores_avail, pool)
        else {
            continue;
        };
        if let Some(fit_c) =
            max_ram_fitting_cores(spec.cand, 1, max_by_cores, ctx.admit_budget_bytes)
        {
            return vec![CoreAllocation {
                drv_path: spec.cand.drv_path.clone(),
                cores: fit_c,
                reason: AllocationReason::Batch,
            }];
        }
    }
    Vec::new()
}

fn score_idle_solo_candidate(
    spec0: &CandidateSpec<'_>,
    specs: &[CandidateSpec<'_>],
    baseline: &WorkBaseline<'_>,
    ctx: &SizerContext,
) -> Option<(ScoredBatch, bool)> {
    let solo_pool = ctx.solo_cores.max(1);
    let solo_bounds = resolve_core_bounds(
        spec0.cand,
        solo_pool,
        ctx.host_threads,
        ctx.host_mem_total_bytes,
        ctx.auto_apply_profiles,
    );
    let solo_timing = effective_timing(spec0.cand, solo_bounds);
    let solo_c = max_ram_fitting_cores(
        spec0.cand,
        solo_bounds.min_cores,
        solo_bounds.max_cores,
        ctx.admit_budget_bytes,
    )?;

    let wall_0 = solo_timing.wall_sec_at(solo_c);
    let batch_cp = wall_0 + spec0.cand.downstream_lower_bound_sec(baseline.pool);
    let deferred_cp = estimate_deferred_ready_cp(
        specs,
        &[spec0],
        wall_0,
        baseline.pool,
        baseline.total_slots,
        ctx.admit_budget_bytes,
    );
    let batch_baseline_work = baseline
        .unstarted_work_by_drv
        .get(spec0.cand.drv_path)
        .copied()
        .unwrap_or(0.0);
    let rest_unstarted = (baseline.total_unstarted_work - batch_baseline_work).max(0.0);
    let work_bound = wall_0 + rest_unstarted / f64::from(baseline.pool);
    let makespan = batch_cp.max(deferred_cp).max(work_bound);
    let exceeds_eff_cap =
        solo_c > solo_timing.cores_at_min_efficiency(MIN_EFFICIENCY_FOR_SOLO_GUARD);

    Some((
        ScoredBatch {
            makespan,
            mean_wall: wall_0,
            allocs: vec![CoreAllocation {
                drv_path: spec0.cand.drv_path.clone(),
                cores: solo_c,
                reason: AllocationReason::Solo,
            }],
        },
        exceeds_eff_cap,
    ))
}

fn distribute_remaining_cores(
    slice: &[&CandidateSpec<'_>],
    ctx: &SizerContext,
    pool: u16,
) -> DistributedBatch {
    let mut cores: Vec<u16> = slice.iter().map(|s| s.min_c).collect();
    let mut footprints: Vec<u16> = slice.iter().map(|s| s.min_footprint).collect();
    let mut mems: Vec<u64> = slice.iter().map(|s| s.min_ram).collect();

    let init_cores: u16 = footprints.iter().copied().sum();
    let init_ram: u64 = mems.iter().copied().sum();
    let mut rem_cores = ctx.cores_avail.saturating_sub(init_cores);
    let mut rem_ram = ctx.admit_budget_bytes.saturating_sub(init_ram);

    let priorities: Vec<f64> = slice
        .iter()
        .map(|s| {
            let p = s.cand.effective_priority_sec(pool, s.min_c);
            if p > 0.0 { p } else { 1.0 }
        })
        .collect();
    let max_priority = priorities.iter().copied().fold(0.0_f64, f64::max).max(1e-6);

    // Clamp normalized priority weights to `[0.10, 1.0]` so lower-priority peers can still absorb
    // leftover cores once critical-path builds hit diminishing returns, without starving high-CP
    // jobs early in the greedy allocation.
    let weights: Vec<f64> = priorities
        .iter()
        .map(|&p| (p / max_priority).clamp(0.10, 1.0))
        .collect();

    let step_max_cores: Vec<u16> = slice.iter().map(|s| s.bounds.max_cores).collect();

    while rem_cores > 0 {
        let mut best_step: Option<CoreStep> = None;
        for (i, spec) in slice.iter().enumerate() {
            let c = cores[i];
            if c >= step_max_cores[i] {
                continue;
            }
            let next_c = c.saturating_add(1);
            let next_footprint = effective_core_footprint_for(spec.cand, next_c, pool);
            let fp_delta = next_footprint.saturating_sub(footprints[i]);
            if fp_delta > rem_cores {
                continue;
            }
            let next_mem_bytes = effective_admit_mem_bytes(spec.cand, next_c);
            let mem_delta = next_mem_bytes.saturating_sub(mems[i]);
            if mem_delta > rem_ram {
                continue;
            }
            let gain = weights[i] * spec.timing.marginal_time_saved(c);
            if !gain.is_finite() || gain <= 0.0 {
                continue;
            }
            let better = best_step.as_ref().is_none_or(|best| {
                gain > best.gain + 1e-12 || ((gain - best.gain).abs() <= 1e-12 && i < best.index)
            });
            if better {
                best_step = Some(CoreStep {
                    index: i,
                    gain,
                    next_footprint,
                    next_mem_bytes,
                });
            }
        }

        let Some(step) = best_step else {
            break;
        };
        let fp_delta = step.next_footprint.saturating_sub(footprints[step.index]);
        let mem_delta = step.next_mem_bytes.saturating_sub(mems[step.index]);
        cores[step.index] = cores[step.index].saturating_add(1);
        footprints[step.index] = step.next_footprint;
        mems[step.index] = step.next_mem_bytes;
        rem_cores = rem_cores.saturating_sub(fp_delta);
        rem_ram = rem_ram.saturating_sub(mem_delta);
    }

    DistributedBatch {
        cores,
        footprints,
        rem_cores,
    }
}

fn summarize_batch_timing(
    slice: &[&CandidateSpec<'_>],
    dist: &DistributedBatch,
    baseline: &WorkBaseline<'_>,
) -> BatchTimingSummary {
    let mut critical_path_sec = 0.0_f64;
    let mut total_core_work_sec = 0.0_f64;
    let mut min_wall_sec = f64::INFINITY;
    let mut max_wall_sec = 0.0_f64;
    let mut slowest_downstream_work_sec = 0.0_f64;
    let mut sum_wall_sec = 0.0_f64;
    let mut baseline_work_sec = 0.0_f64;
    let mut min_work_sec = 0.0_f64;

    for (i, spec) in slice.iter().enumerate() {
        let wall_i = spec.timing.wall_sec_at(dist.cores[i]);
        let down_bound = spec.cand.downstream_lower_bound_sec(baseline.pool);
        let down_work_i = clean_nonneg_sec(spec.cand.downstream_compute_work_sec);
        critical_path_sec = critical_path_sec.max(wall_i + down_bound);
        total_core_work_sec += f64::from(dist.footprints[i]) * wall_i;
        min_wall_sec = min_wall_sec.min(wall_i);
        if wall_i > max_wall_sec + 1e-12
            || ((wall_i - max_wall_sec).abs() <= 1e-12 && down_work_i > slowest_downstream_work_sec)
        {
            max_wall_sec = wall_i;
            slowest_downstream_work_sec = down_work_i;
        }
        sum_wall_sec += wall_i;
        if let Some(&w) = baseline.unstarted_work_by_drv.get(spec.cand.drv_path) {
            baseline_work_sec += w;
        }
        if let Some(&w_min) = baseline.unstarted_min_work_by_drv.get(spec.cand.drv_path) {
            min_work_sec += w_min;
        }
    }

    BatchTimingSummary {
        critical_path_sec,
        total_core_work_sec,
        min_wall_sec,
        max_wall_sec,
        slowest_downstream_work_sec,
        mean_wall_sec: sum_wall_sec / (slice.len() as f64),
        baseline_work_sec,
        min_work_sec,
    }
}

fn score_batch_makespan(
    specs: &[CandidateSpec<'_>],
    slice: &[&CandidateSpec<'_>],
    dist: &DistributedBatch,
    active: &[ActiveBuild],
    baseline: &WorkBaseline<'_>,
    ctx: &SizerContext,
) -> BatchScore {
    let summary = summarize_batch_timing(slice, dist, baseline);
    let idle_work = if summary.min_wall_sec.is_finite() {
        f64::from(dist.rem_cores) * summary.min_wall_sec
    } else {
        0.0
    };
    let earliest_next = if baseline.active_rem_min.is_finite() {
        summary.min_wall_sec.min(baseline.active_rem_min)
    } else {
        summary.min_wall_sec
    };
    let deferred_cp = estimate_deferred_ready_cp(
        specs,
        slice,
        earliest_next,
        baseline.pool,
        baseline.total_slots,
        ctx.admit_budget_bytes,
    );
    let active_work_within: f64 = active
        .iter()
        .filter(|b| !b.is_fast_lane())
        .map(|b| {
            let rem = clean_nonneg_sec(b.estimate_remaining_sec());
            f64::from(b.active_core_footprint()) * rem.min(summary.max_wall_sec)
        })
        .sum();

    // Model straggler-induced tail idle time: `gap_cap` is the pool core-seconds left vacant while
    // the slowest job in the batch runs out its tail. `blocked_ratio` estimates the share of
    // remaining work gated behind that slowest job, so only `fillable_work` can overlap the gap
    // and any uncovered `tail_idle_work` adds to the makespan work bound.
    let gap_cap = (f64::from(baseline.pool) * summary.max_wall_sec
        - summary.total_core_work_sec
        - idle_work
        - active_work_within)
        .max(0.0);
    let rest_unstarted = (baseline.total_unstarted_work - summary.baseline_work_sec).max(0.0);
    let rest_min_work = (baseline.total_unstarted_min_work - summary.min_work_sec).max(0.0);
    let blocked_ratio = if rest_min_work > 0.0 {
        (summary.slowest_downstream_work_sec / rest_min_work).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let blocked_work = rest_unstarted * blocked_ratio;
    let fillable_work = (rest_unstarted - blocked_work).max(0.0);
    let tail_idle_work = (gap_cap - fillable_work).max(0.0);
    let rest_work = rest_unstarted + baseline.active_rem_work;
    let work_bound = (summary.total_core_work_sec + idle_work + tail_idle_work + rest_work)
        / f64::from(baseline.pool);
    let makespan = summary
        .critical_path_sec
        .max(deferred_cp)
        .max(baseline.active_rem_max)
        .max(work_bound);

    BatchScore {
        makespan,
        mean_wall: summary.mean_wall_sec,
    }
}

/// Non-recursive batch width search and joint core and RAM assignment over precomputed
/// `CandidateSpec`s. Shared by `plan_ready_batch` and hypothetical post-wait evaluation inside
/// `evaluate_active_core_concentration_wait`.
fn select_batch_allocations(
    specs: &[CandidateSpec<'_>],
    unstarted_all: &[SizerCandidate<'_>],
    active: &[ActiveBuild],
    ctx: &SizerContext,
    pool: u16,
) -> Vec<CoreAllocation> {
    if specs.is_empty() || ctx.slots_avail == 0 || ctx.cores_avail == 0 {
        return Vec::new();
    }

    let packable = pack_initial_batch(specs, ctx);
    if packable.is_empty() {
        return empty_host_fallback(specs, ctx, pool);
    }

    let baseline = WorkBaseline::compute(specs, unstarted_all, active, ctx, pool);
    let mut k1_plan: Option<(ScoredBatch, bool)> = None;
    let mut best_multi: Option<ScoredBatch> = None;

    for k in 1..=packable.len() {
        let slice = &packable[..k];

        if k == 1 && ctx.active_compute == 0 {
            k1_plan = score_idle_solo_candidate(slice[0], specs, &baseline, ctx);
            continue;
        }

        let dist = distribute_remaining_cores(slice, ctx, pool);
        let score = score_batch_makespan(specs, slice, &dist, active, &baseline, ctx);

        if k == 1 {
            let exceeds_eff_cap = dist.cores[0]
                > slice[0]
                    .timing
                    .cores_at_min_efficiency(MIN_EFFICIENCY_FOR_SOLO_GUARD);
            k1_plan = Some((
                ScoredBatch {
                    makespan: score.makespan,
                    mean_wall: score.mean_wall,
                    allocs: vec![CoreAllocation {
                        drv_path: slice[0].cand.drv_path.clone(),
                        cores: dist.cores[0],
                        reason: AllocationReason::Batch,
                    }],
                },
                exceeds_eff_cap,
            ));
        } else {
            let is_better = best_multi.as_ref().is_none_or(|best| {
                score.makespan < best.makespan - 1e-9
                    || ((score.makespan - best.makespan).abs() <= 1e-9
                        && score.mean_wall < best.mean_wall - 1e-9)
            });
            if is_better {
                let allocs = slice
                    .iter()
                    .zip(dist.cores)
                    .map(|(spec, cores)| CoreAllocation {
                        drv_path: spec.cand.drv_path.clone(),
                        cores,
                        reason: AllocationReason::Batch,
                    })
                    .collect();
                best_multi = Some(ScoredBatch {
                    makespan: score.makespan,
                    mean_wall: score.mean_wall,
                    allocs,
                });
            }
        }
    }

    match (k1_plan, best_multi) {
        (Some((k1, _)), None) => k1.allocs,
        (None, Some(multi)) => multi.allocs,
        (None, None) => Vec::new(),
        (Some((k1, exceeds_eff_cap)), Some(multi)) => {
            let saving = multi.makespan - k1.makespan;
            let pick_k1 = if exceeds_eff_cap {
                saving >= SOLO_MIN_SAVING_SEC || saving >= SOLO_MIN_SAVING_RATIO * multi.makespan
            } else {
                saving > 1e-9
            };
            if pick_k1 { k1.allocs } else { multi.allocs }
        }
    }
}
