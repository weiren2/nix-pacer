use std::collections::HashMap;

use crate::profiler::aggregator::predict_admit_mem_bytes;
use crate::types::{
    ActiveBuild, BuildKind, BuildTiming, DrvPath, ModeSource, PkgProfile,
    SAFE_TAIL_MIN_HELD_RAM_BYTES, ScheduleMode, safe_retry_cap,
};

const OOM_CAP_CLEAN_STREAK_RELAX: u32 = 3;
const OOM_CAP_RATE_RELAX_THRESHOLD: f64 = 0.15;
const MIN_PARALLEL_WORK_SEC: f64 = 12.0;
const MIN_PARALLEL_RATIO: f64 = 2.2;
const MIN_EFFICIENCY_FOR_FLOOR: f64 = 0.60;
const MIN_EFFICIENCY_FOR_SOLO_GUARD: f64 = 0.35;
const CHOKE_POINT_MIN_DESCENDANTS: usize = 4;
const CHOKE_POINT_DOWNSTREAM_WALL_RATIO: f64 = 2.0;
const SOLO_MIN_SAVING_SEC: f64 = 10.0;
const SOLO_MIN_SAVING_RATIO: f64 = 0.05;
const MAX_CORE_WAIT_SEC: f64 = 90.0;
const CORE_WAIT_SAFETY_MULT: f64 = 1.5;
const CORE_WAIT_MIN_IMPROVEMENT_RATIO: f64 = 0.90;
const CORE_WAIT_MIN_SAVING_SEC: f64 = 15.0;
const EMPIRICAL_SERIAL_REPROBE_CORES: u16 = 4;
const BACKFILL_DURATION_TOLERANCE: f64 = 1.05;

/// Minimum and maximum core limits resolved for a single build candidate under a given core pool.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoreBounds {
    pub min_cores: u16,
    pub max_cores: u16,
}

/// Pure candidate inputs consumed by the stateless core sizer.
#[derive(Clone, Debug)]
pub struct SizerCandidate<'a> {
    pub drv_path: &'a DrvPath,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub build_kind: BuildKind,
    pub profile: Option<&'a PkgProfile>,
    pub timing: BuildTiming,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub retry_cores_cap: Option<u16>,
    pub retry_mem_multiplier: f64,
    pub critical_path_sec: f64,
    pub downstream_critical_path_sec: f64,
    pub downstream_compute_count: usize,
    pub downstream_compute_work_sec: f64,
    pub should_reprobe: bool,
    pub is_mem_heavy: bool,
}

impl SizerCandidate<'_> {
    /// Lower bound on wall time required after this candidate completes on a `pool_cores`-core
    /// host: `max(downstream_critical_path_sec, downstream_compute_work_sec / pool_cores)`.
    pub fn downstream_lower_bound_sec(&self, pool_cores: u16) -> f64 {
        let down_cp = clean_nonneg_sec(self.downstream_critical_path_sec);
        let down_work = clean_nonneg_sec(self.downstream_compute_work_sec);
        down_cp.max(down_work / f64::from(pool_cores.max(1)))
    }

    /// Effective scheduling priority (seconds) combining this candidate's wall time at `cores`
    /// with the downstream critical-path and blocked-work lower bound on a `pool_cores`-core host.
    pub fn effective_priority_sec(&self, pool_cores: u16, cores: u16) -> f64 {
        clean_nonneg_sec(self.timing.wall_sec_at(cores))
            + self.downstream_lower_bound_sec(pool_cores)
    }
}

/// Pure host and batch context passed into `plan_ready_batch`.
#[derive(Clone, Debug)]
pub struct SizerContext {
    pub host_threads: u16,
    pub host_mem_total_bytes: u64,
    pub pool_cores: u16,
    pub solo_cores: u16,
    pub cores_avail: u16,
    pub slots_avail: usize,
    pub active_compute: usize,
    pub effective_ram_bytes: u64,
    pub admit_budget_bytes: u64,
    pub allow_multiple_heavy_in_batch: bool,
    pub auto_apply_profiles: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AllocationReason {
    Solo,
    Batch,
    Backfill,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreAllocation {
    pub drv_path: DrvPath,
    pub cores: u16,
    pub reason: AllocationReason,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BatchPlan {
    Launch(Vec<CoreAllocation>),
    WaitForCores {
        waiting_for: DrvPath,
        needed_cores: u16,
        available_cores: u16,
        estimated_wait_sec: f64,
    },
    Empty,
}

/// Host-scaled minimum core floor for a parallelizable build given the active core pool:
/// `1` when `pool_cores < 4`, otherwise `clamp(pool_cores / 4, 2, 10)` (`2` on 4T/8T, `3` on
/// 16T with `pool=15`, `7` on 32T with `pool=30`, and `10` on 64T/128T).
pub const fn pool_min_parallel_cores(pool_cores: u16) -> u16 {
    if pool_cores < 4 {
        1
    } else {
        let raw = pool_cores / 4;
        if raw < 2 {
            2
        } else if raw > 10 {
            10
        } else {
            raw
        }
    }
}

/// Resolves the nominal core count used to evaluate `est_wall_sec` (for DAG critical-path
/// scoring, mid-run profile refreshes, and pre-launch memory classification).
#[allow(clippy::too_many_arguments)]
pub fn nominal_cores_for_node(
    mode: ScheduleMode,
    is_lightweight: bool,
    manual_min_cores: Option<u16>,
    manual_max_cores: Option<u16>,
    timing: &BuildTiming,
    green_budget: u16,
    solo_budget: u16,
    host_threads: u16,
) -> u16 {
    if matches!(mode, ScheduleMode::Fetch | ScheduleMode::Serial) || is_lightweight {
        return 1;
    }
    let mut c = match mode {
        ScheduleMode::Exclusive => solo_budget.max(1),
        ScheduleMode::Flaky => pool_min_parallel_cores(green_budget)
            .min(safe_retry_cap(host_threads))
            .max(1),
        _ => pool_min_parallel_cores(green_budget),
    };
    if let Some(cap) = timing.max_useful_cores {
        c = c.min(cap.max(1));
    }
    if let Some(lo) = manual_min_cores {
        c = c.max(lo.max(1));
    }
    if let Some(hi) = manual_max_cores {
        c = c.min(hi.max(1));
    }
    c.max(1)
}

/// Safety-margined predicted admission memory for `cand` at `cores`, including any OOM retry
/// multiplier.
pub fn effective_admit_mem_bytes(cand: &SizerCandidate<'_>, cores: u16) -> u64 {
    let base = predict_admit_mem_bytes(cand.profile, cand.build_kind, cores);
    let mult = if cand.retry_mem_multiplier.is_finite() && cand.retry_mem_multiplier > 1.0 {
        cand.retry_mem_multiplier
    } else {
        1.0
    };
    ((base as f64) * mult).round() as u64
}

/// Core slots consumed in the active core pool when `cand` is assigned `cores`.
/// Accounts for oversubscribing builds whose observed peak CPU or thread multiplier exceeds
/// their assigned `NIX_BUILD_CORES`.
pub fn effective_core_footprint_for(cand: &SizerCandidate<'_>, cores: u16, pool_cores: u16) -> u16 {
    if cand.mode == ScheduleMode::Fetch {
        return 0;
    }
    let cores = cores.max(1);
    let Some(prof) = cand.profile else {
        return cores;
    };
    if !prof.is_oversubscriber {
        return cores;
    }

    let empirical = if let Some(peak) = prof.peak_active_cores.filter(|v| v.is_finite() && *v > 0.0)
    {
        peak.ceil().clamp(0.0, f64::from(u16::MAX)) as u16
    } else if let Some(ratio) = prof
        .oversubscription_max
        .filter(|v| v.is_finite() && *v > 1.0)
    {
        (f64::from(cores) * ratio).ceil().min(f64::from(u16::MAX)) as u16
    } else {
        cores
    };

    empirical.clamp(cores, pool_cores.max(cores))
}

/// Host-contextualized OOM core cap: halves `last_oom_cores`, ignoring an OOM recorded on a
/// substantially smaller host (`current_host_mem >= 1.5 * last_oom_host_mem`) or decayed after
/// `>= 3` consecutive clean passes with `oom_rate < 0.15`.
pub fn effective_oom_cores_cap(profile: &PkgProfile, current_host_mem_bytes: u64) -> Option<u16> {
    let last_oom_cores = profile.last_oom_cores?;
    if profile.consecutive_clean_passes >= OOM_CAP_CLEAN_STREAK_RELAX
        && profile.oom_rate < OOM_CAP_RATE_RELAX_THRESHOLD
    {
        return None;
    }
    if let Some(oom_host_mem) = profile.last_oom_host_mem_bytes
        && oom_host_mem > 0
        && current_host_mem_bytes > 0
        && (current_host_mem_bytes as f64) >= 1.5 * (oom_host_mem as f64)
    {
        return None;
    }
    Some((last_oom_cores / 2).max(1))
}

/// Largest core count in `min_c..=max_c` whose safety-margined predicted memory fits within
/// `ram_budget_bytes`, or `None` if even `min_c` exceeds `ram_budget_bytes`.
pub fn max_ram_fitting_cores(
    cand: &SizerCandidate<'_>,
    min_c: u16,
    max_c: u16,
    ram_budget_bytes: u64,
) -> Option<u16> {
    let lo_start = min_c.max(1);
    if lo_start > max_c || effective_admit_mem_bytes(cand, lo_start) > ram_budget_bytes {
        return None;
    }
    if cand.profile.is_some_and(|p| p.is_oversubscriber) {
        return Some(max_c);
    }

    let mut lo = lo_start;
    let mut hi = max_c;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if effective_admit_mem_bytes(cand, mid) <= ram_budget_bytes {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Some(lo)
}

/// Resolves `(min_cores, max_cores)` for a single candidate under `pool_cores`, combining pool
/// limits, explicit manual bounds, static `BuildKind` caps, empirical `max_useful_cores` (when
/// `auto_apply_profiles && !cand.should_reprobe`), `Serial` mode (with one-off `4c` re-probe on
/// empirical `Serial` only), `Flaky` / retry limits, and host-scaled OOM safety caps.
pub fn resolve_core_bounds(
    cand: &SizerCandidate<'_>,
    pool_cores: u16,
    host_threads: u16,
    host_mem_bytes: u64,
    auto_apply_profiles: bool,
) -> CoreBounds {
    let pool = pool_cores.max(1);

    if cand.mode == ScheduleMode::Fetch {
        return CoreBounds {
            min_cores: 1,
            max_cores: 1,
        };
    }

    if cand.mode == ScheduleMode::Serial {
        if cand.mode_source == ModeSource::Empirical && auto_apply_profiles && cand.should_reprobe {
            let mut max_cores = EMPIRICAL_SERIAL_REPROBE_CORES.min(pool);
            if let Some(hi) = cand.manual_max_cores {
                max_cores = max_cores.min(hi.max(1));
            }
            if let Some(prof) = cand.profile
                && let Some(oom_cap) = effective_oom_cores_cap(prof, host_mem_bytes)
            {
                max_cores = max_cores.min(oom_cap);
            }
            if let Some(retry_cap) = cand.retry_cores_cap {
                max_cores = max_cores.min(retry_cap.max(1));
            }
            max_cores = max_cores.clamp(1, pool);
            let min_cores = cand.manual_min_cores.unwrap_or(1).clamp(1, max_cores);
            return CoreBounds {
                min_cores,
                max_cores,
            };
        }
        return CoreBounds {
            min_cores: 1,
            max_cores: 1,
        };
    }

    let mut max_cores = match cand.manual_max_cores {
        Some(hi) => hi.max(1).min(pool),
        None if cand.mode == ScheduleMode::Flaky => safe_retry_cap(host_threads).min(pool).max(1),
        None => pool,
    };

    if let Some(lo) = cand.manual_min_cores
        && cand.manual_max_cores.is_none()
    {
        max_cores = max_cores.max(lo.min(pool));
    }

    let floor_guard = cand.manual_min_cores.unwrap_or(1);

    // Static `BuildKind` caps apply unless empirical telemetry proved scaling at >= 4 cores.
    let empirical_proved_scaling = auto_apply_profiles
        && cand.profile.is_some_and(|p| {
            p.sample_count >= 1
                && p.max_tested_cores.is_some_and(|c| c >= 4)
                && p.peak_active_cores.is_some_and(|peak| peak >= 2.5)
        });
    if !empirical_proved_scaling
        && let Some(kind_cap) = cand.build_kind.initial_profile().max_useful_cores
    {
        max_cores = max_cores.min(kind_cap.max(floor_guard));
    }

    if auto_apply_profiles
        && !cand.should_reprobe
        && let Some(prof) = cand.profile
        && let Some(emp_cap) = prof.max_useful_cores
    {
        max_cores = max_cores.min(emp_cap.max(floor_guard));
    }

    if let Some(prof) = cand.profile
        && let Some(oom_cap) = effective_oom_cores_cap(prof, host_mem_bytes)
    {
        max_cores = max_cores.min(oom_cap);
    }

    if let Some(retry_cap) = cand.retry_cores_cap {
        max_cores = max_cores.min(retry_cap.max(1));
    }

    max_cores = max_cores.clamp(1, pool);
    let min_cores = cand.manual_min_cores.unwrap_or(1).clamp(1, max_cores);
    CoreBounds {
        min_cores,
        max_cores,
    }
}

fn effective_timing(cand: &SizerCandidate<'_>, bounds: CoreBounds) -> BuildTiming {
    if cand.should_reprobe && cand.mode_source != ModeSource::Manual {
        let mut t = cand.timing;
        t.max_useful_cores = Some(bounds.max_cores);
        if cand.mode == ScheduleMode::Serial && t.parallel_work_sec < 1.0 && bounds.max_cores > 1 {
            let total = t.wall_sec_at(1).max(15.0);
            t.serial_sec = 0.5 * total;
            t.parallel_work_sec = 0.5 * total;
        }
        t
    } else {
        cand.timing
    }
}

/// Computes the minimum parallel core floor for `cand`, preventing parallelizable builds from
/// being crushed to 1 core by trivial siblings while capping by host RAM so a memory-heavy build
/// never waits for a core count that cannot fit on an empty host.
pub fn min_parallel_cores(
    cand: &SizerCandidate<'_>,
    bounds: CoreBounds,
    pool_cores: u16,
    effective_ram_bytes: u64,
) -> u16 {
    let hi = bounds.max_cores.max(1);
    let lo = bounds.min_cores.clamp(1, hi);

    if hi <= 1
        || cand.mode == ScheduleMode::Serial
        || !cand.timing.parallel_work_sec.is_finite()
        || cand.timing.parallel_work_sec < MIN_PARALLEL_WORK_SEC
        || cand.timing.parallel_ratio() < MIN_PARALLEL_RATIO
    {
        return lo;
    }

    let timing = effective_timing(cand, bounds);
    let host_floor = pool_min_parallel_cores(pool_cores);
    let eff_cap = timing.cores_at_min_efficiency(MIN_EFFICIENCY_FOR_FLOOR);
    let ram_cap = max_ram_fitting_cores(cand, 1, hi, effective_ram_bytes).unwrap_or(1);
    let min_two_cap = 2u16.min(hi).min(ram_cap);

    let base_min_c = hi
        .min(host_floor)
        .min(eff_cap)
        .min(ram_cap)
        .max(min_two_cap)
        .clamp(lo, hi);

    // Cold-start prerequisite choke-point floor: an unprofiled parallel build blocking >= 4
    // downstream compute builds with at least 2x its own wall time in downstream work gets a
    // half-pool floor so it is not crushed into a narrow concurrent wave on Run 1.
    if cand.profile.is_none()
        && base_min_c >= 2
        && cand.downstream_compute_count >= CHOKE_POINT_MIN_DESCENDANTS
        && cand.downstream_lower_bound_sec(pool_cores)
            >= CHOKE_POINT_DOWNSTREAM_WALL_RATIO * timing.wall_sec_at(base_min_c)
    {
        let choke_floor = (pool_cores / 2).max(base_min_c);
        return hi.min(ram_cap).min(choke_floor).clamp(lo, hi);
    }

    base_min_c
}

#[derive(Clone, Debug)]
struct CandidateSpec<'a> {
    cand: &'a SizerCandidate<'a>,
    bounds: CoreBounds,
    timing: BuildTiming,
    min_c: u16,
    min_footprint: u16,
    min_ram: u64,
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

/// Checks whether waiting up to `MAX_CORE_WAIT_SEC` for one or more active compute builds to
/// finish gives `top` enough extra cores to beat launching immediately at `cores_avail` under a
/// conservative `1.5x` wait-overrun margin.
///
/// When ready siblings exist (`specs.len() > 1`), queries the non-recursive batch selector on the
/// hypothetical post-wait state so `c_later` reflects the actual core count `top` will receive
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
    let mut best_wait: Option<(f64, u16, f64)> = None;

    for (idx, &(wait_m, active_idx, build)) in finishers.iter().enumerate() {
        let m = idx + 1;
        finished_mask[active_idx] = true;
        freed_cores = freed_cores.saturating_add(build.active_core_footprint());
        let held_ram = if build.is_in_safe_tail() {
            build
                .predicted_peak_bytes
                .min(build.ram_commit_bytes.max(SAFE_TAIL_MIN_HELD_RAM_BYTES))
        } else {
            build.predicted_peak_bytes
        };
        freed_total_ram = freed_total_ram.saturating_add(held_ram.max(build.ram_commit_bytes));
        freed_materialized_ram = freed_materialized_ram.saturating_add(build.ram_commit_bytes);

        let future_ram = ctx.admit_budget_bytes.saturating_add(freed_total_ram).min(
            ctx.effective_ram_bytes
                .saturating_add(freed_materialized_ram),
        );
        let becomes_solo = all_active_tracked && m == ctx.active_compute;
        let future_active_compute = ctx.active_compute.saturating_sub(m);

        let (c_later, later_pool) = if specs.len() == 1 {
            let (target_pool, later_avail_cores) = if becomes_solo {
                let solo_pool = ctx.solo_cores.max(1);
                (solo_pool, solo_pool)
            } else {
                (pool, ctx.cores_avail.saturating_add(freed_cores).min(pool))
            };
            let later_bounds = resolve_core_bounds(
                top.cand,
                target_pool,
                ctx.host_threads,
                ctx.host_mem_total_bytes,
                ctx.auto_apply_profiles,
            );
            let fit = if becomes_solo {
                max_ram_fitting_cores(
                    top.cand,
                    later_bounds.min_cores,
                    later_bounds.max_cores,
                    future_ram,
                )
            } else {
                max_footprint_fitting_cores(
                    top.cand,
                    later_bounds.min_cores,
                    later_bounds.max_cores,
                    later_avail_cores,
                    target_pool,
                )
                .and_then(|max_by_c| {
                    max_ram_fitting_cores(top.cand, later_bounds.min_cores, max_by_c, future_ram)
                })
            };
            let Some(c) = fit else {
                continue;
            };
            (c, target_pool)
        } else {
            let remaining_active: Vec<ActiveBuild> = active
                .iter()
                .enumerate()
                .filter(|(i, _)| !finished_mask[*i])
                .map(|(_, b)| {
                    let mut advanced = b.clone();
                    advanced.elapsed_sec += wait_m;
                    advanced
                })
                .collect();
            let future_ctx = SizerContext {
                host_threads: ctx.host_threads,
                host_mem_total_bytes: ctx.host_mem_total_bytes,
                pool_cores: pool,
                solo_cores: ctx.solo_cores,
                cores_avail: if future_active_compute == 0 {
                    pool
                } else {
                    ctx.cores_avail.saturating_add(freed_cores).min(pool)
                },
                slots_avail: ctx.slots_avail.saturating_add(m),
                active_compute: future_active_compute,
                effective_ram_bytes: ctx.effective_ram_bytes,
                admit_budget_bytes: future_ram,
                allow_multiple_heavy_in_batch: ctx.allow_multiple_heavy_in_batch,
                auto_apply_profiles: ctx.auto_apply_profiles,
            };
            let post_wait_allocs = select_batch_allocations(
                specs,
                unstarted_all,
                &remaining_active,
                &future_ctx,
                pool,
            );
            let Some(top_alloc) = post_wait_allocs
                .iter()
                .find(|a| a.drv_path == *top.cand.drv_path)
            else {
                continue;
            };
            let target_pool = if top_alloc.reason == AllocationReason::Solo {
                ctx.solo_cores.max(1)
            } else {
                pool
            };
            (top_alloc.cores, target_pool)
        };

        if c_later <= c_now {
            continue;
        }
        let later_bounds = resolve_core_bounds(
            top.cand,
            later_pool,
            ctx.host_threads,
            ctx.host_mem_total_bytes,
            ctx.auto_apply_profiles,
        );
        let later_timing = effective_timing(top.cand, later_bounds);
        let wall_later = later_timing.wall_sec_at(c_later);
        let conservative_total = CORE_WAIT_SAFETY_MULT * wait_m + wall_later;
        let expected_saving = wall_now - (wait_m + wall_later);
        if conservative_total <= CORE_WAIT_MIN_IMPROVEMENT_RATIO * wall_now
            && expected_saving >= CORE_WAIT_MIN_SAVING_SEC
        {
            let better = match best_wait {
                None => true,
                Some((best_score, _, _)) => conservative_total < best_score - 1e-9,
            };
            if better {
                best_wait = Some((conservative_total, c_later, wait_m));
            }
        }
    }

    let (_, needed_cores, wait_m) = best_wait?;
    if let Some(backfill) = backfill_small_build(
        &specs[1..],
        ctx.cores_avail,
        ctx.admit_budget_bytes,
        pool,
        wait_m,
        false,
    ) {
        return Some(BatchPlan::Launch(vec![backfill]));
    }
    Some(BatchPlan::WaitForCores {
        waiting_for: top.cand.drv_path.clone(),
        needed_cores,
        available_cores: ctx.cores_avail,
        estimated_wait_sec: wait_m,
    })
}

fn clean_nonneg_sec(val: f64) -> f64 {
    if val.is_finite() && val > 0.0 {
        val
    } else {
        0.0
    }
}

/// Lower bound on completion + downstream critical path of eligible ready jobs not included in the
/// candidate batch `slice`. Deferred jobs cannot launch until `earliest_next` (when a batch or
/// active build finishes), and any prefix sharing a downstream tail `>= q` must finish its work
/// across `(pool_cores, total_slots)` before the `q`-second tail can run.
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
        .filter(|s| {
            s.min_ram <= admit_budget_bytes
                && !slice.iter().any(|b| b.cand.drv_path == s.cand.drv_path)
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

    let pool_f = f64::from(pool_cores.max(1));
    let slots = total_slots.max(1);
    let mut deferred_cp = 0.0_f64;
    let mut cum_core_work = 0.0_f64;
    let mut cum_min_wall = 0.0_f64;
    let mut cum_serial = 0.0_f64;
    let mut cum_par = 0.0_f64;
    let mut cum_sqrt_prod = 0.0_f64;

    for (idx, d) in deferred.iter().enumerate() {
        let q = d.cand.downstream_lower_bound_sec(pool_cores);
        let fast_wall = d.timing.wall_sec_at(d.bounds.max_cores.min(pool_cores));
        deferred_cp = deferred_cp.max(earliest_next + fast_wall + q);

        cum_core_work += d.timing.core_work_sec_at(d.min_c);
        cum_min_wall += fast_wall;
        let s = clean_nonneg_sec(d.timing.serial_sec);
        let p = clean_nonneg_sec(d.timing.parallel_work_sec);
        cum_serial += s;
        cum_par += p;
        cum_sqrt_prod += (s * p).sqrt();

        let s_eff = slots.min(idx + 1) as f64;
        let core_time = cum_core_work / pool_f;
        let slot_time = cum_min_wall / s_eff;
        // Combined slot-and-core lower bound for fixed-core builds: averaging the slot-limit
        // (`sum t_j <= s_eff * T`) and core-limit (`sum c_j * t_j <= pool * T`) inequalities
        // yields a valid lower bound independent of how cores are split across the deferred wave.
        let combined_bound_time = 0.5
            * (cum_serial / s_eff
                + cum_par / pool_f
                + 2.0 * cum_sqrt_prod / (s_eff * pool_f).sqrt());
        let wave_time = core_time.max(slot_time).max(combined_bound_time);
        deferred_cp = deferred_cp.max(earliest_next + wave_time + q);
    }

    deferred_cp
}

/// Stateless batch core planner for ready compute derivations (already ordered by descending
/// critical path). Handles:
/// - Strict solo sizing when the host has no active compute builds and a single ready build,
/// - Core-blocked wait + small-build backfill when `cores_avail < top.min_parallel_cores`,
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

    // Strict Solo path: single ready compute build on an idle compute host gets solo budget,
    // still bounded by `max_cores` (e.g. 1c wheels never waste 32c) and RAM fit.
    if ctx.active_compute == 0 && ready.len() == 1 {
        let cand = &ready[0];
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
        return BatchPlan::Launch(vec![CoreAllocation {
            drv_path: cand.drv_path.clone(),
            cores: fit_c,
            reason: AllocationReason::Solo,
        }]);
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

    // Core-blocked check when compute builds are already running: hold free cores for the
    // highest-priority parallel build instead of crushing it below `min_parallel_cores`, while
    // backfilling small builds that fit without delaying it.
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

    // Active-host core concentration wait: even when `cores_avail >= top.min_footprint`, hold
    // briefly (<= 90s) if waiting for nearly-finished active builds gives `top` enough extra
    // cores to beat launching immediately under a conservative 1.5x wait-overrun margin.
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

/// Non-recursive batch width search and joint core/RAM core assignment over precomputed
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

    // Pack highest-priority candidates fitting jointly into available cores, RAM, job slots, and
    // heavy-build concurrency limit. RAM-blocked top jobs are skipped cleanly rather than launched
    // crippled below `min_parallel_cores` or stalling lower-RAM peers.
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

    // Empty-host anti-deadlock fallback: if nothing fit at `min_parallel_cores` because RAM was
    // slightly tighter than `min_ram`, launch the highest-priority job that fits at >= 1 core.
    if packable.is_empty() {
        if ctx.active_compute == 0 {
            for spec in specs {
                let Some(max_by_cores) = max_footprint_fitting_cores(
                    spec.cand,
                    1,
                    spec.bounds.max_cores,
                    ctx.cores_avail,
                    pool,
                ) else {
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
        }
        return Vec::new();
    }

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

    // Precompute baseline remaining core-seconds and 1-core minimum work across all unstarted
    // compute builds (ensuring every ready build is represented even if a caller only passed
    // Pending nodes).
    let mut unstarted_work_by_drv: HashMap<&DrvPath, f64> =
        HashMap::with_capacity(unstarted_all.len().max(specs.len()));
    let mut unstarted_min_work_by_drv: HashMap<&DrvPath, f64> =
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

    struct ScoredBatch {
        makespan: f64,
        mean_wall: f64,
        allocs: Vec<CoreAllocation>,
    }

    let mut k1_plan: Option<(ScoredBatch, bool)> = None;
    let mut best_multi: Option<ScoredBatch> = None;

    for k in 1..=packable.len() {
        let slice = &packable[..k];

        // Idle-host `k == 1` Solo candidate: evaluate against `ctx.solo_cores` so a dominant
        // build can take the full host when running alone beats splitting with minor siblings.
        if k == 1 && ctx.active_compute == 0 {
            let spec0 = slice[0];
            let solo_pool = ctx.solo_cores.max(1);
            let solo_bounds = resolve_core_bounds(
                spec0.cand,
                solo_pool,
                ctx.host_threads,
                ctx.host_mem_total_bytes,
                ctx.auto_apply_profiles,
            );
            let solo_timing = effective_timing(spec0.cand, solo_bounds);
            let Some(solo_c) = max_ram_fitting_cores(
                spec0.cand,
                solo_bounds.min_cores,
                solo_bounds.max_cores,
                ctx.admit_budget_bytes,
            ) else {
                continue;
            };

            let wall_0 = solo_timing.wall_sec_at(solo_c);
            let batch_cp = wall_0 + spec0.cand.downstream_lower_bound_sec(pool);
            let deferred_cp = estimate_deferred_ready_cp(
                specs,
                slice,
                wall_0,
                pool,
                total_slots,
                ctx.admit_budget_bytes,
            );
            let batch_baseline_work = unstarted_work_by_drv
                .get(spec0.cand.drv_path)
                .copied()
                .unwrap_or(0.0);
            let rest_unstarted = (total_unstarted_work - batch_baseline_work).max(0.0);
            let work_bound = wall_0 + rest_unstarted / f64::from(pool);
            let makespan = batch_cp.max(deferred_cp).max(work_bound);
            let exceeds_eff_cap =
                solo_c > solo_timing.cores_at_min_efficiency(MIN_EFFICIENCY_FOR_SOLO_GUARD);

            k1_plan = Some((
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
            ));
            continue;
        }

        let mut alloc: Vec<u16> = slice.iter().map(|s| s.min_c).collect();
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

        let weights: Vec<f64> = priorities
            .iter()
            .map(|&p| (p / max_priority).clamp(0.10, 1.0))
            .collect();

        let step_max_cores: Vec<u16> = slice.iter().map(|s| s.bounds.max_cores).collect();

        while rem_cores > 0 {
            let mut best_step: Option<(usize, f64, u16, u64)> = None;
            for i in 0..k {
                let c = alloc[i];
                if c >= step_max_cores[i] {
                    continue;
                }
                let next_c = c.saturating_add(1);
                let next_fp = effective_core_footprint_for(slice[i].cand, next_c, pool);
                let fp_delta = next_fp.saturating_sub(footprints[i]);
                if fp_delta > rem_cores {
                    continue;
                }
                let next_mem = effective_admit_mem_bytes(slice[i].cand, next_c);
                let mem_delta = next_mem.saturating_sub(mems[i]);
                if mem_delta > rem_ram {
                    continue;
                }
                let gain = weights[i] * slice[i].timing.marginal_time_saved(c);
                if !gain.is_finite() || gain <= 0.0 {
                    continue;
                }
                let better = match best_step {
                    None => true,
                    Some((best_i, best_gain, _, _)) => {
                        gain > best_gain + 1e-12
                            || ((gain - best_gain).abs() <= 1e-12 && i < best_i)
                    }
                };
                if better {
                    best_step = Some((i, gain, next_fp, next_mem));
                }
            }

            let Some((i, _, next_fp, next_mem)) = best_step else {
                break;
            };
            let fp_delta = next_fp.saturating_sub(footprints[i]);
            let mem_delta = next_mem.saturating_sub(mems[i]);
            alloc[i] = alloc[i].saturating_add(1);
            footprints[i] = next_fp;
            mems[i] = next_mem;
            rem_cores = rem_cores.saturating_sub(fp_delta);
            rem_ram = rem_ram.saturating_sub(mem_delta);
        }

        let mut batch_cp: f64 = 0.0;
        let mut batch_work: f64 = 0.0;
        let mut min_batch_wall: f64 = f64::INFINITY;
        let mut max_batch_wall: f64 = 0.0;
        let mut slowest_down_work: f64 = 0.0;
        let mut sum_batch_wall: f64 = 0.0;
        let mut batch_baseline_work: f64 = 0.0;
        let mut batch_min_work: f64 = 0.0;

        for i in 0..k {
            let wall_i = slice[i].timing.wall_sec_at(alloc[i]);
            let down_bound = slice[i].cand.downstream_lower_bound_sec(pool);
            let down_work_i = clean_nonneg_sec(slice[i].cand.downstream_compute_work_sec);
            batch_cp = batch_cp.max(wall_i + down_bound);
            batch_work += f64::from(footprints[i]) * wall_i;
            min_batch_wall = min_batch_wall.min(wall_i);
            if wall_i > max_batch_wall + 1e-12
                || ((wall_i - max_batch_wall).abs() <= 1e-12 && down_work_i > slowest_down_work)
            {
                max_batch_wall = wall_i;
                slowest_down_work = down_work_i;
            }
            sum_batch_wall += wall_i;
            if let Some(&w) = unstarted_work_by_drv.get(slice[i].cand.drv_path) {
                batch_baseline_work += w;
            }
            if let Some(&w_min) = unstarted_min_work_by_drv.get(slice[i].cand.drv_path) {
                batch_min_work += w_min;
            }
        }

        let idle_work = if min_batch_wall.is_finite() {
            f64::from(rem_cores) * min_batch_wall
        } else {
            0.0
        };
        let earliest_next = if active_rem_min.is_finite() {
            min_batch_wall.min(active_rem_min)
        } else {
            min_batch_wall
        };
        let deferred_cp = estimate_deferred_ready_cp(
            specs,
            slice,
            earliest_next,
            pool,
            total_slots,
            ctx.admit_budget_bytes,
        );
        let active_work_within: f64 = active
            .iter()
            .filter(|b| !b.is_fast_lane())
            .map(|b| {
                let rem = clean_nonneg_sec(b.estimate_remaining_sec());
                f64::from(b.active_core_footprint()) * rem.min(max_batch_wall)
            })
            .sum();
        let gap_cap =
            (f64::from(pool) * max_batch_wall - batch_work - idle_work - active_work_within)
                .max(0.0);
        let rest_unstarted = (total_unstarted_work - batch_baseline_work).max(0.0);
        let rest_min_work = (total_unstarted_min_work - batch_min_work).max(0.0);
        let blocked_ratio = if rest_min_work > 0.0 {
            (slowest_down_work / rest_min_work).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let blocked_work = rest_unstarted * blocked_ratio;
        let fillable_work = (rest_unstarted - blocked_work).max(0.0);
        let tail_idle_work = (gap_cap - fillable_work).max(0.0);
        let rest_work = rest_unstarted + active_rem_work;
        let work_bound = (batch_work + idle_work + tail_idle_work + rest_work) / f64::from(pool);
        let makespan = batch_cp
            .max(deferred_cp)
            .max(active_rem_max)
            .max(work_bound);
        let mean_wall = sum_batch_wall / (k as f64);

        if k == 1 {
            let exceeds_eff_cap = alloc[0]
                > slice[0]
                    .timing
                    .cores_at_min_efficiency(MIN_EFFICIENCY_FOR_SOLO_GUARD);
            k1_plan = Some((
                ScoredBatch {
                    makespan,
                    mean_wall,
                    allocs: vec![CoreAllocation {
                        drv_path: slice[0].cand.drv_path.clone(),
                        cores: alloc[0],
                        reason: AllocationReason::Batch,
                    }],
                },
                exceeds_eff_cap,
            ));
        } else {
            let is_better = match &best_multi {
                None => true,
                Some(best) => {
                    makespan < best.makespan - 1e-9
                        || ((makespan - best.makespan).abs() <= 1e-9
                            && mean_wall < best.mean_wall - 1e-9)
                }
            };
            if is_better {
                let allocs = slice
                    .iter()
                    .zip(alloc)
                    .map(|(spec, cores)| CoreAllocation {
                        drv_path: spec.cand.drv_path.clone(),
                        cores,
                        reason: AllocationReason::Batch,
                    })
                    .collect();
                best_multi = Some(ScoredBatch {
                    makespan,
                    mean_wall,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Accelerator, GIB, PkgKey, PressureBand};

    fn drv(name: &str) -> DrvPath {
        DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv"))
    }

    fn cand_with_kind<'a>(
        path: &'a DrvPath,
        kind: BuildKind,
        critical_path_sec: f64,
        downstream_cp: f64,
    ) -> SizerCandidate<'a> {
        let timing = kind.initial_timing();
        SizerCandidate {
            drv_path: path,
            mode: if kind == BuildKind::Fetch {
                ScheduleMode::Fetch
            } else {
                ScheduleMode::Parallel
            },
            mode_source: ModeSource::Default,
            build_kind: kind,
            profile: None,
            timing,
            manual_min_cores: None,
            manual_max_cores: None,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec,
            downstream_critical_path_sec: downstream_cp,
            downstream_compute_count: 0,
            downstream_compute_work_sec: 0.0,
            should_reprobe: false,
            is_mem_heavy: matches!(kind, BuildKind::Cuda | BuildKind::Rocm),
        }
    }

    fn workstation_ctx(
        active_compute: usize,
        cores_avail: u16,
        slots_avail: usize,
        admit_budget_gib: u64,
    ) -> SizerContext {
        SizerContext {
            host_threads: 32,
            host_mem_total_bytes: 128 * GIB,
            pool_cores: 28,
            solo_cores: 32,
            cores_avail,
            slots_avail,
            active_compute,
            effective_ram_bytes: 100 * GIB,
            admit_budget_bytes: admit_budget_gib * GIB,
            allow_multiple_heavy_in_batch: true,
            auto_apply_profiles: true,
        }
    }

    fn sample_profile(max_useful: Option<u16>, observed_mode: Option<ScheduleMode>) -> PkgProfile {
        PkgProfile {
            pkg_key: PkgKey::from("pkg"),
            sample_count: 5,
            serial_sec: 20.0,
            parallel_work_sec: 160.0,
            peak_active_cores: max_useful.map(f64::from),
            max_useful_cores: max_useful,
            peak_commit_bytes: Some(2 * GIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: Some(8),
            is_calibrated: false,
            max_tested_cores: Some(16),
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode,
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: 5,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.86,
            builds_since_mode_change: 4,
            last_mode_change_at: None,
            updated_at: 0,
        }
    }

    fn active_compute_build(name: &str, cores: u16, est_wall: f64, elapsed: f64) -> ActiveBuild {
        ActiveBuild {
            drv_path: drv(name),
            pkg_key: PkgKey::from(name),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: cores,
            effective_core_footprint: cores,
            predicted_peak_bytes: 4 * GIB,
            live_commit_bytes: 2 * GIB,
            ram_commit_bytes: 2 * GIB,
            est_wall_sec: est_wall,
            started_unix: 1_700_000_000,
            elapsed_sec: elapsed,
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

    #[test]
    fn pool_min_parallel_cores_matches_host_scaling_table() {
        assert_eq!(pool_min_parallel_cores(1), 1);
        assert_eq!(pool_min_parallel_cores(2), 1);
        assert_eq!(pool_min_parallel_cores(3), 1);
        assert_eq!(pool_min_parallel_cores(4), 2);
        assert_eq!(pool_min_parallel_cores(7), 2);
        assert_eq!(pool_min_parallel_cores(8), 2);
        assert_eq!(pool_min_parallel_cores(14), 3);
        assert_eq!(pool_min_parallel_cores(15), 3);
        assert_eq!(pool_min_parallel_cores(16), 4);
        assert_eq!(pool_min_parallel_cores(28), 7);
        assert_eq!(pool_min_parallel_cores(30), 7);
        assert_eq!(pool_min_parallel_cores(60), 10);
        assert_eq!(pool_min_parallel_cores(124), 10);
    }

    #[test]
    fn resolve_bounds_enforces_manual_serial_reprobe_oom_decay_and_auto_profile_flag() {
        let p = drv("pkg");

        // Empirical max_useful_cores applies when auto_apply_profiles && !should_reprobe.
        let prof = sample_profile(Some(5), Some(ScheduleMode::Parallel));
        let mut c = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
        c.profile = Some(&prof);
        assert_eq!(
            resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 1,
                max_cores: 5
            }
        );
        // --no-auto-profile disables empirical max_useful_cores cap.
        assert_eq!(
            resolve_core_bounds(&c, 28, 32, 128 * GIB, false),
            CoreBounds {
                min_cores: 1,
                max_cores: 28
            }
        );
        // Re-probe lifts empirical max_useful_cores cap.
        c.should_reprobe = true;
        assert_eq!(
            resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 1,
                max_cores: 28
            }
        );
        // Manual min_cores lifts empirical cap up to manual floor.
        c.should_reprobe = false;
        c.manual_min_cores = Some(8);
        assert_eq!(
            resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 8,
                max_cores: 8
            }
        );

        // Empirical Serial allows 4c one-off re-probe, NEVER manual mode = "serial".
        let ser_prof = sample_profile(Some(1), Some(ScheduleMode::Serial));
        let mut ser = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
        ser.mode = ScheduleMode::Serial;
        ser.mode_source = ModeSource::Empirical;
        ser.profile = Some(&ser_prof);
        assert_eq!(
            resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 1,
                max_cores: 1
            }
        );
        ser.should_reprobe = true;
        assert_eq!(
            resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 1,
                max_cores: 4
            }
        );
        ser.mode_source = ModeSource::Manual;
        assert_eq!(
            resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
            CoreBounds {
                min_cores: 1,
                max_cores: 1
            }
        );

        // OOM cap halves last_oom_cores, decays after >= 3 clean passes with oom_rate < 0.15,
        // and ignores OOMs from hosts with <= 1/1.5 of current RAM.
        let mut oom_prof = sample_profile(None, Some(ScheduleMode::Parallel));
        oom_prof.oom_rate = 0.25;
        oom_prof.consecutive_clean_passes = 0;
        oom_prof.last_oom_cores = Some(16);
        oom_prof.last_oom_host_mem_bytes = Some(16 * GIB);
        assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), Some(8));
        assert_eq!(effective_oom_cores_cap(&oom_prof, 24 * GIB), None);

        // OOM safety cap still applies even when auto_apply_profiles = false.
        let mut oom_cand = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
        oom_cand.profile = Some(&oom_prof);
        assert_eq!(
            resolve_core_bounds(&oom_cand, 28, 32, 16 * GIB, false),
            CoreBounds {
                min_cores: 1,
                max_cores: 8
            }
        );

        oom_prof.oom_rate = 0.10;
        oom_prof.consecutive_clean_passes = 2;
        assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), Some(8));
        oom_prof.consecutive_clean_passes = 3;
        assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), None);
    }

    #[test]
    fn min_parallel_cores_respects_efficiency_host_ram_deadlock_guard_and_manual_floor() {
        let p = drv("cuda");
        let cuda = cand_with_kind(&p, BuildKind::Cuda, 1000.0, 0.0);
        let bounds = resolve_core_bounds(&cuda, 28, 32, 128 * GIB, true);
        // Ample RAM: pool_min_parallel_cores(28) == 7.
        assert_eq!(min_parallel_cores(&cuda, bounds, 28, 100 * GIB), 7);
        // Tight host RAM (12 GiB): 4G + 3*2.2G = 10.6G <= 12G < 4G + 4*2.2G = 12.8G -> capped to 3!
        assert_eq!(min_parallel_cores(&cuda, bounds, 28, 12 * GIB), 3);
        // Very tight host RAM (5 GiB): even 1c > 5 GiB -> falls back to 1 instead of deadlocking.
        assert_eq!(min_parallel_cores(&cuda, bounds, 28, 5 * GIB), 1);

        // LowParallel has parallel_work_sec = 3.8 < 12.0 -> floor is 1.
        let lp = cand_with_kind(&p, BuildKind::LowParallel, 15.0, 0.0);
        let lp_bounds = resolve_core_bounds(&lp, 28, 32, 128 * GIB, true);
        assert_eq!(lp_bounds.max_cores, 2);
        assert_eq!(min_parallel_cores(&lp, lp_bounds, 28, 100 * GIB), 1);

        // Standard (eff_cap = 4 at 60%) gets 4 on 32T, or manual_min_cores if higher.
        let mut std_c = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
        let std_bounds = resolve_core_bounds(&std_c, 28, 32, 128 * GIB, true);
        assert_eq!(min_parallel_cores(&std_c, std_bounds, 28, 100 * GIB), 4);
        std_c.manual_min_cores = Some(8);
        let std_manual = resolve_core_bounds(&std_c, 28, 32, 128 * GIB, true);
        assert_eq!(min_parallel_cores(&std_c, std_manual, 28, 100 * GIB), 8);
    }

    #[test]
    fn solo_path_respects_max_useful_cores_and_never_wastes_32c_on_single_core_wheel() {
        let wheel_drv = drv("python-wheel");
        let wheel = cand_with_kind(&wheel_drv, BuildKind::SingleCore, 30.0, 0.0);
        let ctx = workstation_ctx(0, 28, 8, 100);
        assert_eq!(
            plan_ready_batch(
                std::slice::from_ref(&wheel),
                std::slice::from_ref(&wheel),
                &[],
                &ctx
            ),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: wheel_drv,
                cores: 1,
                reason: AllocationReason::Solo,
            }])
        );

        let big_drv = drv("llvm");
        let big = cand_with_kind(&big_drv, BuildKind::BigParallel, 600.0, 0.0);
        assert_eq!(
            plan_ready_batch(
                std::slice::from_ref(&big),
                std::slice::from_ref(&big),
                &[],
                &ctx
            ),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: big_drv,
                cores: 32,
                reason: AllocationReason::Solo,
            }])
        );
    }

    #[test]
    fn parallel_jobs_are_never_crushed_to_one_core_by_serial_siblings() {
        let d_big1 = drv("big1");
        let d_big2 = drv("big2");
        let s_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("ser{i}"))).collect();

        let mut ready = vec![
            cand_with_kind(&d_big1, BuildKind::BigParallel, 400.0, 0.0),
            cand_with_kind(&d_big2, BuildKind::BigParallel, 350.0, 0.0),
        ];
        for d in &s_drvs {
            ready.push(cand_with_kind(d, BuildKind::SingleCore, 30.0, 0.0));
        }

        let ctx = workstation_ctx(0, 28, 8, 100);
        let plan = plan_ready_batch(&ready, &ready, &[], &ctx);
        let BatchPlan::Launch(allocs) = plan else {
            panic!("expected Launch, got {plan:?}");
        };
        let big1_cores = allocs
            .iter()
            .find(|a| a.drv_path == d_big1)
            .expect("big1 launched")
            .cores;
        assert!(
            big1_cores >= 7,
            "expected big1 >= 7 cores, got {big1_cores}"
        );
        if let Some(big2) = allocs.iter().find(|a| a.drv_path == d_big2) {
            assert!(
                big2.cores >= 7,
                "expected big2 >= 7 cores, got {}",
                big2.cores
            );
        }
        assert!(allocs.iter().map(|a| a.cores).sum::<u16>() <= 28);
    }

    #[test]
    fn core_blocked_top_waits_for_cores_or_backfills_small_builds() {
        let d_big = drv("big-waiting");
        let d_long_std = drv("long-std");
        let d_short_std = drv("short-std");
        let d_single = drv("single");

        let active = vec![
            active_compute_build("run1", 12, 60.0, 20.0), // 40s remaining
            active_compute_build("run2", 12, 80.0, 30.0), // 50s remaining
        ];
        let ctx = workstation_ctx(2, 4, 6, 80);

        // Long Standard (T(4)=45s > 1.05 * 40s = 42s) must NOT backfill -> WaitForCores!
        let ready_wait = vec![
            cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
            cand_with_kind(&d_long_std, BuildKind::Standard, 100.0, 0.0),
        ];
        match plan_ready_batch(&ready_wait, &ready_wait, &active, &ctx) {
            BatchPlan::WaitForCores {
                waiting_for,
                needed_cores,
                available_cores,
                estimated_wait_sec,
            } => {
                assert_eq!(waiting_for, d_big);
                assert_eq!(needed_cores, 7);
                assert_eq!(available_cores, 4);
                assert!((estimated_wait_sec - 40.0).abs() < 1e-6);
            }
            other => panic!("expected WaitForCores, got {other:?}"),
        }

        // Short parallelizable job (`min_c = 4`, `T(4) = 8s <= 42s`) backfills cleanly at 4c.
        let mut short_std = cand_with_kind(&d_short_std, BuildKind::Standard, 20.0, 0.0);
        short_std.timing = BuildTiming {
            serial_sec: 4.0,
            parallel_work_sec: 16.0,
            max_useful_cores: None,
        };
        let ready_short = vec![
            cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
            short_std,
        ];
        assert_eq!(
            plan_ready_batch(&ready_short, &ready_short, &active, &ctx),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_short_std,
                cores: 4,
                reason: AllocationReason::Backfill,
            }])
        );

        // 1-core SingleCore job backfills cleanly at 1c without delaying big-waiting.
        let ready_single = vec![
            cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
            cand_with_kind(&d_single, BuildKind::SingleCore, 30.0, 0.0),
        ];
        assert_eq!(
            plan_ready_batch(&ready_single, &ready_single, &active, &ctx),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_single,
                cores: 1,
                reason: AllocationReason::Backfill,
            }])
        );
    }

    #[test]
    fn ram_blocked_top_is_skipped_without_crippling_or_stalling_lower_ram_peers() {
        let d_cuda = drv("giant-cuda");
        let d_std = drv("small-std");
        let active = vec![active_compute_build("run1", 10, 120.0, 20.0)];

        // 18 cores available (>= cuda min_c=7), but admit_budget=12 GiB < cuda(7c)=19.4 GiB.
        // Cuda must NOT be crippled to 3c, and small-std must run cleanly instead of stalling!
        let ctx = workstation_ctx(1, 18, 7, 12);
        let ready = vec![
            cand_with_kind(&d_cuda, BuildKind::Cuda, 1200.0, 0.0),
            cand_with_kind(&d_std, BuildKind::Standard, 100.0, 0.0),
        ];
        match plan_ready_batch(&ready, &ready, &active, &ctx) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs.len(), 1);
                assert_eq!(allocs[0].drv_path, d_std);
                assert!(allocs[0].cores >= 4);
                assert_eq!(allocs[0].reason, AllocationReason::Batch);
            }
            other => panic!("expected small-std Launch skipping RAM-blocked cuda, got {other:?}"),
        }
    }

    #[test]
    fn yellow_heavy_limit_allows_at_most_one_heavy_job_in_batch() {
        let d_h1 = drv("cuda1");
        let d_h2 = drv("cuda2");
        let d_small = drv("std1");
        let mut ctx = workstation_ctx(0, 16, 8, 80);
        ctx.pool_cores = 16;
        ctx.solo_cores = 16;
        ctx.allow_multiple_heavy_in_batch = false;

        let ready = vec![
            cand_with_kind(&d_h1, BuildKind::Cuda, 1200.0, 0.0),
            cand_with_kind(&d_h2, BuildKind::Cuda, 1100.0, 0.0),
            cand_with_kind(&d_small, BuildKind::Standard, 100.0, 0.0),
        ];
        match plan_ready_batch(&ready, &ready, &[], &ctx) {
            BatchPlan::Launch(allocs) => {
                let launched_drvs: Vec<&DrvPath> = allocs.iter().map(|a| &a.drv_path).collect();
                assert!(launched_drvs.contains(&&d_h1));
                assert!(!launched_drvs.contains(&&d_h2));
            }
            other => panic!("expected Launch with at most 1 heavy job, got {other:?}"),
        }
    }

    #[test]
    fn empty_host_fallback_never_deadlocks_when_ram_slightly_below_min_parallel_cores() {
        let d_cuda = drv("cuda");
        let d_cuda2 = drv("cuda2");
        // effective_ram = 100 GiB -> min_c = 7 (19.4 GiB), but admit_budget = 10 GiB (e.g. active
        // fast-lane or temporary dip) -> min_c does not fit, yet 2c (8.4 GiB) fits on empty host.
        let ctx = workstation_ctx(0, 28, 8, 10);
        let ready = vec![
            cand_with_kind(&d_cuda, BuildKind::Cuda, 1200.0, 0.0),
            cand_with_kind(&d_cuda2, BuildKind::Cuda, 1100.0, 0.0),
        ];
        match plan_ready_batch(&ready, &ready, &[], &ctx) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs.len(), 1);
                assert_eq!(allocs[0].drv_path, d_cuda);
                assert_eq!(allocs[0].cores, 2);
            }
            other => panic!("expected empty-host fallback Launch at 2c, got {other:?}"),
        }
    }

    #[test]
    fn mixed_heavy_and_many_light_peers_concentrates_cores_on_heavy_builds() {
        let ctx_32t = workstation_ctx(0, 28, 8, 100);

        // Case 1: 1 BigParallel + 6 Standard on 32T (pool=28) -> concentrates >= 18c on heavy
        // instead of fragmenting all 7 jobs to a few cores each.
        let d_heavy1 = drv("heavy1");
        let std_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("std{i}"))).collect();
        let mut ready_1h = vec![cand_with_kind(
            &d_heavy1,
            BuildKind::BigParallel,
            197.0,
            0.0,
        )];
        for d in &std_drvs {
            ready_1h.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
        }
        let BatchPlan::Launch(allocs_1h) = plan_ready_batch(&ready_1h, &ready_1h, &[], &ctx_32t)
        else {
            panic!("expected Launch for 1 heavy + 6 light");
        };
        assert_eq!(allocs_1h[0].drv_path, d_heavy1);
        assert!(
            allocs_1h[0].cores >= 18,
            "expected heavy build to receive >= 18c on 28c pool, got {allocs_1h:?}"
        );
        assert!(allocs_1h.len() < ready_1h.len());
        assert!(allocs_1h.iter().all(|a| a.cores >= 4));

        // Case 2: 2 BigParallel + 6 Standard on 32T (pool=28) -> both heavy builds get >= 10c
        // each (never diluted to 4-6c fragments that drag out tail latency after light jobs end).
        let d_heavy2 = drv("heavy2");
        let mut ready_2h = vec![
            cand_with_kind(&d_heavy1, BuildKind::BigParallel, 197.0, 0.0),
            cand_with_kind(&d_heavy2, BuildKind::BigParallel, 197.0, 0.0),
        ];
        for d in &std_drvs {
            ready_2h.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
        }
        let BatchPlan::Launch(allocs_2h) = plan_ready_batch(&ready_2h, &ready_2h, &[], &ctx_32t)
        else {
            panic!("expected Launch for 2 heavy + 6 light");
        };
        assert_eq!(allocs_2h[0].drv_path, d_heavy1);
        assert_eq!(allocs_2h[1].drv_path, d_heavy2);
        assert!(
            allocs_2h[0].cores >= 10 && allocs_2h[1].cores >= 10,
            "expected both heavy builds >= 10c each on 28c pool, got {allocs_2h:?}"
        );

        // Case 3: 1 giant Cuda + 6 Standard on 32T -> Cuda concentrates >= 24c out of 28c.
        let d_cuda = drv("cuda-heavy");
        let mut ready_cuda = vec![cand_with_kind(&d_cuda, BuildKind::Cuda, 1313.0, 0.0)];
        for d in &std_drvs {
            ready_cuda.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
        }
        let BatchPlan::Launch(allocs_cuda) =
            plan_ready_batch(&ready_cuda, &ready_cuda, &[], &ctx_32t)
        else {
            panic!("expected Launch for 1 cuda + 6 light");
        };
        assert_eq!(allocs_cuda[0].drv_path, d_cuda);
        assert!(
            allocs_cuda[0].cores >= 24,
            "expected Cuda build >= 24c on 28c pool, got {allocs_cuda:?}"
        );

        // Case 4: 1 BigParallel + 6 SingleCore on 32T -> BigParallel gets >= 24c.
        let sc_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("sc{i}"))).collect();
        let mut ready_sc = vec![cand_with_kind(
            &d_heavy1,
            BuildKind::BigParallel,
            197.0,
            0.0,
        )];
        for d in &sc_drvs {
            ready_sc.push(cand_with_kind(d, BuildKind::SingleCore, 30.0, 0.0));
        }
        let BatchPlan::Launch(allocs_sc) = plan_ready_batch(&ready_sc, &ready_sc, &[], &ctx_32t)
        else {
            panic!("expected Launch for 1 heavy + 6 single-core");
        };
        assert_eq!(allocs_sc[0].drv_path, d_heavy1);
        assert!(
            allocs_sc[0].cores >= 24,
            "expected BigParallel >= 24c alongside SingleCore siblings, got {allocs_sc:?}"
        );

        // Case 5: 2 BigParallel + 8 Standard on 64T (pool=60) -> both heavy builds >= 20c each.
        let ctx_64t = SizerContext {
            host_threads: 64,
            host_mem_total_bytes: 256 * GIB,
            pool_cores: 60,
            solo_cores: 64,
            cores_avail: 60,
            slots_avail: 16,
            active_compute: 0,
            effective_ram_bytes: 220 * GIB,
            admit_budget_bytes: 220 * GIB,
            allow_multiple_heavy_in_batch: true,
            auto_apply_profiles: true,
        };
        let std8_drvs: Vec<DrvPath> = (0..8).map(|i| drv(&format!("s64_{i}"))).collect();
        let mut ready_64t = vec![
            cand_with_kind(&d_heavy1, BuildKind::BigParallel, 156.0, 0.0),
            cand_with_kind(&d_heavy2, BuildKind::BigParallel, 156.0, 0.0),
        ];
        for d in &std8_drvs {
            ready_64t.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
        }
        let BatchPlan::Launch(allocs_64t) = plan_ready_batch(&ready_64t, &ready_64t, &[], &ctx_64t)
        else {
            panic!("expected Launch on 64T");
        };
        assert_eq!(allocs_64t[0].drv_path, d_heavy1);
        assert_eq!(allocs_64t[1].drv_path, d_heavy2);
        assert!(
            allocs_64t[0].cores >= 20 && allocs_64t[1].cores >= 20,
            "expected both heavy builds >= 20c on 60c pool, got {allocs_64t:?}"
        );
    }

    #[test]
    fn shared_downstream_tail_and_waiting_efficiency_cap_prevent_single_job_serialization() {
        // 4 identical Standard leaves all feeding a shared downstream top (down_cp = 35.4s) on 32T:
        // must launch all 4 in parallel (`[7, 7, 7, 7]`) instead of collapsing to `k = 1` at 28c.
        let ctx_32t = workstation_ctx(0, 28, 8, 100);
        let leaves: Vec<DrvPath> = (0..4).map(|i| drv(&format!("leaf{i}"))).collect();
        let ready: Vec<SizerCandidate<'_>> = leaves
            .iter()
            .map(|d| cand_with_kind(d, BuildKind::Standard, 70.7, 35.4))
            .collect();
        let BatchPlan::Launch(allocs) = plan_ready_batch(&ready, &ready, &[], &ctx_32t) else {
            panic!("expected 4-way parallel launch");
        };
        assert_eq!(allocs.len(), 4);
        assert_eq!(allocs.iter().map(|a| a.cores).sum::<u16>(), 28);
        assert!(allocs.iter().all(|a| a.cores == 7));

        // 2 cold Standard leaves where leaf0 has a longer downstream chain (70.7s vs 35.4s):
        // waiting efficiency cap prevents leaf0 from hogging all 28c at 15% efficiency.
        let d_a = drv("chain-a");
        let d_b = drv("branch-b");
        let pair = vec![
            cand_with_kind(&d_a, BuildKind::Standard, 106.0, 70.7),
            cand_with_kind(&d_b, BuildKind::Standard, 70.7, 35.4),
        ];
        let BatchPlan::Launch(pair_allocs) = plan_ready_batch(&pair, &pair, &[], &ctx_32t) else {
            panic!("expected 2-way launch");
        };
        assert_eq!(pair_allocs.len(), 2);
        assert!(pair_allocs[0].cores > pair_allocs[1].cores);
        assert_eq!(pair_allocs[0].cores + pair_allocs[1].cores, 28);
    }

    fn workstation_30_ctx(
        active_compute: usize,
        cores_avail: u16,
        slots_avail: usize,
        admit_budget_gib: u64,
    ) -> SizerContext {
        SizerContext {
            host_threads: 32,
            host_mem_total_bytes: 128 * GIB,
            pool_cores: 30,
            solo_cores: 32,
            cores_avail,
            slots_avail,
            active_compute,
            effective_ram_bytes: 100 * GIB,
            admit_budget_bytes: admit_budget_gib * GIB,
            allow_multiple_heavy_in_batch: true,
            auto_apply_profiles: true,
        }
    }

    fn profiled_cand<'a>(
        path: &'a DrvPath,
        kind: BuildKind,
        profile: &'a PkgProfile,
        down_cp: f64,
        down_count: usize,
        down_work: f64,
    ) -> SizerCandidate<'a> {
        let timing = profile.timing();
        let cp = timing.wall_sec_at(7) + down_cp;
        SizerCandidate {
            drv_path: path,
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            build_kind: kind,
            profile: Some(profile),
            timing,
            manual_min_cores: None,
            manual_max_cores: None,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec: cp,
            downstream_critical_path_sec: down_cp,
            downstream_compute_count: down_count,
            downstream_compute_work_sec: down_work,
            should_reprobe: false,
            is_mem_heavy: false,
        }
    }

    fn timing_profile(name: &str, serial_sec: f64, parallel_work_sec: f64) -> PkgProfile {
        let mut p = sample_profile(None, Some(ScheduleMode::Parallel));
        p.pkg_key = PkgKey::from(name);
        p.serial_sec = serial_sec;
        p.parallel_work_sec = parallel_work_sec;
        p.peak_active_cores = Some(30.0);
        p.max_tested_cores = Some(32);
        p
    }

    #[test]
    fn idle_host_solo_scoring_concentrates_giant_with_tiny_sibling_and_guards_cold_pairs() {
        let ctx = workstation_30_ctx(0, 30, 8, 100);

        // Long parallel giant (~22m at 32c) alongside a 1c 10.6s helper -> Solo 32c eliminates
        // locking the giant at 29c for the entire build after the 10.6s sibling exits.
        let d_giant = drv("office-suite");
        let d_helper = drv("perl-xs-helper");
        let giant_prof = timing_profile("office-suite", 90.0, 37_500.0);
        let helper_prof = timing_profile("perl-xs-helper", 10.6, 0.0);
        let mut helper = profiled_cand(&d_helper, BuildKind::SingleCore, &helper_prof, 0.0, 0, 0.0);
        helper.timing.max_useful_cores = Some(1);
        helper.mode = ScheduleMode::Serial;

        let ready_giant = vec![
            profiled_cand(&d_giant, BuildKind::BigParallel, &giant_prof, 0.0, 0, 0.0),
            helper,
        ];
        assert_eq!(
            plan_ready_batch(&ready_giant, &ready_giant, &[], &ctx),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_giant,
                cores: 32,
                reason: AllocationReason::Solo,
            }])
        );

        // 4 identical cold Standard leaves on B_green=30 -> [8, 8, 7, 7] (no B=30 cliff).
        let leaves: Vec<DrvPath> = (0..4).map(|i| drv(&format!("leaf30_{i}"))).collect();
        let ready_leaves: Vec<SizerCandidate<'_>> = leaves
            .iter()
            .map(|d| cand_with_kind(d, BuildKind::Standard, 70.7, 35.4))
            .collect();
        let BatchPlan::Launch(leaf_allocs) =
            plan_ready_batch(&ready_leaves, &ready_leaves, &[], &ctx)
        else {
            panic!("expected 4-way launch on B=30");
        };
        let leaf_cores: Vec<u16> = leaf_allocs.iter().map(|a| a.cores).collect();
        assert_eq!(leaf_cores, vec![8, 8, 7, 7]);

        // Cold 1 prereq (3-hop chain) + 5 cold Standard leaves on B=30: must NOT strand idle
        // cores by picking k=1 at 10c; Solo-selection guard keeps siblings running concurrently.
        let d_prereq = drv("std-prereq");
        let extra: Vec<DrvPath> = (0..5).map(|i| drv(&format!("std-leaf-{i}"))).collect();
        let mut ready_chain = vec![cand_with_kind(&d_prereq, BuildKind::Standard, 141.0, 106.0)];
        for d in &extra {
            ready_chain.push(cand_with_kind(d, BuildKind::Standard, 35.4, 0.0));
        }
        let BatchPlan::Launch(chain_allocs) =
            plan_ready_batch(&ready_chain, &ready_chain, &[], &ctx)
        else {
            panic!("expected multi-job launch for cold Standard chain + leaves");
        };
        assert!(
            chain_allocs.len() >= 2,
            "Solo guard should keep siblings concurrent when Solo saves < 10s / < 5%: {chain_allocs:?}"
        );
        assert_eq!(chain_allocs.iter().map(|a| a.cores).sum::<u16>(), 30);
    }

    #[test]
    fn bimodal_profiled_builds_are_not_crippled_by_efficiency_cap() {
        let ctx = workstation_30_ctx(0, 30, 8, 100);

        // Profiled glibc (s=15.6, w=72.4, w/s=4.64 -> old eff35 cap was 11c!) + 1.7s 1c helper
        // -> runs concurrently at [29, 1] instead of crippling glibc to 11c.
        let d_glibc = drv("glibc");
        let d_tiny = drv("tiny-helper");
        let glibc_prof = timing_profile("glibc", 15.6, 72.4);
        let tiny_prof = timing_profile("tiny-helper", 1.7, 0.0);
        let mut tiny = profiled_cand(&d_tiny, BuildKind::SingleCore, &tiny_prof, 0.0, 0, 0.0);
        tiny.timing.max_useful_cores = Some(1);
        tiny.mode = ScheduleMode::Serial;

        let ready_glibc = vec![
            profiled_cand(
                &d_glibc,
                BuildKind::ParallelTooling,
                &glibc_prof,
                0.0,
                0,
                0.0,
            ),
            tiny,
        ];
        let BatchPlan::Launch(glibc_allocs) =
            plan_ready_batch(&ready_glibc, &ready_glibc, &[], &ctx)
        else {
            panic!("expected [29, 1] launch for glibc + 1.7s helper");
        };
        assert_eq!(
            glibc_allocs,
            vec![
                CoreAllocation {
                    drv_path: d_glibc,
                    cores: 29,
                    reason: AllocationReason::Batch,
                },
                CoreAllocation {
                    drv_path: d_tiny,
                    cores: 1,
                    reason: AllocationReason::Batch,
                },
            ]
        );

        // Profiled bimodal 15m (s=600, w=3000, w/s=5 -> old eff35 cap was 12c) + 4x60s siblings
        // -> concentrates 23c on the bimodal build ([23, 7], ~730s instead of ~850s).
        let d_bimodal = drv("bimodal-heavy");
        let sib_drvs: Vec<DrvPath> = (0..4).map(|i| drv(&format!("sib60_{i}"))).collect();
        let bimodal_prof = timing_profile("bimodal-heavy", 600.0, 3000.0);
        let sib_prof = timing_profile("sib60", 12.0, 336.0);
        let mut ready_bimodal = vec![profiled_cand(
            &d_bimodal,
            BuildKind::BigParallel,
            &bimodal_prof,
            0.0,
            0,
            0.0,
        )];
        for d in &sib_drvs {
            ready_bimodal.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &sib_prof,
                0.0,
                0,
                0.0,
            ));
        }
        let BatchPlan::Launch(bimodal_allocs) =
            plan_ready_batch(&ready_bimodal, &ready_bimodal, &[], &ctx)
        else {
            panic!("expected [23, 7] launch for bimodal 15m + 4x60s");
        };
        assert_eq!(bimodal_allocs.len(), 2);
        assert_eq!(bimodal_allocs[0].drv_path, d_bimodal);
        assert_eq!(bimodal_allocs[0].cores, 23);
        assert_eq!(bimodal_allocs[1].cores, 7);

        // Profiled xgcc (w/s=7.0, blocking 8 stage2 builds) + shorter binutils -> gives xgcc
        // >= 20c (previously capped at 15c by eff35).
        let d_xgcc = drv("xgcc");
        let d_binutils = drv("binutils");
        let xgcc_prof = timing_profile("xgcc", 45.0, 315.0);
        let binutils_prof = timing_profile("binutils", 20.0, 120.0);
        let ready_stage1 = vec![
            profiled_cand(
                &d_xgcc,
                BuildKind::ParallelTooling,
                &xgcc_prof,
                90.0,
                8,
                1600.0,
            ),
            profiled_cand(
                &d_binutils,
                BuildKind::ParallelTooling,
                &binutils_prof,
                20.0,
                1,
                120.0,
            ),
        ];
        let BatchPlan::Launch(stage1_allocs) =
            plan_ready_batch(&ready_stage1, &ready_stage1, &[], &ctx)
        else {
            panic!("expected 2-way launch for profiled xgcc + binutils");
        };
        assert_eq!(stage1_allocs.len(), 2);
        assert_eq!(stage1_allocs[0].drv_path, d_xgcc);
        assert!(
            stage1_allocs[0].cores >= 20,
            "expected profiled xgcc >= 20c (uncapped past 15c), got {stage1_allocs:?}"
        );
        assert_eq!(stage1_allocs[0].cores + stage1_allocs[1].cores, 30);
    }

    #[test]
    fn cold_start_choke_point_floor_protects_prerequisites_and_respects_ram_and_profiles() {
        let ctx = workstation_30_ctx(0, 30, 8, 100);

        // Cold ParallelTooling prereq blocking 20 Standard builds + 5 ParallelTooling leaves
        // -> choke floor raises prereq to 15c, yielding [16, 7, 7] instead of [6, 6, 6, 6, 6].
        let d_prereq = drv("core-prereq");
        let leaf_drvs: Vec<DrvPath> = (0..5).map(|i| drv(&format!("pt-leaf-{i}"))).collect();
        let mut prereq = cand_with_kind(&d_prereq, BuildKind::ParallelTooling, 70.0, 35.4);
        prereq.downstream_compute_count = 20;
        prereq.downstream_compute_work_sec = 20.0 * 112.5;
        let bounds = resolve_core_bounds(&prereq, 30, 32, 128 * GIB, true);
        assert_eq!(min_parallel_cores(&prereq, bounds, 30, 100 * GIB), 15);

        // Fewer than 4 descendants does NOT trigger the cold-start choke floor.
        let mut small_chain = prereq.clone();
        small_chain.downstream_compute_count = 3;
        assert_eq!(min_parallel_cores(&small_chain, bounds, 30, 100 * GIB), 6);

        // Tight host RAM caps the choke floor cleanly so it never deadlocks.
        assert!(min_parallel_cores(&prereq, bounds, 30, 5 * GIB) <= 8);

        let mut ready_pt = vec![prereq];
        for d in &leaf_drvs {
            ready_pt.push(cand_with_kind(d, BuildKind::ParallelTooling, 35.5, 0.0));
        }
        let pending_drvs: Vec<DrvPath> = (0..20).map(|i| drv(&format!("pt-pend-{i}"))).collect();
        let mut unstarted_pt = ready_pt.clone();
        for d in &pending_drvs {
            unstarted_pt.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
        }
        let BatchPlan::Launch(pt_allocs) = plan_ready_batch(&ready_pt, &unstarted_pt, &[], &ctx)
        else {
            panic!("expected 3-way launch for cold ParallelTooling choke point + 5 leaves");
        };
        let pt_cores: Vec<u16> = pt_allocs.iter().map(|a| a.cores).collect();
        assert_eq!(pt_allocs[0].drv_path, d_prereq);
        assert!(
            pt_allocs[0].cores >= 15 && pt_cores.len() == 3 && pt_cores.iter().sum::<u16>() == 30,
            "expected choke point >= 15c in 3-way split on B=30 (not [6,6,6,6,6]), got {pt_cores:?}"
        );
        assert_eq!(pt_cores, vec![15, 8, 7]);

        // With heavier downstream work (20 x 210s), greedy tilts another core onto prereq: [16, 7, 7].
        ready_pt[0].downstream_compute_work_sec = 20.0 * 210.0;
        let BatchPlan::Launch(pt_heavy_allocs) =
            plan_ready_batch(&ready_pt, &unstarted_pt, &[], &ctx)
        else {
            panic!("expected [16, 7, 7] launch");
        };
        let pt_heavy_cores: Vec<u16> = pt_heavy_allocs.iter().map(|a| a.cores).collect();
        assert_eq!(pt_heavy_cores, vec![16, 7, 7]);

        // Cold gcc (BigParallel blocking 30 builds) + 1 BigParallel + 1 ParallelTooling -> [16, 8, 6].
        let d_gcc = drv("gcc-16");
        let d_h1 = drv("heavy-a");
        let d_h2 = drv("heavy-b");
        let mut gcc = cand_with_kind(&d_gcc, BuildKind::BigParallel, 600.0, 400.0);
        gcc.downstream_compute_count = 30;
        gcc.downstream_compute_work_sec = 30.0 * 600.0;
        let ready_gcc = vec![
            gcc,
            cand_with_kind(&d_h1, BuildKind::BigParallel, 197.0, 0.0),
            cand_with_kind(&d_h2, BuildKind::ParallelTooling, 35.5, 0.0),
        ];
        let gcc_pend_drvs: Vec<DrvPath> = (0..30).map(|i| drv(&format!("gcc-pend-{i}"))).collect();
        let mut unstarted_gcc = ready_gcc.clone();
        let pend_600 = timing_profile("gcc-pend", 60.0, 540.0);
        for d in &gcc_pend_drvs {
            unstarted_gcc.push(profiled_cand(
                d,
                BuildKind::Standard,
                &pend_600,
                0.0,
                0,
                0.0,
            ));
        }
        let BatchPlan::Launch(gcc_allocs) = plan_ready_batch(&ready_gcc, &unstarted_gcc, &[], &ctx)
        else {
            panic!("expected [16, 8, 6] for cold gcc choke point + 2 heavy");
        };
        let gcc_cores: Vec<u16> = gcc_allocs.iter().map(|a| a.cores).collect();
        assert_eq!(gcc_cores, vec![16, 8, 6]);

        // Cold xgcc (blocking 8 stage2 builds) + cold binutils -> xgcc gets strictly more cores.
        let d_xgcc = drv("cold-xgcc");
        let d_bin = drv("cold-binutils");
        let mut cold_xgcc = cand_with_kind(&d_xgcc, BuildKind::ParallelTooling, 120.0, 85.0);
        cold_xgcc.downstream_compute_count = 8;
        cold_xgcc.downstream_compute_work_sec = 8.0 * 300.0;
        let ready_cold_pair = vec![
            cold_xgcc,
            cand_with_kind(&d_bin, BuildKind::ParallelTooling, 35.5, 0.0),
        ];
        let BatchPlan::Launch(cold_pair) =
            plan_ready_batch(&ready_cold_pair, &ready_cold_pair, &[], &ctx)
        else {
            panic!("expected 2-way launch for cold xgcc + binutils");
        };
        assert_eq!(cold_pair.len(), 2);
        assert!(cold_pair[0].cores >= 17 && cold_pair[1].cores <= 13);
        assert_eq!(cold_pair[0].cores + cold_pair[1].cores, 30);
    }

    #[test]
    fn tail_idle_accounting_concentrates_blocked_prerequisites_while_preserving_balanced_heavy_waves()
     {
        let ctx = workstation_30_ctx(0, 30, 8, 100);

        // Scenario A: Profiled 15m build blocking 50 pending builds + 4x60s siblings -> Solo [32].
        let d_blocker = drv("prereq-15m");
        let sib_drvs: Vec<DrvPath> = (0..4).map(|i| drv(&format!("s60_{i}"))).collect();
        let pend_drvs: Vec<DrvPath> = (0..50).map(|i| drv(&format!("pend_{i}"))).collect();
        let blocker_prof = timing_profile("prereq-15m", 60.0, 26_880.0); // wall(32) = 900s
        let sib_prof = timing_profile("s60", 12.0, 336.0); // wall(7) = 60s
        let pend_prof = timing_profile("pend", 60.0, 540.0); // wall(1) = 600s

        let mut ready_a = vec![profiled_cand(
            &d_blocker,
            BuildKind::BigParallel,
            &blocker_prof,
            150.0,
            50,
            50.0 * 600.0,
        )];
        for d in &sib_drvs {
            ready_a.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &sib_prof,
                0.0,
                0,
                0.0,
            ));
        }
        let mut unstarted_a = ready_a.clone();
        for d in &pend_drvs {
            unstarted_a.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &pend_prof,
                0.0,
                0,
                0.0,
            ));
        }
        assert_eq!(
            plan_ready_batch(&ready_a, &unstarted_a, &[], &ctx),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_blocker,
                cores: 32,
                reason: AllocationReason::Solo,
            }])
        );

        // Scenario B: Profiled 3m prereq blocking 20 builds + 3x60s siblings -> [23, 7].
        let d_p3 = drv("prereq-3m");
        let p3_prof = timing_profile("prereq-3m", 30.0, 2_760.0); // wall(23)=150s, wall(7)=424s
        let pend20_drvs: Vec<DrvPath> = (0..20).map(|i| drv(&format!("p20_{i}"))).collect();
        let mut ready_b = vec![profiled_cand(
            &d_p3,
            BuildKind::BigParallel,
            &p3_prof,
            60.0,
            20,
            20.0 * 348.0,
        )];
        for d in &sib_drvs[..3] {
            ready_b.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &sib_prof,
                0.0,
                0,
                0.0,
            ));
        }
        let mut unstarted_b = ready_b.clone();
        for d in &pend20_drvs {
            unstarted_b.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &sib_prof,
                0.0,
                0,
                0.0,
            ));
        }
        let BatchPlan::Launch(b_allocs) = plan_ready_batch(&ready_b, &unstarted_b, &[], &ctx)
        else {
            panic!("expected concentrated launch for 3m prereq + 3x60s");
        };
        assert_eq!(b_allocs[0].drv_path, d_p3);
        assert!(
            b_allocs[0].cores >= 23,
            "expected 3m prereq blocking 20 builds to get >= 23c (not 7c), got {b_allocs:?}"
        );

        // Scenario C: Balanced 2x15m heavy + 3x60s (both 94% high-parallel and w/s=5 bimodal)
        // -> [15, 15] (zero regression on balanced multi-heavy waves).
        let d_h1 = drv("heavy-15m-1");
        let d_h2 = drv("heavy-15m-2");
        for (serial, par) in [(300.0, 19_200.0), (600.0, 9_600.0), (600.0, 3_000.0)] {
            let hp = timing_profile("heavy-15m", serial, par);
            let mut ready_c = vec![
                profiled_cand(&d_h1, BuildKind::BigParallel, &hp, 0.0, 0, 0.0),
                profiled_cand(&d_h2, BuildKind::BigParallel, &hp, 0.0, 0, 0.0),
            ];
            for d in &sib_drvs[..3] {
                ready_c.push(profiled_cand(
                    d,
                    BuildKind::BigParallel,
                    &sib_prof,
                    0.0,
                    0,
                    0.0,
                ));
            }
            let BatchPlan::Launch(c_allocs) = plan_ready_batch(&ready_c, &ready_c, &[], &ctx)
            else {
                panic!("expected [15, 15] launch for balanced 2x15m wave");
            };
            assert_eq!(
                c_allocs,
                vec![
                    CoreAllocation {
                        drv_path: d_h1.clone(),
                        cores: 15,
                        reason: AllocationReason::Batch,
                    },
                    CoreAllocation {
                        drv_path: d_h2.clone(),
                        cores: 15,
                        reason: AllocationReason::Batch,
                    },
                ]
            );
        }
    }

    #[test]
    fn active_host_wait_for_cores_concentrates_builds_with_bounded_backfill_and_90s_cap() {
        // Case 1: Profiled 15m build arrives with 10c free while 2 active builds have 45s left
        // -> waits 45s for Solo 32c instead of locking into 10c for 2400s+.
        let d_15m = drv("heavy-arriving");
        let d_long_1c = drv("long-serial");
        let d_short = drv("quick-20s");
        let prof_15m = timing_profile("heavy-arriving", 120.0, 24_960.0); // wall(10)=2616s, wall(32)=900s
        let active_two = vec![
            active_compute_build("act1", 10, 100.0, 60.0), // 40s left
            active_compute_build("act2", 10, 100.0, 55.0), // 45s left
        ];
        let ctx_10free = workstation_30_ctx(2, 10, 6, 80);

        // Long 1c sibling (60s > 1.05 * 45s) must NOT backfill and block Solo!
        let long_1c_prof = timing_profile("long-serial", 60.0, 0.0);
        let mut long_1c = profiled_cand(
            &d_long_1c,
            BuildKind::SingleCore,
            &long_1c_prof,
            0.0,
            0,
            0.0,
        );
        long_1c.timing.max_useful_cores = Some(1);
        long_1c.mode = ScheduleMode::Serial;

        let ready_wait = vec![
            profiled_cand(&d_15m, BuildKind::BigParallel, &prof_15m, 0.0, 0, 0.0),
            long_1c,
        ];
        match plan_ready_batch(&ready_wait, &ready_wait, &active_two, &ctx_10free) {
            BatchPlan::WaitForCores {
                waiting_for,
                needed_cores,
                available_cores,
                estimated_wait_sec,
            } => {
                assert_eq!(waiting_for, d_15m);
                assert_eq!(needed_cores, 32);
                assert_eq!(available_cores, 10);
                assert!((estimated_wait_sec - 45.0).abs() < 1e-6);
            }
            other => panic!("expected WaitForCores for Solo 32c, got {other:?}"),
        }

        // Short 20s sibling (20s <= 1.05 * 45s) DOES backfill cleanly while waiting.
        let short_prof = timing_profile("quick-20s", 20.0, 0.0);
        let mut short_sib =
            profiled_cand(&d_short, BuildKind::SingleCore, &short_prof, 0.0, 0, 0.0);
        short_sib.timing.max_useful_cores = Some(1);
        short_sib.mode = ScheduleMode::Serial;
        let ready_bf = vec![
            profiled_cand(&d_15m, BuildKind::BigParallel, &prof_15m, 0.0, 0, 0.0),
            short_sib,
        ];
        assert_eq!(
            plan_ready_batch(&ready_bf, &ready_bf, &active_two, &ctx_10free),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_short,
                cores: 1,
                reason: AllocationReason::Backfill,
            }])
        );

        // Case 2: Active builds with > 90s remaining exceed MAX_CORE_WAIT_SEC -> launches now.
        let active_slow = vec![
            active_compute_build("slow1", 10, 300.0, 50.0), // 250s left
            active_compute_build("slow2", 10, 300.0, 50.0), // 250s left
        ];
        let ready_solo = vec![profiled_cand(
            &d_15m,
            BuildKind::BigParallel,
            &prof_15m,
            0.0,
            0,
            0.0,
        )];
        match plan_ready_batch(&ready_solo, &ready_solo, &active_slow, &ctx_10free) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs.len(), 1);
                assert_eq!(allocs[0].drv_path, d_15m);
                assert_eq!(allocs[0].cores, 10);
            }
            other => panic!("expected immediate Launch when active rem > 90s, got {other:?}"),
        }

        // Case 3: bison arriving ~0.97s before libmpc(20c) finishes -> WaitForCores -> Solo 32c.
        let d_bison = drv("bison");
        let bison_prof = timing_profile("bison", 66.3, 421.3); // w/s=6.35; wall(10)=108.4s, wall(32)=79.5s
        let libmpc = vec![active_compute_build("libmpc", 20, 4.0, 3.03)]; // rem = max(0.97, 0.25*4) = 1.0s
        let ctx_bison = workstation_30_ctx(1, 10, 7, 80);
        let ready_bison = vec![profiled_cand(
            &d_bison,
            BuildKind::ParallelTooling,
            &bison_prof,
            0.0,
            0,
            0.0,
        )];
        match plan_ready_batch(&ready_bison, &ready_bison, &libmpc, &ctx_bison) {
            BatchPlan::WaitForCores {
                waiting_for,
                needed_cores,
                available_cores,
                estimated_wait_sec,
            } => {
                assert_eq!(waiting_for, d_bison);
                assert_eq!(needed_cores, 32);
                assert_eq!(available_cores, 10);
                assert!((estimated_wait_sec - 1.0).abs() < 1e-6);
            }
            other => panic!("expected WaitForCores for bison before libmpc ends, got {other:?}"),
        }
        // Once libmpc completes, bison immediately gets Solo 32c.
        let ctx_idle = workstation_30_ctx(0, 30, 8, 100);
        assert_eq!(
            plan_ready_batch(&ready_bison, &ready_bison, &[], &ctx_idle),
            BatchPlan::Launch(vec![CoreAllocation {
                drv_path: d_bison,
                cores: 32,
                reason: AllocationReason::Solo,
            }])
        );
    }

    #[test]
    fn active_host_wait_for_cores_accounts_for_ready_siblings_avoiding_phantom_waits() {
        // (a) [heavy_A(15m), heavy_B(15m)] with 15c free & active(15c, rem=85s):
        //     post-wait batch splits [15c, 15c] (same 15c heavy_A already has) -> launches now!
        let da = drv("heavy-a");
        let db = drv("heavy-b");
        let pa = timing_profile("heavy-a", 60.0, 12_600.0); // 900s @ 15c
        let pb = timing_profile("heavy-b", 60.0, 12_600.0);
        let ready_pair = vec![
            profiled_cand(&da, BuildKind::BigParallel, &pa, 0.0, 0, 0.0),
            profiled_cand(&db, BuildKind::BigParallel, &pb, 0.0, 0, 0.0),
        ];

        let act_15c_85s = vec![active_compute_build("act1", 15, 200.0, 115.0)]; // rem=85s
        let ctx_15free = workstation_30_ctx(1, 15, 7, 80);
        match plan_ready_batch(&ready_pair, &ready_pair, &act_15c_85s, &ctx_15free) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs[0].drv_path, da);
                assert_eq!(allocs[0].cores, 15);
            }
            other => panic!("expected immediate launch (no phantom wait for 15c), got {other:?}"),
        }

        // With 14c free & active(16c, rem=80s): post-wait only gives 15c (60s saving < 80s wait)
        // -> launches immediately instead of waiting 80s for 1 extra core.
        let act_16c_80s = vec![active_compute_build("act1", 16, 200.0, 120.0)]; // rem=80s
        let ctx_14free = workstation_30_ctx(1, 14, 7, 80);
        match plan_ready_batch(&ready_pair, &ready_pair, &act_16c_80s, &ctx_14free) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs[0].drv_path, da);
                assert_eq!(allocs[0].cores, 14);
            }
            other => {
                panic!("expected immediate launch when +1c cannot beat 80s wait, got {other:?}")
            }
        }

        // (b) 4 cold BigParallel behind active(20c, rem=5s) with 10c free:
        //     post-wait batch splits [8c, 8c, 7c, 7c] (8c < 10c now) -> launches immediately!
        let cold_drvs: Vec<DrvPath> = (1..=4).map(|i| drv(&format!("cold-bp-{i}"))).collect();
        let cold_ready: Vec<SizerCandidate<'_>> = cold_drvs
            .iter()
            .map(|d| cand_with_kind(d, BuildKind::BigParallel, 180.0, 0.0))
            .collect();
        let act_20c_5s = vec![active_compute_build("act1", 20, 20.0, 15.0)]; // rem=5s
        let ctx_10free = workstation_30_ctx(1, 10, 7, 80);
        match plan_ready_batch(&cold_ready, &cold_ready, &act_20c_5s, &ctx_10free) {
            BatchPlan::Launch(allocs) => {
                assert_eq!(allocs.len(), 1);
                assert_eq!(allocs[0].drv_path, cold_drvs[0]);
                assert_eq!(allocs[0].cores, 10);
            }
            other => panic!("expected immediate launch for 4 cold BigParallel, got {other:?}"),
        }

        // (c1) [heavy_A(15m), heavy_B(15m)] with 10c free & active(20c, rem=30s):
        //      post-wait batch gives [15c, 15c] (`1.5*30 + 900 = 945 <= 0.90*1320`) -> waits cleanly!
        let act_20c_30s = vec![active_compute_build("act1", 20, 100.0, 70.0)]; // rem=30s
        match plan_ready_batch(&ready_pair, &ready_pair, &act_20c_30s, &ctx_10free) {
            BatchPlan::WaitForCores {
                waiting_for,
                needed_cores,
                available_cores,
                estimated_wait_sec,
            } => {
                assert_eq!(waiting_for, da);
                assert_eq!(needed_cores, 15);
                assert_eq!(available_cores, 10);
                assert!((estimated_wait_sec - 30.0).abs() < 1e-6);
            }
            other => panic!("expected WaitForCores for [15c, 15c] concentration, got {other:?}"),
        }

        // (c2) [giant_15m, tiny_1c(60s)] with 10c free & active(20c, rem=30s):
        //      post-wait selects Solo 32c (not blocked by 60s tiny_1c) -> waits cleanly for 32c!
        let d_giant = drv("giant-15m");
        let d_tiny = drv("tiny-60s");
        let p_giant = timing_profile("giant-15m", 60.0, 26_880.0); // 900s @ 32c, 2748s @ 10c
        let p_tiny = timing_profile("tiny-60s", 60.0, 0.0);
        let mut tiny_cand = profiled_cand(&d_tiny, BuildKind::SingleCore, &p_tiny, 0.0, 0, 0.0);
        tiny_cand.timing.max_useful_cores = Some(1);
        tiny_cand.mode = ScheduleMode::Serial;
        let ready_giant_tiny = vec![
            profiled_cand(&d_giant, BuildKind::BigParallel, &p_giant, 0.0, 0, 0.0),
            tiny_cand,
        ];
        match plan_ready_batch(
            &ready_giant_tiny,
            &ready_giant_tiny,
            &act_20c_30s,
            &ctx_10free,
        ) {
            BatchPlan::WaitForCores {
                waiting_for,
                needed_cores,
                available_cores,
                estimated_wait_sec,
            } => {
                assert_eq!(waiting_for, d_giant);
                assert_eq!(needed_cores, 32);
                assert_eq!(available_cores, 10);
                assert!((estimated_wait_sec - 30.0).abs() < 1e-6);
            }
            other => panic!("expected WaitForCores for Solo 32c with tiny sibling, got {other:?}"),
        }
    }
}
