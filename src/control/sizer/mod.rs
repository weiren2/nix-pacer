mod batch;
#[cfg(test)]
mod tests;

pub use batch::plan_ready_batch;

use crate::profiler::aggregator::predict_admit_mem_bytes;
use crate::types::{
    BuildKind, BuildTiming, DrvPath, ModeSource, PkgProfile, ScheduleMode, safe_retry_cap,
};

const OOM_CAP_CLEAN_STREAK_RELAX: u32 = 3;
const OOM_CAP_RATE_RELAX_THRESHOLD: f64 = 0.15;
const MIN_PARALLEL_WORK_SEC: f64 = 12.0;
const MIN_PARALLEL_RATIO: f64 = 2.2;
const MIN_EFFICIENCY_FOR_FLOOR: f64 = 0.60;
const CHOKE_POINT_MIN_DESCENDANTS: usize = 4;
const CHOKE_POINT_DOWNSTREAM_WALL_RATIO: f64 = 2.0;
const EMPIRICAL_SERIAL_REPROBE_CORES: u16 = 4;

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

/// Inputs for resolving the nominal core count used to estimate wall time before batch allocation.
#[derive(Debug, Clone, Copy)]
pub struct NominalCoresInput<'a> {
    pub mode: ScheduleMode,
    pub is_lightweight: bool,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub timing: &'a BuildTiming,
    pub green_budget: u16,
    pub solo_budget: u16,
    pub host_threads: u16,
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

/// Host-scaled minimum core floor for a parallelizable build (`1` when `pool_cores < 4`,
/// otherwise `clamp(pool_cores / 4, 2, 10)`), preventing parallel builds from being crushed to
/// a single core by trivial siblings.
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
pub fn nominal_cores_for_node(input: NominalCoresInput<'_>) -> u16 {
    if matches!(input.mode, ScheduleMode::Fetch | ScheduleMode::Serial) || input.is_lightweight {
        return 1;
    }
    let mut c = match input.mode {
        ScheduleMode::Exclusive => input.solo_budget.max(1),
        ScheduleMode::Flaky => pool_min_parallel_cores(input.green_budget)
            .min(safe_retry_cap(input.host_threads))
            .max(1),
        _ => pool_min_parallel_cores(input.green_budget),
    };
    if let Some(cap) = input.timing.max_useful_cores {
        c = c.min(cap.max(1));
    }
    if let Some(lo) = input.manual_min_cores {
        c = c.max(lo.max(1));
    }
    if let Some(hi) = input.manual_max_cores {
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
    // Oversubscribers ignore `NIX_BUILD_CORES`, so predicted RAM is invariant to `cores`;
    // once `min_c` fits, `max_c` uses identical RAM.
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

pub(super) fn effective_timing(cand: &SizerCandidate<'_>, bounds: CoreBounds) -> BuildTiming {
    if cand.should_reprobe && cand.mode_source != ModeSource::Manual {
        let mut t = cand.timing;
        t.max_useful_cores = Some(bounds.max_cores);
        // Inject a synthetic 50/50 serial/parallel split when reprobing an empirical `Serial`
        // build; without non-zero `parallel_work_sec`, the marginal-gain loop would return 0.0
        // and never allocate more than 1 core.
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

pub(super) fn clean_nonneg_sec(val: f64) -> f64 {
    if val.is_finite() && val > 0.0 {
        val
    } else {
        0.0
    }
}
