use crate::config::policy::BudgetsConfig;
use crate::profiler::aggregator::predict_admit_mem_bytes;
use crate::types::{ColdPrior, DrvPath, PkgProfile, PressureBand, ScheduleMode, safe_retry_cap};

#[derive(Clone, Debug)]
pub struct SizerCandidate<'a> {
    pub drv_path: &'a DrvPath,
    pub mode: ScheduleMode,
    pub cold_prior: ColdPrior,
    pub profile: Option<&'a PkgProfile>,
    pub rule_min_cores: Option<u16>,
    pub rule_max_cores: Option<u16>,
    pub retry_cores_cap: Option<u16>,
    pub retry_mem_multiplier: f64,
    pub critical_path_sec: f64,
}

pub(crate) fn effective_admit_mem_bytes(cand: &SizerCandidate<'_>, cores: u16) -> u64 {
    let base = predict_admit_mem_bytes(cand.profile, cand.cold_prior, cores);
    let mult = if cand.retry_mem_multiplier.is_finite() && cand.retry_mem_multiplier > 1.0 {
        cand.retry_mem_multiplier
    } else {
        1.0
    };
    ((base as f64) * mult).round() as u64
}

#[derive(Clone, Debug)]
pub struct SizerContext {
    pub host_threads: u16,
    pub host_mem_total_bytes: u64,
    pub pressure_band: PressureBand,
    pub budgets: BudgetsConfig,
    pub max_jobs: u16,
    pub active_compute: usize,
    pub ready_compute: usize,
    pub cores_used: u16,
    pub admit_budget_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SizerAllocation {
    pub drv_path: DrvPath,
    pub floor_cores: u16,
    pub target_cores: u16,
    pub ceiling_cores: u16,
    pub is_strict_solo: bool,
}

/// Strict Solo Bottleneck predicate: when zero compute builds are active and only one compute
/// derivation is ready (or the candidate is `Exclusive`), no sibling can launch until it completes.
pub const fn is_strict_solo_bottleneck(
    mode: ScheduleMode,
    active_compute: usize,
    ready_compute: usize,
) -> bool {
    match mode {
        ScheduleMode::Fetch | ScheduleMode::Serial | ScheduleMode::Flaky => false,
        ScheduleMode::Exclusive => true,
        ScheduleMode::Parallel => active_compute == 0 && ready_compute == 1,
    }
}

const OOM_CAP_CLEAN_STREAK_RELAX: u32 = 3;
const OOM_CAP_RATE_RELAX_THRESHOLD: f64 = 0.15;

/// Right-censored empirical parallelism cap: only caps at `ceil(1.5 * build_parallelism_p50)`
/// when `sample_count >= 3 && max_tested_cores >= 4 && build_parallelism_p50 < 0.70 * max_tested`,
/// so a linearly scaling package previously run at 4 cores is never trapped at 6 cores.
pub fn empirical_parallelism_cap(profile: &PkgProfile) -> Option<u16> {
    if profile.sample_count < 3 {
        return None;
    }
    let max_tested = profile.max_tested_cores?;
    if max_tested < 4 {
        return None;
    }
    let parallelism_p50 = profile.build_parallelism_p50?;
    if !parallelism_p50.is_finite() || parallelism_p50 <= 0.0 {
        return None;
    }
    if parallelism_p50 < 0.70 * f64::from(max_tested) {
        Some(
            (1.5 * parallelism_p50)
                .ceil()
                .clamp(1.0, f64::from(u16::MAX)) as u16,
        )
    } else {
        None
    }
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

/// Resolves `(min_cores, max_cores)` for a single candidate under `pool_budget`.
/// `Fetch` and `Serial` always return `(1, 1)` (with `Fetch` consuming 0 compute footprint).
pub fn resolve_core_bounds(
    cand: &SizerCandidate<'_>,
    pool_budget: u16,
    host_threads: u16,
    host_mem_total_bytes: u64,
) -> (u16, u16) {
    if cand.mode.is_single_core() {
        return (1, 1);
    }

    let pool = pool_budget.max(1);
    let mut max_cores = match cand.rule_max_cores {
        Some(hi) => hi.max(1).min(pool),
        None if cand.mode == ScheduleMode::Flaky => safe_retry_cap(host_threads).min(pool).max(1),
        None => pool,
    };

    if let Some(lo) = cand.rule_min_cores
        && cand.rule_max_cores.is_none()
    {
        max_cores = max_cores.max(lo.min(pool));
    }

    if matches!(cand.mode, ScheduleMode::Parallel | ScheduleMode::Exclusive)
        && let Some(prof) = cand.profile
        && let Some(parallelism_cap) = empirical_parallelism_cap(prof)
    {
        let floor_guard = cand.rule_min_cores.unwrap_or(1);
        max_cores = max_cores.min(parallelism_cap.max(floor_guard));
    }

    if let Some(prof) = cand.profile
        && let Some(oom_cap) = effective_oom_cores_cap(prof, host_mem_total_bytes)
    {
        max_cores = max_cores.min(oom_cap);
    }

    if let Some(retry_cap) = cand.retry_cores_cap {
        max_cores = max_cores.min(retry_cap.max(1));
    }

    max_cores = max_cores.clamp(1, pool);
    let min_cores = cand.rule_min_cores.unwrap_or(1).clamp(1, max_cores);
    (min_cores, max_cores)
}

/// Exact bilateral critical-path-weighted water-filling allocator: finds the unique water level
/// `lambda` such that `sum_i clamp(lambda * w_i, floors[i], ceilings[i]) == cores_avail` (with
/// `w_i = clamp(sqrt(cp_i / mean_cp), 0.75, 2.0)`), guaranteeing every job respects
/// `[floors[i], ceilings[i]]` while iteratively redistributing any floor/ceiling surplus.
pub fn water_fill(
    floors: &[u16],
    ceilings: &[u16],
    critical_path_secs: &[f64],
    cores_avail: u16,
) -> Vec<u16> {
    let count = floors
        .len()
        .min(ceilings.len())
        .min(critical_path_secs.len());
    if count == 0 {
        return Vec::new();
    }

    let mut floor_bounds: Vec<u16> = Vec::with_capacity(count);
    let mut ceiling_bounds: Vec<u16> = Vec::with_capacity(count);
    let mut sum_floors: u32 = 0;
    let mut sum_ceilings: u32 = 0;

    for i in 0..count {
        let hi = ceilings[i].max(1);
        let lo = floors[i].clamp(1, hi);
        floor_bounds.push(lo);
        ceiling_bounds.push(hi);
        sum_floors += u32::from(lo);
        sum_ceilings += u32::from(hi);
    }

    let avail = u32::from(cores_avail);
    if avail <= sum_floors {
        return floor_bounds;
    }
    if avail >= sum_ceilings {
        return ceiling_bounds;
    }

    let valid_critical_paths: Vec<f64> = critical_path_secs[..count]
        .iter()
        .copied()
        .map(|v| if v.is_finite() && v > 0.0 { v } else { 1.0 })
        .collect();
    let mean_critical_path = valid_critical_paths.iter().sum::<f64>() / (count as f64);
    let weights: Vec<f64> = valid_critical_paths
        .iter()
        .map(|&cp| {
            if mean_critical_path > 0.0 {
                (cp / mean_critical_path).sqrt().clamp(0.75, 2.0)
            } else {
                1.0
            }
        })
        .collect();

    let mut alloc: Vec<u16> = vec![0; count];
    let mut fixed: Vec<bool> = vec![false; count];
    let mut fixed_sum: u32 = 0;

    loop {
        let free: Vec<usize> = (0..count).filter(|&i| !fixed[i]).collect();
        if free.is_empty() {
            break;
        }
        let rem = avail.saturating_sub(fixed_sum) as f64;
        let total_w: f64 = free.iter().map(|&i| weights[i]).sum();
        if total_w <= 0.0 {
            for &i in &free {
                alloc[i] = floor_bounds[i];
            }
            break;
        }

        let lambda = rem / total_w;
        let mut clamped_sum = 0.0;
        let mut hit_floor = Vec::new();
        let mut hit_ceiling = Vec::new();

        for &i in &free {
            let raw = lambda * weights[i];
            let lo = f64::from(floor_bounds[i]);
            let hi = f64::from(ceiling_bounds[i]);
            if raw <= lo {
                clamped_sum += lo;
                hit_floor.push(i);
            } else if raw >= hi {
                clamped_sum += hi;
                hit_ceiling.push(i);
            } else {
                clamped_sum += raw;
            }
        }

        // Because `sum clamp(lambda * w_i, lo_i, hi_i)` is monotone in `lambda`, only pin the
        // provably binding side so simultaneous floor + ceiling bounds converge without oscillation.
        if clamped_sum > rem + 1e-9 && !hit_floor.is_empty() {
            for i in hit_floor {
                alloc[i] = floor_bounds[i];
                fixed[i] = true;
                fixed_sum += u32::from(floor_bounds[i]);
            }
            continue;
        }
        if clamped_sum + 1e-9 < rem && !hit_ceiling.is_empty() {
            for i in hit_ceiling {
                alloc[i] = ceiling_bounds[i];
                fixed[i] = true;
                fixed_sum += u32::from(ceiling_bounds[i]);
            }
            continue;
        }

        // Exact water level found: round interior allocations via largest-remainder so total
        // allocated cores match `cores_avail` exactly.
        let mut interior: Vec<(usize, f64, f64)> = Vec::with_capacity(free.len());
        let mut assigned_sum = fixed_sum;
        for &i in &free {
            let exact = (lambda * weights[i])
                .clamp(f64::from(floor_bounds[i]), f64::from(ceiling_bounds[i]));
            let base = (exact.floor() as u16).clamp(floor_bounds[i], ceiling_bounds[i]);
            alloc[i] = base;
            assigned_sum += u32::from(base);
            interior.push((i, exact - f64::from(base), weights[i]));
        }

        let mut leftover = avail.saturating_sub(assigned_sum);
        interior.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| b.2.total_cmp(&a.2))
                .then_with(|| a.0.cmp(&b.0))
        });
        for (i, _, _) in interior {
            if leftover == 0 {
                break;
            }
            if alloc[i] < ceiling_bounds[i] {
                alloc[i] += 1;
                leftover -= 1;
            }
        }
        break;
    }

    alloc
}

/// Computes target core allocations across the feasible lookahead parallel batch
/// using Strict Solo Bottleneck saturation or critical-path-weighted water-filling.
pub fn allocate_ready_queue(
    queue: &[SizerCandidate<'_>],
    ctx: &SizerContext,
) -> Vec<SizerAllocation> {
    let compute: Vec<&SizerCandidate<'_>> = queue
        .iter()
        .filter(|c| c.mode != ScheduleMode::Fetch)
        .collect();
    if compute.is_empty() {
        return Vec::new();
    }

    let first = compute[0];
    let strict_solo = is_strict_solo_bottleneck(first.mode, ctx.active_compute, ctx.ready_compute);

    if strict_solo {
        let pool = match ctx.pressure_band {
            PressureBand::Green => ctx.budgets.resolved_solo_cores(ctx.host_threads),
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
                ctx.budgets.resolved_yellow_cores(ctx.host_threads)
            }
        };
        let (floor, ceil) =
            resolve_core_bounds(first, pool, ctx.host_threads, ctx.host_mem_total_bytes);
        let cores_avail = pool.saturating_sub(ctx.cores_used);
        let target = ceil.min(cores_avail.max(floor));
        return vec![SizerAllocation {
            drv_path: first.drv_path.clone(),
            floor_cores: floor,
            target_cores: target,
            ceiling_cores: ceil,
            is_strict_solo: true,
        }];
    }

    let pool = match ctx.pressure_band {
        PressureBand::Green => ctx.budgets.resolved_green_cores(ctx.host_threads),
        PressureBand::Yellow | PressureBand::Red | PressureBand::Critical => {
            ctx.budgets.resolved_yellow_cores(ctx.host_threads)
        }
    };
    let cores_avail = pool.saturating_sub(ctx.cores_used);
    if cores_avail == 0 {
        return Vec::new();
    }

    let slots_avail = usize::from(ctx.max_jobs.max(1))
        .saturating_sub(ctx.active_compute)
        .max(1);
    let min_parallel_grain = (pool / ctx.max_jobs.max(1)).clamp(1, 4);
    let max_parallel_jobs = usize::from((cores_avail / min_parallel_grain).max(1));

    let mut batch: Vec<(&SizerCandidate<'_>, u16, u16)> =
        Vec::with_capacity(compute.len().min(slots_avail));
    let mut moldable_count: usize = 0;
    let mut cum_floor: u32 = 0;
    let mut cum_ram: u64 = 0;

    for &cand in &compute {
        if batch.len() >= slots_avail {
            break;
        }
        let (floor, ceil) =
            resolve_core_bounds(cand, pool, ctx.host_threads, ctx.host_mem_total_bytes);
        let is_moldable = ceil > 1;
        // Exempt 1-core `Serial`/trivial builds from grain throttling so they reserve their
        // single core alongside higher-priority `Parallel` peers instead of starving.
        if is_moldable && !batch.is_empty() && moldable_count >= max_parallel_jobs {
            continue;
        }
        let pred_floor = effective_admit_mem_bytes(cand, floor);

        if batch.is_empty() {
            if u32::from(floor) > u32::from(cores_avail) {
                return Vec::new();
            }
            cum_floor = u32::from(floor);
            cum_ram = pred_floor;
            if is_moldable {
                moldable_count += 1;
            }
            batch.push((cand, floor, ceil));
        } else {
            let next_floor = cum_floor + u32::from(floor);
            let next_ram = cum_ram.saturating_add(pred_floor);
            if next_floor <= u32::from(cores_avail) && next_ram <= ctx.admit_budget_bytes {
                cum_floor = next_floor;
                cum_ram = next_ram;
                if is_moldable {
                    moldable_count += 1;
                }
                batch.push((cand, floor, ceil));
            } else if is_moldable {
                break;
            }
        }
    }

    if batch.is_empty() {
        return Vec::new();
    }

    let floors: Vec<u16> = batch.iter().map(|&(_, f, _)| f).collect();
    let mut memory_capped_ceilings: Vec<u16> = batch.iter().map(|&(_, _, c)| c).collect();
    if batch.len() > 1 && ctx.admit_budget_bytes > 0 {
        // Bound each job's water-filling ceiling by its individual RAM fit so cores that one
        // memory-heavy job cannot use automatically flow to ready siblings.
        for (idx, &(cand, floor, ceil)) in batch.iter().enumerate() {
            if let Some(ram_max) = max_ram_fitting_cores(cand, floor, ceil, ctx.admit_budget_bytes)
            {
                memory_capped_ceilings[idx] = ram_max;
            }
        }
    }
    let critical_path_secs: Vec<f64> = batch.iter().map(|&(c, _, _)| c.critical_path_sec).collect();
    let targets = water_fill(
        &floors,
        &memory_capped_ceilings,
        &critical_path_secs,
        cores_avail,
    );

    batch
        .into_iter()
        .zip(targets)
        .map(|((cand, floor, ceil), target)| SizerAllocation {
            drv_path: cand.drv_path.clone(),
            floor_cores: floor,
            target_cores: target.clamp(floor, ceil),
            ceiling_cores: ceil,
            is_strict_solo: false,
        })
        .collect()
}

pub(crate) fn max_ram_fitting_cores(
    cand: &SizerCandidate<'_>,
    min_cores: u16,
    max_cores: u16,
    budget: u64,
) -> Option<u16> {
    if min_cores > max_cores || effective_admit_mem_bytes(cand, min_cores) > budget {
        return None;
    }
    if cand.profile.is_some_and(|p| p.is_oversubscriber) {
        return Some(max_cores);
    }

    let mut lo = min_cores;
    let mut hi = max_cores;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if effective_admit_mem_bytes(cand, mid) <= budget {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Some(lo)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Accelerator, GIB, PkgKey};

    fn drv(name: &str) -> DrvPath {
        DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv"))
    }

    fn parallel_cand<'a>(path: &'a DrvPath, critical_path_sec: f64) -> SizerCandidate<'a> {
        SizerCandidate {
            drv_path: path,
            mode: ScheduleMode::Parallel,
            cold_prior: ColdPrior::Standard,
            profile: None,
            rule_min_cores: None,
            rule_max_cores: None,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec,
        }
    }

    fn workstation_ctx(
        active_compute: usize,
        ready_compute: usize,
        cores_used: u16,
    ) -> SizerContext {
        SizerContext {
            host_threads: 32,
            host_mem_total_bytes: 256 * GIB,
            pressure_band: PressureBand::Green,
            budgets: BudgetsConfig::default(),
            max_jobs: 8,
            active_compute,
            ready_compute,
            cores_used,
            admit_budget_bytes: 200 * GIB,
        }
    }

    fn base_profile(
        sample_count: u32,
        max_tested: Option<u16>,
        par_p50: Option<f64>,
    ) -> PkgProfile {
        PkgProfile {
            pkg_key: PkgKey::from("pkg"),
            sample_count,
            ewma_wall_sec: 120.0,
            peak_commit_bytes: Some(2 * GIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: max_tested,
            is_calibrated: false,
            build_parallelism_p50: par_p50,
            core_efficiency: Some(0.8),
            max_tested_cores: max_tested,
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: sample_count,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.80,
            builds_since_mode_change: 4,
            last_mode_change_at: None,
            updated_at: 0,
        }
    }

    #[test]
    fn strict_solo_bottleneck_saturates_100_percent_solo_cores() {
        let solo_drv = drv("final-straggler");
        let cand = parallel_cand(&solo_drv, 300.0);
        let allocs = allocate_ready_queue(&[cand], &workstation_ctx(0, 1, 0));
        assert_eq!(allocs.len(), 1);
        assert!(allocs[0].is_strict_solo);
        assert_eq!(allocs[0].target_cores, 32);

        // Exclusive mode always gets solo budget even if other jobs are waiting in queue.
        let excl_drv = drv("firefox");
        let mut excl = parallel_cand(&excl_drv, 1800.0);
        excl.mode = ScheduleMode::Exclusive;
        let allocs = allocate_ready_queue(&[excl], &workstation_ctx(0, 5, 0));
        assert!(allocs[0].is_strict_solo);
        assert_eq!(allocs[0].target_cores, 32);

        // Serial and Flaky never trigger Strict Solo Bottleneck boost.
        assert!(!is_strict_solo_bottleneck(ScheduleMode::Serial, 0, 1));
        assert!(!is_strict_solo_bottleneck(ScheduleMode::Flaky, 0, 1));
        assert!(!is_strict_solo_bottleneck(ScheduleMode::Fetch, 0, 1));
    }

    #[test]
    fn water_filling_matches_equal_weighted_two_job_and_surplus_redistribution_traces() {
        // 8 equal ready builds on a 32T workstation (B_green = 28, J_max = 8): 4x4 + 4x3 = 28.
        let drvs: Vec<DrvPath> = (0..8).map(|i| drv(&format!("eq{i}"))).collect();
        let cands: Vec<SizerCandidate<'_>> = drvs.iter().map(|d| parallel_cand(d, 45.0)).collect();
        let allocs = allocate_ready_queue(&cands, &workstation_ctx(0, 8, 0));
        assert_eq!(allocs.len(), 8);
        let cores: Vec<u16> = allocs.iter().map(|a| a.target_cores).collect();
        assert_eq!(cores.iter().sum::<u16>(), 28);
        assert!(cores.iter().all(|&c| c == 3 || c == 4));

        // 1 LLVM (cp=600s) + 5 small (cp=45s) on 28 cores: LLVM gets ~9-10, small get 3-4, sum 28.
        let llvm_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("job{i}"))).collect();
        let mut llvm_cands: Vec<SizerCandidate<'_>> =
            llvm_drvs.iter().map(|d| parallel_cand(d, 45.0)).collect();
        llvm_cands[0].critical_path_sec = 600.0;
        let llvm_allocs = allocate_ready_queue(&llvm_cands, &workstation_ctx(0, 6, 0));
        let llvm_cores: Vec<u16> = llvm_allocs.iter().map(|a| a.target_cores).collect();
        assert_eq!(llvm_cores.iter().sum::<u16>(), 28);
        assert!(llvm_cores[0] >= 9 && llvm_cores[0] <= 10);
        assert!(llvm_cores[1..].iter().all(|&c| (3..=4).contains(&c)));

        // Queue shrinks to 2 builds with cores_avail = 18 -> 9 + 9.
        let two = water_fill(&[1, 1], &[28, 28], &[100.0, 100.0], 18);
        assert_eq!(two, vec![9, 9]);

        // Surplus redistribution when job 0 hits ceiling=4 -> job 1 receives all 16 remaining cores.
        let redistributed = water_fill(&[1, 1], &[4, 28], &[100.0, 100.0], 20);
        assert_eq!(redistributed, vec![4, 16]);

        // High minCores floor on job 0 is always reserved without starving job 1.
        let with_floor = water_fill(&[16, 1], &[28, 28], &[100.0, 100.0], 28);
        assert_eq!(with_floor, vec![16, 12]);

        // Simultaneous floor + ceiling bounds converge cleanly to the exact global optimum.
        let bilateral = water_fill(&[10, 1, 1], &[28, 2, 28], &[100.0, 100.0, 100.0], 15);
        assert_eq!(bilateral, vec![10, 2, 3]);

        // Ready Serial builds reserve 1 core alongside higher-CP Parallel peers and are exempt
        // from g_min grain throttling even when cores_avail only allows 1 moldable job.
        let par1 = drv("par1");
        let par2 = drv("par2");
        let ser1 = drv("ser1");
        let ser2 = drv("ser2");
        let ser3 = drv("ser3");
        let mut s1 = parallel_cand(&ser1, 30.0);
        s1.mode = ScheduleMode::Serial;
        let mut s2 = parallel_cand(&ser2, 30.0);
        s2.mode = ScheduleMode::Serial;
        let mut s3 = parallel_cand(&ser3, 30.0);
        s3.mode = ScheduleMode::Serial;

        let mix = vec![parallel_cand(&par1, 600.0), s1.clone(), s2.clone(), s3];
        let mix_allocs = allocate_ready_queue(&mix, &workstation_ctx(0, 4, 0));
        let mix_cores: Vec<u16> = mix_allocs.iter().map(|a| a.target_cores).collect();
        assert_eq!(mix_cores, vec![25, 1, 1, 1]);

        // With only 4 cores left (g_min=3 -> k_grain=1), par2 is throttled by g_min, while
        // Serial s1 is exempt and reserves its 1 core -> par1 gets 3, s1 gets 1.
        let tight = vec![parallel_cand(&par1, 600.0), parallel_cand(&par2, 300.0), s1];
        let tight_allocs = allocate_ready_queue(&tight, &workstation_ctx(4, 3, 24));
        assert_eq!(tight_allocs.len(), 2);
        assert_eq!(tight_allocs[0].drv_path, par1);
        assert_eq!(tight_allocs[0].target_cores, 3);
        assert_eq!(tight_allocs[1].drv_path, ser1);
        assert_eq!(tight_allocs[1].target_cores, 1);
    }

    #[test]
    fn right_censored_par_cap_only_caps_proven_non_saturated_packages() {
        // Linearly scaling package run at 4 cores (par = 3.8 >= 0.70 * 4 = 2.8) must NOT be capped.
        let saturated = base_profile(5, Some(4), Some(3.8));
        assert_eq!(empirical_parallelism_cap(&saturated), None);

        // Proven non-saturated package run at 16 cores (par = 3.0 < 11.2) caps at ceil(1.5 * 3.0) = 5.
        let non_sat = base_profile(5, Some(16), Some(3.0));
        assert_eq!(empirical_parallelism_cap(&non_sat), Some(5));

        // Works even when `rule_max_cores` carries resolved policy upper bound (`node.max_cores`),
        // while honoring explicit `rule_min_cores` as a lower guard.
        let p = drv("par-cap");
        let mut c = parallel_cand(&p, 100.0);
        c.profile = Some(&non_sat);
        c.rule_max_cores = Some(28);
        assert_eq!(resolve_core_bounds(&c, 28, 32, 128 * GIB), (1, 5));
        c.rule_min_cores = Some(8);
        assert_eq!(resolve_core_bounds(&c, 28, 32, 128 * GIB), (8, 8));

        // Insufficient samples (< 3) or too few tested cores (< 4) never cap.
        assert_eq!(
            empirical_parallelism_cap(&base_profile(2, Some(16), Some(2.0))),
            None
        );
        assert_eq!(
            empirical_parallelism_cap(&base_profile(5, Some(2), Some(1.0))),
            None
        );
    }

    #[test]
    fn flaky_serial_and_host_scaled_oom_caps_behave_accurately() {
        let p = drv("flaky");
        let mut flaky = parallel_cand(&p, 60.0);
        flaky.mode = ScheduleMode::Flaky;
        assert_eq!(resolve_core_bounds(&flaky, 28, 32, 128 * GIB), (1, 8));
        assert_eq!(resolve_core_bounds(&flaky, 7, 8, 16 * GIB), (1, 2));
        assert_eq!(resolve_core_bounds(&flaky, 4, 4, 8 * GIB), (1, 2));

        let mut serial = parallel_cand(&p, 60.0);
        serial.mode = ScheduleMode::Serial;
        assert_eq!(resolve_core_bounds(&serial, 28, 32, 128 * GIB), (1, 1));

        // Smaller host's OOM cap is ignored on a host with >= 1.5x RAM.
        let mut prof = base_profile(3, Some(16), Some(14.0));
        prof.oom_rate = 0.25;
        prof.consecutive_clean_passes = 0;
        prof.last_oom_cores = Some(16);
        prof.last_oom_host_mem_bytes = Some(16 * GIB);
        assert_eq!(effective_oom_cores_cap(&prof, 16 * GIB), Some(8));
        assert_eq!(effective_oom_cores_cap(&prof, 24 * GIB), None);
        assert_eq!(effective_oom_cores_cap(&prof, 256 * GIB), None);

        // Single transient OOM decays after >= 3 consecutive clean passes with oom_rate < 0.15.
        let mut decayed = prof.clone();
        decayed.oom_rate = 0.10;
        decayed.consecutive_clean_passes = 2;
        assert_eq!(effective_oom_cores_cap(&decayed, 16 * GIB), Some(8));
        decayed.consecutive_clean_passes = 3;
        assert_eq!(effective_oom_cores_cap(&decayed, 16 * GIB), None);

        // Chronic OOMer (oom_rate >= 0.15) keeps the cap even after 3 clean passes.
        let mut chronic = prof;
        chronic.oom_rate = 0.20;
        chronic.consecutive_clean_passes = 4;
        assert_eq!(effective_oom_cores_cap(&chronic, 16 * GIB), Some(8));
    }
}
