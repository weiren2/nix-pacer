use std::collections::{BTreeMap, BTreeSet};

use crate::types::{
    Accelerator, BuildSample, ColdPrior, DetectedFlags, PkgKey, PkgProfile, PressureBand,
    ScheduleMode, TelemetryCompleteness,
};

pub const ROLLING_WINDOW: usize = 12;
pub const EWMA_ALPHA: f64 = 0.35;
pub const MODE_CHANGE_COOLDOWN: u32 = 3;
const OOM_RIGHT_CENSOR_FACTOR: f64 = 1.25;
const MIN_CORE_RATIO_FOR_SLOPE: f64 = 1.5;

/// Confidence curve `1 - exp(-n / 2.5)` rounded to 2 decimals so `n=3` hits `0.70`,
/// matching `PolicyMatcher`'s empirical optimization gate (`n >= 3 && confidence >= 0.70`).
pub fn profile_confidence(n_mem_samples: usize) -> f64 {
    if n_mem_samples == 0 {
        return 0.0;
    }
    let raw = 1.0 - (-(n_mem_samples as f64) / 2.5).exp();
    (raw * 100.0).round() / 100.0
}

/// Predicts raw peak working-set bytes at `cores` using calibrated upper-envelope Theil-Sen
/// `(base, per_core)` when available, single-point affine fit anchored at `single_point_ref_cores`
/// when uncalibrated, inelastic `peak_commit_bytes` for oversubscribers, or `ColdPrior`.
pub fn predict_mem_bytes(profile: Option<&PkgProfile>, cold_prior: ColdPrior, cores: u16) -> u64 {
    let Some(prof) = profile else {
        return cold_prior.predict_mem_bytes(cores);
    };
    let Some(peak) = prof.peak_commit_bytes else {
        return cold_prior.predict_mem_bytes(cores);
    };
    if prof.is_oversubscriber {
        return peak;
    }

    let c = u64::from(cores.max(1));
    if prof.is_calibrated
        && let (Some(base), Some(per_core)) = (prof.base_mem_bytes, prof.mem_per_core_bytes)
    {
        return base.saturating_add(per_core.saturating_mul(c));
    }

    let c_ref = f64::from(
        prof.single_point_ref_cores
            .or(prof.max_tested_cores)
            .unwrap_or(1)
            .max(1),
    );
    let factor = (0.35 + 0.65 * (f64::from(cores.max(1)) / c_ref)).clamp(0.45, 1.50);
    (peak as f64 * factor).round() as u64
}

/// Safety-margined admission prediction used by `AdmissionController` and `sizer`.
pub fn predict_admit_mem_bytes(
    profile: Option<&PkgProfile>,
    cold_prior: ColdPrior,
    cores: u16,
) -> u64 {
    let raw = predict_mem_bytes(profile, cold_prior, cores);
    let margin = admission_margin_factor(profile);
    (raw as f64 * margin).round() as u64
}

pub fn admission_margin_factor(profile: Option<&PkgProfile>) -> f64 {
    let Some(prof) = profile else {
        return 1.0;
    };
    let mut margin: f64 = if prof.peak_commit_bytes.is_none() {
        1.0
    } else if prof.is_oversubscriber {
        1.35
    } else if prof.sample_count >= 3 {
        1.15
    } else {
        1.25
    };
    if prof.last_oom_cores.is_some() {
        margin = margin.max(1.35);
    }
    margin
}

/// Fits non-negative `(base_mem_bytes, mem_per_core_bytes)` via clamped Theil-Sen median
/// pairwise slope shifted to the P90/P95 residual upper envelope so bimodal peaks and
/// right-censored OOMs are never under-predicted.
pub fn fit_theil_sen(points: &[(u16, u64)]) -> Option<(u64, u64)> {
    fit_theil_sen_envelope(points, &[])
}

fn fit_theil_sen_envelope(points: &[(u16, u64)], oom_points: &[(u16, u64)]) -> Option<(u64, u64)> {
    if points.len() < 2 {
        return None;
    }
    let min_c = points.iter().map(|&(c, _)| c).min()?;
    let max_c = points.iter().map(|&(c, _)| c).max()?;
    if min_c == 0
        || min_c == max_c
        || (f64::from(max_c) / f64::from(min_c)) < MIN_CORE_RATIO_FOR_SLOPE
    {
        return None;
    }

    let mut slopes = Vec::new();
    for i in 0..points.len() {
        for j in (i + 1)..points.len() {
            let (c1, m1) = points[i];
            let (c2, m2) = points[j];
            if c1 != c2 {
                slopes.push((m2 as f64 - m1 as f64) / (f64::from(c2) - f64::from(c1)));
            }
        }
    }
    let slope = median_f64(&mut slopes)?.max(0.0);
    let mut residuals: Vec<f64> = points
        .iter()
        .map(|&(c, m)| m as f64 - slope * f64::from(c))
        .collect();
    let q = if points.len() < 5 { 0.90 } else { 0.95 };
    let mut base = quantile_f64(&mut residuals, q)?;
    for &(c_oom, m_oom) in oom_points {
        base = base.max(m_oom as f64 - slope * f64::from(c_oom));
    }
    Some((base.max(0.0).round() as u64, slope.round() as u64))
}

/// Aggregates up to the latest `W = 12` completed episodes for `pkg_key` into a host-independent
/// `PkgProfile` with garbage-in filtering, OOM right-censoring, upper-envelope slope fitting,
/// oversubscriber detection, and safe asymmetric `ScheduleMode` hysteresis.
pub fn aggregate_profile(
    pkg_key: &PkgKey,
    samples: &[BuildSample],
    prev: Option<&PkgProfile>,
    host_threads: u16,
    now_unix: i64,
) -> PkgProfile {
    let mut ordered: Vec<&BuildSample> = samples.iter().filter(|s| !s.preempted).collect();
    ordered.sort_by_key(|s| (s.finished_at, s.sample_id.unwrap_or(0)));
    let start = ordered.len().saturating_sub(ROLLING_WINDOW);
    let window = &ordered[start..];

    let sample_count = window.len() as u32;
    let ewma_wall_sec = compute_ewma_wall_sec(window, prev);
    let mem = aggregate_memory(window);
    let par = aggregate_parallelism(window, host_threads);
    let ep = aggregate_episodes(pkg_key, window);
    let confidence = profile_confidence(mem.n_mem);

    let mode_inputs = ModeInputs {
        pkg_key,
        sample_count,
        n_mem: mem.n_mem,
        confidence,
        ewma_wall_sec,
        build_parallelism_p50: par.build_parallelism_p50,
        max_tested_cores: par.max_tested_cores,
        is_oversubscriber: par.is_oversubscriber,
        observed_pgo: ep.observed_pgo,
        flaky_rate: ep.flaky_rate,
        confirmed_flaky_passes: ep.confirmed_flaky_passes,
        consecutive_clean_passes: ep.consecutive_clean_passes,
    };

    let (observed_mode, builds_since_mode_change, last_mode_change_at) =
        derive_mode_with_hysteresis(&mode_inputs, prev, now_unix);

    PkgProfile {
        pkg_key: pkg_key.clone(),
        sample_count,
        ewma_wall_sec,
        peak_commit_bytes: mem.peak_commit_bytes,
        p95_peak_swap_bytes: mem.p95_peak_swap_bytes,
        base_mem_bytes: mem.base_mem_bytes,
        mem_per_core_bytes: mem.mem_per_core_bytes,
        single_point_ref_cores: mem.single_point_ref_cores,
        is_calibrated: mem.is_calibrated,
        build_parallelism_p50: par.build_parallelism_p50,
        core_efficiency: par.core_efficiency,
        max_tested_cores: par.max_tested_cores,
        oversubscription_max: par.oversubscription_max,
        is_oversubscriber: par.is_oversubscriber,
        observed_mode,
        observed_pgo: ep.observed_pgo,
        accelerator: ep.accelerator,
        flaky_rate: ep.flaky_rate,
        consecutive_clean_passes: ep.consecutive_clean_passes,
        oom_rate: ep.oom_rate,
        last_oom_cores: ep.last_oom_cores,
        last_oom_host_mem_bytes: ep.last_oom_host_mem_bytes,
        confidence,
        builds_since_mode_change,
        last_mode_change_at,
        updated_at: now_unix,
    }
}

struct MemoryAggregate {
    n_mem: usize,
    peak_commit_bytes: Option<u64>,
    p95_peak_swap_bytes: Option<u64>,
    single_point_ref_cores: Option<u16>,
    is_calibrated: bool,
    base_mem_bytes: Option<u64>,
    mem_per_core_bytes: Option<u64>,
}

fn aggregate_memory(window: &[&BuildSample]) -> MemoryAggregate {
    let mut mem_values = Vec::new();
    let mut mem_points = Vec::new();
    let mut oom_points = Vec::new();
    let mut swap_values = Vec::new();
    let mut max_oom_mem: Option<u64> = None;

    for s in window {
        if let Some(mem) = effective_sample_mem_bytes(s) {
            mem_values.push(mem);
            if s.assigned_cores >= 1 {
                mem_points.push((s.assigned_cores, mem));
                if s.oom_killed {
                    oom_points.push((s.assigned_cores, mem));
                }
            }
            if s.oom_killed {
                max_oom_mem = Some(max_oom_mem.map_or(mem, |cur| cur.max(mem)));
            }
        }
        if s.telemetry_completeness == TelemetryCompleteness::Full
            && let Some(swap) = s.peak_swap_bytes
        {
            swap_values.push(swap);
        }
    }

    let n_mem = mem_values.len();
    let q = if n_mem < 5 { 0.90 } else { 0.95 };
    let peak_commit_bytes = quantile_u64(&mut mem_values, q)
        .map(|p| max_oom_mem.map_or(p, |oom_floor| p.max(oom_floor)));
    let p95_peak_swap_bytes = quantile_u64(&mut swap_values, 0.95);
    let ref_cores = single_point_ref_cores(&mem_points);

    let (is_calibrated, base_mem_bytes, mem_per_core_bytes) =
        match fit_theil_sen_envelope(&mem_points, &oom_points) {
            Some((base, per_core)) => (true, Some(base), Some(per_core)),
            // Leave `(base, per_core)` empty until calibrated so `predict_mem_bytes` stays the
            // single source of truth for single-point scaling via `single_point_ref_cores`.
            None => (false, None, None),
        };

    MemoryAggregate {
        n_mem,
        peak_commit_bytes,
        p95_peak_swap_bytes,
        single_point_ref_cores: ref_cores,
        is_calibrated,
        base_mem_bytes,
        mem_per_core_bytes,
    }
}

/// Picks `c_ref` from the window's memory observations: the core count of the peak memory
/// sample (preferring the smaller core count on ties so memory per core is never under-estimated).
fn single_point_ref_cores(mem_points: &[(u16, u64)]) -> Option<u16> {
    mem_points
        .iter()
        .copied()
        .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
        .map(|(c, _)| c.max(1))
}

struct ParallelismAggregate {
    build_parallelism_p50: Option<f64>,
    core_efficiency: Option<f64>,
    max_tested_cores: Option<u16>,
    oversubscription_max: Option<f64>,
    is_oversubscriber: bool,
}

fn aggregate_parallelism(window: &[&BuildSample], host_threads: u16) -> ParallelismAggregate {
    let mut par_high_cores = Vec::new();
    let mut par_all = Vec::new();
    let mut eff_weighted = Vec::new();
    let mut max_tested_cores: Option<u16> = None;
    let mut oversubscription_max: Option<f64> = None;
    let mut is_oversubscriber = false;

    for s in window {
        let is_full = s.telemetry_completeness == TelemetryCompleteness::Full;
        let build_par = if is_full && s.wall_sec >= 5.0 {
            sample_build_parallelism(s)
        } else {
            None
        };

        if is_full && let Some(pids) = s.peak_pids {
            let c = u32::from(s.assigned_cores.max(1));
            let sample_host_t = s.host_threads.unwrap_or(host_threads).max(1);
            let ratio = f64::from(pids) / f64::from(c);
            oversubscription_max = Some(oversubscription_max.map_or(ratio, |cur| cur.max(ratio)));

            let pids_high = pids > 24.max(4 * c);
            let par_exceeds = build_par.is_some_and(|bp| bp > 1.35 * f64::from(c));
            let thread_storm = f64::from(pids) >= 0.85 * f64::from(sample_host_t)
                && s.assigned_cores <= sample_host_t / 2;
            if pids_high && (par_exceeds || thread_storm) {
                is_oversubscriber = true;
            }
        }

        if !s.succeeded || !is_full || s.wall_sec < 5.0 {
            continue;
        }

        max_tested_cores =
            Some(max_tested_cores.map_or(s.assigned_cores, |cur| cur.max(s.assigned_cores)));

        let weight = if is_contended(s) { 0.5 } else { 1.0 };
        if let Some(bp) = build_par {
            par_all.push((bp, weight));
            if s.assigned_cores >= 4 {
                par_high_cores.push((bp, weight));
            }
        }
        if let Some(eff) = sample_core_efficiency(s) {
            eff_weighted.push((eff, weight));
        }
    }

    let build_parallelism_p50 = if !par_high_cores.is_empty() {
        weighted_median(&mut par_high_cores)
    } else {
        weighted_median(&mut par_all)
    };

    ParallelismAggregate {
        build_parallelism_p50,
        core_efficiency: weighted_median(&mut eff_weighted),
        max_tested_cores,
        oversubscription_max,
        is_oversubscriber,
    }
}

struct EpisodeAggregate {
    flaky_rate: f64,
    confirmed_flaky_passes: usize,
    consecutive_clean_passes: u32,
    oom_rate: f64,
    last_oom_cores: Option<u16>,
    last_oom_host_mem_bytes: Option<u64>,
    observed_pgo: bool,
    accelerator: Accelerator,
}

fn aggregate_episodes(pkg_key: &PkgKey, window: &[&BuildSample]) -> EpisodeAggregate {
    let mut episodes_total: BTreeSet<&str> = BTreeSet::new();
    let mut episodes_flaky: BTreeSet<&str> = BTreeSet::new();
    let mut episodes_oom: BTreeSet<&str> = BTreeSet::new();
    let mut confirmed_flaky_passes = 0usize;
    let mut observed_pgo = false;
    let mut cuda_flag_hits = 0usize;
    let mut rocm_flag_hits = 0usize;

    for s in window {
        episodes_total.insert(s.drv_path.as_str());
        if s.flaky_pass {
            episodes_flaky.insert(s.drv_path.as_str());
            confirmed_flaky_passes += 1;
        }
        if s.oom_killed {
            episodes_oom.insert(s.drv_path.as_str());
        }
        if let Ok(flags) = serde_json::from_str::<DetectedFlags>(&s.detected_flags_json) {
            if flags.pgo {
                observed_pgo = true;
            }
            if flags.cuda {
                cuda_flag_hits += 1;
            }
            if flags.rocm {
                rocm_flag_hits += 1;
            }
        }
        if let Ok(phases) = serde_json::from_str::<BTreeMap<String, f64>>(&s.phase_durations_json)
            && phases.contains_key("profilingPhase")
        {
            observed_pgo = true;
        }
    }

    let total_ep = episodes_total.len();
    let flaky_rate = if total_ep == 0 {
        0.0
    } else {
        episodes_flaky.len() as f64 / total_ep as f64
    };
    let oom_rate = if total_ep == 0 {
        0.0
    } else {
        episodes_oom.len() as f64 / total_ep as f64
    };
    let last_oom = window.iter().rev().find(|s| s.oom_killed);
    let last_oom_cores = last_oom.map(|s| s.assigned_cores);
    let last_oom_host_mem_bytes = last_oom.and_then(|s| s.host_mem_total_bytes);

    let consecutive_clean_passes = window
        .iter()
        .rev()
        .take_while(|s| s.succeeded && !s.flaky_pass && s.retry_count == 0 && !s.oom_killed)
        .count()
        .min(u32::MAX as usize) as u32;

    // `+cuda`/`+rocm` from `.drv` inputs is always authoritative; require >= 2 hits in a
    // multi-sample window so a single noisy log line never latches GPU status.
    let accelerator = if pkg_key.as_str().ends_with("+cuda") {
        Accelerator::Cuda
    } else if pkg_key.as_str().ends_with("+rocm") {
        Accelerator::Rocm
    } else if cuda_flag_hits >= 2 || (window.len() == 1 && cuda_flag_hits == 1) {
        Accelerator::Cuda
    } else if rocm_flag_hits >= 2 || (window.len() == 1 && rocm_flag_hits == 1) {
        Accelerator::Rocm
    } else {
        Accelerator::None
    };

    EpisodeAggregate {
        flaky_rate,
        confirmed_flaky_passes,
        consecutive_clean_passes,
        oom_rate,
        last_oom_cores,
        last_oom_host_mem_bytes,
        observed_pgo,
        accelerator,
    }
}

struct ModeInputs<'a> {
    pkg_key: &'a PkgKey,
    sample_count: u32,
    n_mem: usize,
    confidence: f64,
    ewma_wall_sec: f64,
    build_parallelism_p50: Option<f64>,
    max_tested_cores: Option<u16>,
    is_oversubscriber: bool,
    observed_pgo: bool,
    flaky_rate: f64,
    confirmed_flaky_passes: usize,
    consecutive_clean_passes: u32,
}

fn derive_mode_with_hysteresis(
    inp: &ModeInputs<'_>,
    prev: Option<&PkgProfile>,
    now_unix: i64,
) -> (Option<ScheduleMode>, u32, Option<i64>) {
    if inp.sample_count == 0 {
        return (
            prev.and_then(|p| p.observed_mode),
            prev.map_or(0, |p| p.builds_since_mode_change),
            prev.and_then(|p| p.last_mode_change_at),
        );
    }

    let prev_mode = prev.and_then(|p| p.observed_mode);
    let prev_builds_since = prev.map_or(0, |p| p.builds_since_mode_change);
    let prev_changed_at = prev.and_then(|p| p.last_mode_change_at);

    let candidate = raw_empirical_mode(inp, prev_mode);

    let Some(old) = prev_mode else {
        // Cold-start `Parallel` default must not lock out `Serial` promotion at n=3 behind a
        // 3-build cooldown.
        if candidate == ScheduleMode::Parallel {
            return (Some(ScheduleMode::Parallel), MODE_CHANGE_COOLDOWN, None);
        }
        return (Some(candidate), 0, Some(now_unix));
    };

    if candidate == old {
        return (
            Some(old),
            prev_builds_since.saturating_add(1),
            prev_changed_at,
        );
    }

    let is_safety_escalation = candidate == ScheduleMode::Fetch
        || (candidate.is_safety_upgrade() && safety_rank(candidate) > safety_rank(old));
    if is_safety_escalation {
        return (Some(candidate), 0, Some(now_unix));
    }

    let is_initial_parallel = old == ScheduleMode::Parallel && prev_changed_at.is_none();
    let cooldown_met =
        is_initial_parallel || prev_builds_since.saturating_add(1) >= MODE_CHANGE_COOLDOWN;

    if cooldown_met && target_sample_gate_met(old, candidate, inp) {
        (Some(candidate), 0, Some(now_unix))
    } else {
        (
            Some(old),
            prev_builds_since.saturating_add(1),
            prev_changed_at,
        )
    }
}

fn target_sample_gate_met(
    old: ScheduleMode,
    candidate: ScheduleMode,
    inp: &ModeInputs<'_>,
) -> bool {
    match (old, candidate) {
        // Fast <200ms (`WallOnly`/`LogOnly`) packages can exit `Flaky` once clean streak is met
        // without requiring full cgroup memory samples.
        (ScheduleMode::Flaky, ScheduleMode::Parallel) => inp.consecutive_clean_passes >= 5,
        (_, ScheduleMode::Serial) => inp.n_mem >= 3 && inp.confidence >= 0.70,
        _ => inp.sample_count >= 3 && (inp.n_mem >= 3 || inp.consecutive_clean_passes >= 5),
    }
}

fn safety_rank(mode: ScheduleMode) -> u8 {
    match mode {
        ScheduleMode::Fetch => 3,
        ScheduleMode::Exclusive => 2,
        ScheduleMode::Flaky => 1,
        ScheduleMode::Parallel | ScheduleMode::Serial => 0,
    }
}

/// Host-invariant empirical mode classification. Physical memory heaviness is evaluated live
/// against `HostCapabilities` at admission time, never frozen into `observed_mode`.
fn raw_empirical_mode(inp: &ModeInputs<'_>, prev_mode: Option<ScheduleMode>) -> ScheduleMode {
    if inp.pkg_key.as_str().starts_with("fod:") {
        return ScheduleMode::Fetch;
    }
    if inp.observed_pgo {
        return ScheduleMode::Exclusive;
    }

    let flaky_enter = inp.flaky_rate >= 0.25 && inp.confirmed_flaky_passes >= 1;
    let flaky_stay = prev_mode == Some(ScheduleMode::Flaky)
        && !(inp.flaky_rate < 0.10 && inp.consecutive_clean_passes >= 5);
    if flaky_enter || flaky_stay {
        return ScheduleMode::Flaky;
    }

    let serial_enter = inp.n_mem >= 3
        && inp.ewma_wall_sec >= 15.0
        && inp.max_tested_cores.is_some_and(|c| c >= 4)
        && inp.build_parallelism_p50.is_some_and(|bp| bp < 1.35)
        && !inp.is_oversubscriber;
    let serial_stay = prev_mode == Some(ScheduleMode::Serial)
        && inp.build_parallelism_p50.is_none_or(|bp| bp <= 1.85)
        && !inp.is_oversubscriber;
    if serial_enter || serial_stay {
        return ScheduleMode::Serial;
    }

    ScheduleMode::Parallel
}

fn is_contended(s: &BuildSample) -> bool {
    s.concurrent_jobs_max > 2
        || matches!(
            s.pressure_band_at_start,
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical
        )
}

fn compute_ewma_wall_sec(window: &[&BuildSample], prev: Option<&PkgProfile>) -> f64 {
    let mut ewma: Option<f64> = None;
    for s in window.iter().filter(|s| s.succeeded && s.wall_sec > 0.0) {
        ewma = Some(match ewma {
            None => s.wall_sec,
            Some(cur) => {
                let alpha = if is_contended(s) {
                    EWMA_ALPHA * 0.5
                } else {
                    EWMA_ALPHA
                };
                alpha * s.wall_sec + (1.0 - alpha) * cur
            }
        });
    }
    if let Some(val) = ewma {
        return val;
    }
    if let Some(p) = prev {
        return p.ewma_wall_sec;
    }
    if window.is_empty() {
        0.0
    } else {
        window.iter().map(|s| s.wall_sec).sum::<f64>() / window.len() as f64
    }
}

fn effective_sample_mem_bytes(s: &BuildSample) -> Option<u64> {
    if s.oom_killed {
        let observed = s
            .peak_total_mem_bytes
            .into_iter()
            .chain(s.cgroup_memory_peak_bytes)
            .max()?;
        return Some(((observed as f64) * OOM_RIGHT_CENSOR_FACTOR).round() as u64);
    }
    if s.telemetry_completeness != TelemetryCompleteness::Full {
        return None;
    }
    s.peak_total_mem_bytes
}

fn sample_cpu_total_sec(s: &BuildSample) -> Option<f64> {
    match (s.cpu_user_sec, s.cpu_sys_sec) {
        (Some(u), Some(sys)) => Some(u + sys),
        (Some(u), None) => Some(u),
        (None, Some(sys)) => Some(sys),
        (None, None) => None,
    }
}

fn sample_build_parallelism(s: &BuildSample) -> Option<f64> {
    if let Some(build_cpu) = s.build_phase_cpu_sec
        && let Ok(phases) = serde_json::from_str::<BTreeMap<String, f64>>(&s.phase_durations_json)
        && let Some(&build_sec) = phases.get("buildPhase").or_else(|| phases.get("build"))
        && build_sec >= 1.0
    {
        return Some(build_cpu / build_sec);
    }
    sample_cpu_total_sec(s).map(|cpu| cpu / s.wall_sec)
}

fn sample_core_efficiency(s: &BuildSample) -> Option<f64> {
    let cpu = sample_cpu_total_sec(s)?;
    let par = cpu / s.wall_sec;
    Some(par / f64::from(s.assigned_cores.max(1)))
}

/// Linear-interpolated quantile on `xs` (sorts `xs` in place) so P90 (`n < 5`) and P95 (`n >= 5`)
/// remain distinct across the 12-sample rolling window.
fn quantile_u64(xs: &mut [u64], q: f64) -> Option<u64> {
    if xs.is_empty() {
        return None;
    }
    xs.sort_unstable();
    let pos = q.clamp(0.0, 1.0) * (xs.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        Some(xs[lo])
    } else {
        let frac = pos - lo as f64;
        let val = xs[lo] as f64 * (1.0 - frac) + xs[hi] as f64 * frac;
        Some(val.round() as u64)
    }
}

fn quantile_f64(xs: &mut [f64], q: f64) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    xs.sort_by(|a, b| a.total_cmp(b));
    let pos = q.clamp(0.0, 1.0) * (xs.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        Some(xs[lo])
    } else {
        let frac = pos - lo as f64;
        Some(xs[lo] * (1.0 - frac) + xs[hi] * frac)
    }
}

fn median_f64(xs: &mut [f64]) -> Option<f64> {
    quantile_f64(xs, 0.5)
}

fn weighted_median(items: &mut [(f64, f64)]) -> Option<f64> {
    if items.is_empty() {
        return None;
    }
    items.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total_weight: f64 = items.iter().map(|&(_, w)| w).sum();
    let half = total_weight * 0.5;
    let mut acc = 0.0;
    for &(val, w) in items.iter() {
        acc += w;
        if acc >= half {
            return Some(val);
        }
    }
    items.last().map(|&(v, _)| v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{AttributionSource, DrvPath, GIB, MIB, ModeSource, OomAttributionSource};

    fn make_sample(idx: i64, cores: u16, wall_sec: f64, peak_mem_gib: u64) -> BuildSample {
        BuildSample {
            sample_id: Some(idx),
            run_id: Some(1),
            drv_path: DrvPath::from(format!("/nix/store/{idx:032x}-pkg-1.{idx}.drv")),
            pkg_key: PkgKey::from("pkg"),
            pname: "pkg".into(),
            version: format!("1.{idx}"),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: cores,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            wall_sec,
            phase_durations_json: format!(r#"{{"buildPhase":{wall_sec}}}"#),
            detected_flags_json: "{}".into(),
            cpu_user_sec: Some(wall_sec * f64::from(cores) * 0.75),
            cpu_sys_sec: Some(wall_sec * f64::from(cores) * 0.05),
            build_phase_cpu_sec: Some(wall_sec * f64::from(cores) * 0.80),
            peak_anon_commit_bytes: Some(peak_mem_gib * GIB),
            peak_total_mem_bytes: Some(peak_mem_gib * GIB),
            cgroup_memory_peak_bytes: Some((peak_mem_gib + 2) * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(u32::from(cores) * 2),
            io_read_bytes: Some(0),
            io_write_bytes: Some(0),
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 0,
            succeeded: true,
            failure_class: None,
            failed_phase: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: Some(64 * GIB),
            host_mem_total_bytes: Some(128 * GIB),
            host_threads: Some(32),
            finished_at: 1_700_000_000 + idx * 100,
        }
    }

    #[test]
    fn theil_sen_slope_fits_upper_envelope_and_clamps_flat() {
        let (base, per_core) = fit_theil_sen(&[(4, 8 * GIB), (16, 20 * GIB)]).unwrap();
        assert_eq!(base, 4 * GIB);
        assert_eq!(per_core, GIB);

        // Insufficient core ratio (< 1.5x) stays uncalibrated.
        assert_eq!(fit_theil_sen(&[(8, 10 * GIB), (10, 12 * GIB)]), None);

        // Negative noisy slope clamps to 0 per-core; upper envelope covers the higher spike.
        let (flat_base, flat_slope) = fit_theil_sen(&[(4, 12 * GIB), (16, 11 * GIB)]).unwrap();
        assert_eq!(flat_slope, 0);
        assert!(flat_base >= 11 * GIB + 900 * MIB);

        // Bimodal spike shifts intercept to upper envelope rather than P50 median.
        let (env_base, env_slope) =
            fit_theil_sen(&[(4, 8 * GIB), (4, 14 * GIB), (16, 20 * GIB), (16, 26 * GIB)]).unwrap();
        assert_eq!(env_slope, GIB);
        assert!(env_base >= 9 * GIB);
    }

    #[test]
    fn single_point_ref_cores_anchors_memory_and_calibrates_across_core_counts() {
        let key = PkgKey::from("pkg");
        let s1 = make_sample(1, 8, 60.0, 10);
        let prof = aggregate_profile(&key, &[s1], None, 32, 1_700_000_500);
        assert!(!prof.is_calibrated);
        assert_eq!(prof.base_mem_bytes, None);
        assert_eq!(prof.mem_per_core_bytes, None);
        assert_eq!(prof.single_point_ref_cores, Some(8));
        assert_eq!(prof.peak_commit_bytes, Some(10 * GIB));
        assert_eq!(prof.confidence, 0.33);
        assert_eq!(prof.observed_mode, Some(ScheduleMode::Parallel));
        assert_eq!(prof.consecutive_clean_passes, 1);

        assert_eq!(
            predict_mem_bytes(Some(&prof), ColdPrior::Standard, 8),
            10 * GIB
        );
        assert_eq!(
            predict_mem_bytes(Some(&prof), ColdPrior::Standard, 16),
            15 * GIB
        );
        assert_eq!(
            predict_mem_bytes(Some(&prof), ColdPrior::Standard, 1),
            4 * GIB + 512 * MIB
        );

        // Previous 16-core WallOnly sample must NOT inflate single_point_ref_cores.
        let mut s_prev_16 = make_sample(1, 16, 60.0, 1);
        s_prev_16.telemetry_completeness = TelemetryCompleteness::WallOnly;
        let s_8c = make_sample(2, 8, 60.0, 16);
        let prof_after =
            aggregate_profile(&key, &[s_prev_16, s_8c], Some(&prof), 32, 1_700_000_600);
        assert!(!prof_after.is_calibrated);
        assert_eq!(prof_after.single_point_ref_cores, Some(8));
        assert_eq!(
            predict_mem_bytes(Some(&prof_after), ColdPrior::Standard, 8),
            16 * GIB
        );

        // Adding a 16-core Full sample calibrates Theil-Sen.
        let prof2 = aggregate_profile(
            &key,
            &[make_sample(1, 8, 60.0, 10), make_sample(2, 16, 40.0, 18)],
            Some(&prof),
            32,
            1_700_000_700,
        );
        assert!(prof2.is_calibrated);
        assert_eq!(prof2.base_mem_bytes, Some(2 * GIB));
        assert_eq!(prof2.mem_per_core_bytes, Some(GIB));
        assert_eq!(
            predict_mem_bytes(Some(&prof2), ColdPrior::Standard, 12),
            14 * GIB
        );
    }

    #[test]
    fn oom_right_censors_memory_and_records_host_mem_without_host_locking_mode() {
        let key = PkgKey::from("chromium");
        let mut s = make_sample(1, 16, 300.0, 12);
        s.succeeded = false;
        s.exit_code = 137;
        s.oom_killed = true;
        s.cgroup_memory_peak_bytes = Some(14 * GIB);
        s.host_mem_total_bytes = Some(16 * GIB);

        let prof = aggregate_profile(&key, &[s], None, 32, 1_700_000_500);
        assert_eq!(prof.peak_commit_bytes, Some(17 * GIB + 512 * MIB));
        assert_eq!(prof.oom_rate, 1.0);
        assert_eq!(prof.last_oom_cores, Some(16));
        assert_eq!(prof.last_oom_host_mem_bytes, Some(16 * GIB));
        assert_eq!(prof.consecutive_clean_passes, 0);
        // Mode stays host-invariant `Parallel`; memory heaviness is evaluated live per host.
        assert_eq!(prof.observed_mode, Some(ScheduleMode::Parallel));
    }

    #[test]
    fn garbage_in_filtering_and_oversubscriber_detection() {
        let key = PkgKey::from("pkg");
        let s1 = make_sample(1, 8, 100.0, 4);
        let mut s2 = make_sample(2, 8, 200.0, 99);
        s2.telemetry_completeness = TelemetryCompleteness::WallOnly;
        let mut s3 = make_sample(3, 8, 5.0, 4);
        s3.succeeded = false;

        let prof = aggregate_profile(&key, &[s1, s2, s3], None, 32, 1_700_000_900);
        assert_eq!(prof.peak_commit_bytes, Some(4 * GIB));
        assert!((prof.ewma_wall_sec - 135.0).abs() < 1e-6);

        let mut normal = make_sample(1, 8, 60.0, 4);
        normal.peak_pids = Some(24);
        normal.build_phase_cpu_sec = Some(60.0 * 7.5);
        assert!(
            !aggregate_profile(&PkgKey::from("cpp"), &[normal], None, 32, 1_700_000_500)
                .is_oversubscriber
        );

        let mut lld = make_sample(2, 8, 60.0, 10);
        lld.peak_pids = Some(36);
        lld.build_phase_cpu_sec = Some(60.0 * 14.0);
        let prof_lld = aggregate_profile(&PkgKey::from("lld"), &[lld], None, 32, 1_700_000_600);
        assert!(prof_lld.is_oversubscriber);
        assert_eq!(prof_lld.observed_mode, Some(ScheduleMode::Parallel));
    }

    #[test]
    fn asymmetric_mode_promotion_demotion_and_wall_only_flaky_recovery() {
        // Immediate promotion to Serial at n=3 from initial Parallel default (no cooldown trap).
        let serial_key = PkgKey::from("serial-tool");
        let mut sc_samples = Vec::new();
        let mut prev: Option<PkgProfile> = None;
        for i in 1..=3 {
            let mut s = make_sample(i, 8, 40.0, 1);
            s.cpu_user_sec = Some(38.0);
            s.cpu_sys_sec = Some(2.0);
            s.build_phase_cpu_sec = Some(40.0);
            sc_samples.push(s);
            prev = Some(aggregate_profile(
                &serial_key,
                &sc_samples,
                prev.as_ref(),
                32,
                1_700_000_000 + i * 100,
            ));
        }
        let p_serial = prev.unwrap();
        assert_eq!(p_serial.observed_mode, Some(ScheduleMode::Serial));
        assert_eq!(p_serial.confidence, 0.70);
        assert_eq!(p_serial.builds_since_mode_change, 0);

        // Demotion from Serial -> Parallel requires 3-build cooldown and > 1.85 parallelism.
        let fast_parallel = vec![
            make_sample(4, 8, 40.0, 2),
            make_sample(5, 8, 40.0, 2),
            make_sample(6, 8, 40.0, 2),
        ];
        let p_b1 = aggregate_profile(
            &serial_key,
            &fast_parallel,
            Some(&p_serial),
            32,
            1_700_001_000,
        );
        assert_eq!(p_b1.observed_mode, Some(ScheduleMode::Serial));
        assert_eq!(p_b1.builds_since_mode_change, 1);

        let p_b2 = aggregate_profile(&serial_key, &fast_parallel, Some(&p_b1), 32, 1_700_001_100);
        assert_eq!(p_b2.observed_mode, Some(ScheduleMode::Serial));
        assert_eq!(p_b2.builds_since_mode_change, 2);

        let p_b3 = aggregate_profile(&serial_key, &fast_parallel, Some(&p_b2), 32, 1_700_001_200);
        assert_eq!(p_b3.observed_mode, Some(ScheduleMode::Parallel));
        assert_eq!(p_b3.builds_since_mode_change, 0);

        // Fast <200ms WallOnly package enters Flaky immediately at n=1, then recovers after clean streak.
        let key = PkgKey::from("fast-flaky");
        let mut s_flaky = make_sample(1, 8, 0.1, 0);
        s_flaky.telemetry_completeness = TelemetryCompleteness::WallOnly;
        s_flaky.peak_total_mem_bytes = None;
        s_flaky.flaky_pass = true;
        s_flaky.retry_count = 1;
        let p_flaky = aggregate_profile(&key, &[s_flaky.clone()], None, 32, 1_700_000_100);
        assert_eq!(p_flaky.observed_mode, Some(ScheduleMode::Flaky));

        let mut samples = vec![s_flaky];
        let mut cur = p_flaky;
        for i in 2..=13 {
            let mut clean = make_sample(i, 8, 0.1, 0);
            clean.telemetry_completeness = TelemetryCompleteness::WallOnly;
            clean.peak_total_mem_bytes = None;
            samples.push(clean);
            cur = aggregate_profile(&key, &samples, Some(&cur), 32, 1_700_000_100 + i * 10);
        }
        assert_eq!(cur.flaky_rate, 0.0);
        assert_eq!(cur.consecutive_clean_passes, 12);
        assert_eq!(cur.observed_mode, Some(ScheduleMode::Parallel));
    }

    #[test]
    fn tracks_pgo_accelerators_without_noisy_latching_and_contended_ewma() {
        let cuda_key = PkgKey::from("python3-torch+cuda");
        let p_cuda = aggregate_profile(&cuda_key, &[make_sample(1, 10, 400.0, 14)], None, 32, 100);
        assert_eq!(p_cuda.accelerator, Accelerator::Cuda);
        assert_eq!(p_cuda.observed_mode, Some(ScheduleMode::Parallel));

        let rocm_key = PkgKey::from("llama-cpp+rocm");
        let p_rocm = aggregate_profile(&rocm_key, &[make_sample(1, 10, 400.0, 14)], None, 32, 100);
        assert_eq!(p_rocm.accelerator, Accelerator::Rocm);

        // Single noisy `rocm` log flag in a multi-sample non-GPU package must not latch.
        let non_gpu = PkgKey::from("llvm");
        let mut noisy = make_sample(1, 16, 100.0, 14);
        noisy.detected_flags_json = r#"{"rocm":true}"#.into();
        let p_noisy = aggregate_profile(&non_gpu, &[noisy.clone()], None, 32, 100);
        assert_eq!(p_noisy.accelerator, Accelerator::Rocm);
        let p_clean = aggregate_profile(
            &non_gpu,
            &[
                noisy,
                make_sample(2, 16, 100.0, 14),
                make_sample(3, 16, 100.0, 14),
            ],
            Some(&p_noisy),
            32,
            300,
        );
        assert_eq!(p_clean.accelerator, Accelerator::None);

        let pgo_key = PkgKey::from("firefox-unwrapped");
        let mut s_pgo = make_sample(1, 24, 1800.0, 20);
        s_pgo.phase_durations_json = r#"{"buildPhase":1200.0,"profilingPhase":300.0}"#.into();
        let p_pgo = aggregate_profile(&pgo_key, &[s_pgo], None, 32, 1_700_001_200);
        assert!(p_pgo.observed_pgo);
        assert_eq!(p_pgo.observed_mode, Some(ScheduleMode::Exclusive));

        let mut s_c1 = make_sample(1, 8, 100.0, 2);
        s_c1.concurrent_jobs_max = 1;
        let mut s_c2 = make_sample(2, 8, 200.0, 2);
        s_c2.concurrent_jobs_max = 4;
        let p_contended =
            aggregate_profile(&PkgKey::from("c"), &[s_c1, s_c2], None, 32, 1_700_001_300);
        assert!((p_contended.ewma_wall_sec - 117.5).abs() < 1e-6);
    }
}
