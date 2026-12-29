use std::collections::{BTreeMap, BTreeSet};

use crate::types::{
    Accelerator, BuildKind, BuildSample, DetectedFlags, FailureClass, PkgKey, PkgProfile,
    PressureBand, ScheduleMode, TelemetryCompleteness,
};

pub const ROLLING_WINDOW: usize = 12;
pub const EWMA_ALPHA: f64 = 0.35;
pub const MODE_CHANGE_COOLDOWN: u32 = 3;
const OOM_MEM_INFLATION_FACTOR: f64 = 1.25;
const OOM_MARGIN_CLEAN_STREAK_RELAX: u32 = 5;
const OOM_RATE_RELAX_THRESHOLD: f64 = 0.15;
const MIN_CORE_RATIO_FOR_SLOPE: f64 = 1.5;
const SATURATION_PEAK_RATIO: f64 = 0.85;
const SATURATION_FALLBACK_RATIO: f64 = 0.70;
const REPROBE_SERIAL_CLEAN_INTERVAL: usize = 8;
const REPROBE_SERIAL_WALL_JUMP_FACTOR: f64 = 2.0;

/// Returns `true` for Nixpkgs compilation/build phases (`buildPhase`, `build`, `compilePhase`,
/// and custom `<tool>BuildPhase` / `<tool>CompilePhase` phases) while excluding `pre*`/`post*`
/// hooks so phase-scoped CPU attribution and parallelism stay accurate.
pub(crate) fn is_build_phase(phase: Option<&str>) -> bool {
    let Some(name) = phase else {
        return false;
    };
    matches!(name, "buildPhase" | "build" | "compilePhase")
        || ((name.ends_with("BuildPhase") || name.ends_with("CompilePhase"))
            && !name.starts_with("pre")
            && !name.starts_with("post"))
}

/// Strictly serial Nixpkgs phases used to lower-bound serial time when per-build CPU telemetry
/// is unavailable (`log_only`) or `assigned_cores == 1`.
/// Never hardcodes `installPhase` or `*CheckPhase` as serial because builds can run heavy
/// parallel work during installation and tests.
pub fn is_strictly_serial_phase(phase: &str) -> bool {
    matches!(
        phase,
        "unpackPhase"
            | "patchPhase"
            | "updateAutotoolsGnuConfigScriptsPhase"
            | "configurePhase"
            | "fixupPhase"
            | "distPhase"
            | "stripPhase"
            | "pythonOutputDistPhase"
    )
}

/// Confidence curve `1 - exp(-n / 2.5)` rounded to 2 decimals so `n=3` hits `0.70`,
/// matching `PolicyMatcher`'s empirical optimization gate (`n >= 3 && confidence >= 0.70`).
pub fn profile_confidence(mem_sample_count: usize) -> f64 {
    if mem_sample_count == 0 {
        return 0.0;
    }
    let raw = 1.0 - (-(mem_sample_count as f64) / 2.5).exp();
    (raw * 100.0).round() / 100.0
}

/// Predicts raw peak working-set bytes at `cores` using calibrated upper-envelope Theil-Sen
/// `(base, per_core)` when available, single-point affine fit anchored at `single_point_ref_cores`
/// when uncalibrated, inelastic `peak_commit_bytes` for oversubscribers, or `BuildKind`.
pub fn predict_mem_bytes(profile: Option<&PkgProfile>, build_kind: BuildKind, cores: u16) -> u64 {
    let Some(prof) = profile else {
        return build_kind.predict_mem_bytes(cores);
    };
    let Some(peak) = prof.peak_commit_bytes else {
        return build_kind.predict_mem_bytes(cores);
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

    let ref_cores = f64::from(
        prof.single_point_ref_cores
            .or(prof.max_tested_cores)
            .unwrap_or(1)
            .max(1),
    );
    let factor = (0.35 + 0.65 * (f64::from(cores.max(1)) / ref_cores)).clamp(0.45, 1.50);
    (peak as f64 * factor).round() as u64
}

/// Safety-margined admission prediction used by `AdmissionController` and `sizer`.
pub fn predict_admit_mem_bytes(
    profile: Option<&PkgProfile>,
    build_kind: BuildKind,
    cores: u16,
) -> u64 {
    let raw = predict_mem_bytes(profile, build_kind, cores);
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
    let active_oom_margin = prof.last_oom_cores.is_some()
        && !(prof.consecutive_clean_passes >= OOM_MARGIN_CLEAN_STREAK_RELAX
            && prof.oom_rate < OOM_RATE_RELAX_THRESHOLD);
    if active_oom_margin {
        margin = margin.max(1.35);
    }
    margin
}

/// Fits non-negative `(base_mem_bytes, mem_per_core_bytes)` via clamped Theil-Sen median
/// pairwise slope shifted to the P90/P95 residual upper envelope so bimodal peaks and
/// OOM-truncated samples are never under-predicted.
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
    let quantile = if points.len() < 5 { 0.90 } else { 0.95 };
    let mut base = quantile_f64(&mut residuals, quantile)?;
    for &(c_oom, m_oom) in oom_points {
        base = base.max(m_oom as f64 - slope * f64::from(c_oom));
    }
    Some((base.max(0.0).round() as u64, slope.round() as u64))
}

/// Estimates core-count-invariant `(serial_sec, parallel_work_sec)` from a single build sample
/// such that `serial_sec + parallel_work_sec / assigned_cores == wall_sec`.
///
/// - For full cgroup samples at `c >= 2`, uses whole-build CPU inversion so parallel work in
///   `installPhase` or `*CheckPhase` is included automatically.
/// - For `log_only` / `wall_only` samples or `c == 1`, lower-bounds the serial share using only
///   strictly serial Nixpkgs phases and reconstructs `(serial_sec, parallel_work_sec)` from
///   `fallback_parallel_fraction`.
pub fn estimate_sample_timing(sample: &BuildSample, fallback_parallel_fraction: f64) -> (f64, f64) {
    if !sample.wall_sec.is_finite() || sample.wall_sec <= 0.0 {
        return (0.0, 0.0);
    }
    let wall = sample.wall_sec;
    let c_u16 = sample.assigned_cores.max(1);
    let c = f64::from(c_u16);

    if sample.telemetry_completeness == TelemetryCompleteness::Full
        && c_u16 >= 2
        && let Some(cpu_total) = sample_cpu_total_sec(sample)
    {
        let u = cpu_total.clamp(0.0, wall * c);
        let raw_par = (c / (c - 1.0)) * (u - wall).max(0.0);
        let serial_sec = (wall - raw_par / c).max(0.05 * wall);
        let parallel_work_sec = ((wall - serial_sec) * c).max(0.0);
        return (serial_sec, parallel_work_sec);
    }

    let known_serial_sec: f64 =
        serde_json::from_str::<BTreeMap<String, f64>>(&sample.phase_durations_json)
            .ok()
            .map(|phases| {
                phases
                    .iter()
                    .filter(|(name, dur)| {
                        is_strictly_serial_phase(name.as_str()) && dur.is_finite() && **dur > 0.0
                    })
                    .map(|(_, dur)| *dur)
                    .sum()
            })
            .unwrap_or(0.0);
    let known_serial_frac = (known_serial_sec / wall).clamp(0.0, 1.0);

    let p0 = if sample.assigned_mode.is_single_core() {
        0.0
    } else if fallback_parallel_fraction.is_finite() {
        fallback_parallel_fraction.clamp(0.0, 0.95)
    } else {
        0.0
    };
    let p_est = p0.clamp(0.0, 1.0 - known_serial_frac);
    let denom = (1.0 - p_est) + p_est / c;
    let wall_1c = if denom > 0.0 { wall / denom } else { wall };
    let parallel_work_sec = (p_est * wall_1c).max(0.0);
    let serial_sec = ((1.0 - p_est) * wall_1c).max(0.0);
    (serial_sec, parallel_work_sec)
}

/// Returns the observed peak active core usage for a full-telemetry sample: prefers the measured
/// 2-second peak (`peak_active_cores`) and falls back to `max(build_phase_par, total_cpu / wall)`
/// when `peak_active_cores` is absent (`None`).
pub fn sample_effective_peak_cores(sample: &BuildSample) -> Option<f64> {
    if sample.telemetry_completeness != TelemetryCompleteness::Full {
        return None;
    }
    if let Some(peak) = sample
        .peak_active_cores
        .filter(|v| v.is_finite() && *v >= 0.0)
    {
        return Some(peak);
    }
    sample_build_parallelism(sample)
}

/// Returns `true` when a full-telemetry sample saturated its assigned core count:
/// `peak_active_cores >= 0.85 * c`, falling back to `max(build_phase_par, total_cpu / wall) >= 0.70 * c`
/// when `peak_active_cores` is `None`.
pub fn sample_is_saturated(sample: &BuildSample) -> bool {
    if sample.telemetry_completeness != TelemetryCompleteness::Full {
        return false;
    }
    let c = f64::from(sample.assigned_cores.max(1));
    if let Some(peak) = sample
        .peak_active_cores
        .filter(|v| v.is_finite() && *v >= 0.0)
    {
        peak >= SATURATION_PEAK_RATIO * c
    } else {
        sample_build_parallelism(sample).is_some_and(|par| par >= SATURATION_FALLBACK_RATIO * c)
    }
}

fn is_environmental_abort(sample: &BuildSample) -> bool {
    matches!(
        sample.failure_class,
        Some(FailureClass::DiskFull | FailureClass::StorePathMissing)
    )
}

/// Determines whether a package with an empirical parallelism cap (`max_useful_cores` or empirical
/// `ScheduleMode::Serial`) should receive a one-off higher-core re-probe:
/// - Newest 3 succeeded full-telemetry samples all saturated `max_useful_cores`, or
/// - Empirical `Serial` has accumulated 8 clean `< 4c` builds since the last multi-core check, or
/// - Empirical `Serial` experienced a `>= 2x` wall-time jump on its latest `< 4c` build.
///
/// Callers must skip re-probing when the package is manually pinned (`ModeSource::Manual`).
pub fn should_reprobe_parallelism(profile: &PkgProfile, recent_samples: &[BuildSample]) -> bool {
    let mut ordered: Vec<&BuildSample> = recent_samples
        .iter()
        .filter(|s| !s.preempted && !is_environmental_abort(s))
        .collect();
    ordered.sort_by_key(|s| (s.finished_at, s.sample_id.unwrap_or(0)));

    if let Some(cap) = profile.max_useful_cores.filter(|&c| c >= 1) {
        let newest_three_full: Vec<&BuildSample> = ordered
            .iter()
            .rev()
            .copied()
            .filter(|s| {
                s.succeeded
                    && s.telemetry_completeness == TelemetryCompleteness::Full
                    && s.wall_sec.is_finite()
                    && s.wall_sec >= 5.0
            })
            .take(3)
            .collect();
        if newest_three_full.len() == 3
            && newest_three_full
                .iter()
                .all(|s| s.assigned_cores >= cap && sample_is_saturated(s))
        {
            return true;
        }
    }

    if profile.observed_mode == Some(ScheduleMode::Serial) {
        if ordered.is_empty() {
            return profile.consecutive_clean_passes >= REPROBE_SERIAL_CLEAN_INTERVAL as u32;
        }

        let clean_since_multicore = ordered
            .iter()
            .rev()
            .take_while(|s| {
                s.succeeded
                    && !s.flaky_pass
                    && s.retry_count == 0
                    && !s.oom_killed
                    && s.assigned_cores < 4
            })
            .count();
        if clean_since_multicore >= REPROBE_SERIAL_CLEAN_INTERVAL {
            return true;
        }

        let succeeded: Vec<&BuildSample> = ordered
            .iter()
            .copied()
            .filter(|s| s.succeeded && s.wall_sec.is_finite() && s.wall_sec > 0.0)
            .collect();
        if succeeded.len() >= 2 {
            let latest = succeeded[succeeded.len() - 1];
            if latest.assigned_cores < 4 {
                let mut baseline_walls: Vec<f64> = succeeded[..succeeded.len() - 1]
                    .iter()
                    .map(|s| s.wall_sec)
                    .collect();
                if let Some(baseline) = median_f64(&mut baseline_walls)
                    && baseline > 0.0
                    && latest.wall_sec >= REPROBE_SERIAL_WALL_JUMP_FACTOR * baseline
                {
                    return true;
                }
            }
        }
    }

    false
}

/// Aggregates up to the latest `W = 12` completed episodes for `pkg_key` into a host-independent
/// `PkgProfile` using default parallel-fraction fallback inferred from `pkg_key`.
pub fn aggregate_profile(
    pkg_key: &PkgKey,
    samples: &[BuildSample],
    prev: Option<&PkgProfile>,
    host_threads: u16,
    now_unix: i64,
) -> PkgProfile {
    aggregate_profile_with_fallback(
        pkg_key,
        samples,
        prev,
        host_threads,
        now_unix,
        default_fallback_parallel_fraction(pkg_key),
    )
}

/// Aggregates up to the latest `W = 12` completed episodes for `pkg_key` into a host-independent
/// `PkgProfile` with wrapper-collision filtering, two-parameter timing learning, saturation-aware
/// `max_useful_cores`, OOM memory inflation, upper-envelope slope fitting, oversubscriber
/// detection, and safe asymmetric `ScheduleMode` hysteresis.
pub fn aggregate_profile_with_fallback(
    pkg_key: &PkgKey,
    samples: &[BuildSample],
    prev: Option<&PkgProfile>,
    host_threads: u16,
    now_unix: i64,
    fallback_parallel_fraction: f64,
) -> PkgProfile {
    let mut ordered: Vec<&BuildSample> = samples
        .iter()
        .filter(|s| !s.preempted && !is_environmental_abort(s))
        .collect();
    ordered.sort_by_key(|s| (s.finished_at, s.sample_id.unwrap_or(0)));
    let start = ordered.len().saturating_sub(ROLLING_WINDOW);
    let window = &ordered[start..];

    let sample_count = window.len() as u32;
    let filtered_window = filter_wrapper_collisions(window);
    let (serial_sec, parallel_work_sec) =
        aggregate_timing(&filtered_window, prev, fallback_parallel_fraction);
    let memory = aggregate_memory(&filtered_window);
    let parallelism = aggregate_parallelism(&filtered_window, host_threads);
    let episodes = aggregate_episodes(pkg_key, window);
    let confidence = profile_confidence(memory.mem_sample_count);

    let mode_inputs = ModeInputs {
        pkg_key,
        sample_count,
        mem_sample_count: memory.mem_sample_count,
        confidence,
        serial_sec,
        parallel_work_sec,
        peak_active_cores: parallelism.peak_active_cores,
        max_tested_cores: parallelism.max_tested_cores,
        is_oversubscriber: parallelism.is_oversubscriber,
        observed_pgo: episodes.observed_pgo,
        flaky_rate: episodes.flaky_rate,
        confirmed_flaky_passes: episodes.confirmed_flaky_passes,
        consecutive_clean_passes: episodes.consecutive_clean_passes,
    };

    let (observed_mode, builds_since_mode_change, last_mode_change_at) =
        derive_mode_with_hysteresis(&mode_inputs, prev, now_unix);

    PkgProfile {
        pkg_key: pkg_key.clone(),
        sample_count,
        serial_sec,
        parallel_work_sec,
        peak_active_cores: parallelism.peak_active_cores,
        max_useful_cores: parallelism.max_useful_cores,
        peak_commit_bytes: memory.peak_commit_bytes,
        p95_peak_swap_bytes: memory.p95_peak_swap_bytes,
        base_mem_bytes: memory.base_mem_bytes,
        mem_per_core_bytes: memory.mem_per_core_bytes,
        single_point_ref_cores: memory.single_point_ref_cores,
        is_calibrated: memory.is_calibrated,
        max_tested_cores: parallelism.max_tested_cores,
        oversubscription_max: parallelism.oversubscription_max,
        is_oversubscriber: parallelism.is_oversubscriber,
        observed_mode,
        observed_pgo: episodes.observed_pgo,
        accelerator: episodes.accelerator,
        flaky_rate: episodes.flaky_rate,
        consecutive_clean_passes: episodes.consecutive_clean_passes,
        oom_rate: episodes.oom_rate,
        last_oom_cores: episodes.last_oom_cores,
        last_oom_host_mem_bytes: episodes.last_oom_host_mem_bytes,
        confidence,
        builds_since_mode_change,
        last_mode_change_at,
        updated_at: now_unix,
    }
}

fn default_fallback_parallel_fraction(pkg_key: &PkgKey) -> f64 {
    let key = pkg_key.as_str();
    if key.starts_with("fod:") {
        BuildKind::Fetch.default_parallel_fraction()
    } else if key.ends_with("+cuda") {
        BuildKind::Cuda.default_parallel_fraction()
    } else if key.ends_with("+rocm") {
        BuildKind::Rocm.default_parallel_fraction()
    } else {
        BuildKind::Standard.default_parallel_fraction()
    }
}

fn has_non_empty_phases(sample: &BuildSample) -> bool {
    serde_json::from_str::<BTreeMap<String, f64>>(&sample.phase_durations_json)
        .is_ok_and(|phases| !phases.is_empty())
}

/// Excludes `< 1.0s` or unphased wrapper sub-derivation samples from timing & parallelism
/// aggregation whenever the rolling window contains a real build (`wall_sec >= 2.0` or non-empty
/// `phase_durations_json`). Falls back to the full window when all samples are genuinely tiny.
fn filter_wrapper_collisions<'a>(window: &[&'a BuildSample]) -> Vec<&'a BuildSample> {
    let has_phased = window.iter().any(|s| has_non_empty_phases(s));
    let has_long = window
        .iter()
        .any(|s| s.wall_sec.is_finite() && s.wall_sec >= 2.0);
    if !has_phased && !has_long {
        return window.to_vec();
    }

    let filtered: Vec<&BuildSample> = window
        .iter()
        .copied()
        .filter(|s| {
            if s.oom_killed {
                return true;
            }
            if !s.wall_sec.is_finite() || s.wall_sec < 1.0 {
                return false;
            }
            if has_phased && !has_non_empty_phases(s) && s.wall_sec < 2.0 {
                return false;
            }
            true
        })
        .collect();

    let window_has_succeeded = window.iter().any(|s| s.succeeded);
    let filtered_has_succeeded = filtered.iter().any(|s| s.succeeded);
    if filtered.is_empty() || (window_has_succeeded && !filtered_has_succeeded) {
        window.to_vec()
    } else {
        filtered
    }
}

struct MemoryAggregate {
    mem_sample_count: usize,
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

    for sample in window {
        if let Some(mem) = effective_sample_mem_bytes(sample) {
            mem_values.push(mem);
            if sample.assigned_cores >= 1 {
                mem_points.push((sample.assigned_cores, mem));
                if sample.oom_killed {
                    oom_points.push((sample.assigned_cores, mem));
                }
            }
            if sample.oom_killed {
                max_oom_mem = Some(max_oom_mem.map_or(mem, |cur| cur.max(mem)));
            }
        }
        if sample.telemetry_completeness == TelemetryCompleteness::Full
            && let Some(swap) = sample.peak_swap_bytes
        {
            swap_values.push(swap);
        }
    }

    let mem_sample_count = mem_values.len();
    let quantile = if mem_sample_count < 5 { 0.90 } else { 0.95 };
    let peak_commit_bytes = quantile_u64(&mut mem_values, quantile)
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
        mem_sample_count,
        peak_commit_bytes,
        p95_peak_swap_bytes,
        single_point_ref_cores: ref_cores,
        is_calibrated,
        base_mem_bytes,
        mem_per_core_bytes,
    }
}

/// Picks `ref_cores` from the window's memory observations: the core count of the peak memory
/// sample (preferring the smaller core count on ties so memory per core is never under-estimated).
fn single_point_ref_cores(mem_points: &[(u16, u64)]) -> Option<u16> {
    mem_points
        .iter()
        .copied()
        .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
        .map(|(c, _)| c.max(1))
}

struct ParallelismAggregate {
    peak_active_cores: Option<f64>,
    max_useful_cores: Option<u16>,
    max_tested_cores: Option<u16>,
    oversubscription_max: Option<f64>,
    is_oversubscriber: bool,
}

fn aggregate_parallelism(window: &[&BuildSample], host_threads: u16) -> ParallelismAggregate {
    let mut long_peaks: Vec<(u16, f64, bool)> = Vec::new();
    let mut short_peaks: Vec<f64> = Vec::new();
    let mut non_saturated_peaks: Vec<f64> = Vec::new();
    let mut highest_saturated_c: Option<u16> = None;
    let mut highest_non_saturated_c: Option<u16> = None;
    let mut max_tested_cores: Option<u16> = None;
    let mut oversubscription_max: Option<f64> = None;
    let mut is_oversubscriber = false;

    for sample in window {
        let is_full = sample.telemetry_completeness == TelemetryCompleteness::Full;
        let valid_wall = sample.wall_sec.is_finite() && sample.wall_sec >= 5.0;
        let effective_peak = if is_full && valid_wall {
            sample_effective_peak_cores(sample)
        } else {
            None
        };

        if is_full && let Some(pids) = sample.peak_pids {
            let assigned = u32::from(sample.assigned_cores.max(1));
            let sample_host_t = sample.host_threads.unwrap_or(host_threads).max(1);
            let ratio = f64::from(pids) / f64::from(assigned);
            oversubscription_max = Some(oversubscription_max.map_or(ratio, |cur| cur.max(ratio)));

            let pids_high = pids > 24.max(4 * assigned);
            let par_exceeds = effective_peak.is_some_and(|p| p > 1.35 * f64::from(assigned));
            let thread_storm = f64::from(pids) >= 0.85 * f64::from(sample_host_t)
                && sample.assigned_cores <= sample_host_t / 2;
            if pids_high && (par_exceeds || thread_storm) {
                is_oversubscriber = true;
            }
        }

        if !sample.succeeded || !is_full {
            continue;
        }

        if !valid_wall {
            if let Some(peak) = sample
                .peak_active_cores
                .filter(|v| v.is_finite() && *v >= 0.0)
            {
                short_peaks.push(peak);
            }
            continue;
        }

        max_tested_cores = Some(
            max_tested_cores.map_or(sample.assigned_cores, |cur| cur.max(sample.assigned_cores)),
        );

        let measured_peak = sample
            .peak_active_cores
            .filter(|v| v.is_finite() && *v >= 0.0);
        let saturated = sample_is_saturated(sample);
        if let Some(peak) = effective_peak {
            long_peaks.push((sample.assigned_cores, peak, saturated));
            if !is_contended(sample) && sample.assigned_cores >= 4 {
                if saturated {
                    highest_saturated_c = Some(
                        highest_saturated_c
                            .map_or(sample.assigned_cores, |cur| cur.max(sample.assigned_cores)),
                    );
                } else if let Some(measured) = measured_peak {
                    // Only infer `max_useful_cores` from a measured 2-second peak; when
                    // `peak_active_cores` is `None`, fallback average parallelism is only a lower
                    // bound and cannot bound bimodal builds (e.g. parallel compile + serial
                    // LTO/link).
                    non_saturated_peaks.push(measured);
                    highest_non_saturated_c = Some(
                        highest_non_saturated_c
                            .map_or(sample.assigned_cores, |cur| cur.max(sample.assigned_cores)),
                    );
                }
            }
        }
    }

    // Prefer `assigned_cores >= 4` samples when summarizing peak active cores, ignoring samples
    // that saturated a strictly lower core count than `max_tested_cores` so a lower-core run
    // never drags down a package proven to scale higher.
    let mut high_core_peaks: Vec<f64> = long_peaks
        .iter()
        .filter(|&&(c, _, sat)| c >= 4 && !(sat && max_tested_cores.is_some_and(|m| c < m)))
        .map(|&(_, peak, _)| peak)
        .collect();
    let peak_active_cores = if !high_core_peaks.is_empty() {
        quantile_f64(&mut high_core_peaks, 0.75)
    } else if !long_peaks.is_empty() {
        let mut all_long: Vec<f64> = long_peaks.iter().map(|&(_, peak, _)| peak).collect();
        quantile_f64(&mut all_long, 0.75)
    } else {
        quantile_f64(&mut short_peaks, 0.75)
    };

    let max_useful_cores = if is_oversubscriber {
        None
    } else if let Some(high_non_sat) = highest_non_saturated_c {
        if highest_saturated_c.is_some_and(|sat_c| sat_c >= high_non_sat) {
            None
        } else {
            quantile_f64(&mut non_saturated_peaks, 0.75).map(|p75| {
                (1.25 * p75)
                    .ceil()
                    .clamp(1.0, f64::from(high_non_sat.max(1))) as u16
            })
        }
    } else {
        None
    };

    ParallelismAggregate {
        peak_active_cores,
        max_useful_cores,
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
    mem_sample_count: usize,
    confidence: f64,
    serial_sec: f64,
    parallel_work_sec: f64,
    peak_active_cores: Option<f64>,
    max_tested_cores: Option<u16>,
    is_oversubscriber: bool,
    observed_pgo: bool,
    flaky_rate: f64,
    confirmed_flaky_passes: usize,
    consecutive_clean_passes: u32,
}

fn derive_mode_with_hysteresis(
    mode_inputs: &ModeInputs<'_>,
    prev: Option<&PkgProfile>,
    now_unix: i64,
) -> (Option<ScheduleMode>, u32, Option<i64>) {
    if mode_inputs.sample_count == 0 {
        return (
            prev.and_then(|p| p.observed_mode),
            prev.map_or(0, |p| p.builds_since_mode_change),
            prev.and_then(|p| p.last_mode_change_at),
        );
    }

    let prev_mode = prev.and_then(|p| p.observed_mode);
    let prev_builds_since = prev.map_or(0, |p| p.builds_since_mode_change);
    let prev_changed_at = prev.and_then(|p| p.last_mode_change_at);

    let candidate = raw_empirical_mode(mode_inputs, prev_mode);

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

    if cooldown_met && target_sample_gate_met(old, candidate, mode_inputs) {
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
    mode_inputs: &ModeInputs<'_>,
) -> bool {
    match (old, candidate) {
        // Fast <200ms (`WallOnly`/`LogOnly`) packages can exit `Flaky` once clean streak is met
        // without requiring full cgroup memory samples.
        (ScheduleMode::Flaky, ScheduleMode::Parallel) => mode_inputs.consecutive_clean_passes >= 5,
        (_, ScheduleMode::Serial) => {
            mode_inputs.mem_sample_count >= 3 && mode_inputs.confidence >= 0.70
        }
        _ => {
            mode_inputs.sample_count >= 3
                && (mode_inputs.mem_sample_count >= 3 || mode_inputs.consecutive_clean_passes >= 5)
        }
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
fn raw_empirical_mode(
    mode_inputs: &ModeInputs<'_>,
    prev_mode: Option<ScheduleMode>,
) -> ScheduleMode {
    if mode_inputs.pkg_key.as_str().starts_with("fod:") {
        return ScheduleMode::Fetch;
    }
    if mode_inputs.observed_pgo {
        return ScheduleMode::Exclusive;
    }

    let flaky_enter = mode_inputs.flaky_rate >= 0.25 && mode_inputs.confirmed_flaky_passes >= 1;
    let flaky_stay = prev_mode == Some(ScheduleMode::Flaky)
        && !(mode_inputs.flaky_rate < 0.10 && mode_inputs.consecutive_clean_passes >= 5);
    if flaky_enter || flaky_stay {
        return ScheduleMode::Flaky;
    }

    let wall_at_1c = mode_inputs.serial_sec + mode_inputs.parallel_work_sec;
    let serial_enter = mode_inputs.mem_sample_count >= 3
        && wall_at_1c >= 15.0
        && mode_inputs.max_tested_cores.is_some_and(|c| c >= 4)
        && mode_inputs.peak_active_cores.is_some_and(|p| p < 1.35)
        && !mode_inputs.is_oversubscriber;
    let serial_stay = prev_mode == Some(ScheduleMode::Serial)
        && mode_inputs.peak_active_cores.is_none_or(|p| p <= 1.85)
        && !mode_inputs.is_oversubscriber;
    if serial_enter || serial_stay {
        return ScheduleMode::Serial;
    }

    ScheduleMode::Parallel
}

fn is_contended(sample: &BuildSample) -> bool {
    sample.concurrent_jobs_max > 2
        || matches!(
            sample.pressure_band_at_start,
            PressureBand::Yellow | PressureBand::Red | PressureBand::Critical
        )
}

fn aggregate_timing(
    timing_window: &[&BuildSample],
    prev: Option<&PkgProfile>,
    fallback_parallel_fraction: f64,
) -> (f64, f64) {
    let mut ewma: Option<(f64, f64)> = None;
    for sample in timing_window
        .iter()
        .filter(|s| s.succeeded && s.wall_sec.is_finite() && s.wall_sec > 0.0)
    {
        let (s_est, w_est) = estimate_sample_timing(sample, fallback_parallel_fraction);
        ewma = Some(match ewma {
            None => (s_est, w_est),
            Some((cur_s, cur_w)) => {
                let alpha = if is_contended(sample) {
                    EWMA_ALPHA * 0.5
                } else {
                    EWMA_ALPHA
                };
                (
                    alpha * s_est + (1.0 - alpha) * cur_s,
                    alpha * w_est + (1.0 - alpha) * cur_w,
                )
            }
        });
    }
    if let Some((s, w)) = ewma {
        return (s, w);
    }
    if let Some(p) = prev
        && p.serial_sec.is_finite()
        && p.parallel_work_sec.is_finite()
        && p.serial_sec >= 0.0
        && p.parallel_work_sec >= 0.0
        && (p.serial_sec + p.parallel_work_sec) > 0.0
    {
        return (p.serial_sec, p.parallel_work_sec);
    }
    let mut sum_s = 0.0;
    let mut sum_w = 0.0;
    let mut count = 0usize;
    for sample in timing_window {
        if sample.wall_sec.is_finite() && sample.wall_sec > 0.0 {
            let (s_est, w_est) = estimate_sample_timing(sample, fallback_parallel_fraction);
            sum_s += s_est;
            sum_w += w_est;
            count += 1;
        }
    }
    if count == 0 {
        (0.0, 0.0)
    } else {
        (sum_s / count as f64, sum_w / count as f64)
    }
}

fn effective_sample_mem_bytes(sample: &BuildSample) -> Option<u64> {
    if sample.oom_killed {
        let observed = sample
            .peak_total_mem_bytes
            .into_iter()
            .chain(sample.cgroup_memory_peak_bytes)
            .max()?;
        return Some(((observed as f64) * OOM_MEM_INFLATION_FACTOR).round() as u64);
    }
    if sample.telemetry_completeness != TelemetryCompleteness::Full {
        return None;
    }
    sample.peak_total_mem_bytes
}

fn sample_cpu_total_sec(sample: &BuildSample) -> Option<f64> {
    let user = sample.cpu_user_sec.filter(|v| v.is_finite() && *v >= 0.0);
    let sys = sample.cpu_sys_sec.filter(|v| v.is_finite() && *v >= 0.0);
    match (user, sys) {
        (Some(u), Some(s)) => Some(u + s),
        (Some(u), None) => Some(u),
        (None, Some(s)) => Some(s),
        (None, None) => None,
    }
}

/// Computes fallback build parallelism as `max(build_phase_parallelism, total_cpu / wall_sec)`
/// across all recognized build/compile phases so samples without a measured `peak_active_cores`
/// still reflect parallel work in `installPhase` or `*CheckPhase`.
fn sample_build_parallelism(sample: &BuildSample) -> Option<f64> {
    if !sample.wall_sec.is_finite() || sample.wall_sec <= 0.0 {
        return None;
    }
    let overall_par = sample_cpu_total_sec(sample).map(|cpu| cpu / sample.wall_sec);
    let build_phase_par = sample
        .build_phase_cpu_sec
        .filter(|cpu| cpu.is_finite() && *cpu >= 0.0)
        .and_then(|build_cpu| {
            let phases =
                serde_json::from_str::<BTreeMap<String, f64>>(&sample.phase_durations_json).ok()?;
            let build_sec: f64 = phases
                .iter()
                .filter(|(name, dur)| {
                    is_build_phase(Some(name.as_str())) && dur.is_finite() && **dur > 0.0
                })
                .map(|(_, dur)| *dur)
                .sum();
            (build_sec >= 1.0).then_some(build_cpu / build_sec)
        });

    match (build_phase_par, overall_par) {
        (Some(build_par), Some(total_par)) => Some(build_par.max(total_par)),
        (Some(build_par), None) => Some(build_par),
        (None, Some(total_par)) => Some(total_par),
        (None, None) => None,
    }
}

/// Linear-interpolated quantile on `values` (sorts in place) so P90 (`n < 5`) and P95 (`n >= 5`)
/// remain distinct across the 12-sample rolling window.
fn quantile_u64(values: &mut [u64], quantile: f64) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let pos = quantile.clamp(0.0, 1.0) * (values.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        Some(values[lo])
    } else {
        let frac = pos - lo as f64;
        let val = values[lo] as f64 * (1.0 - frac) + values[hi] as f64 * frac;
        Some(val.round() as u64)
    }
}

fn quantile_f64(values: &mut [f64], quantile: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|a, b| a.total_cmp(b));
    let pos = quantile.clamp(0.0, 1.0) * (values.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    if lo == hi {
        Some(values[lo])
    } else {
        let frac = pos - lo as f64;
        Some(values[lo] * (1.0 - frac) + values[hi] * frac)
    }
}

fn median_f64(values: &mut [f64]) -> Option<f64> {
    quantile_f64(values, 0.5)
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
            started_ms: None,
            finished_ms: None,
            phase_timeline_json: None,
            log_path: None,
            peak_active_cores: Some(f64::from(cores) * 0.90),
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
    fn estimate_sample_timing_inverts_full_cpu_and_normalizes_log_only() {
        // Parallel installPhase (e.g. eigen: c=18, wall=175.1s, cpu=1947.8s) captured via whole-build inversion.
        let mut eigen = make_sample(1, 18, 175.1, 8);
        eigen.cpu_user_sec = Some(1900.0);
        eigen.cpu_sys_sec = Some(47.8);
        eigen.phase_durations_json =
            r#"{"buildPhase":65.1,"installPhase":103.1,"fixupPhase":6.9}"#.into();
        let (s, w) =
            estimate_sample_timing(&eigen, BuildKind::Standard.default_parallel_fraction());
        assert!((s + w / 18.0 - 175.1).abs() < 1e-9);
        assert!((s - 70.82).abs() < 0.1);
        assert!((w - 1876.98).abs() < 0.2);

        // Overshooting CPU counters clamp cleanly so T(c) == wall holds identically with 5% serial floor.
        let mut overshoot = make_sample(2, 8, 100.0, 4);
        overshoot.cpu_user_sec = Some(900.0);
        overshoot.cpu_sys_sec = Some(50.0);
        let (so, wo) = estimate_sample_timing(&overshoot, 0.80);
        assert!((so - 5.0).abs() < 1e-9);
        assert!((wo - 760.0).abs() < 1e-9);
        assert!((so + wo / 8.0 - 100.0).abs() < 1e-9);

        // Near-serial build at c=10 (wall=50.5s, cpu=52.9s) yields tiny parallel work.
        let mut serial_like = make_sample(3, 10, 50.5, 1);
        serial_like.cpu_user_sec = Some(50.9);
        serial_like.cpu_sys_sec = Some(2.0);
        let (ss, ws) = estimate_sample_timing(&serial_like, 0.80);
        assert!((ss + ws / 10.0 - 50.5).abs() < 1e-9);
        assert!(ss > 50.0);
        assert!(ws < 3.0);

        // LogOnly sample bounds serial fraction using ONLY strictly serial phases, never installPhase/checkPhase.
        let mut log_only = make_sample(4, 8, 60.0, 0);
        log_only.telemetry_completeness = TelemetryCompleteness::LogOnly;
        log_only.cpu_user_sec = None;
        log_only.cpu_sys_sec = None;
        log_only.peak_active_cores = None;
        log_only.phase_durations_json =
            r#"{"unpackPhase":5.0,"installPhase":30.0,"installCheckPhase":20.0,"fixupPhase":5.0}"#
                .into();
        let (sl, wl) = estimate_sample_timing(&log_only, 0.80);
        assert!((sl + wl / 8.0 - 60.0).abs() < 1e-9);
        // Only unpack+fixup (10/60 = 16.7%) are strictly serial, so p_est stays 0.80 (parallel_ratio = 5.0).
        assert!(((1.0 + wl / sl) - 5.0).abs() < 1e-6);

        // Long strictly serial configurePhase tightens parallel fraction cleanly.
        log_only.phase_durations_json =
            r#"{"unpackPhase":10.0,"configurePhase":35.0,"buildPhase":15.0}"#.into();
        let (sl2, wl2) = estimate_sample_timing(&log_only, 0.80);
        assert!((sl2 + wl2 / 8.0 - 60.0).abs() < 1e-9);
        // 45/60 = 0.75 strictly serial => p_est = min(0.80, 0.25) = 0.25.
        assert!((wl2 / (sl2 + wl2) - 0.25).abs() < 1e-6);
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
        assert!((prof.est_wall_sec_at(8) - 60.0).abs() < 1e-6);

        assert_eq!(
            predict_mem_bytes(Some(&prof), BuildKind::Standard, 8),
            10 * GIB
        );
        assert_eq!(
            predict_mem_bytes(Some(&prof), BuildKind::Standard, 16),
            15 * GIB
        );
        assert_eq!(
            predict_mem_bytes(Some(&prof), BuildKind::Standard, 1),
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
            predict_mem_bytes(Some(&prof_after), BuildKind::Standard, 8),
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
            predict_mem_bytes(Some(&prof2), BuildKind::Standard, 12),
            14 * GIB
        );
    }

    #[test]
    fn oom_inflates_memory_and_records_host_mem_without_host_locking_mode() {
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
    fn garbage_in_filtering_wrapper_collisions_and_oversubscriber_detection() {
        let key = PkgKey::from("pkg");
        let s1 = make_sample(1, 8, 100.0, 4);
        let mut s2 = make_sample(2, 8, 200.0, 99);
        s2.telemetry_completeness = TelemetryCompleteness::WallOnly;
        s2.peak_active_cores = None;
        let mut s3 = make_sample(3, 8, 5.0, 4);
        s3.succeeded = false;

        let prof = aggregate_profile(&key, &[s1, s2, s3], None, 32, 1_700_000_900);
        assert_eq!(prof.peak_commit_bytes, Some(4 * GIB));
        assert!((prof.est_wall_sec_at(8) - 135.0).abs() < 1e-6);

        // Sub-second unphased wrapper collision must be excluded when real phased builds exist.
        let real = make_sample(10, 8, 90.0, 4);
        let mut wrapper = make_sample(11, 1, 0.1, 0);
        wrapper.telemetry_completeness = TelemetryCompleteness::WallOnly;
        wrapper.phase_durations_json = "{}".into();
        wrapper.peak_total_mem_bytes = None;
        wrapper.peak_active_cores = None;
        let prof_clean = aggregate_profile(
            &PkgKey::from("obsidian"),
            &[real, wrapper],
            None,
            32,
            1_700_001_000,
        );
        assert!((prof_clean.est_wall_sec_at(8) - 90.0).abs() < 1e-6);

        // Package whose samples are all genuinely sub-second still keeps its sub-second timing.
        let mut tiny = make_sample(12, 1, 0.2, 0);
        tiny.telemetry_completeness = TelemetryCompleteness::WallOnly;
        tiny.phase_durations_json = "{}".into();
        tiny.peak_total_mem_bytes = None;
        tiny.peak_active_cores = None;
        let prof_tiny =
            aggregate_profile(&PkgKey::from("tiny-etc"), &[tiny], None, 32, 1_700_001_100);
        assert!((prof_tiny.est_wall_sec_at(1) - 0.2).abs() < 1e-6);

        let mut normal = make_sample(1, 8, 60.0, 4);
        normal.peak_pids = Some(24);
        normal.peak_active_cores = Some(7.5);
        assert!(
            !aggregate_profile(&PkgKey::from("cpp"), &[normal], None, 32, 1_700_000_500)
                .is_oversubscriber
        );

        let mut lld = make_sample(2, 8, 60.0, 10);
        lld.peak_pids = Some(36);
        lld.peak_active_cores = Some(14.0);
        let prof_lld = aggregate_profile(&PkgKey::from("lld"), &[lld], None, 32, 1_700_000_600);
        assert!(prof_lld.is_oversubscriber);
        assert_eq!(prof_lld.observed_mode, Some(ScheduleMode::Parallel));
    }

    #[test]
    fn saturation_and_max_useful_cores_and_reprobe_rules() {
        let key = PkgKey::from("mid-scale");

        // Uncontended non-saturated samples at c=16 peaking around 6.0c => max_useful_cores = ceil(1.25 * 6.0) = 8.
        let mut samples = Vec::new();
        for i in 1..=3 {
            let mut s = make_sample(i, 16, 60.0, 4);
            s.peak_active_cores = Some(5.8 + 0.2 * i as f64); // 6.0, 6.2, 6.4 => p75 = 6.3
            samples.push(s);
        }
        let prof = aggregate_profile(&key, &samples, None, 32, 1_700_000_500);
        assert_eq!(prof.max_useful_cores, Some(8));
        assert!(!should_reprobe_parallelism(&prof, &samples));

        // If an uncontended sample saturates at c >= highest_non_saturated_c (16 >= 16), cap clears to None.
        let mut sat_16 = make_sample(4, 16, 50.0, 4);
        sat_16.peak_active_cores = Some(14.5); // >= 0.85 * 16 = 13.6
        let mut with_sat = samples.clone();
        with_sat.push(sat_16);
        let prof_uncapped = aggregate_profile(&key, &with_sat, Some(&prof), 32, 1_700_000_600);
        assert_eq!(prof_uncapped.max_useful_cores, None);

        // If newest 3 samples all saturate max_useful_cores (8c), trigger re-probe!
        let mut with_3_sat_at_cap = samples;
        for i in 4..=6 {
            let mut s = make_sample(i, 8, 55.0, 4);
            s.peak_active_cores = Some(7.2); // >= 0.85 * 8 = 6.8
            with_3_sat_at_cap.push(s);
        }
        let prof_capped =
            aggregate_profile(&key, &with_3_sat_at_cap, Some(&prof), 32, 1_700_000_700);
        assert_eq!(prof_capped.max_useful_cores, Some(8));
        assert!(should_reprobe_parallelism(&prof_capped, &with_3_sat_at_cap));

        // Contended non-saturated samples must NOT falsely impose max_useful_cores.
        let mut contended = make_sample(1, 16, 80.0, 4);
        contended.concurrent_jobs_max = 4;
        contended.peak_active_cores = Some(3.0);
        let prof_contended =
            aggregate_profile(&PkgKey::from("cont"), &[contended], None, 32, 1_700_000_800);
        assert_eq!(prof_contended.max_useful_cores, None);

        // Fallback saturation check when peak_active_cores is None.
        let mut migrated_sat = make_sample(1, 16, 100.0, 4);
        migrated_sat.peak_active_cores = None;
        migrated_sat.build_phase_cpu_sec = Some(1200.0); // 12.0 >= 0.70 * 16 (11.2)
        assert!(sample_is_saturated(&migrated_sat));
        migrated_sat.build_phase_cpu_sec = Some(600.0);
        migrated_sat.cpu_user_sec = Some(550.0);
        migrated_sat.cpu_sys_sec = Some(50.0); // 6.0 < 11.2
        assert!(!sample_is_saturated(&migrated_sat));

        // Unmeasured bimodal sample (peak_active_cores = None, c=32, avg_par=11.24) must NOT
        // infer `max_useful_cores`, while preserving summary `peak_active_cores` as a lower bound.
        let mut legacy_bimodal = make_sample(10, 32, 1000.0, 12);
        legacy_bimodal.peak_active_cores = None;
        legacy_bimodal.cpu_user_sec = Some(10_800.0);
        legacy_bimodal.cpu_sys_sec = Some(440.0);
        legacy_bimodal.build_phase_cpu_sec = Some(11_240.0);
        let prof_legacy = aggregate_profile(
            &PkgKey::from("bimodal-v2"),
            &[legacy_bimodal],
            None,
            32,
            1_700_000_900,
        );
        assert_eq!(prof_legacy.max_useful_cores, None);
        assert!((prof_legacy.peak_active_cores.unwrap() - 11.24).abs() < 1e-6);

        // Sample with measured peak_active_cores = Some(4.2) at 16c infers `ceil(1.25 * 4.2) = 6`.
        let mut measured_v3 = make_sample(11, 16, 120.0, 4);
        measured_v3.peak_active_cores = Some(4.2);
        let prof_measured = aggregate_profile(
            &PkgKey::from("capped-v3"),
            &[measured_v3],
            None,
            32,
            1_700_000_950,
        );
        assert_eq!(prof_measured.max_useful_cores, Some(6));
    }

    #[test]
    fn asymmetric_mode_promotion_demotion_serial_reprobe_and_flaky_recovery() {
        // Immediate promotion to Serial at n=3 from initial Parallel default (no cooldown trap).
        let serial_key = PkgKey::from("serial-tool");
        let mut sc_samples = Vec::new();
        let mut prev: Option<PkgProfile> = None;
        for i in 1..=3 {
            let mut s = make_sample(i, 8, 40.0, 1);
            s.cpu_user_sec = Some(38.0);
            s.cpu_sys_sec = Some(2.0);
            s.build_phase_cpu_sec = Some(40.0);
            s.peak_active_cores = Some(1.05);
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
        assert!(!should_reprobe_parallelism(&p_serial, &sc_samples));

        // 8 clean 1c builds after Serial promotion trigger a one-off 4c re-probe.
        let mut serial_history = sc_samples.clone();
        for i in 4..=10 {
            let mut s = make_sample(i, 1, 40.0, 1);
            s.assigned_mode = ScheduleMode::Serial;
            s.cpu_user_sec = Some(39.0);
            s.cpu_sys_sec = Some(1.0);
            s.peak_active_cores = Some(1.0);
            serial_history.push(s);
        }
        assert!(!should_reprobe_parallelism(&p_serial, &serial_history));
        let mut eighth = make_sample(11, 1, 40.0, 1);
        eighth.assigned_mode = ScheduleMode::Serial;
        eighth.peak_active_cores = Some(1.0);
        serial_history.push(eighth);
        assert!(should_reprobe_parallelism(&p_serial, &serial_history));

        // Once the 4c re-probe executes, the clean counter resets so it does not loop.
        let mut reprobed = make_sample(12, 4, 40.0, 1);
        reprobed.peak_active_cores = Some(1.05);
        serial_history.push(reprobed);
        assert!(!should_reprobe_parallelism(&p_serial, &serial_history));

        // A 2x wall jump on a 1c Serial build also triggers re-probe immediately.
        let mut wall_jump_samples = sc_samples;
        let mut jumped = make_sample(4, 1, 85.0, 1);
        jumped.assigned_mode = ScheduleMode::Serial;
        jumped.peak_active_cores = Some(1.0);
        wall_jump_samples.push(jumped);
        assert!(should_reprobe_parallelism(&p_serial, &wall_jump_samples));

        // Demotion from Serial -> Parallel requires 3-build cooldown and > 1.85 peak active cores.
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
        s_flaky.peak_active_cores = None;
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
            clean.peak_active_cores = None;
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
        assert!((p_contended.est_wall_sec_at(8) - 117.5).abs() < 1e-6);
    }

    #[test]
    fn broadened_build_phase_strictly_serial_phases_and_oom_margin_decay() {
        for valid in [
            "buildPhase",
            "build",
            "compilePhase",
            "cargoBuildPhase",
            "pypaBuildPhase",
            "cmakeBuildPhase",
            "customCompilePhase",
        ] {
            assert!(is_build_phase(Some(valid)), "expected true for {valid}");
        }
        for invalid in [
            "preBuild",
            "postBuild",
            "preBuildPhase",
            "postBuildPhase",
            "preCompilePhase",
            "postCompilePhase",
            "installPhase",
            "fixupPhase",
            "checkPhase",
        ] {
            assert!(
                !is_build_phase(Some(invalid)),
                "expected false for {invalid}"
            );
        }
        assert!(!is_build_phase(None));

        for serial in [
            "unpackPhase",
            "patchPhase",
            "updateAutotoolsGnuConfigScriptsPhase",
            "configurePhase",
            "fixupPhase",
            "distPhase",
            "stripPhase",
            "pythonOutputDistPhase",
        ] {
            assert!(
                is_strictly_serial_phase(serial),
                "expected serial phase {serial}"
            );
        }
        for maybe_parallel in [
            "buildPhase",
            "installPhase",
            "checkPhase",
            "installCheckPhase",
            "pytestCheckPhase",
        ] {
            assert!(
                !is_strictly_serial_phase(maybe_parallel),
                "must not hardcode {maybe_parallel} as serial"
            );
        }

        // Heavy parallel installPhase fallback parallelism uses max(build_par, total_cpu / wall_sec).
        let mut heavy_install = make_sample(1, 18, 175.1, 12);
        heavy_install.peak_active_cores = None;
        heavy_install.phase_durations_json =
            r#"{"buildPhase":65.1,"installPhase":103.1,"fixupPhase":6.9}"#.into();
        heavy_install.build_phase_cpu_sec = Some(441.0);
        heavy_install.cpu_user_sec = Some(1900.0);
        heavy_install.cpu_sys_sec = Some(47.0);
        let par = sample_effective_peak_cores(&heavy_install).unwrap();
        assert!(
            (par - (1947.0 / 175.1)).abs() < 1e-6,
            "expected overall parallelism ~11.12x, got {par}"
        );

        // Non-finite wall_sec / CPU inputs are safely ignored instead of producing NaN/Inf.
        let mut bad_sample = make_sample(3, 8, f64::NAN, 4);
        bad_sample.peak_active_cores = None;
        assert_eq!(sample_effective_peak_cores(&bad_sample), None);
        assert_eq!(estimate_sample_timing(&bad_sample, 0.80), (0.0, 0.0));
        bad_sample.wall_sec = 0.0;
        assert_eq!(sample_effective_peak_cores(&bad_sample), None);
        assert_eq!(estimate_sample_timing(&bad_sample, 0.80), (0.0, 0.0));

        // OOM admission margin decays after >= 5 clean passes with oom_rate < 0.15.
        let mut oom_prof = aggregate_profile(
            &PkgKey::from("decay"),
            &[
                make_sample(1, 8, 60.0, 4),
                make_sample(2, 8, 60.0, 4),
                make_sample(3, 8, 60.0, 4),
            ],
            None,
            32,
            1_700_000_500,
        );
        oom_prof.last_oom_cores = Some(16);
        oom_prof.oom_rate = 0.10;
        oom_prof.consecutive_clean_passes = 4;
        assert!((admission_margin_factor(Some(&oom_prof)) - 1.35).abs() < 1e-9);
        oom_prof.consecutive_clean_passes = 5;
        assert!((admission_margin_factor(Some(&oom_prof)) - 1.15).abs() < 1e-9);
        // Chronic OOMer (oom_rate >= 0.15) retains 1.35x margin even after 5 clean passes.
        oom_prof.oom_rate = 0.20;
        assert!((admission_margin_factor(Some(&oom_prof)) - 1.35).abs() < 1e-9);
    }

    #[test]
    fn wrapper_collision_excluded_from_memory_calibration_and_confidence() {
        let key = PkgKey::from("app");
        let real_build = make_sample(1, 8, 120.0, 8);
        let mut wrapper_row = make_sample(2, 1, 0.4, 1);
        wrapper_row.phase_durations_json = "{}".into();
        wrapper_row.peak_anon_commit_bytes = Some(32 * MIB);
        wrapper_row.peak_total_mem_bytes = Some(32 * MIB);
        wrapper_row.cgroup_memory_peak_bytes = Some(32 * MIB);

        let prof = aggregate_profile(&key, &[real_build, wrapper_row], None, 32, 1_700_000_500);
        assert!(
            !prof.is_calibrated,
            "sub-second 1c wrapper must not calibrate a bogus memory slope against an 8c build"
        );
        assert_eq!(prof.single_point_ref_cores, Some(8));
        assert!(
            (prof.confidence - profile_confidence(1)).abs() < 1e-9,
            "wrapper collision must not inflate memory sample confidence"
        );
    }

    #[test]
    fn environmental_abort_samples_do_not_pollute_profile_aggregation_or_clean_streaks() {
        let key = PkgKey::from("libreoffice-wrapped");
        let ok1 = make_sample(1, 8, 60.0, 4);
        let mut gc_abort = make_sample(2, 8, 0.2, 0);
        gc_abort.succeeded = false;
        gc_abort.exit_code = 1;
        gc_abort.failure_class = Some(FailureClass::StorePathMissing);
        gc_abort.telemetry_completeness = TelemetryCompleteness::LogOnly;
        gc_abort.peak_total_mem_bytes = None;
        gc_abort.peak_anon_commit_bytes = None;

        let mut enospc = make_sample(3, 8, 12.0, 4);
        enospc.succeeded = false;
        enospc.exit_code = 1;
        enospc.failure_class = Some(FailureClass::DiskFull);

        let ok2 = make_sample(4, 8, 62.0, 4);

        let prof = aggregate_profile(&key, &[ok1, gc_abort, enospc, ok2], None, 32, 1_700_000_900);
        assert_eq!(prof.sample_count, 2);
        assert_eq!(prof.consecutive_clean_passes, 2);
        assert_eq!(prof.oom_rate, 0.0);
        assert_eq!(prof.flaky_rate, 0.0);
    }
}
