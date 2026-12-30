//! Run-to-run diff comparison over recorded `runs`, `build_samples`, and `run_telemetry`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::profiler::replay::load_run_dag_sidecar;
use crate::store::Store;
use crate::types::{
    ActivateAction, BuildSample, DrvPath, PkgKey, RunOutcome, RunRecord, RunTelemetrySample,
};
use crate::ui::{format_bytes, format_duration, truncate_chars};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetricAvgPeak {
    pub avg: f64,
    pub peak: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunSummary {
    pub run_id: i64,
    pub flake_ref: String,
    pub action: ActivateAction,
    pub outcome: RunOutcome,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub elapsed_sec: f64,
    pub realized: usize,
    pub cached: Option<usize>,
    pub failed: usize,
    pub pruned: Option<usize>,
    pub sample_count: usize,
    pub retry_samples: usize,
    pub preempted_samples: usize,
    pub telemetry_samples: usize,
    pub mean_concurrency: Option<f64>,
    pub peak_concurrency: Option<u16>,
    pub mean_active_cores: Option<f64>,
    pub peak_active_cores: Option<f64>,
    pub peak_ram_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub min_mem_avail_bytes: Option<u64>,
    pub psi_mem_some10: Option<MetricAvgPeak>,
    pub psi_mem_full10: Option<MetricAvgPeak>,
    pub psi_io_full10: Option<MetricAvgPeak>,
    pub psi_cpu_some10: Option<MetricAvgPeak>,
    pub user_psi_cpu_some10: Option<MetricAvgPeak>,
    pub non_build_busy_cores: Option<MetricAvgPeak>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PkgDiffRow {
    pub pkg_key: PkgKey,
    pub wall_a_sec: f64,
    pub wall_b_sec: f64,
    pub wall_delta_sec: f64,
    pub wall_delta_pct: Option<f64>,
    pub cores_a: u16,
    pub cores_b: u16,
    pub mem_a_bytes: Option<u64>,
    pub mem_b_bytes: Option<u64>,
    pub mem_delta_bytes: Option<i64>,
    pub mem_delta_pct: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunDiffReport {
    pub run_a: RunSummary,
    pub run_b: RunSummary,
    pub elapsed_delta_sec: f64,
    pub elapsed_delta_pct: Option<f64>,
    pub common_packages: usize,
    pub only_in_a: usize,
    pub only_in_b: usize,
    pub duration_regressions: Vec<PkgDiffRow>,
    pub duration_improvements: Vec<PkgDiffRow>,
    pub memory_regressions: Vec<PkgDiffRow>,
    pub memory_improvements: Vec<PkgDiffRow>,
}

pub fn resolve_run_pair(store: &Store, run_a: i64, run_b: Option<i64>) -> Result<(i64, i64)> {
    let resolved_b = match run_b {
        Some(id) => id,
        None => {
            store
                .get_latest_run()?
                .context("no runs recorded in state database")?
                .run_id
        }
    };
    if run_a == resolved_b {
        bail!("cannot diff run #{run_a} against itself");
    }
    Ok((run_a, resolved_b))
}

pub fn compute_run_diff(
    store: &Store,
    state_dir: Option<&Path>,
    run_a_id: i64,
    run_b_id: Option<i64>,
    top: usize,
) -> Result<RunDiffReport> {
    let (id_a, id_b) = resolve_run_pair(store, run_a_id, run_b_id)?;

    let rec_a = store
        .get_run(id_a)?
        .with_context(|| format!("run #{id_a} not found"))?;
    let rec_b = store
        .get_run(id_b)?
        .with_context(|| format!("run #{id_b} not found"))?;

    let samples_a = store.list_samples_for_run(id_a)?;
    let samples_b = store.list_samples_for_run(id_b)?;
    let tel_a = store.list_telemetry_for_run(id_a)?;
    let tel_b = store.list_telemetry_for_run(id_b)?;

    let summary_a = summarize_run(&rec_a, &samples_a, &tel_a, state_dir);
    let summary_b = summarize_run(&rec_b, &samples_b, &tel_b, state_dir);

    let elapsed_delta_sec = summary_b.elapsed_sec - summary_a.elapsed_sec;
    let elapsed_delta_pct = pct_delta_f64(summary_a.elapsed_sec, summary_b.elapsed_sec);

    let pkg_a = aggregate_run_packages(&samples_a);
    let pkg_b = aggregate_run_packages(&samples_b);

    let mut common_rows = Vec::new();
    let mut only_in_a = 0usize;
    for (key, a) in &pkg_a {
        if let Some(b) = pkg_b.get(key) {
            let wall_delta_sec = b.wall_sec - a.wall_sec;
            let wall_delta_pct = pct_delta_f64(a.wall_sec, b.wall_sec);
            let mem_delta_bytes = match (a.peak_mem_bytes, b.peak_mem_bytes) {
                (Some(ma), Some(mb)) => i64::try_from(mb as i128 - ma as i128).ok(),
                _ => None,
            };
            let mem_delta_pct = match (a.peak_mem_bytes, b.peak_mem_bytes) {
                (Some(ma), Some(mb)) if ma > 0 => Some((mb as f64 - ma as f64) / ma as f64 * 100.0),
                _ => None,
            };
            common_rows.push(PkgDiffRow {
                pkg_key: key.clone(),
                wall_a_sec: a.wall_sec,
                wall_b_sec: b.wall_sec,
                wall_delta_sec,
                wall_delta_pct,
                cores_a: a.assigned_cores,
                cores_b: b.assigned_cores,
                mem_a_bytes: a.peak_mem_bytes,
                mem_b_bytes: b.peak_mem_bytes,
                mem_delta_bytes,
                mem_delta_pct,
            });
        } else {
            only_in_a += 1;
        }
    }
    let only_in_b = pkg_b.keys().filter(|k| !pkg_a.contains_key(*k)).count();

    let mut duration_regressions: Vec<PkgDiffRow> = common_rows
        .iter()
        .filter(|r| r.wall_delta_sec > 0.0)
        .cloned()
        .collect();
    duration_regressions.sort_by(|a, b| {
        b.wall_delta_sec
            .total_cmp(&a.wall_delta_sec)
            .then_with(|| a.pkg_key.cmp(&b.pkg_key))
    });
    duration_regressions.truncate(top);

    let mut duration_improvements: Vec<PkgDiffRow> = common_rows
        .iter()
        .filter(|r| r.wall_delta_sec < 0.0)
        .cloned()
        .collect();
    duration_improvements.sort_by(|a, b| {
        a.wall_delta_sec
            .total_cmp(&b.wall_delta_sec)
            .then_with(|| a.pkg_key.cmp(&b.pkg_key))
    });
    duration_improvements.truncate(top);

    let mut memory_regressions: Vec<PkgDiffRow> = common_rows
        .iter()
        .filter(|r| r.mem_delta_bytes.is_some_and(|d| d > 0))
        .cloned()
        .collect();
    memory_regressions.sort_by(|a, b| {
        b.mem_delta_bytes
            .unwrap_or(0)
            .cmp(&a.mem_delta_bytes.unwrap_or(0))
            .then_with(|| a.pkg_key.cmp(&b.pkg_key))
    });
    memory_regressions.truncate(top);

    let mut memory_improvements: Vec<PkgDiffRow> = common_rows
        .iter()
        .filter(|r| r.mem_delta_bytes.is_some_and(|d| d < 0))
        .cloned()
        .collect();
    memory_improvements.sort_by(|a, b| {
        a.mem_delta_bytes
            .unwrap_or(0)
            .cmp(&b.mem_delta_bytes.unwrap_or(0))
            .then_with(|| a.pkg_key.cmp(&b.pkg_key))
    });
    memory_improvements.truncate(top);

    Ok(RunDiffReport {
        run_a: summary_a,
        run_b: summary_b,
        elapsed_delta_sec,
        elapsed_delta_pct,
        common_packages: common_rows.len(),
        only_in_a,
        only_in_b,
        duration_regressions,
        duration_improvements,
        memory_regressions,
        memory_improvements,
    })
}

pub fn summarize_run(
    run: &RunRecord,
    samples: &[BuildSample],
    telemetry: &[RunTelemetrySample],
    state_dir: Option<&Path>,
) -> RunSummary {
    let elapsed_sec = compute_elapsed_sec(run, samples, telemetry);

    let mut realized_drvs: BTreeSet<&DrvPath> = BTreeSet::new();
    let mut non_preempted_fail_drvs: BTreeSet<&DrvPath> = BTreeSet::new();
    for s in samples {
        if s.succeeded {
            realized_drvs.insert(&s.drv_path);
        } else if !s.preempted {
            non_preempted_fail_drvs.insert(&s.drv_path);
        }
    }
    let failed_drvs: BTreeSet<DrvPath> = non_preempted_fail_drvs
        .into_iter()
        .filter(|d| !realized_drvs.contains(d))
        .cloned()
        .collect();
    let realized_owned: BTreeSet<DrvPath> = realized_drvs.into_iter().cloned().collect();

    let (cached, pruned) = match state_dir
        .and_then(|dir| load_run_dag_sidecar(dir, run.run_id).ok().flatten())
    {
        Some(sidecar) => {
            let pruned_count = count_pruned_from_sidecar(&sidecar, &realized_owned, &failed_drvs);
            (Some(sidecar.dry_run.to_fetch.len()), Some(pruned_count))
        }
        None => (None, None),
    };

    let sweep = sweep_samples(samples);
    let (mean_concurrency, peak_concurrency, mean_active_cores, peak_active_cores) =
        if !telemetry.is_empty() {
            let n = telemetry.len() as f64;
            let mean_jobs = telemetry
                .iter()
                .map(|t| f64::from(t.active_jobs))
                .sum::<f64>()
                / n;
            let peak_jobs = telemetry
                .iter()
                .map(|t| t.active_jobs)
                .max()
                .unwrap_or(0)
                .max(sweep.peak_jobs);
            let mean_cores = telemetry
                .iter()
                .map(|t| f64::from(t.cores_used))
                .sum::<f64>()
                / n;
            let peak_cores = telemetry
                .iter()
                .map(|t| f64::from(t.cores_used))
                .fold(0.0_f64, f64::max)
                .max(f64::from(sweep.peak_cores));
            (
                Some(mean_jobs),
                Some(peak_jobs),
                Some(mean_cores),
                Some(peak_cores),
            )
        } else if sweep.has_data {
            (
                Some(sweep.mean_jobs),
                Some(sweep.peak_jobs),
                Some(sweep.mean_cores),
                Some(f64::from(sweep.peak_cores)),
            )
        } else {
            (None, None, None, None)
        };

    let peak_ram_bytes = samples.iter().filter_map(|s| s.peak_total_mem_bytes).max();
    let sample_swap = samples.iter().filter_map(|s| s.peak_swap_bytes).max();
    let tel_swap = telemetry
        .iter()
        .map(|t| t.disk_swap_used_bytes.saturating_add(t.zram_used_bytes))
        .max();
    let peak_swap_bytes = match (sample_swap, tel_swap) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let min_mem_avail_bytes = telemetry.iter().map(|t| t.mem_avail_bytes).min();

    RunSummary {
        run_id: run.run_id,
        flake_ref: run.flake_ref.clone(),
        action: run.action,
        outcome: run.outcome,
        started_at: run.started_at,
        finished_at: run.finished_at,
        elapsed_sec,
        realized: realized_owned.len(),
        cached,
        failed: failed_drvs.len(),
        pruned,
        sample_count: samples.len(),
        retry_samples: samples.iter().filter(|s| s.retry_count > 0).count(),
        preempted_samples: samples.iter().filter(|s| s.preempted).count(),
        telemetry_samples: telemetry.len(),
        mean_concurrency,
        peak_concurrency,
        mean_active_cores,
        peak_active_cores,
        peak_ram_bytes,
        peak_swap_bytes,
        min_mem_avail_bytes,
        psi_mem_some10: avg_peak(telemetry.iter().map(|t| t.psi_mem_some10)),
        psi_mem_full10: avg_peak(telemetry.iter().map(|t| t.psi_mem_full10)),
        psi_io_full10: avg_peak(telemetry.iter().map(|t| t.psi_io_full10)),
        psi_cpu_some10: avg_peak(telemetry.iter().filter_map(|t| t.psi_cpu_some10)),
        user_psi_cpu_some10: avg_peak(telemetry.iter().filter_map(|t| t.user_psi_cpu_some10)),
        non_build_busy_cores: avg_peak(telemetry.iter().filter_map(|t| t.non_build_busy_cores)),
    }
}

fn compute_elapsed_sec(
    run: &RunRecord,
    samples: &[BuildSample],
    telemetry: &[RunTelemetrySample],
) -> f64 {
    let mut min_ms = i64::MAX;
    let mut max_ms = i64::MIN;
    for s in samples {
        min_ms = min_ms.min(s.started_ms);
        max_ms = max_ms.max(s.finished_ms);
    }
    for t in telemetry {
        min_ms = min_ms.min(t.timestamp_ms);
        max_ms = max_ms.max(t.timestamp_ms);
    }
    let span_sec = if min_ms <= max_ms && min_ms != i64::MAX {
        (max_ms.saturating_sub(min_ms) as f64) / 1000.0
    } else {
        0.0
    };

    if let Some(fin) = run.finished_at {
        let wall = fin.saturating_sub(run.started_at).max(0) as f64;
        if wall > 0.0 {
            return wall;
        }
    }
    span_sec
}

fn count_pruned_from_sidecar(
    sidecar: &crate::profiler::replay::RunDagSidecar,
    realized: &BTreeSet<DrvPath>,
    failed: &BTreeSet<DrvPath>,
) -> usize {
    if failed.is_empty() {
        return 0;
    }
    let build_set: BTreeSet<&DrvPath> = sidecar.dry_run.to_build.iter().collect();
    let mut dependents: BTreeMap<&DrvPath, Vec<&DrvPath>> = BTreeMap::new();
    for drv in &sidecar.dry_run.to_build {
        if let Some(meta) = sidecar.metas.get(drv) {
            for dep in meta.input_drvs.keys() {
                if build_set.contains(dep) {
                    dependents.entry(dep).or_default().push(drv);
                }
            }
        }
    }
    let mut queue: VecDeque<&DrvPath> = failed.iter().collect();
    let mut visited: BTreeSet<&DrvPath> = failed.iter().collect();
    let mut pruned = 0usize;
    while let Some(curr) = queue.pop_front() {
        if let Some(children) = dependents.get(curr) {
            for &child in children {
                if visited.insert(child) {
                    if !realized.contains(child) && !failed.contains(child) {
                        pruned += 1;
                    }
                    queue.push_back(child);
                }
            }
        }
    }
    pruned
}

struct SampleSweep {
    has_data: bool,
    mean_jobs: f64,
    peak_jobs: u16,
    mean_cores: f64,
    peak_cores: u16,
}

fn sweep_samples(samples: &[BuildSample]) -> SampleSweep {
    if samples.is_empty() {
        return SampleSweep {
            has_data: false,
            mean_jobs: 0.0,
            peak_jobs: 0,
            mean_cores: 0.0,
            peak_cores: 0,
        };
    }

    let mut events: Vec<(i64, i32, i32)> = Vec::with_capacity(samples.len() * 2);
    let mut total_job_ms = 0.0_f64;
    let mut total_core_ms = 0.0_f64;
    let mut min_start = i64::MAX;
    let mut max_end = i64::MIN;

    for s in samples {
        let start = s.started_ms;
        let inferred_dur_ms = if s.wall_sec.is_finite() && s.wall_sec > 0.0 {
            (s.wall_sec * 1000.0).round() as i64
        } else {
            0
        };
        let end = s
            .finished_ms
            .max(start.saturating_add(inferred_dur_ms))
            .max(start.saturating_add(1));
        let dur_ms = end.saturating_sub(start).max(1) as f64;
        let cores = i32::from(s.assigned_cores.max(1));
        min_start = min_start.min(start);
        max_end = max_end.max(end);
        total_job_ms += dur_ms;
        total_core_ms += dur_ms * f64::from(cores);
        // Sort closes (-1) before opens (+1) at identical timestamps.
        events.push((start, 1, cores));
        events.push((end, -1, -cores));
    }

    events.sort_by_key(|&(ts, dj, _)| (ts, dj));
    let mut cur_jobs = 0_i32;
    let mut cur_cores = 0_i32;
    let mut peak_jobs = 0_u16;
    let mut peak_cores = 0_u16;
    for &(_, dj, dc) in &events {
        cur_jobs = (cur_jobs + dj).max(0);
        cur_cores = (cur_cores + dc).max(0);
        peak_jobs = peak_jobs.max(u16::try_from(cur_jobs).unwrap_or(u16::MAX));
        peak_cores = peak_cores.max(u16::try_from(cur_cores).unwrap_or(u16::MAX));
    }

    let span_ms = max_end.saturating_sub(min_start).max(1) as f64;
    SampleSweep {
        has_data: true,
        mean_jobs: total_job_ms / span_ms,
        peak_jobs,
        mean_cores: total_core_ms / span_ms,
        peak_cores,
    }
}

struct RunPkgAgg {
    wall_sec: f64,
    assigned_cores: u16,
    peak_mem_bytes: Option<u64>,
}

fn aggregate_run_packages(samples: &[BuildSample]) -> BTreeMap<PkgKey, RunPkgAgg> {
    let mut by_pkg_drv: BTreeMap<(&PkgKey, &DrvPath), Vec<&BuildSample>> = BTreeMap::new();
    for s in samples {
        by_pkg_drv
            .entry((&s.pkg_key, &s.drv_path))
            .or_default()
            .push(s);
    }

    let mut per_pkg: BTreeMap<PkgKey, Vec<&BuildSample>> = BTreeMap::new();
    let mut max_mem_per_pkg: BTreeMap<PkgKey, u64> = BTreeMap::new();
    for ((pkg, _), group) in by_pkg_drv {
        for s in &group {
            if let Some(mem) = s.peak_total_mem_bytes {
                max_mem_per_pkg
                    .entry(pkg.clone())
                    .and_modify(|cur| *cur = (*cur).max(mem))
                    .or_insert(mem);
            }
        }
        let chosen = group
            .iter()
            .copied()
            .rev()
            .find(|s| s.succeeded && !s.preempted)
            .or_else(|| group.iter().copied().rev().find(|s| !s.preempted))
            .or_else(|| group.last().copied());
        if let Some(rep) = chosen {
            per_pkg.entry(pkg.clone()).or_default().push(rep);
        }
    }

    let mut out = BTreeMap::new();
    for (pkg, reps) in per_pkg {
        let count = reps.len().max(1) as f64;
        let wall_sec = reps
            .iter()
            .map(|s| {
                if s.wall_sec.is_finite() && s.wall_sec >= 0.0 {
                    s.wall_sec
                } else {
                    0.0
                }
            })
            .sum::<f64>()
            / count;
        let assigned_cores = reps.iter().map(|s| s.assigned_cores).max().unwrap_or(1);
        let peak_mem_bytes = max_mem_per_pkg.get(&pkg).copied();
        out.insert(
            pkg,
            RunPkgAgg {
                wall_sec,
                assigned_cores,
                peak_mem_bytes,
            },
        );
    }
    out
}

fn avg_peak(values: impl Iterator<Item = f64>) -> Option<MetricAvgPeak> {
    let mut sum = 0.0_f64;
    let mut peak = f64::NEG_INFINITY;
    let mut count = 0usize;
    for v in values {
        if v.is_finite() {
            sum += v;
            peak = peak.max(v);
            count += 1;
        }
    }
    if count == 0 {
        None
    } else {
        Some(MetricAvgPeak {
            avg: sum / count as f64,
            peak,
        })
    }
}

fn pct_delta_f64(a: f64, b: f64) -> Option<f64> {
    if a.is_finite() && b.is_finite() && a > 0.0 {
        Some((b - a) / a * 100.0)
    } else {
        None
    }
}

pub fn format_run_diff_json(report: &RunDiffReport) -> Result<String> {
    Ok(serde_json::to_string_pretty(report)?)
}

pub fn format_run_diff_human(report: &RunDiffReport) -> String {
    let a = &report.run_a;
    let b = &report.run_b;
    let mut out = String::new();

    let _ = writeln!(
        out,
        "Run #{} ({}, {}) vs Run #{} ({}, {})",
        a.run_id, a.flake_ref, a.outcome, b.run_id, b.flake_ref, b.outcome
    );
    let _ = writeln!(
        out,
        "Packages: {} common, {} only in #{}, {} only in #{}",
        report.common_packages, report.only_in_a, a.run_id, report.only_in_b, b.run_id
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "METRIC",
        format!("RUN #{}", a.run_id),
        format!("RUN #{}", b.run_id),
        "DELTA",
    );

    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Makespan",
        format_duration(a.elapsed_sec),
        format_duration(b.elapsed_sec),
        format_signed_duration_pct(report.elapsed_delta_sec, report.elapsed_delta_pct),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Realized",
        a.realized,
        b.realized,
        format_signed_isize(b.realized as isize - a.realized as isize),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Cached",
        format_opt_usize(a.cached),
        format_opt_usize(b.cached),
        format_opt_usize_delta(a.cached, b.cached),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Failed",
        a.failed,
        b.failed,
        format_signed_isize(b.failed as isize - a.failed as isize),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Pruned",
        format_opt_usize(a.pruned),
        format_opt_usize(b.pruned),
        format_opt_usize_delta(a.pruned, b.pruned),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Concurrency (mean/peak)",
        format_conc_pair(a.mean_concurrency, a.peak_concurrency),
        format_conc_pair(b.mean_concurrency, b.peak_concurrency),
        format_opt_f64_delta(a.mean_concurrency, b.mean_concurrency, "j"),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Active cores (mean/peak)",
        format_core_pair(a.mean_active_cores, a.peak_active_cores),
        format_core_pair(b.mean_active_cores, b.peak_active_cores),
        format_opt_f64_delta(a.mean_active_cores, b.mean_active_cores, "c"),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Peak build RAM",
        format_opt_bytes(a.peak_ram_bytes),
        format_opt_bytes(b.peak_ram_bytes),
        format_opt_bytes_delta(a.peak_ram_bytes, b.peak_ram_bytes),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>20}",
        "Peak swap",
        format_opt_bytes(a.peak_swap_bytes),
        format_opt_bytes(b.peak_swap_bytes),
        format_opt_bytes_delta(a.peak_swap_bytes, b.peak_swap_bytes),
    );

    if a.telemetry_samples == 0 || b.telemetry_samples == 0 {
        let _ = writeln!(
            out,
            "{:<24}  {:>16}  {:>16}  {:>20}",
            "PSI telemetry",
            if a.telemetry_samples == 0 {
                "pruned/empty"
            } else {
                "present"
            },
            if b.telemetry_samples == 0 {
                "pruned/empty"
            } else {
                "present"
            },
            "-",
        );
    }

    for (label, ma, mb) in [
        (
            "PSI mem some10 (avg/pk)",
            a.psi_mem_some10,
            b.psi_mem_some10,
        ),
        (
            "PSI mem full10 (avg/pk)",
            a.psi_mem_full10,
            b.psi_mem_full10,
        ),
        ("PSI io full10 (avg/pk)", a.psi_io_full10, b.psi_io_full10),
        (
            "PSI cpu some10 (avg/pk)",
            a.psi_cpu_some10,
            b.psi_cpu_some10,
        ),
        (
            "PSI user cpu10 (avg/pk)",
            a.user_psi_cpu_some10,
            b.user_psi_cpu_some10,
        ),
        (
            "Non-build busy (avg/pk)",
            a.non_build_busy_cores,
            b.non_build_busy_cores,
        ),
    ] {
        if ma.is_some() || mb.is_some() {
            let _ = writeln!(
                out,
                "{:<24}  {:>16}  {:>16}  {:>20}",
                label,
                format_avg_peak(ma),
                format_avg_peak(mb),
                format_opt_f64_delta(ma.map(|x| x.peak), mb.map(|x| x.peak), ""),
            );
        }
    }

    append_duration_section(
        &mut out,
        "Top Duration Regressions",
        &report.duration_regressions,
    );
    append_duration_section(
        &mut out,
        "Top Duration Improvements",
        &report.duration_improvements,
    );
    append_memory_section(
        &mut out,
        "Top Peak-Memory Regressions",
        &report.memory_regressions,
    );
    append_memory_section(
        &mut out,
        "Top Peak-Memory Improvements",
        &report.memory_improvements,
    );

    out
}

fn append_duration_section(out: &mut String, title: &str, rows: &[PkgDiffRow]) {
    if rows.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "{title}:");
    let _ = writeln!(
        out,
        "  {:<28}  {:>9}  {:>9}  {:>18}  CORES",
        "PKG_KEY", "RUN_A", "RUN_B", "DELTA",
    );
    for r in rows {
        let cores = if r.cores_a == r.cores_b {
            format!("{}c", r.cores_b)
        } else {
            format!("{}c -> {}c", r.cores_a, r.cores_b)
        };
        let _ = writeln!(
            out,
            "  {:<28}  {:>9}  {:>9}  {:>18}  {}",
            truncate_chars(r.pkg_key.as_str(), 28),
            format_duration(r.wall_a_sec),
            format_duration(r.wall_b_sec),
            format_signed_duration_pct(r.wall_delta_sec, r.wall_delta_pct),
            cores,
        );
    }
}

fn append_memory_section(out: &mut String, title: &str, rows: &[PkgDiffRow]) {
    if rows.is_empty() {
        return;
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "{title}:");
    let _ = writeln!(
        out,
        "  {:<28}  {:>10}  {:>10}  {:>20}",
        "PKG_KEY", "RUN_A", "RUN_B", "DELTA",
    );
    for r in rows {
        let _ = writeln!(
            out,
            "  {:<28}  {:>10}  {:>10}  {:>20}",
            truncate_chars(r.pkg_key.as_str(), 28),
            format_opt_bytes(r.mem_a_bytes),
            format_opt_bytes(r.mem_b_bytes),
            format_signed_bytes_pct(r.mem_delta_bytes, r.mem_delta_pct),
        );
    }
}

fn format_opt_usize(val: Option<usize>) -> String {
    val.map_or_else(|| "-".to_owned(), |v| v.to_string())
}

fn format_opt_usize_delta(a: Option<usize>, b: Option<usize>) -> String {
    match (a, b) {
        (Some(va), Some(vb)) => format_signed_isize(vb as isize - va as isize),
        _ => "-".to_owned(),
    }
}

fn format_signed_isize(d: isize) -> String {
    if d > 0 {
        format!("+{d}")
    } else {
        d.to_string()
    }
}

fn format_conc_pair(mean: Option<f64>, peak: Option<u16>) -> String {
    match (mean, peak) {
        (Some(m), Some(p)) => format!("{m:.1}/{p}"),
        _ => "-".to_owned(),
    }
}

fn format_core_pair(mean: Option<f64>, peak: Option<f64>) -> String {
    match (mean, peak) {
        (Some(m), Some(p)) => format!("{m:.1}/{p:.0}c"),
        _ => "-".to_owned(),
    }
}

fn format_avg_peak(m: Option<MetricAvgPeak>) -> String {
    match m {
        Some(v) => format!("{:.2}/{:.2}", v.avg, v.peak),
        None => "-".to_owned(),
    }
}

fn format_opt_f64_delta(a: Option<f64>, b: Option<f64>, unit: &str) -> String {
    match (a, b) {
        (Some(va), Some(vb)) => {
            let d = vb - va;
            if d >= 0.0 {
                format!("+{d:.1}{unit}")
            } else {
                format!("{d:.1}{unit}")
            }
        }
        _ => "-".to_owned(),
    }
}

fn format_opt_bytes(val: Option<u64>) -> String {
    val.map_or_else(|| "-".to_owned(), format_bytes)
}

fn format_opt_bytes_delta(a: Option<u64>, b: Option<u64>) -> String {
    match (a, b) {
        (Some(va), Some(vb)) => {
            let d = vb as i128 - va as i128;
            let pct = if va > 0 {
                Some((vb as f64 - va as f64) / va as f64 * 100.0)
            } else {
                None
            };
            format_signed_bytes_pct(i64::try_from(d).ok(), pct)
        }
        _ => "-".to_owned(),
    }
}

fn format_signed_bytes_pct(delta: Option<i64>, pct: Option<f64>) -> String {
    let Some(d) = delta else {
        return "-".to_owned();
    };
    let sign = if d >= 0 { "+" } else { "-" };
    let mag = format_bytes(d.unsigned_abs());
    match pct {
        Some(p) => format!("{sign}{mag} ({p:+.1}%)"),
        None => format!("{sign}{mag}"),
    }
}

fn format_signed_duration_pct(delta: f64, pct: Option<f64>) -> String {
    let sign = if delta >= 0.0 { "+" } else { "-" };
    let mag = format_duration(delta.abs());
    match pct {
        Some(p) => format!("{sign}{mag} ({p:+.1}%)"),
        None => format!("{sign}{mag}"),
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::store::run_dag_sidecar_path;
    use crate::types::{
        AttributionSource, DrvMeta, DryRunPlan, GIB, ModeSource, OomAttributionSource,
        PressureBand, ScheduleMode, TelemetryCompleteness,
    };

    fn drv(id: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{id}.drv"
        ))
    }

    fn make_sample(
        run_id: i64,
        pkg: &str,
        drv_name: &str,
        cores: u16,
        wall_sec: f64,
        peak_gib: u64,
        started_ms: i64,
    ) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: drv(drv_name),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: cores,
            concurrent_jobs_max: 2,
            wall_sec,
            phase_durations_json: "{}".to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(wall_sec * f64::from(cores) * 0.8),
            cpu_sys_sec: Some(2.0),
            build_phase_cpu_sec: None,
            peak_active_cores: Some(f64::from(cores) * 0.9),
            peak_total_mem_bytes: Some(peak_gib * GIB),
            cgroup_memory_peak_bytes: Some(peak_gib * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(16),
            io_read_bytes: None,
            io_write_bytes: None,
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 0,
            succeeded: true,
            failure_class: None,
            failed_phase: None,
            log_path: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            host_mem_total_bytes: Some(128 * GIB),
            host_threads: Some(32),
            started_ms,
            finished_ms: started_ms + (wall_sec * 1000.0) as i64,
            finished_at: (started_ms / 1000) + wall_sec as i64,
        }
    }

    fn make_tel(
        run_id: i64,
        ts_ms: i64,
        jobs: u16,
        cores_used: u16,
        mem_psi_some10: f64,
        user_cpu_psi10: f64,
    ) -> RunTelemetrySample {
        RunTelemetrySample {
            run_id,
            timestamp_ms: ts_ms,
            pressure_band: PressureBand::Green,
            active_jobs: jobs,
            cores_used,
            core_budget: 30,
            mem_avail_bytes: 80 * GIB,
            effective_ram_bytes: 72 * GIB,
            admit_budget_bytes: 60 * GIB,
            arc_size_bytes: None,
            arc_reclaim_bytes: None,
            disk_swap_used_bytes: 0,
            zram_used_bytes: 0,
            psi_mem_some10: mem_psi_some10,
            psi_mem_full10: mem_psi_some10 * 0.2,
            psi_io_full10: 0.5,
            cpu_busy_ratio: Some(0.5),
            psi_cpu_some10: Some(user_cpu_psi10 + 1.0),
            user_psi_cpu_some10: Some(user_cpu_psi10),
            system_psi_cpu_some10: Some(0.5),
            non_build_busy_cores: Some(1.5),
        }
    }

    #[test]
    fn resolves_latest_and_rejects_self_or_missing_runs() {
        let store = Store::open_in_memory().unwrap();
        assert!(resolve_run_pair(&store, 1, None).is_err());

        let top = drv("top");
        let r1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        let r2 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 2000)
            .unwrap();

        assert_eq!(resolve_run_pair(&store, r1, None).unwrap(), (r1, r2));
        assert!(resolve_run_pair(&store, r2, None).is_err());
        assert!(resolve_run_pair(&store, r1, Some(r1)).is_err());
        assert!(compute_run_diff(&store, None, r1, Some(999), 15).is_err());
    }

    #[test]
    fn compares_runs_including_pruned_telemetry_and_sidecar_counts() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        let top = drv("top");

        let r1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store.finish_run(r1, RunOutcome::Succeeded, 1100).unwrap();
        // Run 1 has NO telemetry (simulating pruned beyond 20 runs / 30 days).
        store
            .insert_build_sample(&make_sample(r1, "gcc", "gcc-a", 8, 80.0, 4, 1_000_000))
            .unwrap();
        store
            .insert_build_sample(&make_sample(r1, "llvm", "llvm-a", 16, 40.0, 10, 1_000_000))
            .unwrap();

        let r2 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 2000)
            .unwrap();
        store
            .finish_run(r2, RunOutcome::PartialFailed, 2070)
            .unwrap();
        store
            .insert_build_sample(&make_sample(r2, "gcc", "gcc-b", 16, 50.0, 6, 2_000_000))
            .unwrap();
        store
            .insert_build_sample(&make_sample(r2, "llvm", "llvm-b", 8, 60.0, 8, 2_000_000))
            .unwrap();
        let mut fail_leaf = make_sample(r2, "badpkg", "badpkg-b", 4, 10.0, 1, 2_050_000);
        fail_leaf.succeeded = false;
        fail_leaf.exit_code = 2;
        store.insert_build_sample(&fail_leaf).unwrap();

        store
            .insert_run_telemetry(&make_tel(r2, 2_010_000, 2, 24, 3.0, 1.5))
            .unwrap();
        store
            .insert_run_telemetry(&make_tel(r2, 2_020_000, 1, 16, 1.0, 0.5))
            .unwrap();

        // Write sidecar for r2 showing 3 cached substitutes and `top` pruned behind `badpkg-b`.
        let sidecar_path = run_dag_sidecar_path(dir.path(), r2);
        std::fs::create_dir_all(sidecar_path.parent().unwrap()).unwrap();
        let sidecar = crate::profiler::replay::RunDagSidecar {
            run_id: r2,
            flake_ref: ".#host".to_owned(),
            top_drv: top.clone(),
            dry_run: DryRunPlan {
                to_build: vec![drv("gcc-b"), drv("llvm-b"), drv("badpkg-b"), top.clone()],
                to_fetch: vec![
                    "/nix/store/11111111111111111111111111111111-a".into(),
                    "/nix/store/22222222222222222222222222222222-b".into(),
                    "/nix/store/33333333333333333333333333333333-c".into(),
                ],
                required_outputs: BTreeMap::new(),
            },
            metas: BTreeMap::from([(
                top.clone(),
                DrvMeta {
                    drv_path: top,
                    name: "top-1.0".to_owned(),
                    pname: "top".to_owned(),
                    version: "1.0".to_owned(),
                    system: "x86_64-linux".to_owned(),
                    builder: "bash".to_owned(),
                    builder_args: Vec::new(),
                    outputs: BTreeMap::new(),
                    input_drvs: BTreeMap::from([(drv("badpkg-b"), vec!["out".to_owned()])]),
                    input_srcs: Vec::new(),
                    env: BTreeMap::new(),
                    is_fod: false,
                    required_system_features: Vec::new(),
                    accelerator: crate::types::Accelerator::None,
                    has_pgo_markers: false,
                },
            )]),
        };
        std::fs::write(&sidecar_path, serde_json::to_string(&sidecar).unwrap()).unwrap();

        let report = compute_run_diff(&store, Some(dir.path()), r1, None, 10).unwrap();
        assert_eq!(report.run_a.run_id, r1);
        assert_eq!(report.run_b.run_id, r2);
        assert_eq!(report.run_a.elapsed_sec, 100.0);
        assert_eq!(report.run_b.elapsed_sec, 70.0);
        assert_eq!(report.elapsed_delta_sec, -30.0);

        // Run 1 had pruned telemetry, so PSI is None while sample sweep concurrency is present.
        assert_eq!(report.run_a.telemetry_samples, 0);
        assert!(report.run_a.psi_mem_some10.is_none());
        assert_eq!(report.run_a.peak_concurrency, Some(2));
        assert_eq!(report.run_a.cached, None);
        assert_eq!(report.run_a.pruned, None);

        // Run 2 has sidecar counts + telemetry PSI.
        assert_eq!(report.run_b.realized, 2);
        assert_eq!(report.run_b.cached, Some(3));
        assert_eq!(report.run_b.failed, 1);
        assert_eq!(report.run_b.pruned, Some(1));
        assert_eq!(report.run_b.peak_concurrency, Some(2));
        assert!((report.run_b.psi_mem_some10.unwrap().avg - 2.0).abs() < 1e-9);
        assert!((report.run_b.psi_mem_some10.unwrap().peak - 3.0).abs() < 1e-9);

        // Regressions vs improvements.
        assert_eq!(report.duration_regressions[0].pkg_key.as_str(), "llvm");
        assert_eq!(report.duration_improvements[0].pkg_key.as_str(), "gcc");
        assert_eq!(report.memory_regressions[0].pkg_key.as_str(), "gcc");
        assert_eq!(report.memory_improvements[0].pkg_key.as_str(), "llvm");

        let human = format_run_diff_human(&report);
        assert!(human.contains("pruned/empty"));
        assert!(human.contains("Top Duration Regressions"));
        assert!(human.contains("Top Peak-Memory Improvements"));

        let json_str = format_run_diff_json(&report).unwrap();
        let parsed: RunDiffReport = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed, report);
    }
}
