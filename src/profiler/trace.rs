use anyhow::Result;
use serde_json::{Value, json};

use crate::types::{BuildSample, PhaseSpan, PressureBand, RunRecord, RunTelemetrySample};

const BUILDS_PID: u64 = 1;
const TELEMETRY_PID: u64 = 2;
const BYTES_PER_MIB: f64 = 1024.0 * 1024.0;

struct NormalizedBuild<'a> {
    sample: &'a BuildSample,
    start_ms: i64,
    end_ms: i64,
    dur_us: u64,
}

/// Builds a Chrome Trace Event / Perfetto-compatible JSON object from a run's metadata,
/// build samples, and periodic system telemetry samples.
///
/// Emits sub-second build spans, nested phase slices, peak active cores, and periodic system
/// counters when present, and falls back to synthesizing `[finished_at - wall_sec, finished_at]`
/// build spans when millisecond timestamps and telemetry samples are absent.
pub fn build_trace_json(
    run: &RunRecord,
    samples: &[BuildSample],
    telemetry: &[RunTelemetrySample],
) -> Value {
    let mut normalized: Vec<NormalizedBuild<'_>> =
        samples.iter().map(normalize_build_bounds).collect();
    normalized.sort_by_key(|b| (b.start_ms, b.end_ms, b.sample.sample_id.unwrap_or(0)));

    let legacy_v1_fallback = telemetry.is_empty()
        && !samples.is_empty()
        && samples
            .iter()
            .all(|s| s.started_ms.is_none() && s.finished_ms.is_none());

    let origin_ms = compute_origin_ms(run, &normalized, telemetry);

    let mut events: Vec<Value> = Vec::new();
    append_process_metadata(&mut events);

    let lane_count = append_build_events(&mut events, &normalized, origin_ms);
    for lane in 1..=lane_count {
        events.push(json!({
            "ph": "M",
            "pid": BUILDS_PID,
            "tid": lane,
            "name": "thread_name",
            "args": { "name": format!("Worker {lane}") }
        }));
        events.push(json!({
            "ph": "M",
            "pid": BUILDS_PID,
            "tid": lane,
            "name": "thread_sort_index",
            "args": { "sort_index": lane }
        }));
    }

    append_telemetry_events(&mut events, telemetry, origin_ms);

    json!({
        "displayTimeUnit": "ms",
        "metadata": {
            "format": "pacer-trace/v1",
            "run_id": run.run_id,
            "flake_ref": run.flake_ref,
            "action": run.action.as_str(),
            "outcome": run.outcome.as_str(),
            "started_at": run.started_at,
            "finished_at": run.finished_at,
            "build_count": samples.len(),
            "telemetry_sample_count": telemetry.len(),
            "legacy_v1_fallback": legacy_v1_fallback,
        },
        "traceEvents": events,
    })
}

pub fn format_trace_json(
    run: &RunRecord,
    samples: &[BuildSample],
    telemetry: &[RunTelemetrySample],
) -> Result<String> {
    let value = build_trace_json(run, samples, telemetry);
    Ok(serde_json::to_string(&value)?)
}

fn normalize_build_bounds(sample: &BuildSample) -> NormalizedBuild<'_> {
    let wall_sec = if sample.wall_sec.is_finite() && sample.wall_sec > 0.0 {
        sample.wall_sec
    } else {
        0.0
    };
    let wall_ms = (wall_sec * 1000.0).round() as i64;

    let (start_ms, end_ms) = match (sample.started_ms, sample.finished_ms) {
        (Some(start), Some(end)) => (start, end.max(start)),
        (Some(start), None) => (start, start.saturating_add(wall_ms.max(0))),
        (None, Some(end)) => (end.saturating_sub(wall_ms.max(0)), end),
        (None, None) => {
            let end = sample.finished_at.saturating_mul(1000);
            let start = end.saturating_sub(wall_ms.max(0));
            (start, end)
        }
    };

    let span_us = end_ms.saturating_sub(start_ms).max(0).saturating_mul(1000) as u64;
    let wall_us = (wall_sec * 1_000_000.0).round().max(0.0) as u64;
    // Keep sub-millisecond builds visible as at least 1us while preferring actual span duration.
    let dur_us = if span_us > 0 { span_us } else { wall_us.max(1) };

    NormalizedBuild {
        sample,
        start_ms,
        end_ms,
        dur_us,
    }
}

fn compute_origin_ms(
    run: &RunRecord,
    builds: &[NormalizedBuild<'_>],
    telemetry: &[RunTelemetrySample],
) -> i64 {
    let mut candidates = Vec::new();
    if run.started_at > 0 {
        candidates.push(run.started_at.saturating_mul(1000));
    }
    if let Some(min_build) = builds.iter().map(|b| b.start_ms).min() {
        candidates.push(min_build);
    }
    if let Some(min_tel) = telemetry.iter().map(|t| t.timestamp_ms).min() {
        candidates.push(min_tel);
    }
    candidates.into_iter().min().unwrap_or(0)
}

fn relative_us(timestamp_ms: i64, origin_ms: i64) -> u64 {
    timestamp_ms
        .saturating_sub(origin_ms)
        .max(0)
        .saturating_mul(1000) as u64
}

fn append_process_metadata(events: &mut Vec<Value>) {
    events.push(json!({
        "ph": "M",
        "pid": BUILDS_PID,
        "tid": 0,
        "name": "process_name",
        "args": { "name": "Builds" }
    }));
    events.push(json!({
        "ph": "M",
        "pid": BUILDS_PID,
        "tid": 0,
        "name": "process_sort_index",
        "args": { "sort_index": 1 }
    }));
    events.push(json!({
        "ph": "M",
        "pid": TELEMETRY_PID,
        "tid": 0,
        "name": "process_name",
        "args": { "name": "System Telemetry" }
    }));
    events.push(json!({
        "ph": "M",
        "pid": TELEMETRY_PID,
        "tid": 0,
        "name": "process_sort_index",
        "args": { "sort_index": 2 }
    }));
}

fn append_build_events(
    events: &mut Vec<Value>,
    builds: &[NormalizedBuild<'_>],
    origin_ms: i64,
) -> u64 {
    let mut lane_free_at_ms: Vec<i64> = Vec::new();

    for build in builds {
        let lane_idx = match lane_free_at_ms
            .iter()
            .position(|&free_ms| free_ms <= build.start_ms)
        {
            Some(idx) => {
                lane_free_at_ms[idx] = build.end_ms;
                idx
            }
            None => {
                lane_free_at_ms.push(build.end_ms);
                lane_free_at_ms.len() - 1
            }
        };
        let tid = (lane_idx + 1) as u64;
        let start_us = relative_us(build.start_ms, origin_ms);
        let end_us = start_us.saturating_add(build.dur_us);
        let sample = build.sample;

        let (status, color_name) = build_status_and_color(sample);
        let peak_ram_mib = sample.peak_total_mem_bytes.map(bytes_to_mib_rounded);

        let mut args = json!({
            "pkg_key": sample.pkg_key.as_str(),
            "drv": sample.drv_path.as_str(),
            "cores": sample.assigned_cores,
            "mode": sample.assigned_mode.as_str(),
            "mode_source": sample.mode_source.as_str(),
            "peak_ram_bytes": sample.peak_total_mem_bytes,
            "peak_ram_mib": peak_ram_mib,
            "peak_swap_bytes": sample.peak_swap_bytes,
            "wall_sec": clean_f64(sample.wall_sec),
            "status": status,
            "exit_code": sample.exit_code,
            "retry_count": sample.retry_count,
            "flaky_pass": sample.flaky_pass,
            "failure_class": sample.failure_class.map(|c| c.as_str()),
            "failed_phase": sample.failed_phase.as_deref(),
            "oom_source": sample.oom_attribution_source.as_str(),
            "log_path": sample.log_path.as_deref(),
        });
        if let Some(peak_cores) = sample
            .peak_active_cores
            .filter(|v| v.is_finite() && *v >= 0.0)
            && let Some(obj) = args.as_object_mut()
        {
            obj.insert("peak_active_cores".to_owned(), json!(clean_f64(peak_cores)));
        }

        events.push(json!({
            "ph": "X",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "build",
            "name": sample.pkg_key.as_str(),
            "ts": start_us,
            "dur": build.dur_us,
            "cname": color_name,
            "args": args,
        }));

        append_phase_slices(events, build, tid, origin_ms);
        append_build_markers(events, sample, tid, start_us, end_us);
    }

    lane_free_at_ms.len() as u64
}

fn append_phase_slices(
    events: &mut Vec<Value>,
    build: &NormalizedBuild<'_>,
    tid: u64,
    origin_ms: i64,
) {
    let Some(raw_json) = build.sample.phase_timeline_json.as_deref() else {
        return;
    };
    let Ok(spans) = serde_json::from_str::<Vec<PhaseSpan>>(raw_json) else {
        return;
    };

    // Clamp every phase slice monotonically inside [build.start_ms, build.end_ms] to preserve
    // Perfetto's strict nested-slice stack invariant on each worker lane.
    let mut cursor_ms = build.start_ms;
    for span in spans {
        let clamped_start = span.start_ms.clamp(cursor_ms, build.end_ms);
        let span_dur_ms = i64::try_from(span.dur_ms).unwrap_or(i64::MAX);
        let clamped_end = clamped_start.saturating_add(span_dur_ms).min(build.end_ms);
        if clamped_end <= clamped_start {
            continue;
        }
        let dur_ms = (clamped_end - clamped_start) as u64;
        events.push(json!({
            "ph": "X",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "phase",
            "name": span.phase,
            "ts": relative_us(clamped_start, origin_ms),
            "dur": dur_ms.saturating_mul(1000),
            "args": {
                "pkg_key": build.sample.pkg_key.as_str(),
                "dur_ms": dur_ms,
            }
        }));
        cursor_ms = clamped_end;
    }
}

fn append_build_markers(
    events: &mut Vec<Value>,
    sample: &BuildSample,
    tid: u64,
    start_us: u64,
    end_us: u64,
) {
    if sample.retry_count > 0 {
        events.push(json!({
            "ph": "i",
            "s": "t",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "retry",
            "name": format!("Retry #{}: {}", sample.retry_count, sample.pkg_key),
            "ts": start_us,
            "args": {
                "pkg_key": sample.pkg_key.as_str(),
                "drv": sample.drv_path.as_str(),
                "attempt": u16::from(sample.retry_count) + 1,
                "cores": sample.assigned_cores,
            }
        }));
    }

    if sample.oom_killed {
        events.push(json!({
            "ph": "i",
            "s": "g",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "oom",
            "name": format!("OOM: {}", sample.pkg_key),
            "ts": end_us,
            "args": {
                "pkg_key": sample.pkg_key.as_str(),
                "drv": sample.drv_path.as_str(),
                "cores": sample.assigned_cores,
                "oom_source": sample.oom_attribution_source.as_str(),
                "log_path": sample.log_path.as_deref(),
            }
        }));
    } else if sample.preempted {
        events.push(json!({
            "ph": "i",
            "s": "g",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "preempt",
            "name": format!("Preempted: {}", sample.pkg_key),
            "ts": end_us,
            "args": {
                "pkg_key": sample.pkg_key.as_str(),
                "drv": sample.drv_path.as_str(),
                "cores": sample.assigned_cores,
            }
        }));
    } else if !sample.succeeded {
        events.push(json!({
            "ph": "i",
            "s": "t",
            "pid": BUILDS_PID,
            "tid": tid,
            "cat": "failure",
            "name": format!("Failed: {}", sample.pkg_key),
            "ts": end_us,
            "args": {
                "pkg_key": sample.pkg_key.as_str(),
                "drv": sample.drv_path.as_str(),
                "exit_code": sample.exit_code,
                "failure_class": sample.failure_class.map(|c| c.as_str()),
                "failed_phase": sample.failed_phase.as_deref(),
                "log_path": sample.log_path.as_deref(),
            }
        }));
    }
}

fn append_telemetry_events(
    events: &mut Vec<Value>,
    telemetry: &[RunTelemetrySample],
    origin_ms: i64,
) {
    let has_arc = telemetry
        .iter()
        .any(|t| t.arc_size_bytes.is_some() || t.arc_reclaim_bytes.is_some());
    let mut prev_band: Option<PressureBand> = None;

    for sample in telemetry {
        let ts = relative_us(sample.timestamp_ms, origin_ms);

        events.push(json!({
            "ph": "C",
            "pid": TELEMETRY_PID,
            "name": "Active Jobs",
            "ts": ts,
            "args": {
                "active_jobs": sample.active_jobs,
            }
        }));

        events.push(json!({
            "ph": "C",
            "pid": TELEMETRY_PID,
            "name": "Cores",
            "ts": ts,
            "args": {
                "cores_used": sample.cores_used,
                "core_budget": sample.core_budget,
            }
        }));

        events.push(json!({
            "ph": "C",
            "pid": TELEMETRY_PID,
            "name": "Memory (MiB)",
            "ts": ts,
            "args": {
                "mem_avail_mib": bytes_to_mib_rounded(sample.mem_avail_bytes),
                "effective_ram_mib": bytes_to_mib_rounded(sample.effective_ram_bytes),
                "admit_budget_mib": bytes_to_mib_rounded(sample.admit_budget_bytes),
            }
        }));

        if has_arc {
            events.push(json!({
                "ph": "C",
                "pid": TELEMETRY_PID,
                "name": "ZFS ARC (MiB)",
                "ts": ts,
                "args": {
                    "arc_size_mib": bytes_to_mib_rounded(sample.arc_size_bytes.unwrap_or(0)),
                    "arc_reclaim_mib": bytes_to_mib_rounded(sample.arc_reclaim_bytes.unwrap_or(0)),
                }
            }));
        }

        events.push(json!({
            "ph": "C",
            "pid": TELEMETRY_PID,
            "name": "Swap (MiB)",
            "ts": ts,
            "args": {
                "disk_swap_used_mib": bytes_to_mib_rounded(sample.disk_swap_used_bytes),
                "zram_used_mib": bytes_to_mib_rounded(sample.zram_used_bytes),
            }
        }));

        events.push(json!({
            "ph": "C",
            "pid": TELEMETRY_PID,
            "name": "PSI (%)",
            "ts": ts,
            "args": {
                "psi_mem_some10": clean_f64(sample.psi_mem_some10),
                "psi_mem_full10": clean_f64(sample.psi_mem_full10),
                "psi_io_full10": clean_f64(sample.psi_io_full10),
            }
        }));

        if let Some(ratio) = sample.cpu_busy_ratio.filter(|v| v.is_finite()) {
            events.push(json!({
                "ph": "C",
                "pid": TELEMETRY_PID,
                "name": "CPU Busy (%)",
                "ts": ts,
                "args": {
                    "cpu_busy_pct": clean_f64((ratio * 100.0).clamp(0.0, 100.0)),
                }
            }));
        }

        let mut cpu_psi_args = serde_json::Map::new();
        if let Some(v) = sample.psi_cpu_some10.filter(|v| v.is_finite()) {
            cpu_psi_args.insert(
                "psi_cpu_some10".to_owned(),
                json!(clean_f64(v.clamp(0.0, 100.0))),
            );
        }
        if let Some(v) = sample.user_psi_cpu_some10.filter(|v| v.is_finite()) {
            cpu_psi_args.insert(
                "user_psi_cpu_some10".to_owned(),
                json!(clean_f64(v.clamp(0.0, 100.0))),
            );
        }
        if let Some(v) = sample.system_psi_cpu_some10.filter(|v| v.is_finite()) {
            cpu_psi_args.insert(
                "system_psi_cpu_some10".to_owned(),
                json!(clean_f64(v.clamp(0.0, 100.0))),
            );
        }
        if !cpu_psi_args.is_empty() {
            events.push(json!({
                "ph": "C",
                "pid": TELEMETRY_PID,
                "name": "CPU PSI (%)",
                "ts": ts,
                "args": Value::Object(cpu_psi_args),
            }));
        }

        if let Some(cores) = sample.non_build_busy_cores.filter(|v| v.is_finite()) {
            events.push(json!({
                "ph": "C",
                "pid": TELEMETRY_PID,
                "name": "Non-Build Busy Cores",
                "ts": ts,
                "args": {
                    "non_build_busy_cores": clean_f64(cores.max(0.0)),
                }
            }));
        }

        if let Some(prev) = prev_band
            && prev != sample.pressure_band
        {
            events.push(json!({
                "ph": "i",
                "s": "g",
                "pid": TELEMETRY_PID,
                "tid": 0,
                "cat": "pressure",
                "name": format!("Pressure: {} -> {}", prev.as_str(), sample.pressure_band.as_str()),
                "ts": ts,
                "args": {
                    "from": prev.as_str(),
                    "to": sample.pressure_band.as_str(),
                    "mem_avail_mib": bytes_to_mib_rounded(sample.mem_avail_bytes),
                    "psi_mem_full10": clean_f64(sample.psi_mem_full10),
                    "psi_io_full10": clean_f64(sample.psi_io_full10),
                }
            }));
        }
        prev_band = Some(sample.pressure_band);
    }
}

fn build_status_and_color(sample: &BuildSample) -> (&'static str, &'static str) {
    if sample.succeeded {
        ("succeeded", "good")
    } else if sample.preempted {
        ("preempted", "thread_state_runnable")
    } else if sample.oom_killed {
        ("oom", "terrible")
    } else {
        ("failed", "bad")
    }
}

fn bytes_to_mib_rounded(bytes: u64) -> f64 {
    ((bytes as f64 / BYTES_PER_MIB) * 10.0).round() / 10.0
}

fn clean_f64(value: f64) -> f64 {
    if value.is_finite() {
        (value * 100.0).round() / 100.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        ActivateAction, AttributionSource, DrvPath, FailureClass, GIB, ModeSource,
        OomAttributionSource, PkgKey, RunOutcome, ScheduleMode, TelemetryCompleteness,
    };

    fn test_run(started_at: i64, finished_at: i64) -> RunRecord {
        RunRecord {
            run_id: 7,
            flake_ref: ".#workstation".to_owned(),
            target_host: None,
            action: ActivateAction::Build,
            top_drv: DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv"),
            started_at,
            finished_at: Some(finished_at),
            outcome: RunOutcome::PartialFailed,
        }
    }

    fn base_sample(pkg: &str, finished_at: i64, wall_sec: f64) -> BuildSample {
        BuildSample {
            sample_id: Some(1),
            run_id: Some(7),
            drv_path: DrvPath::from(format!(
                "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-{pkg}-1.0.drv"
            )),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 8,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 2,
            wall_sec,
            phase_durations_json: "{}".to_owned(),
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(20.0),
            cpu_sys_sec: Some(2.0),
            build_phase_cpu_sec: Some(18.0),
            peak_anon_commit_bytes: Some(2 * GIB),
            peak_total_mem_bytes: Some(2 * GIB),
            cgroup_memory_peak_bytes: Some(3 * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(16),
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
            mem_avail_at_start: Some(32 * GIB),
            host_mem_total_bytes: Some(64 * GIB),
            host_threads: Some(16),
            finished_at,
            started_ms: None,
            finished_ms: None,
            phase_timeline_json: None,
            log_path: None,
            peak_active_cores: None,
        }
    }

    #[test]
    fn generates_v2_trace_with_worker_lanes_nested_phases_counters_and_markers() {
        let run = test_run(1000, 1020);
        let origin_ms = 1_000_000_i64;

        let mut build_a = base_sample("pkg-a", 1010, 10.0);
        build_a.sample_id = Some(1);
        build_a.started_ms = Some(origin_ms);
        build_a.finished_ms = Some(origin_ms + 10_000);
        build_a.peak_active_cores = Some(6.75);
        build_a.phase_timeline_json = Some(
            serde_json::to_string(&vec![
                PhaseSpan {
                    phase: "unpackPhase".into(),
                    start_ms: origin_ms,
                    dur_ms: 2_000,
                },
                PhaseSpan {
                    phase: "buildPhase".into(),
                    start_ms: origin_ms + 2_000,
                    dur_ms: 8_000,
                },
            ])
            .unwrap(),
        );

        // Overlaps with pkg-a -> must be placed on Worker 2.
        let mut build_b = base_sample("pkg-b", 1008, 6.0);
        build_b.sample_id = Some(2);
        build_b.started_ms = Some(origin_ms + 2_000);
        build_b.finished_ms = Some(origin_ms + 8_000);
        build_b.succeeded = false;
        build_b.oom_killed = true;
        build_b.oom_attribution_source = OomAttributionSource::CgroupMemoryEvents;
        build_b.failure_class = Some(FailureClass::OomOrResource);
        build_b.exit_code = 137;
        build_b.log_path = Some("/tmp/run-7-pkg-b.log".into());

        // Starts after pkg-b finishes -> reuses Worker 2, and marks a retry + preemption.
        let mut build_c = base_sample("pkg-b", 1015, 5.0);
        build_c.sample_id = Some(3);
        build_c.started_ms = Some(origin_ms + 9_000);
        build_c.finished_ms = Some(origin_ms + 14_000);
        build_c.retry_count = 1;
        build_c.preempted = true;
        build_c.succeeded = false;

        let telemetry = vec![
            RunTelemetrySample {
                run_id: 7,
                timestamp_ms: origin_ms,
                pressure_band: PressureBand::Green,
                active_jobs: 1,
                cores_used: 8,
                core_budget: 14,
                mem_avail_bytes: 40 * GIB,
                effective_ram_bytes: 50 * GIB,
                admit_budget_bytes: 40 * GIB,
                arc_size_bytes: Some(20 * GIB),
                arc_reclaim_bytes: Some(15 * GIB),
                disk_swap_used_bytes: 0,
                zram_used_bytes: 0,
                psi_mem_some10: 0.5,
                psi_mem_full10: 0.0,
                psi_io_full10: 1.0,
                cpu_busy_ratio: Some(0.45),
                psi_cpu_some10: Some(1.25),
                user_psi_cpu_some10: Some(0.15),
                system_psi_cpu_some10: Some(0.4),
                non_build_busy_cores: Some(0.85),
            },
            RunTelemetrySample {
                run_id: 7,
                timestamp_ms: origin_ms + 5_000,
                pressure_band: PressureBand::Red,
                active_jobs: 2,
                cores_used: 16,
                core_budget: 8,
                mem_avail_bytes: 6 * GIB,
                effective_ram_bytes: 8 * GIB,
                admit_budget_bytes: 2 * GIB,
                arc_size_bytes: Some(10 * GIB),
                arc_reclaim_bytes: Some(5 * GIB),
                disk_swap_used_bytes: 4 * GIB,
                zram_used_bytes: GIB,
                psi_mem_some10: 25.0,
                psi_mem_full10: 12.0,
                psi_io_full10: 15.0,
                cpu_busy_ratio: Some(0.95),
                psi_cpu_some10: Some(8.5),
                user_psi_cpu_some10: Some(1.2),
                system_psi_cpu_some10: None,
                non_build_busy_cores: Some(2.4),
            },
        ];

        let json_str = format_trace_json(&run, &[build_a, build_b, build_c], &telemetry).unwrap();
        let parsed: Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed["metadata"]["legacy_v1_fallback"], false);

        let events = parsed["traceEvents"].as_array().unwrap();

        let build_spans: Vec<&Value> = events
            .iter()
            .filter(|e| e["ph"] == "X" && e["cat"] == "build")
            .collect();
        assert_eq!(build_spans.len(), 3);
        assert_eq!(build_spans[0]["tid"], 1);
        assert_eq!(build_spans[0]["args"]["peak_active_cores"], 6.75);
        assert_eq!(build_spans[1]["tid"], 2);
        assert!(build_spans[1]["args"].get("peak_active_cores").is_none());
        assert_eq!(build_spans[2]["tid"], 2);
        assert_eq!(build_spans[1]["args"]["status"], "oom");
        assert_eq!(build_spans[1]["args"]["log_path"], "/tmp/run-7-pkg-b.log");

        let phase_spans: Vec<&Value> = events
            .iter()
            .filter(|e| e["ph"] == "X" && e["cat"] == "phase")
            .collect();
        assert_eq!(phase_spans.len(), 2);
        assert_eq!(phase_spans[0]["name"], "unpackPhase");
        assert_eq!(phase_spans[0]["ts"], 0);
        assert_eq!(phase_spans[0]["dur"], 2_000_000);
        assert_eq!(phase_spans[1]["name"], "buildPhase");
        assert_eq!(phase_spans[1]["ts"], 2_000_000);
        assert_eq!(phase_spans[1]["dur"], 8_000_000);

        let counter_names: Vec<&str> = events
            .iter()
            .filter(|e| e["ph"] == "C")
            .filter_map(|e| e["name"].as_str())
            .collect();
        for expected in [
            "Active Jobs",
            "Cores",
            "Memory (MiB)",
            "ZFS ARC (MiB)",
            "Swap (MiB)",
            "PSI (%)",
            "CPU Busy (%)",
            "CPU PSI (%)",
            "Non-Build Busy Cores",
        ] {
            assert!(
                counter_names.contains(&expected),
                "missing counter track {expected}"
            );
        }

        let marker_cats: Vec<&str> = events
            .iter()
            .filter(|e| e["ph"] == "i")
            .filter_map(|e| e["cat"].as_str())
            .collect();
        assert!(marker_cats.contains(&"oom"));
        assert!(marker_cats.contains(&"retry"));
        assert!(marker_cats.contains(&"preempt"));
        assert!(marker_cats.contains(&"pressure"));
    }

    #[test]
    fn generates_legacy_v1_fallback_trace_without_telemetry_or_ms_timestamps() {
        let run = test_run(2000, 2060);
        let legacy = base_sample("legacy-pkg", 2050, 30.0);

        let trace = build_trace_json(&run, &[legacy], &[]);
        assert_eq!(trace["metadata"]["legacy_v1_fallback"], true);

        let events = trace["traceEvents"].as_array().unwrap();
        let build_spans: Vec<&Value> = events
            .iter()
            .filter(|e| e["ph"] == "X" && e["cat"] == "build")
            .collect();
        assert_eq!(build_spans.len(), 1);
        // Finished at 2050s with wall_sec 30s -> started at 2020s = 20s after run start (2000s).
        assert_eq!(build_spans[0]["ts"], 20_000_000);
        assert_eq!(build_spans[0]["dur"], 30_000_000);
        assert!(events.iter().all(|e| e["ph"] != "C"));
    }

    #[test]
    fn exports_cpu_contention_tracks_only_when_populated_and_finite() {
        let run = test_run(3000, 3030);
        let origin_ms = 3_000_000_i64;
        let base_tel = |offset_ms: i64| RunTelemetrySample {
            run_id: 7,
            timestamp_ms: origin_ms + offset_ms,
            pressure_band: PressureBand::Green,
            active_jobs: 2,
            cores_used: 30,
            core_budget: 30,
            mem_avail_bytes: 64 * GIB,
            effective_ram_bytes: 64 * GIB,
            admit_budget_bytes: 48 * GIB,
            arc_size_bytes: None,
            arc_reclaim_bytes: None,
            disk_swap_used_bytes: 0,
            zram_used_bytes: 0,
            psi_mem_some10: 0.0,
            psi_mem_full10: 0.0,
            psi_io_full10: 0.0,
            cpu_busy_ratio: Some(0.92),
            psi_cpu_some10: None,
            user_psi_cpu_some10: None,
            system_psi_cpu_some10: None,
            non_build_busy_cores: None,
        };

        // 1. All 4 fields None or non-finite -> CPU PSI & Non-Build Busy Cores tracks omitted.
        let mut non_finite = base_tel(1_000);
        non_finite.psi_cpu_some10 = Some(f64::NAN);
        non_finite.user_psi_cpu_some10 = Some(f64::INFINITY);
        non_finite.system_psi_cpu_some10 = Some(f64::NEG_INFINITY);
        non_finite.non_build_busy_cores = Some(f64::NAN);

        let trace_empty = build_trace_json(&run, &[], &[base_tel(0), non_finite]);
        let empty_events = trace_empty["traceEvents"].as_array().unwrap();
        assert!(
            empty_events
                .iter()
                .all(|e| e["name"] != "CPU PSI (%)" && e["name"] != "Non-Build Busy Cores"),
            "expected CPU contention tracks to be omitted when None/non-finite"
        );

        // 2. Populated & partial points -> emits exact tracks and omits None series cleanly.
        let mut full = base_tel(0);
        full.psi_cpu_some10 = Some(4.567);
        full.user_psi_cpu_some10 = Some(0.42);
        full.system_psi_cpu_some10 = Some(1.1);
        full.non_build_busy_cores = Some(2.345);

        let mut partial = base_tel(2_000);
        partial.psi_cpu_some10 = Some(3.0);
        partial.user_psi_cpu_some10 = Some(0.25);
        partial.system_psi_cpu_some10 = None;
        partial.non_build_busy_cores = None;

        let trace = build_trace_json(&run, &[], &[full, partial]);
        let events = trace["traceEvents"].as_array().unwrap();

        let cpu_psi: Vec<&Value> = events
            .iter()
            .filter(|e| e["ph"] == "C" && e["name"] == "CPU PSI (%)")
            .collect();
        assert_eq!(cpu_psi.len(), 2);
        assert_eq!(cpu_psi[0]["args"]["psi_cpu_some10"], 4.57);
        assert_eq!(cpu_psi[0]["args"]["user_psi_cpu_some10"], 0.42);
        assert_eq!(cpu_psi[0]["args"]["system_psi_cpu_some10"], 1.1);
        assert_eq!(cpu_psi[1]["args"]["psi_cpu_some10"], 3.0);
        assert_eq!(cpu_psi[1]["args"]["user_psi_cpu_some10"], 0.25);
        assert!(cpu_psi[1]["args"].get("system_psi_cpu_some10").is_none());

        let non_build: Vec<&Value> = events
            .iter()
            .filter(|e| e["ph"] == "C" && e["name"] == "Non-Build Busy Cores")
            .collect();
        assert_eq!(non_build.len(), 1);
        assert_eq!(non_build[0]["ts"], 0);
        assert_eq!(non_build[0]["args"]["non_build_busy_cores"], 2.35);
    }
}
