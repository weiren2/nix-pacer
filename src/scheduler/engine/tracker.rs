use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use tokio::time::Instant as TokioInstant;

use crate::dag::graph::DagNode;
use crate::profiler::aggregator::is_build_phase;
use crate::types::{
    ActiveBuild, AttributionSource, BuildCancel, BuildOutcome, BuildSample, CgroupSample,
    CgroupSummary, DrvPath, FailureClass, HostCapabilities, OomAttributionSource, PhaseSpan,
    PkgKey, TelemetryCompleteness,
};

const SHORT_BUILD_WALL_ONLY_SEC: f64 = 0.2;
const SHORT_BUILD_NO_SAMPLE_WALL_ONLY_SEC: f64 = 1.0;
pub(super) const MAX_FILENAME_COMPONENT_LEN: usize = 64;
const PEAK_ACTIVE_CORES_WINDOW_SEC: f64 = 2.0;
const PEAK_ACTIVE_CORES_MIN_SPAN_SEC: f64 = 1.0;
const PEAK_ACTIVE_CORES_MIN_PUSH_GAP_SEC: f64 = 0.05;

const CANONICAL_NIX_PHASES: &[&str] = &[
    "unpackPhase",
    "patchPhase",
    "updateAutotoolsGnuConfigScriptsPhase",
    "configurePhase",
    "buildPhase",
    "checkPhase",
    "installPhase",
    "fixupPhase",
    "installCheckPhase",
    "distPhase",
];

#[derive(Clone, Copy, Debug)]
pub struct FailureLogMetadata<'a> {
    pub run_id: i64,
    pub drv_path: &'a DrvPath,
    pub pkg_key: &'a PkgKey,
    pub attempt: u8,
    pub cores: u16,
    pub phase: Option<&'a str>,
    pub exit_code: i32,
    pub failure_class: FailureClass,
    pub oom_source: OomAttributionSource,
    pub timestamp_unix: i64,
}

/// Sanitizes an arbitrary string (such as a `pkg_key` or hash) into a path-traversal-proof
/// filename component containing only ASCII alphanumerics, `-`, `_`, and `+`.
pub fn sanitize_filename_component(raw: &str) -> String {
    let mut sanitized = String::with_capacity(raw.len().min(MAX_FILENAME_COMPONENT_LEN));
    let mut prev_underscore = false;

    for ch in raw.chars() {
        let allowed = ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '+');
        if allowed {
            let is_underscore = ch == '_';
            if is_underscore && prev_underscore {
                continue;
            }
            sanitized.push(ch);
            prev_underscore = is_underscore;
        } else if !prev_underscore && !sanitized.is_empty() {
            sanitized.push('_');
            prev_underscore = true;
        }
        if sanitized.len() >= MAX_FILENAME_COMPONENT_LEN {
            break;
        }
    }

    let trimmed = sanitized.trim_matches(|c| matches!(c, '_' | '-'));
    if trimmed.is_empty() {
        "pkg".to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Writes a failed build attempt's metadata header and buffered log tail to
/// `<logs_dir>/run-<run_id>-<sanitized_pkg_key>-<drv_hash8>-a<attempt>.log`.
pub fn write_failure_log(
    logs_dir: &Path,
    meta: &FailureLogMetadata<'_>,
    log_tail: &[String],
) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(logs_dir)?;

    let safe_pkg = sanitize_filename_component(meta.pkg_key.as_str());
    let hash_prefix = meta
        .drv_path
        .hash_part()
        .map(|h| &h[..8.min(h.len())])
        .unwrap_or("nohash");
    let safe_hash = sanitize_filename_component(hash_prefix);
    let filename = format!(
        "run-{}-{safe_pkg}-{safe_hash}-a{}.log",
        meta.run_id, meta.attempt
    );
    let log_path = logs_dir.join(filename);

    let mut contents = String::with_capacity(512 + log_tail.len() * 64);
    let _ = writeln!(contents, "# pacer build failure log");
    let _ = writeln!(contents, "# drv: {}", meta.drv_path);
    let _ = writeln!(contents, "# pkg_key: {}", meta.pkg_key);
    let _ = writeln!(contents, "# attempt: {}", meta.attempt);
    let _ = writeln!(contents, "# cores: {}", meta.cores);
    let _ = writeln!(contents, "# phase: {}", meta.phase.unwrap_or("-"));
    let _ = writeln!(contents, "# exit_code: {}", meta.exit_code);
    let _ = writeln!(contents, "# failure_class: {}", meta.failure_class);
    let _ = writeln!(contents, "# oom_source: {}", meta.oom_source);
    let _ = writeln!(contents, "# timestamp: {}", meta.timestamp_unix);
    let _ = writeln!(contents, "# --- build log tail ---");
    for line in log_tail {
        contents.push_str(line);
        contents.push('\n');
    }

    std::fs::write(&log_path, contents)?;
    Ok(log_path)
}

pub(super) struct TrackerInit {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub child_cancel: BuildCancel,
    pub out_link: Option<PathBuf>,
    pub started_unix: i64,
    pub started_ms: i64,
    pub host_threads: u16,
    pub slice_oom_kills_at_start: Option<u64>,
}

pub(super) struct RunningBuildTracker {
    pub drv_path: DrvPath,
    pub drv_hash: String,
    pub pkg_key: PkgKey,
    pub child_cancel: BuildCancel,
    pub out_link: Option<PathBuf>,
    pub started_at: TokioInstant,
    pub started_unix: i64,
    pub started_ms: i64,
    host_threads: u16,
    pub slice_oom_kills_at_start: Option<u64>,
    pub preempted: bool,
    seen_cgroup_v2: bool,
    seen_proc_solo: bool,
    peak_anon_commit_bytes: u64,
    peak_total_mem_bytes: u64,
    cgroup_memory_peak_bytes: Option<u64>,
    peak_swap_bytes: Option<u64>,
    peak_pids: Option<u32>,
    last_cpu_user_sec: f64,
    last_cpu_sys_sec: f64,
    last_io_read_bytes: u64,
    last_io_write_bytes: u64,
    pub max_oom_kill_count: u64,
    pub current_phase: Option<String>,
    active_phase_span: Option<(String, i64)>,
    completed_phase_spans: Vec<PhaseSpan>,
    build_phase_cpu_sec: f64,
    prev_total_cpu_sec: f64,
    cpu_window: VecDeque<(f64, f64)>,
    peak_active_cores: Option<f64>,
}

impl RunningBuildTracker {
    pub(super) fn new(init: TrackerInit) -> Self {
        let drv_hash = init.drv_path.hash_part().unwrap_or_default().to_owned();
        Self {
            drv_path: init.drv_path,
            drv_hash,
            pkg_key: init.pkg_key,
            child_cancel: init.child_cancel,
            out_link: init.out_link,
            started_at: TokioInstant::now(),
            started_unix: init.started_unix,
            started_ms: init.started_ms,
            host_threads: init.host_threads.max(1),
            slice_oom_kills_at_start: init.slice_oom_kills_at_start,
            preempted: false,
            seen_cgroup_v2: false,
            seen_proc_solo: false,
            peak_anon_commit_bytes: 0,
            peak_total_mem_bytes: 0,
            cgroup_memory_peak_bytes: None,
            peak_swap_bytes: None,
            peak_pids: None,
            last_cpu_user_sec: 0.0,
            last_cpu_sys_sec: 0.0,
            last_io_read_bytes: 0,
            last_io_write_bytes: 0,
            max_oom_kill_count: 0,
            current_phase: None,
            active_phase_span: None,
            completed_phase_spans: Vec::new(),
            build_phase_cpu_sec: 0.0,
            prev_total_cpu_sec: 0.0,
            cpu_window: VecDeque::new(),
            peak_active_cores: None,
        }
    }

    pub(super) fn saw_sample(&self) -> bool {
        self.seen_cgroup_v2 || self.seen_proc_solo
    }

    pub(super) fn attribution_source(&self) -> AttributionSource {
        if self.seen_cgroup_v2 {
            AttributionSource::CgroupV2
        } else if self.seen_proc_solo {
            AttributionSource::ProcSolo
        } else {
            AttributionSource::LogOnly
        }
    }

    pub(super) fn record_phase_transition(&mut self, phase: String, elapsed_sec: f64) {
        let elapsed_ms = if elapsed_sec.is_finite() && elapsed_sec > 0.0 {
            (elapsed_sec * 1000.0).round() as i64
        } else {
            0
        };
        let transition_ms = self.started_ms.saturating_add(elapsed_ms);
        if let Some((prev_phase, prev_start_ms)) = self.active_phase_span.take() {
            let dur_ms = transition_ms.saturating_sub(prev_start_ms).max(0) as u64;
            self.completed_phase_spans.push(PhaseSpan {
                phase: prev_phase,
                start_ms: prev_start_ms,
                dur_ms,
            });
        }
        self.current_phase = Some(phase.clone());
        self.active_phase_span = Some((phase, transition_ms));
    }

    /// Resolves the ordered phase timeline for persistence in `phase_timeline_json`.
    ///
    /// Prefers the real ordered timeline captured by `LogStreamParser` (`outcome.phase_timeline`);
    /// falls back to live `WorkerEvent::PhaseChanged` transitions (for simulated backends), and
    /// finally synthesizes sequential spans from `outcome.phase_durations` in canonical Nix order.
    pub(super) fn resolve_phase_timeline(
        &self,
        finished_ms: i64,
        outcome_timeline: &[PhaseSpan],
        phase_durations: &BTreeMap<String, f64>,
    ) -> Option<Vec<PhaseSpan>> {
        if !outcome_timeline.is_empty() {
            return Some(outcome_timeline.to_vec());
        }
        let mut spans = self.completed_phase_spans.clone();
        if let Some((phase, start_ms)) = &self.active_phase_span {
            let dur_ms = finished_ms.saturating_sub(*start_ms).max(0) as u64;
            spans.push(PhaseSpan {
                phase: phase.clone(),
                start_ms: *start_ms,
                dur_ms,
            });
        }
        if !spans.is_empty() {
            return Some(spans);
        }
        synthesize_phase_timeline_from_durations(self.started_ms, phase_durations)
    }

    pub(super) fn record_sample(&mut self, sample: &CgroupSample, elapsed_sec: f64) {
        let stats = &sample.stats;
        // Ignore zero-activity unpopulated cgroup snapshots (e.g. leftover empty cgroups before
        // the real build cgroup appears) so they never pollute peak RAM or attribution.
        if stats.pids_current == 0
            && stats.live_commit_bytes() == 0
            && stats.cpu_user_sec == 0.0
            && stats.cpu_sys_sec == 0.0
            && stats.oom_kill_count == 0
        {
            return;
        }

        match sample.source {
            AttributionSource::CgroupV2 => self.seen_cgroup_v2 = true,
            AttributionSource::ProcSolo => self.seen_proc_solo = true,
            AttributionSource::LogOnly => {}
        }

        let raw_total_cpu = stats.cpu_user_sec + stats.cpu_sys_sec;
        let total_cpu = if raw_total_cpu.is_finite() && raw_total_cpu > 0.0 {
            raw_total_cpu
        } else {
            0.0
        };
        let monotonic_cpu = self.prev_total_cpu_sec.max(total_cpu);
        let delta = (monotonic_cpu - self.prev_total_cpu_sec).max(0.0);
        if is_build_phase(self.current_phase.as_deref()) {
            self.build_phase_cpu_sec += delta;
        }
        self.prev_total_cpu_sec = monotonic_cpu;

        if sample.source != AttributionSource::LogOnly
            && elapsed_sec.is_finite()
            && elapsed_sec >= 0.0
        {
            self.update_peak_active_cores(elapsed_sec, monotonic_cpu);
        }

        self.peak_anon_commit_bytes = self.peak_anon_commit_bytes.max(stats.anon_commit_bytes());
        self.peak_total_mem_bytes = self.peak_total_mem_bytes.max(stats.live_commit_bytes());
        self.cgroup_memory_peak_bytes = self
            .cgroup_memory_peak_bytes
            .max(stats.memory_peak_bytes.or(Some(stats.memory_current_bytes)));
        self.peak_swap_bytes = self
            .peak_swap_bytes
            .max(stats.swap_peak_bytes.or(Some(stats.swap_current_bytes)));
        self.peak_pids = self
            .peak_pids
            .max(stats.pids_peak.or(Some(stats.pids_current)));
        self.last_cpu_user_sec = self.last_cpu_user_sec.max(stats.cpu_user_sec);
        self.last_cpu_sys_sec = self.last_cpu_sys_sec.max(stats.cpu_sys_sec);
        self.last_io_read_bytes = self.last_io_read_bytes.max(stats.io_read_bytes);
        self.last_io_write_bytes = self.last_io_write_bytes.max(stats.io_write_bytes);
        self.max_oom_kill_count = self.max_oom_kill_count.max(stats.oom_kill_count);
    }

    fn update_peak_active_cores(&mut self, elapsed_sec: f64, total_cpu_sec: f64) {
        if let Some(&(last_t, _)) = self.cpu_window.back() {
            if elapsed_sec < last_t {
                self.cpu_window.clear();
                self.cpu_window.push_back((elapsed_sec, total_cpu_sec));
            } else if elapsed_sec - last_t < PEAK_ACTIVE_CORES_MIN_PUSH_GAP_SEC
                && self.cpu_window.len() >= 2
            {
                if let Some(back) = self.cpu_window.back_mut() {
                    *back = (elapsed_sec, total_cpu_sec);
                }
            } else {
                self.cpu_window.push_back((elapsed_sec, total_cpu_sec));
            }
        } else {
            self.cpu_window.push_back((elapsed_sec, total_cpu_sec));
        }

        // Retain the newest anchor still >= 2.0s old so steady-state 200ms polls measure a ~2s
        // rolling CPU rate without losing transient compile bursts.
        while self.cpu_window.len() >= 2 {
            let oldest_age = elapsed_sec - self.cpu_window[0].0;
            let next_age = elapsed_sec - self.cpu_window[1].0;
            if next_age >= PEAK_ACTIVE_CORES_WINDOW_SEC
                || (oldest_age > 2.0 * PEAK_ACTIVE_CORES_WINDOW_SEC
                    && next_age >= PEAK_ACTIVE_CORES_MIN_SPAN_SEC)
            {
                self.cpu_window.pop_front();
            } else {
                break;
            }
        }

        if self.cpu_window.len() >= 2
            && let (Some(&(anchor_t, anchor_cpu)), Some(&(latest_t, latest_cpu))) =
                (self.cpu_window.front(), self.cpu_window.back())
        {
            let span = latest_t - anchor_t;
            if span >= PEAK_ACTIVE_CORES_MIN_SPAN_SEC {
                let delta_cpu = (latest_cpu - anchor_cpu).max(0.0);
                let rate = (delta_cpu / span).clamp(0.0, f64::from(self.host_threads.max(1)));
                if rate.is_finite() {
                    self.peak_active_cores =
                        Some(self.peak_active_cores.map_or(rate, |prev| prev.max(rate)));
                }
            }
        }
    }

    pub(super) fn to_summary(&self) -> CgroupSummary {
        CgroupSummary {
            cpu_user_sec: Some(self.last_cpu_user_sec),
            cpu_sys_sec: Some(self.last_cpu_sys_sec),
            build_phase_cpu_sec: (self.build_phase_cpu_sec > 0.0)
                .then_some(self.build_phase_cpu_sec),
            peak_active_cores: self.peak_active_cores,
            peak_anon_commit_bytes: (self.peak_anon_commit_bytes > 0)
                .then_some(self.peak_anon_commit_bytes),
            peak_total_mem_bytes: (self.peak_total_mem_bytes > 0)
                .then_some(self.peak_total_mem_bytes),
            cgroup_memory_peak_bytes: self.cgroup_memory_peak_bytes,
            peak_swap_bytes: self.peak_swap_bytes,
            peak_pids: self.peak_pids,
            io_read_bytes: self.seen_cgroup_v2.then_some(self.last_io_read_bytes),
            io_write_bytes: self.seen_cgroup_v2.then_some(self.last_io_write_bytes),
            oom_kill_count: self.max_oom_kill_count,
        }
    }
}

pub(super) struct SampleMeta {
    pub preempted: bool,
    pub succeeded: bool,
    pub failure_class: Option<FailureClass>,
    pub flaky_pass: bool,
    pub finished_at: i64,
    pub started_ms: i64,
    pub finished_ms: i64,
    pub phase_timeline: Option<Vec<PhaseSpan>>,
    pub log_path: Option<String>,
}

pub(super) fn synthesize_phase_timeline_from_durations(
    started_ms: i64,
    phase_durations: &BTreeMap<String, f64>,
) -> Option<Vec<PhaseSpan>> {
    if phase_durations.is_empty() {
        return None;
    }

    let mut ordered_keys: Vec<&str> = Vec::with_capacity(phase_durations.len());
    for &canonical in CANONICAL_NIX_PHASES {
        if phase_durations.contains_key(canonical) {
            ordered_keys.push(canonical);
        }
    }
    for key in phase_durations.keys() {
        if !CANONICAL_NIX_PHASES.contains(&key.as_str()) {
            ordered_keys.push(key.as_str());
        }
    }

    let mut cursor_ms = started_ms;
    let mut spans = Vec::with_capacity(ordered_keys.len());
    for phase in ordered_keys {
        let secs = phase_durations.get(phase).copied().unwrap_or(0.0);
        if !secs.is_finite() || secs <= 0.0 {
            continue;
        }
        let dur_ms = (secs * 1000.0).round() as u64;
        if dur_ms == 0 {
            continue;
        }
        spans.push(PhaseSpan {
            phase: phase.to_owned(),
            start_ms: cursor_ms,
            dur_ms,
        });
        cursor_ms = cursor_ms.saturating_add(i64::try_from(dur_ms).unwrap_or(i64::MAX));
    }

    (!spans.is_empty()).then_some(spans)
}

pub(super) fn merge_telemetry(
    tracker: &RunningBuildTracker,
    active: &ActiveBuild,
    cgroup_attribution_available: bool,
    outcome: &mut BuildOutcome,
) {
    if tracker.saw_sample() {
        let tracked = tracker.to_summary();
        match &mut outcome.cgroup_summary {
            Some(existing) => {
                existing.cpu_user_sec = max_opt_f64(existing.cpu_user_sec, tracked.cpu_user_sec);
                existing.cpu_sys_sec = max_opt_f64(existing.cpu_sys_sec, tracked.cpu_sys_sec);
                existing.build_phase_cpu_sec =
                    max_opt_f64(existing.build_phase_cpu_sec, tracked.build_phase_cpu_sec);
                existing.peak_active_cores =
                    max_opt_f64(existing.peak_active_cores, tracked.peak_active_cores);
                existing.peak_anon_commit_bytes = existing
                    .peak_anon_commit_bytes
                    .max(tracked.peak_anon_commit_bytes);
                existing.peak_total_mem_bytes = existing
                    .peak_total_mem_bytes
                    .max(tracked.peak_total_mem_bytes);
                existing.cgroup_memory_peak_bytes = existing
                    .cgroup_memory_peak_bytes
                    .max(tracked.cgroup_memory_peak_bytes);
                existing.peak_swap_bytes = existing.peak_swap_bytes.max(tracked.peak_swap_bytes);
                existing.peak_pids = existing.peak_pids.max(tracked.peak_pids);
                existing.io_read_bytes = existing.io_read_bytes.max(tracked.io_read_bytes);
                existing.io_write_bytes = existing.io_write_bytes.max(tracked.io_write_bytes);
                existing.oom_kill_count = existing.oom_kill_count.max(tracked.oom_kill_count);
            }
            None => {
                outcome.cgroup_summary = Some(tracked);
                outcome.attribution_source = tracker.attribution_source();
                // Sub-200ms builds are shorter than one cgroup poll interval, so even a captured
                // sample may miss peak RSS; retain wall-time learning as `WallOnly`.
                outcome.telemetry_completeness = if outcome.wall_sec < SHORT_BUILD_WALL_ONLY_SEC {
                    TelemetryCompleteness::WallOnly
                } else {
                    TelemetryCompleteness::Full
                };
            }
        }
    } else if outcome.cgroup_summary.is_none()
        && outcome.wall_sec < SHORT_BUILD_NO_SAMPLE_WALL_ONLY_SEC
        && cgroup_attribution_available
    {
        // Builds under 1s can finish before the 200ms cgroup poller observes their transient
        // cgroup; tag as `CgroupV2 + WallOnly` to keep wall-time learning without recording 0 RAM.
        outcome.attribution_source = AttributionSource::CgroupV2;
        outcome.telemetry_completeness = TelemetryCompleteness::WallOnly;
    }

    // `ProcSolo` attributes all `nixbld*` processes to one job, so any concurrency invalidates
    // its RAM/CPU attribution for profile aggregation.
    if outcome.attribution_source == AttributionSource::ProcSolo && active.concurrent_jobs_max > 1 {
        outcome.telemetry_completeness = TelemetryCompleteness::WallOnly;
    }
}

pub(super) fn build_sample_record(
    run_id: i64,
    node: &DagNode,
    active: &ActiveBuild,
    outcome: &BuildOutcome,
    caps: &HostCapabilities,
    meta: SampleMeta,
) -> BuildSample {
    let phase_durations_json =
        serde_json::to_string(&outcome.phase_durations).unwrap_or_else(|_| "{}".to_owned());
    let detected_flags_json =
        serde_json::to_string(&outcome.detected_flags).unwrap_or_else(|_| "{}".to_owned());
    let phase_timeline_json = meta
        .phase_timeline
        .as_ref()
        .and_then(|spans| serde_json::to_string(spans).ok());
    let cg = outcome.cgroup_summary.as_ref();

    BuildSample {
        sample_id: None,
        run_id: Some(run_id),
        drv_path: node.drv_path.clone(),
        pkg_key: node.pkg_key.clone(),
        pname: node.pname.clone(),
        version: node.version.clone(),
        assigned_mode: active.mode,
        mode_source: active.mode_source,
        assigned_cores: active.assigned_cores,
        concurrent_jobs_start: active.concurrent_jobs_start,
        concurrent_jobs_max: active.concurrent_jobs_max,
        wall_sec: outcome.wall_sec,
        phase_durations_json,
        detected_flags_json,
        cpu_user_sec: cg.and_then(|c| c.cpu_user_sec),
        cpu_sys_sec: cg.and_then(|c| c.cpu_sys_sec),
        build_phase_cpu_sec: cg.and_then(|c| c.build_phase_cpu_sec),
        peak_anon_commit_bytes: cg.and_then(|c| c.peak_anon_commit_bytes),
        peak_total_mem_bytes: cg.and_then(|c| c.peak_total_mem_bytes),
        cgroup_memory_peak_bytes: cg.and_then(|c| c.cgroup_memory_peak_bytes),
        peak_swap_bytes: cg.and_then(|c| c.peak_swap_bytes),
        peak_pids: cg.and_then(|c| c.peak_pids),
        io_read_bytes: cg.and_then(|c| c.io_read_bytes),
        io_write_bytes: cg.and_then(|c| c.io_write_bytes),
        attribution_source: outcome.attribution_source,
        telemetry_completeness: outcome.telemetry_completeness,
        oom_killed: outcome.oom_killed,
        oom_attribution_source: outcome.oom_attribution_source,
        preempted: meta.preempted,
        exit_code: outcome.exit_code,
        succeeded: meta.succeeded,
        failure_class: meta.failure_class,
        failed_phase: (!meta.succeeded)
            .then(|| outcome.last_phase.clone())
            .flatten(),
        retry_count: active.attempt.saturating_sub(1),
        flaky_pass: meta.flaky_pass,
        pressure_band_at_start: active.pressure_band_at_start,
        mem_avail_at_start: Some(active.mem_avail_at_start),
        host_mem_total_bytes: (caps.mem_total_bytes > 0).then_some(caps.mem_total_bytes),
        host_threads: (caps.host_threads > 0).then_some(caps.host_threads),
        finished_at: meta.finished_at,
        started_ms: Some(meta.started_ms),
        finished_ms: Some(meta.finished_ms),
        phase_timeline_json,
        log_path: meta.log_path,
        peak_active_cores: cg.and_then(|c| c.peak_active_cores),
    }
}

fn max_opt_f64(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (a, b) => a.or(b),
    }
}

pub(super) fn virtual_unix(start_unix: i64, elapsed_sec: f64) -> i64 {
    let delta_sec = if elapsed_sec.is_finite() && elapsed_sec > 0.0 {
        elapsed_sec as i64
    } else {
        0
    };
    start_unix.saturating_add(delta_sec)
}

pub(super) fn virtual_unix_ms(start_unix_ms: i64, elapsed_sec: f64) -> i64 {
    let delta_ms = if elapsed_sec.is_finite() && elapsed_sec > 0.0 {
        (elapsed_sec * 1000.0).round() as i64
    } else {
        0
    };
    start_unix_ms.saturating_add(delta_ms)
}
