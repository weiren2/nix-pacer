use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};

use crate::config::matcher::{
    PolicyMatcher, detect_fod, is_empirical_applicable, profile_disqualifies_lightweight,
};
use crate::config::policy::PolicyConfig;
use crate::control::admission::{
    AdmissionConfig, AdmissionController, LaunchCandidate, PlannedLaunch, sample_ram_commit_bytes,
};
use crate::control::drain::{DEFAULT_GIANT_WAIT_SEC, DrainController, TopReadyJob};
use crate::control::sizer::{
    SizerCandidate, effective_admit_mem_bytes, min_parallel_cores, pool_min_parallel_cores,
    resolve_core_bounds,
};
use crate::dag::graph::{BuildDag, DagNode, DagStats};
use crate::nix::gcroot::{GcRootGuard, allocate_link_path};
use crate::probe::host_thread_count;
use crate::profiler::aggregator::{
    ROLLING_WINDOW, aggregate_profile_with_fallback, is_build_phase, should_reprobe_parallelism,
};
use crate::profiler::identity::pkg_key;
use crate::scheduler::classify::{
    FailureInput, active_phase_tail, classify_failure_report, classify_to_dag_spec,
    detect_parallel_make_race, resolve_node_timing,
};
use crate::scheduler::retry::{RetryDecision, RetryDecisionInput, decide_retry};
use crate::store::db::Store;
use crate::types::{
    ActivateAction, ActiveBuild, ActiveBuildSummary, AttributionSource, BuildCancel, BuildKind,
    BuildMetrics, BuildOutcome, BuildRequest, BuildSample, CgroupSample, CgroupSummary,
    CgroupTarget, DaemonConfig, DeferReason, DetectedFlags, DrainTarget, DrvMeta, DrvPath,
    DrvStateRecord, DrvStateStatus, DryRunPlan, FailureClass, FailureReport, HostCapabilities,
    ModeSource, NixBackend, NixPassthroughArgs, NodeState, OomAttributionSource, PhaseSpan, PkgKey,
    PkgProfile, RunOutcome, RunTelemetrySample, ScheduleMode, StorePath, SystemProbe,
    SystemSnapshot, TelemetryCompleteness, UiEvent, UiSink, UiSnapshot, WorkerEvent, unix_now_ms,
    unix_now_secs,
};

pub const DEFAULT_SYSTEM_POLL_INTERVAL: Duration = Duration::from_millis(500);
pub const DEFAULT_CGROUP_POLL_INTERVAL: Duration = Duration::from_millis(200);
pub const DEFAULT_UI_REFRESH_INTERVAL: Duration = Duration::from_millis(100);
pub const DEFAULT_TELEMETRY_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

const SHORT_BUILD_WALL_ONLY_SEC: f64 = 0.2;
const SHORT_BUILD_NO_SAMPLE_WALL_ONLY_SEC: f64 = 1.0;
const WORKER_EVENT_CHANNEL_CAPACITY: usize = 256;
const KERNEL_OOM_QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const TELEMETRY_FLUSH_BATCH_SIZE: usize = 10;
const MAX_FILENAME_COMPONENT_LEN: usize = 64;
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

#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub policy: PolicyConfig,
    pub admission: AdmissionConfig,
    pub system_poll_interval: Duration,
    pub cgroup_poll_interval: Duration,
    pub ui_refresh_interval: Duration,
    pub telemetry_sample_interval: Duration,
    pub giant_wait_sec: f64,
    pub retry_failed: bool,
    pub flake_ref: String,
    pub target_host: Option<String>,
    pub action: ActivateAction,
    /// When set, each build uses `--out-link` under this directory so intermediate outputs stay
    /// GC-rooted for the entire run and `top_drv` is pinned atomically with zero post-build TOCTOU.
    pub gcroot_dir: Option<PathBuf>,
    /// Directory where per-build failure log tails are saved (defaults to `None` in tests and
    /// `<state_dir>/logs` in CLI execution).
    pub logs_dir: Option<PathBuf>,
    /// Optional pre-probed capabilities from CLI startup to avoid redundant `nix config show`
    /// and `systemctl show` subprocesses.
    pub preprobed_capabilities: Option<HostCapabilities>,
    pub extra_args: NixPassthroughArgs,
}

impl SchedulerConfig {
    pub fn new(policy: PolicyConfig, flake_ref: impl Into<String>, action: ActivateAction) -> Self {
        Self {
            policy,
            admission: AdmissionConfig::default(),
            system_poll_interval: DEFAULT_SYSTEM_POLL_INTERVAL,
            cgroup_poll_interval: DEFAULT_CGROUP_POLL_INTERVAL,
            ui_refresh_interval: DEFAULT_UI_REFRESH_INTERVAL,
            telemetry_sample_interval: DEFAULT_TELEMETRY_SAMPLE_INTERVAL,
            giant_wait_sec: DEFAULT_GIANT_WAIT_SEC,
            retry_failed: false,
            flake_ref: flake_ref.into(),
            target_host: None,
            action,
            gcroot_dir: None,
            logs_dir: None,
            preprobed_capabilities: None,
            extra_args: NixPassthroughArgs::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PlannedDag {
    pub dag: BuildDag,
    pub metas: BTreeMap<DrvPath, DrvMeta>,
    pub profiles: BTreeMap<PkgKey, PkgProfile>,
}

/// Shared planning pipeline used by both `pacer plan` and `SchedulerEngine` so dry-run plans
/// and live execution always share identical orthogonal classifications, host-relative
/// memory-heaviness badges, core bounds, and critical-path ordering.
pub fn build_planned_dag(
    plan: &DryRunPlan,
    metas: BTreeMap<DrvPath, DrvMeta>,
    top_drv: &DrvPath,
    policy: &PolicyConfig,
    caps: &HostCapabilities,
    store: Option<&Store>,
    retry_failed: bool,
) -> Result<PlannedDag> {
    policy
        .validate_for_host(caps.host_threads.max(1))
        .context("policy configuration is invalid for this host")?;
    let matcher = PolicyMatcher::new(policy).context("failed to compile policy matcher")?;
    let profiles: BTreeMap<PkgKey, PkgProfile> = match store {
        Some(db) => db
            .list_all_pkg_profiles()
            .context("failed to load package profiles")?
            .into_iter()
            .map(|p| (p.pkg_key.clone(), p))
            .collect(),
        None => BTreeMap::new(),
    };

    let mut specs = BTreeMap::new();
    for drv in &plan.to_build {
        let meta = metas
            .get(drv)
            .with_context(|| format!("missing derivation metadata for {drv}"))?;
        let key = pkg_key(meta);
        let profile = profiles.get(&key);
        let explicit_outputs = plan.required_outputs.get(drv).cloned().unwrap_or_default();
        let spec = classify_to_dag_spec(&matcher, key, meta, profile, caps, explicit_outputs)
            .with_context(|| format!("failed to classify derivation {drv}"))?;
        specs.insert(drv.clone(), spec);
    }

    let green_budget = matcher
        .budgets()
        .resolved_green_cores(caps.host_threads.max(1));
    let mut dag = BuildDag::new(&plan.to_build, &metas, specs, Some(top_drv), green_budget)
        .context("failed to construct build DAG")?;

    if let Some(db) = store {
        let prior_failed = db
            .list_drv_states_by_status(DrvStateStatus::FailedPermanent)
            .context("failed to load prior permanent failures")?;
        if retry_failed {
            dag.seed_prior_tail_hashes(&prior_failed);
        } else {
            dag.seed_failed_from_records(&prior_failed)
                .context("failed to seed prior permanent failures into DAG")?;
        }
    }

    Ok(PlannedDag {
        dag,
        metas,
        profiles,
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct CompletedBuildSummary {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub wall_sec: f64,
    pub peak_mem_bytes: Option<u64>,
    pub assigned_cores: u16,
    pub attempts: u8,
}

#[derive(Debug)]
pub struct SchedulerResult {
    pub run_id: i64,
    pub outcome: RunOutcome,
    pub stats: DagStats,
    pub realized: Vec<DrvPath>,
    pub permanent_failures: Vec<(DrvPath, PkgKey, FailureReport)>,
    pub pruned: Vec<(DrvPath, DrvPath)>,
    pub profile_notices: Vec<(PkgKey, ScheduleMode, ScheduleMode, f64)>,
    pub elapsed_sec: f64,
    pub top_drv_realized: bool,
    pub top_realized_out_path: Option<StorePath>,
    pub top_gcroot: Option<GcRootGuard>,
    pub retry_attempts: usize,
    pub preemptions: usize,
    pub completed_builds: Vec<CompletedBuildSummary>,
}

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

struct RunningBuildTracker {
    drv_path: DrvPath,
    drv_hash: String,
    pkg_key: PkgKey,
    child_cancel: BuildCancel,
    out_link: Option<PathBuf>,
    started_at: TokioInstant,
    started_unix: i64,
    started_ms: i64,
    host_threads: u16,
    slice_oom_kills_at_start: Option<u64>,
    preempted: bool,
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
    max_oom_kill_count: u64,
    current_phase: Option<String>,
    active_phase_span: Option<(String, i64)>,
    completed_phase_spans: Vec<PhaseSpan>,
    build_phase_cpu_sec: f64,
    prev_total_cpu_sec: f64,
    cpu_window: VecDeque<(f64, f64)>,
    peak_active_cores: Option<f64>,
}

impl RunningBuildTracker {
    #[allow(clippy::too_many_arguments)]
    fn new(
        drv_path: DrvPath,
        pkg_key: PkgKey,
        child_cancel: BuildCancel,
        out_link: Option<PathBuf>,
        started_unix: i64,
        started_ms: i64,
        host_threads: u16,
        slice_oom_kills_at_start: Option<u64>,
    ) -> Self {
        let drv_hash = drv_path.hash_part().unwrap_or_default().to_owned();
        Self {
            drv_path,
            drv_hash,
            pkg_key,
            child_cancel,
            out_link,
            started_at: TokioInstant::now(),
            started_unix,
            started_ms,
            host_threads: host_threads.max(1),
            slice_oom_kills_at_start,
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

    fn saw_sample(&self) -> bool {
        self.seen_cgroup_v2 || self.seen_proc_solo
    }

    fn attribution_source(&self) -> AttributionSource {
        if self.seen_cgroup_v2 {
            AttributionSource::CgroupV2
        } else if self.seen_proc_solo {
            AttributionSource::ProcSolo
        } else {
            AttributionSource::LogOnly
        }
    }

    fn record_phase_transition(&mut self, phase: String, elapsed_sec: f64) {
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
    fn resolve_phase_timeline(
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

    fn record_sample(&mut self, sample: &CgroupSample, elapsed_sec: f64) {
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
        self.cgroup_memory_peak_bytes = max_opt_u64(
            self.cgroup_memory_peak_bytes,
            stats.memory_peak_bytes.or(Some(stats.memory_current_bytes)),
        );
        self.peak_swap_bytes = max_opt_u64(
            self.peak_swap_bytes,
            stats.swap_peak_bytes.or(Some(stats.swap_current_bytes)),
        );
        self.peak_pids = max_opt_u32(self.peak_pids, stats.pids_peak.or(Some(stats.pids_current)));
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

    fn to_summary(&self) -> CgroupSummary {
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

/// Mutable per-run scheduler state isolated from `SchedulerEngine` so dispatch, completion,
/// telemetry recording, and preemption helpers stay small and readable.
struct RunState {
    run_id: i64,
    top_drv: DrvPath,
    start_instant: TokioInstant,
    start_unix: i64,
    start_unix_ms: i64,
    dag: BuildDag,
    metas: BTreeMap<DrvPath, DrvMeta>,
    profiles: BTreeMap<PkgKey, PkgProfile>,
    reprobe_keys: BTreeSet<PkgKey>,
    caps: HostCapabilities,
    snapshot: SystemSnapshot,
    admission: AdmissionController,
    drain: DrainController,
    running_trackers: BTreeMap<DrvPath, RunningBuildTracker>,
    task_drvs: BTreeMap<tokio::task::Id, DrvPath>,
    join_set: JoinSet<(DrvPath, Result<BuildOutcome>)>,
    worker_tx: mpsc::Sender<WorkerEvent>,
    engine_cancel: BuildCancel,
    intermediate_gcroots: Vec<GcRootGuard>,
    top_gcroot: Option<GcRootGuard>,
    top_realized_out_path: Option<StorePath>,
    noticed_profiles: BTreeSet<PkgKey>,
    profile_notices: Vec<(PkgKey, ScheduleMode, ScheduleMode, f64)>,
    telemetry_buffer: Vec<RunTelemetrySample>,
    last_telemetry_sec: Option<f64>,
    last_exhaustion_warn_sec: Option<f64>,
    retry_attempts: usize,
    preemptions: usize,
    completed_builds: Vec<CompletedBuildSummary>,
    shutting_down: bool,
    disk_full_aborted: bool,
    probe_warned: bool,
}

impl RunState {
    fn elapsed_sec(&self) -> f64 {
        self.start_instant.elapsed().as_secs_f64()
    }

    /// Wall-clock Unix seconds that advance across system suspend (when `CLOCK_MONOTONIC` pauses)
    /// while remaining deterministic under paused Tokio virtual time in simulator tests.
    fn now_unix(&self, elapsed_sec: f64) -> i64 {
        unix_now_secs().max(virtual_unix(self.start_unix, elapsed_sec))
    }

    /// Wall-clock Unix milliseconds that advance across system suspend while remaining
    /// deterministic under paused Tokio virtual time in simulator tests.
    fn now_unix_ms(&self, elapsed_sec: f64) -> i64 {
        unix_now_ms().max(virtual_unix_ms(self.start_unix_ms, elapsed_sec))
    }

    fn refresh_active_elapsed(&mut self) {
        for (drv, tracker) in &self.running_trackers {
            let elapsed = tracker.started_at.elapsed().as_secs_f64();
            let _ = self
                .dag
                .update_active_build(drv, |a| a.elapsed_sec = elapsed);
        }
    }

    fn capture_telemetry_sample(&mut self, elapsed_sec: f64) {
        let active_vec: Vec<ActiveBuild> = self.dag.active_builds().into_iter().cloned().collect();
        let headroom = self.admission.compute_headroom(&self.snapshot, &active_vec);
        let (cores_used, core_budget) =
            compute_effective_cores(&active_vec, &self.admission, self.caps.host_threads);
        let sample = RunTelemetrySample {
            run_id: self.run_id,
            timestamp_ms: self.now_unix_ms(elapsed_sec),
            pressure_band: self.admission.band(),
            active_jobs: active_vec.len().min(usize::from(u16::MAX)) as u16,
            cores_used,
            core_budget,
            mem_avail_bytes: self.snapshot.mem.mem_available_bytes,
            effective_ram_bytes: headroom.effective_ram_bytes,
            admit_budget_bytes: headroom.admit_budget_bytes,
            arc_size_bytes: self.snapshot.zfs_arc.as_ref().map(|a| a.size_bytes),
            arc_reclaim_bytes: self
                .snapshot
                .zfs_arc
                .as_ref()
                .map(|a| a.reclaimable_bytes()),
            disk_swap_used_bytes: self.snapshot.mem.swap.disk_used_bytes,
            zram_used_bytes: self.snapshot.mem.swap.zram_used_bytes,
            psi_mem_some10: self.snapshot.psi_memory.some_avg10,
            psi_mem_full10: self.snapshot.psi_memory.full_avg10,
            psi_io_full10: self
                .snapshot
                .build_io_psi
                .as_ref()
                .map_or(self.snapshot.psi_io.full_avg10, |p| p.full_avg10),
            cpu_busy_ratio: self.snapshot.host_cpu_busy_ratio,
            psi_cpu_some10: self.snapshot.psi_cpu.as_ref().map(|p| p.some_avg10),
            user_psi_cpu_some10: self.snapshot.user_psi_cpu.as_ref().map(|p| p.some_avg10),
            system_psi_cpu_some10: self.snapshot.system_psi_cpu.as_ref().map(|p| p.some_avg10),
            non_build_busy_cores: self.snapshot.non_build_busy_cores,
        };
        self.telemetry_buffer.push(sample);
        self.last_telemetry_sec = Some(elapsed_sec);
    }

    fn build_ui_snapshot(&self, elapsed_sec: f64) -> UiSnapshot {
        let stats = self.dag.stats();
        let active_vec: Vec<ActiveBuild> = self.dag.active_builds().into_iter().cloned().collect();
        let headroom = self.admission.compute_headroom(&self.snapshot, &active_vec);
        let (cores_used, core_budget) =
            compute_effective_cores(&active_vec, &self.admission, self.caps.host_threads);
        let active_builds = active_vec
            .into_iter()
            .map(|a| ActiveBuildSummary {
                drv_path: a.drv_path,
                pkg_key: a.pkg_key,
                mode: a.mode,
                accelerator: a.accelerator,
                is_mem_heavy: a.is_mem_heavy,
                cores: a.assigned_cores,
                phase: a.current_phase,
                elapsed_sec: a.elapsed_sec,
                live_commit_bytes: a.live_commit_bytes,
                predicted_peak_bytes: a.predicted_peak_bytes,
                attempt: a.attempt,
            })
            .collect();

        UiSnapshot {
            total_nodes: stats.total,
            realized: stats.realized,
            failed: stats.failed,
            pruned: stats.pruned,
            ready: stats.ready,
            pending: stats.pending,
            pressure_band: self.admission.band(),
            drain_target: self.drain.target().clone(),
            effective_ram_bytes: headroom.effective_ram_bytes,
            admit_budget_bytes: headroom.admit_budget_bytes,
            mem_avail_bytes: self.snapshot.mem.mem_available_bytes,
            zfs_present: self.caps.zfs_present || self.snapshot.zfs_arc.is_some(),
            arc_reclaimable_bytes: headroom.arc_reclaimable_bytes,
            disk_swap_used_ratio: self.snapshot.mem.swap.disk_swap_used_ratio(),
            zram_used_ratio: self.snapshot.mem.swap.zram_used_ratio(),
            psi_mem_some10: self.snapshot.psi_memory.some_avg10,
            psi_mem_full10: self.snapshot.psi_memory.full_avg10,
            psi_io_full10: self
                .snapshot
                .build_io_psi
                .as_ref()
                .map_or(self.snapshot.psi_io.full_avg10, |p| p.full_avg10),
            cores_used,
            core_budget,
            active_builds,
            elapsed_sec,
        }
    }
}

/// Single-writer build scheduler actor owning DAG, admission controller, drain barrier,
/// and synchronous SQLite `Store` with zero shared mutexes.
pub struct SchedulerEngine {
    config: SchedulerConfig,
    backend: Arc<dyn NixBackend>,
    probe: Arc<dyn SystemProbe>,
    store: Store,
    ui: Box<dyn UiSink>,
}

impl SchedulerEngine {
    pub fn new(
        config: SchedulerConfig,
        backend: Arc<dyn NixBackend>,
        probe: Arc<dyn SystemProbe>,
        store: Store,
        ui: Box<dyn UiSink>,
    ) -> Self {
        Self {
            config,
            backend,
            probe,
            store,
            ui,
        }
    }

    pub fn into_store(self) -> Store {
        self.store
    }

    pub async fn run(
        &mut self,
        top_drv: &DrvPath,
        plan: &DryRunPlan,
        metas: BTreeMap<DrvPath, DrvMeta>,
        cancel: BuildCancel,
    ) -> Result<SchedulerResult> {
        let start_instant = TokioInstant::now();
        let start_unix_ms = unix_now_ms();
        let start_unix = start_unix_ms / 1000;

        if let Some(dir) = &self.config.gcroot_dir {
            std::fs::create_dir_all(dir).with_context(|| {
                format!("failed to prepare GC root directory {}", dir.display())
            })?;
        }

        let (caps, snapshot) = self.initialize_host_state(start_unix, &cancel).await;

        let planned = build_planned_dag(
            plan,
            metas,
            top_drv,
            &self.config.policy,
            &caps,
            Some(&self.store),
            self.config.retry_failed,
        )?;

        let run_id = self
            .store
            .create_run(
                &self.config.flake_ref,
                self.config.target_host.as_deref(),
                self.config.action,
                top_drv,
                start_unix,
            )
            .context("failed to record run start in SQLite")?;

        self.ui.on_event(&UiEvent::PlanReady {
            to_build: plan.to_build.len(),
            to_fetch: plan.to_fetch.len(),
        });

        let admission = AdmissionController::with_config(
            self.config.policy.budgets.clone(),
            caps.clone(),
            self.config.admission.clone(),
        );
        let drain = DrainController::new(self.config.policy.quiet_gate.clone())
            .with_giant_wait_sec(self.config.giant_wait_sec);
        let (worker_tx, mut worker_rx) =
            mpsc::channel::<WorkerEvent>(WORKER_EVENT_CHANNEL_CAPACITY);

        // Derive a run-scoped child cancel token so internal DiskFull aborts cancel active
        // workers without mutating the caller's signal `BuildCancel`.
        let engine_cancel = cancel.child_token();
        let shutting_down =
            engine_cancel.graceful.is_cancelled() || engine_cancel.force.is_cancelled();

        let mut reprobe_keys = BTreeSet::new();
        if self.config.policy.auto_apply_profiles {
            for (key, profile) in &planned.profiles {
                if profile.max_useful_cores.is_some()
                    || profile.observed_mode == Some(ScheduleMode::Serial)
                {
                    let recent = self
                        .store
                        .list_non_preempted_samples_for_pkg(key, ROLLING_WINDOW)
                        .unwrap_or_default();
                    if should_reprobe_parallelism(profile, &recent) {
                        reprobe_keys.insert(key.clone());
                    }
                }
            }
        }

        let mut state = RunState {
            run_id,
            top_drv: top_drv.clone(),
            start_instant,
            start_unix,
            start_unix_ms,
            dag: planned.dag,
            metas: planned.metas,
            profiles: planned.profiles,
            reprobe_keys,
            caps,
            snapshot,
            admission,
            drain,
            running_trackers: BTreeMap::new(),
            task_drvs: BTreeMap::new(),
            join_set: JoinSet::new(),
            worker_tx,
            engine_cancel,
            intermediate_gcroots: Vec::new(),
            top_gcroot: None,
            top_realized_out_path: None,
            noticed_profiles: BTreeSet::new(),
            profile_notices: Vec::new(),
            telemetry_buffer: Vec::with_capacity(TELEMETRY_FLUSH_BATCH_SIZE),
            last_telemetry_sec: None,
            last_exhaustion_warn_sec: None,
            retry_attempts: 0,
            preemptions: 0,
            completed_builds: Vec::new(),
            shutting_down,
            disk_full_aborted: false,
            probe_warned: false,
        };

        let mut sys_tick = tokio::time::interval(self.config.system_poll_interval);
        sys_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut cg_tick = tokio::time::interval(self.config.cgroup_poll_interval);
        cg_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ui_tick = tokio::time::interval(self.config.ui_refresh_interval);
        ui_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        sys_tick.tick().await;
        cg_tick.tick().await;
        ui_tick.tick().await;

        let initial_sec = state.elapsed_sec();
        if let Some((from, to)) = state
            .admission
            .update_pressure(&state.snapshot, initial_sec)
        {
            self.ui.on_event(&UiEvent::PressureChanged { from, to });
        }
        state.capture_telemetry_sample(initial_sec);

        if !state.shutting_down && !state.dag.is_complete() {
            self.try_dispatch(&mut state, initial_sec)?;
        }

        while (!state.dag.is_complete() && !state.shutting_down) || !state.join_set.is_empty() {
            tokio::select! {
                _ = state.engine_cancel.graceful.cancelled(), if !state.shutting_down => {
                    state.shutting_down = true;
                    self.ui.on_event(&UiEvent::Warning {
                        message: "cancellation received; stopping new builds and draining active children".to_owned(),
                    });
                }

                Some(ev) = worker_rx.recv() => {
                    self.handle_worker_event_live(ev, &mut state).await?;
                }

                Some(joined) = state.join_set.join_next(), if !state.join_set.is_empty() => {
                    // Worker `tx.send()` calls happen-before task exit; drain queued phase/telemetry
                    // events before removing the tracker so trailing observations are never lost.
                    while let Ok(ev) = worker_rx.try_recv() {
                        let _ = self.handle_worker_event_buffered(ev, &mut state);
                    }

                    let now_sec = state.elapsed_sec();
                    state.refresh_active_elapsed();

                    let Some((drv_path, outcome)) = self.unpack_joined_worker(joined, &mut state) else {
                        continue;
                    };
                    let Some(tracker) = state.running_trackers.remove(&drv_path) else {
                        continue;
                    };

                    let is_disk_full = self
                        .handle_build_completion(tracker, outcome, &mut state, now_sec)
                        .await?;

                    if is_disk_full {
                        state.disk_full_aborted = true;
                        state.shutting_down = true;
                        state.engine_cancel.graceful.cancel();
                    }

                    if !state.shutting_down && !state.dag.is_complete() {
                        self.try_dispatch(&mut state, now_sec)?;
                    }
                }

                _ = sys_tick.tick(), if !state.shutting_down => {
                    self.handle_system_tick(&mut state).await?;
                }

                _ = cg_tick.tick(), if !state.running_trackers.is_empty() => {
                    self.poll_all_cgroups(&mut state).await;
                }

                _ = ui_tick.tick() => {
                    state.refresh_active_elapsed();
                    let ui_snap = state.build_ui_snapshot(state.elapsed_sec());
                    self.ui.on_snapshot(&ui_snap);
                }
            }
        }

        while let Ok(ev) = worker_rx.try_recv() {
            let _ = self.handle_worker_event_buffered(ev, &mut state);
        }

        self.finalize_run(state)
    }

    async fn initialize_host_state(
        &mut self,
        start_unix: i64,
        cancel: &BuildCancel,
    ) -> (HostCapabilities, SystemSnapshot) {
        let mut caps = match self.config.preprobed_capabilities.clone() {
            Some(preprobed) => preprobed,
            None => {
                let base_caps = self.probe.host_capabilities().await;
                let daemon = match self.backend.probe_daemon_config(cancel.child_token()).await {
                    Ok(cfg) => cfg,
                    Err(err) => {
                        self.ui.on_event(&UiEvent::Warning {
                            message: format!(
                                "failed to probe nix-daemon config ({err}); using defaults"
                            ),
                        });
                        DaemonConfig::default()
                    }
                };
                base_caps.with_daemon(daemon)
            }
        };

        let mut snapshot = match self.probe.sample_system().await {
            Ok(snap) => snap,
            Err(err) => {
                self.ui.on_event(&UiEvent::Warning {
                    message: format!("initial system probe failed ({err}); using defaults"),
                });
                SystemSnapshot {
                    timestamp_unix: start_unix,
                    host_threads: caps.host_threads.max(host_thread_count()),
                    ..Default::default()
                }
            }
        };

        if caps.host_threads == 0 {
            caps.host_threads = if snapshot.host_threads > 0 {
                snapshot.host_threads
            } else {
                host_thread_count()
            };
        }
        if caps.online_threads == 0 {
            caps.online_threads = caps.host_threads;
        }
        if caps.mem_total_bytes == 0 {
            caps.mem_total_bytes = snapshot.mem.mem_total_bytes;
        }
        if snapshot.host_threads == 0 {
            snapshot.host_threads = caps.host_threads;
        }
        (caps, snapshot)
    }

    async fn handle_system_tick(&mut self, state: &mut RunState) -> Result<()> {
        match self.probe.sample_system().await {
            Ok(snap) => {
                state.snapshot = snap;
                if state.snapshot.host_threads == 0 {
                    state.snapshot.host_threads = state.caps.host_threads;
                }
                state.probe_warned = false;
            }
            Err(err) => {
                if !state.probe_warned {
                    self.ui.on_event(&UiEvent::Warning {
                        message: format!("system probe failed ({err}); retaining last snapshot"),
                    });
                    state.probe_warned = true;
                }
            }
        }

        let now_sec = state.elapsed_sec();
        state.refresh_active_elapsed();

        if let Some((from, to)) = state.admission.update_pressure(&state.snapshot, now_sec) {
            self.ui.on_event(&UiEvent::PressureChanged { from, to });
        }

        self.record_telemetry_if_due(state, now_sec)?;

        let active_vec: Vec<ActiveBuild> = state.dag.active_builds().into_iter().cloned().collect();
        if let Some(victim_drv) = state.admission.check_preemption(&active_vec, now_sec)
            && let Some(tracker) = state.running_trackers.get_mut(&victim_drv)
        {
            tracker.preempted = true;
            let _ = state
                .dag
                .update_active_build(&victim_drv, |a| a.preempting = true);
            tracker.child_cancel.graceful.cancel();
        }

        if !state.dag.is_complete() {
            self.try_dispatch(state, now_sec)?;
        }
        Ok(())
    }

    fn record_telemetry_if_due(&mut self, state: &mut RunState, now_sec: f64) -> Result<()> {
        let interval_sec = self.config.telemetry_sample_interval.as_secs_f64();
        let due = state
            .last_telemetry_sec
            .is_none_or(|prev| now_sec - prev >= interval_sec);
        if due {
            state.capture_telemetry_sample(now_sec);
            if state.telemetry_buffer.len() >= TELEMETRY_FLUSH_BATCH_SIZE {
                self.flush_telemetry(state)?;
            }
        }
        Ok(())
    }

    fn flush_telemetry(&mut self, state: &mut RunState) -> Result<()> {
        if state.telemetry_buffer.is_empty() {
            return Ok(());
        }
        self.store
            .insert_run_telemetry_batch(&state.telemetry_buffer)
            .context("failed to persist run telemetry samples")?;
        state.telemetry_buffer.clear();
        Ok(())
    }

    fn unpack_joined_worker(
        &mut self,
        joined: std::result::Result<(DrvPath, Result<BuildOutcome>), tokio::task::JoinError>,
        state: &mut RunState,
    ) -> Option<(DrvPath, BuildOutcome)> {
        match joined {
            Ok((drv, Ok(out))) => {
                state.task_drvs.retain(|_, d| d != &drv);
                Some((drv, out))
            }
            Ok((drv, Err(err))) => {
                state.task_drvs.retain(|_, d| d != &drv);
                Some((drv.clone(), synthetic_error_outcome(drv, &err)))
            }
            Err(join_err) => {
                let Some(drv) = state.task_drvs.remove(&join_err.id()) else {
                    self.ui.on_event(&UiEvent::Warning {
                        message: format!("untracked worker task panicked: {join_err}"),
                    });
                    return None;
                };
                let err = anyhow!("worker task panicked: {join_err}");
                self.ui.on_event(&UiEvent::Warning {
                    message: format!("worker for {drv} panicked: {join_err}"),
                });
                Some((drv.clone(), synthetic_error_outcome(drv, &err)))
            }
        }
    }

    fn finalize_run(&mut self, mut state: RunState) -> Result<SchedulerResult> {
        let elapsed_sec = state.elapsed_sec();
        let finished_unix = state.now_unix(elapsed_sec);

        state.capture_telemetry_sample(elapsed_sec);
        self.flush_telemetry(&mut state)?;

        let stats = state.dag.stats();
        let outcome = if state.disk_full_aborted {
            RunOutcome::AbortedDiskFull
        } else if state.shutting_down && !stats.all_realized() {
            RunOutcome::Interrupted
        } else if stats.all_realized() {
            RunOutcome::Succeeded
        } else {
            RunOutcome::PartialFailed
        };

        self.store
            .finish_run(state.run_id, outcome, finished_unix)
            .context("failed to record run outcome in SQLite")?;

        let final_ui_snap = state.build_ui_snapshot(elapsed_sec);
        self.ui.on_snapshot(&final_ui_snap);
        self.ui.on_event(&UiEvent::RunFinished {
            outcome,
            realized: stats.realized,
            failed: stats.failed,
            pruned: stats.pruned,
            elapsed_sec,
        });
        self.ui.finish();

        // Intermediate roots kept the closure safe during execution; once `top_gcroot` pins the
        // realized closure (or the run ends), intermediate symlinks can drop cleanly.
        drop(state.intermediate_gcroots);

        let mut realized = Vec::new();
        let mut permanent_failures = Vec::new();
        let mut pruned = Vec::new();
        for node in state.dag.nodes() {
            match &node.state {
                NodeState::Realized(_) => realized.push(node.drv_path.clone()),
                NodeState::FailedPermanent(rep) => {
                    permanent_failures.push((
                        node.drv_path.clone(),
                        node.pkg_key.clone(),
                        rep.clone(),
                    ));
                }
                NodeState::Pruned { blocked_by } => {
                    pruned.push((node.drv_path.clone(), blocked_by.clone()));
                }
                _ => {}
            }
        }

        let top_drv_realized = if state.dag.is_empty() {
            true
        } else {
            state
                .dag
                .node(&state.top_drv)
                .map(|n| matches!(n.state, NodeState::Realized(_)))
                .unwrap_or(stats.all_realized())
        };

        Ok(SchedulerResult {
            run_id: state.run_id,
            outcome,
            stats,
            realized,
            permanent_failures,
            pruned,
            profile_notices: state.profile_notices,
            elapsed_sec,
            top_drv_realized,
            top_realized_out_path: state.top_realized_out_path,
            top_gcroot: state.top_gcroot,
            retry_attempts: state.retry_attempts,
            preemptions: state.preemptions,
            completed_builds: state.completed_builds,
        })
    }

    async fn poll_all_cgroups(&self, state: &mut RunState) {
        let solo_mode = state.running_trackers.len() == 1;
        let mut polls = JoinSet::new();
        for tracker in state.running_trackers.values() {
            let probe = Arc::clone(&self.probe);
            let target = CgroupTarget {
                drv_path: tracker.drv_path.clone(),
                drv_hash: tracker.drv_hash.clone(),
                solo_mode,
            };
            polls.spawn(async move {
                let res = probe.sample_cgroup(&target).await;
                (target.drv_path, res)
            });
        }

        while let Some(joined) = polls.join_next().await {
            if let Ok((drv_path, Ok(Some(sample)))) = joined
                && let Some(tracker) = state.running_trackers.get_mut(&drv_path)
            {
                let elapsed = tracker.started_at.elapsed().as_secs_f64();
                tracker.record_sample(&sample, elapsed);
                if tracker.saw_sample() {
                    let ram_commit = sample_ram_commit_bytes(&sample.stats, &state.snapshot);
                    let _ = state.dag.update_active_build(&drv_path, |a| {
                        a.live_commit_bytes = sample.stats.live_commit_bytes();
                        a.ram_commit_bytes = ram_commit;
                        a.elapsed_sec = elapsed;
                    });
                }
            }
        }
    }

    /// Processes a live worker event, sampling cgroup CPU immediately at `buildPhase` entry/exit
    /// boundaries so `build_phase_cpu_sec` does not lose up to 200ms of phase-tail CPU, and
    /// dispatching immediately when a build enters a safe tail phase and frees cores/headroom.
    async fn handle_worker_event_live(
        &mut self,
        ev: WorkerEvent,
        state: &mut RunState,
    ) -> Result<()> {
        if let WorkerEvent::PhaseChanged {
            ref drv_path,
            ref phase,
            ..
        } = ev
            && let Some(tracker) = state.running_trackers.get(drv_path)
            && (is_build_phase(tracker.current_phase.as_deref())
                || is_build_phase(Some(phase.as_str())))
        {
            let target = CgroupTarget {
                drv_path: tracker.drv_path.clone(),
                drv_hash: tracker.drv_hash.clone(),
                solo_mode: state.running_trackers.len() == 1,
            };
            if let Ok(Some(sample)) = self.probe.sample_cgroup(&target).await
                && let Some(t) = state.running_trackers.get_mut(drv_path)
            {
                let elapsed = t.started_at.elapsed().as_secs_f64();
                t.record_sample(&sample, elapsed);
                if t.saw_sample() {
                    let ram_commit = sample_ram_commit_bytes(&sample.stats, &state.snapshot);
                    let _ = state.dag.update_active_build(drv_path, |a| {
                        a.live_commit_bytes = sample.stats.live_commit_bytes();
                        a.ram_commit_bytes = ram_commit;
                        a.elapsed_sec = elapsed;
                    });
                }
            }
        }

        let entered_safe_tail = self.handle_worker_event_buffered(ev, state);
        if entered_safe_tail && !state.shutting_down && !state.dag.is_complete() {
            let now_sec = state.elapsed_sec();
            state.refresh_active_elapsed();
            self.try_dispatch(state, now_sec)?;
        }
        Ok(())
    }

    fn handle_worker_event_buffered(&mut self, ev: WorkerEvent, state: &mut RunState) -> bool {
        match ev {
            WorkerEvent::PhaseChanged {
                drv_path,
                phase,
                elapsed_sec,
            } => {
                let mut entered_safe_tail = false;
                if let Some(tracker) = state.running_trackers.get_mut(&drv_path) {
                    tracker.record_phase_transition(phase.clone(), elapsed_sec);
                    let pkg_key = tracker.pkg_key.clone();
                    let _ = state.dag.update_active_build(&drv_path, |a| {
                        let was_safe_tail = a.is_in_safe_tail();
                        a.update_phase(Some(phase.clone()));
                        entered_safe_tail = !was_safe_tail && a.is_in_safe_tail();
                    });
                    self.ui.on_event(&UiEvent::BuildPhase {
                        drv_path,
                        pkg_key,
                        phase,
                    });
                }
                entered_safe_tail
            }
            WorkerEvent::Telemetry { drv_path, stats } => {
                let source = if self.probe.cgroup_attribution_available() {
                    AttributionSource::CgroupV2
                } else if state.running_trackers.len() == 1 {
                    AttributionSource::ProcSolo
                } else {
                    AttributionSource::LogOnly
                };
                if let Some(tracker) = state.running_trackers.get_mut(&drv_path) {
                    let elapsed = tracker.started_at.elapsed().as_secs_f64();
                    tracker.record_sample(
                        &CgroupSample {
                            stats: stats.clone(),
                            source,
                        },
                        elapsed,
                    );
                    if tracker.saw_sample() {
                        let ram_commit = sample_ram_commit_bytes(&stats, &state.snapshot);
                        let _ = state.dag.update_active_build(&drv_path, |a| {
                            a.live_commit_bytes = stats.live_commit_bytes();
                            a.ram_commit_bytes = ram_commit;
                            a.elapsed_sec = elapsed;
                        });
                    }
                }
                false
            }
            WorkerEvent::Started { .. } => false,
        }
    }

    fn try_dispatch(&mut self, state: &mut RunState, now_sec: f64) -> Result<()> {
        let host_threads = state.caps.host_threads.max(1);
        let host_mem_total = if state.snapshot.mem.mem_total_bytes > 0 {
            state.snapshot.mem.mem_total_bytes
        } else {
            state.caps.mem_total_bytes
        };
        let auto_apply = self.config.policy.auto_apply_profiles;

        let active_vec: Vec<ActiveBuild> = state.dag.active_builds().into_iter().cloned().collect();
        self.update_drain_barrier(state, &active_vec, host_threads, host_mem_total, now_sec);

        let plan = {
            let ready_fetch_nodes = state.dag.ready_fetch_candidates();
            let ready_lw_nodes = state.dag.ready_lightweight_candidates();
            let ready_compute_nodes = state.dag.ready_compute_candidates();
            if ready_fetch_nodes.is_empty()
                && ready_lw_nodes.is_empty()
                && ready_compute_nodes.is_empty()
            {
                return Ok(());
            }

            let ready_fetch: Vec<LaunchCandidate<'_>> = ready_fetch_nodes
                .iter()
                .map(|n| {
                    node_launch_candidate(
                        n,
                        state.profiles.get(&n.pkg_key),
                        &state.reprobe_keys,
                        auto_apply,
                        false,
                    )
                })
                .collect();

            let mut ready_lightweight: Vec<LaunchCandidate<'_>> =
                Vec::with_capacity(ready_lw_nodes.len());
            let mut ready_compute: Vec<LaunchCandidate<'_>> =
                Vec::with_capacity(ready_compute_nodes.len());
            let mut demoted_any_lightweight = false;

            for n in ready_lw_nodes {
                let profile = state.profiles.get(&n.pkg_key);
                let still_lightweight = n.is_lightweight
                    && n.retry_constraint.is_none()
                    && n.mode == ScheduleMode::Parallel
                    && !profile_disqualifies_lightweight(profile);
                if still_lightweight {
                    ready_lightweight.push(node_launch_candidate(
                        n,
                        profile,
                        &state.reprobe_keys,
                        auto_apply,
                        true,
                    ));
                } else {
                    ready_compute.push(node_launch_candidate(
                        n,
                        profile,
                        &state.reprobe_keys,
                        auto_apply,
                        false,
                    ));
                    demoted_any_lightweight = true;
                }
            }

            for n in ready_compute_nodes {
                ready_compute.push(node_launch_candidate(
                    n,
                    state.profiles.get(&n.pkg_key),
                    &state.reprobe_keys,
                    auto_apply,
                    false,
                ));
            }

            if demoted_any_lightweight {
                let green_pool = state.dag.green_budget();
                let nominal_c = pool_min_parallel_cores(green_pool);
                ready_compute.sort_by(|a, b| {
                    let pa = a.as_sizer_candidate().effective_priority_sec(
                        green_pool,
                        if a.mode.is_single_core() {
                            1
                        } else {
                            nominal_c
                        },
                    );
                    let pb = b.as_sizer_candidate().effective_priority_sec(
                        green_pool,
                        if b.mode.is_single_core() {
                            1
                        } else {
                            nominal_c
                        },
                    );
                    pb.total_cmp(&pa).then_with(|| a.drv_path.cmp(b.drv_path))
                });
            }

            let unstarted_compute: Vec<SizerCandidate<'_>> = state
                .dag
                .unstarted_compute_nodes()
                .into_iter()
                .map(|n| {
                    node_sizer_candidate(
                        n,
                        state.profiles.get(&n.pkg_key),
                        &state.reprobe_keys,
                        auto_apply,
                    )
                })
                .collect();

            state.admission.plan_next_launches(
                &ready_fetch,
                &ready_lightweight,
                &ready_compute,
                &unstarted_compute,
                &active_vec,
                &state.snapshot,
                &mut state.drain,
                auto_apply,
                now_sec,
            )
        };

        if plan.defer_reason == Some(DeferReason::MemoryExhaustedHalt) {
            let should_warn = state
                .last_exhaustion_warn_sec
                .is_none_or(|t| now_sec - t >= 30.0);
            if should_warn {
                state.last_exhaustion_warn_sec = Some(now_sec);
                self.ui.on_event(&UiEvent::Warning {
                    message: "memory/swap near exhaustion; pausing dispatches until host headroom recovers".to_owned(),
                });
            }
        }

        let batch_len = plan.launches.len();
        let initially_idle = active_vec.is_empty();
        for (active_count_before, launch) in (active_vec.len()..).zip(plan.launches) {
            self.launch_admitted_build(
                state,
                active_count_before,
                initially_idle && batch_len == 1,
                launch,
                now_sec,
            )?;
        }

        Ok(())
    }

    fn update_drain_barrier(
        &mut self,
        state: &mut RunState,
        active_vec: &[ActiveBuild],
        host_threads: u16,
        host_mem_total: u64,
        now_sec: f64,
    ) {
        let ready_exclusives: Vec<DrvPath> = state
            .dag
            .ready_compute_candidates()
            .into_iter()
            .filter(|n| n.mode.is_exclusive())
            .map(|n| n.drv_path.clone())
            .collect();

        if let Some(first_excl) = ready_exclusives.first() {
            let target_still_ready = matches!(
                state.drain.target(),
                DrainTarget::Exclusive(cur) if ready_exclusives.contains(cur)
            );
            if !target_still_ready && state.drain.request_exclusive(first_excl.clone()) {
                self.ui.on_event(&UiEvent::DrainStateChanged {
                    target: state.drain.target().clone(),
                });
            }
            return;
        }

        if matches!(state.drain.target(), DrainTarget::Exclusive(_)) && state.drain.clear() {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: state.drain.target().clone(),
            });
        }

        let auto_apply = self.config.policy.auto_apply_profiles;
        let headroom = state
            .admission
            .compute_headroom(&state.snapshot, active_vec);
        let core_budget = state.admission.core_budget(host_threads);
        let top_compute = state
            .dag
            .ready_compute_candidates()
            .into_iter()
            .next()
            .map(|n| {
                let prof = state.profiles.get(&n.pkg_key);
                let sc = node_sizer_candidate(n, prof, &state.reprobe_keys, auto_apply);
                let bounds =
                    resolve_core_bounds(&sc, core_budget, host_threads, host_mem_total, auto_apply);
                let min_c =
                    min_parallel_cores(&sc, bounds, core_budget, headroom.effective_ram_bytes);
                let min_mem = effective_admit_mem_bytes(&sc, min_c);
                (n.drv_path.clone(), min_mem, n.force_solo())
            });
        let top_job = top_compute
            .as_ref()
            .map(|(drv_path, min_mem_bytes, force_solo)| TopReadyJob {
                drv_path,
                min_mem_bytes: *min_mem_bytes,
                force_solo: *force_solo,
            });
        if state.drain.update_reservation(
            top_job,
            headroom.effective_ram_bytes,
            headroom.admit_budget_bytes,
            active_vec.len(),
            now_sec,
        ) {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: state.drain.target().clone(),
            });
        }
    }

    fn launch_admitted_build(
        &mut self,
        state: &mut RunState,
        active_count_before: usize,
        is_sole_launch: bool,
        launch: PlannedLaunch,
        now_sec: f64,
    ) -> Result<()> {
        let now_unix = state.now_unix(now_sec);
        let now_ms = state.now_unix_ms(now_sec);
        let drv = launch.drv_path.clone();
        let node = state.dag.node(&drv).expect("ready drv exists");
        let profile = state.profiles.get(&node.pkg_key);
        let attempt = node.next_attempt();
        let mode = node.mode;
        let mode_source = node.mode_source;
        let accelerator = node.accelerator;
        let quiet_host = node.quiet_host;
        let force_solo = node.force_solo();
        let is_lightweight = launch.is_lightweight;
        let live_timing = resolve_node_timing(
            node.build_kind,
            profile,
            self.config.policy.auto_apply_profiles,
        );
        let est_wall_sec = live_timing.wall_sec_at(launch.cores);
        let is_mem_heavy = !is_lightweight
            && mode != ScheduleMode::Fetch
            && state
                .caps
                .is_mem_heavy(launch.estimated_commit_bytes, profile);
        let pkg_key = node.pkg_key.clone();
        let outputs = node.required_outputs.clone();
        let is_solo = force_solo || is_sole_launch;
        let out_link = self.config.gcroot_dir.as_deref().map(allocate_link_path);

        if state.drain.on_launched(&drv) {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: state.drain.target().clone(),
            });
        }
        state.admission.record_planned_launch(&launch, now_sec);
        if self.config.policy.auto_apply_profiles && mode_source != ModeSource::Manual {
            state.reprobe_keys.remove(&pkg_key);
        }

        let new_concurrency = (active_count_before + 1).min(usize::from(u16::MAX)) as u16;
        for running_drv in state.running_trackers.keys() {
            let _ = state.dag.update_active_build(running_drv, |a| {
                a.concurrent_jobs_max = a.concurrent_jobs_max.max(new_concurrency);
            });
        }

        let active = ActiveBuild {
            drv_path: drv.clone(),
            pkg_key: pkg_key.clone(),
            mode,
            mode_source,
            accelerator,
            quiet_host,
            force_solo,
            is_mem_heavy,
            is_lightweight,
            assigned_cores: launch.cores,
            effective_core_footprint: launch.effective_core_footprint,
            predicted_peak_bytes: launch.estimated_commit_bytes,
            live_commit_bytes: 0,
            ram_commit_bytes: 0,
            est_wall_sec,
            started_unix: now_unix,
            elapsed_sec: 0.0,
            current_phase: None,
            in_safe_tail: false,
            attempt,
            concurrent_jobs_start: new_concurrency,
            concurrent_jobs_max: new_concurrency,
            pressure_band_at_start: state.admission.band(),
            mem_avail_at_start: state.snapshot.mem.mem_available_bytes,
            preempting: false,
        };
        state
            .dag
            .mark_started(&drv, active)
            .context("failed to transition DAG node to Running")?;

        self.ui.on_event(&UiEvent::BuildStarted {
            drv_path: drv.clone(),
            pkg_key: pkg_key.clone(),
            mode,
            mode_source,
            accelerator,
            quiet_host,
            is_mem_heavy,
            cores: launch.cores,
            attempt,
        });

        let child_cancel = state.engine_cancel.child_token();
        let task_cancel = child_cancel.clone();
        state.running_trackers.insert(
            drv.clone(),
            RunningBuildTracker::new(
                drv.clone(),
                pkg_key,
                child_cancel,
                out_link.clone(),
                now_unix,
                now_ms,
                state.caps.host_threads.max(1),
                state.snapshot.nix_build_slice_oom_kills,
            ),
        );

        let req = BuildRequest {
            drv_path: drv.clone(),
            outputs,
            cores: launch.cores,
            mode,
            attempt,
            is_solo,
            out_link,
            extra_args: self.config.extra_args.clone(),
        };
        let backend = Arc::clone(&self.backend);
        let tx = state.worker_tx.clone();
        let drv_clone = drv.clone();
        let handle = state.join_set.spawn(async move {
            let res = backend.run_build(req, tx, task_cancel).await;
            (drv_clone, res)
        });
        state.task_drvs.insert(handle.id(), drv);
        Ok(())
    }

    async fn handle_build_completion(
        &mut self,
        tracker: RunningBuildTracker,
        mut outcome: BuildOutcome,
        state: &mut RunState,
        now_sec: f64,
    ) -> Result<bool> {
        self.probe.evict_drv_cgroup(&tracker.drv_hash);
        let now_unix = state.now_unix(now_sec);
        let finished_ms = state.now_unix_ms(now_sec).max(tracker.started_ms);
        let drv_path = tracker.drv_path.clone();
        let out_link_guard = tracker
            .out_link
            .clone()
            .map(GcRootGuard::from_existing_link);
        let run_shutting_down = state.shutting_down || state.engine_cancel.graceful.is_cancelled();

        // Always clear `preempt_in_flight` even if the victim raced ahead and succeeded or failed.
        if tracker.preempted {
            state.admission.on_preemption_complete(&drv_path, now_sec);
            if !outcome.succeeded && outcome.cancelled {
                state.preemptions += 1;
                let active = state
                    .dag
                    .mark_preempted(&drv_path)
                    .context("failed to mark preempted build Ready")?;
                self.merge_telemetry(&tracker, &active, &mut outcome);
                let phase_timeline = tracker.resolve_phase_timeline(
                    finished_ms,
                    &outcome.phase_timeline,
                    &outcome.phase_durations,
                );
                let node = state.dag.node(&drv_path).expect("preempted node exists");
                let sample = build_sample_record(
                    state.run_id,
                    node,
                    &active,
                    &outcome,
                    &state.caps,
                    SampleMeta {
                        preempted: true,
                        succeeded: false,
                        failure_class: None,
                        flaky_pass: false,
                        finished_at: now_unix,
                        started_ms: tracker.started_ms,
                        finished_ms,
                        phase_timeline,
                        log_path: None,
                    },
                );
                self.store
                    .insert_build_sample(&sample)
                    .context("failed to store preempted sample")?;
                self.ui.on_event(&UiEvent::BuildPreempted {
                    drv_path,
                    pkg_key: active.pkg_key,
                    reason: "CRITICAL memory pressure".to_owned(),
                });
                drop(out_link_guard);
                return Ok(false);
            }
        }

        let (pkg_key, active, prev_failure_class, prev_tail_hash, max_retries) = {
            let node = state.dag.node(&drv_path).expect("completed node exists");
            let active = match &node.state {
                NodeState::Running(a) => a.clone(),
                other => anyhow::bail!(
                    "expected node {drv_path} in Running state on completion, found {other:?}"
                ),
            };
            (
                node.pkg_key.clone(),
                active,
                node.retry_constraint.as_ref().map(|c| c.prev_failure_class),
                node.prev_tail_hash().map(str::to_owned),
                node.effective_max_retries(),
            )
        };

        self.merge_telemetry(&tracker, &active, &mut outcome);

        if (run_shutting_down || outcome.cancelled) && !outcome.succeeded {
            let _ = state.dag.mark_preempted(&drv_path);
            let state_rec = DrvStateRecord {
                drv_path: drv_path.clone(),
                pkg_key,
                status: DrvStateStatus::Interrupted,
                attempts: u32::from(active.attempt),
                last_failure_class: None,
                last_tail_hash: None,
                last_error_excerpt: Some("interrupted by signal".to_owned()),
                updated_at: now_unix,
            };
            let _ = self.store.upsert_drv_state(&state_rec);
            drop(out_link_guard);
            return Ok(false);
        }

        let phase_timeline = tracker.resolve_phase_timeline(
            finished_ms,
            &outcome.phase_timeline,
            &outcome.phase_durations,
        );
        let ctx = CompletionContext {
            active,
            started_ms: tracker.started_ms,
            finished_ms,
            now_unix,
            phase_timeline,
        };

        if outcome.succeeded {
            self.handle_succeeded_build(state, ctx, &outcome, prev_failure_class, out_link_guard)?;
            return Ok(false);
        }

        drop(out_link_guard);
        self.handle_failed_build(
            state,
            &tracker,
            ctx,
            &mut outcome,
            prev_tail_hash.as_deref(),
            max_retries,
        )
        .await
    }

    fn handle_succeeded_build(
        &mut self,
        state: &mut RunState,
        ctx: CompletionContext,
        outcome: &BuildOutcome,
        prev_failure_class: Option<FailureClass>,
        out_link_guard: Option<GcRootGuard>,
    ) -> Result<()> {
        let drv_path = &ctx.active.drv_path;
        let pkg_key = &ctx.active.pkg_key;
        let retry_count = ctx.active.attempt.saturating_sub(1);
        let flaky_pass =
            retry_count > 0 && prev_failure_class == Some(FailureClass::TransientFlaky);
        let peak_mem = outcome
            .cgroup_summary
            .as_ref()
            .and_then(|c| c.peak_total_mem_bytes);
        let peak_swap = outcome
            .cgroup_summary
            .as_ref()
            .and_then(|c| c.peak_swap_bytes);

        let sample = {
            let node = state.dag.node(drv_path).expect("succeeded node exists");
            build_sample_record(
                state.run_id,
                node,
                &ctx.active,
                outcome,
                &state.caps,
                SampleMeta {
                    preempted: false,
                    succeeded: true,
                    failure_class: None,
                    flaky_pass,
                    finished_at: ctx.now_unix,
                    started_ms: ctx.started_ms,
                    finished_ms: ctx.finished_ms,
                    phase_timeline: ctx.phase_timeline,
                    log_path: None,
                },
            )
        };

        let _promoted = state
            .dag
            .mark_realized(
                drv_path,
                BuildMetrics {
                    wall_sec: outcome.wall_sec,
                    peak_total_mem_bytes: peak_mem,
                    peak_swap_bytes: peak_swap,
                    assigned_cores: ctx.active.assigned_cores,
                    attempts: ctx.active.attempt,
                },
            )
            .context("failed to mark DAG node Realized")?;

        if drv_path == &state.top_drv {
            let resolved = outcome
                .realized_outputs
                .get("out")
                .or_else(|| outcome.realized_outputs.values().next())
                .cloned()
                .or_else(|| {
                    out_link_guard
                        .as_ref()
                        .and_then(GcRootGuard::resolved_store_path)
                });
            if resolved.is_some() {
                state.top_realized_out_path = resolved;
            }
            if let Some(guard) = out_link_guard {
                state.top_gcroot = Some(guard);
            }
        } else if let Some(guard) = out_link_guard {
            state.intermediate_gcroots.push(guard);
        }

        let drv_state = DrvStateRecord {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            status: DrvStateStatus::Realized,
            attempts: u32::from(ctx.active.attempt),
            last_failure_class: None,
            last_tail_hash: None,
            last_error_excerpt: None,
            updated_at: ctx.now_unix,
        };

        self.commit_completion_and_notify(
            state,
            Some(&drv_state),
            &sample,
            &ctx.active,
            ctx.now_unix,
        )?;

        state.completed_builds.push(CompletedBuildSummary {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            wall_sec: outcome.wall_sec,
            peak_mem_bytes: peak_mem,
            assigned_cores: ctx.active.assigned_cores,
            attempts: ctx.active.attempt,
        });

        self.ui.on_event(&UiEvent::BuildSucceeded {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            wall_sec: outcome.wall_sec,
            peak_mem_bytes: peak_mem,
        });
        Ok(())
    }

    async fn handle_failed_build(
        &mut self,
        state: &mut RunState,
        tracker: &RunningBuildTracker,
        ctx: CompletionContext,
        outcome: &mut BuildOutcome,
        prev_tail_hash: Option<&str>,
        max_retries: u8,
    ) -> Result<bool> {
        let drv_path = &ctx.active.drv_path;
        let pkg_key = &ctx.active.pkg_key;
        let host_threads = state.caps.host_threads.max(1);

        self.check_per_drv_oom(tracker, outcome).await;

        let is_fod = state.metas.get(drv_path).is_some_and(detect_fod);
        let shared_cgroup_oom = if !self.probe.cgroup_attribution_available() {
            let latest_slice_oom_kills = match self.probe.sample_system().await {
                Ok(fresh) => fresh.nix_build_slice_oom_kills,
                Err(_) => state.snapshot.nix_build_slice_oom_kills,
            };
            latest_slice_oom_kills
                .zip(tracker.slice_oom_kills_at_start)
                .is_some_and(|(now_kills, start_kills)| now_kills > start_kills)
        } else {
            false
        };

        let mut failure_input = FailureInput::from_outcome(outcome, is_fod);
        failure_input.shared_cgroup_oom_detected = shared_cgroup_oom;
        let mut report = classify_failure_report(&failure_input);

        if report.class == FailureClass::OomOrResource {
            outcome.oom_killed = true;
            if outcome.oom_attribution_source == OomAttributionSource::None {
                outcome.oom_attribution_source = report.oom_source;
            }
        }

        let parallel_make_race = outcome.detected_flags.parallel_make_race
            || detect_parallel_make_race(active_phase_tail(&outcome.log_tail));
        outcome.detected_flags.parallel_make_race = parallel_make_race;

        let saved_log_path = self.try_save_failure_log(
            state.run_id,
            &ctx.active,
            &report,
            ctx.now_unix,
            &outcome.log_tail,
        );
        report.log_path = saved_log_path.clone();

        let decision = decide_retry(&RetryDecisionInput {
            failure_class: report.class,
            mode: ctx.active.mode,
            host_threads,
            failed_attempt: ctx.active.attempt,
            max_retries,
            prev_cores: ctx.active.assigned_cores,
            concurrent_jobs: ctx.active.concurrent_jobs_max,
            parallel_make_race,
            tail_hash: report.tail_hash.as_deref(),
            prev_tail_hash,
        });

        let sample = {
            let node = state.dag.node(drv_path).expect("failed node exists");
            build_sample_record(
                state.run_id,
                node,
                &ctx.active,
                outcome,
                &state.caps,
                SampleMeta {
                    preempted: false,
                    succeeded: false,
                    failure_class: Some(report.class),
                    flaky_pass: false,
                    finished_at: ctx.now_unix,
                    started_ms: ctx.started_ms,
                    finished_ms: ctx.finished_ms,
                    phase_timeline: ctx.phase_timeline,
                    log_path: saved_log_path.map(|p| p.display().to_string()),
                },
            )
        };

        match decision {
            RetryDecision::AbortAll { .. } => {
                // DiskFull is transient environmental exhaustion, not a broken derivation; persist
                // `Interrupted` so re-running after freeing disk space resumes cleanly.
                self.finalize_terminal_failure(
                    state,
                    &ctx.active,
                    &sample,
                    report,
                    DrvStateStatus::Interrupted,
                    ctx.now_unix,
                )?;
                Ok(true)
            }
            RetryDecision::FailPermanent { .. } => {
                self.finalize_terminal_failure(
                    state,
                    &ctx.active,
                    &sample,
                    report,
                    DrvStateStatus::FailedPermanent,
                    ctx.now_unix,
                )?;
                Ok(false)
            }
            RetryDecision::Retry {
                next_cores,
                force_solo,
                mem_multiplier,
                ..
            } => {
                state.retry_attempts += 1;
                self.commit_completion_and_notify(state, None, &sample, &ctx.active, ctx.now_unix)?;
                self.ui.on_event(&UiEvent::BuildFailed {
                    drv_path: drv_path.clone(),
                    pkg_key: pkg_key.clone(),
                    report: report.clone(),
                    will_retry: true,
                    next_cores: Some(next_cores),
                });
                state
                    .dag
                    .mark_retry_wait(
                        drv_path,
                        next_cores,
                        force_solo,
                        mem_multiplier,
                        report.class,
                        report.tail_hash,
                    )
                    .context("failed to transition node to RetryWait")?;
                state
                    .dag
                    .promote_retry_ready(drv_path)
                    .context("failed to promote RetryWait node to Ready")?;
                Ok(false)
            }
        }
    }

    fn try_save_failure_log(
        &mut self,
        run_id: i64,
        active: &ActiveBuild,
        report: &FailureReport,
        now_unix: i64,
        log_tail: &[String],
    ) -> Option<PathBuf> {
        let logs_dir = self.config.logs_dir.as_deref()?;
        let meta = FailureLogMetadata {
            run_id,
            drv_path: &active.drv_path,
            pkg_key: &active.pkg_key,
            attempt: active.attempt,
            cores: active.assigned_cores,
            phase: report.failed_phase.as_deref(),
            exit_code: report.exit_code,
            failure_class: report.class,
            oom_source: report.oom_source,
            timestamp_unix: now_unix,
        };
        match write_failure_log(logs_dir, &meta, log_tail) {
            Ok(path) => Some(path),
            Err(err) => {
                self.ui.on_event(&UiEvent::Warning {
                    message: format!("failed to write failure log for {}: {err}", active.pkg_key),
                });
                None
            }
        }
    }

    fn finalize_terminal_failure(
        &mut self,
        state: &mut RunState,
        active: &ActiveBuild,
        sample: &BuildSample,
        report: FailureReport,
        persisted_status: DrvStateStatus,
        now_unix: i64,
    ) -> Result<()> {
        let drv_path = &active.drv_path;
        let pkg_key = &active.pkg_key;
        let drv_state = DrvStateRecord {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            status: persisted_status,
            attempts: u32::from(active.attempt),
            last_failure_class: Some(report.class),
            last_tail_hash: report.tail_hash.clone(),
            last_error_excerpt: (!report.excerpt.is_empty()).then_some(report.excerpt.clone()),
            updated_at: now_unix,
        };

        self.commit_completion_and_notify(state, Some(&drv_state), sample, active, now_unix)?;

        self.ui.on_event(&UiEvent::BuildFailed {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            report: report.clone(),
            will_retry: false,
            next_cores: None,
        });
        let pruned = state
            .dag
            .mark_failed_permanent(drv_path, report)
            .context("failed to mark node FailedPermanent")?;
        if state.drain.on_removed(drv_path) {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: state.drain.target().clone(),
            });
        }
        for p in &pruned {
            if state.drain.on_removed(p) {
                self.ui.on_event(&UiEvent::DrainStateChanged {
                    target: state.drain.target().clone(),
                });
            }
        }
        if !pruned.is_empty() {
            self.ui.on_event(&UiEvent::NodesPruned {
                failed_drv: drv_path.clone(),
                count: pruned.len(),
            });
        }
        Ok(())
    }

    fn commit_completion_and_notify(
        &mut self,
        state: &mut RunState,
        drv_state: Option<&DrvStateRecord>,
        sample: &BuildSample,
        active: &ActiveBuild,
        now_unix: i64,
    ) -> Result<()> {
        let pkg_key = &active.pkg_key;
        let current_mode = active.mode;
        let host_threads = state.caps.host_threads.max(1);
        let skip_profile = pkg_key.as_str().starts_with("fod:");
        let prev_profile = state.profiles.get(pkg_key).cloned();
        let fallback_parallel_fraction = state
            .dag
            .node(&active.drv_path)
            .map_or(BuildKind::Standard.default_parallel_fraction(), |n| {
                n.build_kind.default_parallel_fraction()
            });
        let mut next_reprobe = false;

        let updated = if skip_profile {
            self.store
                .commit_build_completion::<fn(&[BuildSample]) -> PkgProfile>(
                    drv_state,
                    sample,
                    ROLLING_WINDOW,
                    None,
                )
                .context("failed to commit build completion in SQLite")?
        } else {
            self.store
                .commit_build_completion(
                    drv_state,
                    sample,
                    ROLLING_WINDOW,
                    Some(|window: &[BuildSample]| {
                        let profile = aggregate_profile_with_fallback(
                            pkg_key,
                            window,
                            prev_profile.as_ref(),
                            host_threads,
                            now_unix,
                            fallback_parallel_fraction,
                        );
                        next_reprobe = should_reprobe_parallelism(&profile, window);
                        profile
                    }),
                )
                .context("failed to commit build completion and profile in SQLite")?
        };

        if let Some(updated_profile) = updated {
            if let Some(observed) = updated_profile.observed_mode
                && observed != current_mode
                && is_empirical_applicable(&updated_profile, observed)
                && state.noticed_profiles.insert(pkg_key.clone())
            {
                state.profile_notices.push((
                    pkg_key.clone(),
                    current_mode,
                    observed,
                    updated_profile.confidence,
                ));
                self.ui.on_event(&UiEvent::ProfileNotice {
                    pkg_key: pkg_key.clone(),
                    current_mode,
                    observed_mode: observed,
                    confidence: updated_profile.confidence,
                });
            }
            if self.config.policy.auto_apply_profiles && next_reprobe {
                state.reprobe_keys.insert(pkg_key.clone());
            } else {
                state.reprobe_keys.remove(pkg_key);
            }
            state.profiles.insert(pkg_key.clone(), updated_profile);
            let build_kind = state
                .dag
                .node(&active.drv_path)
                .map_or(BuildKind::Standard, |n| n.build_kind);
            let refreshed_timing = resolve_node_timing(
                build_kind,
                state.profiles.get(pkg_key),
                self.config.policy.auto_apply_profiles,
            );
            let solo_budget = self.config.policy.budgets.resolved_solo_cores(host_threads);
            state
                .dag
                .refresh_pkg_timing(pkg_key, refreshed_timing, solo_budget, host_threads);
        }
        Ok(())
    }

    fn merge_telemetry(
        &self,
        tracker: &RunningBuildTracker,
        active: &ActiveBuild,
        outcome: &mut BuildOutcome,
    ) {
        if tracker.saw_sample() {
            let tracked = tracker.to_summary();
            match &mut outcome.cgroup_summary {
                Some(existing) => {
                    existing.cpu_user_sec =
                        max_opt_f64(existing.cpu_user_sec, tracked.cpu_user_sec);
                    existing.cpu_sys_sec = max_opt_f64(existing.cpu_sys_sec, tracked.cpu_sys_sec);
                    existing.build_phase_cpu_sec =
                        max_opt_f64(existing.build_phase_cpu_sec, tracked.build_phase_cpu_sec);
                    existing.peak_active_cores =
                        max_opt_f64(existing.peak_active_cores, tracked.peak_active_cores);
                    existing.peak_anon_commit_bytes = max_opt_u64(
                        existing.peak_anon_commit_bytes,
                        tracked.peak_anon_commit_bytes,
                    );
                    existing.peak_total_mem_bytes =
                        max_opt_u64(existing.peak_total_mem_bytes, tracked.peak_total_mem_bytes);
                    existing.cgroup_memory_peak_bytes = max_opt_u64(
                        existing.cgroup_memory_peak_bytes,
                        tracked.cgroup_memory_peak_bytes,
                    );
                    existing.peak_swap_bytes =
                        max_opt_u64(existing.peak_swap_bytes, tracked.peak_swap_bytes);
                    existing.peak_pids = max_opt_u32(existing.peak_pids, tracked.peak_pids);
                    existing.io_read_bytes =
                        max_opt_u64(existing.io_read_bytes, tracked.io_read_bytes);
                    existing.io_write_bytes =
                        max_opt_u64(existing.io_write_bytes, tracked.io_write_bytes);
                    existing.oom_kill_count = existing.oom_kill_count.max(tracked.oom_kill_count);
                }
                None => {
                    outcome.cgroup_summary = Some(tracked);
                    outcome.attribution_source = tracker.attribution_source();
                    outcome.telemetry_completeness = if outcome.wall_sec < SHORT_BUILD_WALL_ONLY_SEC
                    {
                        TelemetryCompleteness::WallOnly
                    } else {
                        TelemetryCompleteness::Full
                    };
                }
            }
        } else if outcome.cgroup_summary.is_none()
            && outcome.wall_sec < SHORT_BUILD_NO_SAMPLE_WALL_ONLY_SEC
            && self.probe.cgroup_attribution_available()
        {
            outcome.attribution_source = AttributionSource::CgroupV2;
            outcome.telemetry_completeness = TelemetryCompleteness::WallOnly;
        }

        // `ProcSolo` attributes all `nixbld*` processes to one job, so any concurrency invalidates
        // its RAM/CPU attribution for profile aggregation.
        if outcome.attribution_source == AttributionSource::ProcSolo
            && active.concurrent_jobs_max > 1
        {
            outcome.telemetry_completeness = TelemetryCompleteness::WallOnly;
        }
    }

    async fn check_per_drv_oom(&self, tracker: &RunningBuildTracker, outcome: &mut BuildOutcome) {
        let cgroup_oom = tracker.max_oom_kill_count > 0
            || outcome
                .cgroup_summary
                .as_ref()
                .is_some_and(|c| c.oom_kill_count > 0);
        if cgroup_oom {
            outcome.oom_killed = true;
            outcome.oom_attribution_source = OomAttributionSource::CgroupMemoryEvents;
            return;
        }

        if outcome.oom_killed && outcome.oom_attribution_source != OomAttributionSource::None {
            return;
        }

        if !tracker.drv_hash.is_empty()
            && let Ok(Ok(true)) = tokio::time::timeout(
                KERNEL_OOM_QUERY_TIMEOUT,
                self.probe
                    .check_kernel_oom(&tracker.drv_hash, tracker.started_unix.saturating_sub(2)),
            )
            .await
        {
            outcome.oom_killed = true;
            outcome.oom_attribution_source = OomAttributionSource::KernelTaskMemcg;
        }
    }
}

struct CompletionContext {
    active: ActiveBuild,
    started_ms: i64,
    finished_ms: i64,
    now_unix: i64,
    phase_timeline: Option<Vec<PhaseSpan>>,
}

struct SampleMeta {
    preempted: bool,
    succeeded: bool,
    failure_class: Option<FailureClass>,
    flaky_pass: bool,
    finished_at: i64,
    started_ms: i64,
    finished_ms: i64,
    phase_timeline: Option<Vec<PhaseSpan>>,
    log_path: Option<String>,
}

fn synthesize_phase_timeline_from_durations(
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

fn compute_effective_cores(
    active_builds: &[ActiveBuild],
    admission: &AdmissionController,
    host_threads: u16,
) -> (u16, u16) {
    let cores_used = active_builds
        .iter()
        .map(|a| u32::from(a.active_core_footprint()))
        .sum::<u32>()
        .min(u32::from(u16::MAX)) as u16;
    let active_compute = active_builds.iter().filter(|a| !a.is_fast_lane()).count();
    let green_budget = admission.core_budget(host_threads);
    let solo_budget = admission.solo_core_budget(host_threads);
    let core_budget = if active_compute == 1 && cores_used > green_budget {
        solo_budget
    } else {
        green_budget
    };
    (cores_used, core_budget)
}

fn node_sizer_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: &BTreeSet<PkgKey>,
    auto_apply_profiles: bool,
) -> SizerCandidate<'a> {
    let should_reprobe = auto_apply_profiles
        && node.mode_source != ModeSource::Manual
        && reprobe_keys.contains(&node.pkg_key);
    let timing = resolve_node_timing(node.build_kind, profile, auto_apply_profiles);
    SizerCandidate {
        drv_path: &node.drv_path,
        mode: node.mode,
        mode_source: node.mode_source,
        build_kind: node.build_kind,
        profile,
        timing,
        manual_min_cores: node.manual_min_cores,
        manual_max_cores: node.manual_max_cores,
        retry_cores_cap: node.retry_constraint.as_ref().map(|c| c.cores),
        retry_mem_multiplier: node.retry_mem_multiplier(),
        critical_path_sec: node.critical_path_sec,
        downstream_critical_path_sec: node.downstream_critical_path_sec(),
        downstream_compute_count: node.downstream_compute_count,
        downstream_compute_work_sec: node.downstream_compute_work_sec,
        should_reprobe,
        is_mem_heavy: node.is_mem_heavy,
    }
}

fn node_launch_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: &BTreeSet<PkgKey>,
    auto_apply_profiles: bool,
    is_lightweight: bool,
) -> LaunchCandidate<'a> {
    let should_reprobe = auto_apply_profiles
        && node.mode_source != ModeSource::Manual
        && reprobe_keys.contains(&node.pkg_key);
    let timing = resolve_node_timing(node.build_kind, profile, auto_apply_profiles);
    LaunchCandidate {
        drv_path: &node.drv_path,
        mode: node.mode,
        mode_source: node.mode_source,
        build_kind: node.build_kind,
        is_lightweight,
        quiet_host: node.quiet_host,
        profile,
        timing,
        manual_min_cores: node.manual_min_cores,
        manual_max_cores: node.manual_max_cores,
        force_solo: node.force_solo(),
        retry_cores_cap: node.retry_constraint.as_ref().map(|c| c.cores),
        retry_mem_multiplier: node.retry_mem_multiplier(),
        critical_path_sec: node.critical_path_sec,
        downstream_critical_path_sec: node.downstream_critical_path_sec(),
        downstream_compute_count: node.downstream_compute_count,
        downstream_compute_work_sec: node.downstream_compute_work_sec,
        should_reprobe,
        is_mem_heavy: node.is_mem_heavy,
    }
}

fn build_sample_record(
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

fn synthetic_error_outcome(drv_path: DrvPath, err: &anyhow::Error) -> BuildOutcome {
    BuildOutcome {
        drv_path,
        exit_code: 1,
        succeeded: false,
        preempted: false,
        cancelled: false,
        wall_sec: 0.0,
        phase_durations: BTreeMap::new(),
        phase_timeline: Vec::new(),
        last_phase: None,
        detected_flags: DetectedFlags::default(),
        log_tail: vec![format!("backend error: {err:#}")],
        realized_outputs: BTreeMap::new(),
        cgroup_summary: None,
        attribution_source: AttributionSource::LogOnly,
        telemetry_completeness: TelemetryCompleteness::LogOnly,
        oom_killed: false,
        oom_attribution_source: OomAttributionSource::None,
    }
}

fn max_opt_u64(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn max_opt_u32(a: Option<u32>, b: Option<u32>) -> Option<u32> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn max_opt_f64(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

fn virtual_unix(start_unix: i64, elapsed_sec: f64) -> i64 {
    start_unix.saturating_add(elapsed_sec.max(0.0) as i64)
}

fn virtual_unix_ms(start_unix_ms: i64, elapsed_sec: f64) -> i64 {
    let delta_ms = if elapsed_sec.is_finite() && elapsed_sec > 0.0 {
        (elapsed_sec * 1000.0).round() as i64
    } else {
        0
    };
    start_unix_ms.saturating_add(delta_ms)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::types::{Accelerator, CgroupStats, MIB};

    #[test]
    fn sanitize_filename_component_blocks_path_traversal_and_special_chars() {
        assert_eq!(
            sanitize_filename_component("firefox-unwrapped"),
            "firefox-unwrapped"
        );
        assert_eq!(
            sanitize_filename_component("python3-torch+cuda"),
            "python3-torch+cuda"
        );
        assert_eq!(
            sanitize_filename_component("../../etc/passwd"),
            "etc_passwd"
        );
        assert_eq!(
            sanitize_filename_component("fod:archive.tar.gz"),
            "fod_archive_tar_gz"
        );
        assert_eq!(sanitize_filename_component("...///"), "pkg");
        assert_eq!(sanitize_filename_component(""), "pkg");

        let long = "a".repeat(120);
        assert_eq!(
            sanitize_filename_component(&long).len(),
            MAX_FILENAME_COMPONENT_LEN
        );
    }

    #[test]
    fn write_failure_log_creates_sanitized_file_with_metadata_header_and_tail() {
        let tmp = TempDir::new().unwrap();
        let logs_dir = tmp.path().join("logs");
        let drv = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-broken-pkg-1.0.drv");
        let key = PkgKey::from("../broken/pkg");
        let meta = FailureLogMetadata {
            run_id: 42,
            drv_path: &drv,
            pkg_key: &key,
            attempt: 2,
            cores: 4,
            phase: Some("buildPhase"),
            exit_code: 137,
            failure_class: FailureClass::OomOrResource,
            oom_source: OomAttributionSource::CgroupMemoryEvents,
            timestamp_unix: 1_700_000_000,
        };
        let tail = vec!["compiling foo.cpp".to_owned(), "Killed".to_owned()];

        let path = write_failure_log(&logs_dir, &meta, &tail).unwrap();
        assert_eq!(path.parent(), Some(logs_dir.as_path()));
        assert_eq!(
            path.file_name().unwrap().to_str().unwrap(),
            "run-42-broken_pkg-01234567-a2.log"
        );

        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content
                .contains("# drv: /nix/store/0123456789abcdef0123456789abcdef-broken-pkg-1.0.drv")
        );
        assert!(content.contains("# pkg_key: ../broken/pkg"));
        assert!(content.contains("# attempt: 2"));
        assert!(content.contains("# cores: 4"));
        assert!(content.contains("# phase: buildPhase"));
        assert!(content.contains("# exit_code: 137"));
        assert!(content.contains("# failure_class: oom_or_resource"));
        assert!(content.contains("# oom_source: cgroup_memory_events"));
        assert!(content.contains("compiling foo.cpp\nKilled\n"));
    }

    #[test]
    fn running_tracker_ignores_unpopulated_zero_snapshots_and_records_phase_timeline() {
        let drv = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-demo-1.0.drv");
        let mut tracker = RunningBuildTracker::new(
            drv,
            PkgKey::from("demo"),
            BuildCancel::new(),
            None,
            1000,
            1_000_000,
            16,
            None,
        );

        // Zero-activity unpopulated cgroup sample must be ignored completely.
        tracker.record_sample(
            &CgroupSample {
                stats: CgroupStats::default(),
                source: AttributionSource::CgroupV2,
            },
            0.2,
        );
        assert!(!tracker.saw_sample());
        assert_eq!(tracker.to_summary().peak_total_mem_bytes, None);

        // Real populated sample records peak memory and non-zero summary.
        tracker.record_phase_transition("unpackPhase".into(), 0.0);
        tracker.record_phase_transition("buildPhase".into(), 1.5);
        tracker.record_sample(
            &CgroupSample {
                stats: CgroupStats {
                    anon_bytes: 512 * MIB,
                    pids_current: 4,
                    cpu_user_sec: 2.0,
                    ..Default::default()
                },
                source: AttributionSource::CgroupV2,
            },
            2.0,
        );
        assert!(tracker.saw_sample());
        assert_eq!(tracker.to_summary().peak_total_mem_bytes, Some(512 * MIB));
        assert_eq!(tracker.to_summary().peak_active_cores, None);

        let spans = tracker
            .resolve_phase_timeline(1_005_000, &[], &BTreeMap::new())
            .unwrap();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].phase, "unpackPhase");
        assert_eq!(spans[0].start_ms, 1_000_000);
        assert_eq!(spans[0].dur_ms, 1_500);
        assert_eq!(spans[1].phase, "buildPhase");
        assert_eq!(spans[1].start_ms, 1_001_500);
        assert_eq!(spans[1].dur_ms, 3_500);

        // Authoritative LogStreamParser `outcome.phase_timeline` takes precedence when non-empty.
        let parsed_timeline = vec![PhaseSpan {
            phase: "configurePhase".to_owned(),
            start_ms: 1_000_100,
            dur_ms: 400,
        }];
        let resolved = tracker
            .resolve_phase_timeline(1_005_000, &parsed_timeline, &BTreeMap::new())
            .unwrap();
        assert_eq!(resolved, parsed_timeline);
    }

    #[test]
    fn running_tracker_peak_active_cores_2s_window_filters_short_jitter_and_clamps_to_host_threads()
    {
        let drv = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-burst-1.0.drv");
        let sample_cpu = |cpu_user_sec: f64| CgroupSample {
            stats: CgroupStats {
                anon_bytes: 256 * MIB,
                pids_current: 8,
                cpu_user_sec,
                ..Default::default()
            },
            source: AttributionSource::CgroupV2,
        };

        // Short span (< 1.0s) must NOT update peak_active_cores even on a 200ms jitter spike.
        let mut short_tracker = RunningBuildTracker::new(
            drv.clone(),
            PkgKey::from("burst"),
            BuildCancel::new(),
            None,
            1000,
            1_000_000,
            16,
            None,
        );
        short_tracker.record_sample(&sample_cpu(0.2), 0.2);
        short_tracker.record_sample(&sample_cpu(3.0), 0.4);
        short_tracker.record_sample(&sample_cpu(3.2), 1.0); // span = 0.8s < 1.0s
        assert_eq!(short_tracker.to_summary().peak_active_cores, None);

        // Steady 8-core compile burst over 2.0s window -> peak_active_cores == 8.0.
        let mut tracker = RunningBuildTracker::new(
            drv.clone(),
            PkgKey::from("burst"),
            BuildCancel::new(),
            None,
            1000,
            1_000_000,
            16,
            None,
        );
        let mut cpu = 1.6;
        tracker.record_sample(&sample_cpu(cpu), 0.2);
        for step in 1..=15 {
            let t = 0.2 + 0.2 * f64::from(step);
            cpu += 1.6; // 8.0 cores * 0.2s
            tracker.record_sample(&sample_cpu(cpu), t);
        }
        let burst_peak = tracker
            .to_summary()
            .peak_active_cores
            .expect("peak recorded after >= 1s span");
        assert!(
            (burst_peak - 8.0).abs() < 1e-6,
            "expected ~8.0 peak cores during compile burst, got {burst_peak:.2}"
        );

        // Subsequent 1-core link tail for 4 seconds must NOT dilute the recorded peak.
        for step in 1..=20 {
            let t = 3.2 + 0.2 * f64::from(step);
            cpu += 0.2; // 1.0 core * 0.2s
            tracker.record_sample(&sample_cpu(cpu), t);
        }
        let after_tail_peak = tracker.to_summary().peak_active_cores.unwrap();
        assert!(
            (after_tail_peak - burst_peak).abs() < 1e-9,
            "expected peak {burst_peak:.2} preserved after 1c tail, got {after_tail_peak:.2}"
        );

        // CPU counter overshoot above host_threads (16) is clamped to <= 16.0.
        tracker.record_sample(&sample_cpu(cpu + 100.0), 9.2);
        assert_eq!(tracker.to_summary().peak_active_cores, Some(16.0));

        // LogOnly samples never populate peak_active_cores.
        let mut log_only_tracker = RunningBuildTracker::new(
            drv,
            PkgKey::from("logonly"),
            BuildCancel::new(),
            None,
            1000,
            1_000_000,
            16,
            None,
        );
        log_only_tracker.record_sample(
            &CgroupSample {
                stats: CgroupStats {
                    anon_bytes: 128 * MIB,
                    pids_current: 2,
                    cpu_user_sec: 1.0,
                    ..Default::default()
                },
                source: AttributionSource::LogOnly,
            },
            0.2,
        );
        log_only_tracker.record_sample(
            &CgroupSample {
                stats: CgroupStats {
                    anon_bytes: 128 * MIB,
                    pids_current: 2,
                    cpu_user_sec: 10.0,
                    ..Default::default()
                },
                source: AttributionSource::LogOnly,
            },
            2.2,
        );
        assert_eq!(log_only_tracker.to_summary().peak_active_cores, None);
    }

    #[test]
    fn mid_run_profile_refreshes_candidate_timing_and_preserves_downstream_work() {
        let drv = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-gettext-0.22.drv");
        let node = DagNode {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("gettext"),
            name: "gettext-0.22".into(),
            pname: "gettext".into(),
            version: "0.22".into(),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            build_kind: BuildKind::Standard,
            is_lightweight: false,
            manual_min_cores: None,
            manual_max_cores: None,
            timing: BuildKind::Standard.initial_timing(),
            max_retries: 2,
            is_mem_heavy: false,
            matched_rule: None,
            required_outputs: vec!["out".into()],
            est_wall_sec: 45.0,
            critical_path_sec: 145.0,
            downstream_compute_count: 12,
            downstream_compute_work_sec: 2_400.0,
            attempts: 0,
            prior_tail_hash: None,
            retry_constraint: None,
            state: NodeState::Ready,
        };

        let fresh_profile = PkgProfile {
            pkg_key: PkgKey::from("gettext"),
            sample_count: 1,
            serial_sec: 18.0,
            parallel_work_sec: 320.0,
            peak_active_cores: Some(12.0),
            max_useful_cores: Some(14),
            peak_commit_bytes: Some(512 * MIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: Some(12),
            is_calibrated: false,
            max_tested_cores: Some(12),
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: 1,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.33,
            builds_since_mode_change: 0,
            last_mode_change_at: None,
            updated_at: 1_700_000_000,
        };

        let reprobe = BTreeSet::new();
        let sc_live = node_sizer_candidate(&node, Some(&fresh_profile), &reprobe, true);
        assert_eq!(sc_live.timing.serial_sec, 18.0);
        assert_eq!(sc_live.timing.parallel_work_sec, 320.0);
        assert_eq!(sc_live.timing.max_useful_cores, Some(14));
        assert_eq!(sc_live.downstream_compute_count, 12);
        assert_eq!(sc_live.downstream_compute_work_sec, 2_400.0);

        // With auto_apply_profiles = false, empirical timing still refreshes while empirical
        // max_useful_cores cap resets to build_kind default (None for Standard).
        let lc_no_auto = node_launch_candidate(&node, Some(&fresh_profile), &reprobe, false, false);
        assert_eq!(lc_no_auto.timing.serial_sec, 18.0);
        assert_eq!(lc_no_auto.timing.parallel_work_sec, 320.0);
        assert_eq!(lc_no_auto.timing.max_useful_cores, None);
        assert_eq!(lc_no_auto.downstream_compute_count, 12);
        assert_eq!(lc_no_auto.downstream_compute_work_sec, 2_400.0);
    }

    #[test]
    fn phase_transitions_persist_safe_tail_across_post_fixup_hooks_and_restore_on_install_check() {
        use crate::config::policy::BudgetsConfig;
        use crate::dag::graph::DagNodeSpec;
        use crate::probe::stub::StubProbe;
        use crate::types::{MemInfo, PressureBand, PsiMetric};

        struct DummyBackend;
        #[async_trait::async_trait]
        impl NixBackend for DummyBackend {
            async fn check_trusted_user(&self) -> Result<crate::types::TrustStatus> {
                Ok(crate::types::TrustStatus::Trusted)
            }
            async fn probe_daemon_config(&self, _cancel: BuildCancel) -> Result<DaemonConfig> {
                Ok(DaemonConfig::default())
            }
            async fn eval_toplevel(
                &self,
                _flake_ref: &str,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<DrvPath> {
                unreachable!()
            }
            async fn dry_run_plan(
                &self,
                _top_drv: &DrvPath,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<DryRunPlan> {
                unreachable!()
            }
            async fn prefetch_substitutes(
                &self,
                _paths: &[StorePath],
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<()> {
                Ok(())
            }
            async fn load_derivations(
                &self,
                _drvs: &[DrvPath],
            ) -> Result<BTreeMap<DrvPath, DrvMeta>> {
                unreachable!()
            }
            async fn run_build(
                &self,
                _req: BuildRequest,
                _tx: mpsc::Sender<WorkerEvent>,
                _cancel: BuildCancel,
            ) -> Result<BuildOutcome> {
                unreachable!()
            }
            async fn resolve_out_path(
                &self,
                _top_drv: &DrvPath,
                _out_link: &Path,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<StorePath> {
                unreachable!()
            }
        }

        struct NullUi;
        impl UiSink for NullUi {
            fn on_event(&mut self, _event: &UiEvent) {}
            fn on_snapshot(&mut self, _snapshot: &UiSnapshot) {}
            fn finish(&mut self) {}
        }

        let drv = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-qtbase-6.8.drv");
        let meta = DrvMeta {
            drv_path: drv.clone(),
            name: "qtbase-6.8".into(),
            pname: "qtbase".into(),
            version: "6.8".into(),
            system: "x86_64-linux".into(),
            builder: "/bin/sh".into(),
            builder_args: Vec::new(),
            outputs: BTreeMap::new(),
            input_drvs: BTreeMap::new(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        };
        let mut metas = BTreeMap::new();
        metas.insert(drv.clone(), meta);
        let mut specs = BTreeMap::new();
        specs.insert(
            drv.clone(),
            DagNodeSpec {
                drv_path: drv.clone(),
                pkg_key: PkgKey::from("qtbase"),
                mode: ScheduleMode::Parallel,
                mode_source: ModeSource::Default,
                accelerator: Accelerator::None,
                quiet_host: false,
                build_kind: BuildKind::BigParallel,
                is_lightweight: false,
                manual_min_cores: None,
                manual_max_cores: None,
                timing: BuildKind::BigParallel.initial_timing(),
                max_retries: 2,
                is_mem_heavy: false,
                matched_rule: None,
                est_wall_sec: Some(120.0),
                explicit_outputs: vec!["out".into()],
            },
        );
        let mut dag = BuildDag::new(std::slice::from_ref(&drv), &metas, specs, Some(&drv), 30)
            .expect("valid single-node DAG");
        dag.mark_started(
            &drv,
            ActiveBuild {
                drv_path: drv.clone(),
                pkg_key: PkgKey::from("qtbase"),
                mode: ScheduleMode::Parallel,
                mode_source: ModeSource::Default,
                accelerator: Accelerator::None,
                quiet_host: false,
                force_solo: false,
                is_mem_heavy: false,
                is_lightweight: false,
                assigned_cores: 24,
                effective_core_footprint: 24,
                predicted_peak_bytes: 8 * crate::types::GIB,
                live_commit_bytes: 2 * crate::types::GIB,
                ram_commit_bytes: 2 * crate::types::GIB,
                est_wall_sec: 120.0,
                started_unix: 1_700_000_000,
                elapsed_sec: 60.0,
                current_phase: Some("buildPhase".into()),
                in_safe_tail: false,
                attempt: 1,
                concurrent_jobs_start: 1,
                concurrent_jobs_max: 1,
                pressure_band_at_start: PressureBand::Green,
                mem_avail_at_start: 64 * crate::types::GIB,
                preempting: false,
            },
        )
        .expect("mark_started");

        let mut trackers = BTreeMap::new();
        trackers.insert(
            drv.clone(),
            RunningBuildTracker::new(
                drv.clone(),
                PkgKey::from("qtbase"),
                BuildCancel::new(),
                None,
                1_700_000_000,
                1_700_000_000_000,
                32,
                None,
            ),
        );

        let (worker_tx, _worker_rx) = mpsc::channel(8);
        let caps = HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            mem_total_bytes: 128 * crate::types::GIB,
            ..Default::default()
        };
        let snapshot = SystemSnapshot {
            timestamp_unix: 1_700_000_060,
            mem: MemInfo {
                mem_total_bytes: 128 * crate::types::GIB,
                mem_available_bytes: 80 * crate::types::GIB,
                ..Default::default()
            },
            psi_cpu: Some(PsiMetric {
                some_avg10: 4.5,
                ..Default::default()
            }),
            user_psi_cpu: Some(PsiMetric {
                some_avg10: 1.2,
                ..Default::default()
            }),
            system_psi_cpu: Some(PsiMetric {
                some_avg10: 0.4,
                ..Default::default()
            }),
            non_build_busy_cores: Some(2.25),
            host_cpu_busy_ratio: Some(0.50),
            host_threads: 32,
            ..Default::default()
        };

        let mut state = RunState {
            run_id: 1,
            top_drv: drv.clone(),
            start_instant: TokioInstant::now(),
            start_unix: 1_700_000_000,
            start_unix_ms: 1_700_000_000_000,
            dag,
            metas,
            profiles: BTreeMap::new(),
            reprobe_keys: BTreeSet::new(),
            caps: caps.clone(),
            snapshot,
            admission: AdmissionController::new(BudgetsConfig::default(), caps),
            drain: DrainController::new(Default::default()),
            running_trackers: trackers,
            task_drvs: BTreeMap::new(),
            join_set: JoinSet::new(),
            worker_tx,
            engine_cancel: BuildCancel::new(),
            intermediate_gcroots: Vec::new(),
            top_gcroot: None,
            top_realized_out_path: None,
            noticed_profiles: BTreeSet::new(),
            profile_notices: Vec::new(),
            telemetry_buffer: Vec::new(),
            last_telemetry_sec: None,
            last_exhaustion_warn_sec: None,
            retry_attempts: 0,
            preemptions: 0,
            completed_builds: Vec::new(),
            shutting_down: false,
            disk_full_aborted: false,
            probe_warned: false,
        };

        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(PolicyConfig::default(), ".#test", ActivateAction::Build),
            Arc::new(DummyBackend),
            Arc::new(StubProbe::default()),
            Store::open_in_memory().expect("in-memory store"),
            Box::new(NullUi),
        );

        let active_footprint = |s: &RunState| match &s.dag.node(&drv).unwrap().state {
            NodeState::Running(a) => (a.is_in_safe_tail(), a.active_core_footprint()),
            other => panic!("expected Running, got {other:?}"),
        };

        // Entering fixupPhase latches safe tail and reports newly entered safe tail.
        assert!(engine.handle_worker_event_buffered(
            WorkerEvent::PhaseChanged {
                drv_path: drv.clone(),
                phase: "fixupPhase".into(),
                elapsed_sec: 61.0,
            },
            &mut state,
        ));
        assert_eq!(active_footprint(&state), (true, 1));

        // Post-fixup hook (`postPatchMkspecs`) keeps safe tail active without snapping back to 24c.
        assert!(!engine.handle_worker_event_buffered(
            WorkerEvent::PhaseChanged {
                drv_path: drv.clone(),
                phase: "postPatchMkspecs".into(),
                elapsed_sec: 63.0,
            },
            &mut state,
        ));
        assert_eq!(active_footprint(&state), (true, 1));

        // Explicit check phase (`installCheckPhase`) exits safe tail and restores full 24c footprint.
        assert!(!engine.handle_worker_event_buffered(
            WorkerEvent::PhaseChanged {
                drv_path: drv.clone(),
                phase: "installCheckPhase".into(),
                elapsed_sec: 65.0,
            },
            &mut state,
        ));
        assert_eq!(active_footprint(&state), (false, 24));

        // Re-entering distPhase latches safe tail again and triggers dispatch wakeup.
        assert!(engine.handle_worker_event_buffered(
            WorkerEvent::PhaseChanged {
                drv_path: drv.clone(),
                phase: "distPhase".into(),
                elapsed_sec: 70.0,
            },
            &mut state,
        ));
        assert_eq!(active_footprint(&state), (true, 1));

        // Verify CPU/contention telemetry fields are persisted into RunTelemetrySample.
        state.capture_telemetry_sample(70.0);
        let sample = state.telemetry_buffer.last().expect("telemetry captured");
        assert_eq!(sample.psi_cpu_some10, Some(4.5));
        assert_eq!(sample.user_psi_cpu_some10, Some(1.2));
        assert_eq!(sample.system_psi_cpu_some10, Some(0.4));
        assert_eq!(sample.non_build_busy_cores, Some(2.25));
    }

    #[test]
    fn compute_effective_cores_keeps_budget_anchored_across_solo_overlap_and_yellow_transitions() {
        use crate::config::policy::BudgetsConfig;
        use crate::types::{GIB, MemInfo, PressureBand, PsiMetric};

        let make_active =
            |name: &str, mode: ScheduleMode, is_lightweight: bool, cores: u16| ActiveBuild {
                drv_path: DrvPath::from(format!(
                    "/nix/store/0123456789abcdef0123456789abcdef-{name}-1.0.drv"
                )),
                pkg_key: PkgKey::from(name),
                mode,
                mode_source: ModeSource::Default,
                accelerator: Accelerator::None,
                quiet_host: false,
                force_solo: false,
                is_mem_heavy: false,
                is_lightweight,
                assigned_cores: cores,
                effective_core_footprint: cores,
                predicted_peak_bytes: GIB,
                live_commit_bytes: GIB,
                ram_commit_bytes: GIB,
                est_wall_sec: 60.0,
                started_unix: 1_700_000_000,
                elapsed_sec: 10.0,
                current_phase: Some("buildPhase".into()),
                in_safe_tail: false,
                attempt: 1,
                concurrent_jobs_start: 1,
                concurrent_jobs_max: 1,
                pressure_band_at_start: PressureBand::Green,
                mem_avail_at_start: 80 * GIB,
                preempting: false,
            };

        let caps = HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            mem_total_bytes: 128 * GIB,
            psi_mem_io_available: true,
            ..Default::default()
        };
        let green_admission = AdmissionController::new(BudgetsConfig::default(), caps.clone());
        assert_eq!(green_admission.band(), PressureBand::Green);
        assert_eq!(green_admission.core_budget(32), 30);
        assert_eq!(green_admission.solo_core_budget(32), 32);

        let mut yellow_admission = AdmissionController::new(BudgetsConfig::default(), caps);
        let yellow_snap = SystemSnapshot {
            timestamp_unix: 1_700_000_010,
            mem: MemInfo {
                mem_total_bytes: 128 * GIB,
                mem_available_bytes: 80 * GIB,
                ..Default::default()
            },
            psi_memory: PsiMetric {
                some_avg10: 12.0,
                ..Default::default()
            },
            host_threads: 32,
            ..Default::default()
        };
        yellow_admission.update_pressure(&yellow_snap, 10.0);
        assert_eq!(yellow_admission.band(), PressureBand::Yellow);
        assert_eq!(yellow_admission.core_budget(32), 16);
        assert_eq!(yellow_admission.solo_core_budget(32), 16);

        // 1. Single solo build at 32c in Green (green=30, solo=32) -> (32, 32).
        let solo_32 = make_active("solo-pkg", ScheduleMode::Parallel, false, 32);
        assert_eq!(
            compute_effective_cores(std::slice::from_ref(&solo_32), &green_admission, 32),
            (32, 32)
        );

        // 2. Single build at 32c after pressure drops to Yellow (green=16, solo=16) -> (32, 16).
        assert_eq!(
            compute_effective_cores(std::slice::from_ref(&solo_32), &yellow_admission, 32),
            (32, 16)
        );

        // 3. Concurrent builds with temporary installCheckPhase overlap
        //    (cores_used=36, green=30, solo=32) -> (36, 30), never inflated to 36 or 32.
        let mut qt_check = make_active("qtbase", ScheduleMode::Parallel, false, 24);
        qt_check.update_phase(Some("fixupPhase".into()));
        qt_check.update_phase(Some("installCheckPhase".into()));
        let concurrent_12 = make_active("peer-pkg", ScheduleMode::Parallel, false, 12);
        assert_eq!(
            compute_effective_cores(&[qt_check, concurrent_12], &green_admission, 32),
            (36, 30)
        );

        // 4. Concurrent builds when pressure drops to Yellow (cores_used=30, green=16, solo=16)
        //    -> (30, 16).
        let peer_a = make_active("peer-a", ScheduleMode::Parallel, false, 15);
        let peer_b = make_active("peer-b", ScheduleMode::Parallel, false, 15);
        assert_eq!(
            compute_effective_cores(&[peer_a.clone(), peer_b], &yellow_admission, 32),
            (30, 16)
        );

        // 5. Single build at 15c <= green=30 -> (15, 30).
        assert_eq!(
            compute_effective_cores(&[peer_a], &green_admission, 32),
            (15, 30)
        );

        // 6. Fast-lane (Fetch + Lightweight) builds alongside a single 32c solo build
        //    keep active_compute == 1 -> (32, 32).
        let fetch_job = make_active("src-tarball", ScheduleMode::Fetch, false, 1);
        let lightweight_job = make_active("wrap-bin", ScheduleMode::Parallel, true, 1);
        assert_eq!(
            compute_effective_cores(&[solo_32, fetch_job, lightweight_job], &green_admission, 32),
            (32, 32)
        );

        // Extra guard: single build exceeding solo_budget never stretches denominator past solo_budget,
        // and idle builds report active budget cleanly.
        let oversub_solo = make_active("oversub", ScheduleMode::Parallel, false, 36);
        assert_eq!(
            compute_effective_cores(&[oversub_solo], &green_admission, 32),
            (36, 32)
        );
        assert_eq!(compute_effective_cores(&[], &green_admission, 32), (0, 30));
        assert_eq!(compute_effective_cores(&[], &yellow_admission, 32), (0, 16));
    }
}
