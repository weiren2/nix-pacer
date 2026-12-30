mod completion;
mod dispatch;
mod tracker;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};

use crate::config::matcher::PolicyMatcher;
use crate::config::policy::PolicyConfig;
use crate::control::admission::{
    AdmissionConfig, AdmissionController, HeadroomSnapshot, sample_ram_commit_bytes,
};
use crate::control::drain::{DEFAULT_GIANT_WAIT_SEC, DrainController};
use crate::dag::graph::{BuildDag, DagStats};
use crate::nix::gcroot::GcRootGuard;
use crate::probe::host_thread_count;
use crate::profiler::aggregator::{
    ROLLING_WINDOW, is_build_phase, is_strictly_serial_phase, should_reprobe_parallelism,
};
use crate::profiler::identity::pkg_key;
use crate::scheduler::classify::classify_to_dag_spec;
use crate::scheduler::dispatch_common::{EffectiveCores, compute_effective_cores};
use crate::store::db::Store;
use crate::store::run_dag_sidecar_path;
use crate::supervisor::live::{LiveStateGuard, write_json_atomic};
use crate::types::{
    ActivateAction, ActiveBuild, ActiveBuildSummary, AttributionSource, BuildCancel, BuildOutcome,
    BuildSample, CgroupSample, CgroupTarget, DaemonConfig, DeferReason, DrvMeta, DrvPath,
    DrvStateStatus, DryRunPlan, FailureReport, HostCapabilities, NixBackend, NixPassthroughArgs,
    NodeState, PhaseProgressProfile, PkgKey, PkgProfile, RunDagSidecarRef, RunOutcome,
    RunTelemetrySample, ScheduleMode, StorePath, SystemProbe, SystemSnapshot, UiEvent, UiSink,
    UiSnapshot, WorkerEvent, unix_now_ms, unix_now_secs,
};

use self::completion::synthetic_error_outcome;
use self::tracker::{RunningBuildTracker, virtual_unix, virtual_unix_ms};

pub use self::tracker::{FailureLogMetadata, sanitize_filename_component, write_failure_log};
pub use crate::types::RunDagSidecar;

pub const DEFAULT_SYSTEM_POLL_INTERVAL: Duration = Duration::from_millis(500);
pub const DEFAULT_CGROUP_POLL_INTERVAL: Duration = Duration::from_millis(200);
pub const DEFAULT_UI_REFRESH_INTERVAL: Duration = Duration::from_millis(100);
pub const DEFAULT_TELEMETRY_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

const WORKER_EVENT_CHANNEL_CAPACITY: usize = 256;
const TELEMETRY_FLUSH_BATCH_SIZE: usize = 10;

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
    /// Directory where live run state (`live.json`) and DAG sidecars (`runs/run-<id>-dag.json`)
    /// are published (defaults to `None` in unit tests and `<state_dir>` in CLI execution).
    pub state_dir: Option<PathBuf>,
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
            state_dir: None,
            preprobed_capabilities: None,
            extra_args: NixPassthroughArgs::default(),
        }
    }
}

struct ActiveSnapshotContext {
    active_builds: Vec<ActiveBuild>,
    headroom: HeadroomSnapshot,
    host_threads: u16,
    cores: EffectiveCores,
    psi_io_full10: f64,
    psi_cpu_some10: Option<f64>,
    user_psi_cpu_some10: Option<f64>,
    system_psi_cpu_some10: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct PlannedDag {
    pub dag: BuildDag,
    pub metas: BTreeMap<DrvPath, DrvMeta>,
    pub profiles: BTreeMap<PkgKey, PkgProfile>,
}

pub struct PlannedDagInput<'a> {
    pub plan: &'a DryRunPlan,
    pub metas: BTreeMap<DrvPath, DrvMeta>,
    pub top_drv: &'a DrvPath,
    pub policy: &'a PolicyConfig,
    pub caps: &'a HostCapabilities,
    pub profiles: BTreeMap<PkgKey, PkgProfile>,
    pub store: Option<&'a Store>,
    pub retry_failed: bool,
}

/// Shared planning pipeline used by both `nix-pacer plan` and `SchedulerEngine` so dry-run plans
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
    let profiles: BTreeMap<PkgKey, PkgProfile> = match store {
        Some(db) => db
            .list_all_pkg_profiles()
            .context("failed to load package profiles")?
            .into_iter()
            .map(|p| (p.pkg_key.clone(), p))
            .collect(),
        None => BTreeMap::new(),
    };
    build_planned_dag_with_profiles(PlannedDagInput {
        plan,
        metas,
        top_drv,
        policy,
        caps,
        profiles,
        store,
        retry_failed,
    })
}

/// Planning pipeline variant accepting pre-merged `profiles` (for read-only in-memory policy
/// seed profile loading in `nix-pacer plan`).
pub fn build_planned_dag_with_profiles(input: PlannedDagInput<'_>) -> Result<PlannedDag> {
    let PlannedDagInput {
        plan,
        metas,
        top_drv,
        policy,
        caps,
        profiles,
        store,
        retry_failed,
    } = input;
    policy
        .validate_for_host(caps.host_threads.max(1))
        .context("policy configuration is invalid for this host")?;
    let matcher = PolicyMatcher::new(policy).context("failed to compile policy matcher")?;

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

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum AbortReason {
    DiskFull,
    StorePathMissing,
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

struct RunStateInit {
    run_id: i64,
    top_drv: DrvPath,
    start_instant: TokioInstant,
    start_unix: i64,
    start_unix_ms: i64,
    planned: PlannedDag,
    matcher: PolicyMatcher,
    phase_profiles: BTreeMap<PkgKey, PhaseProgressProfile>,
    reprobe_keys: BTreeSet<PkgKey>,
    caps: HostCapabilities,
    snapshot: SystemSnapshot,
    worker_tx: mpsc::Sender<WorkerEvent>,
    engine_cancel: BuildCancel,
    live_guard: Option<LiveStateGuard>,
}

struct RunState {
    run_id: i64,
    top_drv: DrvPath,
    start_instant: TokioInstant,
    start_unix: i64,
    start_unix_ms: i64,
    dag: BuildDag,
    metas: BTreeMap<DrvPath, DrvMeta>,
    profiles: BTreeMap<PkgKey, PkgProfile>,
    matcher: PolicyMatcher,
    phase_profiles: BTreeMap<PkgKey, PhaseProgressProfile>,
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
    last_defer_reason: Option<DeferReason>,
    live_guard: Option<LiveStateGuard>,
    live_warned: bool,
    retry_attempts: usize,
    preemptions: usize,
    completed_builds: Vec<CompletedBuildSummary>,
    shutting_down: bool,
    abort_reason: Option<AbortReason>,
    probe_warned: bool,
}

impl RunState {
    fn init(config: &SchedulerConfig, init: RunStateInit) -> Self {
        let admission = AdmissionController::with_config(
            config.policy.budgets.clone(),
            init.caps.clone(),
            config.admission.clone(),
        )
        .with_online_threads(init.caps.effective_online_threads());
        let drain = DrainController::new(config.policy.quiet_gate.clone())
            .with_giant_wait_sec(config.giant_wait_sec);
        let shutting_down =
            init.engine_cancel.graceful.is_cancelled() || init.engine_cancel.force.is_cancelled();

        Self {
            run_id: init.run_id,
            top_drv: init.top_drv,
            start_instant: init.start_instant,
            start_unix: init.start_unix,
            start_unix_ms: init.start_unix_ms,
            dag: init.planned.dag,
            metas: init.planned.metas,
            profiles: init.planned.profiles,
            matcher: init.matcher,
            phase_profiles: init.phase_profiles,
            reprobe_keys: init.reprobe_keys,
            caps: init.caps,
            snapshot: init.snapshot,
            admission,
            drain,
            running_trackers: BTreeMap::new(),
            task_drvs: BTreeMap::new(),
            join_set: JoinSet::new(),
            worker_tx: init.worker_tx,
            engine_cancel: init.engine_cancel,
            intermediate_gcroots: Vec::new(),
            top_gcroot: None,
            top_realized_out_path: None,
            noticed_profiles: BTreeSet::new(),
            profile_notices: Vec::new(),
            telemetry_buffer: Vec::with_capacity(TELEMETRY_FLUSH_BATCH_SIZE),
            last_telemetry_sec: None,
            last_exhaustion_warn_sec: None,
            last_defer_reason: None,
            live_guard: init.live_guard,
            live_warned: false,
            retry_attempts: 0,
            preemptions: 0,
            completed_builds: Vec::new(),
            shutting_down,
            abort_reason: None,
            probe_warned: false,
        }
    }

    fn publish_live_snapshot(&mut self, ui_snap: &UiSnapshot, ui: &mut dyn UiSink) {
        let Some(guard) = self.live_guard.as_ref() else {
            return;
        };
        if let Err(err) = guard.write_snapshot(ui_snap) {
            if !self.live_warned {
                self.live_warned = true;
                ui.on_event(&UiEvent::Warning {
                    message: format!(
                        "failed to write live state {}: {err}",
                        guard.path().display()
                    ),
                });
            }
        } else {
            self.live_warned = false;
        }
    }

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

    fn apply_cgroup_sample(&mut self, drv_path: &DrvPath, sample: &CgroupSample) {
        let Some(tracker) = self.running_trackers.get_mut(drv_path) else {
            return;
        };
        let elapsed = tracker.started_at.elapsed().as_secs_f64();
        tracker.record_sample(sample, elapsed);
        if tracker.saw_sample() {
            let ram_commit = sample_ram_commit_bytes(&sample.stats, &self.snapshot);
            let _ = self.dag.update_active_build(drv_path, |a| {
                a.live_commit_bytes = sample.stats.live_commit_bytes();
                a.ram_commit_bytes = ram_commit;
                a.elapsed_sec = elapsed;
            });
        }
    }

    fn active_snapshot_context(&self) -> ActiveSnapshotContext {
        let active_builds: Vec<ActiveBuild> =
            self.dag.active_builds().into_iter().cloned().collect();
        let headroom = self
            .admission
            .compute_headroom(&self.snapshot, &active_builds);
        let host_threads = self.caps.host_threads.max(1);
        let cores = compute_effective_cores(&active_builds, &self.admission, host_threads);
        ActiveSnapshotContext {
            active_builds,
            headroom,
            host_threads,
            cores,
            psi_io_full10: self
                .snapshot
                .build_io_psi
                .as_ref()
                .map_or(self.snapshot.psi_io.full_avg10, |p| p.full_avg10),
            psi_cpu_some10: self.snapshot.psi_cpu.as_ref().map(|p| p.some_avg10),
            user_psi_cpu_some10: self.snapshot.user_psi_cpu.as_ref().map(|p| p.some_avg10),
            system_psi_cpu_some10: self.snapshot.system_psi_cpu.as_ref().map(|p| p.some_avg10),
        }
    }

    fn capture_telemetry_sample(&mut self, elapsed_sec: f64) {
        let ctx = self.active_snapshot_context();
        let sample = RunTelemetrySample {
            run_id: self.run_id,
            timestamp_ms: self.now_unix_ms(elapsed_sec),
            pressure_band: self.admission.band(),
            active_jobs: ctx.active_builds.len().min(usize::from(u16::MAX)) as u16,
            cores_used: ctx.cores.cores_used,
            core_budget: ctx.cores.core_budget,
            mem_avail_bytes: self.snapshot.mem.mem_available_bytes,
            effective_ram_bytes: ctx.headroom.effective_ram_bytes,
            admit_budget_bytes: ctx.headroom.admit_budget_bytes,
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
            psi_io_full10: ctx.psi_io_full10,
            cpu_busy_ratio: self.snapshot.host_cpu_busy_ratio,
            psi_cpu_some10: ctx.psi_cpu_some10,
            user_psi_cpu_some10: ctx.user_psi_cpu_some10,
            system_psi_cpu_some10: ctx.system_psi_cpu_some10,
            non_build_busy_cores: self.snapshot.non_build_busy_cores,
        };
        self.telemetry_buffer.push(sample);
        self.last_telemetry_sec = Some(elapsed_sec);
    }

    fn build_ui_snapshot(&self, elapsed_sec: f64) -> UiSnapshot {
        let stats = self.dag.stats();
        let ctx = self.active_snapshot_context();
        let active_builds = ctx
            .active_builds
            .into_iter()
            .map(|a| {
                let active_cores = Some(a.active_core_footprint());
                let remaining_sec = Some(a.estimate_remaining_sec());
                ActiveBuildSummary {
                    drv_path: a.drv_path,
                    pkg_key: a.pkg_key,
                    mode: a.mode,
                    accelerator: a.accelerator,
                    is_mem_heavy: a.is_mem_heavy,
                    cores: a.assigned_cores,
                    active_cores,
                    phase: a.current_phase,
                    elapsed_sec: a.elapsed_sec,
                    remaining_sec,
                    live_commit_bytes: a.live_commit_bytes,
                    predicted_peak_bytes: a.predicted_peak_bytes,
                    attempt: a.attempt,
                }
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
            defer_reason: self.last_defer_reason,
            effective_ram_bytes: ctx.headroom.effective_ram_bytes,
            admit_budget_bytes: ctx.headroom.admit_budget_bytes,
            mem_avail_bytes: self.snapshot.mem.mem_available_bytes,
            zfs_present: self.caps.zfs_present || self.snapshot.zfs_arc.is_some(),
            arc_reclaimable_bytes: ctx.headroom.arc_reclaimable_bytes,
            disk_swap_used_ratio: self.snapshot.mem.swap.disk_swap_used_ratio(),
            zram_used_ratio: self.snapshot.mem.swap.zram_used_ratio(),
            psi_mem_some10: self.snapshot.psi_memory.some_avg10,
            psi_mem_full10: self.snapshot.psi_memory.full_avg10,
            psi_io_full10: ctx.psi_io_full10,
            cores_used: ctx.cores.cores_used,
            core_budget: ctx.cores.core_budget,
            base_core_budget: self.admission.base_core_budget(ctx.host_threads),
            cpu_contention_trim: self.admission.cpu_contention_trim(),
            non_build_busy_cores: self.snapshot.non_build_busy_cores,
            user_psi_cpu_some10: ctx.user_psi_cpu_some10,
            system_psi_cpu_some10: ctx.system_psi_cpu_some10,
            psi_cpu_some10: ctx.psi_cpu_some10,
            active_builds,
            elapsed_sec,
            timestamp_unix: self.now_unix(elapsed_sec),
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
        let matcher =
            PolicyMatcher::new(&self.config.policy).context("failed to compile policy matcher")?;
        let planned = build_planned_dag(
            plan,
            metas,
            top_drv,
            &self.config.policy,
            &caps,
            Some(&self.store),
            self.config.retry_failed,
        )?;
        let phase_rows = self
            .store
            .list_recent_phase_duration_samples(ROLLING_WINDOW)
            .context("failed to load phase duration samples")?;
        let phase_profiles = build_phase_progress_profiles(phase_rows);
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

        if let Some(state_dir) = self.config.state_dir.as_deref() {
            let sidecar_path = run_dag_sidecar_path(state_dir, run_id);
            let sidecar = RunDagSidecarRef {
                run_id,
                flake_ref: &self.config.flake_ref,
                top_drv,
                dry_run: plan,
                metas: &planned.metas,
            };
            if let Err(err) = write_json_atomic(&sidecar_path, &sidecar) {
                self.ui.on_event(&UiEvent::Warning {
                    message: format!(
                        "failed to write DAG sidecar {}: {err}",
                        sidecar_path.display()
                    ),
                });
            }
        }

        let live_guard =
            self.config.state_dir.as_deref().map(|dir| {
                LiveStateGuard::new(dir, Some(run_id), &self.config.flake_ref, start_unix)
            });

        self.ui.on_event(&UiEvent::PlanReady {
            to_build: plan.to_build.len(),
            to_fetch: plan.to_fetch.len(),
        });

        let (worker_tx, mut worker_rx) =
            mpsc::channel::<WorkerEvent>(WORKER_EVENT_CHANNEL_CAPACITY);
        // Derive a run-scoped child cancel token so internal DiskFull/StorePathMissing aborts
        // cancel active workers without mutating the caller's signal `BuildCancel`.
        let engine_cancel = cancel.child_token();
        let reprobe_keys = self.compute_initial_reprobe_keys(&planned.profiles);

        let mut state = RunState::init(
            &self.config,
            RunStateInit {
                run_id,
                top_drv: top_drv.clone(),
                start_instant,
                start_unix,
                start_unix_ms,
                planned,
                matcher,
                phase_profiles,
                reprobe_keys,
                caps,
                snapshot,
                worker_tx,
                engine_cancel,
                live_guard,
            },
        );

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
        let initial_ui_snap = state.build_ui_snapshot(state.elapsed_sec());
        state.publish_live_snapshot(&initial_ui_snap, &mut *self.ui);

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
                    self.handle_joined_worker(joined, &mut worker_rx, &mut state).await?;
                }

                _ = sys_tick.tick(), if !state.shutting_down => {
                    self.handle_system_tick(&mut state).await?;
                }

                _ = cg_tick.tick(), if !state.running_trackers.is_empty() => {
                    self.poll_all_cgroups(&mut state).await;
                }

                _ = ui_tick.tick() => {
                    state.refresh_active_elapsed();
                    let elapsed = state.elapsed_sec();
                    self.emit_ui_and_live_snapshot(&mut state, elapsed);
                }
            }
        }

        while let Ok(ev) = worker_rx.try_recv() {
            let _ = self.handle_worker_event_buffered(ev, &mut state);
        }

        self.finalize_run(state)
    }

    fn emit_ui_and_live_snapshot(&mut self, state: &mut RunState, elapsed_sec: f64) {
        let ui_snap = state.build_ui_snapshot(elapsed_sec);
        state.publish_live_snapshot(&ui_snap, &mut *self.ui);
        self.ui.on_snapshot(&ui_snap);
    }

    fn emit_drain_change(&mut self, state: &RunState, changed: bool) {
        if changed {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: state.drain.target().clone(),
            });
        }
    }

    fn compute_initial_reprobe_keys(
        &self,
        profiles: &BTreeMap<PkgKey, PkgProfile>,
    ) -> BTreeSet<PkgKey> {
        let mut reprobe_keys = BTreeSet::new();
        if !self.config.policy.auto_apply_profiles {
            return reprobe_keys;
        }
        for (key, profile) in profiles {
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
        reprobe_keys
    }

    async fn handle_joined_worker(
        &mut self,
        joined: std::result::Result<(DrvPath, Result<BuildOutcome>), tokio::task::JoinError>,
        worker_rx: &mut mpsc::Receiver<WorkerEvent>,
        state: &mut RunState,
    ) -> Result<()> {
        // Worker `tx.send()` calls happen-before task exit; drain queued phase/telemetry
        // events before removing the tracker so trailing observations are never lost.
        while let Ok(ev) = worker_rx.try_recv() {
            let _ = self.handle_worker_event_buffered(ev, state);
        }

        let now_sec = state.elapsed_sec();
        state.refresh_active_elapsed();

        let Some((drv_path, outcome)) = self.unpack_joined_worker(joined, state) else {
            return Ok(());
        };
        let Some(tracker) = state.running_trackers.remove(&drv_path) else {
            return Ok(());
        };

        let abort_reason = self
            .handle_build_completion(tracker, outcome, state, now_sec)
            .await?;

        if let Some(reason) = abort_reason {
            // `DiskFull` is sticky: during the shutdown race other in-flight builds often fail with
            // missing-path errors caused by the same full store, which must not mask the root cause.
            if state.abort_reason != Some(AbortReason::DiskFull) {
                state.abort_reason = Some(reason);
            }
            state.shutting_down = true;
            state.engine_cancel.graceful.cancel();
        }

        if !state.shutting_down && !state.dag.is_complete() {
            self.try_dispatch(state, now_sec)?;
        }
        if state.dag.is_complete() {
            state.last_defer_reason = None;
        }
        let snap_elapsed = state.elapsed_sec();
        self.emit_ui_and_live_snapshot(state, snap_elapsed);
        Ok(())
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

        state.dag.update_active_slacks();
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
        let outcome = match state.abort_reason {
            Some(AbortReason::DiskFull) => RunOutcome::AbortedDiskFull,
            Some(AbortReason::StorePathMissing) => RunOutcome::AbortedStorePathMissing,
            None if state.shutting_down && !stats.all_realized() => RunOutcome::Interrupted,
            None if stats.all_realized() => RunOutcome::Succeeded,
            None => RunOutcome::PartialFailed,
        };

        self.store
            .finish_run(state.run_id, outcome, finished_unix)
            .context("failed to record run outcome in SQLite")?;

        drop(state.live_guard.take());
        if stats.is_complete() {
            state.last_defer_reason = None;
        }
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
            if let Ok((drv_path, Ok(Some(sample)))) = joined {
                state.apply_cgroup_sample(&drv_path, &sample);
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
        let mut phase_updated = false;
        if let WorkerEvent::PhaseChanged {
            ref drv_path,
            ref phase,
            ..
        } = ev
            && let Some(tracker) = state.running_trackers.get(drv_path)
        {
            phase_updated = true;
            if is_build_phase(tracker.current_phase.as_deref())
                || is_build_phase(Some(phase.as_str()))
            {
                let target = CgroupTarget {
                    drv_path: tracker.drv_path.clone(),
                    drv_hash: tracker.drv_hash.clone(),
                    solo_mode: state.running_trackers.len() == 1,
                };
                if let Ok(Some(sample)) = self.probe.sample_cgroup(&target).await {
                    state.apply_cgroup_sample(drv_path, &sample);
                }
            }
        }

        let entered_safe_tail = self.handle_worker_event_buffered(ev, state);
        if entered_safe_tail && !state.shutting_down && !state.dag.is_complete() {
            let now_sec = state.elapsed_sec();
            state.refresh_active_elapsed();
            self.try_dispatch(state, now_sec)?;
        }
        if phase_updated {
            state.refresh_active_elapsed();
            let snap_elapsed = state.elapsed_sec();
            self.emit_ui_and_live_snapshot(state, snap_elapsed);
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
                let sample = CgroupSample { stats, source };
                state.apply_cgroup_sample(&drv_path, &sample);
                false
            }
            WorkerEvent::Started { .. } => false,
        }
    }
}

fn aggregate_phase_progress_profile<'a>(
    phase_jsons: impl IntoIterator<Item = &'a str>,
) -> Option<PhaseProgressProfile> {
    let mut phase_sums: BTreeMap<String, (f64, usize)> = BTreeMap::new();
    for phase_json in phase_jsons {
        let Ok(phases) = serde_json::from_str::<BTreeMap<String, f64>>(phase_json) else {
            continue;
        };
        if !phases.values().any(|d| d.is_finite() && *d > 0.0) {
            continue;
        }
        for (phase, dur) in phases {
            if dur.is_finite() && dur > 0.0 {
                let entry = phase_sums.entry(phase).or_insert((0.0, 0));
                entry.0 += dur;
                entry.1 += 1;
            }
        }
    }

    let mut phase_durations_sec = BTreeMap::new();
    let mut total_profiled_sec = 0.0_f64;
    for (phase, (sum, count)) in phase_sums {
        if count > 0 {
            let avg = sum / (count as f64);
            if avg.is_finite() && avg > 0.0 {
                total_profiled_sec += avg;
                phase_durations_sec.insert(phase, avg);
            }
        }
    }
    (!phase_durations_sec.is_empty()).then_some(PhaseProgressProfile {
        phase_durations_sec,
        total_profiled_sec,
    })
}

pub(super) fn build_pkg_phase_progress_profile(
    samples: &[BuildSample],
) -> Option<PhaseProgressProfile> {
    aggregate_phase_progress_profile(
        samples
            .iter()
            .filter(|s| s.succeeded && s.is_profile_eligible())
            .map(|s| s.phase_durations_json.as_str()),
    )
}

pub(super) fn build_phase_progress_profiles(
    rows: Vec<(PkgKey, String, f64, u16)>,
) -> BTreeMap<PkgKey, PhaseProgressProfile> {
    let mut grouped: BTreeMap<PkgKey, Vec<String>> = BTreeMap::new();
    for (pkg_key, phase_json, _wall_sec, _cores) in rows {
        grouped.entry(pkg_key).or_default().push(phase_json);
    }
    grouped
        .into_iter()
        .filter_map(|(pkg_key, jsons)| {
            aggregate_phase_progress_profile(jsons.iter().map(String::as_str))
                .map(|profile| (pkg_key, profile))
        })
        .collect()
}

pub(super) fn scale_phase_profile(
    profile: &PhaseProgressProfile,
    target_wall_sec: f64,
) -> PhaseProgressProfile {
    if !target_wall_sec.is_finite()
        || target_wall_sec <= 0.0
        || !profile.total_profiled_sec.is_finite()
        || profile.total_profiled_sec <= 0.0
        || (profile.total_profiled_sec - target_wall_sec).abs() < 1e-6
    {
        return profile.clone();
    }

    let mut serial_sum = 0.0_f64;
    let mut par_sum = 0.0_f64;
    for (phase, &dur) in &profile.phase_durations_sec {
        if dur.is_finite() && dur > 0.0 {
            if is_strictly_serial_phase(phase) {
                serial_sum += dur;
            } else {
                par_sum += dur;
            }
        }
    }

    let mut scaled = BTreeMap::new();
    let mut total = 0.0_f64;
    if par_sum > 0.0 && serial_sum < target_wall_sec {
        let par_scale = (target_wall_sec - serial_sum) / par_sum;
        for (phase, &dur) in &profile.phase_durations_sec {
            if dur.is_finite() && dur > 0.0 {
                let adjusted = if is_strictly_serial_phase(phase) {
                    dur
                } else {
                    dur * par_scale
                };
                total += adjusted;
                scaled.insert(phase.clone(), adjusted);
            }
        }
    } else {
        let uniform_scale = target_wall_sec / profile.total_profiled_sec;
        for (phase, &dur) in &profile.phase_durations_sec {
            if dur.is_finite() && dur > 0.0 {
                let adjusted = dur * uniform_scale;
                total += adjusted;
                scaled.insert(phase.clone(), adjusted);
            }
        }
    }

    PhaseProgressProfile {
        phase_durations_sec: scaled,
        total_profiled_sec: total,
    }
}
