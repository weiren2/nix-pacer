use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};

use crate::config::matcher::{PolicyMatcher, detect_fod, is_empirical_applicable};
use crate::config::policy::PolicyConfig;
use crate::control::admission::{
    AdmissionCandidate, AdmissionConfig, AdmissionController, sample_ram_commit_bytes,
};
use crate::control::drain::{DEFAULT_GIANT_WAIT_SEC, DrainController};
use crate::control::sizer::{SizerCandidate, resolve_core_bounds};
use crate::dag::graph::{BuildDag, DagNode, DagStats};
use crate::nix::gcroot::{GcRootGuard, allocate_link_path};
use crate::probe::host_thread_count;
use crate::profiler::aggregator::{ROLLING_WINDOW, aggregate_profile, predict_admit_mem_bytes};
use crate::profiler::identity::pkg_key;
use crate::scheduler::classify::{
    FailureInput, active_phase_tail, classify_failure_report, classify_to_dag_spec,
    detect_parallel_make_race,
};
use crate::scheduler::retry::{RetryDecision, RetryDecisionInput, decide_retry};
use crate::store::db::Store;
use crate::types::{
    ActivateAction, ActiveBuild, ActiveBuildSummary, AdmissionDecision, AttributionSource,
    BuildCancel, BuildMetrics, BuildOutcome, BuildRequest, BuildSample, CgroupSample,
    CgroupSummary, CgroupTarget, DaemonConfig, DeferReason, DetectedFlags, DrainTarget, DrvMeta,
    DrvPath, DrvStateRecord, DrvStateStatus, DryRunPlan, FailureClass, FailureReport,
    HostCapabilities, NixBackend, NixPassthroughArgs, NodeState, OomAttributionSource, PkgKey,
    PkgProfile, RunOutcome, ScheduleMode, StorePath, SystemProbe, SystemSnapshot,
    TelemetryCompleteness, UiEvent, UiSink, UiSnapshot, WorkerEvent,
};

pub const DEFAULT_SYSTEM_POLL_INTERVAL: Duration = Duration::from_millis(500);
pub const DEFAULT_CGROUP_POLL_INTERVAL: Duration = Duration::from_millis(200);
pub const DEFAULT_UI_REFRESH_INTERVAL: Duration = Duration::from_millis(100);
const SHORT_BUILD_WALL_ONLY_SEC: f64 = 0.2;
const WORKER_EVENT_CHANNEL_CAPACITY: usize = 256;
const KERNEL_OOM_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub policy: PolicyConfig,
    pub admission: AdmissionConfig,
    pub system_poll_interval: Duration,
    pub cgroup_poll_interval: Duration,
    pub ui_refresh_interval: Duration,
    pub giant_wait_sec: f64,
    pub retry_failed: bool,
    pub flake_ref: String,
    pub target_host: Option<String>,
    pub action: ActivateAction,
    /// When set, each build uses `--out-link` under this directory so intermediate outputs stay
    /// GC-rooted for the entire run and `top_drv` is pinned atomically with zero post-build TOCTOU.
    pub gcroot_dir: Option<PathBuf>,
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
            giant_wait_sec: DEFAULT_GIANT_WAIT_SEC,
            retry_failed: false,
            flake_ref: flake_ref.into(),
            target_host: None,
            action,
            gcroot_dir: None,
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
/// memory-heaviness badges, core bounds, and CP-LPT ordering.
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

    let mut dag = BuildDag::new(&plan.to_build, &metas, specs, Some(top_drv))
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
}

struct RunningBuildTracker {
    drv_path: DrvPath,
    drv_hash: String,
    pkg_key: PkgKey,
    child_cancel: BuildCancel,
    out_link: Option<PathBuf>,
    started_at: TokioInstant,
    started_unix: i64,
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
    build_phase_cpu_sec: f64,
    prev_total_cpu_sec: f64,
}

impl RunningBuildTracker {
    fn new(
        drv_path: DrvPath,
        pkg_key: PkgKey,
        child_cancel: BuildCancel,
        out_link: Option<PathBuf>,
        started_at: TokioInstant,
        started_unix: i64,
        slice_oom_kills_at_start: Option<u64>,
    ) -> Self {
        let drv_hash = drv_path.hash_part().unwrap_or_default().to_owned();
        Self {
            drv_path,
            drv_hash,
            pkg_key,
            child_cancel,
            out_link,
            started_at,
            started_unix,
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
            build_phase_cpu_sec: 0.0,
            prev_total_cpu_sec: 0.0,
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

    fn record_sample(&mut self, sample: &CgroupSample) {
        match sample.source {
            AttributionSource::CgroupV2 => self.seen_cgroup_v2 = true,
            AttributionSource::ProcSolo => self.seen_proc_solo = true,
            AttributionSource::LogOnly => {}
        }

        let stats = &sample.stats;
        let total_cpu = (stats.cpu_user_sec + stats.cpu_sys_sec).max(0.0);
        let delta = (total_cpu - self.prev_total_cpu_sec).max(0.0);
        if is_build_phase(self.current_phase.as_deref()) {
            self.build_phase_cpu_sec += delta;
        }
        self.prev_total_cpu_sec = self.prev_total_cpu_sec.max(total_cpu);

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

    fn to_summary(&self) -> CgroupSummary {
        CgroupSummary {
            cpu_user_sec: Some(self.last_cpu_user_sec),
            cpu_sys_sec: Some(self.last_cpu_sys_sec),
            build_phase_cpu_sec: (self.build_phase_cpu_sec > 0.0)
                .then_some(self.build_phase_cpu_sec),
            peak_anon_commit_bytes: Some(self.peak_anon_commit_bytes),
            peak_total_mem_bytes: Some(self.peak_total_mem_bytes),
            cgroup_memory_peak_bytes: self.cgroup_memory_peak_bytes,
            peak_swap_bytes: self.peak_swap_bytes,
            peak_pids: self.peak_pids,
            io_read_bytes: self.seen_cgroup_v2.then_some(self.last_io_read_bytes),
            io_write_bytes: self.seen_cgroup_v2.then_some(self.last_io_write_bytes),
            oom_kill_count: self.max_oom_kill_count,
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
        let start_unix = unix_now();

        if let Some(dir) = &self.config.gcroot_dir {
            std::fs::create_dir_all(dir).with_context(|| {
                format!("failed to prepare GC root directory {}", dir.display())
            })?;
        }

        let base_caps = self.probe.host_capabilities().await;
        let daemon = match self.backend.probe_daemon_config(cancel.child_token()).await {
            Ok(cfg) => cfg,
            Err(err) => {
                self.ui.on_event(&UiEvent::Warning {
                    message: format!("failed to probe nix-daemon config ({err}); using defaults"),
                });
                DaemonConfig::default()
            }
        };
        let mut caps = base_caps.with_daemon(daemon);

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
        if caps.mem_total_bytes == 0 {
            caps.mem_total_bytes = snapshot.mem.mem_total_bytes;
        }
        if snapshot.host_threads == 0 {
            snapshot.host_threads = caps.host_threads;
        }

        let planned = build_planned_dag(
            plan,
            metas,
            top_drv,
            &self.config.policy,
            &caps,
            Some(&self.store),
            self.config.retry_failed,
        )?;
        let mut dag = planned.dag;
        let metas = planned.metas;
        let mut profiles = planned.profiles;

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

        let mut admission = AdmissionController::with_config(
            self.config.policy.budgets.clone(),
            caps.clone(),
            self.config.admission.clone(),
        );
        let mut drain = DrainController::new(self.config.policy.quiet_gate.clone())
            .with_giant_wait_sec(self.config.giant_wait_sec);

        let mut running_trackers: BTreeMap<DrvPath, RunningBuildTracker> = BTreeMap::new();
        let mut task_drvs: BTreeMap<tokio::task::Id, DrvPath> = BTreeMap::new();
        let mut join_set: JoinSet<(DrvPath, Result<BuildOutcome>)> = JoinSet::new();
        let (worker_tx, mut worker_rx) =
            mpsc::channel::<WorkerEvent>(WORKER_EVENT_CHANNEL_CAPACITY);

        let mut intermediate_gcroots: Vec<GcRootGuard> = Vec::new();
        let mut top_gcroot: Option<GcRootGuard> = None;
        let mut top_realized_out_path: Option<StorePath> = None;

        // Derive a run-scoped child cancel token so internal DiskFull aborts cancel active
        // workers without mutating the caller's signal `BuildCancel`.
        let engine_cancel = cancel.child_token();
        let mut shutting_down =
            engine_cancel.graceful.is_cancelled() || engine_cancel.force.is_cancelled();
        let mut disk_full_aborted = false;
        let mut last_exhaustion_warn_sec: Option<f64> = None;
        let mut probe_warned = false;
        let mut noticed_profiles: BTreeSet<PkgKey> = BTreeSet::new();
        let mut profile_notices: Vec<(PkgKey, ScheduleMode, ScheduleMode, f64)> = Vec::new();

        let mut sys_tick = tokio::time::interval(self.config.system_poll_interval);
        sys_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut cg_tick = tokio::time::interval(self.config.cgroup_poll_interval);
        cg_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ui_tick = tokio::time::interval(self.config.ui_refresh_interval);
        ui_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        sys_tick.tick().await;
        cg_tick.tick().await;
        ui_tick.tick().await;

        if !shutting_down && !dag.is_complete() {
            let now_sec = start_instant.elapsed().as_secs_f64();
            let now_unix = virtual_unix(start_unix, now_sec);
            if let Some((from, to)) = admission.update_pressure(&snapshot, now_sec) {
                self.ui.on_event(&UiEvent::PressureChanged { from, to });
            }
            self.try_dispatch(
                &mut dag,
                &profiles,
                &caps,
                &snapshot,
                &mut admission,
                &mut drain,
                &mut running_trackers,
                &mut task_drvs,
                &mut join_set,
                &worker_tx,
                &engine_cancel,
                now_sec,
                now_unix,
                &mut last_exhaustion_warn_sec,
            )?;
        }

        while (!dag.is_complete() && !shutting_down) || !join_set.is_empty() {
            tokio::select! {
                _ = engine_cancel.graceful.cancelled(), if !shutting_down => {
                    shutting_down = true;
                    self.ui.on_event(&UiEvent::Warning {
                        message: "cancellation received; stopping new builds and draining active children".to_owned(),
                    });
                }

                Some(ev) = worker_rx.recv() => {
                    self.handle_worker_event_live(ev, &snapshot, &mut dag, &mut running_trackers).await;
                }

                Some(joined) = join_set.join_next(), if !join_set.is_empty() => {
                    // Worker `tx.send()` calls happen-before task exit; drain queued phase/telemetry
                    // events before removing the tracker so trailing observations are never lost.
                    while let Ok(ev) = worker_rx.try_recv() {
                        self.handle_worker_event_buffered(ev, &snapshot, &mut dag, &mut running_trackers);
                    }

                    let now_sec = start_instant.elapsed().as_secs_f64();
                    let now_unix = virtual_unix(start_unix, now_sec);
                    refresh_active_elapsed(&mut dag, &running_trackers);

                    let (drv_path, outcome) = match joined {
                        Ok((drv, Ok(out))) => {
                            task_drvs.retain(|_, d| d != &drv);
                            (drv, out)
                        }
                        Ok((drv, Err(err))) => {
                            task_drvs.retain(|_, d| d != &drv);
                            (drv.clone(), synthetic_error_outcome(drv, &err))
                        }
                        Err(join_err) => {
                            let Some(drv) = task_drvs.remove(&join_err.id()) else {
                                self.ui.on_event(&UiEvent::Warning {
                                    message: format!("untracked worker task panicked: {join_err}"),
                                });
                                continue;
                            };
                            let err = anyhow!("worker task panicked: {join_err}");
                            self.ui.on_event(&UiEvent::Warning {
                                message: format!("worker for {drv} panicked: {join_err}"),
                            });
                            (drv.clone(), synthetic_error_outcome(drv, &err))
                        }
                    };

                    let Some(tracker) = running_trackers.remove(&drv_path) else {
                        continue;
                    };

                    let is_disk_full = self
                        .handle_build_completion(
                            run_id,
                            top_drv,
                            tracker,
                            outcome,
                            &mut dag,
                            &metas,
                            &mut profiles,
                            &caps,
                            &snapshot,
                            &mut admission,
                            &mut drain,
                            shutting_down || engine_cancel.graceful.is_cancelled(),
                            now_sec,
                            now_unix,
                            &mut noticed_profiles,
                            &mut profile_notices,
                            &mut intermediate_gcroots,
                            &mut top_gcroot,
                            &mut top_realized_out_path,
                        )
                        .await?;

                    if is_disk_full {
                        disk_full_aborted = true;
                        shutting_down = true;
                        engine_cancel.graceful.cancel();
                    }

                    if !shutting_down && !dag.is_complete() {
                        self.try_dispatch(
                            &mut dag,
                            &profiles,
                            &caps,
                            &snapshot,
                            &mut admission,
                            &mut drain,
                            &mut running_trackers,
                            &mut task_drvs,
                            &mut join_set,
                            &worker_tx,
                            &engine_cancel,
                            now_sec,
                            now_unix,
                            &mut last_exhaustion_warn_sec,
                        )?;
                    }
                }

                _ = sys_tick.tick(), if !shutting_down => {
                    match self.probe.sample_system().await {
                        Ok(snap) => {
                            snapshot = snap;
                            if snapshot.host_threads == 0 {
                                snapshot.host_threads = caps.host_threads;
                            }
                            probe_warned = false;
                        }
                        Err(err) => {
                            if !probe_warned {
                                self.ui.on_event(&UiEvent::Warning {
                                    message: format!("system probe failed ({err}); retaining last snapshot"),
                                });
                                probe_warned = true;
                            }
                        }
                    }

                    let now_sec = start_instant.elapsed().as_secs_f64();
                    let now_unix = virtual_unix(start_unix, now_sec);
                    refresh_active_elapsed(&mut dag, &running_trackers);

                    if let Some((from, to)) = admission.update_pressure(&snapshot, now_sec) {
                        self.ui.on_event(&UiEvent::PressureChanged { from, to });
                    }

                    let active_vec: Vec<ActiveBuild> =
                        dag.active_builds().into_iter().cloned().collect();
                    if let Some(victim_drv) = admission.check_preemption(&active_vec, now_sec)
                        && let Some(tracker) = running_trackers.get_mut(&victim_drv)
                    {
                        tracker.preempted = true;
                        let _ = dag.update_active_build(&victim_drv, |a| a.preempting = true);
                        tracker.child_cancel.graceful.cancel();
                    }

                    if !dag.is_complete() {
                        self.try_dispatch(
                            &mut dag,
                            &profiles,
                            &caps,
                            &snapshot,
                            &mut admission,
                            &mut drain,
                            &mut running_trackers,
                            &mut task_drvs,
                            &mut join_set,
                            &worker_tx,
                            &engine_cancel,
                            now_sec,
                            now_unix,
                            &mut last_exhaustion_warn_sec,
                        )?;
                    }
                }

                _ = cg_tick.tick(), if !running_trackers.is_empty() => {
                    self.poll_all_cgroups(&snapshot, &mut dag, &mut running_trackers).await;
                }

                _ = ui_tick.tick() => {
                    refresh_active_elapsed(&mut dag, &running_trackers);
                    let ui_snap = build_ui_snapshot(
                        &dag,
                        &caps,
                        &snapshot,
                        &admission,
                        &drain,
                        start_instant.elapsed().as_secs_f64(),
                    );
                    self.ui.on_snapshot(&ui_snap);
                }
            }
        }

        while let Ok(ev) = worker_rx.try_recv() {
            self.handle_worker_event_buffered(ev, &snapshot, &mut dag, &mut running_trackers);
        }

        let elapsed_sec = start_instant.elapsed().as_secs_f64();
        let finished_unix = virtual_unix(start_unix, elapsed_sec);
        let stats = dag.stats();
        let outcome = if disk_full_aborted {
            RunOutcome::AbortedDiskFull
        } else if shutting_down && !stats.all_realized() {
            RunOutcome::Interrupted
        } else if stats.all_realized() {
            RunOutcome::Succeeded
        } else {
            RunOutcome::PartialFailed
        };

        self.store
            .finish_run(run_id, outcome, finished_unix)
            .context("failed to record run outcome in SQLite")?;

        let final_ui_snap =
            build_ui_snapshot(&dag, &caps, &snapshot, &admission, &drain, elapsed_sec);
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
        drop(intermediate_gcroots);

        let mut realized = Vec::new();
        let mut permanent_failures = Vec::new();
        let mut pruned = Vec::new();
        for node in dag.nodes() {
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

        let top_drv_realized = if dag.is_empty() {
            true
        } else {
            dag.node(top_drv)
                .map(|n| matches!(n.state, NodeState::Realized(_)))
                .unwrap_or(stats.all_realized())
        };

        Ok(SchedulerResult {
            run_id,
            outcome,
            stats,
            realized,
            permanent_failures,
            pruned,
            profile_notices,
            elapsed_sec,
            top_drv_realized,
            top_realized_out_path,
            top_gcroot,
        })
    }

    async fn poll_all_cgroups(
        &self,
        snapshot: &SystemSnapshot,
        dag: &mut BuildDag,
        running_trackers: &mut BTreeMap<DrvPath, RunningBuildTracker>,
    ) {
        let solo_mode = running_trackers.len() == 1;
        let mut polls = JoinSet::new();
        for tracker in running_trackers.values() {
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
                && let Some(tracker) = running_trackers.get_mut(&drv_path)
            {
                tracker.record_sample(&sample);
                let elapsed = tracker.started_at.elapsed().as_secs_f64();
                let ram_commit = sample_ram_commit_bytes(&sample.stats, snapshot);
                let _ = dag.update_active_build(&drv_path, |a| {
                    a.live_commit_bytes = sample.stats.live_commit_bytes();
                    a.ram_commit_bytes = ram_commit;
                    a.elapsed_sec = elapsed;
                });
            }
        }
    }

    /// Processes a live worker event, sampling cgroup CPU immediately at `buildPhase` entry/exit
    /// boundaries so `build_phase_cpu_sec` does not lose up to 200ms of phase-tail CPU.
    async fn handle_worker_event_live(
        &mut self,
        ev: WorkerEvent,
        snapshot: &SystemSnapshot,
        dag: &mut BuildDag,
        running_trackers: &mut BTreeMap<DrvPath, RunningBuildTracker>,
    ) {
        if let WorkerEvent::PhaseChanged {
            ref drv_path,
            ref phase,
            ..
        } = ev
            && let Some(tracker) = running_trackers.get(drv_path)
            && (is_build_phase(tracker.current_phase.as_deref())
                || is_build_phase(Some(phase.as_str())))
        {
            let target = CgroupTarget {
                drv_path: tracker.drv_path.clone(),
                drv_hash: tracker.drv_hash.clone(),
                solo_mode: running_trackers.len() == 1,
            };
            if let Ok(Some(sample)) = self.probe.sample_cgroup(&target).await
                && let Some(t) = running_trackers.get_mut(drv_path)
            {
                t.record_sample(&sample);
                let elapsed = t.started_at.elapsed().as_secs_f64();
                let ram_commit = sample_ram_commit_bytes(&sample.stats, snapshot);
                let _ = dag.update_active_build(drv_path, |a| {
                    a.live_commit_bytes = sample.stats.live_commit_bytes();
                    a.ram_commit_bytes = ram_commit;
                    a.elapsed_sec = elapsed;
                });
            }
        }

        self.handle_worker_event_buffered(ev, snapshot, dag, running_trackers);
    }

    fn handle_worker_event_buffered(
        &mut self,
        ev: WorkerEvent,
        snapshot: &SystemSnapshot,
        dag: &mut BuildDag,
        running_trackers: &mut BTreeMap<DrvPath, RunningBuildTracker>,
    ) {
        match ev {
            WorkerEvent::PhaseChanged {
                drv_path, phase, ..
            } => {
                if let Some(tracker) = running_trackers.get_mut(&drv_path) {
                    tracker.current_phase = Some(phase.clone());
                    let pkg_key = tracker.pkg_key.clone();
                    let _ = dag.update_active_build(&drv_path, |a| {
                        a.current_phase = Some(phase.clone());
                    });
                    self.ui.on_event(&UiEvent::BuildPhase {
                        drv_path,
                        pkg_key,
                        phase,
                    });
                }
            }
            WorkerEvent::Telemetry { drv_path, stats } => {
                let source = if self.probe.cgroup_attribution_available() {
                    AttributionSource::CgroupV2
                } else if running_trackers.len() == 1 {
                    AttributionSource::ProcSolo
                } else {
                    AttributionSource::LogOnly
                };
                if let Some(tracker) = running_trackers.get_mut(&drv_path) {
                    tracker.record_sample(&CgroupSample {
                        stats: stats.clone(),
                        source,
                    });
                    let elapsed = tracker.started_at.elapsed().as_secs_f64();
                    let ram_commit = sample_ram_commit_bytes(&stats, snapshot);
                    let _ = dag.update_active_build(&drv_path, |a| {
                        a.live_commit_bytes = stats.live_commit_bytes();
                        a.ram_commit_bytes = ram_commit;
                        a.elapsed_sec = elapsed;
                    });
                }
            }
            WorkerEvent::Started { .. } => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_dispatch(
        &mut self,
        dag: &mut BuildDag,
        profiles: &BTreeMap<PkgKey, PkgProfile>,
        caps: &HostCapabilities,
        snapshot: &SystemSnapshot,
        admission: &mut AdmissionController,
        drain: &mut DrainController,
        running_trackers: &mut BTreeMap<DrvPath, RunningBuildTracker>,
        task_drvs: &mut BTreeMap<tokio::task::Id, DrvPath>,
        join_set: &mut JoinSet<(DrvPath, Result<BuildOutcome>)>,
        worker_tx: &mpsc::Sender<WorkerEvent>,
        run_cancel: &BuildCancel,
        now_sec: f64,
        now_unix: i64,
        last_exhaustion_warn_sec: &mut Option<f64>,
    ) -> Result<()> {
        let host_threads = caps.host_threads.max(1);
        let host_mem_total = if snapshot.mem.mem_total_bytes > 0 {
            snapshot.mem.mem_total_bytes
        } else {
            caps.mem_total_bytes
        };

        loop {
            let active_vec: Vec<ActiveBuild> = dag.active_builds().into_iter().cloned().collect();
            let active_compute = active_vec
                .iter()
                .filter(|j| j.mode != ScheduleMode::Fetch)
                .count();
            let active_fetch = active_vec.len().saturating_sub(active_compute);
            let ready_drvs: Vec<DrvPath> = dag
                .ready_candidates_fetch_first()
                .into_iter()
                .map(|n| n.drv_path.clone())
                .collect();
            if ready_drvs.is_empty() {
                break;
            }

            let ready_exclusive = dag
                .ready_exclusive_candidates()
                .into_iter()
                .next()
                .map(|n| n.drv_path.clone());

            if let Some(excl_drv) = ready_exclusive {
                if !matches!(drain.target(), DrainTarget::Exclusive(_))
                    && drain.request_exclusive(excl_drv)
                {
                    self.ui.on_event(&UiEvent::DrainStateChanged {
                        target: drain.target().clone(),
                    });
                }
            } else {
                if matches!(drain.target(), DrainTarget::Exclusive(_)) && drain.clear() {
                    self.ui.on_event(&UiEvent::DrainStateChanged {
                        target: drain.target().clone(),
                    });
                }

                let headroom = admission.compute_headroom(snapshot, &active_vec);
                let core_budget = admission.core_budget(host_threads);
                let top_compute = dag.ready_compute_candidates().into_iter().next().map(|n| {
                    let prof = profiles.get(&n.pkg_key);
                    let floor =
                        node_floor_cores(n, prof, core_budget, host_threads, host_mem_total);
                    let p_top = node_admit_mem_bytes(n, prof, floor);
                    (n.drv_path.clone(), p_top, n.force_solo())
                });
                let top_ref = top_compute.as_ref().map(|(d, p, solo)| (d, *p, *solo));
                if drain.update_reservation(
                    top_ref,
                    headroom.effective_ram_bytes,
                    headroom.admit_budget_bytes,
                    active_vec.len(),
                    now_sec,
                ) {
                    self.ui.on_event(&UiEvent::DrainStateChanged {
                        target: drain.target().clone(),
                    });
                }
            }

            let headroom = admission.compute_headroom(snapshot, &active_vec);
            let core_budget = admission.core_budget(host_threads);
            let ready_compute_count = dag
                .ready_compute_candidates()
                .into_iter()
                .filter(|n| drain.allows_launch(&n.drv_path, n.mode).is_ok())
                .count();

            // Count only launch-permitted ready jobs toward solo-progress RAM-fit checks so
            // drain-blocked siblings or cap-blocked fetches cannot livelock an exclusive or giant build.
            let mut fits_ram_flags = Vec::with_capacity(ready_drvs.len());
            let mut ram_fitting_count = 0usize;
            if active_compute == 0 {
                let fetch_cap = usize::from(admission.fetch_cap());
                for drv in &ready_drvs {
                    let node = dag.node(drv).expect("ready drv exists");
                    let permitted = drain.allows_launch(drv, node.mode).is_ok()
                        && (node.mode != ScheduleMode::Fetch || active_fetch < fetch_cap);
                    let fits = if permitted {
                        let prof = profiles.get(&node.pkg_key);
                        let floor =
                            node_floor_cores(node, prof, core_budget, host_threads, host_mem_total);
                        let pred = node_admit_mem_bytes(node, prof, floor);
                        pred <= headroom.effective_ram_bytes
                    } else {
                        false
                    };
                    if fits {
                        ram_fitting_count += 1;
                    }
                    fits_ram_flags.push(fits);
                }
            } else {
                fits_ram_flags.resize(ready_drvs.len(), false);
            }

            let parallel_peers: Vec<SizerCandidate<'_>> = dag
                .ready_parallel_queue()
                .into_iter()
                .filter(|n| drain.allows_launch(&n.drv_path, n.mode).is_ok())
                .map(|n| node_sizer_candidate(n, profiles.get(&n.pkg_key)))
                .collect();

            let mut launched_any = false;
            for (idx, drv) in ready_drvs.iter().enumerate() {
                let node = dag.node(drv).expect("ready drv exists");
                let profile = profiles.get(&node.pkg_key);
                let has_other_ram_fitting_ready =
                    active_compute == 0 && ram_fitting_count > usize::from(fits_ram_flags[idx]);
                let lookahead_peers: &[SizerCandidate<'_>] = if matches!(
                    node.mode,
                    ScheduleMode::Parallel | ScheduleMode::Flaky | ScheduleMode::Serial
                ) && !node.force_solo()
                {
                    &parallel_peers
                } else {
                    &[]
                };

                let cand = AdmissionCandidate {
                    drv_path: &node.drv_path,
                    mode: node.mode,
                    cold_prior: node.cold_prior,
                    quiet_host: node.quiet_host,
                    profile,
                    rule_min_cores: Some(node.min_cores),
                    rule_max_cores: Some(node.max_cores),
                    force_solo: node.force_solo(),
                    retry_cores_cap: node.retry_constraint.as_ref().map(|c| c.cores),
                    retry_mem_multiplier: node.retry_mem_multiplier(),
                    cp_sec: node.cp_score(),
                    ready_compute_count,
                    lookahead_peers,
                    has_other_ram_fitting_ready,
                };

                match admission.evaluate(&cand, snapshot, &active_vec, drain, now_sec) {
                    AdmissionDecision::Admit {
                        cores,
                        estimated_commit_bytes,
                        effective_core_footprint,
                        uses_arc_reclaim,
                        ..
                    } => {
                        let attempt = node.next_attempt();
                        let mode = node.mode;
                        let mode_source = node.mode_source;
                        let accelerator = node.accelerator;
                        let quiet_host = node.quiet_host;
                        let force_solo = node.force_solo();
                        let is_mem_heavy = caps.is_mem_heavy(estimated_commit_bytes, profile);
                        let pkg_key = node.pkg_key.clone();
                        let outputs = node.required_outputs.clone();
                        let is_solo = force_solo || active_vec.is_empty();
                        let out_link = self.config.gcroot_dir.as_deref().map(allocate_link_path);

                        if drain.on_launched(drv) {
                            self.ui.on_event(&UiEvent::DrainStateChanged {
                                target: drain.target().clone(),
                            });
                        }
                        admission.record_launch(now_sec, uses_arc_reclaim);

                        let new_concurrency =
                            (active_vec.len() + 1).min(usize::from(u16::MAX)) as u16;
                        for running_drv in running_trackers.keys() {
                            let _ = dag.update_active_build(running_drv, |a| {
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
                            assigned_cores: cores,
                            effective_core_footprint,
                            predicted_peak_bytes: estimated_commit_bytes,
                            live_commit_bytes: 0,
                            ram_commit_bytes: 0,
                            started_unix: now_unix,
                            elapsed_sec: 0.0,
                            current_phase: None,
                            attempt,
                            concurrent_jobs_start: new_concurrency,
                            concurrent_jobs_max: new_concurrency,
                            pressure_band_at_start: admission.band(),
                            mem_avail_at_start: snapshot.mem.mem_available_bytes,
                            preempting: false,
                        };
                        dag.mark_started(drv, active)
                            .context("failed to transition DAG node to Running")?;

                        self.ui.on_event(&UiEvent::BuildStarted {
                            drv_path: drv.clone(),
                            pkg_key: pkg_key.clone(),
                            mode,
                            mode_source,
                            accelerator,
                            quiet_host,
                            is_mem_heavy,
                            cores,
                            attempt,
                        });

                        let child_cancel = run_cancel.child_token();
                        let task_cancel = child_cancel.clone();
                        running_trackers.insert(
                            drv.clone(),
                            RunningBuildTracker::new(
                                drv.clone(),
                                pkg_key,
                                child_cancel,
                                out_link.clone(),
                                TokioInstant::now(),
                                now_unix,
                                snapshot.nix_build_slice_oom_kills,
                            ),
                        );

                        let req = BuildRequest {
                            drv_path: drv.clone(),
                            outputs,
                            cores,
                            mode,
                            attempt,
                            is_solo,
                            out_link,
                            extra_args: self.config.extra_args.clone(),
                        };
                        let backend = Arc::clone(&self.backend);
                        let tx = worker_tx.clone();
                        let drv_clone = drv.clone();
                        let handle = join_set.spawn(async move {
                            let res = backend.run_build(req, tx, task_cancel).await;
                            (drv_clone, res)
                        });
                        task_drvs.insert(handle.id(), drv.clone());

                        launched_any = true;
                        break;
                    }
                    AdmissionDecision::Defer(
                        DeferReason::MaxJobsReached | DeferReason::UidPoolExhausted,
                    ) => {
                        break;
                    }
                    AdmissionDecision::Defer(DeferReason::MemoryExhaustedHalt) => {
                        let should_warn =
                            last_exhaustion_warn_sec.is_none_or(|t| now_sec - t >= 30.0);
                        if should_warn {
                            *last_exhaustion_warn_sec = Some(now_sec);
                            self.ui.on_event(&UiEvent::Warning {
                                message: "memory/swap near exhaustion; pausing dispatches until host headroom recovers".to_owned(),
                            });
                        }
                        break;
                    }
                    AdmissionDecision::Defer(_) => {}
                }
            }

            if !launched_any {
                break;
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_build_completion(
        &mut self,
        run_id: i64,
        top_drv: &DrvPath,
        tracker: RunningBuildTracker,
        mut outcome: BuildOutcome,
        dag: &mut BuildDag,
        metas: &BTreeMap<DrvPath, DrvMeta>,
        profiles: &mut BTreeMap<PkgKey, PkgProfile>,
        caps: &HostCapabilities,
        snapshot: &SystemSnapshot,
        admission: &mut AdmissionController,
        drain: &mut DrainController,
        run_shutting_down: bool,
        now_sec: f64,
        now_unix: i64,
        noticed_profiles: &mut BTreeSet<PkgKey>,
        profile_notices: &mut Vec<(PkgKey, ScheduleMode, ScheduleMode, f64)>,
        intermediate_gcroots: &mut Vec<GcRootGuard>,
        top_gcroot: &mut Option<GcRootGuard>,
        top_realized_out_path: &mut Option<StorePath>,
    ) -> Result<bool> {
        let drv_path = tracker.drv_path.clone();
        let out_link_guard = tracker
            .out_link
            .clone()
            .map(GcRootGuard::from_existing_link);
        let host_threads = caps.host_threads.max(1);

        // Always clear `preempt_in_flight` even if the victim raced ahead and succeeded or failed.
        if tracker.preempted {
            admission.on_preemption_complete(&drv_path, now_sec);
            if !outcome.succeeded && outcome.cancelled {
                let active = dag
                    .mark_preempted(&drv_path)
                    .context("failed to mark preempted build Ready")?;
                self.merge_telemetry(&tracker, &active, &mut outcome);
                let node = dag.node(&drv_path).expect("preempted node exists");
                let sample = build_sample_record(
                    run_id, node, &active, &outcome, caps, true, false, None, false, now_unix,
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
            let node = dag.node(&drv_path).expect("completed node exists");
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
            let _ = dag.mark_preempted(&drv_path);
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

        if outcome.succeeded {
            let retry_count = active.attempt.saturating_sub(1);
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
                let node = dag.node(&drv_path).expect("succeeded node exists");
                build_sample_record(
                    run_id, node, &active, &outcome, caps, false, true, None, flaky_pass, now_unix,
                )
            };

            let _promoted = dag
                .mark_realized(
                    &drv_path,
                    BuildMetrics {
                        wall_sec: outcome.wall_sec,
                        peak_total_mem_bytes: peak_mem,
                        peak_swap_bytes: peak_swap,
                        assigned_cores: active.assigned_cores,
                        attempts: active.attempt,
                    },
                )
                .context("failed to mark DAG node Realized")?;

            if &drv_path == top_drv {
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
                    *top_realized_out_path = resolved;
                }
                if let Some(guard) = out_link_guard {
                    *top_gcroot = Some(guard);
                }
            } else if let Some(guard) = out_link_guard {
                intermediate_gcroots.push(guard);
            }

            self.store
                .upsert_drv_state(&DrvStateRecord {
                    drv_path: drv_path.clone(),
                    pkg_key: pkg_key.clone(),
                    status: DrvStateStatus::Realized,
                    attempts: u32::from(active.attempt),
                    last_failure_class: None,
                    last_tail_hash: None,
                    last_error_excerpt: None,
                    updated_at: now_unix,
                })
                .context("failed to persist realized drv_state")?;

            self.store
                .insert_build_sample(&sample)
                .context("failed to persist build sample")?;

            self.recompute_profile_and_notify(
                &pkg_key,
                active.mode,
                profiles,
                host_threads,
                now_unix,
                noticed_profiles,
                profile_notices,
            )?;

            self.ui.on_event(&UiEvent::BuildSucceeded {
                drv_path,
                pkg_key,
                wall_sec: outcome.wall_sec,
                peak_mem_bytes: peak_mem,
            });
            return Ok(false);
        }

        drop(out_link_guard);
        self.check_per_drv_oom(&tracker, &mut outcome).await;

        let is_fod = metas.get(&drv_path).is_some_and(detect_fod);
        let shared_cgroup_oom = if !self.probe.cgroup_attribution_available() {
            let latest_slice_oom_kills = match self.probe.sample_system().await {
                Ok(fresh) => fresh.nix_build_slice_oom_kills,
                Err(_) => snapshot.nix_build_slice_oom_kills,
            };
            latest_slice_oom_kills
                .zip(tracker.slice_oom_kills_at_start)
                .is_some_and(|(now_kills, start_kills)| now_kills > start_kills)
        } else {
            false
        };
        let mut failure_input = FailureInput::from_outcome(&outcome, is_fod);
        failure_input.shared_cgroup_oom_detected = shared_cgroup_oom;
        let report = classify_failure_report(&failure_input);

        if report.class == FailureClass::OomOrResource {
            outcome.oom_killed = true;
            if outcome.oom_attribution_source == OomAttributionSource::None {
                outcome.oom_attribution_source = report.oom_source;
            }
        }

        let parallel_make_race = outcome.detected_flags.parallel_make_race
            || detect_parallel_make_race(active_phase_tail(&outcome.log_tail));
        outcome.detected_flags.parallel_make_race = parallel_make_race;

        let decision = decide_retry(&RetryDecisionInput {
            failure_class: report.class,
            mode: active.mode,
            host_threads,
            failed_attempt: active.attempt,
            max_retries,
            prev_cores: active.assigned_cores,
            concurrent_jobs: active.concurrent_jobs_max,
            parallel_make_race,
            tail_hash: report.tail_hash.as_deref(),
            prev_tail_hash: prev_tail_hash.as_deref(),
        });

        let sample = {
            let node = dag.node(&drv_path).expect("failed node exists");
            build_sample_record(
                run_id,
                node,
                &active,
                &outcome,
                caps,
                false,
                false,
                Some(report.class),
                false,
                now_unix,
            )
        };
        self.store
            .insert_build_sample(&sample)
            .context("failed to persist failed build sample")?;

        self.recompute_profile_and_notify(
            &pkg_key,
            active.mode,
            profiles,
            host_threads,
            now_unix,
            noticed_profiles,
            profile_notices,
        )?;

        match decision {
            RetryDecision::AbortAll { .. } => {
                // DiskFull is transient environmental exhaustion, not a broken derivation; persist
                // `Interrupted` so re-running after freeing disk space resumes cleanly.
                self.finalize_terminal_failure(
                    &drv_path,
                    &pkg_key,
                    active.attempt,
                    report,
                    DrvStateStatus::Interrupted,
                    dag,
                    drain,
                    now_unix,
                )?;
                Ok(true)
            }
            RetryDecision::FailPermanent { .. } => {
                self.finalize_terminal_failure(
                    &drv_path,
                    &pkg_key,
                    active.attempt,
                    report,
                    DrvStateStatus::FailedPermanent,
                    dag,
                    drain,
                    now_unix,
                )?;
                Ok(false)
            }
            RetryDecision::Retry {
                next_cores,
                force_solo,
                mem_multiplier,
                ..
            } => {
                self.ui.on_event(&UiEvent::BuildFailed {
                    drv_path: drv_path.clone(),
                    pkg_key,
                    report: report.clone(),
                    will_retry: true,
                    next_cores: Some(next_cores),
                });
                dag.mark_retry_wait(
                    &drv_path,
                    next_cores,
                    force_solo,
                    mem_multiplier,
                    report.class,
                    report.tail_hash,
                )
                .context("failed to transition node to RetryWait")?;
                dag.promote_retry_ready(&drv_path)
                    .context("failed to promote RetryWait node to Ready")?;
                Ok(false)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_terminal_failure(
        &mut self,
        drv_path: &DrvPath,
        pkg_key: &PkgKey,
        attempts: u8,
        report: FailureReport,
        persisted_status: DrvStateStatus,
        dag: &mut BuildDag,
        drain: &mut DrainController,
        now_unix: i64,
    ) -> Result<()> {
        self.ui.on_event(&UiEvent::BuildFailed {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            report: report.clone(),
            will_retry: false,
            next_cores: None,
        });
        let pruned = dag
            .mark_failed_permanent(drv_path, report.clone())
            .context("failed to mark node FailedPermanent")?;
        if drain.on_removed(drv_path) {
            self.ui.on_event(&UiEvent::DrainStateChanged {
                target: drain.target().clone(),
            });
        }
        for p in &pruned {
            if drain.on_removed(p) {
                self.ui.on_event(&UiEvent::DrainStateChanged {
                    target: drain.target().clone(),
                });
            }
        }
        self.store
            .upsert_drv_state(&DrvStateRecord {
                drv_path: drv_path.clone(),
                pkg_key: pkg_key.clone(),
                status: persisted_status,
                attempts: u32::from(attempts),
                last_failure_class: Some(report.class),
                last_tail_hash: report.tail_hash.clone(),
                last_error_excerpt: (!report.excerpt.is_empty()).then_some(report.excerpt),
                updated_at: now_unix,
            })
            .context("failed to persist terminal drv_state")?;
        if !pruned.is_empty() {
            self.ui.on_event(&UiEvent::NodesPruned {
                failed_drv: drv_path.clone(),
                count: pruned.len(),
            });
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
            && outcome.wall_sec < SHORT_BUILD_WALL_ONLY_SEC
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

    #[allow(clippy::too_many_arguments)]
    fn recompute_profile_and_notify(
        &mut self,
        pkg_key: &PkgKey,
        current_mode: ScheduleMode,
        profiles: &mut BTreeMap<PkgKey, PkgProfile>,
        host_threads: u16,
        now_unix: i64,
        noticed_profiles: &mut BTreeSet<PkgKey>,
        profile_notices: &mut Vec<(PkgKey, ScheduleMode, ScheduleMode, f64)>,
    ) -> Result<()> {
        if pkg_key.as_str().starts_with("fod:") {
            return Ok(());
        }
        let samples = self
            .store
            .list_non_preempted_samples_for_pkg(pkg_key, ROLLING_WINDOW)
            .context("failed to read package build samples")?;
        if samples.is_empty() {
            return Ok(());
        }

        let prev = profiles.get(pkg_key);
        let updated = aggregate_profile(pkg_key, &samples, prev, host_threads, now_unix);
        self.store
            .upsert_pkg_profile(&updated)
            .context("failed to persist updated pkg_profile")?;

        if let Some(observed) = updated.observed_mode
            && observed != current_mode
            && is_empirical_applicable(&updated, observed)
            && noticed_profiles.insert(pkg_key.clone())
        {
            profile_notices.push((pkg_key.clone(), current_mode, observed, updated.confidence));
            self.ui.on_event(&UiEvent::ProfileNotice {
                pkg_key: pkg_key.clone(),
                current_mode,
                observed_mode: observed,
                confidence: updated.confidence,
            });
        }

        profiles.insert(pkg_key.clone(), updated);
        Ok(())
    }
}

fn is_build_phase(phase: Option<&str>) -> bool {
    matches!(phase, Some("buildPhase" | "build"))
}

fn node_sizer_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
) -> SizerCandidate<'a> {
    SizerCandidate {
        drv_path: &node.drv_path,
        mode: node.mode,
        cold_prior: node.cold_prior,
        profile,
        rule_min_cores: Some(node.min_cores),
        rule_max_cores: Some(node.max_cores),
        retry_cores_cap: node.retry_constraint.as_ref().map(|c| c.cores),
        retry_mem_multiplier: node.retry_mem_multiplier(),
        cp_sec: node.cp_score(),
    }
}

fn node_floor_cores(
    node: &DagNode,
    profile: Option<&PkgProfile>,
    core_budget: u16,
    host_threads: u16,
    host_mem_total: u64,
) -> u16 {
    let cand = node_sizer_candidate(node, profile);
    resolve_core_bounds(&cand, core_budget, host_threads, host_mem_total).0
}

fn node_admit_mem_bytes(node: &DagNode, profile: Option<&PkgProfile>, cores: u16) -> u64 {
    let base = predict_admit_mem_bytes(profile, node.cold_prior, cores);
    let mult = node.retry_mem_multiplier();
    if mult.is_finite() && mult > 1.0 {
        ((base as f64) * mult).round() as u64
    } else {
        base
    }
}

fn refresh_active_elapsed(
    dag: &mut BuildDag,
    running_trackers: &BTreeMap<DrvPath, RunningBuildTracker>,
) {
    for (drv, tracker) in running_trackers {
        let elapsed = tracker.started_at.elapsed().as_secs_f64();
        let _ = dag.update_active_build(drv, |a| a.elapsed_sec = elapsed);
    }
}

fn build_ui_snapshot(
    dag: &BuildDag,
    caps: &HostCapabilities,
    snapshot: &SystemSnapshot,
    admission: &AdmissionController,
    drain: &DrainController,
    elapsed_sec: f64,
) -> UiSnapshot {
    let stats = dag.stats();
    let active_vec: Vec<ActiveBuild> = dag.active_builds().into_iter().cloned().collect();
    let headroom = admission.compute_headroom(snapshot, &active_vec);
    let cores_used = active_vec
        .iter()
        .map(|a| u32::from(a.effective_core_footprint))
        .sum::<u32>()
        .min(u32::from(u16::MAX)) as u16;
    let green_budget = admission.core_budget(caps.host_threads);
    let solo_budget = admission.solo_core_budget(caps.host_threads);
    let core_budget = if cores_used > green_budget {
        solo_budget.max(cores_used)
    } else {
        green_budget
    };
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
        pressure_band: admission.band(),
        drain_target: drain.target().clone(),
        effective_ram_bytes: headroom.effective_ram_bytes,
        admit_budget_bytes: headroom.admit_budget_bytes,
        mem_avail_bytes: snapshot.mem.mem_available_bytes,
        zfs_present: caps.zfs_present || snapshot.zfs_arc.is_some(),
        arc_reclaimable_bytes: headroom.arc_reclaimable_bytes,
        disk_swap_used_ratio: snapshot.mem.swap.disk_swap_used_ratio(),
        zram_used_ratio: snapshot.mem.swap.zram_used_ratio(),
        psi_mem_some10: snapshot.psi_memory.some_avg10,
        psi_mem_full10: snapshot.psi_memory.full_avg10,
        psi_io_full10: snapshot.psi_io.full_avg10,
        cores_used,
        core_budget,
        active_builds,
        elapsed_sec,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_sample_record(
    run_id: i64,
    node: &DagNode,
    active: &ActiveBuild,
    outcome: &BuildOutcome,
    caps: &HostCapabilities,
    preempted: bool,
    succeeded: bool,
    failure_class: Option<FailureClass>,
    flaky_pass: bool,
    finished_at: i64,
) -> BuildSample {
    let phase_durations_json =
        serde_json::to_string(&outcome.phase_durations).unwrap_or_else(|_| "{}".to_owned());
    let detected_flags_json =
        serde_json::to_string(&outcome.detected_flags).unwrap_or_else(|_| "{}".to_owned());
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
        preempted,
        exit_code: outcome.exit_code,
        succeeded,
        failure_class,
        failed_phase: (!succeeded).then(|| outcome.last_phase.clone()).flatten(),
        retry_count: active.attempt.saturating_sub(1),
        flaky_pass,
        pressure_band_at_start: active.pressure_band_at_start,
        mem_avail_at_start: Some(active.mem_avail_at_start),
        host_mem_total_bytes: (caps.mem_total_bytes > 0).then_some(caps.mem_total_bytes),
        host_threads: (caps.host_threads > 0).then_some(caps.host_threads),
        finished_at,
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

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn virtual_unix(start_unix: i64, elapsed_sec: f64) -> i64 {
    start_unix.saturating_add(elapsed_sec.max(0.0) as i64)
}
