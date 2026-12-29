use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::time::Instant as TokioInstant;

use pacer::config::policy::{BudgetsConfig, PolicyConfig, PolicyRule, QuietGateConfig, RuleMatch};
use pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use pacer::store::StoreError;
use pacer::store::db::Store;
use pacer::types::{
    Accelerator, ActivateAction, AttributionSource, BuildCancel, BuildOutcome, BuildRequest,
    CgroupSample, CgroupStats, CgroupSummary, CgroupTarget, CoreSpec, DaemonConfig, DetectedFlags,
    DrainTarget, DrvMeta, DrvPath, DrvStateStatus, DryRunPlan, GIB, HostCapabilities, MIB, MemInfo,
    ModeSource, NixBackend, NixPassthroughArgs, OomAttributionSource, PkgKey, PkgProfile,
    PressureBand, PsiMetric, RunOutcome, ScheduleMode, StorePath, SwapInfo, SwapKind, SystemProbe,
    SystemSnapshot, TelemetryCompleteness, TrustStatus, UiEvent, UiSink, UiSnapshot, WorkerEvent,
    ZfsArc,
};
use pacer::ui::format_ram_status;

type DurationFn = Arc<dyn Fn(u16) -> Duration + Send + Sync>;
type CpuTimeFn = Arc<dyn Fn(u16, f64) -> f64 + Send + Sync>;
type PeakCoresFn = Arc<dyn Fn(u16) -> f64 + Send + Sync>;

#[derive(Clone, Debug)]
struct LaunchRecord {
    drv_path: DrvPath,
    cores: u16,
    mode: ScheduleMode,
    attempt: u8,
    is_solo: bool,
    launched_at_sec: f64,
    active_at_launch: usize,
}

#[derive(Clone)]
struct SimAttemptBehavior {
    duration: Duration,
    /// Optional core-dependent wall duration (`cores -> Duration`) for realistic scaling tests.
    duration_fn: Option<DurationFn>,
    /// Optional core-dependent total CPU time (`(cores, wall_sec) -> total_cpu_sec`).
    cpu_time_fn: Option<CpuTimeFn>,
    /// Optional core-dependent `peak_active_cores` reported in `CgroupSummary`.
    peak_active_cores_fn: Option<PeakCoresFn>,
    exit_code: i32,
    succeeded: bool,
    last_phase: Option<String>,
    log_tail: Vec<String>,
    cgroup_stats: Option<CgroupStats>,
    /// When true, omits `BuildOutcome.cgroup_summary` so `SchedulerEngine` must accumulate
    /// metrics strictly from `SystemProbe::sample_cgroup` polling.
    omit_outcome_cgroup_summary: bool,
    /// When true, simulates `use-cgroups = false` (`AttributionSource::LogOnly`, no cgroup data).
    log_only: bool,
    /// When true, ignores `cancel` and completes cleanly to test the preemption-vs-completion race.
    ignore_cancel: bool,
    /// When true, panics inside the worker task to test scheduler panic recovery.
    panic_worker: bool,
    trigger_kernel_oom: bool,
    detected_flags: DetectedFlags,
    /// Optional scripted phase transitions `(at_offset_sec, phase_name, cpu_user_sec_at_phase)`.
    phase_steps: Vec<(Duration, String, f64)>,
}

impl fmt::Debug for SimAttemptBehavior {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimAttemptBehavior")
            .field("duration", &self.duration)
            .field("has_duration_fn", &self.duration_fn.is_some())
            .field("has_cpu_time_fn", &self.cpu_time_fn.is_some())
            .field(
                "has_peak_active_cores_fn",
                &self.peak_active_cores_fn.is_some(),
            )
            .field("exit_code", &self.exit_code)
            .field("succeeded", &self.succeeded)
            .field("log_only", &self.log_only)
            .finish()
    }
}

impl SimAttemptBehavior {
    fn ok(duration_sec: u64) -> Self {
        Self {
            duration: Duration::from_secs(duration_sec),
            duration_fn: None,
            cpu_time_fn: None,
            peak_active_cores_fn: None,
            exit_code: 0,
            succeeded: true,
            last_phase: Some("buildPhase".to_owned()),
            log_tail: Vec::new(),
            cgroup_stats: None,
            omit_outcome_cgroup_summary: false,
            log_only: false,
            ignore_cancel: false,
            panic_worker: false,
            trigger_kernel_oom: false,
            detected_flags: DetectedFlags::default(),
            phase_steps: Vec::new(),
        }
    }

    fn with_scaling(
        mut self,
        serial_sec: f64,
        parallel_work_sec: f64,
        max_useful: Option<u16>,
        anon_mib: u64,
    ) -> Self {
        let serial = serial_sec.max(0.05);
        let par = parallel_work_sec.max(0.0);
        self.duration_fn = Some(Arc::new(move |cores| {
            let eff_c = f64::from(match max_useful {
                Some(cap) => cores.max(1).min(cap.max(1)),
                None => cores.max(1),
            });
            let wall = serial + par / eff_c;
            Duration::from_secs_f64(wall.max(0.05))
        }));
        self.cpu_time_fn = Some(Arc::new(move |_cores, _wall| serial + par));
        self.peak_active_cores_fn = Some(Arc::new(move |cores| {
            if par <= 0.0 {
                1.0
            } else {
                let eff_c = match max_useful {
                    Some(cap) => cores.max(1).min(cap.max(1)),
                    None => cores.max(1),
                };
                f64::from(eff_c)
            }
        }));
        let anon = anon_mib * MIB;
        self.cgroup_stats = Some(CgroupStats {
            anon_bytes: anon,
            memory_current_bytes: anon,
            memory_peak_bytes: Some(anon),
            cpu_user_sec: serial + par,
            cpu_sys_sec: 0.0,
            pids_current: 8,
            pids_peak: Some(8),
            ..Default::default()
        });
        self
    }

    fn with_log_only(mut self) -> Self {
        self.log_only = true;
        self
    }

    fn with_mem(mut self, anon_gib: u64) -> Self {
        let anon = anon_gib * GIB;
        self.cgroup_stats = Some(CgroupStats {
            anon_bytes: anon,
            memory_current_bytes: anon,
            memory_peak_bytes: Some(anon),
            cpu_user_sec: 40.0,
            cpu_sys_sec: 2.0,
            pids_current: 16,
            pids_peak: Some(16),
            ..Default::default()
        });
        self
    }

    fn with_mem_mib(mut self, anon_mib: u64) -> Self {
        let anon = anon_mib * MIB;
        self.cgroup_stats = Some(CgroupStats {
            anon_bytes: anon,
            memory_current_bytes: anon,
            memory_peak_bytes: Some(anon),
            cpu_user_sec: 1.0,
            cpu_sys_sec: 0.2,
            pids_current: 4,
            pids_peak: Some(4),
            ..Default::default()
        });
        self
    }

    fn with_mem_and_swap(mut self, anon_gib: u64, swap_gib: u64) -> Self {
        let anon = anon_gib * GIB;
        let swap = swap_gib * GIB;
        self.cgroup_stats = Some(CgroupStats {
            anon_bytes: anon,
            swap_current_bytes: swap,
            memory_current_bytes: anon,
            memory_peak_bytes: Some(anon),
            swap_peak_bytes: Some(swap),
            cpu_user_sec: 10.0,
            cpu_sys_sec: 1.0,
            pids_current: 8,
            pids_peak: Some(8),
            ..Default::default()
        });
        self
    }
}

type SnapshotMutator = Box<dyn Fn(&mut SystemSnapshot) + Send + Sync>;

struct FakeSystemState {
    snapshot: SystemSnapshot,
    caps: HostCapabilities,
    cgroup_by_hash: BTreeMap<String, CgroupStats>,
    kernel_oom_hashes: BTreeSet<String>,
    timeline: Vec<(f64, SnapshotMutator)>,
    timeline_applied: usize,
    origin: TokioInstant,
}

struct FakeSystemProbe {
    state: Arc<Mutex<FakeSystemState>>,
}

impl FakeSystemProbe {
    fn new(snapshot: SystemSnapshot) -> Self {
        let caps = HostCapabilities {
            host_threads: snapshot.host_threads.max(1),
            online_threads: snapshot.host_threads.max(1),
            mem_total_bytes: snapshot.mem.mem_total_bytes,
            swap_kind: snapshot.mem.swap.kind(),
            zfs_present: snapshot.zfs_arc.is_some(),
            psi_mem_io_available: true,
            psi_cpu_available: snapshot.psi_cpu.is_some(),
            dedicated_build_slice: true,
            cgroup_attribution_available: true,
            daemon: DaemonConfig::default(),
            daemon_cpu_weight: None,
            user_slice_cpu_weight: None,
            daemon_nice: None,
            daemon_cpu_sched_policy: None,
            daemon_io_weight: None,
        };
        Self {
            state: Arc::new(Mutex::new(FakeSystemState {
                snapshot,
                caps,
                cgroup_by_hash: BTreeMap::new(),
                kernel_oom_hashes: BTreeSet::new(),
                timeline: Vec::new(),
                timeline_applied: 0,
                origin: TokioInstant::now(),
            })),
        }
    }

    fn set_cgroup_attribution(&self, available: bool) {
        self.state.lock().unwrap().caps.cgroup_attribution_available = available;
    }

    fn set_cgroup_stats(&self, drv: &DrvPath, stats: CgroupStats) {
        let mut st = self.state.lock().unwrap();
        if let Some(hash) = drv.hash_part() {
            st.cgroup_by_hash.insert(hash.to_owned(), stats);
        }
    }

    fn update_cgroup_cpu(&self, drv: &DrvPath, cpu_user_sec: f64) {
        let mut st = self.state.lock().unwrap();
        if let Some(hash) = drv.hash_part()
            && let Some(cg) = st.cgroup_by_hash.get_mut(hash)
        {
            cg.cpu_user_sec = cpu_user_sec;
        }
    }

    fn mark_kernel_oom(&self, drv: &DrvPath) {
        let mut st = self.state.lock().unwrap();
        if let Some(hash) = drv.hash_part() {
            st.kernel_oom_hashes.insert(hash.to_owned());
        }
    }

    fn schedule_snapshot_change(
        &self,
        at_sec: f64,
        mutate: impl Fn(&mut SystemSnapshot) + Send + Sync + 'static,
    ) {
        let mut st = self.state.lock().unwrap();
        st.timeline.push((at_sec, Box::new(mutate)));
        st.timeline.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
}

#[async_trait]
impl SystemProbe for FakeSystemProbe {
    async fn host_capabilities(&self) -> HostCapabilities {
        self.state.lock().unwrap().caps.clone()
    }

    async fn sample_system(&self) -> Result<SystemSnapshot> {
        let mut st = self.state.lock().unwrap();
        let elapsed = st.origin.elapsed().as_secs_f64();
        while st.timeline_applied < st.timeline.len()
            && st.timeline[st.timeline_applied].0 <= elapsed
        {
            let idx = st.timeline_applied;
            st.timeline_applied += 1;
            let mut snap = st.snapshot.clone();
            (st.timeline[idx].1)(&mut snap);
            st.snapshot = snap;
        }
        Ok(st.snapshot.clone())
    }

    async fn sample_cgroup(&self, target: &CgroupTarget) -> Result<Option<CgroupSample>> {
        let st = self.state.lock().unwrap();
        Ok(st
            .cgroup_by_hash
            .get(&target.drv_hash)
            .cloned()
            .map(|stats| CgroupSample {
                stats,
                source: AttributionSource::CgroupV2,
            }))
    }

    async fn check_kernel_oom(&self, drv_hash: &str, _since_unix: i64) -> Result<bool> {
        let st = self.state.lock().unwrap();
        Ok(st.kernel_oom_hashes.contains(drv_hash))
    }

    fn cgroup_attribution_available(&self) -> bool {
        self.state.lock().unwrap().caps.cgroup_attribution_available
    }
}

struct FakeNixState {
    behaviors: BTreeMap<DrvPath, Vec<SimAttemptBehavior>>,
    call_counts: BTreeMap<DrvPath, usize>,
    launches: Vec<LaunchRecord>,
    completions: Vec<(DrvPath, u8, f64)>,
    active_count: usize,
    max_active_seen: usize,
    daemon_config: DaemonConfig,
    origin: TokioInstant,
}

struct FakeNixBackend {
    state: Arc<Mutex<FakeNixState>>,
    probe: Arc<FakeSystemProbe>,
}

impl FakeNixBackend {
    fn new(probe: Arc<FakeSystemProbe>) -> Self {
        Self {
            state: Arc::new(Mutex::new(FakeNixState {
                behaviors: BTreeMap::new(),
                call_counts: BTreeMap::new(),
                launches: Vec::new(),
                completions: Vec::new(),
                active_count: 0,
                max_active_seen: 0,
                daemon_config: DaemonConfig {
                    use_cgroups: Some(true),
                    cgroups_experimental_enabled: Some(true),
                    auto_allocate_uids: false,
                    build_users_group: Some("nixbld".to_owned()),
                    static_build_users: Some(32),
                    cores: 0,
                    max_jobs: Some(1),
                    has_remote_builders: false,
                },
                origin: TokioInstant::now(),
            })),
            probe,
        }
    }

    fn set_daemon_config(&self, cfg: DaemonConfig) {
        self.state.lock().unwrap().daemon_config = cfg;
    }

    fn set_attempts(&self, drv: &DrvPath, attempts: Vec<SimAttemptBehavior>) {
        let mut st = self.state.lock().unwrap();
        st.behaviors.insert(drv.clone(), attempts);
    }

    fn launches(&self) -> Vec<LaunchRecord> {
        self.state.lock().unwrap().launches.clone()
    }

    fn completions(&self) -> Vec<(DrvPath, u8, f64)> {
        self.state.lock().unwrap().completions.clone()
    }

    fn max_active_seen(&self) -> usize {
        self.state.lock().unwrap().max_active_seen
    }
}

#[async_trait]
impl NixBackend for FakeNixBackend {
    async fn check_trusted_user(&self) -> Result<TrustStatus> {
        Ok(TrustStatus::Trusted)
    }

    async fn probe_daemon_config(&self, _cancel: BuildCancel) -> Result<DaemonConfig> {
        Ok(self.state.lock().unwrap().daemon_config.clone())
    }

    async fn eval_toplevel(
        &self,
        _flake_ref: &str,
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<DrvPath> {
        unreachable!("sim tests pass top_drv directly")
    }

    async fn dry_run_plan(
        &self,
        _top_drv: &DrvPath,
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<DryRunPlan> {
        unreachable!("sim tests pass DryRunPlan directly")
    }

    async fn prefetch_substitutes(
        &self,
        _paths: &[StorePath],
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<()> {
        Ok(())
    }

    async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
        unreachable!("sim tests pass metas directly")
    }

    async fn resolve_out_path(
        &self,
        top_drv: &DrvPath,
        _out_link: &Path,
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<StorePath> {
        Ok(StorePath::from(format!(
            "/nix/store/realized-{}",
            top_drv.drv_name()
        )))
    }

    async fn run_build(
        &self,
        req: BuildRequest,
        tx: mpsc::Sender<WorkerEvent>,
        cancel: BuildCancel,
    ) -> Result<BuildOutcome> {
        let (behavior, started) = {
            let mut st = self.state.lock().unwrap();
            let active_at_launch = st.active_count;
            st.active_count += 1;
            st.max_active_seen = st.max_active_seen.max(st.active_count);
            let launched_at_sec = st.origin.elapsed().as_secs_f64();
            st.launches.push(LaunchRecord {
                drv_path: req.drv_path.clone(),
                cores: req.cores,
                mode: req.mode,
                attempt: req.attempt,
                is_solo: req.is_solo,
                launched_at_sec,
                active_at_launch,
            });
            let count = st.call_counts.entry(req.drv_path.clone()).or_insert(0);
            let idx = *count;
            *count += 1;
            let list = st
                .behaviors
                .get(&req.drv_path)
                .cloned()
                .unwrap_or_else(|| vec![SimAttemptBehavior::ok(2)]);
            let beh = list
                .get(idx)
                .cloned()
                .or_else(|| list.last().cloned())
                .unwrap_or_else(|| SimAttemptBehavior::ok(2));
            (beh, TokioInstant::now())
        };

        if behavior.panic_worker {
            self.state.lock().unwrap().active_count -= 1;
            panic!("simulated worker panic for {}", req.drv_path);
        }

        let _ = tx
            .send(WorkerEvent::Started {
                drv_path: req.drv_path.clone(),
                activity_id: Some(1),
            })
            .await;

        if !behavior.log_only
            && let Some(cg) = &behavior.cgroup_stats
        {
            self.probe.set_cgroup_stats(&req.drv_path, cg.clone());
            if !behavior.omit_outcome_cgroup_summary {
                let _ = tx
                    .send(WorkerEvent::Telemetry {
                        drv_path: req.drv_path.clone(),
                        stats: cg.clone(),
                    })
                    .await;
            }
        }

        let run_duration = behavior
            .duration_fn
            .as_ref()
            .map_or(behavior.duration, |f| f(req.cores));

        let cancelled = if !behavior.phase_steps.is_empty() {
            let mut elapsed_total = Duration::ZERO;
            let mut was_cancelled = false;
            for (step_dur, phase, cpu_user) in &behavior.phase_steps {
                let _ = tx
                    .send(WorkerEvent::PhaseChanged {
                        drv_path: req.drv_path.clone(),
                        phase: phase.clone(),
                        elapsed_sec: elapsed_total.as_secs_f64(),
                    })
                    .await;
                let interrupted = if behavior.ignore_cancel {
                    tokio::time::sleep(*step_dur).await;
                    false
                } else {
                    tokio::select! {
                        _ = tokio::time::sleep(*step_dur) => false,
                        _ = cancel.graceful.cancelled() => true,
                        _ = cancel.force.cancelled() => true,
                    }
                };
                if interrupted {
                    was_cancelled = true;
                    break;
                }
                elapsed_total += *step_dur;
                self.probe.update_cgroup_cpu(&req.drv_path, *cpu_user);
            }
            was_cancelled
        } else {
            if let Some(phase) = &behavior.last_phase {
                let _ = tx
                    .send(WorkerEvent::PhaseChanged {
                        drv_path: req.drv_path.clone(),
                        phase: phase.clone(),
                        elapsed_sec: 0.0,
                    })
                    .await;
            }
            if behavior.ignore_cancel {
                tokio::time::sleep(run_duration).await;
                false
            } else {
                tokio::select! {
                    _ = tokio::time::sleep(run_duration) => false,
                    _ = cancel.graceful.cancelled() => true,
                    _ = cancel.force.cancelled() => true,
                }
            }
        };

        {
            let mut st = self.state.lock().unwrap();
            st.active_count = st.active_count.saturating_sub(1);
            let finished_at = st.origin.elapsed().as_secs_f64();
            st.completions
                .push((req.drv_path.clone(), req.attempt, finished_at));
        }

        let wall_sec = started.elapsed().as_secs_f64();

        if cancelled {
            return Ok(BuildOutcome {
                drv_path: req.drv_path,
                exit_code: 143,
                succeeded: false,
                preempted: false,
                cancelled: true,
                wall_sec,
                phase_durations: BTreeMap::new(),
                phase_timeline: Vec::new(),
                last_phase: behavior.last_phase,
                detected_flags: behavior.detected_flags,
                log_tail: Vec::new(),
                realized_outputs: BTreeMap::new(),
                cgroup_summary: None,
                attribution_source: if behavior.log_only {
                    AttributionSource::LogOnly
                } else {
                    AttributionSource::CgroupV2
                },
                telemetry_completeness: if behavior.log_only {
                    TelemetryCompleteness::LogOnly
                } else {
                    TelemetryCompleteness::Full
                },
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
            });
        }

        if behavior.trigger_kernel_oom {
            self.probe.mark_kernel_oom(&req.drv_path);
        }

        let mut phase_durations = BTreeMap::new();
        if !behavior.phase_steps.is_empty() {
            for (dur, phase, _) in &behavior.phase_steps {
                *phase_durations.entry(phase.clone()).or_insert(0.0) += dur.as_secs_f64();
            }
        } else if let Some(phase) = &behavior.last_phase {
            phase_durations.insert(phase.clone(), wall_sec);
        }

        let is_log_only = behavior.log_only || behavior.omit_outcome_cgroup_summary;
        let cgroup_summary = if is_log_only {
            None
        } else {
            let dyn_cpu = behavior
                .cpu_time_fn
                .as_ref()
                .map(|f| f(req.cores, wall_sec));
            let dyn_peak = behavior.peak_active_cores_fn.as_ref().map(|f| f(req.cores));
            behavior.cgroup_stats.as_ref().map(|cg| {
                let cpu_user = dyn_cpu.unwrap_or(cg.cpu_user_sec);
                let cpu_sys = if dyn_cpu.is_some() {
                    0.0
                } else {
                    cg.cpu_sys_sec
                };
                CgroupSummary {
                    cpu_user_sec: Some(cpu_user),
                    cpu_sys_sec: Some(cpu_sys),
                    build_phase_cpu_sec: Some(cpu_user + cpu_sys),
                    peak_anon_commit_bytes: Some(cg.anon_commit_bytes()),
                    peak_total_mem_bytes: Some(cg.live_commit_bytes()),
                    cgroup_memory_peak_bytes: cg.memory_peak_bytes,
                    peak_swap_bytes: cg.swap_peak_bytes,
                    peak_pids: cg.pids_peak,
                    io_read_bytes: Some(cg.io_read_bytes),
                    io_write_bytes: Some(cg.io_write_bytes),
                    oom_kill_count: cg.oom_kill_count,
                    peak_active_cores: dyn_peak,
                }
            })
        };

        let mut realized_outputs = BTreeMap::new();
        if behavior.succeeded {
            realized_outputs.insert(
                "out".to_owned(),
                StorePath::from(format!("/nix/store/realized-{}", req.drv_path.drv_name())),
            );
        }

        Ok(BuildOutcome {
            drv_path: req.drv_path,
            exit_code: behavior.exit_code,
            succeeded: behavior.succeeded,
            preempted: false,
            cancelled: false,
            wall_sec,
            phase_durations,
            phase_timeline: Vec::new(),
            last_phase: behavior.last_phase,
            detected_flags: behavior.detected_flags,
            log_tail: behavior.log_tail,
            realized_outputs,
            cgroup_summary,
            attribution_source: if is_log_only {
                AttributionSource::LogOnly
            } else {
                AttributionSource::CgroupV2
            },
            telemetry_completeness: if is_log_only {
                TelemetryCompleteness::LogOnly
            } else {
                TelemetryCompleteness::Full
            },
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
        })
    }
}

#[derive(Default)]
struct RecordingUi {
    events: Arc<Mutex<Vec<UiEvent>>>,
    snapshots: Arc<Mutex<Vec<UiSnapshot>>>,
}

type RecordingUiHandles = (
    RecordingUi,
    Arc<Mutex<Vec<UiEvent>>>,
    Arc<Mutex<Vec<UiSnapshot>>>,
);

impl RecordingUi {
    fn new() -> (Self, Arc<Mutex<Vec<UiEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let snapshots = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                events: Arc::clone(&events),
                snapshots,
            },
            events,
        )
    }

    fn with_snapshots() -> RecordingUiHandles {
        let events = Arc::new(Mutex::new(Vec::new()));
        let snapshots = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                events: Arc::clone(&events),
                snapshots: Arc::clone(&snapshots),
            },
            events,
            snapshots,
        )
    }
}

impl UiSink for RecordingUi {
    fn on_event(&mut self, event: &UiEvent) {
        self.events.lock().unwrap().push(event.clone());
    }

    fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
        self.snapshots.lock().unwrap().push(snapshot.clone());
    }

    fn finish(&mut self) {}
}

fn make_drv(hash_char: char, name: &str) -> DrvPath {
    let hash: String = std::iter::repeat_n(hash_char, 32).collect();
    DrvPath::from(format!("/nix/store/{hash}-{name}-1.0.drv"))
}

fn make_drv_idx(idx: usize, name: &str) -> DrvPath {
    DrvPath::from(format!("/nix/store/{idx:032x}-{name}-1.0.drv"))
}

fn make_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut input_drvs = BTreeMap::new();
    for dep in deps {
        input_drvs.insert((*dep).clone(), vec!["out".to_owned()]);
    }
    let mut outputs = BTreeMap::new();
    outputs.insert(
        "out".to_owned(),
        StorePath::from(format!("/nix/store/out-{pname}")),
    );
    DrvMeta {
        drv_path: drv.clone(),
        name: format!("{pname}-1.0"),
        pname: pname.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: String::new(),
        builder_args: Vec::new(),
        outputs,
        input_drvs,
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: Accelerator::None,
        has_pgo_markers: false,
    }
}

fn healthy_snapshot(avail_gib: u64) -> SystemSnapshot {
    SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 128 * GIB,
            mem_available_bytes: avail_gib * GIB,
            swap: SwapInfo {
                disk_total_bytes: 128 * GIB,
                disk_used_bytes: 0,
                zswap_enabled: true,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: None,
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.05),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 1.5,
        host_threads: 32,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    }
}

fn temp_store() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(&dir.path().join("state.db")).unwrap();
    (dir, store)
}

fn seed_calibrated_profile(
    store: &Store,
    pkg_key: &str,
    wall_sec: f64,
    base_gib: u64,
    per_core_gib: u64,
    peak_gib: u64,
) {
    store
        .upsert_pkg_profile(&PkgProfile {
            pkg_key: PkgKey::from(pkg_key),
            sample_count: 5,
            serial_sec: 0.06 * wall_sec,
            parallel_work_sec: 0.94 * wall_sec * 16.0,
            peak_active_cores: Some(16.0),
            max_useful_cores: None,
            peak_commit_bytes: Some(peak_gib * GIB),
            p95_peak_swap_bytes: None,
            base_mem_bytes: Some(base_gib * GIB),
            mem_per_core_bytes: Some(per_core_gib * GIB),
            single_point_ref_cores: None,
            is_calibrated: true,
            max_tested_cores: Some(16),
            oversubscription_max: Some(1.1),
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: 5,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.86,
            builds_since_mode_change: 5,
            last_mode_change_at: None,
            updated_at: 1_750_000_000,
        })
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn sim_1_heavy_mem_and_normal_cp_lpt_packing_with_dynamic_core_right_sizing() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(26)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let chromium = make_drv('1', "chromium");
    let llvm = make_drv('2', "llvm");
    let app = make_drv('3', "app");

    let mut metas = BTreeMap::new();
    metas.insert(chromium.clone(), make_meta(&chromium, "chromium", &[]));
    metas.insert(llvm.clone(), make_meta(&llvm, "llvm", &[]));
    metas.insert(app.clone(), make_meta(&app, "app", &[&chromium, &llvm]));

    backend.set_attempts(&chromium, vec![SimAttemptBehavior::ok(5).with_mem(10)]);
    backend.set_attempts(&llvm, vec![SimAttemptBehavior::ok(3).with_mem(2)]);
    backend.set_attempts(&app, vec![SimAttemptBehavior::ok(2).with_mem(1)]);

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(28)),
            solo_cores: None,
            yellow_core_budget: Some(CoreSpec::Absolute(16)),
            max_concurrent_jobs: Some(8),
        },
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("chromium".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(2)),
            max_cores: Some(CoreSpec::Absolute(16)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    // Seed calibrated memory slope (4 GiB + 2 GiB/c) & longer wall time so chromium leads CP-LPT
    // and right-sizes below 16c under 26 GiB available RAM (~19.6 GiB E_ram).
    seed_calibrated_profile(&store, "chromium", 600.0, 4, 2, 32);

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![chromium.clone(), llvm.clone(), app.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&app, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert!(res.top_drv_realized);
    assert_eq!(res.stats.realized, 3);

    let launches = backend.launches();
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[0].drv_path, chromium);
    assert!(
        launches[0].cores < 16 && launches[0].cores >= 2,
        "expected dynamic core right-sizing below 16 cores, got {}",
        launches[0].cores
    );
    assert_eq!(launches[2].drv_path, app);
}

#[tokio::test(start_paused = true)]
async fn sim_2_exclusive_pgo_drain_barrier_high_loadavg_and_max_wait_expiry() {
    let mut init_snap = healthy_snapshot(96);
    init_snap.loadavg_1m = 7.5;
    let probe = Arc::new(FakeSystemProbe::new(init_snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let dep = make_drv('a', "dep-lib");
    let sibling = make_drv('b', "sibling-lib");
    let firefox = make_drv('c', "firefox-unwrapped");
    let top = make_drv('d', "toplevel");

    let mut metas = BTreeMap::new();
    metas.insert(dep.clone(), make_meta(&dep, "dep-lib", &[]));
    metas.insert(sibling.clone(), make_meta(&sibling, "sibling-lib", &[]));
    let mut ff_meta = make_meta(&firefox, "firefox-unwrapped", &[&dep]);
    ff_meta
        .env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(firefox.clone(), ff_meta);
    metas.insert(
        top.clone(),
        make_meta(&top, "toplevel", &[&firefox, &sibling]),
    );

    backend.set_attempts(&dep, vec![SimAttemptBehavior::ok(2)]);
    backend.set_attempts(&sibling, vec![SimAttemptBehavior::ok(8)]);
    backend.set_attempts(&firefox, vec![SimAttemptBehavior::ok(4)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let policy = PolicyConfig {
        quiet_gate: QuietGateConfig {
            max_load_avg_1m: Some(4.0),
            max_wait_seconds: 30,
            ..Default::default()
        },
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![dep.clone(), sibling.clone(), firefox.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let ff_launch = launches.iter().find(|l| l.drv_path == firefox).unwrap();
    assert_eq!(ff_launch.mode, ScheduleMode::Exclusive);
    assert_eq!(ff_launch.active_at_launch, 0);
    assert_eq!(
        ff_launch.cores, 32,
        "exclusive build should saturate B_solo (100% = 32 cores)"
    );
    assert!(
        ff_launch.launched_at_sec >= 37.5,
        "expected PGO launch after drain (8s) + maxWaitSeconds (30s), got {:.1}s",
        ff_launch.launched_at_sec
    );

    let saw_excl_drain = events.lock().unwrap().iter().any(|e| {
        matches!(
            e,
            UiEvent::DrainStateChanged {
                target: DrainTarget::Exclusive(d)
            } if d == &firefox
        )
    });
    assert!(saw_excl_drain);
}

#[tokio::test(start_paused = true)]
async fn sim_3_cold_arc_launch_pacing_in_green_prevents_stampede() {
    let mut snap = healthy_snapshot(8);
    snap.zfs_arc = Some(ZfsArc {
        size_bytes: 100 * GIB,
        c_min_bytes: 4 * GIB,
        c_max_bytes: 124 * GIB,
        dnode_size_bytes: 8 * GIB,
    });
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let a = make_drv('1', "pkg-a");
    let b = make_drv('2', "pkg-b");
    let c = make_drv('3', "pkg-c");
    let top = make_drv('4', "top");

    let mut metas = BTreeMap::new();
    metas.insert(a.clone(), make_meta(&a, "pkg-a", &[]));
    metas.insert(b.clone(), make_meta(&b, "pkg-b", &[]));
    metas.insert(c.clone(), make_meta(&c, "pkg-c", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&a, &b, &c]));

    for drv in [&a, &b, &c] {
        backend.set_attempts(drv, vec![SimAttemptBehavior::ok(30)]);
    }
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![a.clone(), b.clone(), c.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    assert!(launches.len() >= 4);
    let t0 = launches[0].launched_at_sec;
    let t1 = launches[1].launched_at_sec;
    let t2 = launches[2].launched_at_sec;
    assert!(
        t1 - t0 >= 8.9,
        "expected >= 9s ARC-ramp gap between launch 0 ({t0:.1}s) and 1 ({t1:.1}s)"
    );
    assert!(
        t2 - t1 >= 8.9,
        "expected >= 9s ARC-ramp gap between launch 1 ({t1:.1}s) and 2 ({t2:.1}s)"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_4_critical_psi_preempts_youngest_heavy_victim_with_cooldown_and_zero_retry_penalty() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let old_heavy = make_drv('1', "old-heavy");
    let young_heavy = make_drv('2', "young-heavy");
    let tiny_fetch = make_drv('3', "tiny-fetch");
    let top = make_drv('4', "top");

    let mut metas = BTreeMap::new();
    let gate_young = make_drv('a', "gate-young");
    let gate_tiny = make_drv('b', "gate-tiny");
    metas.insert(
        gate_young.clone(),
        make_lightweight_meta(&gate_young, "gate-young", &[]),
    );
    metas.insert(
        gate_tiny.clone(),
        make_lightweight_meta(&gate_tiny, "gate-tiny", &[]),
    );
    metas.insert(old_heavy.clone(), make_meta(&old_heavy, "old-heavy", &[]));
    metas.insert(
        young_heavy.clone(),
        make_meta(&young_heavy, "young-heavy", &[&gate_young]),
    );
    let mut fetch_meta = make_meta(&tiny_fetch, "tiny-fetch", &[&gate_tiny]);
    fetch_meta.is_fod = true;
    metas.insert(tiny_fetch.clone(), fetch_meta);
    metas.insert(
        top.clone(),
        make_meta(&top, "top", &[&old_heavy, &young_heavy, &tiny_fetch]),
    );

    backend.set_attempts(
        &gate_young,
        vec![SimAttemptBehavior::ok(2).with_mem_mib(10)],
    );
    backend.set_attempts(&gate_tiny, vec![SimAttemptBehavior::ok(3).with_mem_mib(10)]);
    backend.set_attempts(&old_heavy, vec![SimAttemptBehavior::ok(50).with_mem(20)]);
    backend.set_attempts(
        &young_heavy,
        vec![
            SimAttemptBehavior::ok(50).with_mem(8),
            SimAttemptBehavior::ok(5).with_mem(8),
        ],
    );
    backend.set_attempts(
        &tiny_fetch,
        vec![SimAttemptBehavior::ok(45).with_mem_mib(50)],
    );
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    probe.schedule_snapshot_change(6.0, |s| {
        s.psi_memory.full_avg10 = 30.0;
        s.psi_memory.some_avg10 = 40.0;
    });
    probe.schedule_snapshot_change(46.0, |s| {
        s.psi_memory.full_avg10 = 0.0;
        s.psi_memory.some_avg10 = 0.0;
    });

    // Cap `old-heavy` to 14c so `young-heavy` launches cleanly alongside it at t=2s.
    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("old-heavy".into()),
                ..Default::default()
            },
            max_cores: Some(CoreSpec::Absolute(14)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            gate_young,
            gate_tiny,
            old_heavy.clone(),
            young_heavy.clone(),
            tiny_fetch.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);

    let preempted: Vec<DrvPath> = events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            UiEvent::BuildPreempted { drv_path, .. } => Some(drv_path.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(preempted, vec![young_heavy.clone()]);

    let young_launches: Vec<LaunchRecord> = backend
        .launches()
        .into_iter()
        .filter(|l| l.drv_path == young_heavy)
        .collect();
    assert_eq!(young_launches.len(), 2);
    assert_eq!(young_launches[1].attempt, 1);
}

#[tokio::test(start_paused = true)]
async fn sim_5_kernel_oom_escalates_solo_halved_cores_and_updates_profile() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let oom_pkg = make_drv('1', "giant-compiler");
    let sibling = make_drv('2', "sibling");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(oom_pkg.clone(), make_meta(&oom_pkg, "giant-compiler", &[]));
    metas.insert(sibling.clone(), make_meta(&sibling, "sibling", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&oom_pkg, &sibling]));

    let mut oom_attempt = SimAttemptBehavior::ok(3).with_mem(14);
    oom_attempt.exit_code = 1;
    oom_attempt.succeeded = false;
    oom_attempt.log_tail = vec!["building object files...".to_owned()];
    oom_attempt.trigger_kernel_oom = true;

    backend.set_attempts(
        &oom_pkg,
        vec![oom_attempt, SimAttemptBehavior::ok(4).with_mem(10)],
    );
    backend.set_attempts(&sibling, vec![SimAttemptBehavior::ok(6).with_mem(2)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("giant-compiler".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(16)),
            max_cores: Some(CoreSpec::Absolute(16)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![oom_pkg.clone(), sibling.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);

    let oom_launches: Vec<LaunchRecord> = backend
        .launches()
        .into_iter()
        .filter(|l| l.drv_path == oom_pkg)
        .collect();
    assert_eq!(oom_launches.len(), 2);
    assert_eq!(oom_launches[0].cores, 16);
    assert_eq!(oom_launches[1].attempt, 2);
    assert_eq!(oom_launches[1].cores, 8);
    assert!(oom_launches[1].is_solo);
    assert_eq!(oom_launches[1].active_at_launch, 0);

    let store = engine.into_store();
    let profile = store
        .get_pkg_profile(&PkgKey::from("giant-compiler"))
        .unwrap()
        .expect("profile persisted");
    assert!(profile.oom_rate > 0.0);
    assert_eq!(profile.last_oom_cores, Some(16));
    assert_eq!(profile.last_oom_host_mem_bytes, Some(128 * GIB));
    let samples = store
        .list_samples_for_pkg(&PkgKey::from("giant-compiler"), 10)
        .unwrap();
    assert!(samples.iter().any(|s| s.oom_killed
        && s.oom_attribution_source == OomAttributionSource::KernelTaskMemcg
        && s.host_mem_total_bytes == Some(128 * GIB)
        && s.host_threads == Some(32)));
}

#[tokio::test(start_paused = true)]
async fn sim_6_deterministic_compile_fails_fast_pruning_only_dependents() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let bad_dep = make_drv('1', "bad-dep");
    let mid_dep = make_drv('2', "mid-dep");
    let top = make_drv('3', "top");
    let good_leaf = make_drv('4', "good-leaf");
    let good_parent = make_drv('5', "good-parent");

    let mut metas = BTreeMap::new();
    metas.insert(bad_dep.clone(), make_meta(&bad_dep, "bad-dep", &[]));
    metas.insert(mid_dep.clone(), make_meta(&mid_dep, "mid-dep", &[&bad_dep]));
    metas.insert(good_leaf.clone(), make_meta(&good_leaf, "good-leaf", &[]));
    metas.insert(
        good_parent.clone(),
        make_meta(&good_parent, "good-parent", &[&good_leaf]),
    );
    metas.insert(
        top.clone(),
        make_meta(&top, "top", &[&mid_dep, &good_parent]),
    );

    let mut compile_fail = SimAttemptBehavior::ok(2);
    compile_fail.exit_code = 1;
    compile_fail.succeeded = false;
    compile_fail.last_phase = Some("buildPhase".to_owned());
    compile_fail.log_tail = vec!["error[E0308]: mismatched types".to_owned()];

    backend.set_attempts(&bad_dep, vec![compile_fail]);
    backend.set_attempts(&good_leaf, vec![SimAttemptBehavior::ok(3)]);
    backend.set_attempts(&good_parent, vec![SimAttemptBehavior::ok(2)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            bad_dep.clone(),
            mid_dep.clone(),
            good_leaf.clone(),
            good_parent.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::PartialFailed);
    assert!(!res.top_drv_realized);
    assert_eq!(res.stats.realized, 2);
    assert_eq!(res.stats.failed, 1);
    assert_eq!(res.stats.pruned, 2);

    let bad_count = backend
        .launches()
        .iter()
        .filter(|l| l.drv_path == bad_dep)
        .count();
    assert_eq!(bad_count, 1);
    assert!(res.realized.contains(&good_leaf));
    assert!(res.realized.contains(&good_parent));

    let store = engine.into_store();
    assert_eq!(
        store.get_drv_state(&bad_dep).unwrap().unwrap().status,
        DrvStateStatus::FailedPermanent
    );
}

#[tokio::test(start_paused = true)]
async fn sim_7_disk_full_halts_scheduling_immediately() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let disk_fail = make_drv('1', "disk-fail");
    let slow_sibling = make_drv('2', "slow-sibling");
    let downstream = make_drv('3', "downstream");
    let top = make_drv('4', "top");

    let mut metas = BTreeMap::new();
    metas.insert(disk_fail.clone(), make_meta(&disk_fail, "disk-fail", &[]));
    metas.insert(
        slow_sibling.clone(),
        make_meta(&slow_sibling, "slow-sibling", &[]),
    );
    metas.insert(
        downstream.clone(),
        make_meta(&downstream, "downstream", &[&slow_sibling]),
    );
    metas.insert(
        top.clone(),
        make_meta(&top, "top", &[&disk_fail, &downstream]),
    );

    let mut enospc = SimAttemptBehavior::ok(2);
    enospc.exit_code = 1;
    enospc.succeeded = false;
    enospc.log_tail = vec!["write error: No space left on device (ENOSPC)".to_owned()];

    backend.set_attempts(&disk_fail, vec![enospc]);
    backend.set_attempts(&slow_sibling, vec![SimAttemptBehavior::ok(60)]);
    backend.set_attempts(&downstream, vec![SimAttemptBehavior::ok(5)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            disk_fail.clone(),
            slow_sibling.clone(),
            downstream.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let caller_cancel = BuildCancel::new();
    let res = engine
        .run(&top, &plan, metas, caller_cancel.clone())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::AbortedDiskFull);
    assert!(
        !caller_cancel.graceful.is_cancelled(),
        "internal DiskFull abort must not mutate the caller's signal BuildCancel"
    );
    assert!(!backend.launches().iter().any(|l| l.drv_path == downstream));
    let store = engine.into_store();
    assert_eq!(
        store.get_run(res.run_id).unwrap().unwrap().outcome,
        RunOutcome::AbortedDiskFull
    );
}

#[tokio::test(start_paused = true)]
async fn sim_8_graceful_sigint_preserves_realized_checkpoints_and_marks_interrupted() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let fast_leaf = make_drv('1', "fast-leaf");
    let slow_child = make_drv('2', "slow-child");

    let mut metas = BTreeMap::new();
    metas.insert(fast_leaf.clone(), make_meta(&fast_leaf, "fast-leaf", &[]));
    metas.insert(
        slow_child.clone(),
        make_meta(&slow_child, "slow-child", &[&fast_leaf]),
    );

    backend.set_attempts(&fast_leaf, vec![SimAttemptBehavior::ok(2)]);
    backend.set_attempts(&slow_child, vec![SimAttemptBehavior::ok(60)]);

    let cancel = BuildCancel::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        cancel_trigger.graceful.cancel();
    });

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![fast_leaf.clone(), slow_child.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine.run(&slow_child, &plan, metas, cancel).await.unwrap();

    assert_eq!(res.outcome, RunOutcome::Interrupted);
    assert_eq!(res.stats.realized, 1);
    assert_eq!(
        res.stats.running, 0,
        "interrupted build must exit Running state"
    );

    let store = engine.into_store();
    assert_eq!(
        store.get_run(res.run_id).unwrap().unwrap().outcome,
        RunOutcome::Interrupted
    );
    assert_eq!(
        store.get_drv_state(&fast_leaf).unwrap().unwrap().status,
        DrvStateStatus::Realized
    );
    assert_eq!(
        store.get_drv_state(&slow_child).unwrap().unwrap().status,
        DrvStateStatus::Interrupted
    );
    assert!(
        store
            .list_samples_for_pkg(&PkgKey::from("slow-child"), 10)
            .unwrap()
            .is_empty(),
        "run interruption must not pollute pkg_profiles with partial samples"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_9_closed_loop_empirical_profiling_auto_classifies_next_run() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

        let heavy_v1 = make_drv('1', "my-heavy");
        let flaky_v1 = make_drv('2', "my-flaky");
        let pgo_v1 = make_drv('3', "my-pgo");
        let top_v1 = make_drv('4', "top");

        let mut metas = BTreeMap::new();
        metas.insert(heavy_v1.clone(), make_meta(&heavy_v1, "my-heavy", &[]));
        metas.insert(flaky_v1.clone(), make_meta(&flaky_v1, "my-flaky", &[]));
        metas.insert(pgo_v1.clone(), make_meta(&pgo_v1, "my-pgo", &[]));
        metas.insert(
            top_v1.clone(),
            make_meta(&top_v1, "top", &[&heavy_v1, &flaky_v1, &pgo_v1]),
        );

        backend.set_attempts(&heavy_v1, vec![SimAttemptBehavior::ok(10).with_mem(22)]);

        let mut flaky_fail = SimAttemptBehavior::ok(3).with_mem(1);
        flaky_fail.exit_code = 1;
        flaky_fail.succeeded = false;
        flaky_fail.last_phase = Some("checkPhase".to_owned());
        flaky_fail.log_tail = vec!["FAILED tests/test_net.py::test_timeout".to_owned()];
        backend.set_attempts(
            &flaky_v1,
            vec![flaky_fail, SimAttemptBehavior::ok(6).with_mem(1)],
        );

        let mut pgo_beh = SimAttemptBehavior::ok(5).with_mem(4);
        pgo_beh.detected_flags.pgo = true;
        backend.set_attempts(&pgo_v1, vec![pgo_beh]);
        backend.set_attempts(&top_v1, vec![SimAttemptBehavior::ok(1)]);

        let store = Store::open(&db_path).unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );

        let plan = DryRunPlan {
            to_build: vec![
                heavy_v1.clone(),
                flaky_v1.clone(),
                pgo_v1.clone(),
                top_v1.clone(),
            ],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&top_v1, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);

        let store = engine.into_store();
        let heavy_prof = store
            .get_pkg_profile(&PkgKey::from("my-heavy"))
            .unwrap()
            .unwrap();
        assert_eq!(heavy_prof.peak_commit_bytes, Some(22 * GIB));
        assert_eq!(heavy_prof.observed_mode, Some(ScheduleMode::Parallel));

        let flaky_prof = store
            .get_pkg_profile(&PkgKey::from("my-flaky"))
            .unwrap()
            .unwrap();
        assert_eq!(flaky_prof.observed_mode, Some(ScheduleMode::Flaky));
        assert!(flaky_prof.flaky_rate > 0.0);

        let pgo_prof = store
            .get_pkg_profile(&PkgKey::from("my-pgo"))
            .unwrap()
            .unwrap();
        assert!(pgo_prof.observed_pgo);
        assert_eq!(pgo_prof.observed_mode, Some(ScheduleMode::Exclusive));
    }

    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

        let heavy_v2 = make_drv('a', "my-heavy");
        let flaky_v2 = make_drv('b', "my-flaky");
        let pgo_v2 = make_drv('c', "my-pgo");
        let top_v2 = make_drv('d', "top");

        let mut metas = BTreeMap::new();
        metas.insert(heavy_v2.clone(), make_meta(&heavy_v2, "my-heavy", &[]));
        metas.insert(flaky_v2.clone(), make_meta(&flaky_v2, "my-flaky", &[]));
        metas.insert(pgo_v2.clone(), make_meta(&pgo_v2, "my-pgo", &[]));
        metas.insert(
            top_v2.clone(),
            make_meta(&top_v2, "top", &[&heavy_v2, &flaky_v2, &pgo_v2]),
        );

        backend.set_attempts(&heavy_v2, vec![SimAttemptBehavior::ok(8).with_mem(22)]);
        backend.set_attempts(&flaky_v2, vec![SimAttemptBehavior::ok(4).with_mem(1)]);
        backend.set_attempts(&pgo_v2, vec![SimAttemptBehavior::ok(4).with_mem(4)]);
        backend.set_attempts(&top_v2, vec![SimAttemptBehavior::ok(1)]);

        let store = Store::open(&db_path).unwrap();
        let (ui, events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );

        let plan = DryRunPlan {
            to_build: vec![
                heavy_v2.clone(),
                flaky_v2.clone(),
                pgo_v2.clone(),
                top_v2.clone(),
            ],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&top_v2, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);

        let started_events = events.lock().unwrap();
        let saw_heavy_dynamic = started_events.iter().any(|e| {
            matches!(
                e,
                UiEvent::BuildStarted {
                    drv_path,
                    mode: ScheduleMode::Parallel,
                    is_mem_heavy: true,
                    ..
                } if drv_path == &heavy_v2
            )
        });
        let saw_flaky_empirical = started_events.iter().any(|e| {
            matches!(
                e,
                UiEvent::BuildStarted {
                    drv_path,
                    mode: ScheduleMode::Flaky,
                    mode_source: ModeSource::Empirical,
                    ..
                } if drv_path == &flaky_v2
            )
        });
        let saw_pgo_empirical = started_events.iter().any(|e| {
            matches!(
                e,
                UiEvent::BuildStarted {
                    drv_path,
                    mode: ScheduleMode::Exclusive,
                    mode_source: ModeSource::Empirical,
                    quiet_host: true,
                    ..
                } if drv_path == &pgo_v2
            )
        });
        assert!(
            saw_heavy_dynamic,
            "22 GiB empirical package must be dynamically flagged is_mem_heavy on 128 GiB host"
        );
        assert!(saw_flaky_empirical);
        assert!(saw_pgo_empirical);
    }
}

#[tokio::test(start_paused = true)]
async fn sim_10_preemption_racing_with_clean_completion_preserves_realized_build() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let gate = make_drv('a', "gate");
    let old_heavy = make_drv('1', "old-heavy");
    let racing_victim = make_drv('2', "racing-victim");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(gate.clone(), make_meta(&gate, "gate", &[]));
    metas.insert(old_heavy.clone(), make_meta(&old_heavy, "old-heavy", &[]));
    metas.insert(
        racing_victim.clone(),
        make_meta(&racing_victim, "racing-victim", &[&gate]),
    );
    metas.insert(
        top.clone(),
        make_meta(&top, "top", &[&old_heavy, &racing_victim]),
    );

    backend.set_attempts(&gate, vec![SimAttemptBehavior::ok(2).with_mem_mib(10)]);
    backend.set_attempts(&old_heavy, vec![SimAttemptBehavior::ok(30).with_mem(12)]);
    let mut race_beh = SimAttemptBehavior::ok(20).with_mem(6);
    race_beh.ignore_cancel = true;
    backend.set_attempts(&racing_victim, vec![race_beh]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    probe.schedule_snapshot_change(5.0, |s| {
        s.psi_memory.full_avg10 = 30.0;
        s.psi_memory.some_avg10 = 40.0;
    });
    probe.schedule_snapshot_change(25.0, |s| {
        s.psi_memory.full_avg10 = 0.0;
        s.psi_memory.some_avg10 = 0.0;
    });

    let (_dir, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![gate, old_heavy, racing_victim.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let victim_launches = backend
        .launches()
        .into_iter()
        .filter(|l| l.drv_path == racing_victim)
        .count();
    assert_eq!(
        victim_launches, 1,
        "victim that finished cleanly must NOT be discarded or rebuilt"
    );
    let saw_preempted = events
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, UiEvent::BuildPreempted { .. }));
    assert!(!saw_preempted);
}

#[tokio::test(start_paused = true)]
async fn sim_11_rule_p1_with_exclusive_drain_does_not_livelock() {
    // Low RAM (14 GiB avail -> E_ram = 7.6 GiB) + ample disk swap (128 GiB):
    // `small-lib` would fit in E_ram if allowed, while `firefox-unwrapped` (Exclusive PGO,
    // minCores=4 -> 12 GiB > 7.6 GiB) needs solo-with-swap. Must NOT livelock!
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(14)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let firefox = make_drv('1', "firefox-unwrapped");
    let small = make_drv('2', "small-lib");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    let mut ff_meta = make_meta(&firefox, "firefox-unwrapped", &[]);
    ff_meta
        .env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(firefox.clone(), ff_meta);
    metas.insert(small.clone(), make_meta(&small, "small-lib", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&firefox, &small]));

    backend.set_attempts(&firefox, vec![SimAttemptBehavior::ok(4)]);
    backend.set_attempts(&small, vec![SimAttemptBehavior::ok(2)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pkg_key: Some("firefox-unwrapped".into()),
                ..Default::default()
            },
            mode: Some(ScheduleMode::Exclusive),
            min_cores: Some(CoreSpec::Absolute(4)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![firefox.clone(), small.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = tokio::time::timeout(
        Duration::from_secs(300),
        engine.run(&top, &plan, metas, BuildCancel::new()),
    )
    .await
    .expect("must not livelock between Rule P1 and Exclusive drain")
    .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(backend.launches()[0].drv_path, firefox);
}

#[tokio::test(start_paused = true)]
async fn sim_12_reserved_giant_and_force_solo_retry_prevent_starvation() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let retry_pkg = make_drv('1', "critical-flaky");
    let s1 = make_drv('a', "small-1");
    let s2 = make_drv('b', "small-2");
    let s3 = make_drv('c', "small-3");
    let s4 = make_drv('d', "small-4");
    let top = make_drv('9', "top");

    let mut metas = BTreeMap::new();
    let mut retry_meta = make_meta(&retry_pkg, "critical-flaky", &[]);
    retry_meta
        .required_system_features
        .push("big-parallel".into());
    metas.insert(retry_pkg.clone(), retry_meta);
    metas.insert(s1.clone(), make_meta(&s1, "small-1", &[]));
    metas.insert(s2.clone(), make_meta(&s2, "small-2", &[&s1]));
    metas.insert(s3.clone(), make_meta(&s3, "small-3", &[&s2]));
    metas.insert(s4.clone(), make_meta(&s4, "small-4", &[&s3]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&retry_pkg, &s4]));

    let mut flaky_fail = SimAttemptBehavior::ok(2);
    flaky_fail.exit_code = 1;
    flaky_fail.succeeded = false;
    flaky_fail.last_phase = Some("checkPhase".to_owned());
    flaky_fail.log_tail = vec!["FAILED tests/test_race.py".to_owned()];
    backend.set_attempts(&retry_pkg, vec![flaky_fail, SimAttemptBehavior::ok(3)]);
    for s in [&s1, &s2, &s3, &s4] {
        backend.set_attempts(s, vec![SimAttemptBehavior::ok(8)]);
    }
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("critical-flaky".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(8)),
            max_cores: Some(CoreSpec::Absolute(8)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    cfg.giant_wait_sec = 5.0;
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            retry_pkg.clone(),
            s1,
            s2,
            s3.clone(),
            s4.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let saw_reserved = events.lock().unwrap().iter().any(|e| {
        matches!(
            e,
            UiEvent::DrainStateChanged {
                target: DrainTarget::ReservedGiant(d)
            } if d == &retry_pkg
        )
    });
    assert!(
        saw_reserved,
        "expected ReservedGiant drain reservation for force_solo retry"
    );

    let launches = backend.launches();
    let retry_2_pos = launches
        .iter()
        .position(|l| l.drv_path == retry_pkg && l.attempt == 2)
        .unwrap();
    let retry_2 = &launches[retry_2_pos];
    assert_eq!(
        retry_2.active_at_launch, 0,
        "force_solo retry attempt 2 must launch with zero active builds"
    );
    let s4_pos = launches.iter().position(|l| l.drv_path == s4).unwrap();
    assert!(
        retry_2_pos < s4_pos,
        "solo retry should preempt remaining small chain via reservation"
    );
    // No sibling may co-launch on top of an active `force_solo` retry (`ActiveBuild.force_solo`).
    for after in &launches[(retry_2_pos + 1)..] {
        assert!(
            after.launched_at_sec >= retry_2.launched_at_sec + 2.9,
            "sibling {} launched at {:.2}s while force_solo retry (started {:.2}s, 3s dur) was still running",
            after.drv_path,
            after.launched_at_sec,
            retry_2.launched_at_sec,
        );
    }
    assert_eq!(
        launches[s4_pos].active_at_launch, 0,
        "s4 must not co-launch concurrently on top of force_solo retry"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_13_worker_task_panic_recovers_without_deadlocking_independent_branches() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let panicker = make_drv('1', "panicker");
    let good = make_drv('2', "good-sibling");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(panicker.clone(), make_meta(&panicker, "panicker", &[]));
    metas.insert(good.clone(), make_meta(&good, "good-sibling", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&panicker, &good]));

    let mut panic_beh = SimAttemptBehavior::ok(1);
    panic_beh.panic_worker = true;
    backend.set_attempts(&panicker, vec![panic_beh.clone(), panic_beh]);
    backend.set_attempts(&good, vec![SimAttemptBehavior::ok(3)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![panicker.clone(), good.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = tokio::time::timeout(
        Duration::from_secs(60),
        engine.run(&top, &plan, metas, BuildCancel::new()),
    )
    .await
    .expect("scheduler must not deadlock on worker panic")
    .unwrap();

    assert_eq!(res.outcome, RunOutcome::PartialFailed);
    assert!(res.realized.contains(&good));
    assert_eq!(res.stats.running, 0);
    assert_eq!(res.stats.failed, 1);
    assert_eq!(res.stats.pruned, 1);
}

#[tokio::test(start_paused = true)]
async fn sim_14_disk_full_persists_interrupted_allowing_clean_post_cleanup_resume() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    let drv = make_drv('1', "disk-pkg");
    let top = make_drv('2', "top");

    let mut metas = BTreeMap::new();
    metas.insert(drv.clone(), make_meta(&drv, "disk-pkg", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&drv]));

    let plan = DryRunPlan {
        to_build: vec![drv.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };

    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        let mut enospc = SimAttemptBehavior::ok(1);
        enospc.exit_code = 1;
        enospc.succeeded = false;
        enospc.log_tail = vec!["No space left on device".to_owned()];
        backend.set_attempts(&drv, vec![enospc]);

        let store = Store::open(&db_path).unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend,
            probe,
            store,
            Box::new(ui),
        );
        let res = engine
            .run(&top, &plan, metas.clone(), BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::AbortedDiskFull);
        let store = engine.into_store();
        assert_eq!(
            store.get_drv_state(&drv).unwrap().unwrap().status,
            DrvStateStatus::Interrupted
        );
    }

    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        backend.set_attempts(&drv, vec![SimAttemptBehavior::ok(2)]);
        backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

        let store = Store::open(&db_path).unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend,
            probe,
            store,
            Box::new(ui),
        );
        let res = engine
            .run(&top, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);
        assert!(res.top_drv_realized);
    }
}

#[tokio::test(start_paused = true)]
async fn sim_15_full_cache_hit_empty_to_build_succeeds_cleanly() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
    let top = make_drv('1', "cached-system");

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Switch,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: Vec::new(),
        to_fetch: vec![StorePath::from("/nix/store/cached-out")],
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, BTreeMap::new(), BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert!(res.top_drv_realized);
    assert_eq!(res.stats.total, 0);
    assert!(backend.launches().is_empty());
}

#[tokio::test(start_paused = true)]
async fn sim_16_build_phase_cpu_sec_accumulates_from_cgroup_polls_without_backend_summary() {
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let pkg = make_drv('1', "cpu-tracked-pkg");
    let mut metas = BTreeMap::new();
    metas.insert(pkg.clone(), make_meta(&pkg, "cpu-tracked-pkg", &[]));

    let mut beh = SimAttemptBehavior::ok(6);
    beh.omit_outcome_cgroup_summary = true;
    beh.cgroup_stats = Some(CgroupStats {
        anon_bytes: 2 * GIB,
        memory_current_bytes: 2 * GIB,
        memory_peak_bytes: Some(2 * GIB),
        cpu_user_sec: 0.0,
        cpu_sys_sec: 0.0,
        pids_current: 8,
        pids_peak: Some(8),
        ..Default::default()
    });
    beh.phase_steps = vec![
        (Duration::from_secs(1), "unpackPhase".to_owned(), 2.0),
        (Duration::from_secs(4), "buildPhase".to_owned(), 22.0),
        (Duration::from_secs(1), "checkPhase".to_owned(), 26.0),
    ];
    backend.set_attempts(&pkg, vec![beh]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend,
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![pkg.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&pkg, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let store = engine.into_store();
    let samples = store
        .list_samples_for_pkg(&PkgKey::from("cpu-tracked-pkg"), 10)
        .unwrap();
    assert_eq!(samples.len(), 1);
    let s = &samples[0];
    assert_eq!(s.attribution_source, AttributionSource::CgroupV2);
    assert_eq!(s.telemetry_completeness, TelemetryCompleteness::Full);
    let build_cpu = s
        .build_phase_cpu_sec
        .expect("build_phase_cpu_sec must be populated from cgroup polling");
    assert!(
        (build_cpu - 20.0).abs() <= 0.5,
        "expected ~20.0s buildPhase CPU (excluding unpack 2s & check 4s), got {build_cpu:.2}s"
    );
}

// --- Multi-Host Greenfield v1.0 Portability Simulations ---

#[tokio::test(start_paused = true)]
async fn sim_17_small_laptop_4t_8gib_disk_only_non_zfs_zero_deadlock() {
    // 4T / 8 GiB small laptop (DiskOnly, non-ZFS): auto B_green=4, B_solo=4, J_max=2,
    // reserve = 0.8 GiB (never the old 4 GiB floor that starved 8 GiB hosts!).
    let snap = SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 8 * GIB,
            mem_available_bytes: 5 * GIB,
            swap: SwapInfo {
                disk_total_bytes: 8 * GIB,
                disk_used_bytes: 512 * MIB,
                zswap_enabled: true,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: Some(PsiMetric::default()),
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.05),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 0.4,
        host_threads: 4,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    };
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let mut drvs = Vec::new();
    let mut metas = BTreeMap::new();
    for i in 0..4 {
        let d = make_drv_idx(i + 1, &format!("small-pkg-{i}"));
        metas.insert(d.clone(), make_meta(&d, &format!("small-pkg-{i}"), &[]));
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(4).with_mem_mib(600)]);
        drvs.push(d);
    }
    let top = make_drv_idx(99, "laptop-top");
    let dep_refs: Vec<&DrvPath> = drvs.iter().collect();
    metas.insert(top.clone(), make_meta(&top, "laptop-top", &dep_refs));
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem_mib(500)]);

    let mut to_build = drvs.clone();
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(PolicyConfig::default(), ".#laptop", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = tokio::time::timeout(
        Duration::from_secs(120),
        engine.run(&top, &plan, metas, BuildCancel::new()),
    )
    .await
    .expect("4T/8GiB laptop must not deadlock")
    .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 5);
    assert!(
        backend.max_active_seen() <= 2,
        "4T/8GiB auto J_max must cap concurrent compute jobs at 2, saw {}",
        backend.max_active_seen()
    );
    let launches = backend.launches();
    assert!(launches.iter().all(|l| l.cores >= 1 && l.cores <= 4));
    let top_launch = launches.iter().find(|l| l.drv_path == top).unwrap();
    assert_eq!(
        top_launch.cores, 4,
        "strict solo bottleneck on 4T laptop should saturate B_solo=4"
    );
    assert!(snapshots.lock().unwrap().iter().all(|s| !s.zfs_present));
}

#[tokio::test(start_paused = true)]
async fn sim_18_zram_host_16t_16gib_zram_only_non_zfs_unmat_and_zero_disk_swap() {
    // 16T / 16 GiB `zram-host` (ZramOnly, non-ZFS): 8 GiB zram with 4 GiB used / 1 GiB physical
    // RAM (`zram_ram_factor = 0.25`), zero disk swap (`disk_swap_used_ratio == None`,
    // `solo_swap_headroom_bytes == 0`). Verifies zero false disk-swap alarms and accurate `Unmat`.
    let snap = SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 16 * GIB,
            mem_available_bytes: 11 * GIB,
            swap: SwapInfo {
                disk_total_bytes: 0,
                disk_used_bytes: 0,
                zram_total_bytes: 8 * GIB,
                zram_used_bytes: 4 * GIB,
                zram_mem_used_bytes: GIB,
                zswap_enabled: false,
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: Some(PsiMetric::default()),
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.05),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 0.5,
        host_threads: 16,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    };
    assert_eq!(snap.mem.swap.kind(), SwapKind::ZramOnly);
    assert_eq!(snap.mem.swap.disk_swap_used_ratio(), None);
    assert_eq!(snap.solo_swap_headroom_bytes(), 0);
    assert!((snap.zram_ram_factor() - 0.25).abs() < 1e-9);

    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let a = make_drv('1', "srv-a");
    let b = make_drv('2', "srv-b");
    let c = make_drv('3', "srv-c");
    let top = make_drv('4', "zram-host-top");

    let mut metas = BTreeMap::new();
    metas.insert(a.clone(), make_meta(&a, "srv-a", &[]));
    metas.insert(b.clone(), make_meta(&b, "srv-b", &[]));
    metas.insert(c.clone(), make_meta(&c, "srv-c", &[]));
    metas.insert(top.clone(), make_meta(&top, "zram-host-top", &[&a, &b, &c]));

    // Builds spill 2 GiB into zram while holding 1 GiB anon -> `sample_ram_commit_bytes`
    // credits `1 GiB + 0.25 * 2 GiB = 1.5 GiB` materialized RAM in `Unmat`.
    backend.set_attempts(&a, vec![SimAttemptBehavior::ok(8).with_mem_and_swap(1, 2)]);
    backend.set_attempts(&b, vec![SimAttemptBehavior::ok(8).with_mem_and_swap(1, 2)]);
    backend.set_attempts(&c, vec![SimAttemptBehavior::ok(4).with_mem_mib(512)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem_mib(256)]);

    let (_dir, store) = temp_store();
    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#zram-host",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![a, b, c, top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 4);
    assert!(
        backend.max_active_seen() <= 4,
        "16T/16GiB auto J_max must cap at 4, saw {}",
        backend.max_active_seen()
    );

    let snaps = snapshots.lock().unwrap();
    assert!(!snaps.is_empty());
    assert!(snaps.iter().all(|s| {
        !s.zfs_present
            && s.disk_swap_used_ratio.is_none()
            && s.zram_used_ratio.is_some_and(|r| (r - 0.5).abs() < 1e-9)
    }));
}

#[tokio::test(start_paused = true)]
async fn sim_19_swapless_8t_16gib_non_zfs_tightened_headroom_and_clean_admission() {
    // 8T / 16 GiB swapless host (`SwapKind::None`, non-ZFS):
    // `reserve = 1.5 GiB`, tightened swapless `θ_yel_in = 1.35 * 0.12 * 16G = 2.592 GiB`.
    // Start with healthy 12 GiB avail (Green), dip to 3.8 GiB avail (`E_ram = 2.3 GiB < 2.592 GiB`
    // -> escalates to Yellow strictly from tightened swapless threshold even with 0 PSI!), then
    // recover to 12 GiB so all builds finish cleanly.
    let snap = SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 16 * GIB,
            mem_available_bytes: 12 * GIB,
            swap: SwapInfo::default(),
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: None,
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.04),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 0.3,
        host_threads: 8,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    };
    assert_eq!(snap.mem.swap.kind(), SwapKind::None);

    let probe = Arc::new(FakeSystemProbe::new(snap));
    probe.schedule_snapshot_change(2.0, |s| {
        // 3.8 GiB avail - 1.5 GiB reserve = 2.3 GiB: above normal 1.92 GiB Yellow threshold,
        // but BELOW tightened 1.35x swapless Yellow threshold (2.592 GiB)!
        s.mem.mem_available_bytes = 3800 * MIB;
    });
    probe.schedule_snapshot_change(10.0, |s| {
        s.mem.mem_available_bytes = 12 * GIB;
    });

    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
    let a = make_drv('1', "swapless-a");
    let b = make_drv('2', "swapless-b");
    let c = make_drv('3', "swapless-c");
    let top = make_drv('4', "swapless-top");

    let mut metas = BTreeMap::new();
    metas.insert(a.clone(), make_meta(&a, "swapless-a", &[]));
    metas.insert(b.clone(), make_meta(&b, "swapless-b", &[]));
    metas.insert(c.clone(), make_meta(&c, "swapless-c", &[&a]));
    metas.insert(top.clone(), make_meta(&top, "swapless-top", &[&b, &c]));

    backend.set_attempts(&a, vec![SimAttemptBehavior::ok(5).with_mem(1)]);
    backend.set_attempts(&b, vec![SimAttemptBehavior::ok(5).with_mem(1)]);
    backend.set_attempts(&c, vec![SimAttemptBehavior::ok(3).with_mem(1)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem_mib(512)]);

    let (_dir, store) = temp_store();
    let (ui, events, snapshots) = RecordingUi::with_snapshots();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(PolicyConfig::default(), ".#swapless", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![a, b, c, top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 4);

    let saw_swapless_yellow = events.lock().unwrap().iter().any(|e| {
        matches!(
            e,
            UiEvent::PressureChanged {
                from: PressureBand::Green,
                to: PressureBand::Yellow,
            }
        )
    });
    assert!(
        saw_swapless_yellow,
        "swapless host must escalate to Yellow under 1.35x tightened headroom even with zero PSI"
    );
    assert!(snapshots.lock().unwrap().iter().all(|s| {
        !s.zfs_present && s.disk_swap_used_ratio.is_none() && s.zram_used_ratio.is_none()
    }));
}

#[tokio::test(start_paused = true)]
async fn sim_20_workstation_32t_256gib_solo_100pct_batch_allocation_fast_quiet_gate_and_no_arc_ui()
{
    // 32T / 256 GiB `build-host` (DiskOnly, non-ZFS):
    // - Critical-path `llvm` (direct dependency of Exclusive PGO `firefox-unwrapped`) concentrates
    //   the full `B_solo=32` pool via idle-host Solo selection instead of fragmenting across short
    //   off-CP crates, while the 7 remaining `Standard` crates pack cleanly at `>= 4c` totaling
    //   `B_green=30`.
    // - Exclusive PGO `firefox-unwrapped` unblocks immediately via fast 5s `/proc/stat` busy ratio
    //   (0.04) + `/proc/pressure/cpu` (0.2) EVEN WHILE 1-min `loadavg_1m = 22.0` is still decaying,
    //   and runs at full B_solo = 32 cores (100%)!
    // - Final single `Parallel` Strict Solo Bottleneck (`build-host-top`) runs at full B_solo = 32c!
    // - UI snapshots have `zfs_present == false` and omit `+0 B ARC`.
    let snap = SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 256 * GIB,
            mem_available_bytes: 210 * GIB,
            swap: SwapInfo {
                disk_total_bytes: 256 * GIB,
                disk_used_bytes: 0,
                zswap_enabled: true,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: Some(PsiMetric {
            some_avg10: 0.2,
            ..Default::default()
        }),
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.04),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 22.0, // Stale 1m loadavg that old PGO guard would wait ~117s to decay!
        host_threads: 32,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    };
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let mut wave = Vec::new();
    let mut metas = BTreeMap::new();

    let llvm = make_drv_idx(1, "llvm");
    let mut llvm_meta = make_meta(&llvm, "llvm", &[]);
    llvm_meta
        .required_system_features
        .push("big-parallel".into());
    metas.insert(llvm.clone(), llvm_meta);
    backend.set_attempts(&llvm, vec![SimAttemptBehavior::ok(6).with_mem(8)]);
    wave.push(llvm.clone());

    for i in 2..=8 {
        let d = make_drv_idx(i, &format!("crate-{i}"));
        metas.insert(d.clone(), make_meta(&d, &format!("crate-{i}"), &[]));
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(6).with_mem(1)]);
        wave.push(d);
    }

    let firefox = make_drv_idx(20, "firefox-unwrapped");
    let mut ff_meta = make_meta(&firefox, "firefox-unwrapped", &[&llvm]);
    ff_meta
        .env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(firefox.clone(), ff_meta);
    backend.set_attempts(&firefox, vec![SimAttemptBehavior::ok(4).with_mem(16)]);

    let top = make_drv_idx(99, "build-host-top");
    let mut top_deps: Vec<&DrvPath> = wave[1..].iter().collect();
    top_deps.push(&firefox);
    metas.insert(top.clone(), make_meta(&top, "build-host-top", &top_deps));
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem(2)]);

    let mut to_build = wave.clone();
    to_build.push(firefox.clone());
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    // Give llvm a longer wall-time profile so CP weighting allocates it more cores than short peers.
    seed_calibrated_profile(&store, "llvm", 600.0, 2, 1, 12);

    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#build-host",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 10);

    let launches = backend.launches();
    let llvm_launch = launches.iter().find(|l| l.drv_path == llvm).unwrap();
    assert!(
        llvm_launch.launched_at_sec < 0.5,
        "critical-path llvm must launch immediately at t=0"
    );
    assert_eq!(
        llvm_launch.cores, 32,
        "critical-path llvm feeding Exclusive PGO firefox should concentrate Solo 32c"
    );
    assert!(
        llvm_launch.is_solo,
        "dominant critical-path llvm should launch via idle-host Solo selection"
    );

    let crate_launches: Vec<&LaunchRecord> = launches
        .iter()
        .filter(|l| wave[1..].contains(&l.drv_path))
        .collect();
    assert_eq!(crate_launches.len(), 7);
    assert!(
        crate_launches.iter().all(|l| l.cores >= 4),
        "every parallel crate must receive at least 4 cores when packing 7 into B_green=30: {crate_launches:?}"
    );
    let crate_cores_sum: u16 = crate_launches.iter().map(|l| l.cores).sum();
    assert_eq!(
        crate_cores_sum, 30,
        "7-crate parallel wave must pack exact B_green=30 cores"
    );
    assert!(
        llvm_launch.cores > crate_launches.iter().map(|l| l.cores).max().unwrap(),
        "critical-path llvm must receive more cores than short peers"
    );

    // PGO firefox must launch promptly after the 6s wave (NO 117s loadavg wait!) at 32 cores.
    let ff_launch = launches.iter().find(|l| l.drv_path == firefox).unwrap();
    assert_eq!(ff_launch.mode, ScheduleMode::Exclusive);
    assert_eq!(ff_launch.active_at_launch, 0);
    assert_eq!(ff_launch.cores, 32, "Exclusive PGO must saturate B_solo=32");
    assert!(
        ff_launch.launched_at_sec < 8.0,
        "fast /proc/stat quietGate should unblock PGO immediately despite high 1m loadavg (launched at {:.1}s)",
        ff_launch.launched_at_sec
    );

    // Strict Solo Bottleneck (`build-host-top`, Parallel mode) must also saturate B_solo=32!
    let top_launch = launches.iter().find(|l| l.drv_path == top).unwrap();
    assert_eq!(top_launch.mode, ScheduleMode::Parallel);
    assert_eq!(
        top_launch.cores, 32,
        "Strict Solo Bottleneck must saturate B_solo=32"
    );

    let snaps = snapshots.lock().unwrap();
    assert!(!snaps.is_empty());
    assert!(snaps.iter().all(|s| !s.zfs_present));
    assert!(
        snaps.iter().all(|s| !format_ram_status(s).contains("ARC")),
        "non-ZFS workstation UI must omit ARC suffix"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_21_big_server_128t_512gib_static_16_uid_pool_clamps_jobs_and_bounds_fetch() {
    // 128T / 512 GiB big server (DiskOnly, non-ZFS) with a constrained 16-UID static `nixbld`
    // pool: `B_green=124`, `B_solo=128`, `J_max` clamped to `16` by `effective_uid_cap()`,
    // AND UID-bounded Fetch fast-lane enforces `active_compute + active_fetch <= 16`!
    let snap = SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: 512 * GIB,
            mem_available_bytes: 460 * GIB,
            swap: SwapInfo {
                disk_total_bytes: 128 * GIB,
                disk_used_bytes: 0,
                zswap_enabled: false,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: Some(PsiMetric::default()),
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.02),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 1.0,
        host_threads: 128,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    };
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
    backend.set_daemon_config(DaemonConfig {
        use_cgroups: Some(true),
        cgroups_experimental_enabled: Some(true),
        auto_allocate_uids: false,
        build_users_group: Some("nixbld".to_owned()),
        static_build_users: Some(16),
        cores: 0,
        max_jobs: Some(1),
        has_remote_builders: false,
    });

    let mut drvs = Vec::new();
    let mut metas = BTreeMap::new();

    for i in 1..=6 {
        let d = make_drv_idx(i, &format!("tarball-{i}"));
        let mut m = make_meta(&d, &format!("tarball-{i}"), &[]);
        m.is_fod = true;
        metas.insert(d.clone(), m);
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(5).with_mem_mib(64)]);
        drvs.push(d);
    }

    for i in 10..30 {
        let d = make_drv_idx(i, &format!("server-pkg-{i}"));
        metas.insert(d.clone(), make_meta(&d, &format!("server-pkg-{i}"), &[]));
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(5).with_mem(2)]);
        drvs.push(d);
    }

    let top = make_drv_idx(99, "big-server-top");
    let dep_refs: Vec<&DrvPath> = drvs.iter().collect();
    metas.insert(top.clone(), make_meta(&top, "big-server-top", &dep_refs));
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem(4)]);

    let mut to_build = drvs.clone();
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#big-server",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 27);
    assert!(
        backend.max_active_seen() <= 16,
        "static 16-UID nixbld cap must bound active_compute + active_fetch <= 16, saw {}",
        backend.max_active_seen()
    );
    assert_eq!(
        backend.max_active_seen(),
        16,
        "should fully utilize the 16-UID pool across concurrent fetches and compute jobs"
    );

    let launches = backend.launches();
    let initial_fetches = launches
        .iter()
        .filter(|l| l.mode == ScheduleMode::Fetch && l.launched_at_sec < 0.5)
        .count();
    assert_eq!(
        initial_fetches, 4,
        "fetch_cap() must bound concurrent fetches to min(4, J_max) = 4"
    );
    let initial_compute_cores: u16 = launches
        .iter()
        .filter(|l| l.mode != ScheduleMode::Fetch && l.launched_at_sec < 0.5)
        .map(|l| l.cores)
        .sum();
    assert_eq!(
        initial_compute_cores, 124,
        "initial parallel compute wave on 128T should pack B_green=124 cores across the 12 remaining UIDs"
    );

    let top_launch = launches.iter().find(|l| l.drv_path == top).unwrap();
    assert_eq!(
        top_launch.cores, 128,
        "Strict Solo Bottleneck on 128T big-server must saturate B_solo=128 cores"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_22_ready_serial_builds_co_launch_alongside_higher_cp_parallel_job() {
    // One higher-CP `Parallel` job (`llvm`) plus three `Serial` builds ready simultaneously on a
    // 32T host (`B_green=30`): batch planning reserves core lane(s) for `Serial` peers so they
    // start immediately alongside `llvm` and pipeline cleanly without waiting for `llvm` to end.
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let llvm = make_drv('1', "llvm");
    let s1 = make_drv('2', "serial-1");
    let s2 = make_drv('3', "serial-2");
    let s3 = make_drv('4', "serial-3");
    let top = make_drv('5', "top");

    let mut metas = BTreeMap::new();
    let mut llvm_meta = make_meta(&llvm, "llvm", &[]);
    llvm_meta
        .required_system_features
        .push("big-parallel".into());
    metas.insert(llvm.clone(), llvm_meta);
    metas.insert(s1.clone(), make_meta(&s1, "serial-1", &[]));
    metas.insert(s2.clone(), make_meta(&s2, "serial-2", &[]));
    metas.insert(s3.clone(), make_meta(&s3, "serial-3", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&llvm, &s1, &s2, &s3]));

    backend.set_attempts(&llvm, vec![SimAttemptBehavior::ok(10).with_mem(6)]);
    for s in [&s1, &s2, &s3] {
        backend.set_attempts(s, vec![SimAttemptBehavior::ok(4).with_mem_mib(256)]);
    }
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(256)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                regex: Some("^serial-[123]$".into()),
                ..Default::default()
            },
            mode: Some(ScheduleMode::Serial),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            llvm.clone(),
            s1.clone(),
            s2.clone(),
            s3.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 5);

    let launches = backend.launches();
    let llvm_launch = launches.iter().find(|l| l.drv_path == llvm).unwrap();
    assert!(
        (27..=29).contains(&llvm_launch.cores),
        "Parallel job must leave at least 1 core for ready Serial peers on B_green=30 (expected 27..=29, got {})",
        llvm_launch.cores
    );

    let mut serial_launches_at_t0 = 0usize;
    for s in [&s1, &s2, &s3] {
        let launch = launches.iter().find(|l| &l.drv_path == s).unwrap();
        assert_eq!(launch.mode, ScheduleMode::Serial);
        assert_eq!(launch.cores, 1);
        if launch.launched_at_sec < 0.5 {
            serial_launches_at_t0 += 1;
        }
        assert!(
            launch.launched_at_sec < 9.5,
            "Serial build {s} was starved until after 10s llvm finished (launched at {:.2}s)",
            launch.launched_at_sec
        );
    }
    assert!(
        serial_launches_at_t0 >= 1,
        "at least one Serial peer must co-launch immediately at t=0 alongside llvm"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_23_poisoned_global_io_psi_stays_green_with_clean_build_cgroup_io_psi() {
    // Unrelated io_uring workload keeps global `/proc/pressure/io` at 82.8% full while the Nix
    // build cgroup `io.pressure` is 0.0%. Scheduler must stay Green with zero 10s Yellow stalls,
    // and only escalate when `build_io_psi` itself rises.
    let mut snap = healthy_snapshot(96);
    snap.psi_io.full_avg10 = 82.8;
    snap.psi_io.full_avg60 = 73.1;
    snap.build_io_psi = Some(PsiMetric::default());

    let probe = Arc::new(FakeSystemProbe::new(snap));
    probe.schedule_snapshot_change(8.0, |s| {
        s.build_io_psi = Some(PsiMetric {
            some_avg10: 55.0,
            full_avg10: 48.0,
            ..Default::default()
        });
    });
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let a = make_drv('1', "py-a");
    let b = make_drv('2', "py-b");
    let c = make_drv('3', "py-c");
    let d = make_drv('4', "py-d");
    let top = make_drv('5', "top");

    let mut metas = BTreeMap::new();
    for (drv, name) in [(&a, "py-a"), (&b, "py-b"), (&c, "py-c"), (&d, "py-d")] {
        metas.insert(drv.clone(), make_meta(drv, name, &[]));
        backend.set_attempts(drv, vec![SimAttemptBehavior::ok(3).with_mem_mib(256)]);
    }
    metas.insert(top.clone(), make_meta(&top, "top", &[&a, &b, &c, &d]));
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(8).with_mem_mib(256)]);

    let (_dir, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![a.clone(), b.clone(), c.clone(), d.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    // All 4 parallel leaves launch immediately at t=0 without false Red/Yellow gating.
    for leaf in [&a, &b, &c, &d] {
        let l = launches.iter().find(|r| &r.drv_path == leaf).unwrap();
        assert!(
            l.launched_at_sec < 0.5,
            "poisoned global IO PSI falsely stalled leaf {leaf} until {:.2}s",
            l.launched_at_sec
        );
    }
    // Later genuine build cgroup IO PSI spike at t=8s properly escalates to Yellow.
    let saw_build_io_yellow = events.lock().unwrap().iter().any(|e| {
        matches!(
            e,
            UiEvent::PressureChanged {
                from: PressureBand::Green,
                to: PressureBand::Yellow,
            }
        )
    });
    assert!(
        saw_build_io_yellow,
        "expected genuine build_io_psi spike to escalate Green -> Yellow"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_24_warm_arc_exempts_fetches_and_lightweight_builds_while_pacing_heavy_builds() {
    // Warm ZFS ARC leaves MemAvailable (6 GiB) <= reserve (6.4 GiB) -> direct_ram_bytes == 0,
    // with 60 GiB reclaimable ARC. Fetch and Lightweight builds must launch immediately with zero
    // 9s ARC-ramp stalls, while heavy Standard builds still pace 9s apart.
    let mut snap = healthy_snapshot(6);
    snap.zfs_arc = Some(ZfsArc {
        size_bytes: 64 * GIB,
        c_min_bytes: 4 * GIB,
        c_max_bytes: 124 * GIB,
        dnode_size_bytes: 4 * GIB,
    });
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let fetch1 = make_drv('1', "src-1");
    let fetch2 = make_drv('2', "src-2");
    let triv1 = make_drv('3', "unit-a.service");
    let triv2 = make_drv('4', "etc-registry");
    let heavy1 = make_drv('5', "heavy-1");
    let heavy2 = make_drv('6', "heavy-2");
    let top = make_drv('7', "top");

    let mut metas = BTreeMap::new();
    for (drv, name) in [(&fetch1, "src-1"), (&fetch2, "src-2")] {
        let mut m = make_meta(drv, name, &[]);
        m.is_fod = true;
        metas.insert(drv.clone(), m);
        backend.set_attempts(drv, vec![SimAttemptBehavior::ok(3).with_mem_mib(64)]);
    }
    for (drv, name) in [(&triv1, "unit-a.service"), (&triv2, "etc-registry")] {
        let mut m = make_meta(drv, name, &[]);
        m.env.insert("preferLocalBuild".into(), "1".into());
        m.env.insert("allowSubstitutes".into(), String::new());
        metas.insert(drv.clone(), m);
        backend.set_attempts(drv, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    }
    for (drv, name) in [(&heavy1, "heavy-1"), (&heavy2, "heavy-2")] {
        metas.insert(drv.clone(), make_meta(drv, name, &[]));
        backend.set_attempts(drv, vec![SimAttemptBehavior::ok(15).with_mem(4)]);
    }
    metas.insert(
        top.clone(),
        make_meta(
            &top,
            "top",
            &[&fetch1, &fetch2, &triv1, &triv2, &heavy1, &heavy2],
        ),
    );
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            fetch1.clone(),
            fetch2.clone(),
            triv1.clone(),
            triv2.clone(),
            heavy1.clone(),
            heavy2.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    for exempt in [&fetch1, &fetch2, &triv1, &triv2] {
        let l = launches.iter().find(|r| &r.drv_path == exempt).unwrap();
        assert!(
            l.launched_at_sec < 1.0,
            "exempt job {exempt} should not stall on warm ARC (launched at {:.2}s)",
            l.launched_at_sec
        );
    }
    for triv in [&triv1, &triv2] {
        let l = launches.iter().find(|r| &r.drv_path == triv).unwrap();
        assert_eq!(l.cores, 1, "trivial build {triv} must run with 1 core");
    }

    let h1 = launches.iter().find(|r| r.drv_path == heavy1).unwrap();
    let h2 = launches.iter().find(|r| r.drv_path == heavy2).unwrap();
    let heavy_gap = (h2.launched_at_sec - h1.launched_at_sec).abs();
    assert!(
        heavy_gap >= 8.9,
        "heavy ARC-backed builds must still respect 9s ARC ramp gap (got {heavy_gap:.2}s)"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_25_tail_phase_fixup_releases_unmaterialized_reserve_but_install_phase_holds_it() {
    // 128 GiB host with 34 GiB available -> E_ram = 27.6 GiB.
    // Job A & Job B each predict ~23 GiB (oversubscribers, inelastic peak 20 GiB * 1.15 margin?
    // Seed calibrated flat 20 GiB base + 0/core -> admit pred = 20 * 1.15 = 23 GiB).
    // Job A uses 2 GiB live RAM (21 GiB unmaterialized reserve):
    //   - During `buildPhase` (6s) and `installPhase` (10s): Job B MUST stay deferred!
    //   - When Job A enters `fixupPhase` at t=16s: unmaterialized reserve drops to 0 ->
    //     admit_budget jumps from 6.6 GiB to 27.6 GiB >= 23 GiB -> Job B launches immediately
    //     while Job A is STILL running its 10s `fixupPhase`!
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(34)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let job_a = make_drv('1', "heavy-a");
    let job_b = make_drv('2', "heavy-b");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(job_a.clone(), make_meta(&job_a, "heavy-a", &[]));
    metas.insert(job_b.clone(), make_meta(&job_b, "heavy-b", &[]));
    metas.insert(top.clone(), make_meta(&top, "top", &[&job_a, &job_b]));

    let mut beh_a = SimAttemptBehavior::ok(26).with_mem(2);
    beh_a.phase_steps = vec![
        (Duration::from_secs(6), "buildPhase".to_owned(), 20.0),
        (Duration::from_secs(10), "installPhase".to_owned(), 60.0),
        (Duration::from_secs(10), "fixupPhase".to_owned(), 62.0),
    ];
    backend.set_attempts(&job_a, vec![beh_a]);
    backend.set_attempts(&job_b, vec![SimAttemptBehavior::ok(5).with_mem(2)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);

    let (_dir, store) = temp_store();
    // Seed heavy-a with longer wall so it launches first, both with 20 GiB flat base -> 23 GiB admit.
    seed_calibrated_profile(&store, "heavy-a", 600.0, 20, 0, 20);
    seed_calibrated_profile(&store, "heavy-b", 300.0, 20, 0, 20);

    // Cap heavy-a to 16 cores so 12 compute cores remain free; job B is blocked strictly by
    // unmaterialized RAM headroom during buildPhase/installPhase and unblocks on fixupPhase.
    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pkg_key: Some("heavy-a".into()),
                ..Default::default()
            },
            max_cores: Some(CoreSpec::Absolute(16)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![job_a.clone(), job_b.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let launch_a = launches.iter().find(|l| l.drv_path == job_a).unwrap();
    let launch_b = launches.iter().find(|l| l.drv_path == job_b).unwrap();
    assert!(launch_a.launched_at_sec < 0.5);
    // Must stay blocked through buildPhase (0..6s) AND installPhase (6..16s), then unblock
    // during fixupPhase (16..26s) BEFORE job A exits at t=26s!
    assert!(
        launch_b.launched_at_sec >= 15.8 && launch_b.launched_at_sec < 20.0,
        "expected job B to stay blocked during installPhase and launch on fixupPhase (~16s), got {:.2}s",
        launch_b.launched_at_sec
    );
    assert_eq!(
        launch_b.active_at_launch, 1,
        "job B should overlap with job A's fixupPhase"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_26_cuda_compiler_vs_runtime_wrapper_and_calibrated_cuda_solo_cores() {
    // 128 GiB host with 90 GiB avail -> E_ram = 83.6 GiB:
    // - Calibrated `BuildKind::Cuda` (4 GiB + 2.2 GiB/c -> 74.4 GiB at 32c <= 83.6 GiB) lets a
    //   solo CUDA compiler build saturate all 32 cores.
    // - CUDA runtime-only wrapper (`cuda_cudart` without `cuda_nvcc`) gets `BuildKind::Standard`
    //   instead of `BuildKind::Cuda` while preserving `+cuda` pkg_key identity in SQLite.
    let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(90)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let cuda_core = make_drv('1', "onnxruntime");
    let cuda_py = make_drv('2', "python3.13-onnxruntime");

    let mut metas = BTreeMap::new();
    let mut core_meta = make_meta(&cuda_core, "onnxruntime", &[]);
    core_meta.input_drvs.insert(
        DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-cuda_nvcc-12.8.drv"),
        vec!["out".into()],
    );
    core_meta.accelerator = Accelerator::Cuda;
    metas.insert(cuda_core.clone(), core_meta);

    let mut py_meta = make_meta(&cuda_py, "onnxruntime", &[&cuda_core]);
    py_meta.name = "python3.13-onnxruntime-1.0".into();
    py_meta.input_drvs.insert(
        DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-cuda_cudart-12.8.drv"),
        vec!["out".into()],
    );
    py_meta.accelerator = Accelerator::Cuda;
    metas.insert(cuda_py.clone(), py_meta);

    backend.set_attempts(&cuda_core, vec![SimAttemptBehavior::ok(5).with_mem(20)]);
    backend.set_attempts(&cuda_py, vec![SimAttemptBehavior::ok(3).with_mem(1)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![cuda_core.clone(), cuda_py.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&cuda_py, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let core_launch = launches.iter().find(|l| l.drv_path == cuda_core).unwrap();
    assert_eq!(
        core_launch.cores, 32,
        "calibrated BuildKind::Cuda (4G + 2.2G/c) should allow solo 32c on 83.6 GiB E_ram"
    );
    let py_launch = launches.iter().find(|l| l.drv_path == cuda_py).unwrap();
    assert_eq!(py_launch.cores, 32);

    // Verify both packages recorded distinct `+cuda` pkg_keys in SQLite.
    let store = engine.into_store();
    assert!(
        store
            .get_pkg_profile(&PkgKey::from("onnxruntime+cuda"))
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_pkg_profile(&PkgKey::from("python3-onnxruntime+cuda"))
            .unwrap()
            .is_some()
    );
}

// --- v0.3.0 Smart Core Allocation & Makespan Regression Simulations ---

fn make_host_snapshot(threads: u16, total_gib: u64, avail_gib: u64) -> SystemSnapshot {
    SystemSnapshot {
        timestamp_unix: 1_750_000_000,
        mem: MemInfo {
            mem_total_bytes: total_gib * GIB,
            mem_available_bytes: avail_gib * GIB,
            swap: SwapInfo {
                disk_total_bytes: total_gib * GIB,
                disk_used_bytes: 0,
                zswap_enabled: true,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: Some(PsiMetric::default()),
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.03),
        non_build_busy_cores: None,
        zfs_arc: None,
        loadavg_1m: 0.5,
        host_threads: threads,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    }
}

fn make_lightweight_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.builder = "builtin:buildenv".to_owned();
    m
}

fn make_wheel_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath], cuda: bool) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.env.insert("format".into(), "wheel".into());
    if cuda {
        m.input_drvs.insert(
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-cuda_cudart-12.8.drv"),
            vec!["out".into()],
        );
        m.accelerator = Accelerator::Cuda;
    }
    m
}

fn make_big_parallel_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.required_system_features.push("big-parallel".into());
    m
}

fn make_cuda_compiler_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.input_drvs.insert(
        DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-cuda_nvcc-12.8.drv"),
        vec!["out".into()],
    );
    m.accelerator = Accelerator::Cuda;
    m
}

fn make_parallel_tooling_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.env.insert("enableParallelBuilding".into(), "1".into());
    m
}

fn completion_time(completions: &[(DrvPath, u8, f64)], drv: &DrvPath) -> f64 {
    completions
        .iter()
        .rev()
        .find(|(d, _, _)| d == drv)
        .map(|(_, _, t)| *t)
        .expect("expected completion record")
}

#[tokio::test(start_paused = true)]
async fn sim_27_mixed_heavy_lightweight_single_core_and_short_peers_beats_fragmentation() {
    // 32T / 128 GiB mixed wave: 2 heavy BigParallel C++ builds + 8 sub-second Lightweight wrappers
    // + 6 SingleCore Python wheels (including a `+cuda` wheel) + 4 short parallel peers.
    // Core-dependent scaling proves Lightweight runs in the 0c fast lane, wheels stay at 1c, heavy
    // builds get high core counts (>= 10c each), and makespan strongly beats naive fragmentation.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let mut metas = BTreeMap::new();
    let mut all_deps = Vec::new();

    let heavy1 = make_drv_idx(1, "cpp-heavy-1");
    let heavy2 = make_drv_idx(2, "cpp-heavy-2");
    for (drv, name) in [(&heavy1, "cpp-heavy-1"), (&heavy2, "cpp-heavy-2")] {
        metas.insert(drv.clone(), make_big_parallel_meta(drv, name, &[]));
        backend.set_attempts(
            drv,
            vec![SimAttemptBehavior::ok(1).with_scaling(20.0, 1400.0, None, 2048)],
        );
        all_deps.push(drv.clone());
    }

    let mut lw_drvs = Vec::new();
    for i in 0..8 {
        let d = make_drv_idx(10 + i, &format!("wrapper-{i}"));
        let mut m = make_lightweight_meta(&d, &format!("wrapper-{i}"), &[]);
        if i % 2 == 1 {
            m.builder.clear();
            m.env.insert("preferLocalBuild".into(), "1".into());
            m.env.insert("allowSubstitutes".into(), String::new());
        }
        metas.insert(d.clone(), m);
        backend.set_attempts(
            &d,
            vec![SimAttemptBehavior::ok(1).with_scaling(0.5, 0.0, Some(1), 32)],
        );
        lw_drvs.push(d.clone());
        all_deps.push(d);
    }

    let mut wheel_drvs = Vec::new();
    for i in 0..6 {
        let d = make_drv_idx(30 + i, &format!("py-wheel-{i}"));
        metas.insert(
            d.clone(),
            make_wheel_meta(&d, &format!("py-wheel-{i}"), &[], i == 0),
        );
        backend.set_attempts(
            &d,
            vec![SimAttemptBehavior::ok(1).with_scaling(15.0, 0.0, Some(1), 192)],
        );
        wheel_drvs.push(d.clone());
        all_deps.push(d);
    }

    let mut short_drvs = Vec::new();
    for i in 0..4 {
        let d = make_drv_idx(50 + i, &format!("short-par-{i}"));
        metas.insert(d.clone(), make_meta(&d, &format!("short-par-{i}"), &[]));
        backend.set_attempts(
            &d,
            vec![SimAttemptBehavior::ok(1).with_scaling(4.0, 24.0, None, 256)],
        );
        short_drvs.push(d.clone());
        all_deps.push(d);
    }

    let top = make_drv_idx(99, "system-top");
    let dep_refs: Vec<&DrvPath> = all_deps.iter().collect();
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "system-top", &dep_refs),
    );
    backend.set_attempts(
        &top,
        vec![SimAttemptBehavior::ok(1).with_scaling(0.2, 0.0, Some(1), 32)],
    );

    let mut to_build = all_deps.clone();
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 21);

    let launches = backend.launches();
    let completions = backend.completions();

    // Lightweight wrappers run in 0c fast lane at 1c concurrently at t=0 without waiting.
    let lw_at_t0 = lw_drvs
        .iter()
        .filter(|d| {
            launches
                .iter()
                .find(|l| &l.drv_path == *d)
                .is_some_and(|l| l.cores == 1 && l.launched_at_sec < 0.5)
        })
        .count();
    assert_eq!(
        lw_at_t0, 4,
        "4 Lightweight wrappers should saturate lightweight_cap=4 immediately at t=0"
    );
    for lw in &lw_drvs {
        let l = launches.iter().find(|r| &r.drv_path == lw).unwrap();
        assert_eq!(l.cores, 1, "Lightweight wrapper must run at 1c");
        assert!(
            completion_time(&completions, lw) < 5.0,
            "Lightweight wrapper {lw} stalled unexpectedly (finished at {:.2}s)",
            completion_time(&completions, lw)
        );
    }

    // All SingleCore Python wheels (including `+cuda` wheel-0) must receive 1c.
    for w in &wheel_drvs {
        let l = launches.iter().find(|r| &r.drv_path == w).unwrap();
        assert_eq!(l.cores, 1, "SingleCore wheel {w} must run at 1c");
    }

    // Both heavy C++ builds must concentrate high core counts (>= 10c each, never starved).
    let h1 = launches.iter().find(|l| l.drv_path == heavy1).unwrap();
    let h2 = launches.iter().find(|l| l.drv_path == heavy2).unwrap();
    assert!(
        h1.cores >= 10 && h2.cores >= 10,
        "heavy builds must get >= 10c each on 32T (got h1={}c, h2={}c)",
        h1.cores,
        h2.cores
    );

    // Naive uniform 8-way fragmentation (`~3..4c` per heavy build) takes `20 + 1400/4 = 370s+`.
    // Smart batch allocation finishes the entire 21-job wave in < 220s!
    let naive_fragmented_wall = 20.0 + 1400.0 / 4.0;
    assert!(
        res.elapsed_sec < 220.0 && res.elapsed_sec < 0.65 * naive_fragmented_wall,
        "expected makespan < 220s (vs naive fragmented {naive_fragmented_wall:.0}s), got {:.1}s",
        res.elapsed_sec
    );
}

#[tokio::test(start_paused = true)]
async fn sim_28_residual_1core_scrap_trap_holds_cores_for_heavy_and_backfills_small() {
    // 32T (`B_green=30`, `min_par=7`): two active heavy builds hold 29/30 cores while a 2s
    // SingleCore opener finishes and frees 1 core. The next heavy C++ build MUST wait for
    // `min_parallel_cores = 7` (never launching at 1c!) while a 1c wheel backfills immediately.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let active_a = make_drv('1', "active-a");
    let active_b = make_drv('2', "active-b");
    let opener = make_drv('3', "opener-1c");
    let heavy_wait = make_drv('4', "heavy-waiting");
    let backfill_wheel = make_drv('5', "backfill-wheel");
    let top = make_drv('6', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        active_a.clone(),
        make_big_parallel_meta(&active_a, "active-a", &[]),
    );
    metas.insert(
        active_b.clone(),
        make_big_parallel_meta(&active_b, "active-b", &[]),
    );
    metas.insert(
        opener.clone(),
        make_wheel_meta(&opener, "opener-1c", &[], false),
    );
    metas.insert(
        heavy_wait.clone(),
        make_big_parallel_meta(&heavy_wait, "heavy-waiting", &[&opener]),
    );
    metas.insert(
        backfill_wheel.clone(),
        make_wheel_meta(&backfill_wheel, "backfill-wheel", &[&opener], false),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(
            &top,
            "top",
            &[&active_a, &active_b, &heavy_wait, &backfill_wheel],
        ),
    );

    backend.set_attempts(&active_a, vec![SimAttemptBehavior::ok(40).with_mem(2)]);
    backend.set_attempts(&active_b, vec![SimAttemptBehavior::ok(50).with_mem(2)]);
    backend.set_attempts(&opener, vec![SimAttemptBehavior::ok(2).with_mem_mib(128)]);
    backend.set_attempts(
        &heavy_wait,
        vec![SimAttemptBehavior::ok(1).with_scaling(15.0, 700.0, None, 2048)],
    );
    backend.set_attempts(
        &backfill_wheel,
        vec![SimAttemptBehavior::ok(8).with_mem_mib(128)],
    );
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("active-a".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(15)),
                max_cores: Some(CoreSpec::Absolute(15)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("active-b".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(14)),
                max_cores: Some(CoreSpec::Absolute(14)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            active_a.clone(),
            active_b.clone(),
            opener.clone(),
            heavy_wait.clone(),
            backfill_wheel.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();

    let bf = launches
        .iter()
        .find(|l| l.drv_path == backfill_wheel)
        .unwrap();
    assert_eq!(bf.cores, 1);
    assert!(
        bf.launched_at_sec >= 1.8 && bf.launched_at_sec < 3.5,
        "1c wheel should backfill immediately into freed 1c scrap at ~2s, launched at {:.2}s",
        bf.launched_at_sec
    );
    assert_eq!(
        bf.active_at_launch, 2,
        "backfill wheel must run concurrently alongside active_a and active_b"
    );

    let hw = launches.iter().find(|l| l.drv_path == heavy_wait).unwrap();
    assert!(
        hw.cores >= 7,
        "heavy-waiting must NEVER launch in 1c scrap (must wait for >= 7c), got {}c",
        hw.cores
    );
    assert!(
        hw.launched_at_sec >= 39.5,
        "heavy-waiting must hold until active-a frees cores at 40s, launched at {:.2}s",
        hw.launched_at_sec
    );
}

async fn run_heavy_tailed_suite_case(
    threads: u16,
    total_gib: u64,
    avail_gib: u64,
    log_only: bool,
) -> (f64, Vec<LaunchRecord>, Store) {
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(
        threads, total_gib, avail_gib,
    )));
    if log_only {
        probe.set_cgroup_attribution(false);
    }
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
    if log_only {
        backend.set_daemon_config(DaemonConfig {
            use_cgroups: Some(false),
            cgroups_experimental_enabled: Some(false),
            auto_allocate_uids: true,
            build_users_group: Some("nixbld".to_owned()),
            static_build_users: None,
            cores: 0,
            max_jobs: Some(1),
            has_remote_builders: false,
        });
    }

    let make_beh = |serial: f64, par: f64, max_u: Option<u16>, mib: u64| {
        let b = SimAttemptBehavior::ok(1).with_scaling(serial, par, max_u, mib);
        if log_only { b.with_log_only() } else { b }
    };

    let mut metas = BTreeMap::new();
    let mut deps = Vec::new();

    let cuda = make_drv_idx(1, "cuda-core");
    metas.insert(
        cuda.clone(),
        make_cuda_compiler_meta(&cuda, "cuda-core", &[]),
    );
    backend.set_attempts(&cuda, vec![make_beh(30.0, 1200.0, None, 2048)]);
    deps.push(cuda.clone());

    for (idx, name) in [(2, "big-cpp-a"), (3, "big-cpp-b")] {
        let d = make_drv_idx(idx, name);
        metas.insert(d.clone(), make_big_parallel_meta(&d, name, &[]));
        backend.set_attempts(&d, vec![make_beh(15.0, 720.0, None, 1024)]);
        deps.push(d);
    }

    for i in 0..3 {
        let name = format!("cmake-lib-{i}");
        let d = make_drv_idx(10 + i, &name);
        metas.insert(d.clone(), make_parallel_tooling_meta(&d, &name, &[]));
        backend.set_attempts(&d, vec![make_beh(6.0, 140.0, None, 512)]);
        deps.push(d);
    }

    for i in 0..3 {
        let name = format!("std-pkg-{i}");
        let d = make_drv_idx(20 + i, &name);
        metas.insert(d.clone(), make_meta(&d, &name, &[]));
        backend.set_attempts(&d, vec![make_beh(5.0, 40.0, None, 256)]);
        deps.push(d);
    }

    for i in 0..4 {
        let name = format!("wheel-pkg-{i}");
        let d = make_drv_idx(30 + i, &name);
        metas.insert(d.clone(), make_wheel_meta(&d, &name, &[], false));
        backend.set_attempts(&d, vec![make_beh(10.0, 0.0, Some(1), 128)]);
        deps.push(d);
    }

    for i in 0..4 {
        let name = format!("lw-wrap-{i}");
        let d = make_drv_idx(40 + i, &name);
        metas.insert(d.clone(), make_lightweight_meta(&d, &name, &[]));
        backend.set_attempts(&d, vec![make_beh(0.4, 0.0, Some(1), 32)]);
        deps.push(d);
    }

    let top = make_drv_idx(99, "suite-top");
    let dep_refs: Vec<&DrvPath> = deps.iter().collect();
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "suite-top", &dep_refs),
    );
    backend.set_attempts(&top, vec![make_beh(0.2, 0.0, Some(1), 32)]);

    let mut to_build = deps;
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#build-host",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );
    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 18);

    (res.elapsed_sec, backend.launches(), engine.into_store())
}

#[tokio::test(start_paused = true)]
async fn sim_29_multi_host_heavy_tailed_makespan_suite_cgroup_and_log_only() {
    // Runs the heavy-tailed mixed DAG across 8T/16G, 32T/128G, and 64T/256G in both
    // `cgroup_v2` and `log_only` regimes: verifies zero 1c heavy parallel launches,
    // zero false Serial demotions in `log_only`, and strong multi-host makespan scaling.
    for log_only in [false, true] {
        let (t_8, l_8, s_8) = run_heavy_tailed_suite_case(8, 16, 13, log_only).await;
        let (t_32, l_32, s_32) = run_heavy_tailed_suite_case(32, 128, 100, log_only).await;
        let (t_64, l_64, s_64) = run_heavy_tailed_suite_case(64, 256, 210, log_only).await;

        for (label, launches, store) in [
            ("8T/16G", &l_8, &s_8),
            ("32T/128G", &l_32, &s_32),
            ("64T/256G", &l_64, &s_64),
        ] {
            for l in launches {
                let name = l.drv_path.drv_name();
                if name.contains("cuda-core")
                    || name.contains("big-cpp-")
                    || name.contains("cmake-lib-")
                {
                    assert!(
                        l.cores >= 2,
                        "zero 1c heavy parallel launches allowed on {label} (log_only={log_only}): {name} got {}c",
                        l.cores
                    );
                }
                if name.contains("wheel-pkg-") || name.contains("lw-wrap-") {
                    assert_eq!(l.cores, 1, "{name} must run at 1c on {label}");
                }
            }

            if log_only {
                let profiles = store.list_all_pkg_profiles().unwrap();
                assert!(
                    profiles
                        .iter()
                        .all(|p| p.observed_mode != Some(ScheduleMode::Serial)),
                    "log_only mode must never falsely demote builds to empirical Serial on {label}"
                );
            }
        }

        // Total CPU work is ~3260 core-sec across all 18 jobs:
        // 8T (pool 7) ~500s, 32T (pool 28) ~130-165s, 64T (pool 60) ~75-110s.
        assert!(
            t_32 < 0.45 * t_8,
            "expected 32T makespan ({t_32:.1}s) << 0.45 * 8T ({t_8:.1}s) (log_only={log_only})"
        );
        assert!(
            t_64 < t_32,
            "expected 64T makespan ({t_64:.1}s) < 32T ({t_32:.1}s) (log_only={log_only})"
        );
        assert!(
            t_32 < 210.0,
            "expected high 32T utilization (< 210s makespan), got {t_32:.1}s (log_only={log_only})"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sim_30_exclusive_pgo_drain_blocks_lightweight_fast_lane() {
    // Exclusive PGO drain barrier must block Lightweight fast-lane builds both while siblings
    // drain AND while the Exclusive build runs.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let dep = make_drv('1', "dep");
    let sibling = make_drv('2', "sibling");
    let firefox = make_drv('3', "firefox-unwrapped");
    let lw1 = make_drv('4', "lw-post-dep-1");
    let lw2 = make_drv('5', "lw-post-dep-2");
    let top = make_drv('6', "top");

    let mut metas = BTreeMap::new();
    metas.insert(dep.clone(), make_meta(&dep, "dep", &[]));
    metas.insert(sibling.clone(), make_meta(&sibling, "sibling", &[]));
    let mut ff_meta = make_meta(&firefox, "firefox-unwrapped", &[&dep]);
    ff_meta
        .env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(firefox.clone(), ff_meta);
    metas.insert(
        lw1.clone(),
        make_lightweight_meta(&lw1, "lw-post-dep-1", &[&dep]),
    );
    metas.insert(
        lw2.clone(),
        make_lightweight_meta(&lw2, "lw-post-dep-2", &[&dep]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&firefox, &sibling, &lw1, &lw2]),
    );

    backend.set_attempts(&dep, vec![SimAttemptBehavior::ok(2).with_mem(1)]);
    backend.set_attempts(&sibling, vec![SimAttemptBehavior::ok(6).with_mem(1)]);
    backend.set_attempts(&firefox, vec![SimAttemptBehavior::ok(5).with_mem(4)]);
    backend.set_attempts(&lw1, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&lw2, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            dep,
            sibling,
            firefox.clone(),
            lw1.clone(),
            lw2.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let completions = backend.completions();

    let ff = launches.iter().find(|l| l.drv_path == firefox).unwrap();
    let ff_done = completion_time(&completions, &firefox);
    assert_eq!(ff.mode, ScheduleMode::Exclusive);
    assert_eq!(ff.active_at_launch, 0);
    assert_eq!(ff.cores, 32);

    for lw in [&lw1, &lw2] {
        let l = launches.iter().find(|r| &r.drv_path == lw).unwrap();
        assert!(
            l.launched_at_sec >= ff_done - 0.1,
            "Lightweight {lw} must stay blocked during Exclusive drain & execution (launched {:.2}s, ff done {:.2}s)",
            l.launched_at_sec,
            ff_done
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sim_31_yellow_band_blocks_heavy_co_scheduling_while_allowing_lightweight_and_small() {
    // Under Yellow pressure (PSI memory some_avg10 = 15.0 with ample RAM headroom):
    // - Two heavy CUDA builds MUST NOT co-schedule (second starts only after first completes).
    // - Lightweight wrappers bypass YellowPacing and launch immediately at t=0.
    // - Small non-heavy Standard builds can still launch after the 10s YellowPacing window.
    let mut snap = make_host_snapshot(32, 128, 96);
    snap.psi_memory.some_avg10 = 15.0;
    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let heavy1 = make_drv('1', "cuda-a");
    let heavy2 = make_drv('2', "cuda-b");
    let small = make_drv('3', "small-std");
    let lw1 = make_drv('4', "lw-1");
    let lw2 = make_drv('5', "lw-2");
    let top = make_drv('6', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        heavy1.clone(),
        make_cuda_compiler_meta(&heavy1, "cuda-a", &[]),
    );
    metas.insert(
        heavy2.clone(),
        make_cuda_compiler_meta(&heavy2, "cuda-b", &[]),
    );
    metas.insert(small.clone(), make_meta(&small, "small-std", &[]));
    metas.insert(lw1.clone(), make_lightweight_meta(&lw1, "lw-1", &[]));
    metas.insert(lw2.clone(), make_lightweight_meta(&lw2, "lw-2", &[]));
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&heavy1, &heavy2, &small, &lw1, &lw2]),
    );

    backend.set_attempts(&heavy1, vec![SimAttemptBehavior::ok(15).with_mem(10)]);
    backend.set_attempts(&heavy2, vec![SimAttemptBehavior::ok(15).with_mem(10)]);
    backend.set_attempts(&small, vec![SimAttemptBehavior::ok(3).with_mem(1)]);
    backend.set_attempts(&lw1, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&lw2, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("cuda-a".into()),
                    ..Default::default()
                },
                max_cores: Some(CoreSpec::Absolute(10)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("cuda-b".into()),
                    ..Default::default()
                },
                max_cores: Some(CoreSpec::Absolute(10)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            heavy1.clone(),
            heavy2.clone(),
            small.clone(),
            lw1.clone(),
            lw2.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let completions = backend.completions();

    for lw in [&lw1, &lw2] {
        let l = launches.iter().find(|r| &r.drv_path == lw).unwrap();
        assert!(
            l.launched_at_sec < 0.5,
            "Lightweight {lw} must bypass YellowPacing (launched at {:.2}s)",
            l.launched_at_sec
        );
    }

    let mut heavies = [
        launches.iter().find(|l| l.drv_path == heavy1).unwrap(),
        launches.iter().find(|l| l.drv_path == heavy2).unwrap(),
    ];
    heavies.sort_by(|a, b| a.launched_at_sec.total_cmp(&b.launched_at_sec));
    let first_done = completion_time(&completions, &heavies[0].drv_path);
    assert!(
        heavies[1].launched_at_sec >= first_done - 0.1,
        "Yellow must block co-scheduling two heavy builds (first done {first_done:.2}s, second started {:.2}s)",
        heavies[1].launched_at_sec
    );

    let sm = launches.iter().find(|l| l.drv_path == small).unwrap();
    assert!(
        sm.launched_at_sec >= 9.5 && sm.launched_at_sec < first_done,
        "non-heavy peer should still launch after 10s YellowPacing while first heavy runs (launched {:.2}s, first done {first_done:.2}s)",
        sm.launched_at_sec
    );
}

#[tokio::test(start_paused = true)]
async fn sim_32_ram_blocked_skipping_and_reserved_giant_drain_at_min_parallel_cores() {
    // 32T / 64 GiB host with 30 GiB avail (`E_ram = 26.16 GiB`):
    // - `holder` (8c, seeded 10 GiB flat -> 11.5 GiB admit, live 2 GiB) leaves 20c >= 7c free
    //   and 16.66 GiB admit budget.
    // - `giant-cuda` needs 22.3 GiB at `min_parallel_cores = 7` (> 16.66 GiB, <= 26.16 GiB).
    // - `small-1` skips past RAM-blocked `giant-cuda` immediately without stalling.
    // - After `giant_wait_sec = 4s`, `ReservedGiant` arms at `min_parallel_cores = 7` RAM,
    //   blocking `small-2` and `lw-after` until `holder` finishes, then `giant-cuda` launches >= 7c!
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 64, 30)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let holder = make_drv('1', "mem-holder");
    let gate = make_drv('2', "gate-lw");
    let giant = make_drv('3', "giant-cuda");
    let small1 = make_drv('4', "small-peer-1");
    let small2 = make_drv('5', "small-peer-2");
    let lw_after = make_drv('6', "lw-after");
    let top = make_drv('7', "top");

    let mut metas = BTreeMap::new();
    metas.insert(holder.clone(), make_meta(&holder, "mem-holder", &[]));
    metas.insert(gate.clone(), make_lightweight_meta(&gate, "gate-lw", &[]));
    metas.insert(
        giant.clone(),
        make_cuda_compiler_meta(&giant, "giant-cuda", &[&gate]),
    );
    metas.insert(small1.clone(), make_meta(&small1, "small-peer-1", &[&gate]));
    metas.insert(
        small2.clone(),
        make_meta(&small2, "small-peer-2", &[&small1]),
    );
    metas.insert(
        lw_after.clone(),
        make_lightweight_meta(&lw_after, "lw-after", &[&small1]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&holder, &giant, &small2, &lw_after]),
    );

    backend.set_attempts(&holder, vec![SimAttemptBehavior::ok(14).with_mem(2)]);
    backend.set_attempts(&gate, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&giant, vec![SimAttemptBehavior::ok(5).with_mem(8)]);
    backend.set_attempts(&small1, vec![SimAttemptBehavior::ok(6).with_mem(1)]);
    backend.set_attempts(&small2, vec![SimAttemptBehavior::ok(2).with_mem(1)]);
    backend.set_attempts(&lw_after, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("mem-holder".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(8)),
            max_cores: Some(CoreSpec::Absolute(8)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    seed_calibrated_profile(&store, "mem-holder", 120.0, 10, 0, 10);

    let (ui, events) = RecordingUi::new();
    let mut cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    cfg.giant_wait_sec = 4.0;
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            holder.clone(),
            gate,
            giant.clone(),
            small1.clone(),
            small2.clone(),
            lw_after.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();

    let s1 = launches.iter().find(|l| l.drv_path == small1).unwrap();
    assert!(
        s1.launched_at_sec >= 0.9 && s1.launched_at_sec < 2.5,
        "small-peer-1 must skip past RAM-blocked giant-cuda immediately at ~1s (launched {:.2}s)",
        s1.launched_at_sec
    );

    let saw_reserved = events.lock().unwrap().iter().any(|e| {
        matches!(
            e,
            UiEvent::DrainStateChanged {
                target: DrainTarget::ReservedGiant(d)
            } if d == &giant
        )
    });
    assert!(
        saw_reserved,
        "expected ReservedGiant drain to arm for RAM-blocked giant-cuda"
    );

    let g = launches.iter().find(|l| l.drv_path == giant).unwrap();
    assert!(
        g.cores >= 7,
        "giant-cuda must launch cleanly at >= min_parallel_cores (7c), never crippled, got {}c",
        g.cores
    );
    assert!(
        g.launched_at_sec >= 13.8,
        "giant-cuda must wait for holder to drain RAM (launched {:.2}s)",
        g.launched_at_sec
    );

    // Once ReservedGiant armed at ~5s (before small1 ended at ~7s), small2 and lw_after stay
    // blocked until giant launches!
    for held in [&small2, &lw_after] {
        let l = launches.iter().find(|r| &r.drv_path == held).unwrap();
        assert!(
            l.launched_at_sec >= g.launched_at_sec - 0.1,
            "held peer {held} must not jump ahead of ReservedGiant (launched {:.2}s vs giant {:.2}s)",
            l.launched_at_sec,
            g.launched_at_sec
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sim_33_stateless_fixup_phase_releases_cores_and_install_check_phase_restores_footprint() {
    // 32T (`B_green=30`):
    // - `job-a` holds 24c in `buildPhase` (0..6s), drops to 1c footprint on `fixupPhase` (6..10s),
    //   and automatically restores to 24c on `installCheckPhase` (10..20s).
    // - `job-c` (8c) stays blocked during `buildPhase` (6c free < 8c), launches immediately at t=6s
    //   on `fixupPhase`!
    // - `job-d` (4c, unlocked at t=11s during `installCheckPhase`) stays blocked while `24 + 8 > 30`,
    //   launching only after `job-c` finishes at t=18s — proving footprint restoration!
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let job_a = make_drv('1', "job-a");
    let job_c = make_drv('2', "job-c");
    let gate_d = make_drv('3', "gate-d");
    let job_d = make_drv('4', "job-d");
    let top = make_drv('5', "top");

    let mut metas = BTreeMap::new();
    metas.insert(job_a.clone(), make_big_parallel_meta(&job_a, "job-a", &[]));
    metas.insert(job_c.clone(), make_meta(&job_c, "job-c", &[]));
    metas.insert(
        gate_d.clone(),
        make_lightweight_meta(&gate_d, "gate-d", &[]),
    );
    metas.insert(job_d.clone(), make_meta(&job_d, "job-d", &[&gate_d]));
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&job_a, &job_c, &job_d]),
    );

    let mut beh_a = SimAttemptBehavior::ok(20).with_mem(2);
    beh_a.phase_steps = vec![
        (Duration::from_secs(6), "buildPhase".to_owned(), 80.0),
        (Duration::from_secs(4), "fixupPhase".to_owned(), 82.0),
        (
            Duration::from_secs(10),
            "installCheckPhase".to_owned(),
            160.0,
        ),
    ];
    backend.set_attempts(&job_a, vec![beh_a]);
    backend.set_attempts(&job_c, vec![SimAttemptBehavior::ok(12).with_mem(1)]);
    backend.set_attempts(&gate_d, vec![SimAttemptBehavior::ok(11).with_mem_mib(32)]);
    backend.set_attempts(&job_d, vec![SimAttemptBehavior::ok(3).with_mem(1)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("job-a".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(24)),
                max_cores: Some(CoreSpec::Absolute(24)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("job-c".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(8)),
                max_cores: Some(CoreSpec::Absolute(8)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("job-d".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(4)),
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            job_a.clone(),
            job_c.clone(),
            gate_d,
            job_d.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();

    let lc = launches.iter().find(|l| l.drv_path == job_c).unwrap();
    assert!(
        lc.launched_at_sec >= 5.8 && lc.launched_at_sec < 7.5,
        "job-c must launch immediately when job-a enters fixupPhase at 6s, launched at {:.2}s",
        lc.launched_at_sec
    );
    assert_eq!(lc.cores, 8);

    let ld = launches.iter().find(|l| l.drv_path == job_d).unwrap();
    assert!(
        ld.launched_at_sec >= 17.8,
        "job-d must stay blocked during installCheckPhase (10..20s) until job-c ends at 18s, launched at {:.2}s",
        ld.launched_at_sec
    );
}

#[tokio::test(start_paused = true)]
async fn sim_34_oom_retry_halves_cores_and_clean_streak_decays_cap() {
    // Run 1: kernel OOM at 16c -> solo retry halves to 8c and succeeds (`last_oom_cores = 16`).
    // Run 2: starts capped at 8c despite 32c solo host.
    // Runs 3..8: accumulate 7 total clean passes out of 8 samples (`oom_rate = 0.125 < 0.15`,
    //   `consecutive_clean_passes >= 3`), decaying the OOM cap cleanly.
    // Run 9: expands back to full 32c solo!
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    // Run 1: OOM at 16c -> retry at 8c.
    {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        let pkg = make_drv_idx(1, "oom-recover");
        let mut metas = BTreeMap::new();
        metas.insert(
            pkg.clone(),
            make_big_parallel_meta(&pkg, "oom-recover", &[]),
        );

        let mut oom_fail = SimAttemptBehavior::ok(3).with_mem(24);
        oom_fail.exit_code = 1;
        oom_fail.succeeded = false;
        oom_fail.trigger_kernel_oom = true;
        backend.set_attempts(
            &pkg,
            vec![
                oom_fail,
                SimAttemptBehavior::ok(4).with_scaling(2.0, 64.0, None, 4096),
            ],
        );

        let policy = PolicyConfig {
            budgets: BudgetsConfig {
                solo_cores: Some(CoreSpec::Absolute(16)),
                ..Default::default()
            },
            ..Default::default()
        };
        let store = Store::open(&db_path).unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );
        let plan = DryRunPlan {
            to_build: vec![pkg.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&pkg, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);
        let launches = backend.launches();
        assert_eq!(launches.len(), 2);
        assert_eq!(launches[0].cores, 16);
        assert_eq!(launches[1].cores, 8);
    }

    // Runs 2..=8: clean passes while capped at 8c until `oom_rate < 0.15` & `clean_streak >= 3`.
    for run_idx in 2..=8usize {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        let pkg = make_drv_idx(run_idx, "oom-recover");
        let mut metas = BTreeMap::new();
        metas.insert(
            pkg.clone(),
            make_big_parallel_meta(&pkg, "oom-recover", &[]),
        );
        // Strictly increasing virtual duration ensures monotonic `finished_at` across paused runs.
        let run_par = 160.0 + (run_idx as f64) * 16.0;
        backend.set_attempts(
            &pkg,
            vec![SimAttemptBehavior::ok(4).with_scaling(5.0, run_par, None, 2048)],
        );

        let store = Store::open(&db_path).unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );
        let plan = DryRunPlan {
            to_build: vec![pkg.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&pkg, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);
        let launch = &backend.launches()[0];
        if run_idx == 2 {
            assert_eq!(
                launch.cores, 8,
                "immediate follow-up run must still enforce halved 8c OOM cap"
            );
        }
    }

    // Run 9: after 7 clean passes out of 8 total samples (`oom_rate = 0.125 < 0.15`), cap decays!
    {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        let pkg = make_drv_idx(9, "oom-recover");
        let mut metas = BTreeMap::new();
        metas.insert(
            pkg.clone(),
            make_big_parallel_meta(&pkg, "oom-recover", &[]),
        );
        backend.set_attempts(
            &pkg,
            vec![SimAttemptBehavior::ok(4).with_scaling(5.0, 200.0, None, 2048)],
        );

        let store = Store::open(&db_path).unwrap();
        let pre_prof = store
            .get_pkg_profile(&PkgKey::from("oom-recover"))
            .unwrap()
            .unwrap();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#workstation",
                ActivateAction::Build,
            ),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );
        let plan = DryRunPlan {
            to_build: vec![pkg.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&pkg, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);
        let launch = &backend.launches()[0];
        assert!(
            launch.cores >= 20,
            "OOM cap must decay after clean streak recovery, expanding well past 8c cap (got {}c, pre_prof={pre_prof:?})",
            launch.cores
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sim_35_host_extremes_4t_8gib_and_128t_512gib_with_mixed_lightweight_and_heavy() {
    // Part A: 4T / 8 GiB extreme (`pool = 4`, `min_par = 2`, `max_jobs = 2`, `lw_cap = 2`).
    {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(4, 8, 6)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

        let mut metas = BTreeMap::new();
        let mut deps = Vec::new();
        for i in 0..2 {
            let d = make_drv_idx(1 + i, &format!("heavy-4t-{i}"));
            metas.insert(
                d.clone(),
                make_big_parallel_meta(&d, &format!("heavy-4t-{i}"), &[]),
            );
            backend.set_attempts(
                &d,
                vec![SimAttemptBehavior::ok(1).with_scaling(4.0, 40.0, None, 512)],
            );
            deps.push(d);
        }
        for i in 0..4 {
            let d = make_drv_idx(10 + i, &format!("lw-4t-{i}"));
            metas.insert(
                d.clone(),
                make_lightweight_meta(&d, &format!("lw-4t-{i}"), &[]),
            );
            backend.set_attempts(&d, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
            deps.push(d);
        }
        let wheel = make_drv_idx(20, "wheel-4t");
        metas.insert(
            wheel.clone(),
            make_wheel_meta(&wheel, "wheel-4t", &[], false),
        );
        backend.set_attempts(&wheel, vec![SimAttemptBehavior::ok(2).with_mem_mib(128)]);
        deps.push(wheel.clone());

        let top = make_drv_idx(99, "top-4t");
        let dep_refs: Vec<&DrvPath> = deps.iter().collect();
        metas.insert(top.clone(), make_meta(&top, "top-4t", &dep_refs));
        backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2).with_mem_mib(256)]);

        let mut to_build = deps;
        to_build.push(top.clone());

        let (_dir, store) = temp_store();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(PolicyConfig::default(), ".#laptop", ActivateAction::Build),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );
        let plan = DryRunPlan {
            to_build,
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&top, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);

        let launches = backend.launches();
        for l in &launches {
            if l.drv_path.drv_name().contains("heavy-4t-") {
                assert!(
                    l.cores >= 2 && l.cores <= 4,
                    "4T heavy build must obey min_par=2..=4, got {}c",
                    l.cores
                );
            }
        }
        let lw_at_t0 = launches
            .iter()
            .filter(|l| l.drv_path.drv_name().contains("lw-4t-") && l.launched_at_sec < 0.5)
            .count();
        assert!(
            lw_at_t0 <= 2,
            "4T/8G lightweight_cap=min(4, max_jobs=2)=2 must bound concurrent lightweight (got {lw_at_t0})"
        );
    }

    // Part B: 128T / 512 GiB extreme (`pool = 124`, `min_par = 10`, `solo = 128`).
    {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(128, 512, 460)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        backend.set_daemon_config(DaemonConfig {
            use_cgroups: Some(true),
            cgroups_experimental_enabled: Some(true),
            auto_allocate_uids: true,
            build_users_group: Some("nixbld".to_owned()),
            static_build_users: None,
            cores: 0,
            max_jobs: Some(1),
            has_remote_builders: false,
        });

        let mut metas = BTreeMap::new();
        let mut deps = Vec::new();
        for i in 0..4 {
            let d = make_drv_idx(1 + i, &format!("heavy-128t-{i}"));
            metas.insert(
                d.clone(),
                make_big_parallel_meta(&d, &format!("heavy-128t-{i}"), &[]),
            );
            backend.set_attempts(
                &d,
                vec![SimAttemptBehavior::ok(1).with_scaling(20.0, 2000.0, None, 2048)],
            );
            deps.push(d);
        }
        for i in 0..6 {
            let d = make_drv_idx(10 + i, &format!("lw-128t-{i}"));
            metas.insert(
                d.clone(),
                make_lightweight_meta(&d, &format!("lw-128t-{i}"), &[]),
            );
            backend.set_attempts(&d, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
            deps.push(d);
        }
        for i in 0..4 {
            let d = make_drv_idx(20 + i, &format!("wheel-128t-{i}"));
            metas.insert(
                d.clone(),
                make_wheel_meta(&d, &format!("wheel-128t-{i}"), &[], false),
            );
            backend.set_attempts(&d, vec![SimAttemptBehavior::ok(4).with_mem_mib(128)]);
            deps.push(d);
        }

        let top = make_drv_idx(99, "top-128t");
        let dep_refs: Vec<&DrvPath> = deps.iter().collect();
        metas.insert(
            top.clone(),
            make_big_parallel_meta(&top, "top-128t", &dep_refs),
        );
        backend.set_attempts(
            &top,
            vec![SimAttemptBehavior::ok(1).with_scaling(5.0, 500.0, None, 1024)],
        );

        let mut to_build = deps;
        to_build.push(top.clone());

        let (_dir, store) = temp_store();
        let (ui, _events) = RecordingUi::new();
        let mut engine = SchedulerEngine::new(
            SchedulerConfig::new(
                PolicyConfig::default(),
                ".#big-server",
                ActivateAction::Build,
            ),
            backend.clone(),
            probe,
            store,
            Box::new(ui),
        );
        let plan = DryRunPlan {
            to_build,
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&top, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);

        let launches = backend.launches();
        for l in &launches {
            if l.drv_path.drv_name().contains("heavy-128t-") {
                assert!(
                    l.cores >= 10,
                    "128T heavy build must obey min_par=10, got {}c",
                    l.cores
                );
            }
            if l.drv_path.drv_name().contains("wheel-128t-") {
                assert_eq!(l.cores, 1);
            }
        }
        let top_launch = launches.iter().find(|l| l.drv_path == top).unwrap();
        assert_eq!(
            top_launch.cores, 128,
            "128T strict solo top must saturate B_solo=128"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sim_36_v2_to_v4_sqlite_auto_upgrade_preserves_samples_and_rebuilds_profiles() {
    // Seeds a Schema v2 SQLite DB (with legacy `pkg_profiles`, `heavy-lib` saturated samples,
    // `legacy-avg-py` unmeasured-peak samples, and an `fod:` sample), verifies
    // `Store::open_read_only` flags `SchemaUpgradeRequired { found: 2, required: 4 }`, upgrades
    // cleanly to Schema v4, avoids falsely capping unmeasured-peak legacy samples, and confirms
    // rebuilt v4 profiles drive live scheduling in `SchedulerEngine`.
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(include_str!("../migrations/0001_init.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0002_trace_and_logs.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 2u32).unwrap();

        // Saturated parallel build at 16c (`cpu = 1520s` over `100s` -> 15.2x >= 0.70 * 16).
        conn.execute(
            "INSERT INTO build_samples (
                 drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, host_mem_total_bytes, host_threads, finished_at
             ) VALUES (
                 '/nix/store/11111111111111111111111111111111-heavy-lib-1.0.drv',
                 'heavy-lib', 'heavy-lib', '1.0',
                 'parallel', 'default', 16,
                 1, 1,
                 100.0, '{\"buildPhase\":95.0}', '{}',
                 1480.0, 40.0, 1450.0,
                 4294967296, 4294967296,
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 137438953472, 32, 1700000100
             )",
            [],
        )
        .unwrap();

        // Non-saturated build at 8c (`cpu = 160s` over `80s` -> 2.0 active cores -> cap = ceil(1.25*2) = 3).
        for idx in 0..3 {
            conn.execute(
                "INSERT INTO build_samples (
                     drv_path, pkg_key, pname, version,
                     assigned_mode, mode_source, assigned_cores,
                     concurrent_jobs_start, concurrent_jobs_max,
                     wall_sec, phase_durations_json, detected_flags_json,
                     cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                     peak_anon_commit_bytes, peak_total_mem_bytes,
                     attribution_source, telemetry_completeness,
                     oom_killed, oom_attribution_source, preempted,
                     exit_code, succeeded, retry_count, flaky_pass,
                     pressure_band_at_start, host_mem_total_bytes, host_threads, finished_at
                 ) VALUES (
                     ?1, 'capped-py', 'capped-py', '1.0',
                     'parallel', 'default', 8,
                     1, 1,
                     80.0, '{\"buildPhase\":75.0}', '{}',
                     150.0, 10.0, 150.0,
                     536870912, 536870912,
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, ?2
                 )",
                rusqlite::params![
                    format!("/nix/store/{idx:032x}-capped-py-1.0.drv"),
                    1_700_000_200 + idx as i64
                ],
            )
            .unwrap();
        }

        // FOD sample must remain in `build_samples` but stay excluded from rebuilt `pkg_profiles`.
        conn.execute(
            "INSERT INTO build_samples (
                 drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, finished_at
             ) VALUES (
                 '/nix/store/ffffffffffffffffffffffffffffffff-src.drv',
                 'fod:src', 'src', '1.0',
                 'fetch', 'heuristic', 1,
                 1, 1,
                 3.0, '{}', '{}',
                 'log_only', 'log_only',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 1700000300
             )",
            [],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO pkg_profiles (pkg_key, sample_count, ewma_wall_sec, updated_at)
             VALUES ('heavy-lib', 1, 100.0, 1700000100), ('capped-py', 3, 80.0, 1700000202)",
            [],
        )
        .unwrap();
    }

    let ro_err = Store::open_read_only(&db_path).err().unwrap();
    assert!(matches!(
        ro_err,
        StoreError::SchemaUpgradeRequired {
            found: 2,
            required: 4,
        }
    ));

    let store = Store::open(&db_path).unwrap();
    assert_eq!(store.schema_version().unwrap(), 4);
    assert!(
        store
            .get_pkg_profile(&PkgKey::from("fod:src"))
            .unwrap()
            .is_none()
    );

    let heavy_prof = store
        .get_pkg_profile(&PkgKey::from("heavy-lib"))
        .unwrap()
        .expect("heavy-lib profile rebuilt");
    assert_eq!(heavy_prof.max_useful_cores, None);
    assert!((heavy_prof.est_wall_sec_at(16) - 100.0).abs() < 1e-6);

    let capped_prof = store
        .get_pkg_profile(&PkgKey::from("capped-py"))
        .unwrap()
        .expect("capped-py profile rebuilt");
    // Migrated v2 samples have `peak_active_cores = None`, so v4 must not infer a false upper cap
    // from whole-build average parallelism.
    assert_eq!(capped_prof.max_useful_cores, None);

    // Verify rebuilt v4 profiles directly govern live core allocation in `SchedulerEngine`.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let d_heavy = make_drv('a', "heavy-lib");
    let d_capped = make_drv('b', "capped-py");
    let top = make_drv('c', "top");
    let mut metas = BTreeMap::new();
    metas.insert(d_heavy.clone(), make_meta(&d_heavy, "heavy-lib", &[]));
    metas.insert(d_capped.clone(), make_meta(&d_capped, "capped-py", &[]));
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&d_heavy, &d_capped]),
    );
    backend.set_attempts(&d_heavy, vec![SimAttemptBehavior::ok(5).with_mem(4)]);
    backend.set_attempts(&d_capped, vec![SimAttemptBehavior::ok(5).with_mem_mib(512)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );
    let plan = DryRunPlan {
        to_build: vec![d_heavy.clone(), d_capped.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(res.outcome, RunOutcome::Succeeded);

    let launches = backend.launches();
    let lh = launches.iter().find(|l| l.drv_path == d_heavy).unwrap();
    let lc = launches.iter().find(|l| l.drv_path == d_capped).unwrap();
    assert!(
        lh.cores >= 20,
        "migrated heavy-lib must scale freely alongside migrated v2 sibling (got {}c)",
        lh.cores
    );
    assert!(
        lc.cores >= 2,
        "migrated v2 sibling without measured peak_active_cores must not be crushed to 1c (got {}c)",
        lc.cores
    );
}

#[tokio::test(start_paused = true)]
async fn sim_37_two_ready_exclusive_builds_higher_cp_second_never_deadlocks() {
    // Regression test for two ready Exclusive builds where a higher-CP second Exclusive becomes
    // ready while `DrainTarget::Exclusive(excl_1)` is already draining an active sibling.
    // Both Exclusive builds must complete cleanly at B_solo=32 with zero deadlock.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let gate_1 = make_drv('1', "gate-1");
    let gate_2 = make_drv('2', "gate-2");
    let sibling = make_drv('3', "sibling");
    let excl_1 = make_drv('4', "excl-first");
    let excl_2 = make_drv('5', "excl-higher-cp");
    let tail_2 = make_drv('6', "excl-2-tail");
    let top = make_drv('7', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        gate_1.clone(),
        make_lightweight_meta(&gate_1, "gate-1", &[]),
    );
    metas.insert(
        gate_2.clone(),
        make_lightweight_meta(&gate_2, "gate-2", &[]),
    );
    metas.insert(sibling.clone(), make_meta(&sibling, "sibling", &[]));

    let mut m1 = make_meta(&excl_1, "excl-first", &[&gate_1]);
    m1.env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(excl_1.clone(), m1);

    let mut m2 = make_meta(&excl_2, "excl-higher-cp", &[&gate_2]);
    m2.env
        .insert("preConfigurePhases".into(), "profilingPhase".into());
    metas.insert(excl_2.clone(), m2);

    metas.insert(
        tail_2.clone(),
        make_big_parallel_meta(&tail_2, "excl-2-tail", &[&excl_2]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&sibling, &excl_1, &tail_2]),
    );

    // `gate_1` finishes at t=1s -> arms `DrainTarget::Exclusive(excl_1)` while `sibling` runs 6s.
    // `gate_2` finishes at t=3s -> unlocks higher-CP `excl_2` BEFORE `sibling` finishes at t=6s!
    backend.set_attempts(&gate_1, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);
    backend.set_attempts(&gate_2, vec![SimAttemptBehavior::ok(3).with_mem_mib(32)]);
    backend.set_attempts(&sibling, vec![SimAttemptBehavior::ok(6).with_mem(2)]);
    backend.set_attempts(&excl_1, vec![SimAttemptBehavior::ok(4).with_mem(4)]);
    backend.set_attempts(&excl_2, vec![SimAttemptBehavior::ok(4).with_mem(4)]);
    backend.set_attempts(&tail_2, vec![SimAttemptBehavior::ok(2).with_mem(2)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            gate_1,
            gate_2,
            sibling,
            excl_1.clone(),
            excl_2.clone(),
            tail_2,
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = tokio::time::timeout(
        Duration::from_secs(120),
        engine.run(&top, &plan, metas, BuildCancel::new()),
    )
    .await
    .expect("two ready Exclusive builds must never deadlock")
    .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 7);

    let launches = backend.launches();
    let l1 = launches.iter().find(|l| l.drv_path == excl_1).unwrap();
    let l2 = launches.iter().find(|l| l.drv_path == excl_2).unwrap();
    assert_eq!(l1.active_at_launch, 0);
    assert_eq!(l1.cores, 32);
    assert_eq!(l2.active_at_launch, 0);
    assert_eq!(l2.cores, 32);
    assert!(
        l1.launched_at_sec < l2.launched_at_sec,
        "targeted excl_1 should launch first once sibling drains, followed cleanly by excl_2"
    );
}

// --- v0.3.0 Refinement & Schema v4 End-to-End Virtual-Time Simulations ---

fn make_timing_profile(
    pkg_key: &str,
    serial_sec: f64,
    parallel_work_sec: f64,
    peak_active_cores: Option<f64>,
    max_useful_cores: Option<u16>,
    peak_mib: u64,
) -> PkgProfile {
    PkgProfile {
        pkg_key: PkgKey::from(pkg_key),
        sample_count: 5,
        serial_sec,
        parallel_work_sec,
        peak_active_cores,
        max_useful_cores,
        peak_commit_bytes: Some(peak_mib * MIB),
        p95_peak_swap_bytes: Some(0),
        base_mem_bytes: Some(peak_mib.min(2048) * MIB),
        mem_per_core_bytes: Some(64 * MIB),
        single_point_ref_cores: None,
        is_calibrated: true,
        max_tested_cores: Some(32),
        oversubscription_max: Some(1.0),
        is_oversubscriber: false,
        observed_mode: Some(ScheduleMode::Parallel),
        observed_pgo: false,
        accelerator: Accelerator::None,
        flaky_rate: 0.0,
        consecutive_clean_passes: 5,
        oom_rate: 0.0,
        last_oom_cores: None,
        last_oom_host_mem_bytes: None,
        confidence: 0.86,
        builds_since_mode_change: 5,
        last_mode_change_at: None,
        updated_at: 1_750_000_000,
    }
}

#[tokio::test(start_paused = true)]
async fn sim_38_profiled_giant_with_tiny_1c_sibling_launches_solo_32c() {
    // 32T (`B_green=30`, `B_solo=32`): profiled giant (`libreoffice`-shaped: `serial=100s`,
    // `par=48000s` -> `1600s` at 32c vs `1755s` at 29c) + tiny `1c` compiled sibling (`10s`).
    // Idle-host `k == 1` Solo scoring must launch the giant at `Solo 32c` instead of splitting
    // `29c + 1c` (or `27c + 1c`), running the 10s sibling right after the giant finishes.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let giant = make_drv('1', "libreoffice-shaped");
    let tiny = make_drv('2', "tiny-1c-compiled");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        giant.clone(),
        make_big_parallel_meta(&giant, "libreoffice-shaped", &[]),
    );
    metas.insert(tiny.clone(), make_meta(&tiny, "tiny-1c-compiled", &[]));
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&giant, &tiny]),
    );

    backend.set_attempts(&giant, vec![SimAttemptBehavior::ok(12).with_mem(8)]);
    backend.set_attempts(&tiny, vec![SimAttemptBehavior::ok(2).with_mem_mib(128)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (_dir, store) = temp_store();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "libreoffice-shaped",
            100.0,
            48_000.0,
            Some(30.0),
            None,
            8192,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "tiny-1c-compiled",
            10.0,
            0.0,
            Some(1.0),
            Some(1),
            128,
        ))
        .unwrap();

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![giant.clone(), tiny.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let completions = backend.completions();

    let lg = launches.iter().find(|l| l.drv_path == giant).unwrap();
    let lt = launches.iter().find(|l| l.drv_path == tiny).unwrap();
    let giant_done = completion_time(&completions, &giant);

    assert_eq!(
        lg.cores, 32,
        "profiled giant alongside tiny 1c sibling must launch at Solo 32c, got {}c",
        lg.cores
    );
    assert!(lg.is_solo, "profiled giant should launch via Solo path");
    assert_eq!(lg.active_at_launch, 0);
    assert_eq!(lt.cores, 1);
    assert!(
        lt.launched_at_sec >= giant_done - 0.1,
        "tiny 1c sibling must wait for Solo giant (giant done {giant_done:.2}s, tiny launched {:.2}s)",
        lt.launched_at_sec
    );
}

#[tokio::test(start_paused = true)]
async fn sim_39_choke_point_arriving_1s_before_active_finishes_waits_for_solo_32c() {
    // 32T (`B_green=30`, `B_solo=32`): a `20c` active build runs for 20s while a Lightweight gate
    // unlocks a choke-point prerequisite at `t=19s` (`~1s` before the active build finishes, with
    // `10c` free >= `min_par=7`). Active-host core concentration must return `WaitForCores` and
    // launch the prerequisite at `Solo 32c` at `t=20s` instead of grabbing the leftover sliver.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let active_20c = make_drv_idx(1, "active-20c");
    let gate_19s = make_drv_idx(2, "gate-19s");
    let prereq = make_drv_idx(3, "choke-prereq");
    let mut downstream = Vec::new();
    let mut metas = BTreeMap::new();

    metas.insert(
        active_20c.clone(),
        make_meta(&active_20c, "active-20c", &[]),
    );
    metas.insert(
        gate_19s.clone(),
        make_lightweight_meta(&gate_19s, "gate-19s", &[]),
    );
    metas.insert(
        prereq.clone(),
        make_big_parallel_meta(&prereq, "choke-prereq", &[&gate_19s]),
    );
    for i in 0..4 {
        let d = make_drv_idx(10 + i, &format!("down-pkg-{i}"));
        metas.insert(
            d.clone(),
            make_meta(&d, &format!("down-pkg-{i}"), &[&prereq]),
        );
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(2).with_mem_mib(256)]);
        downstream.push(d);
    }

    let top = make_drv_idx(99, "top");
    let mut top_deps: Vec<&DrvPath> = vec![&active_20c];
    top_deps.extend(downstream.iter());
    metas.insert(top.clone(), make_lightweight_meta(&top, "top", &top_deps));

    backend.set_attempts(&active_20c, vec![SimAttemptBehavior::ok(20).with_mem(2)]);
    backend.set_attempts(&gate_19s, vec![SimAttemptBehavior::ok(19).with_mem_mib(32)]);
    backend.set_attempts(&prereq, vec![SimAttemptBehavior::ok(6).with_mem(4)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("active-20c".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(20)),
            max_cores: Some(CoreSpec::Absolute(20)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    // Seed active-20c with exact 20s wall at 20c (`1 + 380/20 = 20s`) so remaining is ~1s at t=19s.
    store
        .upsert_pkg_profile(&make_timing_profile(
            "active-20c",
            1.0,
            380.0,
            Some(20.0),
            None,
            2048,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "choke-prereq",
            20.0,
            3000.0,
            Some(30.0),
            None,
            4096,
        ))
        .unwrap();

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let mut to_build = vec![active_20c.clone(), gate_19s, prereq.clone()];
    to_build.extend(downstream);
    to_build.push(top.clone());

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let completions = backend.completions();

    let la = launches.iter().find(|l| l.drv_path == active_20c).unwrap();
    let lp = launches.iter().find(|l| l.drv_path == prereq).unwrap();
    let active_done = completion_time(&completions, &active_20c);

    assert_eq!(la.cores, 20);
    assert!(
        lp.launched_at_sec >= active_done - 0.1,
        "choke-prereq arriving ~1s before active-20c ends must wait via WaitForCores (active done {active_done:.2}s, prereq launched {:.2}s)",
        lp.launched_at_sec
    );
    assert_eq!(
        lp.cores, 32,
        "choke-prereq must launch at Solo 32c after waiting, not grab leftover sliver (got {}c)",
        lp.cores
    );
    assert!(lp.is_solo);
    assert_eq!(lp.active_at_launch, 0);
}

#[tokio::test(start_paused = true)]
async fn sim_40_cold_start_choke_point_prereq_prioritized_with_floor_ge_15c() {
    // Cold-start 32T (`B_green=30`, empty SQLite DB): an unprofiled `ParallelTooling` choke-point
    // prerequisite blocking 12 downstream `BigParallel` compute builds is ready alongside 5
    // identical unprofiled `ParallelTooling` leaf siblings. Exact DAG downstream blocked-work
    // priority + cold-start choke-point floor must schedule it FIRST at >= 15c (never crushed to 6c).
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let choke = make_drv_idx(100, "zz-cold-choke-prereq");
    let mut metas = BTreeMap::new();
    metas.insert(
        choke.clone(),
        make_parallel_tooling_meta(&choke, "zz-cold-choke-prereq", &[]),
    );
    backend.set_attempts(&choke, vec![SimAttemptBehavior::ok(5).with_mem(2)]);

    let mut leaves = Vec::new();
    for i in 1..=5 {
        // Lexicographically earlier drv paths than `choke` so tiebreakers cannot mask priority.
        let d = make_drv_idx(i, &format!("aa-leaf-sibling-{i}"));
        metas.insert(
            d.clone(),
            make_parallel_tooling_meta(&d, &format!("aa-leaf-sibling-{i}"), &[]),
        );
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(5).with_mem(1)]);
        leaves.push(d);
    }

    let mut downstream = Vec::new();
    for i in 0..12 {
        let d = make_drv_idx(20 + i, &format!("down-compute-{i}"));
        metas.insert(
            d.clone(),
            make_big_parallel_meta(&d, &format!("down-compute-{i}"), &[&choke]),
        );
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(2).with_mem(1)]);
        downstream.push(d);
    }

    let top = make_drv_idx(200, "top");
    let mut top_deps: Vec<&DrvPath> = Vec::new();
    top_deps.extend(leaves.iter());
    top_deps.extend(downstream.iter());
    metas.insert(top.clone(), make_lightweight_meta(&top, "top", &top_deps));
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let mut to_build = vec![choke.clone()];
    to_build.extend(leaves);
    to_build.extend(downstream);
    to_build.push(top.clone());

    let (_dir, store) = temp_store();
    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    assert_eq!(res.stats.realized, 19);

    let launches = backend.launches();
    assert_eq!(
        launches[0].drv_path, choke,
        "cold-start choke-point prerequisite blocking 12 downstream builds must be prioritized first"
    );
    assert!(
        launches[0].cores >= 15,
        "cold-start choke-point prerequisite must receive >= 15c floor on 32T (never crushed to 6c), got {}c",
        launches[0].cores
    );
}

#[tokio::test(start_paused = true)]
async fn sim_41_profiled_bimodal_prereq_with_2s_sibling_launches_high_cores() {
    // 32T (`B_green=30`): profiled bimodal prerequisite (`serial=15.6s, par=72.4s`, `w/s=4.64`)
    // alongside a `2s` sibling. Removing the 0.35 efficiency hard cap from `step_max_cores`
    // allows the prerequisite to take high cores (`>= 20c`, NOT capped at `<= 11c`!).
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let bimodal = make_drv_idx(1, "bimodal-prereq");
    let short_sib = make_drv_idx(2, "short-2s-sibling");
    let mut downstream = Vec::new();
    let mut metas = BTreeMap::new();

    metas.insert(bimodal.clone(), make_meta(&bimodal, "bimodal-prereq", &[]));
    metas.insert(
        short_sib.clone(),
        make_meta(&short_sib, "short-2s-sibling", &[]),
    );
    for i in 0..4 {
        let d = make_drv_idx(10 + i, &format!("bimodal-down-{i}"));
        metas.insert(
            d.clone(),
            make_big_parallel_meta(&d, &format!("bimodal-down-{i}"), &[&bimodal]),
        );
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(2).with_mem(1)]);
        downstream.push(d);
    }

    let top = make_drv_idx(99, "top");
    let mut top_deps: Vec<&DrvPath> = vec![&short_sib];
    top_deps.extend(downstream.iter());
    metas.insert(top.clone(), make_lightweight_meta(&top, "top", &top_deps));

    backend.set_attempts(&bimodal, vec![SimAttemptBehavior::ok(5).with_mem(2)]);
    backend.set_attempts(
        &short_sib,
        vec![SimAttemptBehavior::ok(2).with_mem_mib(128)],
    );
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (_dir, store) = temp_store();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "bimodal-prereq",
            15.6,
            72.4,
            Some(30.0),
            None,
            2048,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "short-2s-sibling",
            2.0,
            0.0,
            Some(1.0),
            Some(1),
            128,
        ))
        .unwrap();

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let mut to_build = vec![bimodal.clone(), short_sib.clone()];
    to_build.extend(downstream);
    to_build.push(top.clone());

    let plan = DryRunPlan {
        to_build,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let lb = launches.iter().find(|l| l.drv_path == bimodal).unwrap();
    assert!(
        lb.cores >= 20,
        "profiled bimodal prerequisite (serial=15.6s, par=72.4s) must launch at >= 20c (NOT capped at 11c), got {}c",
        lb.cores
    );
}

#[tokio::test(start_paused = true)]
async fn sim_42_profiled_15m_build_waits_for_two_45s_active_builds_and_launches_at_32c() {
    // 32T (`B_green=30`, `B_solo=32`): two `10c` active builds run for 50s (`20c` used, `10c`
    // free). At `t=5s` (45s remaining on both), a profiled 15m build (`serial=60s, par=26880s` ->
    // `900s` at 32c vs `2748s` at 10c) becomes ready. It must wait for both active builds via
    // `WaitForCores` and launch at `Solo 32c` at `t=50s`.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let active_a = make_drv('1', "active-10c-a");
    let active_b = make_drv('2', "active-10c-b");
    let gate_5s = make_drv('3', "gate-5s");
    let giant_15m = make_drv('4', "giant-15m");
    let top = make_drv('5', "top");

    let mut metas = BTreeMap::new();
    metas.insert(active_a.clone(), make_meta(&active_a, "active-10c-a", &[]));
    metas.insert(active_b.clone(), make_meta(&active_b, "active-10c-b", &[]));
    metas.insert(
        gate_5s.clone(),
        make_lightweight_meta(&gate_5s, "gate-5s", &[]),
    );
    metas.insert(
        giant_15m.clone(),
        make_big_parallel_meta(&giant_15m, "giant-15m", &[&gate_5s]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&active_a, &active_b, &giant_15m]),
    );

    backend.set_attempts(&active_a, vec![SimAttemptBehavior::ok(50).with_mem(2)]);
    backend.set_attempts(&active_b, vec![SimAttemptBehavior::ok(50).with_mem(2)]);
    backend.set_attempts(&gate_5s, vec![SimAttemptBehavior::ok(5).with_mem_mib(32)]);
    backend.set_attempts(&giant_15m, vec![SimAttemptBehavior::ok(10).with_mem(8)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                regex: Some("^active-10c-[ab]$".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(10)),
            max_cores: Some(CoreSpec::Absolute(10)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    for key in ["active-10c-a", "active-10c-b"] {
        // Exact 50s at 10c (`5 + 450/10 = 50s`), so remaining is 45s at t=5s.
        store
            .upsert_pkg_profile(&make_timing_profile(
                key,
                5.0,
                450.0,
                Some(10.0),
                None,
                2048,
            ))
            .unwrap();
    }
    store
        .upsert_pkg_profile(&make_timing_profile(
            "giant-15m",
            60.0,
            26_880.0,
            Some(30.0),
            None,
            8192,
        ))
        .unwrap();

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            active_a.clone(),
            active_b.clone(),
            gate_5s,
            giant_15m.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let completions = backend.completions();

    let done_a = completion_time(&completions, &active_a);
    let done_b = completion_time(&completions, &active_b);
    let both_done = done_a.max(done_b);

    let lg = launches.iter().find(|l| l.drv_path == giant_15m).unwrap();
    assert!(
        lg.launched_at_sec >= both_done - 0.1,
        "15m build arriving with 10c free must wait for both 45s-remaining active builds (both done {both_done:.2}s, launched {:.2}s)",
        lg.launched_at_sec
    );
    assert_eq!(
        lg.cores, 32,
        "15m build must launch at Solo 32c after waiting for both active builds, got {}c",
        lg.cores
    );
    assert!(lg.is_solo);
    assert_eq!(lg.active_at_launch, 0);
}

#[tokio::test(start_paused = true)]
async fn sim_43_balanced_two_15m_heavy_wave_stays_concurrent_15_15() {
    // 32T (`B_green=30`, `B_solo=32`): two identical profiled 15m heavy builds (`serial=60s`,
    // `par=12600s` -> `900s` at 15c) must stay concurrent at `[15c, 15c]` with zero regression
    // from idle-host Solo selection.
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let heavy_1 = make_drv('1', "heavy-15m-a");
    let heavy_2 = make_drv('2', "heavy-15m-b");
    let top = make_drv('3', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        heavy_1.clone(),
        make_big_parallel_meta(&heavy_1, "heavy-15m-a", &[]),
    );
    metas.insert(
        heavy_2.clone(),
        make_big_parallel_meta(&heavy_2, "heavy-15m-b", &[]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&heavy_1, &heavy_2]),
    );

    backend.set_attempts(&heavy_1, vec![SimAttemptBehavior::ok(10).with_mem(6)]);
    backend.set_attempts(&heavy_2, vec![SimAttemptBehavior::ok(10).with_mem(6)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let (_dir, store) = temp_store();
    for key in ["heavy-15m-a", "heavy-15m-b"] {
        store
            .upsert_pkg_profile(&make_timing_profile(
                key,
                60.0,
                12_600.0,
                Some(30.0),
                None,
                6144,
            ))
            .unwrap();
    }

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![heavy_1.clone(), heavy_2.clone(), top.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();
    let l1 = launches.iter().find(|l| l.drv_path == heavy_1).unwrap();
    let l2 = launches.iter().find(|l| l.drv_path == heavy_2).unwrap();

    assert_eq!(
        (l1.cores, l2.cores),
        (15, 15),
        "balanced 2x15m heavy wave on B_green=30 must split [15c, 15c], got ({}c, {}c)",
        l1.cores,
        l2.cores
    );
    assert!(
        l1.launched_at_sec < 0.5 && l2.launched_at_sec < 0.5,
        "both heavy builds must launch concurrently at t=0 (got {:.2}s and {:.2}s)",
        l1.launched_at_sec,
        l2.launched_at_sec
    );
    assert!(!l1.is_solo && !l2.is_solo);
    assert!(backend.max_active_seen() >= 2);
}

#[tokio::test(start_paused = true)]
async fn sim_44_post_fixup_sticky_safe_tail_across_post_patch_mkspecs_and_restore_on_install_check()
{
    // 32T (`B_green=30`): `qt-pkg` (24c) executes:
    //   0..6s   buildPhase         (24c footprint; 6c free -> blocks 8c peer_fixup)
    //   6..10s  fixupPhase         (1c safe-tail footprint -> unblocks 8c peer_fixup at t=6s)
    //   10..16s postPatchMkspecs   (sticky safe tail stays 1c! No cores_used spike; unblocks 8c
    //                               peer_mkspecs immediately at t=11s)
    //   16..24s installCheckPhase  (compute reentry restores full 24c footprint -> blocks 4c
    //                               peer_check while 24 + 8 > 30 until peer_fixup ends at t=22s)
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(32, 128, 100)));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let qt_pkg = make_drv('1', "qt-pkg");
    let peer_fixup = make_drv('2', "peer-fixup");
    let gate_mkspecs = make_drv('3', "gate-mkspecs");
    let peer_mkspecs = make_drv('4', "peer-mkspecs");
    let gate_check = make_drv('5', "gate-check");
    let peer_check = make_drv('6', "peer-check");
    let top = make_drv('7', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        qt_pkg.clone(),
        make_big_parallel_meta(&qt_pkg, "qt-pkg", &[]),
    );
    metas.insert(
        peer_fixup.clone(),
        make_meta(&peer_fixup, "peer-fixup", &[]),
    );
    metas.insert(
        gate_mkspecs.clone(),
        make_lightweight_meta(&gate_mkspecs, "gate-mkspecs", &[]),
    );
    metas.insert(
        peer_mkspecs.clone(),
        make_meta(&peer_mkspecs, "peer-mkspecs", &[&gate_mkspecs]),
    );
    metas.insert(
        gate_check.clone(),
        make_lightweight_meta(&gate_check, "gate-check", &[]),
    );
    metas.insert(
        peer_check.clone(),
        make_meta(&peer_check, "peer-check", &[&gate_check]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(
            &top,
            "top",
            &[&qt_pkg, &peer_fixup, &peer_mkspecs, &peer_check],
        ),
    );

    let mut qt_beh = SimAttemptBehavior::ok(24).with_mem(2);
    qt_beh.phase_steps = vec![
        (Duration::from_secs(6), "buildPhase".to_owned(), 80.0),
        (Duration::from_secs(4), "fixupPhase".to_owned(), 82.0),
        (Duration::from_secs(6), "postPatchMkspecs".to_owned(), 84.0),
        (
            Duration::from_secs(8),
            "installCheckPhase".to_owned(),
            160.0,
        ),
    ];
    backend.set_attempts(&qt_pkg, vec![qt_beh]);
    backend.set_attempts(&peer_fixup, vec![SimAttemptBehavior::ok(16).with_mem(1)]);
    backend.set_attempts(
        &gate_mkspecs,
        vec![SimAttemptBehavior::ok(11).with_mem_mib(32)],
    );
    backend.set_attempts(&peer_mkspecs, vec![SimAttemptBehavior::ok(4).with_mem(1)]);
    backend.set_attempts(
        &gate_check,
        vec![SimAttemptBehavior::ok(17).with_mem_mib(32)],
    );
    backend.set_attempts(&peer_check, vec![SimAttemptBehavior::ok(3).with_mem(1)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(32)]);

    let policy = PolicyConfig {
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("qt-pkg".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(24)),
                max_cores: Some(CoreSpec::Absolute(24)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    regex: Some("^peer-(fixup|mkspecs)$".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(8)),
                max_cores: Some(CoreSpec::Absolute(8)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("peer-check".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(4)),
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_dir, store) = temp_store();
    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );

    let plan = DryRunPlan {
        to_build: vec![
            qt_pkg.clone(),
            peer_fixup.clone(),
            gate_mkspecs,
            peer_mkspecs.clone(),
            gate_check,
            peer_check.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&top, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(res.outcome, RunOutcome::Succeeded);
    let launches = backend.launches();

    let l_fixup = launches.iter().find(|l| l.drv_path == peer_fixup).unwrap();
    assert!(
        l_fixup.launched_at_sec >= 5.8 && l_fixup.launched_at_sec < 7.5,
        "peer-fixup must launch on fixupPhase at ~6s, launched at {:.2}s",
        l_fixup.launched_at_sec
    );

    let l_mkspecs = launches
        .iter()
        .find(|l| l.drv_path == peer_mkspecs)
        .unwrap();
    assert!(
        l_mkspecs.launched_at_sec >= 10.8 && l_mkspecs.launched_at_sec < 12.5,
        "peer-mkspecs must launch immediately during postPatchMkspecs at ~11s because safe tail stays sticky, launched at {:.2}s",
        l_mkspecs.launched_at_sec
    );

    let l_check = launches.iter().find(|l| l.drv_path == peer_check).unwrap();
    assert!(
        l_check.launched_at_sec >= 21.8,
        "peer-check must stay blocked during installCheckPhase (16..24s) until peer-fixup ends at 22s, launched at {:.2}s",
        l_check.launched_at_sec
    );

    // Verify zero `cores_used` spike during `postPatchMkspecs` (10.5..15.5s) and full `>= 24c`
    // restoration during `installCheckPhase` (17.0..21.5s).
    let snaps = snapshots.lock().unwrap();
    let mkspecs_snaps: Vec<&UiSnapshot> = snaps
        .iter()
        .filter(|s| s.elapsed_sec >= 10.5 && s.elapsed_sec <= 15.5)
        .collect();
    assert!(!mkspecs_snaps.is_empty());
    assert!(
        mkspecs_snaps.iter().all(|s| s.cores_used <= 17),
        "cores_used spiked during sticky postPatchMkspecs: max={}",
        mkspecs_snaps
            .iter()
            .map(|s| s.cores_used)
            .max()
            .unwrap_or(0)
    );

    let install_check_snaps: Vec<&UiSnapshot> = snaps
        .iter()
        .filter(|s| s.elapsed_sec >= 17.0 && s.elapsed_sec <= 21.5)
        .collect();
    assert!(!install_check_snaps.is_empty());
    assert!(
        install_check_snaps.iter().any(|s| s.cores_used >= 24),
        "installCheckPhase must restore qt-pkg's full 24c footprint (max cores_used={})",
        install_check_snaps
            .iter()
            .map(|s| s.cores_used)
            .max()
            .unwrap_or(0)
    );
    assert!(
        install_check_snaps.iter().all(|s| s.core_budget == 30),
        "core_budget must stay anchored at green_budget=30 during concurrent installCheckPhase overlap, saw {:?}",
        install_check_snaps
            .iter()
            .map(|s| (s.cores_used, s.core_budget))
            .collect::<Vec<_>>()
    );
}

#[tokio::test(start_paused = true)]
async fn sim_45_schema_v3_to_v4_self_healing_migration_and_v4_telemetry_trace_export() {
    // End-to-end Schema v3 -> v4 self-healing migration + live scheduling + v4 telemetry export:
    // - v3 DB contains a legacy `peak_active_cores = NULL` bimodal sample (`avg = 11.24` at 32c,
    //   falsely capped to `max_useful_cores = 15`), plus a legitimately measured-peak capped pkg.
    // - Opening upgrades v3 -> v4, clears the false `max_useful_cores = 15` to `None`, preserves
    //   measured-peak caps, lets the bimodal package run at full Solo 32c, persists all 4 v4
    //   `run_telemetry` columns, and exports `"CPU PSI (%)"` + `"Non-Build Busy Cores"` via
    //   `pacer trace`.
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(include_str!("../migrations/0001_init.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0002_trace_and_logs.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0003_smart_core_allocation.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 3u32).unwrap();

        // Legacy bimodal sample with `peak_active_cores = NULL` and avg = 11.24c at 32c.
        conn.execute(
            "INSERT INTO build_samples (
                 drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, host_mem_total_bytes, host_threads,
                 finished_at, started_ms, finished_ms, peak_active_cores
             ) VALUES (
                 '/nix/store/11111111111111111111111111111111-bimodal-legacy-1.0.drv',
                 'bimodal-legacy', 'bimodal-legacy', '1.0',
                 'parallel', 'default', 32,
                 1, 1,
                 100.0, '{\"buildPhase\":90.0,\"installPhase\":10.0}', '{}',
                 1100.0, 24.0, 1011.6,
                 4294967296, 4294967296,
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 137438953472, 32,
                 1700000100, 1700000000000, 1700000100000, NULL
             )",
            [],
        )
        .unwrap();

        // Legitimate measured-peak non-saturated sample (`peak_active_cores = 4.0` at 16c -> cap 5).
        conn.execute(
            "INSERT INTO build_samples (
                 drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, host_mem_total_bytes, host_threads,
                 finished_at, started_ms, finished_ms, peak_active_cores
             ) VALUES (
                 '/nix/store/22222222222222222222222222222222-measured-capped-1.0.drv',
                 'measured-capped', 'measured-capped', '1.0',
                 'parallel', 'default', 16,
                 1, 1,
                 80.0, '{\"buildPhase\":75.0}', '{}',
                 300.0, 20.0, 300.0,
                 536870912, 536870912,
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 137438953472, 32,
                 1700000200, 1700000120000, 1700000200000, 4.0
             )",
            [],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO pkg_profiles (
                 pkg_key, sample_count, serial_sec, parallel_work_sec,
                 peak_active_cores, max_useful_cores, updated_at
             ) VALUES
                 ('bimodal-legacy', 1, 66.9, 1059.5, 11.24, 15, 1700000100),
                 ('measured-capped', 1, 76.0, 64.0, 4.0, 5, 1700000200)",
            [],
        )
        .unwrap();
    }

    let ro_err = Store::open_read_only(&db_path).err().unwrap();
    assert!(matches!(
        ro_err,
        StoreError::SchemaUpgradeRequired {
            found: 3,
            required: 4,
        }
    ));

    let store = Store::open(&db_path).unwrap();
    assert_eq!(store.schema_version().unwrap(), 4);

    let bimodal_prof = store
        .get_pkg_profile(&PkgKey::from("bimodal-legacy"))
        .unwrap()
        .expect("bimodal-legacy profile rebuilt");
    assert_eq!(
        bimodal_prof.max_useful_cores, None,
        "v3->v4 migration must clear false max_useful_cores=15 when peak_active_cores is NULL"
    );

    let measured_prof = store
        .get_pkg_profile(&PkgKey::from("measured-capped"))
        .unwrap()
        .expect("measured-capped profile rebuilt");
    assert_eq!(
        measured_prof.max_useful_cores,
        Some(5),
        "v3->v4 migration must preserve legitimate measured peak_active_cores cap"
    );

    // Live scheduling on upgraded DB with populated v4 CPU/contention telemetry.
    let mut snap = make_host_snapshot(32, 128, 100);
    snap.psi_cpu = Some(PsiMetric {
        some_avg10: 12.5,
        ..Default::default()
    });
    snap.user_psi_cpu = Some(PsiMetric {
        some_avg10: 3.25,
        ..Default::default()
    });
    snap.system_psi_cpu = Some(PsiMetric {
        some_avg10: 1.75,
        ..Default::default()
    });
    snap.non_build_busy_cores = Some(2.4);

    let probe = Arc::new(FakeSystemProbe::new(snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let d_bimodal = make_drv('a', "bimodal-legacy");
    let mut metas = BTreeMap::new();
    metas.insert(
        d_bimodal.clone(),
        make_big_parallel_meta(&d_bimodal, "bimodal-legacy", &[]),
    );
    backend.set_attempts(&d_bimodal, vec![SimAttemptBehavior::ok(3).with_mem(4)]);

    let (ui, _events) = RecordingUi::new();
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        ),
        backend.clone(),
        probe,
        store,
        Box::new(ui),
    );
    let plan = DryRunPlan {
        to_build: vec![d_bimodal.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let res = engine
        .run(&d_bimodal, &plan, metas, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(res.outcome, RunOutcome::Succeeded);

    let launches = backend.launches();
    let lb = launches.iter().find(|l| l.drv_path == d_bimodal).unwrap();
    assert_eq!(
        lb.cores, 32,
        "self-healed bimodal-legacy must launch at full 32c (NOT falsely capped at 15c), got {}c",
        lb.cores
    );

    let store = engine.into_store();
    let telemetry = store.list_telemetry_for_run(res.run_id).unwrap();
    assert!(
        telemetry.len() >= 2,
        "expected persisted v4 telemetry samples, got {}",
        telemetry.len()
    );
    assert!(telemetry.iter().all(|t| {
        t.psi_cpu_some10 == Some(12.5)
            && t.user_psi_cpu_some10 == Some(3.25)
            && t.system_psi_cpu_some10 == Some(1.75)
            && t.non_build_busy_cores == Some(2.4)
    }));
    drop(store);

    // Verify real `pacer trace` CLI exports both v4 CPU PSI and Non-Build Busy Cores tracks.
    let pacer_bin = env!("CARGO_BIN_EXE_pacer");
    let trace_out = std::process::Command::new(pacer_bin)
        .args(["trace", "--latest", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(
        trace_out.status.success(),
        "pacer trace CLI failed: {}",
        String::from_utf8_lossy(&trace_out.stderr)
    );
    let trace_json: serde_json::Value = serde_json::from_slice(&trace_out.stdout).unwrap();
    let trace_events = trace_json["traceEvents"].as_array().unwrap();

    let cpu_psi_event = trace_events
        .iter()
        .find(|e| e["ph"] == "C" && e["name"] == "CPU PSI (%)")
        .expect("expected CPU PSI (%) counter track in pacer trace output");
    assert_eq!(cpu_psi_event["args"]["psi_cpu_some10"], 12.5);
    assert_eq!(cpu_psi_event["args"]["user_psi_cpu_some10"], 3.25);
    assert_eq!(cpu_psi_event["args"]["system_psi_cpu_some10"], 1.75);

    let non_build_event = trace_events
        .iter()
        .find(|e| e["ph"] == "C" && e["name"] == "Non-Build Busy Cores")
        .expect("expected Non-Build Busy Cores counter track in pacer trace output");
    assert_eq!(non_build_event["args"]["non_build_busy_cores"], 2.4);
}
