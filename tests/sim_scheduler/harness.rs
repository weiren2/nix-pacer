//! Shared simulation harness: fake Nix backend, fake system probe, recording UI,
//! and reusable derivation/host/profile builders for virtual-time scheduler tests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::time::Instant as TokioInstant;

use pacer::store::Store;
use pacer::types::{
    Accelerator, AttributionSource, BuildCancel, BuildOutcome, BuildRequest, CgroupSample,
    CgroupStats, CgroupSummary, CgroupTarget, DaemonConfig, DetectedFlags, DrvMeta, DrvPath,
    DryRunPlan, GIB, HostCapabilities, MIB, MemInfo, NixBackend, NixPassthroughArgs,
    OomAttributionSource, PkgKey, PkgProfile, PsiMetric, ScheduleMode, StorePath, SwapInfo,
    SystemProbe, SystemSnapshot, TelemetryCompleteness, TrustStatus, UiEvent, UiSink, UiSnapshot,
    WorkerEvent,
};

type DurationFn = Arc<dyn Fn(u16) -> Duration + Send + Sync>;
type CpuTimeFn = Arc<dyn Fn(u16, f64) -> f64 + Send + Sync>;
type PeakCoresFn = Arc<dyn Fn(u16) -> f64 + Send + Sync>;

#[derive(Clone, Debug)]
pub(crate) struct LaunchRecord {
    pub(crate) drv_path: DrvPath,
    pub(crate) cores: u16,
    pub(crate) mode: ScheduleMode,
    pub(crate) attempt: u8,
    pub(crate) is_solo: bool,
    pub(crate) launched_at_sec: f64,
    pub(crate) active_at_launch: usize,
}

#[derive(Clone)]
pub(crate) struct SimAttemptBehavior {
    duration: Duration,
    /// Optional core-dependent wall duration (`cores -> Duration`) for realistic scaling tests.
    duration_fn: Option<DurationFn>,
    /// Optional core-dependent total CPU time (`(cores, wall_sec) -> total_cpu_sec`).
    cpu_time_fn: Option<CpuTimeFn>,
    /// Optional core-dependent `peak_active_cores` reported in `CgroupSummary`.
    peak_active_cores_fn: Option<PeakCoresFn>,
    pub(crate) exit_code: i32,
    pub(crate) succeeded: bool,
    pub(crate) last_phase: Option<String>,
    pub(crate) log_tail: Vec<String>,
    pub(crate) cgroup_stats: Option<CgroupStats>,
    /// When true, omits `BuildOutcome.cgroup_summary` so `SchedulerEngine` must accumulate
    /// metrics strictly from `SystemProbe::sample_cgroup` polling.
    pub(crate) omit_outcome_cgroup_summary: bool,
    /// When true, simulates `use-cgroups = false` (`AttributionSource::LogOnly`, no cgroup data).
    log_only: bool,
    /// When true, ignores `cancel` and completes cleanly to test the preemption-vs-completion race.
    pub(crate) ignore_cancel: bool,
    /// When true, panics inside the worker task to test scheduler panic recovery.
    pub(crate) panic_worker: bool,
    pub(crate) trigger_kernel_oom: bool,
    pub(crate) detected_flags: DetectedFlags,
    /// Optional scripted phase transitions `(at_offset_sec, phase_name, cpu_user_sec_at_phase)`.
    pub(crate) phase_steps: Vec<(Duration, String, f64)>,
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
    pub(crate) fn ok(duration_sec: u64) -> Self {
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

    pub(crate) fn with_scaling(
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

    pub(crate) fn with_log_only(mut self) -> Self {
        self.log_only = true;
        self
    }

    pub(crate) fn with_mem(mut self, anon_gib: u64) -> Self {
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

    pub(crate) fn with_mem_mib(mut self, anon_mib: u64) -> Self {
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

    pub(crate) fn with_mem_and_swap(mut self, anon_gib: u64, swap_gib: u64) -> Self {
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

pub(crate) struct FakeSystemProbe {
    state: Arc<Mutex<FakeSystemState>>,
}

impl FakeSystemProbe {
    pub(crate) fn new(snapshot: SystemSnapshot) -> Self {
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

    pub(crate) fn set_cgroup_attribution(&self, available: bool) {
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

    pub(crate) fn schedule_snapshot_change(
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

pub(crate) struct FakeNixBackend {
    state: Arc<Mutex<FakeNixState>>,
    probe: Arc<FakeSystemProbe>,
}

impl FakeNixBackend {
    pub(crate) fn new(probe: Arc<FakeSystemProbe>) -> Self {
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

    pub(crate) fn set_daemon_config(&self, cfg: DaemonConfig) {
        self.state.lock().unwrap().daemon_config = cfg;
    }

    pub(crate) fn set_attempts(&self, drv: &DrvPath, attempts: Vec<SimAttemptBehavior>) {
        let mut st = self.state.lock().unwrap();
        st.behaviors.insert(drv.clone(), attempts);
    }

    pub(crate) fn launches(&self) -> Vec<LaunchRecord> {
        self.state.lock().unwrap().launches.clone()
    }

    pub(crate) fn completions(&self) -> Vec<(DrvPath, u8, f64)> {
        self.state.lock().unwrap().completions.clone()
    }

    pub(crate) fn max_active_seen(&self) -> usize {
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
        _gcroot_dir: Option<&Path>,
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<Vec<PathBuf>> {
        Ok(Vec::new())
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
pub(crate) struct RecordingUi {
    events: Arc<Mutex<Vec<UiEvent>>>,
    snapshots: Arc<Mutex<Vec<UiSnapshot>>>,
}

pub(crate) type RecordingUiHandles = (
    RecordingUi,
    Arc<Mutex<Vec<UiEvent>>>,
    Arc<Mutex<Vec<UiSnapshot>>>,
);

impl RecordingUi {
    pub(crate) fn new() -> (Self, Arc<Mutex<Vec<UiEvent>>>) {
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

    pub(crate) fn with_snapshots() -> RecordingUiHandles {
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

pub(crate) fn make_drv(hash_char: char, name: &str) -> DrvPath {
    let hash: String = std::iter::repeat_n(hash_char, 32).collect();
    DrvPath::from(format!("/nix/store/{hash}-{name}-1.0.drv"))
}

pub(crate) fn make_drv_idx(idx: usize, name: &str) -> DrvPath {
    DrvPath::from(format!("/nix/store/{idx:032x}-{name}-1.0.drv"))
}

pub(crate) fn make_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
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

pub(crate) fn healthy_snapshot(avail_gib: u64) -> SystemSnapshot {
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

pub(crate) fn temp_store() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(&dir.path().join("state.db")).unwrap();
    (dir, store)
}

pub(crate) fn seed_calibrated_profile(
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

pub(crate) fn make_host_snapshot(threads: u16, total_gib: u64, avail_gib: u64) -> SystemSnapshot {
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

pub(crate) fn make_lightweight_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.builder = "builtin:buildenv".to_owned();
    m
}

pub(crate) fn make_wheel_meta(
    drv: &DrvPath,
    pname: &str,
    deps: &[&DrvPath],
    cuda: bool,
) -> DrvMeta {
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

pub(crate) fn make_big_parallel_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.required_system_features.push("big-parallel".into());
    m
}

pub(crate) fn make_cuda_compiler_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.input_drvs.insert(
        DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-cuda_nvcc-12.8.drv"),
        vec!["out".into()],
    );
    m.accelerator = Accelerator::Cuda;
    m
}

pub(crate) fn make_parallel_tooling_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    let mut m = make_meta(drv, pname, deps);
    m.env.insert("enableParallelBuilding".into(), "1".into());
    m
}

pub(crate) fn completion_time(completions: &[(DrvPath, u8, f64)], drv: &DrvPath) -> f64 {
    completions
        .iter()
        .rev()
        .find(|(d, _, _)| d == drv)
        .map(|(_, _, t)| *t)
        .expect("expected completion record")
}

pub(crate) fn make_timing_profile(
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
