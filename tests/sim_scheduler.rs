use std::collections::{BTreeMap, BTreeSet};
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

#[derive(Clone, Debug)]
struct SimAttemptBehavior {
    duration: Duration,
    exit_code: i32,
    succeeded: bool,
    last_phase: Option<String>,
    log_tail: Vec<String>,
    cgroup_stats: Option<CgroupStats>,
    /// When true, omits `BuildOutcome.cgroup_summary` so `SchedulerEngine` must accumulate
    /// metrics strictly from `SystemProbe::sample_cgroup` polling.
    omit_outcome_cgroup_summary: bool,
    /// When true, ignores `cancel` and completes cleanly to test the preemption-vs-completion race.
    ignore_cancel: bool,
    /// When true, panics inside the worker task to test scheduler panic recovery.
    panic_worker: bool,
    trigger_kernel_oom: bool,
    detected_flags: DetectedFlags,
    /// Optional scripted phase transitions `(at_offset_sec, phase_name, cpu_user_sec_at_phase)`.
    phase_steps: Vec<(Duration, String, f64)>,
}

impl SimAttemptBehavior {
    fn ok(duration_sec: u64) -> Self {
        Self {
            duration: Duration::from_secs(duration_sec),
            exit_code: 0,
            succeeded: true,
            last_phase: Some("buildPhase".to_owned()),
            log_tail: Vec::new(),
            cgroup_stats: None,
            omit_outcome_cgroup_summary: false,
            ignore_cancel: false,
            panic_worker: false,
            trigger_kernel_oom: false,
            detected_flags: DetectedFlags::default(),
            phase_steps: Vec::new(),
        }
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
            mem_total_bytes: snapshot.mem.mem_total_bytes,
            swap_kind: snapshot.mem.swap.kind(),
            zfs_present: snapshot.zfs_arc.is_some(),
            psi_mem_io_available: true,
            psi_cpu_available: snapshot.psi_cpu.is_some(),
            dedicated_build_slice: true,
            cgroup_attribution_available: true,
            daemon: DaemonConfig::default(),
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
        true
    }
}

struct FakeNixState {
    behaviors: BTreeMap<DrvPath, Vec<SimAttemptBehavior>>,
    call_counts: BTreeMap<DrvPath, usize>,
    launches: Vec<LaunchRecord>,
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

        if let Some(cg) = &behavior.cgroup_stats {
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
                tokio::time::sleep(behavior.duration).await;
                false
            } else {
                tokio::select! {
                    _ = tokio::time::sleep(behavior.duration) => false,
                    _ = cancel.graceful.cancelled() => true,
                    _ = cancel.force.cancelled() => true,
                }
            }
        };

        {
            let mut st = self.state.lock().unwrap();
            st.active_count = st.active_count.saturating_sub(1);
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
                attribution_source: AttributionSource::CgroupV2,
                telemetry_completeness: TelemetryCompleteness::Full,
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

        let cgroup_summary = if behavior.omit_outcome_cgroup_summary {
            None
        } else {
            behavior.cgroup_stats.as_ref().map(|cg| CgroupSummary {
                cpu_user_sec: Some(cg.cpu_user_sec),
                cpu_sys_sec: Some(cg.cpu_sys_sec),
                build_phase_cpu_sec: Some(cg.cpu_user_sec + cg.cpu_sys_sec),
                peak_anon_commit_bytes: Some(cg.anon_commit_bytes()),
                peak_total_mem_bytes: Some(cg.live_commit_bytes()),
                cgroup_memory_peak_bytes: cg.memory_peak_bytes,
                peak_swap_bytes: cg.swap_peak_bytes,
                peak_pids: cg.pids_peak,
                io_read_bytes: Some(cg.io_read_bytes),
                io_write_bytes: Some(cg.io_write_bytes),
                oom_kill_count: cg.oom_kill_count,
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
            attribution_source: if behavior.omit_outcome_cgroup_summary {
                AttributionSource::LogOnly
            } else {
                AttributionSource::CgroupV2
            },
            telemetry_completeness: if behavior.omit_outcome_cgroup_summary {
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
        host_cpu_busy_ratio: Some(0.05),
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
            ewma_wall_sec: wall_sec,
            peak_commit_bytes: Some(peak_gib * GIB),
            p95_peak_swap_bytes: None,
            base_mem_bytes: Some(base_gib * GIB),
            mem_per_core_bytes: Some(per_core_gib * GIB),
            single_point_ref_cores: None,
            is_calibrated: true,
            build_parallelism_p50: Some(16.0),
            core_efficiency: Some(0.9),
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
        make_meta(&gate_young, "gate-young", &[]),
    );
    metas.insert(gate_tiny.clone(), make_meta(&gate_tiny, "gate-tiny", &[]));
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
        host_cpu_busy_ratio: Some(0.05),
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
        host_cpu_busy_ratio: Some(0.05),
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
        host_cpu_busy_ratio: Some(0.04),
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
async fn sim_20_workstation_32t_256gib_solo_100pct_waterfill_fast_quiet_gate_and_no_arc_ui() {
    // 32T / 256 GiB `build-host` (DiskOnly, non-ZFS):
    // - 8-way parallel wave (1 long CP llvm + 7 peers) water-fills B_green=28 immediately across
    //   all 8 jobs with CP weighting (no greedy 2-job starvation).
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
        host_cpu_busy_ratio: Some(0.04),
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
    let wave_launches: Vec<&LaunchRecord> = launches
        .iter()
        .filter(|l| wave.contains(&l.drv_path))
        .collect();
    assert_eq!(wave_launches.len(), 8);
    // All 8 wave derivations must launch concurrently at t=0 (zero greedy 2-job starvation!).
    assert!(
        wave_launches.iter().all(|l| l.launched_at_sec < 0.5),
        "all 8 wave jobs should launch immediately via water-filling: {wave_launches:?}"
    );
    let wave_cores_sum: u16 = wave_launches.iter().map(|l| l.cores).sum();
    assert_eq!(
        wave_cores_sum, 28,
        "water-filling across 8 jobs must pack exact B_green=28 cores"
    );
    let llvm_cores = wave_launches
        .iter()
        .find(|l| l.drv_path == llvm)
        .unwrap()
        .cores;
    let max_peer_cores = wave_launches
        .iter()
        .filter(|l| l.drv_path != llvm)
        .map(|l| l.cores)
        .max()
        .unwrap();
    assert!(
        llvm_cores > max_peer_cores,
        "CP-weighted water-filling should award more cores to long CP llvm ({llvm_cores}) than short peers (max {max_peer_cores})"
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
        host_cpu_busy_ratio: Some(0.02),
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
    // 32T host (`B_green=28`): water-filling lookahead must reserve 1 core per `Serial` peer
    // (`25 + 1 + 1 + 1 = 28`) so all 4 co-launch immediately instead of starving `Serial` jobs.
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
    assert_eq!(
        llvm_launch.cores, 25,
        "Parallel job must leave 3 cores (28 - 3 = 25) for the 3 ready Serial peers"
    );

    for s in [&s1, &s2, &s3] {
        let launch = launches.iter().find(|l| &l.drv_path == s).unwrap();
        assert_eq!(launch.mode, ScheduleMode::Serial);
        assert_eq!(launch.cores, 1);
        assert!(
            launch.launched_at_sec < 0.5,
            "Serial build {s} was starved behind higher-CP Parallel job (launched at {:.2}s)",
            launch.launched_at_sec
        );
    }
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
async fn sim_24_warm_arc_exempts_fetches_and_trivial_builds_while_pacing_heavy_builds() {
    // Warm ZFS ARC leaves MemAvailable (6 GiB) <= reserve (6.4 GiB) -> direct_ram_bytes == 0,
    // with 60 GiB reclaimable ARC. Fetch and Trivial builds must launch immediately with zero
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
    // - Calibrated `ColdPrior::Cuda` (4 GiB + 2.2 GiB/c -> 74.4 GiB at 32c <= 83.6 GiB) lets a
    //   solo CUDA compiler build saturate all 32 cores (previously capped at 25c under 3.2 GiB/c!).
    // - CUDA runtime-only wrapper (`cuda_cudart` without `cuda_nvcc`) gets `ColdPrior::Standard`
    //   instead of `ColdPrior::Cuda` while preserving `+cuda` pkg_key identity in SQLite.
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
        "tightened ColdPrior::Cuda (4G + 2.2G/c) should allow solo 32c on 83.6 GiB E_ram"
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
