use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

use crate::config::matcher::PolicyMatcher;
use crate::config::policy::{BudgetsConfig, PolicyConfig};
use crate::control::admission::AdmissionController;
use crate::control::drain::DrainController;
use crate::dag::graph::{BuildDag, DagNode, DagNodeSpec};
use crate::probe::stub::StubProbe;
use crate::store::db::Store;
use crate::types::{
    Accelerator, ActivateAction, ActiveBuild, AttributionSource, BuildCancel, BuildKind,
    BuildOutcome, BuildRequest, CgroupSample, CgroupStats, DaemonConfig, DeferReason, DrvMeta,
    DrvPath, DryRunPlan, FailureClass, GIB, HostCapabilities, MIB, MemInfo, ModeSource, NixBackend,
    NixPassthroughArgs, NodeState, OomAttributionSource, PhaseProgressProfile, PhaseSpan, PkgKey,
    PkgProfile, PressureBand, PsiMetric, ScheduleMode, StorePath, SystemSnapshot, UiEvent, UiSink,
    UiSnapshot, WorkerEvent,
};

use super::tracker::{
    FailureLogMetadata, MAX_FILENAME_COMPONENT_LEN, RunningBuildTracker, TrackerInit,
    sanitize_filename_component, write_failure_log,
};
use super::{
    RunState, SchedulerConfig, SchedulerEngine, build_phase_progress_profiles, scale_phase_profile,
};
use crate::scheduler::dispatch_common::{
    EffectiveCores, compute_effective_cores, node_to_launch_candidate, node_to_sizer_candidate,
};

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
        content.contains("# drv: /nix/store/0123456789abcdef0123456789abcdef-broken-pkg-1.0.drv")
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
    let mut tracker = RunningBuildTracker::new(TrackerInit {
        drv_path: drv,
        pkg_key: PkgKey::from("demo"),
        child_cancel: BuildCancel::new(),
        out_link: None,
        started_unix: 1000,
        started_ms: 1_000_000,
        host_threads: 16,
        slice_oom_kills_at_start: None,
    });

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
fn running_tracker_peak_active_cores_2s_window_filters_short_jitter_and_clamps_to_host_threads() {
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
    let mut short_tracker = RunningBuildTracker::new(TrackerInit {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from("burst"),
        child_cancel: BuildCancel::new(),
        out_link: None,
        started_unix: 1000,
        started_ms: 1_000_000,
        host_threads: 16,
        slice_oom_kills_at_start: None,
    });
    short_tracker.record_sample(&sample_cpu(0.2), 0.2);
    short_tracker.record_sample(&sample_cpu(3.0), 0.4);
    short_tracker.record_sample(&sample_cpu(3.2), 1.0); // span = 0.8s < 1.0s
    assert_eq!(short_tracker.to_summary().peak_active_cores, None);

    // Steady 8-core compile burst over 2.0s window -> peak_active_cores == 8.0.
    let mut tracker = RunningBuildTracker::new(TrackerInit {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from("burst"),
        child_cancel: BuildCancel::new(),
        out_link: None,
        started_unix: 1000,
        started_ms: 1_000_000,
        host_threads: 16,
        slice_oom_kills_at_start: None,
    });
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
    let mut log_only_tracker = RunningBuildTracker::new(TrackerInit {
        drv_path: drv,
        pkg_key: PkgKey::from("logonly"),
        child_cancel: BuildCancel::new(),
        out_link: None,
        started_unix: 1000,
        started_ms: 1_000_000,
        host_threads: 16,
        slice_oom_kills_at_start: None,
    });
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
        drv_path: drv,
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
        updated_at: 1_700_000_000,
    };

    let reprobe = BTreeSet::new();
    let sc_live = node_to_sizer_candidate(&node, Some(&fresh_profile), Some(&reprobe), true);
    assert_eq!(sc_live.timing.serial_sec, 18.0);
    assert_eq!(sc_live.timing.parallel_work_sec, 320.0);
    assert_eq!(sc_live.timing.max_useful_cores, Some(14));
    assert_eq!(sc_live.downstream_compute_count, 12);
    assert_eq!(sc_live.downstream_compute_work_sec, 2_400.0);

    // With auto_apply_profiles = false, empirical timing still refreshes while empirical
    // max_useful_cores cap resets to build_kind default (None for Standard).
    let lc_no_auto =
        node_to_launch_candidate(&node, Some(&fresh_profile), Some(&reprobe), false, false);
    assert_eq!(lc_no_auto.sizer.timing.serial_sec, 18.0);
    assert_eq!(lc_no_auto.sizer.timing.parallel_work_sec, 320.0);
    assert_eq!(lc_no_auto.sizer.timing.max_useful_cores, None);
    assert_eq!(lc_no_auto.sizer.downstream_compute_count, 12);
    assert_eq!(lc_no_auto.sizer.downstream_compute_work_sec, 2_400.0);
    assert!(!lc_no_auto.is_lightweight);
    assert!(!lc_no_auto.quiet_host);
    assert!(!lc_no_auto.force_solo);
}

#[test]
fn phase_transitions_persist_safe_tail_across_post_fixup_hooks_and_restore_on_install_check() {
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
            _gcroot_dir: Option<&Path>,
            _extra: &NixPassthroughArgs,
            _cancel: BuildCancel,
        ) -> Result<Vec<PathBuf>> {
            Ok(Vec::new())
        }
        async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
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
            predicted_peak_bytes: 8 * GIB,
            live_commit_bytes: 2 * GIB,
            ram_commit_bytes: 2 * GIB,
            est_wall_sec: 120.0,
            slack_sec: 0.0,
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 60.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        },
    )
    .expect("mark_started");

    let mut trackers = BTreeMap::new();
    trackers.insert(
        drv.clone(),
        RunningBuildTracker::new(TrackerInit {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("qtbase"),
            child_cancel: BuildCancel::new(),
            out_link: None,
            started_unix: 1_700_000_000,
            started_ms: 1_700_000_000_000,
            host_threads: 32,
            slice_oom_kills_at_start: None,
        }),
    );

    let (worker_tx, _worker_rx) = mpsc::channel(8);
    let caps = HostCapabilities {
        host_threads: 32,
        online_threads: 32,
        mem_total_bytes: 128 * GIB,
        ..Default::default()
    };
    let snapshot = SystemSnapshot {
        timestamp_unix: 1_700_000_060,
        mem: MemInfo {
            mem_total_bytes: 128 * GIB,
            mem_available_bytes: 80 * GIB,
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
        matcher: PolicyMatcher::new(&PolicyConfig::default()).unwrap(),
        phase_profiles: BTreeMap::new(),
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
        last_defer_reason: None,
        live_guard: None,
        live_warned: false,
        retry_attempts: 0,
        preemptions: 0,
        completed_builds: Vec::new(),
        shutting_down: false,
        abort_reason: None,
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
            slack_sec: 0.0,
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 10.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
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
        EffectiveCores {
            cores_used: 32,
            core_budget: 32,
        }
    );

    // 2. Single build at 32c after pressure drops to Yellow (green=16, solo=16) -> (32, 16).
    assert_eq!(
        compute_effective_cores(std::slice::from_ref(&solo_32), &yellow_admission, 32),
        EffectiveCores {
            cores_used: 32,
            core_budget: 16,
        }
    );

    // 3. Concurrent builds with temporary installCheckPhase overlap
    //    (cores_used=36, green=30, solo=32) -> (36, 30), never inflated to 36 or 32.
    let mut qt_check = make_active("qtbase", ScheduleMode::Parallel, false, 24);
    qt_check.update_phase(Some("fixupPhase".into()));
    qt_check.update_phase(Some("installCheckPhase".into()));
    let concurrent_12 = make_active("peer-pkg", ScheduleMode::Parallel, false, 12);
    assert_eq!(
        compute_effective_cores(&[qt_check, concurrent_12], &green_admission, 32),
        EffectiveCores {
            cores_used: 36,
            core_budget: 30,
        }
    );

    // 4. Concurrent builds when pressure drops to Yellow (cores_used=30, green=16, solo=16)
    //    -> (30, 16).
    let peer_a = make_active("peer-a", ScheduleMode::Parallel, false, 15);
    let peer_b = make_active("peer-b", ScheduleMode::Parallel, false, 15);
    assert_eq!(
        compute_effective_cores(&[peer_a.clone(), peer_b], &yellow_admission, 32),
        EffectiveCores {
            cores_used: 30,
            core_budget: 16,
        }
    );

    // 5. Single build at 15c <= green=30 -> (15, 30).
    assert_eq!(
        compute_effective_cores(&[peer_a], &green_admission, 32),
        EffectiveCores {
            cores_used: 15,
            core_budget: 30,
        }
    );

    // 6. Fast-lane (Fetch + Lightweight) builds alongside a single 32c solo build
    //    keep active_compute == 1 -> (32, 32).
    let fetch_job = make_active("src-tarball", ScheduleMode::Fetch, false, 1);
    let lightweight_job = make_active("wrap-bin", ScheduleMode::Parallel, true, 1);
    assert_eq!(
        compute_effective_cores(&[solo_32, fetch_job, lightweight_job], &green_admission, 32),
        EffectiveCores {
            cores_used: 32,
            core_budget: 32,
        }
    );

    // Extra guard: single build exceeding solo_budget never stretches denominator past solo_budget,
    // and idle builds report active budget cleanly.
    let oversub_solo = make_active("oversub", ScheduleMode::Parallel, false, 36);
    assert_eq!(
        compute_effective_cores(&[oversub_solo], &green_admission, 32),
        EffectiveCores {
            cores_used: 36,
            core_budget: 32,
        }
    );
    let empty: &[ActiveBuild] = &[];
    assert_eq!(
        compute_effective_cores(empty, &green_admission, 32),
        EffectiveCores {
            cores_used: 0,
            core_budget: 30,
        }
    );
    assert_eq!(
        compute_effective_cores(empty, &yellow_admission, 32),
        EffectiveCores {
            cores_used: 0,
            core_budget: 16,
        }
    );
}

#[test]
fn phase_progress_profile_aggregation_and_serial_aware_scaling() {
    let rows = vec![
        (
            PkgKey::from("gcc"),
            r#"{"unpackPhase":2.0,"configurePhase":8.0,"buildPhase":100.0,"fixupPhase":5.0}"#
                .to_owned(),
            115.0,
            8,
        ),
        (
            PkgKey::from("gcc"),
            r#"{"unpackPhase":2.0,"configurePhase":8.0,"buildPhase":60.0,"fixupPhase":5.0}"#
                .to_owned(),
            75.0,
            16,
        ),
        // Empty / invalid rows must be skipped without diluting averages.
        (PkgKey::from("gcc"), "{}".to_owned(), 0.5, 1),
        (PkgKey::from("gcc"), "not-json".to_owned(), 1.0, 1),
    ];

    let profiles = build_phase_progress_profiles(rows);
    let gcc = profiles.get(&PkgKey::from("gcc")).expect("gcc profile");
    assert!((gcc.phase_durations_sec["unpackPhase"] - 2.0).abs() < 1e-9);
    assert!((gcc.phase_durations_sec["configurePhase"] - 8.0).abs() < 1e-9);
    assert!((gcc.phase_durations_sec["buildPhase"] - 80.0).abs() < 1e-9);
    assert!((gcc.phase_durations_sec["fixupPhase"] - 5.0).abs() < 1e-9);
    assert!((gcc.total_profiled_sec - 95.0).abs() < 1e-9);

    // Serial phases (`unpackPhase=2`, `configurePhase=8`, `fixupPhase=5`, sum=15s) stay invariant
    // while parallel `buildPhase` absorbs the scaled target wall time (`55 - 15 = 40s`).
    let scaled = scale_phase_profile(gcc, 55.0);
    assert!((scaled.phase_durations_sec["unpackPhase"] - 2.0).abs() < 1e-9);
    assert!((scaled.phase_durations_sec["configurePhase"] - 8.0).abs() < 1e-9);
    assert!((scaled.phase_durations_sec["fixupPhase"] - 5.0).abs() < 1e-9);
    assert!((scaled.phase_durations_sec["buildPhase"] - 40.0).abs() < 1e-9);
    assert!((scaled.total_profiled_sec - 55.0).abs() < 1e-9);

    // If target wall time <= serial sum, falls back cleanly to uniform proportional scaling.
    let tiny = scale_phase_profile(gcc, 9.5);
    assert!((tiny.total_profiled_sec - 9.5).abs() < 1e-9);
    assert!((tiny.phase_durations_sec["buildPhase"] - 8.0).abs() < 1e-9);
}

#[tokio::test(start_paused = true)]
async fn system_tick_updates_active_slacks_and_ui_snapshot_retains_defer_and_eta() {
    struct NullBackend;
    #[async_trait::async_trait]
    impl NixBackend for NullBackend {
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
            _gcroot_dir: Option<&Path>,
            _extra: &NixPassthroughArgs,
            _cancel: BuildCancel,
        ) -> Result<Vec<PathBuf>> {
            Ok(Vec::new())
        }
        async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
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

    let crit = DrvPath::from("/nix/store/11111111111111111111111111111111-crit-1.0.drv");
    let down = DrvPath::from("/nix/store/22222222222222222222222222222222-down-1.0.drv");
    let side = DrvPath::from("/nix/store/33333333333333333333333333333333-side-1.0.drv");

    let mk_meta = |drv: &DrvPath, name: &str, deps: &[&DrvPath]| DrvMeta {
        drv_path: drv.clone(),
        name: format!("{name}-1.0"),
        pname: name.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: "/bin/sh".into(),
        builder_args: Vec::new(),
        outputs: BTreeMap::new(),
        input_drvs: deps
            .iter()
            .map(|d| ((*d).clone(), vec!["out".into()]))
            .collect(),
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: Accelerator::None,
        has_pgo_markers: false,
    };
    let mk_spec = |drv: &DrvPath, name: &str, wall: f64| DagNodeSpec {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from(name),
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        build_kind: BuildKind::Standard,
        is_lightweight: false,
        manual_min_cores: None,
        manual_max_cores: None,
        timing: BuildKind::Standard.initial_timing(),
        max_retries: 1,
        is_mem_heavy: false,
        matched_rule: None,
        est_wall_sec: Some(wall),
        explicit_outputs: vec!["out".into()],
    };

    let metas = BTreeMap::from([
        (crit.clone(), mk_meta(&crit, "crit", &[])),
        (side.clone(), mk_meta(&side, "side", &[])),
        (down.clone(), mk_meta(&down, "down", &[&crit, &side])),
    ]);
    let specs = BTreeMap::from([
        (crit.clone(), mk_spec(&crit, "crit", 120.0)),
        (side.clone(), mk_spec(&side, "side", 30.0)),
        (down.clone(), mk_spec(&down, "down", 40.0)),
    ]);
    let mut dag = BuildDag::new(
        &[crit.clone(), side.clone(), down.clone()],
        &metas,
        specs,
        Some(&down),
        30,
    )
    .unwrap();

    let phase_profile = PhaseProgressProfile {
        phase_durations_sec: BTreeMap::from([
            ("configurePhase".to_owned(), 20.0),
            ("buildPhase".to_owned(), 100.0),
        ]),
        total_profiled_sec: 120.0,
    };
    let mk_active =
        |drv: &DrvPath, name: &str, wall: f64, prof: Option<PhaseProgressProfile>| ActiveBuild {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from(name),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: 2 * GIB,
            live_commit_bytes: 2 * GIB,
            ram_commit_bytes: 2 * GIB,
            est_wall_sec: wall,
            slack_sec: 0.0,
            phase_profile: prof,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 0.0,
            current_phase: Some("configurePhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 2,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        };
    dag.mark_started(&crit, mk_active(&crit, "crit", 120.0, Some(phase_profile)))
        .unwrap();
    dag.mark_started(&side, mk_active(&side, "side", 30.0, None))
        .unwrap();

    let (worker_tx, _worker_rx) = mpsc::channel(8);
    let caps = HostCapabilities {
        host_threads: 32,
        online_threads: 32,
        mem_total_bytes: 128 * GIB,
        ..Default::default()
    };
    let snapshot = SystemSnapshot {
        timestamp_unix: 1_700_000_000,
        mem: MemInfo {
            mem_total_bytes: 128 * GIB,
            mem_available_bytes: 80 * GIB,
            ..Default::default()
        },
        psi_cpu: Some(PsiMetric {
            some_avg10: 3.25,
            ..Default::default()
        }),
        user_psi_cpu: Some(PsiMetric {
            some_avg10: 1.75,
            ..Default::default()
        }),
        system_psi_cpu: Some(PsiMetric {
            some_avg10: 0.95,
            ..Default::default()
        }),
        non_build_busy_cores: Some(3.5),
        host_threads: 32,
        ..Default::default()
    };
    let mut trackers = BTreeMap::new();
    for (drv, name) in [(&crit, "crit"), (&side, "side")] {
        trackers.insert(
            drv.clone(),
            RunningBuildTracker::new(TrackerInit {
                drv_path: drv.clone(),
                pkg_key: PkgKey::from(name),
                child_cancel: BuildCancel::new(),
                out_link: None,
                started_unix: 1_700_000_000,
                started_ms: 1_700_000_000_000,
                host_threads: 32,
                slice_oom_kills_at_start: None,
            }),
        );
    }

    let mut state = RunState {
        run_id: 7,
        top_drv: down.clone(),
        start_instant: TokioInstant::now(),
        start_unix: 1_700_000_000,
        start_unix_ms: 1_700_000_000_000,
        dag,
        metas,
        profiles: BTreeMap::new(),
        matcher: PolicyMatcher::new(&PolicyConfig::default()).unwrap(),
        phase_profiles: BTreeMap::new(),
        reprobe_keys: BTreeSet::new(),
        caps: caps.clone(),
        snapshot: snapshot.clone(),
        admission: AdmissionController::new(BudgetsConfig::default(), caps.clone()),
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
        last_defer_reason: Some(DeferReason::YellowPacing),
        live_guard: None,
        live_warned: false,
        retry_attempts: 0,
        preemptions: 0,
        completed_builds: Vec::new(),
        shutting_down: false,
        abort_reason: None,
        probe_warned: false,
    };

    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(PolicyConfig::default(), ".#test", ActivateAction::Build),
        Arc::new(NullBackend),
        Arc::new(StubProbe::with_capabilities(snapshot, caps)),
        Store::open_in_memory().expect("in-memory store"),
        Box::new(NullUi),
    );

    tokio::time::advance(Duration::from_secs(10)).await;
    engine.handle_system_tick(&mut state).await.unwrap();

    // No Ready nodes exist (all remaining are Pending behind active builds), so try_dispatch
    // clears any stale defer_reason. Set one explicitly to verify build_ui_snapshot retains it.
    assert_eq!(state.last_defer_reason, None);
    state.last_defer_reason = Some(DeferReason::YellowPacing);

    let NodeState::Running(crit_active) = &state.dag.node(&crit).unwrap().state else {
        panic!("expected crit Running");
    };
    let NodeState::Running(side_active) = &state.dag.node(&side).unwrap().state else {
        panic!("expected side Running");
    };
    assert_eq!(crit_active.slack_sec, 0.0);
    assert!(
        (side_active.slack_sec - 90.0).abs() < 1e-6,
        "expected side slack ~90s, got {}",
        side_active.slack_sec
    );

    let ui_snap = state.build_ui_snapshot(10.0);
    assert_eq!(ui_snap.defer_reason, Some(DeferReason::YellowPacing));
    assert_eq!(ui_snap.base_core_budget, ui_snap.core_budget);
    assert_eq!(ui_snap.cpu_contention_trim, 0);
    assert_eq!(ui_snap.non_build_busy_cores, Some(3.5));
    assert_eq!(ui_snap.user_psi_cpu_some10, Some(1.75));
    assert_eq!(ui_snap.system_psi_cpu_some10, Some(0.95));
    assert_eq!(ui_snap.psi_cpu_some10, Some(3.25));
    assert!(ui_snap.timestamp_unix >= 1_700_000_010);
    let crit_summary = ui_snap
        .active_builds
        .iter()
        .find(|b| b.drv_path == crit)
        .unwrap();
    assert_eq!(crit_summary.active_cores, Some(8));
    assert!((crit_summary.remaining_sec.unwrap() - 110.0).abs() < 1e-6);
}

#[test]
fn build_ui_snapshot_populates_active_cores_across_oversub_tail_and_fast_lane() {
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
            _gcroot_dir: Option<&Path>,
            _extra: &NixPassthroughArgs,
            _cancel: BuildCancel,
        ) -> Result<Vec<PathBuf>> {
            Ok(Vec::new())
        }
        async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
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

    let oversub = DrvPath::from("/nix/store/11111111111111111111111111111111-ffmpeg-7.1.drv");
    let tailed = DrvPath::from("/nix/store/22222222222222222222222222222222-qtbase-6.8.drv");
    let light = DrvPath::from("/nix/store/33333333333333333333333333333333-wrap-1.0.drv");
    let fetched = DrvPath::from("/nix/store/44444444444444444444444444444444-src.tar.gz.drv");
    let top = DrvPath::from("/nix/store/55555555555555555555555555555555-top-1.0.drv");

    let mk_meta = |drv: &DrvPath, name: &str, deps: &[&DrvPath]| DrvMeta {
        drv_path: drv.clone(),
        name: format!("{name}-1.0"),
        pname: name.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: "/bin/sh".into(),
        builder_args: Vec::new(),
        outputs: BTreeMap::new(),
        input_drvs: deps
            .iter()
            .map(|d| ((*d).clone(), vec!["out".into()]))
            .collect(),
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: Accelerator::None,
        has_pgo_markers: false,
    };
    let mk_spec =
        |drv: &DrvPath, name: &str, mode: ScheduleMode, is_lightweight: bool| DagNodeSpec {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from(name),
            mode,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            build_kind: if is_lightweight {
                BuildKind::Lightweight
            } else if mode == ScheduleMode::Fetch {
                BuildKind::Fetch
            } else {
                BuildKind::Standard
            },
            is_lightweight,
            manual_min_cores: None,
            manual_max_cores: None,
            timing: BuildKind::Standard.initial_timing(),
            max_retries: 1,
            is_mem_heavy: false,
            matched_rule: None,
            est_wall_sec: Some(60.0),
            explicit_outputs: vec!["out".into()],
        };

    let metas = BTreeMap::from([
        (oversub.clone(), mk_meta(&oversub, "ffmpeg", &[])),
        (tailed.clone(), mk_meta(&tailed, "qtbase", &[])),
        (light.clone(), mk_meta(&light, "wrap", &[])),
        (fetched.clone(), mk_meta(&fetched, "src", &[])),
        (
            top.clone(),
            mk_meta(&top, "top", &[&oversub, &tailed, &light, &fetched]),
        ),
    ]);
    let specs = BTreeMap::from([
        (
            oversub.clone(),
            mk_spec(&oversub, "ffmpeg", ScheduleMode::Parallel, false),
        ),
        (
            tailed.clone(),
            mk_spec(&tailed, "qtbase", ScheduleMode::Parallel, false),
        ),
        (
            light.clone(),
            mk_spec(&light, "wrap", ScheduleMode::Parallel, true),
        ),
        (
            fetched.clone(),
            mk_spec(&fetched, "src", ScheduleMode::Fetch, false),
        ),
        (
            top.clone(),
            mk_spec(&top, "top", ScheduleMode::Parallel, true),
        ),
    ]);
    let mut dag = BuildDag::new(
        &[
            oversub.clone(),
            tailed.clone(),
            light.clone(),
            fetched.clone(),
            top.clone(),
        ],
        &metas,
        specs,
        Some(&top),
        30,
    )
    .unwrap();

    let mk_active = |drv: &DrvPath,
                     name: &str,
                     mode: ScheduleMode,
                     is_lightweight: bool,
                     assigned_cores: u16,
                     effective_core_footprint: u16,
                     phase: &str,
                     in_safe_tail: bool| ActiveBuild {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from(name),
        mode,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        force_solo: false,
        is_mem_heavy: false,
        is_lightweight,
        assigned_cores,
        effective_core_footprint,
        predicted_peak_bytes: GIB,
        live_commit_bytes: 512 * MIB,
        ram_commit_bytes: 512 * MIB,
        est_wall_sec: 60.0,
        slack_sec: 0.0,
        phase_profile: None,
        phase_started_elapsed_sec: 0.0,
        started_unix: 1_700_000_000,
        elapsed_sec: 15.0,
        current_phase: Some(phase.into()),
        in_safe_tail,
        attempt: 1,
        concurrent_jobs_max: 4,
        pressure_band_at_start: PressureBand::Green,
        preempting: false,
    };

    dag.mark_started(
        &oversub,
        mk_active(
            &oversub,
            "ffmpeg",
            ScheduleMode::Parallel,
            false,
            6,
            25,
            "checkPhase",
            false,
        ),
    )
    .unwrap();
    dag.mark_started(
        &tailed,
        mk_active(
            &tailed,
            "qtbase",
            ScheduleMode::Parallel,
            false,
            16,
            16,
            "fixupPhase",
            true,
        ),
    )
    .unwrap();
    dag.mark_started(
        &light,
        mk_active(
            &light,
            "wrap",
            ScheduleMode::Parallel,
            true,
            1,
            0,
            "fixupPhase",
            true,
        ),
    )
    .unwrap();
    dag.mark_started(
        &fetched,
        mk_active(
            &fetched,
            "src",
            ScheduleMode::Fetch,
            false,
            1,
            0,
            "buildPhase",
            false,
        ),
    )
    .unwrap();

    let (worker_tx, _worker_rx) = mpsc::channel(8);
    let caps = HostCapabilities {
        host_threads: 32,
        online_threads: 32,
        mem_total_bytes: 128 * GIB,
        ..Default::default()
    };
    let snapshot = SystemSnapshot {
        timestamp_unix: 1_700_000_015,
        mem: MemInfo {
            mem_total_bytes: 128 * GIB,
            mem_available_bytes: 96 * GIB,
            ..Default::default()
        },
        psi_cpu: Some(PsiMetric {
            some_avg10: 1.41,
            ..Default::default()
        }),
        user_psi_cpu: Some(PsiMetric {
            some_avg10: 0.0,
            ..Default::default()
        }),
        system_psi_cpu: Some(PsiMetric {
            some_avg10: 1.04,
            ..Default::default()
        }),
        non_build_busy_cores: Some(4.9),
        host_threads: 32,
        ..Default::default()
    };

    let state = RunState {
        run_id: 9,
        top_drv: top,
        start_instant: TokioInstant::now(),
        start_unix: 1_700_000_000,
        start_unix_ms: 1_700_000_000_000,
        dag,
        metas,
        profiles: BTreeMap::new(),
        matcher: PolicyMatcher::new(&PolicyConfig::default()).unwrap(),
        phase_profiles: BTreeMap::new(),
        reprobe_keys: BTreeSet::new(),
        caps: caps.clone(),
        snapshot,
        admission: AdmissionController::new(BudgetsConfig::default(), caps),
        drain: DrainController::new(Default::default()),
        running_trackers: BTreeMap::new(),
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
        last_defer_reason: None,
        live_guard: None,
        live_warned: false,
        retry_attempts: 0,
        preemptions: 0,
        completed_builds: Vec::new(),
        shutting_down: false,
        abort_reason: None,
        probe_warned: false,
    };

    let ui_snap = state.build_ui_snapshot(15.0);
    assert_eq!(ui_snap.cores_used, 26); // 25 + 1 + 0 + 0
    assert_eq!(ui_snap.user_psi_cpu_some10, Some(0.0));
    assert_eq!(ui_snap.system_psi_cpu_some10, Some(1.04));
    assert_eq!(ui_snap.psi_cpu_some10, Some(1.41));

    let find = |drv: &DrvPath| {
        ui_snap
            .active_builds
            .iter()
            .find(|b| &b.drv_path == drv)
            .unwrap()
    };
    let ffmpeg = find(&oversub);
    assert_eq!((ffmpeg.cores, ffmpeg.active_cores), (6, Some(25)));
    let qtbase = find(&tailed);
    assert_eq!((qtbase.cores, qtbase.active_cores), (16, Some(1)));
    let wrap = find(&light);
    assert_eq!((wrap.cores, wrap.active_cores), (1, Some(0)));
    let src = find(&fetched);
    assert_eq!((src.cores, src.active_cores), (1, Some(0)));
    let _ = DummyBackend;
}

#[tokio::test(start_paused = true)]
async fn incremental_phase_profile_refresh_updates_only_completed_pkg_and_ignores_failed_samples() {
    use crate::types::BuildSample;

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
            _gcroot_dir: Option<&Path>,
            _extra: &NixPassthroughArgs,
            _cancel: BuildCancel,
        ) -> Result<Vec<PathBuf>> {
            Ok(Vec::new())
        }
        async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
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

    let drv_a = DrvPath::from("/nix/store/11111111111111111111111111111111-pkg-a-1.0.drv");
    let drv_b = DrvPath::from("/nix/store/22222222222222222222222222222222-pkg-b-1.0.drv");
    let pkg_a = PkgKey::from("pkg-a");
    let pkg_b = PkgKey::from("pkg-b");
    let pkg_sentinel = PkgKey::from("sentinel-unrelated");

    let mk_meta = |drv: &DrvPath, name: &str| DrvMeta {
        drv_path: drv.clone(),
        name: format!("{name}-1.0"),
        pname: name.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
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
    let mk_spec = |drv: &DrvPath, name: &str| DagNodeSpec {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from(name),
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        build_kind: BuildKind::Standard,
        is_lightweight: false,
        manual_min_cores: None,
        manual_max_cores: None,
        timing: BuildKind::Standard.initial_timing(),
        max_retries: 1,
        is_mem_heavy: false,
        matched_rule: None,
        est_wall_sec: Some(50.0),
        explicit_outputs: vec!["out".into()],
    };

    let metas = BTreeMap::from([
        (drv_a.clone(), mk_meta(&drv_a, "pkg-a")),
        (drv_b.clone(), mk_meta(&drv_b, "pkg-b")),
    ]);
    let specs = BTreeMap::from([
        (drv_a.clone(), mk_spec(&drv_a, "pkg-a")),
        (drv_b.clone(), mk_spec(&drv_b, "pkg-b")),
    ]);
    let dag = BuildDag::new(&[drv_a.clone(), drv_b.clone()], &metas, specs, None, 16).unwrap();

    let store = Store::open_in_memory().unwrap();
    let run_id = store
        .create_run(".#test", None, ActivateAction::Build, &drv_a, 1000)
        .unwrap();

    let mk_sample =
        |drv: &DrvPath, pkg: &PkgKey, succeeded: bool, phases: &str, ts: i64| BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: drv.clone(),
            pkg_key: pkg.clone(),
            pname: pkg.as_str().to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 8,
            concurrent_jobs_max: 1,
            wall_sec: 50.0,
            phase_durations_json: phases.to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(100.0),
            cpu_sys_sec: Some(5.0),
            build_phase_cpu_sec: None,
            peak_active_cores: Some(7.0),
            peak_total_mem_bytes: Some(GIB),
            cgroup_memory_peak_bytes: Some(GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(8),
            io_read_bytes: None,
            io_write_bytes: None,
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: crate::types::TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: if succeeded { 0 } else { 1 },
            succeeded,
            failure_class: if succeeded {
                None
            } else {
                Some(FailureClass::DeterministicCompile)
            },
            failed_phase: None,
            log_path: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            host_mem_total_bytes: Some(64 * GIB),
            host_threads: Some(16),
            started_ms: ts * 1000,
            finished_ms: ts * 1000 + 50_000,
            finished_at: ts,
        };

    // Prior historical samples in SQLite:
    // - pkg-a succeeded once with buildPhase=40s
    // - pkg-a failed once with buildPhase=2s (must NOT dilute phase average)
    // - pkg-b succeeded with buildPhase=90s (in Store, but stale in memory vs sentinel check)
    store
        .insert_build_sample(&mk_sample(
            &drv_a,
            &pkg_a,
            true,
            r#"{"configurePhase":10.0,"buildPhase":40.0}"#,
            1010,
        ))
        .unwrap();
    store
        .insert_build_sample(&mk_sample(
            &drv_a,
            &pkg_a,
            false,
            r#"{"configurePhase":10.0,"buildPhase":2.0}"#,
            1020,
        ))
        .unwrap();
    store
        .insert_build_sample(&mk_sample(
            &drv_b,
            &pkg_b,
            true,
            r#"{"buildPhase":999.0}"#,
            1030,
        ))
        .unwrap();

    let (worker_tx, _worker_rx) = mpsc::channel(8);
    let caps = HostCapabilities {
        host_threads: 16,
        online_threads: 16,
        mem_total_bytes: 64 * GIB,
        ..Default::default()
    };
    let existing_b_profile = PhaseProgressProfile {
        phase_durations_sec: BTreeMap::from([("buildPhase".to_owned(), 77.0)]),
        total_profiled_sec: 77.0,
    };
    let sentinel_profile = PhaseProgressProfile {
        phase_durations_sec: BTreeMap::from([("installPhase".to_owned(), 12.0)]),
        total_profiled_sec: 12.0,
    };
    let mut state = RunState {
        run_id,
        top_drv: drv_a.clone(),
        start_instant: TokioInstant::now(),
        start_unix: 1000,
        start_unix_ms: 1_000_000,
        dag,
        metas,
        profiles: BTreeMap::new(),
        matcher: PolicyMatcher::new(&PolicyConfig::default()).unwrap(),
        phase_profiles: BTreeMap::from([
            (pkg_b.clone(), existing_b_profile.clone()),
            (pkg_sentinel.clone(), sentinel_profile.clone()),
        ]),
        reprobe_keys: BTreeSet::new(),
        caps: caps.clone(),
        snapshot: SystemSnapshot::default(),
        admission: AdmissionController::new(BudgetsConfig::default(), caps),
        drain: DrainController::new(Default::default()),
        running_trackers: BTreeMap::new(),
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
        last_defer_reason: None,
        live_guard: None,
        live_warned: false,
        retry_attempts: 0,
        preemptions: 0,
        completed_builds: Vec::new(),
        shutting_down: false,
        abort_reason: None,
        probe_warned: false,
    };

    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(PolicyConfig::default(), ".#test", ActivateAction::Build),
        Arc::new(DummyBackend),
        Arc::new(StubProbe::default()),
        store,
        Box::new(NullUi),
    );

    let new_active = ActiveBuild {
        drv_path: drv_a.clone(),
        pkg_key: pkg_a.clone(),
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        force_solo: false,
        is_mem_heavy: false,
        is_lightweight: false,
        assigned_cores: 8,
        effective_core_footprint: 8,
        predicted_peak_bytes: GIB,
        live_commit_bytes: GIB,
        ram_commit_bytes: GIB,
        est_wall_sec: 70.0,
        slack_sec: 0.0,
        phase_profile: None,
        phase_started_elapsed_sec: 0.0,
        started_unix: 1050,
        elapsed_sec: 70.0,
        current_phase: Some("buildPhase".into()),
        in_safe_tail: false,
        attempt: 1,
        concurrent_jobs_max: 1,
        pressure_band_at_start: PressureBand::Green,
        preempting: false,
    };
    let new_sample = mk_sample(
        &drv_a,
        &pkg_a,
        true,
        r#"{"configurePhase":10.0,"buildPhase":60.0}"#,
        1120,
    );

    engine
        .commit_completion_and_notify(&mut state, None, &new_sample, &new_active, 1120)
        .unwrap();

    // Only `pkg-a` was refreshed from the two succeeded samples (buildPhase avg = (40+60)/2 = 50s);
    // the failed sample (buildPhase=2s) did not skew it, and `pkg-b` / `sentinel` stayed untouched!
    let refreshed_a = state.phase_profiles.get(&pkg_a).expect("pkg-a profile");
    assert!((refreshed_a.phase_durations_sec["configurePhase"] - 10.0).abs() < 1e-9);
    assert!((refreshed_a.phase_durations_sec["buildPhase"] - 50.0).abs() < 1e-9);
    assert!((refreshed_a.total_profiled_sec - 60.0).abs() < 1e-9);
    assert_eq!(state.phase_profiles.get(&pkg_b), Some(&existing_b_profile));
    assert_eq!(
        state.phase_profiles.get(&pkg_sentinel),
        Some(&sentinel_profile)
    );
}

#[tokio::test(start_paused = true)]
async fn joined_worker_and_phase_change_emit_atomic_ui_and_live_snapshots_immediately() {
    use std::sync::Mutex;

    use crate::store::live_state_path;
    use crate::supervisor::live::{LiveStateFile, LiveStateGuard};
    use crate::types::BuildMetrics;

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
            _gcroot_dir: Option<&Path>,
            _extra: &NixPassthroughArgs,
            _cancel: BuildCancel,
        ) -> Result<Vec<PathBuf>> {
            Ok(Vec::new())
        }
        async fn load_derivations(&self, _drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
            unreachable!()
        }
        async fn run_build(
            &self,
            req: BuildRequest,
            _tx: mpsc::Sender<WorkerEvent>,
            _cancel: BuildCancel,
        ) -> Result<BuildOutcome> {
            Ok(BuildOutcome {
                drv_path: req.drv_path,
                exit_code: 0,
                succeeded: true,
                preempted: false,
                cancelled: false,
                wall_sec: 1.0,
                phase_durations: BTreeMap::new(),
                phase_timeline: Vec::new(),
                last_phase: None,
                detected_flags: Default::default(),
                log_tail: Vec::new(),
                realized_outputs: BTreeMap::new(),
                cgroup_summary: None,
                attribution_source: AttributionSource::LogOnly,
                telemetry_completeness: crate::types::TelemetryCompleteness::LogOnly,
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
            })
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

    struct CaptureUi {
        snaps: Arc<Mutex<Vec<UiSnapshot>>>,
        live_path: PathBuf,
        observed_live: Arc<Mutex<Vec<LiveStateFile>>>,
    }
    impl UiSink for CaptureUi {
        fn on_event(&mut self, _event: &UiEvent) {}
        fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
            self.snaps.lock().unwrap().push(snapshot.clone());
            let parsed: LiveStateFile =
                serde_json::from_str(&std::fs::read_to_string(&self.live_path).unwrap()).unwrap();
            self.observed_live.lock().unwrap().push(parsed);
        }
        fn finish(&mut self) {}
    }

    let tmp = TempDir::new().unwrap();
    let live_path = live_state_path(tmp.path());

    let drv1 = DrvPath::from("/nix/store/11111111111111111111111111111111-one-1.0.drv");
    let drv2 = DrvPath::from("/nix/store/22222222222222222222222222222222-two-1.0.drv");
    let mk_meta = |drv: &DrvPath, name: &str, deps: &[&DrvPath]| DrvMeta {
        drv_path: drv.clone(),
        name: format!("{name}-1.0"),
        pname: name.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: "/bin/sh".into(),
        builder_args: Vec::new(),
        outputs: BTreeMap::new(),
        input_drvs: deps
            .iter()
            .map(|d| ((*d).clone(), vec!["out".into()]))
            .collect(),
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: Accelerator::None,
        has_pgo_markers: false,
    };
    let mk_spec = |drv: &DrvPath, name: &str| DagNodeSpec {
        drv_path: drv.clone(),
        pkg_key: PkgKey::from(name),
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        build_kind: BuildKind::Standard,
        is_lightweight: false,
        manual_min_cores: None,
        manual_max_cores: None,
        timing: BuildKind::Standard.initial_timing(),
        max_retries: 1,
        is_mem_heavy: false,
        matched_rule: None,
        est_wall_sec: Some(60.0),
        explicit_outputs: vec!["out".into()],
    };

    let metas = BTreeMap::from([
        (drv1.clone(), mk_meta(&drv1, "one", &[])),
        (drv2.clone(), mk_meta(&drv2, "two", &[&drv1])),
    ]);
    let specs = BTreeMap::from([
        (drv1.clone(), mk_spec(&drv1, "one")),
        (drv2.clone(), mk_spec(&drv2, "two")),
    ]);
    let mut dag = BuildDag::new(
        &[drv1.clone(), drv2.clone()],
        &metas,
        specs,
        Some(&drv2),
        16,
    )
    .unwrap();
    dag.mark_started(
        &drv1,
        ActiveBuild {
            drv_path: drv1.clone(),
            pkg_key: PkgKey::from("one"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: GIB,
            live_commit_bytes: GIB,
            ram_commit_bytes: GIB,
            est_wall_sec: 60.0,
            slack_sec: 0.0,
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1000,
            elapsed_sec: 5.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        },
    )
    .unwrap();

    let store = Store::open_in_memory().unwrap();
    let run_id = store
        .create_run(".#test", None, ActivateAction::Build, &drv2, 1000)
        .unwrap();

    let (worker_tx, mut worker_rx) = mpsc::channel(8);
    let mut trackers = BTreeMap::new();
    trackers.insert(
        drv1.clone(),
        RunningBuildTracker::new(TrackerInit {
            drv_path: drv1.clone(),
            pkg_key: PkgKey::from("one"),
            child_cancel: BuildCancel::new(),
            out_link: None,
            started_unix: 1000,
            started_ms: 1_000_000,
            host_threads: 16,
            slice_oom_kills_at_start: None,
        }),
    );

    let caps = HostCapabilities {
        host_threads: 16,
        online_threads: 16,
        mem_total_bytes: 64 * GIB,
        ..Default::default()
    };
    let mut state = RunState {
        run_id,
        top_drv: drv2.clone(),
        start_instant: TokioInstant::now(),
        start_unix: 1000,
        start_unix_ms: 1_000_000,
        dag,
        metas,
        profiles: BTreeMap::new(),
        matcher: PolicyMatcher::new(&PolicyConfig::default()).unwrap(),
        phase_profiles: BTreeMap::new(),
        reprobe_keys: BTreeSet::new(),
        caps: caps.clone(),
        snapshot: SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 64 * GIB,
                mem_available_bytes: 48 * GIB,
                ..Default::default()
            },
            host_threads: 16,
            ..Default::default()
        },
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
        last_defer_reason: None,
        live_guard: Some(LiveStateGuard::new(
            tmp.path(),
            Some(run_id),
            ".#test",
            1000,
        )),
        live_warned: false,
        retry_attempts: 0,
        preemptions: 0,
        completed_builds: Vec::new(),
        shutting_down: false,
        abort_reason: None,
        probe_warned: false,
    };

    let snaps = Arc::new(Mutex::new(Vec::new()));
    let observed_live = Arc::new(Mutex::new(Vec::new()));
    let mut engine = SchedulerEngine::new(
        SchedulerConfig::new(PolicyConfig::default(), ".#test", ActivateAction::Build),
        Arc::new(DummyBackend),
        Arc::new(StubProbe::default()),
        store,
        Box::new(CaptureUi {
            snaps: Arc::clone(&snaps),
            live_path,
            observed_live: Arc::clone(&observed_live),
        }),
    );

    // 1. PhaseChanged immediately emits both `ui.on_snapshot` and updated `live.json`.
    engine
        .handle_worker_event_live(
            WorkerEvent::PhaseChanged {
                drv_path: drv1.clone(),
                phase: "fixupPhase".to_owned(),
                elapsed_sec: 6.0,
            },
            &mut state,
        )
        .await
        .unwrap();
    {
        let s = snaps.lock().unwrap();
        let l = observed_live.lock().unwrap();
        assert_eq!(s.len(), 1);
        assert_eq!(l.len(), 1);
        assert_eq!(s[0], l[0].snapshot);
        assert_eq!(s[0].cores_used, 1);
        assert_eq!(s[0].active_builds.len(), 1);
        assert_eq!(s[0].active_builds[0].phase.as_deref(), Some("fixupPhase"));
        assert_eq!(s[0].active_builds[0].active_cores, Some(1));
    }

    // 2. Joined worker immediately emits atomic snapshot reflecting completion + dispatch of `drv2`.
    let handle = state.join_set.spawn(async move {
        (
            drv1,
            Ok(BuildOutcome {
                drv_path: DrvPath::from("/nix/store/11111111111111111111111111111111-one-1.0.drv"),
                exit_code: 0,
                succeeded: true,
                preempted: false,
                cancelled: false,
                wall_sec: 7.0,
                phase_durations: BTreeMap::new(),
                phase_timeline: Vec::new(),
                last_phase: Some("fixupPhase".into()),
                detected_flags: Default::default(),
                log_tail: Vec::new(),
                realized_outputs: BTreeMap::new(),
                cgroup_summary: None,
                attribution_source: AttributionSource::LogOnly,
                telemetry_completeness: crate::types::TelemetryCompleteness::LogOnly,
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
            }),
        )
    });
    let joined = state.join_set.join_next().await.unwrap();
    let _ = handle;
    engine
        .handle_joined_worker(joined, &mut worker_rx, &mut state)
        .await
        .unwrap();

    let s = snaps.lock().unwrap();
    let l = observed_live.lock().unwrap();
    assert_eq!(s.len(), 2);
    assert_eq!(l.len(), 2);
    assert_eq!(s[1], l[1].snapshot);
    assert_eq!(s[1].realized, 1);
    assert_eq!(s[1].active_builds.len(), 1);
    assert_eq!(s[1].active_builds[0].drv_path, drv2);
    assert_eq!(s[1].cores_used, s[1].active_builds[0].cores);
    let _ = BuildMetrics::default();
}
