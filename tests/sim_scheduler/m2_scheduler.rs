use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tempfile::TempDir;

use nix_pacer::config::policy::{BudgetsConfig, PolicyConfig, PolicyRule, RuleMatch};
use nix_pacer::scheduler::engine::{RunDagSidecar, SchedulerConfig, SchedulerEngine};
use nix_pacer::store::{Store, live_state_path, run_dag_sidecar_path};
use nix_pacer::supervisor::LiveStateFile;
use nix_pacer::types::{
    ActivateAction, BuildCancel, CoreSpec, DeferReason, DrvPath, DryRunPlan, ModeSource,
    RunOutcome, ScheduleMode, UiEvent, UiSink, UiSnapshot,
};

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, RecordingUi, SimAttemptBehavior, make_big_parallel_meta,
    make_drv, make_host_snapshot, make_meta, make_parallel_tooling_meta, temp_store,
};

#[tokio::test(start_paused = true)]
async fn sim_m2_dynamic_pool_priority_adapts_under_yellow_throttled_pool() {
    // Under Yellow pressure (yellow_core_budget = 8c on 32T host) and max_concurrent_jobs = 1:
    // - `wide_prereq` (10s) blocks 10 Standard fanout nodes (each 35s est, 112.5s 1c work):
    //     at 32c: down_bound = max(35, 1125/32 = 35.16) = 35.16 -> prio = 45.16s
    //     at  8c: down_bound = max(35, 1125/8 = 140.625) = 140.625 -> prio = 150.625s
    // - `chain_prereq` (10s) -> `chain_child` (parallel tooling, 40s serial + 40s par = 80s @ 1c?
    //   use single-core or manual_max_cores=1 so 80s stays 80s at both 32c and 8c):
    //     at 32c: down_bound = 80 -> prio = 90s (would rank FIRST under Green 32c)
    //     at  8c: down_bound = 80 -> prio = 90s (ranks SECOND under Yellow 8c!)
    let mut yellow_snap = make_host_snapshot(32, 128, 96);
    yellow_snap.psi_memory.some_avg10 = 12.0; // triggers Yellow band at startup

    let probe = Arc::new(FakeSystemProbe::new(yellow_snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let wide_prereq = make_drv('a', "wide-prereq");
    let chain_prereq = make_drv('b', "chain-prereq");
    let chain_child = make_drv('c', "chain-child");
    let top = make_drv('z', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        wide_prereq.clone(),
        make_parallel_tooling_meta(&wide_prereq, "wide-prereq", &[]),
    );
    metas.insert(
        chain_prereq.clone(),
        make_parallel_tooling_meta(&chain_prereq, "chain-prereq", &[]),
    );
    let mut child_meta = make_meta(&chain_child, "chain-child", &[&chain_prereq]);
    child_meta
        .env
        .insert("enableParallelBuilding".into(), "0".into());
    metas.insert(chain_child.clone(), child_meta);

    let mut to_build = vec![
        wide_prereq.clone(),
        chain_prereq.clone(),
        chain_child.clone(),
    ];
    let mut fan_drvs = Vec::new();
    for i in 0..10 {
        let name = format!("fanout-{i:02}");
        let d = DrvPath::from(format!("/nix/store/{:032x}-{name}-1.0.drv", i + 0x100));
        metas.insert(d.clone(), make_meta(&d, &name, &[&wide_prereq]));
        backend.set_attempts(&d, vec![SimAttemptBehavior::ok(1)]);
        to_build.push(d.clone());
        fan_drvs.push(d);
    }

    let mut top_deps: Vec<&DrvPath> = vec![&chain_child];
    top_deps.extend(fan_drvs.iter());
    metas.insert(top.clone(), make_meta(&top, "top", &top_deps));
    to_build.push(top.clone());

    for d in [&wide_prereq, &chain_prereq, &chain_child, &top] {
        backend.set_attempts(d, vec![SimAttemptBehavior::ok(1)]);
    }

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(32)),
            yellow_core_budget: Some(CoreSpec::Absolute(8)),
            max_concurrent_jobs: Some(1),
            ..Default::default()
        },
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("chain-child".into()),
                ..Default::default()
            },
            mode: Some(ScheduleMode::Serial),
            ..Default::default()
        }],
        ..Default::default()
    };

    // Seed an 80s serial profile for `chain-child` and 10s for prereqs so priorities match.
    let (_tmp, store) = temp_store();
    store
        .upsert_pkg_profile(&crate::harness::make_timing_profile(
            "chain-child",
            80.0,
            0.0,
            Some(1.0),
            Some(1),
            512,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&crate::harness::make_timing_profile(
            "wide-prereq",
            10.0,
            0.0,
            Some(1.0),
            Some(1),
            512,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&crate::harness::make_timing_profile(
            "chain-prereq",
            10.0,
            0.0,
            Some(1.0),
            Some(1),
            512,
        ))
        .unwrap();

    let (ui, _events) = RecordingUi::new();
    let mut cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    cfg.admission.yellow_pace_sec = 0.0;
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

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
    let idx_wide = launches
        .iter()
        .position(|l| l.drv_path == wide_prereq)
        .unwrap();
    let idx_chain = launches
        .iter()
        .position(|l| l.drv_path == chain_prereq)
        .unwrap();
    assert!(
        idx_wide < idx_chain,
        "under Yellow 8c budget, wide_prereq must launch before chain_prereq (launches: {launches:?})"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_m2_mid_run_is_mem_heavy_demotion_promotion_and_manual_preservation() {
    // 32 GiB host -> heavy threshold = 8 GiB.
    // Under Yellow pressure, two `is_mem_heavy` builds cannot co-schedule (HeavyCoScheduleBlocked).
    // 1. `big-pkg` #1 is statically BigParallel (~12 GiB predicted -> is_mem_heavy=true),
    //    but completes using only 256 MiB -> mid-run refresh DEMOTES `big-pkg` #2 to `is_mem_heavy=false`!
    //    So `big-pkg` #2 co-schedules alongside `real-heavy` (12 GiB) even under Yellow!
    // 2. `std-pkg` #1 is statically Standard (is_mem_heavy=false), completes using 12 GiB ->
    //    mid-run refresh PROMOTES `std-pkg` #2 to `is_mem_heavy=true`!
    // 3. `manual-pkg` #1 is Manual Parallel and finishes with PGO flag -> `manual-pkg` #2 strictly
    //    preserves `ModeSource::Manual` and `ScheduleMode::Parallel`.
    let mut yellow_snap = make_host_snapshot(32, 32, 26);
    yellow_snap.psi_memory.some_avg10 = 12.0; // Yellow band

    let probe = Arc::new(FakeSystemProbe::new(yellow_snap));
    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let big_1 = make_drv('1', "big-pkg");
    let big_2 = make_drv('2', "big-pkg");
    let real_heavy = make_drv('3', "real-heavy");
    let std_1 = make_drv('4', "std-pkg");
    let std_2 = make_drv('5', "std-pkg");
    let manual_1 = make_drv('6', "manual-pkg");
    let manual_2 = make_drv('7', "manual-pkg");
    let top = make_drv('8', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        big_1.clone(),
        make_big_parallel_meta(&big_1, "big-pkg", &[]),
    );
    metas.insert(
        big_2.clone(),
        make_big_parallel_meta(&big_2, "big-pkg", &[&big_1]),
    );
    metas.insert(
        real_heavy.clone(),
        make_big_parallel_meta(&real_heavy, "real-heavy", &[&big_1]),
    );
    metas.insert(std_1.clone(), make_meta(&std_1, "std-pkg", &[]));
    metas.insert(std_2.clone(), make_meta(&std_2, "std-pkg", &[&std_1]));
    metas.insert(manual_1.clone(), make_meta(&manual_1, "manual-pkg", &[]));
    metas.insert(
        manual_2.clone(),
        make_meta(&manual_2, "manual-pkg", &[&manual_1]),
    );
    metas.insert(
        top.clone(),
        make_meta(&top, "top", &[&big_2, &real_heavy, &std_2, &manual_2]),
    );

    backend.set_attempts(&big_1, vec![SimAttemptBehavior::ok(2).with_mem_mib(256)]);
    backend.set_attempts(&big_2, vec![SimAttemptBehavior::ok(4).with_mem_mib(256)]);
    backend.set_attempts(&real_heavy, vec![SimAttemptBehavior::ok(4).with_mem(12)]);
    backend.set_attempts(&std_1, vec![SimAttemptBehavior::ok(2).with_mem(12)]);
    backend.set_attempts(&std_2, vec![SimAttemptBehavior::ok(2).with_mem(12)]);
    let mut manual_beh = SimAttemptBehavior::ok(2).with_mem_mib(512);
    manual_beh.detected_flags.pgo = true;
    backend.set_attempts(&manual_1, vec![manual_beh]);
    backend.set_attempts(&manual_2, vec![SimAttemptBehavior::ok(2).with_mem_mib(512)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1)]);

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(16)),
            yellow_core_budget: Some(CoreSpec::Absolute(16)),
            max_concurrent_jobs: Some(4),
            ..Default::default()
        },
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("manual-pkg".into()),
                ..Default::default()
            },
            mode: Some(ScheduleMode::Parallel),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_tmp, store) = temp_store();
    let (ui, events) = RecordingUi::new();
    let mut cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    cfg.admission.yellow_pace_sec = 0.0;
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            big_1.clone(),
            big_2.clone(),
            real_heavy.clone(),
            std_1.clone(),
            std_2.clone(),
            manual_1.clone(),
            manual_2.clone(),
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

    let evs = events.lock().unwrap();
    let find_started = |drv: &DrvPath| {
        evs.iter()
            .find_map(|e| match e {
                UiEvent::BuildStarted {
                    drv_path,
                    mode,
                    mode_source,
                    is_mem_heavy,
                    ..
                } if drv_path == drv => Some((*mode, *mode_source, *is_mem_heavy)),
                _ => None,
            })
            .expect("BuildStarted event")
    };

    let (_, _, big1_heavy) = find_started(&big_1);
    let (_, _, big2_heavy) = find_started(&big_2);
    assert!(big1_heavy, "cold-start BigParallel big_1 starts heavy");
    assert!(
        !big2_heavy,
        "big_2 must be demoted from is_mem_heavy after big_1 used 256 MiB"
    );

    let (_, _, std1_heavy) = find_started(&std_1);
    let (_, _, std2_heavy) = find_started(&std_2);
    assert!(!std1_heavy, "cold-start Standard std_1 starts non-heavy");
    assert!(
        std2_heavy,
        "std_2 must be promoted to is_mem_heavy after std_1 used 12 GiB on 32 GiB host"
    );

    let (m2_mode, m2_src, _) = find_started(&manual_2);
    assert_eq!(m2_mode, ScheduleMode::Parallel);
    assert_eq!(m2_src, ModeSource::Manual);
}

#[tokio::test(start_paused = true)]
async fn sim_m2_live_json_dag_sidecar_phase_eta_and_defer_reason() {
    struct LiveCheckingUi {
        inner: RecordingUi,
        live_path: PathBuf,
        observed_live_files: Arc<Mutex<Vec<LiveStateFile>>>,
    }

    impl UiSink for LiveCheckingUi {
        fn on_event(&mut self, event: &UiEvent) {
            self.inner.on_event(event);
        }

        fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
            self.inner.on_snapshot(snapshot);
            if let Ok(raw) = std::fs::read_to_string(&self.live_path)
                && let Ok(parsed) = serde_json::from_str::<LiveStateFile>(&raw)
            {
                self.observed_live_files.lock().unwrap().push(parsed);
            }
        }

        fn finish(&mut self) {
            self.inner.finish();
        }
    }

    let state_dir_tmp = TempDir::new().unwrap();
    let state_dir = state_dir_tmp.path().to_path_buf();
    let db_path = state_dir.join("state.db");
    let live_path = live_state_path(&state_dir);

    let drv_a = make_drv('a', "phased-pkg");
    let drv_b = make_drv('b', "follower");

    // Run 1: seed phased sample + verify DAG sidecar creation and live.json lifecycle.
    {
        let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(16, 64, 48)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        let metas = BTreeMap::from([
            (drv_a.clone(), make_meta(&drv_a, "phased-pkg", &[])),
            (drv_b.clone(), make_meta(&drv_b, "follower", &[&drv_a])),
        ]);

        let mut beh_a = SimAttemptBehavior::ok(10).with_mem(1);
        beh_a.phase_steps = vec![
            (Duration::from_secs(2), "configurePhase".into(), 2.0),
            (Duration::from_secs(6), "buildPhase".into(), 48.0),
            (Duration::from_secs(2), "installPhase".into(), 50.0),
        ];
        backend.set_attempts(&drv_a, vec![beh_a]);
        backend.set_attempts(&drv_b, vec![SimAttemptBehavior::ok(2).with_mem_mib(128)]);

        let store = Store::open(&db_path).unwrap();
        let (rec_ui, _events, _snaps) = RecordingUi::with_snapshots();
        let observed_live = Arc::new(Mutex::new(Vec::new()));
        let ui = LiveCheckingUi {
            inner: rec_ui,
            live_path: live_path.clone(),
            observed_live_files: Arc::clone(&observed_live),
        };

        let mut cfg = SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        );
        cfg.state_dir = Some(state_dir.clone());
        cfg.ui_refresh_interval = Duration::from_millis(500);

        let mut engine = SchedulerEngine::new(cfg, backend, probe, store, Box::new(ui));
        let plan = DryRunPlan {
            to_build: vec![drv_a.clone(), drv_b.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&drv_b, &plan, metas.clone(), BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);

        // live.json must have been populated mid-run and unlinked on Drop.
        assert!(
            !live_path.exists(),
            "live.json must be removed after run finishes"
        );
        let live_records = observed_live.lock().unwrap();
        assert!(
            !live_records.is_empty(),
            "live.json should be written and readable mid-run"
        );
        assert_eq!(live_records[0].run_id, Some(res.run_id));
        assert_eq!(live_records[0].flake_ref, ".#workstation");
        assert!(live_records[0].snapshot.timestamp_unix > 0);

        // DAG sidecar must exist with exact schema fields matching dry_run and metas.
        let sidecar_path = run_dag_sidecar_path(&state_dir, res.run_id);
        assert!(sidecar_path.exists());
        let sidecar: RunDagSidecar =
            serde_json::from_str(&std::fs::read_to_string(&sidecar_path).unwrap()).unwrap();
        assert_eq!(sidecar.run_id, res.run_id);
        assert_eq!(sidecar.flake_ref, ".#workstation");
        assert_eq!(sidecar.top_drv, drv_b);
        assert_eq!(sidecar.dry_run, plan);
        assert_eq!(sidecar.metas, metas);
    }

    // Run 2: trigger Yellow pacing (`DeferReason::YellowPacing`) + phase-progress ETA on phased-pkg.
    {
        let mut yellow_snap = make_host_snapshot(16, 64, 48);
        yellow_snap.psi_memory.some_avg10 = 12.0; // Yellow band

        let probe = Arc::new(FakeSystemProbe::new(yellow_snap));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

        let drv_a2 = make_drv('c', "phased-pkg");
        let drv_w2 = make_drv('d', "paced-peer");
        let drv_top2 = make_drv('e', "top2");
        let metas = BTreeMap::from([
            (drv_a2.clone(), make_meta(&drv_a2, "phased-pkg", &[])),
            (drv_w2.clone(), make_meta(&drv_w2, "paced-peer", &[])),
            (
                drv_top2.clone(),
                make_meta(&drv_top2, "top2", &[&drv_a2, &drv_w2]),
            ),
        ]);

        // Run 2's configurePhase is quick (0.5s), then enters buildPhase (6s).
        let mut beh_a2 = SimAttemptBehavior::ok(8).with_mem(1);
        beh_a2.phase_steps = vec![
            (Duration::from_millis(500), "configurePhase".into(), 1.0),
            (Duration::from_secs(6), "buildPhase".into(), 24.0),
            (Duration::from_secs(2), "installPhase".into(), 26.0),
        ];
        backend.set_attempts(&drv_a2, vec![beh_a2]);
        backend.set_attempts(&drv_w2, vec![SimAttemptBehavior::ok(2).with_mem_mib(128)]);
        backend.set_attempts(&drv_top2, vec![SimAttemptBehavior::ok(1)]);

        let store = Store::open(&db_path).unwrap();
        let (rec_ui, _events, snapshots) = RecordingUi::with_snapshots();
        let mut cfg = SchedulerConfig::new(
            PolicyConfig::default(),
            ".#workstation",
            ActivateAction::Build,
        );
        cfg.state_dir = Some(state_dir.clone());
        cfg.ui_refresh_interval = Duration::from_millis(500);
        // Keep yellow_pace_sec = 5s so `paced-peer` experiences DeferReason::YellowPacing.
        cfg.admission.yellow_pace_sec = 5.0;

        let mut engine = SchedulerEngine::new(cfg, backend, probe, store, Box::new(rec_ui));
        let plan = DryRunPlan {
            to_build: vec![drv_a2.clone(), drv_w2.clone(), drv_top2.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let res = engine
            .run(&drv_top2, &plan, metas, BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(res.outcome, RunOutcome::Succeeded);
        assert!(!live_path.exists());

        let snaps = snapshots.lock().unwrap();
        assert!(
            snaps
                .iter()
                .any(|s| s.defer_reason == Some(DeferReason::YellowPacing)),
            "expected YellowPacing defer_reason surfaced in UiSnapshot"
        );
        assert_eq!(
            snaps.last().unwrap().defer_reason,
            None,
            "final snapshot after completion must clear defer_reason"
        );

        let build_phase_rems: Vec<f64> = snaps
            .iter()
            .flat_map(|s| s.active_builds.iter())
            .filter(|b| b.drv_path == drv_a2 && b.phase.as_deref() == Some("buildPhase"))
            .filter_map(|b| b.remaining_sec)
            .collect();
        assert!(
            !build_phase_rems.is_empty(),
            "expected remaining_sec populated during buildPhase"
        );
        // Verify remaining_sec monotonically decreases as buildPhase progresses.
        assert!(
            build_phase_rems.first().unwrap() > build_phase_rems.last().unwrap(),
            "expected decreasing phase-aware ETA: {build_phase_rems:?}"
        );
    }
}
