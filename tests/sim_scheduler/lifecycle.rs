//! Core scheduler lifecycle, pressure/preemption, failure/OOM handling, cancellation,
//! and closed-loop empirical profiling simulations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;

use nix_pacer::config::policy::{
    BudgetsConfig, PolicyConfig, PolicyRule, QuietGateConfig, RuleMatch,
};
use nix_pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use nix_pacer::store::Store;
use nix_pacer::types::{
    ActivateAction, AttributionSource, BuildCancel, CgroupStats, CoreSpec, DrainTarget, DrvPath,
    DrvStateStatus, DryRunPlan, FailureClass, GIB, ModeSource, OomAttributionSource, PkgKey,
    RunOutcome, ScheduleMode, StorePath, TelemetryCompleteness, UiEvent, ZfsArc,
};

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, LaunchRecord, RecordingUi, SimAttemptBehavior,
    healthy_snapshot, make_drv, make_lightweight_meta, make_meta, seed_calibrated_profile,
    temp_store,
};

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

#[tokio::test(start_paused = true)]
async fn sim_17_store_path_missing_halts_without_retry_poisoning_or_profile_corruption() {
    let dir = tempfile::TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");

    let vanished = make_drv('1', "libreoffice-26.8.3.1-wrapped");
    let slow_sibling = make_drv('2', "slow-sibling");
    let downstream = make_drv('3', "downstream");
    let top = make_drv('4', "top");

    let mut metas = BTreeMap::new();
    let mut vanished_meta = make_meta(&vanished, "libreoffice", &[]);
    vanished_meta.name = "libreoffice-26.8.3.1-wrapped".to_owned();
    vanished_meta.version = "26.8.3.1-wrapped".to_owned();
    vanished_meta
        .env
        .insert("version".to_owned(), "26.8.3.1-wrapped".to_owned());
    metas.insert(vanished.clone(), vanished_meta);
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
        make_meta(&top, "top", &[&vanished, &downstream]),
    );

    let plan = DryRunPlan {
        to_build: vec![
            vanished.clone(),
            slow_sibling.clone(),
            downstream.clone(),
            top.clone(),
        ],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };

    // Pre-seed an existing empirical profile for `libreoffice-wrapped` so we can verify an
    // environmental `StorePathMissing` abort never overwrites or corrupts `pkg_profiles`.
    let baseline_profile = {
        let store = Store::open(&db_path).unwrap();
        seed_calibrated_profile(&store, "libreoffice-wrapped", 120.0, 1, 1, 4);
        store
            .get_pkg_profile(&PkgKey::from("libreoffice-wrapped"))
            .unwrap()
            .unwrap()
    };

    // Run 1: `vanished` fails pre-build (`last_phase = None`) with Nix GC missing-drv stderr.
    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

        let mut missing = SimAttemptBehavior::ok(1);
        missing.exit_code = 1;
        missing.succeeded = false;
        missing.last_phase = None;
        missing.log_tail = vec![
            "don't know how to build these paths:".to_owned(),
            format!("  {}", vanished.as_str()),
            format!(
                "error: failed to obtain derivation of '{}'",
                vanished.as_str()
            ),
        ];

        backend.set_attempts(&vanished, vec![missing]);
        backend.set_attempts(&slow_sibling, vec![SimAttemptBehavior::ok(60)]);
        backend.set_attempts(&downstream, vec![SimAttemptBehavior::ok(5)]);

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

        let caller_cancel = BuildCancel::new();
        let res = engine
            .run(&top, &plan, metas.clone(), caller_cancel.clone())
            .await
            .unwrap();

        assert_eq!(res.outcome, RunOutcome::AbortedStorePathMissing);
        assert!(
            !caller_cancel.graceful.is_cancelled(),
            "internal StorePathMissing abort must not mutate caller BuildCancel"
        );
        assert_eq!(res.retry_attempts, 0, "StorePathMissing must never retry");
        assert_eq!(
            backend
                .launches()
                .iter()
                .filter(|l| l.drv_path == vanished)
                .count(),
            1,
            "vanished derivation must not trigger a pointless solo retry"
        );
        assert!(
            !backend.launches().iter().any(|l| l.drv_path == downstream),
            "downstream builds must halt immediately on StorePathMissing"
        );

        let recorded_events = events.lock().unwrap();
        assert!(
            recorded_events.iter().any(|ev| matches!(
                ev,
                UiEvent::Warning { message }
                    if message.contains("/nix/store") && message.contains("--retry-failed")
            )),
            "expected actionable Warning event for StorePathMissing, got: {recorded_events:?}"
        );

        let store = engine.into_store();
        assert_eq!(
            store.get_run(res.run_id).unwrap().unwrap().outcome,
            RunOutcome::AbortedStorePathMissing
        );
        let drv_state = store.get_drv_state(&vanished).unwrap().unwrap();
        assert_eq!(
            drv_state.status,
            DrvStateStatus::Interrupted,
            "StorePathMissing must persist Interrupted, NEVER FailedPermanent"
        );
        assert_eq!(
            drv_state.last_failure_class,
            Some(FailureClass::StorePathMissing)
        );
        assert!(
            store
                .list_drv_states_by_status(DrvStateStatus::FailedPermanent)
                .unwrap()
                .is_empty(),
            "drv_state must have zero FailedPermanent rows after StorePathMissing"
        );

        // Build sample IS recorded for `nix-pacer trace`, while `pkg_profiles` stays untouched.
        let samples = store.list_samples_for_run(res.run_id).unwrap();
        assert!(samples.iter().any(|s| {
            s.drv_path == vanished && s.failure_class == Some(FailureClass::StorePathMissing)
        }));
        assert_eq!(
            store
                .get_pkg_profile(&PkgKey::from("libreoffice-wrapped"))
                .unwrap(),
            Some(baseline_profile)
        );
    }

    // Run 2 on the same DB WITHOUT `--retry-failed`: every derivation builds cleanly.
    {
        let probe = Arc::new(FakeSystemProbe::new(healthy_snapshot(96)));
        let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
        backend.set_attempts(&vanished, vec![SimAttemptBehavior::ok(2)]);
        backend.set_attempts(&slow_sibling, vec![SimAttemptBehavior::ok(2)]);
        backend.set_attempts(&downstream, vec![SimAttemptBehavior::ok(2)]);
        backend.set_attempts(&top, vec![SimAttemptBehavior::ok(2)]);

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
        assert_eq!(res.stats.realized, 4);

        // After a clean build, the prior `StorePathMissing` trace sample must not inflate sample_count.
        let store = engine.into_store();
        let updated_prof = store
            .get_pkg_profile(&PkgKey::from("libreoffice-wrapped"))
            .unwrap()
            .unwrap();
        assert_eq!(updated_prof.sample_count, 1);
        assert_eq!(updated_prof.consecutive_clean_passes, 1);
    }
}
