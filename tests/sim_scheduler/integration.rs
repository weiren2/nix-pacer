use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use nix_pacer::config::policy::{BudgetsConfig, PolicyConfig, PolicyRule, RuleMatch};
use nix_pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use nix_pacer::types::{
    ActivateAction, BuildCancel, CoreSpec, DeferReason, DryRunPlan, GIB, PsiMetric, RunOutcome,
    UiEvent, UiSnapshot,
};
use nix_pacer::ui::ansi::render_footer_lines;

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, RecordingUi, SimAttemptBehavior, make_drv, make_host_snapshot,
    make_lightweight_meta, make_meta, make_parallel_tooling_meta, make_timing_profile, temp_store,
};

#[tokio::test(start_paused = true)]
async fn sim_cpu_contention_trimming_reflected_in_ui_snapshot_and_dispatch() {
    // 32T host (`base_core_budget = 30`, 2 spare threads).
    // - t=0..1s: calm (`non_build_busy_cores=0.5`, `user_psi=0.1`) -> trim=0, budget=30.
    // - t=1..8s: sustained user contention (`non_build_busy_cores=10.0`, `user_psi=6.0`) ->
    //   excess_busy = 10 - 2 = 8 cores. After 2.5s dwell (~t=3.5s), trim=8, core_budget=22.
    //   `UiSnapshot` surfaces `base_core_budget=30`, `cpu_contention_trim=8`, `core_budget=22`,
    //   `non_build_busy_cores=Some(10.0)`, `user_psi_cpu_some10=Some(6.0)`, and the peer
    //   launched at t=4.5s sees the trimmed core budget (22 - 8 = 14c instead of 22c).
    // - t=8..24s: calm returns; after 15s recovery dwell (~t=23s), trim steps down 8 -> 4.
    let mut calm_snap = make_host_snapshot(32, 128, 96);
    calm_snap.non_build_busy_cores = Some(0.5);
    calm_snap.user_psi_cpu = Some(PsiMetric {
        some_avg10: 0.1,
        ..Default::default()
    });
    calm_snap.system_psi_cpu = Some(PsiMetric {
        some_avg10: 0.1,
        ..Default::default()
    });

    let probe = Arc::new(FakeSystemProbe::new(calm_snap));
    probe.schedule_snapshot_change(1.0, |snap| {
        snap.non_build_busy_cores = Some(10.0);
        snap.user_psi_cpu = Some(PsiMetric {
            some_avg10: 6.0,
            ..Default::default()
        });
        snap.psi_cpu = Some(PsiMetric {
            some_avg10: 8.0,
            ..Default::default()
        });
    });
    probe.schedule_snapshot_change(8.0, |snap| {
        snap.non_build_busy_cores = Some(0.5);
        snap.user_psi_cpu = Some(PsiMetric {
            some_avg10: 0.1,
            ..Default::default()
        });
        snap.psi_cpu = Some(PsiMetric {
            some_avg10: 0.5,
            ..Default::default()
        });
    });

    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let anchor = make_drv('a', "anchor");
    let gate = make_drv('b', "gate");
    let contended_peer = make_drv('c', "contended-peer");
    let top = make_drv('d', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        anchor.clone(),
        make_parallel_tooling_meta(&anchor, "anchor", &[]),
    );
    metas.insert(gate.clone(), make_lightweight_meta(&gate, "gate", &[]));
    metas.insert(
        contended_peer.clone(),
        make_parallel_tooling_meta(&contended_peer, "contended-peer", &[&gate]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&anchor, &contended_peer]),
    );

    backend.set_attempts(&anchor, vec![SimAttemptBehavior::ok(25).with_mem(1)]);
    backend.set_attempts(&gate, vec![SimAttemptBehavior::ok(5).with_mem_mib(64)]);
    backend.set_attempts(&contended_peer, vec![SimAttemptBehavior::ok(4).with_mem(1)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(30)),
            max_concurrent_jobs: Some(4),
            ..Default::default()
        },
        rules: vec![PolicyRule {
            match_spec: RuleMatch {
                pname: Some("anchor".into()),
                ..Default::default()
            },
            min_cores: Some(CoreSpec::Absolute(8)),
            max_cores: Some(CoreSpec::Absolute(8)),
            ..Default::default()
        }],
        ..Default::default()
    };

    let (_tmp, store) = temp_store();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "contended-peer",
            2.0,
            120.0,
            Some(30.0),
            None,
            512,
        ))
        .unwrap();

    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            anchor.clone(),
            gate.clone(),
            contended_peer.clone(),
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

    // `contended-peer` launches at t=5s while anchor holds 8c and core_budget is trimmed to 22c,
    // so it must receive `<= 14c` (`22 - 8 = 14`), never the untrimmed `22c` (`30 - 8`).
    let peer_launch = backend
        .launches()
        .into_iter()
        .find(|l| l.drv_path == contended_peer)
        .expect("contended-peer launch");
    assert!(
        peer_launch.cores <= 14,
        "contended-peer must observe trimmed core_budget (<= 14c), got {}c",
        peer_launch.cores
    );

    let snaps = snapshots.lock().unwrap();
    assert!(
        snaps
            .iter()
            .any(|s| s.elapsed_sec < 2.0 && s.base_core_budget == 30 && s.cpu_contention_trim == 0),
        "expected untrimmed baseline snapshot before contention dwell completes"
    );
    let trimmed: Vec<&UiSnapshot> = snaps
        .iter()
        .filter(|s| {
            s.base_core_budget == 30
                && s.cpu_contention_trim == 8
                && s.core_budget == 22
                && s.non_build_busy_cores == Some(10.0)
                && s.user_psi_cpu_some10 == Some(6.0)
        })
        .collect();
    assert!(
        !trimmed.is_empty(),
        "expected UiSnapshot reflecting M1 contention trim (30 -> 22, -8 cpu)"
    );
    assert!(
        snaps.iter().any(|s| s.elapsed_sec >= 23.0
            && s.base_core_budget == 30
            && s.cpu_contention_trim == 4),
        "expected smooth recovery step-down from 8 -> 4 after 15s calm dwell"
    );
}

#[tokio::test(start_paused = true)]
async fn sim_slack_aware_preemption_sheds_high_slack_side_branch_before_critical_path() {
    // 16T / 32 GiB host:
    // - `side` launches at t=0s (`est_wall = 40s`, no downstream bottleneck -> high slack).
    // - `crit_gate` (1s lightweight) delays `crit` so `crit` launches at t=1s with strictly
    //   LOWER elapsed time than `side` (`crit` est_wall=100s + `crit_down` est_wall=100s -> slack=0).
    // - At t=3s, Critical memory pressure begins and persists past 15s (~t=18s).
    //   Because `side` has huge slack (`(elapsed - slack).max(0) == 0`) while `crit` has 0 slack
    //   (`elapsed > 0`), `update_active_slacks` + `select_preemption_victim` must preempt `side`
    //   even though `side` has MORE elapsed time than `crit`!
    let probe = Arc::new(FakeSystemProbe::new(make_host_snapshot(16, 32, 28)));
    probe.schedule_snapshot_change(3.0, |snap| {
        snap.mem.mem_available_bytes = GIB;
        snap.psi_memory = PsiMetric {
            some_avg10: 40.0,
            full_avg10: 30.0,
            ..Default::default()
        };
    });
    probe.schedule_snapshot_change(22.0, |snap| {
        snap.mem.mem_available_bytes = 28 * GIB;
        snap.psi_memory = PsiMetric::default();
    });

    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));

    let side = make_drv('1', "side-branch");
    let crit_gate = make_drv('2', "crit-gate");
    let crit = make_drv('3', "crit-path");
    let crit_down = make_drv('4', "crit-down");
    let top = make_drv('5', "top");

    let mut metas = BTreeMap::new();
    metas.insert(side.clone(), make_meta(&side, "side-branch", &[]));
    metas.insert(
        crit_gate.clone(),
        make_lightweight_meta(&crit_gate, "crit-gate", &[]),
    );
    metas.insert(crit.clone(), make_meta(&crit, "crit-path", &[&crit_gate]));
    metas.insert(
        crit_down.clone(),
        make_meta(&crit_down, "crit-down", &[&crit]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&side, &crit_down]),
    );

    // Attempt 1 of `side` sleeps 30s (gets preempted around t=18s); attempt 2 completes in 2s.
    // `crit` runs uninterrupted for 25s.
    backend.set_attempts(
        &side,
        vec![
            SimAttemptBehavior::ok(30).with_mem(2),
            SimAttemptBehavior::ok(2).with_mem(2),
        ],
    );
    backend.set_attempts(&crit_gate, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);
    backend.set_attempts(&crit, vec![SimAttemptBehavior::ok(25).with_mem(2)]);
    backend.set_attempts(
        &crit_down,
        vec![SimAttemptBehavior::ok(2).with_mem_mib(128)],
    );
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(16)),
            max_concurrent_jobs: Some(4),
            ..Default::default()
        },
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("side-branch".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(4)),
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("crit-path".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(4)),
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_tmp, store) = temp_store();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "side-branch",
            40.0,
            0.0,
            Some(4.0),
            Some(4),
            2048,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "crit-path",
            100.0,
            0.0,
            Some(4.0),
            Some(4),
            2048,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "crit-down",
            100.0,
            0.0,
            Some(4.0),
            Some(4),
            512,
        ))
        .unwrap();

    let (ui, events) = RecordingUi::new();
    let cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    let mut engine = SchedulerEngine::new(cfg, backend.clone(), probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            side.clone(),
            crit_gate.clone(),
            crit.clone(),
            crit_down.clone(),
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
    assert_eq!(res.preemptions, 1);

    let launches = backend.launches();
    let side_launches: Vec<_> = launches.iter().filter(|l| l.drv_path == side).collect();
    let crit_launches: Vec<_> = launches.iter().filter(|l| l.drv_path == crit).collect();
    assert_eq!(
        side_launches.len(),
        2,
        "side-branch must launch twice (initial + post-preemption)"
    );
    assert_eq!(
        crit_launches.len(),
        1,
        "crit-path must never be preempted when high-slack side-branch is running"
    );
    assert!(
        side_launches[0].launched_at_sec < crit_launches[0].launched_at_sec,
        "test setup requires side to have MORE elapsed time than crit (side={:.2}s, crit={:.2}s)",
        side_launches[0].launched_at_sec,
        crit_launches[0].launched_at_sec
    );

    let evs = events.lock().unwrap();
    let preempted_drvs: Vec<&nix_pacer::types::DrvPath> = evs
        .iter()
        .filter_map(|e| match e {
            UiEvent::BuildPreempted { drv_path, .. } => Some(drv_path),
            _ => None,
        })
        .collect();
    assert_eq!(preempted_drvs, vec![&side]);
}

#[tokio::test(start_paused = true)]
async fn sim_oversubscriber_safe_tail_fast_lane_and_system_psi_in_ui_snapshot() {
    // End-to-end simulation of a 32-thread workstation UI transparency scenario:
    // - 32T host (`base_core_budget = 30`), `system.slice` PSI (`1.04%`) + `non_build_busy_cores`
    //   (`4.9c`) with calm `user_psi_cpu` (`0.0%`) trims budget to `26/30 (-4 cpu)`.
    // - `oversub` (`max_cores = 6`, empirical `is_oversubscriber = true`, `peak_active_cores = 24.05`)
    //   claims `25c` effective footprint during `checkPhase`, then drops to `1c` in `fixupPhase`.
    // - `peer` runs at `2c` and `fast_light` (`lightweight`) runs at `1c` (`0c` pool footprint).
    // - `UiSnapshot` and `render_footer_lines` surface `Cores 27/26`, `sys PSI 1.0%`,
    //   `6c (25c eff)` -> `6c (1c tail)`, `2c`, and `1c (0c fast)`.
    let mut init_snap = make_host_snapshot(32, 128, 96);
    init_snap.non_build_busy_cores = Some(4.9);
    init_snap.user_psi_cpu = Some(PsiMetric {
        some_avg10: 0.0,
        ..Default::default()
    });
    init_snap.system_psi_cpu = Some(PsiMetric {
        some_avg10: 1.04,
        ..Default::default()
    });
    init_snap.psi_cpu = Some(PsiMetric {
        some_avg10: 1.41,
        ..Default::default()
    });

    let probe = Arc::new(FakeSystemProbe::new(init_snap));
    probe.schedule_snapshot_change(0.5, |snap| {
        snap.non_build_busy_cores = Some(6.0);
        snap.system_psi_cpu = Some(PsiMetric {
            some_avg10: 2.5,
            ..Default::default()
        });
    });
    probe.schedule_snapshot_change(4.5, |snap| {
        snap.non_build_busy_cores = Some(4.9);
        snap.system_psi_cpu = Some(PsiMetric {
            some_avg10: 1.04,
            ..Default::default()
        });
        snap.psi_cpu = Some(PsiMetric {
            some_avg10: 1.41,
            ..Default::default()
        });
    });

    let backend = Arc::new(FakeNixBackend::new(Arc::clone(&probe)));
    let oversub = make_drv('e', "ffmpeg-headless");
    let peer = make_drv('f', "python3-versioningit");
    let fast_light = make_drv('g', "wrap-light");
    let blocked = make_drv('h', "blocked-parallel");
    let top = make_drv('i', "top");

    let mut metas = BTreeMap::new();
    metas.insert(
        oversub.clone(),
        make_parallel_tooling_meta(&oversub, "ffmpeg-headless", &[]),
    );
    metas.insert(
        peer.clone(),
        make_parallel_tooling_meta(&peer, "python3-versioningit", &[]),
    );
    metas.insert(
        fast_light.clone(),
        make_lightweight_meta(&fast_light, "wrap-light", &[]),
    );
    metas.insert(
        blocked.clone(),
        make_parallel_tooling_meta(&blocked, "blocked-parallel", &[]),
    );
    metas.insert(
        top.clone(),
        make_lightweight_meta(&top, "top", &[&oversub, &peer, &fast_light, &blocked]),
    );

    let mut oversub_beh = SimAttemptBehavior::ok(10).with_mem(1);
    oversub_beh.phase_steps = vec![
        (Duration::from_secs(7), "checkPhase".to_owned(), 20.0),
        (Duration::from_secs(3), "fixupPhase".to_owned(), 21.0),
    ];
    backend.set_attempts(&oversub, vec![oversub_beh]);
    backend.set_attempts(&peer, vec![SimAttemptBehavior::ok(10).with_mem_mib(128)]);
    backend.set_attempts(
        &fast_light,
        vec![SimAttemptBehavior::ok(10).with_mem_mib(64)],
    );
    backend.set_attempts(&blocked, vec![SimAttemptBehavior::ok(2).with_mem(1)]);
    backend.set_attempts(&top, vec![SimAttemptBehavior::ok(1).with_mem_mib(64)]);

    let policy = PolicyConfig {
        budgets: BudgetsConfig {
            cores: Some(CoreSpec::Absolute(30)),
            max_concurrent_jobs: Some(4),
            ..Default::default()
        },
        rules: vec![
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("ffmpeg-headless".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(6)),
                max_cores: Some(CoreSpec::Absolute(6)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("python3-versioningit".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(2)),
                max_cores: Some(CoreSpec::Absolute(2)),
                ..Default::default()
            },
            PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("blocked-parallel".into()),
                    ..Default::default()
                },
                min_cores: Some(CoreSpec::Absolute(4)),
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let (_tmp, store) = temp_store();
    let mut oversub_prof =
        make_timing_profile("ffmpeg-headless", 2.0, 200.0, Some(24.05), None, 1024);
    oversub_prof.is_oversubscriber = true;
    store.upsert_pkg_profile(&oversub_prof).unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "python3-versioningit",
            2.0,
            60.0,
            Some(2.0),
            None,
            128,
        ))
        .unwrap();
    store
        .upsert_pkg_profile(&make_timing_profile(
            "blocked-parallel",
            1.0,
            8.0,
            Some(4.0),
            None,
            256,
        ))
        .unwrap();

    let (ui, _events, snapshots) = RecordingUi::with_snapshots();
    let cfg = SchedulerConfig::new(policy, ".#workstation", ActivateAction::Build);
    let mut engine = SchedulerEngine::new(cfg, backend, probe, store, Box::new(ui));

    let plan = DryRunPlan {
        to_build: vec![
            oversub.clone(),
            peer.clone(),
            fast_light.clone(),
            blocked,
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

    let snaps = snapshots.lock().unwrap();
    let contended_oversub = snaps
        .iter()
        .find(|s| {
            s.cores_used == 27
                && s.core_budget == 26
                && s.cpu_contention_trim == 4
                && s.system_psi_cpu_some10 == Some(1.04)
                && s.psi_cpu_some10 == Some(1.41)
                && s.defer_reason == Some(DeferReason::CoreBudgetFull)
                && s.active_builds
                    .iter()
                    .any(|b| b.drv_path == oversub && b.cores == 6 && b.active_cores == Some(25))
                && s.active_builds
                    .iter()
                    .any(|b| b.drv_path == peer && b.cores == 2 && b.active_cores == Some(2))
                && s.active_builds
                    .iter()
                    .any(|b| b.drv_path == fast_light && b.cores == 1 && b.active_cores == Some(0))
        })
        .expect("expected snapshot showing 27/26 cores, sys PSI 1.04%, oversub 6c(25c eff), and fast-lane 1c(0c fast)");

    let rendered = render_footer_lines(contended_oversub, 160).join("\n");
    assert!(rendered.contains("Cores 27/26"));
    assert!(rendered.contains("26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, sys PSI 1.0%"));
    assert!(rendered.contains("ffmpeg-headless [parallel] 6c (25c eff) | checkPhase"));
    assert!(rendered.contains("python3-versioningit [parallel] 2c |"));
    assert!(rendered.contains("wrap-light [parallel] 1c (0c fast) |"));

    let tail_snap = snaps
        .iter()
        .find(|s| {
            s.active_builds.iter().any(|b| {
                b.drv_path == oversub
                    && b.phase.as_deref() == Some("fixupPhase")
                    && b.cores == 6
                    && b.active_cores == Some(1)
            })
        })
        .expect("expected snapshot showing oversubscriber dropping to 1c tail on fixupPhase");
    let tail_rendered = render_footer_lines(tail_snap, 160).join("\n");
    assert!(tail_rendered.contains("ffmpeg-headless [parallel] 6c (1c tail) | fixupPhase"));
}
