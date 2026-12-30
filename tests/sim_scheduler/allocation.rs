//! Smart core allocation, makespan regression suites, pressure/drain admission gating,
//! phase footprint restoration, and OOM cap decay simulations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;

use nix_pacer::config::policy::{BudgetsConfig, PolicyConfig, PolicyRule, RuleMatch};
use nix_pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use nix_pacer::store::Store;
use nix_pacer::types::{
    ActivateAction, BuildCancel, CoreSpec, DaemonConfig, DrainTarget, DrvPath, DryRunPlan, PkgKey,
    RunOutcome, ScheduleMode, UiEvent,
};

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, LaunchRecord, RecordingUi, SimAttemptBehavior,
    completion_time, make_big_parallel_meta, make_cuda_compiler_meta, make_drv, make_drv_idx,
    make_host_snapshot, make_lightweight_meta, make_meta, make_parallel_tooling_meta,
    make_wheel_meta, seed_calibrated_profile, temp_store,
};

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
