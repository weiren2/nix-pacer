//! Core concentration, choke-point priority, sticky safe-tail phases,
//! peak-core profiling, and live CPU contention telemetry simulations.

use std::collections::BTreeMap;
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;

use pacer::config::policy::{PolicyConfig, PolicyRule, RuleMatch};
use pacer::profiler::{ROLLING_WINDOW, aggregate_profile};
use pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use pacer::store::{CURRENT_SCHEMA_VERSION, Store};
use pacer::types::{
    ActivateAction, AttributionSource, BuildCancel, BuildSample, CoreSpec, DrvPath, DryRunPlan,
    GIB, MIB, ModeSource, OomAttributionSource, PkgKey, PressureBand, PsiMetric, RunOutcome,
    ScheduleMode, TelemetryCompleteness, UiSnapshot,
};

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, RecordingUi, SimAttemptBehavior, completion_time,
    make_big_parallel_meta, make_drv, make_drv_idx, make_host_snapshot, make_lightweight_meta,
    make_meta, make_parallel_tooling_meta, make_timing_profile, temp_store,
};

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
async fn sim_45_unmeasured_vs_measured_peak_cores_and_cpu_contention_telemetry_trace_export() {
    // End-to-end fresh Schema v1 DB test covering peak_active_cores profile aggregation, live
    // scheduling, CPU contention telemetry persistence, and real `pacer trace --latest` export:
    // - An unmeasured sample (`peak_active_cores = None`, avg = 11.24c at 32c) produces
    //   `max_useful_cores = None` and schedules at full 32c Solo, while a measured sample
    //   (`peak_active_cores = Some(4.0)` at 16c) caps at `max_useful_cores = Some(5)`.
    // - Live `SchedulerEngine` persists all 4 CPU contention columns into `run_telemetry`.
    // - Real `pacer trace --latest` CLI emits `"CPU PSI (%)"` and `"Non-Build Busy Cores"`.
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("state.db");
    let store = Store::open(&db_path).unwrap();
    assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);

    let unmeasured_key = PkgKey::from("bimodal-unmeasured");
    let unmeasured_sample = BuildSample {
        sample_id: None,
        run_id: None,
        drv_path: DrvPath::from(
            "/nix/store/11111111111111111111111111111111-bimodal-unmeasured-1.0.drv",
        ),
        pkg_key: unmeasured_key.clone(),
        pname: "bimodal-unmeasured".to_owned(),
        version: "1.0".to_owned(),
        assigned_mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        assigned_cores: 32,
        concurrent_jobs_start: 1,
        concurrent_jobs_max: 1,
        wall_sec: 100.0,
        phase_durations_json: r#"{"buildPhase":90.0,"installPhase":10.0}"#.to_owned(),
        detected_flags_json: "{}".to_owned(),
        cpu_user_sec: Some(1100.0),
        cpu_sys_sec: Some(24.0),
        build_phase_cpu_sec: Some(1011.6),
        peak_anon_commit_bytes: Some(4 * GIB),
        peak_total_mem_bytes: Some(4 * GIB),
        cgroup_memory_peak_bytes: None,
        peak_swap_bytes: None,
        peak_pids: None,
        io_read_bytes: None,
        io_write_bytes: None,
        attribution_source: AttributionSource::CgroupV2,
        telemetry_completeness: TelemetryCompleteness::Full,
        oom_killed: false,
        oom_attribution_source: OomAttributionSource::None,
        preempted: false,
        exit_code: 0,
        succeeded: true,
        failure_class: None,
        failed_phase: None,
        retry_count: 0,
        flaky_pass: false,
        pressure_band_at_start: PressureBand::Green,
        mem_avail_at_start: None,
        host_mem_total_bytes: Some(128 * GIB),
        host_threads: Some(32),
        finished_at: 1_700_000_100,
        started_ms: Some(1_700_000_000_000),
        finished_ms: Some(1_700_000_100_000),
        phase_timeline_json: None,
        log_path: None,
        peak_active_cores: None,
    };
    store.insert_build_sample(&unmeasured_sample).unwrap();

    let measured_key = PkgKey::from("measured-capped");
    let measured_sample = BuildSample {
        sample_id: None,
        run_id: None,
        drv_path: DrvPath::from(
            "/nix/store/22222222222222222222222222222222-measured-capped-1.0.drv",
        ),
        pkg_key: measured_key.clone(),
        pname: "measured-capped".to_owned(),
        version: "1.0".to_owned(),
        assigned_mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        assigned_cores: 16,
        concurrent_jobs_start: 1,
        concurrent_jobs_max: 1,
        wall_sec: 80.0,
        phase_durations_json: r#"{"buildPhase":75.0}"#.to_owned(),
        detected_flags_json: "{}".to_owned(),
        cpu_user_sec: Some(300.0),
        cpu_sys_sec: Some(20.0),
        build_phase_cpu_sec: Some(300.0),
        peak_anon_commit_bytes: Some(512 * MIB),
        peak_total_mem_bytes: Some(512 * MIB),
        cgroup_memory_peak_bytes: None,
        peak_swap_bytes: None,
        peak_pids: None,
        io_read_bytes: None,
        io_write_bytes: None,
        attribution_source: AttributionSource::CgroupV2,
        telemetry_completeness: TelemetryCompleteness::Full,
        oom_killed: false,
        oom_attribution_source: OomAttributionSource::None,
        preempted: false,
        exit_code: 0,
        succeeded: true,
        failure_class: None,
        failed_phase: None,
        retry_count: 0,
        flaky_pass: false,
        pressure_band_at_start: PressureBand::Green,
        mem_avail_at_start: None,
        host_mem_total_bytes: Some(128 * GIB),
        host_threads: Some(32),
        finished_at: 1_700_000_200,
        started_ms: Some(1_700_000_120_000),
        finished_ms: Some(1_700_000_200_000),
        phase_timeline_json: None,
        log_path: None,
        peak_active_cores: Some(4.0),
    };
    store.insert_build_sample(&measured_sample).unwrap();

    for key in [&unmeasured_key, &measured_key] {
        let samples = store
            .list_non_preempted_samples_for_pkg(key, ROLLING_WINDOW)
            .unwrap();
        let prof = aggregate_profile(key, &samples, None, 32, 1_700_000_200);
        store.upsert_pkg_profile(&prof).unwrap();
    }

    let bimodal_prof = store
        .get_pkg_profile(&unmeasured_key)
        .unwrap()
        .expect("bimodal-unmeasured profile persisted");
    assert_eq!(
        bimodal_prof.max_useful_cores, None,
        "unmeasured peak_active_cores=None (avg=11.24c at 32c) must produce max_useful_cores=None"
    );

    let measured_prof = store
        .get_pkg_profile(&measured_key)
        .unwrap()
        .expect("measured-capped profile persisted");
    assert_eq!(
        measured_prof.max_useful_cores,
        Some(5),
        "measured peak_active_cores=4.0 at 16c must cap max_useful_cores at Some(5)"
    );

    // Live scheduling on fresh DB with populated CPU contention telemetry.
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

    let d_bimodal = make_drv('a', "bimodal-unmeasured");
    let mut metas = BTreeMap::new();
    metas.insert(
        d_bimodal.clone(),
        make_big_parallel_meta(&d_bimodal, "bimodal-unmeasured", &[]),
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
        "unmeasured bimodal package must launch at full 32c Solo, got {}c",
        lb.cores
    );
    assert!(lb.is_solo, "unmeasured bimodal package should launch Solo");

    let store = engine.into_store();
    let telemetry = store.list_telemetry_for_run(res.run_id).unwrap();
    assert!(
        telemetry.len() >= 2,
        "expected persisted CPU contention telemetry samples, got {}",
        telemetry.len()
    );
    assert!(telemetry.iter().all(|t| {
        t.psi_cpu_some10 == Some(12.5)
            && t.user_psi_cpu_some10 == Some(3.25)
            && t.system_psi_cpu_some10 == Some(1.75)
            && t.non_build_busy_cores == Some(2.4)
    }));
    drop(store);

    // Verify real `pacer trace --latest` CLI exports both CPU PSI and Non-Build Busy Cores tracks.
    let pacer_bin = env!("CARGO_BIN_EXE_pacer");
    let trace_out = StdCommand::new(pacer_bin)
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
