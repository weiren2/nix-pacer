use super::*;
use crate::types::{Accelerator, ActiveBuild, GIB, PkgKey, PressureBand};

fn drv(name: &str) -> DrvPath {
    DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv"))
}

fn cand_with_kind<'a>(
    path: &'a DrvPath,
    kind: BuildKind,
    critical_path_sec: f64,
    downstream_cp: f64,
) -> SizerCandidate<'a> {
    let timing = kind.initial_timing();
    SizerCandidate {
        drv_path: path,
        mode: if kind == BuildKind::Fetch {
            ScheduleMode::Fetch
        } else {
            ScheduleMode::Parallel
        },
        mode_source: ModeSource::Default,
        build_kind: kind,
        profile: None,
        timing,
        manual_min_cores: None,
        manual_max_cores: None,
        retry_cores_cap: None,
        retry_mem_multiplier: 1.0,
        critical_path_sec,
        downstream_critical_path_sec: downstream_cp,
        downstream_compute_count: 0,
        downstream_compute_work_sec: 0.0,
        should_reprobe: false,
        is_mem_heavy: matches!(kind, BuildKind::Cuda | BuildKind::Rocm),
    }
}

fn workstation_ctx(
    active_compute: usize,
    cores_avail: u16,
    slots_avail: usize,
    admit_budget_gib: u64,
) -> SizerContext {
    SizerContext {
        host_threads: 32,
        host_mem_total_bytes: 128 * GIB,
        pool_cores: 28,
        solo_cores: 32,
        cores_avail,
        slots_avail,
        active_compute,
        effective_ram_bytes: 100 * GIB,
        admit_budget_bytes: admit_budget_gib * GIB,
        allow_multiple_heavy_in_batch: true,
        auto_apply_profiles: true,
    }
}

fn sample_profile(max_useful: Option<u16>, observed_mode: Option<ScheduleMode>) -> PkgProfile {
    PkgProfile {
        pkg_key: PkgKey::from("pkg"),
        sample_count: 5,
        serial_sec: 20.0,
        parallel_work_sec: 160.0,
        peak_active_cores: max_useful.map(f64::from),
        max_useful_cores: max_useful,
        peak_commit_bytes: Some(2 * GIB),
        p95_peak_swap_bytes: Some(0),
        base_mem_bytes: None,
        mem_per_core_bytes: None,
        single_point_ref_cores: Some(8),
        is_calibrated: false,
        max_tested_cores: Some(16),
        oversubscription_max: None,
        is_oversubscriber: false,
        observed_mode,
        observed_pgo: false,
        accelerator: Accelerator::None,
        flaky_rate: 0.0,
        consecutive_clean_passes: 5,
        oom_rate: 0.0,
        last_oom_cores: None,
        last_oom_host_mem_bytes: None,
        confidence: 0.86,
        builds_since_mode_change: 4,
        last_mode_change_at: None,
        updated_at: 0,
    }
}

fn active_compute_build(name: &str, cores: u16, est_wall: f64, elapsed: f64) -> ActiveBuild {
    ActiveBuild {
        drv_path: drv(name),
        pkg_key: PkgKey::from(name),
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: false,
        force_solo: false,
        is_mem_heavy: false,
        is_lightweight: false,
        assigned_cores: cores,
        effective_core_footprint: cores,
        predicted_peak_bytes: 4 * GIB,
        live_commit_bytes: 2 * GIB,
        ram_commit_bytes: 2 * GIB,
        est_wall_sec: est_wall,
        started_unix: 1_700_000_000,
        elapsed_sec: elapsed,
        current_phase: Some("buildPhase".into()),
        in_safe_tail: false,
        attempt: 1,
        concurrent_jobs_start: 1,
        concurrent_jobs_max: 2,
        pressure_band_at_start: PressureBand::Green,
        mem_avail_at_start: 64 * GIB,
        preempting: false,
    }
}

#[test]
fn pool_min_parallel_cores_matches_host_scaling_table() {
    assert_eq!(pool_min_parallel_cores(1), 1);
    assert_eq!(pool_min_parallel_cores(2), 1);
    assert_eq!(pool_min_parallel_cores(3), 1);
    assert_eq!(pool_min_parallel_cores(4), 2);
    assert_eq!(pool_min_parallel_cores(7), 2);
    assert_eq!(pool_min_parallel_cores(8), 2);
    assert_eq!(pool_min_parallel_cores(14), 3);
    assert_eq!(pool_min_parallel_cores(15), 3);
    assert_eq!(pool_min_parallel_cores(16), 4);
    assert_eq!(pool_min_parallel_cores(28), 7);
    assert_eq!(pool_min_parallel_cores(30), 7);
    assert_eq!(pool_min_parallel_cores(60), 10);
    assert_eq!(pool_min_parallel_cores(124), 10);
}

#[test]
fn resolve_bounds_enforces_manual_serial_reprobe_oom_decay_and_auto_profile_flag() {
    let p = drv("pkg");

    // Empirical max_useful_cores applies when auto_apply_profiles && !should_reprobe.
    let prof = sample_profile(Some(5), Some(ScheduleMode::Parallel));
    let mut c = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
    c.profile = Some(&prof);
    assert_eq!(
        resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 1,
            max_cores: 5
        }
    );
    // --no-auto-profile disables empirical max_useful_cores cap.
    assert_eq!(
        resolve_core_bounds(&c, 28, 32, 128 * GIB, false),
        CoreBounds {
            min_cores: 1,
            max_cores: 28
        }
    );
    // Re-probe lifts empirical max_useful_cores cap.
    c.should_reprobe = true;
    assert_eq!(
        resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 1,
            max_cores: 28
        }
    );
    // Manual min_cores lifts empirical cap up to manual floor.
    c.should_reprobe = false;
    c.manual_min_cores = Some(8);
    assert_eq!(
        resolve_core_bounds(&c, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 8,
            max_cores: 8
        }
    );

    // Empirical Serial allows 4c one-off re-probe, NEVER manual mode = "serial".
    let ser_prof = sample_profile(Some(1), Some(ScheduleMode::Serial));
    let mut ser = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
    ser.mode = ScheduleMode::Serial;
    ser.mode_source = ModeSource::Empirical;
    ser.profile = Some(&ser_prof);
    assert_eq!(
        resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 1,
            max_cores: 1
        }
    );
    ser.should_reprobe = true;
    assert_eq!(
        resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 1,
            max_cores: 4
        }
    );
    ser.mode_source = ModeSource::Manual;
    assert_eq!(
        resolve_core_bounds(&ser, 28, 32, 128 * GIB, true),
        CoreBounds {
            min_cores: 1,
            max_cores: 1
        }
    );

    // OOM cap halves last_oom_cores, decays after >= 3 clean passes with oom_rate < 0.15,
    // and ignores OOMs from hosts with <= 1/1.5 of current RAM.
    let mut oom_prof = sample_profile(None, Some(ScheduleMode::Parallel));
    oom_prof.oom_rate = 0.25;
    oom_prof.consecutive_clean_passes = 0;
    oom_prof.last_oom_cores = Some(16);
    oom_prof.last_oom_host_mem_bytes = Some(16 * GIB);
    assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), Some(8));
    assert_eq!(effective_oom_cores_cap(&oom_prof, 24 * GIB), None);

    // OOM safety cap still applies even when auto_apply_profiles = false.
    let mut oom_cand = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
    oom_cand.profile = Some(&oom_prof);
    assert_eq!(
        resolve_core_bounds(&oom_cand, 28, 32, 16 * GIB, false),
        CoreBounds {
            min_cores: 1,
            max_cores: 8
        }
    );

    oom_prof.oom_rate = 0.10;
    oom_prof.consecutive_clean_passes = 2;
    assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), Some(8));
    oom_prof.consecutive_clean_passes = 3;
    assert_eq!(effective_oom_cores_cap(&oom_prof, 16 * GIB), None);
}

#[test]
fn min_parallel_cores_respects_efficiency_host_ram_deadlock_guard_and_manual_floor() {
    let p = drv("cuda");
    let cuda = cand_with_kind(&p, BuildKind::Cuda, 1000.0, 0.0);
    let bounds = resolve_core_bounds(&cuda, 28, 32, 128 * GIB, true);
    // Ample RAM: pool_min_parallel_cores(28) == 7.
    assert_eq!(min_parallel_cores(&cuda, bounds, 28, 100 * GIB), 7);
    // Tight host RAM (12 GiB): 4G + 3*2.2G = 10.6G <= 12G < 4G + 4*2.2G = 12.8G -> capped to 3!
    assert_eq!(min_parallel_cores(&cuda, bounds, 28, 12 * GIB), 3);
    // Very tight host RAM (5 GiB): even 1c > 5 GiB -> falls back to 1 instead of deadlocking.
    assert_eq!(min_parallel_cores(&cuda, bounds, 28, 5 * GIB), 1);

    // LowParallel has parallel_work_sec = 3.8 < 12.0 -> floor is 1.
    let lp = cand_with_kind(&p, BuildKind::LowParallel, 15.0, 0.0);
    let lp_bounds = resolve_core_bounds(&lp, 28, 32, 128 * GIB, true);
    assert_eq!(lp_bounds.max_cores, 2);
    assert_eq!(min_parallel_cores(&lp, lp_bounds, 28, 100 * GIB), 1);

    // Standard (eff_cap = 4 at 60%) gets 4 on 32T, or manual_min_cores if higher.
    let mut std_c = cand_with_kind(&p, BuildKind::Standard, 100.0, 0.0);
    let std_bounds = resolve_core_bounds(&std_c, 28, 32, 128 * GIB, true);
    assert_eq!(min_parallel_cores(&std_c, std_bounds, 28, 100 * GIB), 4);
    std_c.manual_min_cores = Some(8);
    let std_manual = resolve_core_bounds(&std_c, 28, 32, 128 * GIB, true);
    assert_eq!(min_parallel_cores(&std_c, std_manual, 28, 100 * GIB), 8);
}

#[test]
fn solo_path_respects_max_useful_cores_and_never_wastes_32c_on_single_core_wheel() {
    let wheel_drv = drv("python-wheel");
    let wheel = cand_with_kind(&wheel_drv, BuildKind::SingleCore, 30.0, 0.0);
    let ctx = workstation_ctx(0, 28, 8, 100);
    assert_eq!(
        plan_ready_batch(
            std::slice::from_ref(&wheel),
            std::slice::from_ref(&wheel),
            &[],
            &ctx
        ),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: wheel_drv,
            cores: 1,
            reason: AllocationReason::Solo,
        }])
    );

    let big_drv = drv("llvm");
    let big = cand_with_kind(&big_drv, BuildKind::BigParallel, 600.0, 0.0);
    assert_eq!(
        plan_ready_batch(
            std::slice::from_ref(&big),
            std::slice::from_ref(&big),
            &[],
            &ctx
        ),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: big_drv,
            cores: 32,
            reason: AllocationReason::Solo,
        }])
    );
}

#[test]
fn parallel_jobs_are_never_crushed_to_one_core_by_serial_siblings() {
    let d_big1 = drv("big1");
    let d_big2 = drv("big2");
    let s_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("ser{i}"))).collect();

    let mut ready = vec![
        cand_with_kind(&d_big1, BuildKind::BigParallel, 400.0, 0.0),
        cand_with_kind(&d_big2, BuildKind::BigParallel, 350.0, 0.0),
    ];
    for d in &s_drvs {
        ready.push(cand_with_kind(d, BuildKind::SingleCore, 30.0, 0.0));
    }

    let ctx = workstation_ctx(0, 28, 8, 100);
    let plan = plan_ready_batch(&ready, &ready, &[], &ctx);
    let BatchPlan::Launch(allocs) = plan else {
        panic!("expected Launch, got {plan:?}");
    };
    let big1_cores = allocs
        .iter()
        .find(|a| a.drv_path == d_big1)
        .expect("big1 launched")
        .cores;
    assert!(
        big1_cores >= 7,
        "expected big1 >= 7 cores, got {big1_cores}"
    );
    if let Some(big2) = allocs.iter().find(|a| a.drv_path == d_big2) {
        assert!(
            big2.cores >= 7,
            "expected big2 >= 7 cores, got {}",
            big2.cores
        );
    }
    assert!(allocs.iter().map(|a| a.cores).sum::<u16>() <= 28);
}

#[test]
fn core_blocked_top_waits_for_cores_or_backfills_small_builds() {
    let d_big = drv("big-waiting");
    let d_long_std = drv("long-std");
    let d_short_std = drv("short-std");
    let d_single = drv("single");

    let active = vec![
        active_compute_build("run1", 12, 60.0, 20.0), // 40s remaining
        active_compute_build("run2", 12, 80.0, 30.0), // 50s remaining
    ];
    let ctx = workstation_ctx(2, 4, 6, 80);

    // Long Standard (T(4)=45s > 1.05 * 40s = 42s) must NOT backfill -> WaitForCores!
    let ready_wait = vec![
        cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
        cand_with_kind(&d_long_std, BuildKind::Standard, 100.0, 0.0),
    ];
    match plan_ready_batch(&ready_wait, &ready_wait, &active, &ctx) {
        BatchPlan::WaitForCores {
            waiting_for,
            needed_cores,
            available_cores,
            estimated_wait_sec,
        } => {
            assert_eq!(waiting_for, d_big);
            assert_eq!(needed_cores, 7);
            assert_eq!(available_cores, 4);
            assert!((estimated_wait_sec - 40.0).abs() < 1e-6);
        }
        other => panic!("expected WaitForCores, got {other:?}"),
    }

    // Short parallelizable job (`min_c = 4`, `T(4) = 8s <= 42s`) backfills cleanly at 4c.
    let mut short_std = cand_with_kind(&d_short_std, BuildKind::Standard, 20.0, 0.0);
    short_std.timing = BuildTiming {
        serial_sec: 4.0,
        parallel_work_sec: 16.0,
        max_useful_cores: None,
    };
    let ready_short = vec![
        cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
        short_std,
    ];
    assert_eq!(
        plan_ready_batch(&ready_short, &ready_short, &active, &ctx),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_short_std,
            cores: 4,
            reason: AllocationReason::Backfill,
        }])
    );

    // 1-core SingleCore job backfills cleanly at 1c without delaying big-waiting.
    let ready_single = vec![
        cand_with_kind(&d_big, BuildKind::BigParallel, 500.0, 0.0),
        cand_with_kind(&d_single, BuildKind::SingleCore, 30.0, 0.0),
    ];
    assert_eq!(
        plan_ready_batch(&ready_single, &ready_single, &active, &ctx),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_single,
            cores: 1,
            reason: AllocationReason::Backfill,
        }])
    );
}

#[test]
fn ram_blocked_top_is_skipped_without_crippling_or_stalling_lower_ram_peers() {
    let d_cuda = drv("giant-cuda");
    let d_std = drv("small-std");
    let active = vec![active_compute_build("run1", 10, 120.0, 20.0)];

    // 18 cores available (>= cuda min_c=7), but admit_budget=12 GiB < cuda(7c)=19.4 GiB.
    // Cuda must NOT be crippled to 3c, and small-std must run cleanly instead of stalling!
    let ctx = workstation_ctx(1, 18, 7, 12);
    let ready = vec![
        cand_with_kind(&d_cuda, BuildKind::Cuda, 1200.0, 0.0),
        cand_with_kind(&d_std, BuildKind::Standard, 100.0, 0.0),
    ];
    match plan_ready_batch(&ready, &ready, &active, &ctx) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs.len(), 1);
            assert_eq!(allocs[0].drv_path, d_std);
            assert!(allocs[0].cores >= 4);
            assert_eq!(allocs[0].reason, AllocationReason::Batch);
        }
        other => panic!("expected small-std Launch skipping RAM-blocked cuda, got {other:?}"),
    }
}

#[test]
fn yellow_heavy_limit_allows_at_most_one_heavy_job_in_batch() {
    let d_h1 = drv("cuda1");
    let d_h2 = drv("cuda2");
    let d_small = drv("std1");
    let mut ctx = workstation_ctx(0, 16, 8, 80);
    ctx.pool_cores = 16;
    ctx.solo_cores = 16;
    ctx.allow_multiple_heavy_in_batch = false;

    let ready = vec![
        cand_with_kind(&d_h1, BuildKind::Cuda, 1200.0, 0.0),
        cand_with_kind(&d_h2, BuildKind::Cuda, 1100.0, 0.0),
        cand_with_kind(&d_small, BuildKind::Standard, 100.0, 0.0),
    ];
    match plan_ready_batch(&ready, &ready, &[], &ctx) {
        BatchPlan::Launch(allocs) => {
            let launched_drvs: Vec<&DrvPath> = allocs.iter().map(|a| &a.drv_path).collect();
            assert!(launched_drvs.contains(&&d_h1));
            assert!(!launched_drvs.contains(&&d_h2));
        }
        other => panic!("expected Launch with at most 1 heavy job, got {other:?}"),
    }
}

#[test]
fn empty_host_fallback_never_deadlocks_when_ram_slightly_below_min_parallel_cores() {
    let d_cuda = drv("cuda");
    let d_cuda2 = drv("cuda2");
    // effective_ram = 100 GiB -> min_c = 7 (19.4 GiB), but admit_budget = 10 GiB (e.g. active
    // fast-lane or temporary dip) -> min_c does not fit, yet 2c (8.4 GiB) fits on empty host.
    let ctx = workstation_ctx(0, 28, 8, 10);
    let ready = vec![
        cand_with_kind(&d_cuda, BuildKind::Cuda, 1200.0, 0.0),
        cand_with_kind(&d_cuda2, BuildKind::Cuda, 1100.0, 0.0),
    ];
    match plan_ready_batch(&ready, &ready, &[], &ctx) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs.len(), 1);
            assert_eq!(allocs[0].drv_path, d_cuda);
            assert_eq!(allocs[0].cores, 2);
        }
        other => panic!("expected empty-host fallback Launch at 2c, got {other:?}"),
    }
}

#[test]
fn mixed_heavy_and_many_light_peers_concentrates_cores_on_heavy_builds() {
    let ctx_32t = workstation_ctx(0, 28, 8, 100);

    // Case 1: 1 BigParallel + 6 Standard on 32T (pool=28) -> concentrates >= 18c on heavy
    // instead of fragmenting all 7 jobs to a few cores each.
    let d_heavy1 = drv("heavy1");
    let std_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("std{i}"))).collect();
    let mut ready_1h = vec![cand_with_kind(
        &d_heavy1,
        BuildKind::BigParallel,
        197.0,
        0.0,
    )];
    for d in &std_drvs {
        ready_1h.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
    }
    let BatchPlan::Launch(allocs_1h) = plan_ready_batch(&ready_1h, &ready_1h, &[], &ctx_32t) else {
        panic!("expected Launch for 1 heavy + 6 light");
    };
    assert_eq!(allocs_1h[0].drv_path, d_heavy1);
    assert!(
        allocs_1h[0].cores >= 18,
        "expected heavy build to receive >= 18c on 28c pool, got {allocs_1h:?}"
    );
    assert!(allocs_1h.len() < ready_1h.len());
    assert!(allocs_1h.iter().all(|a| a.cores >= 4));

    // Case 2: 2 BigParallel + 6 Standard on 32T (pool=28) -> both heavy builds get >= 10c
    // each (never diluted to 4-6c fragments that drag out tail latency after light jobs end).
    let d_heavy2 = drv("heavy2");
    let mut ready_2h = vec![
        cand_with_kind(&d_heavy1, BuildKind::BigParallel, 197.0, 0.0),
        cand_with_kind(&d_heavy2, BuildKind::BigParallel, 197.0, 0.0),
    ];
    for d in &std_drvs {
        ready_2h.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
    }
    let BatchPlan::Launch(allocs_2h) = plan_ready_batch(&ready_2h, &ready_2h, &[], &ctx_32t) else {
        panic!("expected Launch for 2 heavy + 6 light");
    };
    assert_eq!(allocs_2h[0].drv_path, d_heavy1);
    assert_eq!(allocs_2h[1].drv_path, d_heavy2);
    assert!(
        allocs_2h[0].cores >= 10 && allocs_2h[1].cores >= 10,
        "expected both heavy builds >= 10c each on 28c pool, got {allocs_2h:?}"
    );

    // Case 3: 1 giant Cuda + 6 Standard on 32T -> Cuda concentrates >= 24c out of 28c.
    let d_cuda = drv("cuda-heavy");
    let mut ready_cuda = vec![cand_with_kind(&d_cuda, BuildKind::Cuda, 1313.0, 0.0)];
    for d in &std_drvs {
        ready_cuda.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
    }
    let BatchPlan::Launch(allocs_cuda) = plan_ready_batch(&ready_cuda, &ready_cuda, &[], &ctx_32t)
    else {
        panic!("expected Launch for 1 cuda + 6 light");
    };
    assert_eq!(allocs_cuda[0].drv_path, d_cuda);
    assert!(
        allocs_cuda[0].cores >= 24,
        "expected Cuda build >= 24c on 28c pool, got {allocs_cuda:?}"
    );

    // Case 4: 1 BigParallel + 6 SingleCore on 32T -> BigParallel gets >= 24c.
    let sc_drvs: Vec<DrvPath> = (0..6).map(|i| drv(&format!("sc{i}"))).collect();
    let mut ready_sc = vec![cand_with_kind(
        &d_heavy1,
        BuildKind::BigParallel,
        197.0,
        0.0,
    )];
    for d in &sc_drvs {
        ready_sc.push(cand_with_kind(d, BuildKind::SingleCore, 30.0, 0.0));
    }
    let BatchPlan::Launch(allocs_sc) = plan_ready_batch(&ready_sc, &ready_sc, &[], &ctx_32t) else {
        panic!("expected Launch for 1 heavy + 6 single-core");
    };
    assert_eq!(allocs_sc[0].drv_path, d_heavy1);
    assert!(
        allocs_sc[0].cores >= 24,
        "expected BigParallel >= 24c alongside SingleCore siblings, got {allocs_sc:?}"
    );

    // Case 5: 2 BigParallel + 8 Standard on 64T (pool=60) -> both heavy builds >= 20c each.
    let ctx_64t = SizerContext {
        host_threads: 64,
        host_mem_total_bytes: 256 * GIB,
        pool_cores: 60,
        solo_cores: 64,
        cores_avail: 60,
        slots_avail: 16,
        active_compute: 0,
        effective_ram_bytes: 220 * GIB,
        admit_budget_bytes: 220 * GIB,
        allow_multiple_heavy_in_batch: true,
        auto_apply_profiles: true,
    };
    let std8_drvs: Vec<DrvPath> = (0..8).map(|i| drv(&format!("s64_{i}"))).collect();
    let mut ready_64t = vec![
        cand_with_kind(&d_heavy1, BuildKind::BigParallel, 156.0, 0.0),
        cand_with_kind(&d_heavy2, BuildKind::BigParallel, 156.0, 0.0),
    ];
    for d in &std8_drvs {
        ready_64t.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
    }
    let BatchPlan::Launch(allocs_64t) = plan_ready_batch(&ready_64t, &ready_64t, &[], &ctx_64t)
    else {
        panic!("expected Launch on 64T");
    };
    assert_eq!(allocs_64t[0].drv_path, d_heavy1);
    assert_eq!(allocs_64t[1].drv_path, d_heavy2);
    assert!(
        allocs_64t[0].cores >= 20 && allocs_64t[1].cores >= 20,
        "expected both heavy builds >= 20c on 60c pool, got {allocs_64t:?}"
    );
}

#[test]
fn shared_downstream_tail_and_waiting_efficiency_cap_prevent_single_job_serialization() {
    // 4 identical Standard leaves all feeding a shared downstream top (down_cp = 35.4s) on 32T:
    // must launch all 4 in parallel (`[7, 7, 7, 7]`) instead of collapsing to `k = 1` at 28c.
    let ctx_32t = workstation_ctx(0, 28, 8, 100);
    let leaves: Vec<DrvPath> = (0..4).map(|i| drv(&format!("leaf{i}"))).collect();
    let ready: Vec<SizerCandidate<'_>> = leaves
        .iter()
        .map(|d| cand_with_kind(d, BuildKind::Standard, 70.7, 35.4))
        .collect();
    let BatchPlan::Launch(allocs) = plan_ready_batch(&ready, &ready, &[], &ctx_32t) else {
        panic!("expected 4-way parallel launch");
    };
    assert_eq!(allocs.len(), 4);
    assert_eq!(allocs.iter().map(|a| a.cores).sum::<u16>(), 28);
    assert!(allocs.iter().all(|a| a.cores == 7));

    // 2 cold Standard leaves where leaf0 has a longer downstream chain (70.7s vs 35.4s):
    // waiting efficiency cap prevents leaf0 from hogging all 28c at 15% efficiency.
    let d_a = drv("chain-a");
    let d_b = drv("branch-b");
    let pair = vec![
        cand_with_kind(&d_a, BuildKind::Standard, 106.0, 70.7),
        cand_with_kind(&d_b, BuildKind::Standard, 70.7, 35.4),
    ];
    let BatchPlan::Launch(pair_allocs) = plan_ready_batch(&pair, &pair, &[], &ctx_32t) else {
        panic!("expected 2-way launch");
    };
    assert_eq!(pair_allocs.len(), 2);
    assert!(pair_allocs[0].cores > pair_allocs[1].cores);
    assert_eq!(pair_allocs[0].cores + pair_allocs[1].cores, 28);
}

fn workstation_30_ctx(
    active_compute: usize,
    cores_avail: u16,
    slots_avail: usize,
    admit_budget_gib: u64,
) -> SizerContext {
    SizerContext {
        host_threads: 32,
        host_mem_total_bytes: 128 * GIB,
        pool_cores: 30,
        solo_cores: 32,
        cores_avail,
        slots_avail,
        active_compute,
        effective_ram_bytes: 100 * GIB,
        admit_budget_bytes: admit_budget_gib * GIB,
        allow_multiple_heavy_in_batch: true,
        auto_apply_profiles: true,
    }
}

fn profiled_cand<'a>(
    path: &'a DrvPath,
    kind: BuildKind,
    profile: &'a PkgProfile,
    down_cp: f64,
    down_count: usize,
    down_work: f64,
) -> SizerCandidate<'a> {
    let timing = profile.timing();
    let cp = timing.wall_sec_at(7) + down_cp;
    SizerCandidate {
        drv_path: path,
        mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        build_kind: kind,
        profile: Some(profile),
        timing,
        manual_min_cores: None,
        manual_max_cores: None,
        retry_cores_cap: None,
        retry_mem_multiplier: 1.0,
        critical_path_sec: cp,
        downstream_critical_path_sec: down_cp,
        downstream_compute_count: down_count,
        downstream_compute_work_sec: down_work,
        should_reprobe: false,
        is_mem_heavy: false,
    }
}

fn timing_profile(name: &str, serial_sec: f64, parallel_work_sec: f64) -> PkgProfile {
    let mut p = sample_profile(None, Some(ScheduleMode::Parallel));
    p.pkg_key = PkgKey::from(name);
    p.serial_sec = serial_sec;
    p.parallel_work_sec = parallel_work_sec;
    p.peak_active_cores = Some(30.0);
    p.max_tested_cores = Some(32);
    p
}

#[test]
fn idle_host_solo_scoring_concentrates_giant_with_tiny_sibling_and_guards_cold_pairs() {
    let ctx = workstation_30_ctx(0, 30, 8, 100);

    // Long parallel giant (~22m at 32c) alongside a 1c 10.6s helper -> Solo 32c eliminates
    // locking the giant at 29c for the entire build after the 10.6s sibling exits.
    let d_giant = drv("office-suite");
    let d_helper = drv("perl-xs-helper");
    let giant_prof = timing_profile("office-suite", 90.0, 37_500.0);
    let helper_prof = timing_profile("perl-xs-helper", 10.6, 0.0);
    let mut helper = profiled_cand(&d_helper, BuildKind::SingleCore, &helper_prof, 0.0, 0, 0.0);
    helper.timing.max_useful_cores = Some(1);
    helper.mode = ScheduleMode::Serial;

    let ready_giant = vec![
        profiled_cand(&d_giant, BuildKind::BigParallel, &giant_prof, 0.0, 0, 0.0),
        helper,
    ];
    assert_eq!(
        plan_ready_batch(&ready_giant, &ready_giant, &[], &ctx),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_giant,
            cores: 32,
            reason: AllocationReason::Solo,
        }])
    );

    // 4 identical cold Standard leaves on B_green=30 -> [8, 8, 7, 7] (no B=30 cliff).
    let leaves: Vec<DrvPath> = (0..4).map(|i| drv(&format!("leaf30_{i}"))).collect();
    let ready_leaves: Vec<SizerCandidate<'_>> = leaves
        .iter()
        .map(|d| cand_with_kind(d, BuildKind::Standard, 70.7, 35.4))
        .collect();
    let BatchPlan::Launch(leaf_allocs) = plan_ready_batch(&ready_leaves, &ready_leaves, &[], &ctx)
    else {
        panic!("expected 4-way launch on B=30");
    };
    let leaf_cores: Vec<u16> = leaf_allocs.iter().map(|a| a.cores).collect();
    assert_eq!(leaf_cores, vec![8, 8, 7, 7]);

    // Cold 1 prereq (3-hop chain) + 5 cold Standard leaves on B=30: must NOT strand idle
    // cores by picking k=1 at 10c; Solo-selection guard keeps siblings running concurrently.
    let d_prereq = drv("std-prereq");
    let extra: Vec<DrvPath> = (0..5).map(|i| drv(&format!("std-leaf-{i}"))).collect();
    let mut ready_chain = vec![cand_with_kind(&d_prereq, BuildKind::Standard, 141.0, 106.0)];
    for d in &extra {
        ready_chain.push(cand_with_kind(d, BuildKind::Standard, 35.4, 0.0));
    }
    let BatchPlan::Launch(chain_allocs) = plan_ready_batch(&ready_chain, &ready_chain, &[], &ctx)
    else {
        panic!("expected multi-job launch for cold Standard chain + leaves");
    };
    assert!(
        chain_allocs.len() >= 2,
        "Solo guard should keep siblings concurrent when Solo saves < 10s / < 5%: {chain_allocs:?}"
    );
    assert_eq!(chain_allocs.iter().map(|a| a.cores).sum::<u16>(), 30);
}

#[test]
fn bimodal_profiled_builds_are_not_crippled_by_efficiency_cap() {
    let ctx = workstation_30_ctx(0, 30, 8, 100);

    // Profiled glibc (s=15.6, w=72.4, w/s=4.64 -> old eff35 cap was 11c!) + 1.7s 1c helper
    // -> runs concurrently at [29, 1] instead of crippling glibc to 11c.
    let d_glibc = drv("glibc");
    let d_tiny = drv("tiny-helper");
    let glibc_prof = timing_profile("glibc", 15.6, 72.4);
    let tiny_prof = timing_profile("tiny-helper", 1.7, 0.0);
    let mut tiny = profiled_cand(&d_tiny, BuildKind::SingleCore, &tiny_prof, 0.0, 0, 0.0);
    tiny.timing.max_useful_cores = Some(1);
    tiny.mode = ScheduleMode::Serial;

    let ready_glibc = vec![
        profiled_cand(
            &d_glibc,
            BuildKind::ParallelTooling,
            &glibc_prof,
            0.0,
            0,
            0.0,
        ),
        tiny,
    ];
    let BatchPlan::Launch(glibc_allocs) = plan_ready_batch(&ready_glibc, &ready_glibc, &[], &ctx)
    else {
        panic!("expected [29, 1] launch for glibc + 1.7s helper");
    };
    assert_eq!(
        glibc_allocs,
        vec![
            CoreAllocation {
                drv_path: d_glibc,
                cores: 29,
                reason: AllocationReason::Batch,
            },
            CoreAllocation {
                drv_path: d_tiny,
                cores: 1,
                reason: AllocationReason::Batch,
            },
        ]
    );

    // Profiled bimodal 15m (s=600, w=3000, w/s=5 -> old eff35 cap was 12c) + 4x60s siblings
    // -> concentrates 23c on the bimodal build ([23, 7], ~730s instead of ~850s).
    let d_bimodal = drv("bimodal-heavy");
    let sib_drvs: Vec<DrvPath> = (0..4).map(|i| drv(&format!("sib60_{i}"))).collect();
    let bimodal_prof = timing_profile("bimodal-heavy", 600.0, 3000.0);
    let sib_prof = timing_profile("sib60", 12.0, 336.0);
    let mut ready_bimodal = vec![profiled_cand(
        &d_bimodal,
        BuildKind::BigParallel,
        &bimodal_prof,
        0.0,
        0,
        0.0,
    )];
    for d in &sib_drvs {
        ready_bimodal.push(profiled_cand(
            d,
            BuildKind::BigParallel,
            &sib_prof,
            0.0,
            0,
            0.0,
        ));
    }
    let BatchPlan::Launch(bimodal_allocs) =
        plan_ready_batch(&ready_bimodal, &ready_bimodal, &[], &ctx)
    else {
        panic!("expected [23, 7] launch for bimodal 15m + 4x60s");
    };
    assert_eq!(bimodal_allocs.len(), 2);
    assert_eq!(bimodal_allocs[0].drv_path, d_bimodal);
    assert_eq!(bimodal_allocs[0].cores, 23);
    assert_eq!(bimodal_allocs[1].cores, 7);

    // Profiled xgcc (w/s=7.0, blocking 8 stage2 builds) + shorter binutils -> gives xgcc
    // >= 20c (previously capped at 15c by eff35).
    let d_xgcc = drv("xgcc");
    let d_binutils = drv("binutils");
    let xgcc_prof = timing_profile("xgcc", 45.0, 315.0);
    let binutils_prof = timing_profile("binutils", 20.0, 120.0);
    let ready_stage1 = vec![
        profiled_cand(
            &d_xgcc,
            BuildKind::ParallelTooling,
            &xgcc_prof,
            90.0,
            8,
            1600.0,
        ),
        profiled_cand(
            &d_binutils,
            BuildKind::ParallelTooling,
            &binutils_prof,
            20.0,
            1,
            120.0,
        ),
    ];
    let BatchPlan::Launch(stage1_allocs) =
        plan_ready_batch(&ready_stage1, &ready_stage1, &[], &ctx)
    else {
        panic!("expected 2-way launch for profiled xgcc + binutils");
    };
    assert_eq!(stage1_allocs.len(), 2);
    assert_eq!(stage1_allocs[0].drv_path, d_xgcc);
    assert!(
        stage1_allocs[0].cores >= 20,
        "expected profiled xgcc >= 20c (uncapped past 15c), got {stage1_allocs:?}"
    );
    assert_eq!(stage1_allocs[0].cores + stage1_allocs[1].cores, 30);
}

#[test]
fn cold_start_choke_point_floor_protects_prerequisites_and_respects_ram_and_profiles() {
    let ctx = workstation_30_ctx(0, 30, 8, 100);

    // Cold ParallelTooling prereq blocking 20 Standard builds + 5 ParallelTooling leaves
    // -> choke floor raises prereq to 15c, yielding [16, 7, 7] instead of [6, 6, 6, 6, 6].
    let d_prereq = drv("core-prereq");
    let leaf_drvs: Vec<DrvPath> = (0..5).map(|i| drv(&format!("pt-leaf-{i}"))).collect();
    let mut prereq = cand_with_kind(&d_prereq, BuildKind::ParallelTooling, 70.0, 35.4);
    prereq.downstream_compute_count = 20;
    prereq.downstream_compute_work_sec = 20.0 * 112.5;
    let bounds = resolve_core_bounds(&prereq, 30, 32, 128 * GIB, true);
    assert_eq!(min_parallel_cores(&prereq, bounds, 30, 100 * GIB), 15);

    // Fewer than 4 descendants does NOT trigger the cold-start choke floor.
    let mut small_chain = prereq.clone();
    small_chain.downstream_compute_count = 3;
    assert_eq!(min_parallel_cores(&small_chain, bounds, 30, 100 * GIB), 6);

    // Tight host RAM caps the choke floor cleanly so it never deadlocks.
    assert!(min_parallel_cores(&prereq, bounds, 30, 5 * GIB) <= 8);

    let mut ready_pt = vec![prereq];
    for d in &leaf_drvs {
        ready_pt.push(cand_with_kind(d, BuildKind::ParallelTooling, 35.5, 0.0));
    }
    let pending_drvs: Vec<DrvPath> = (0..20).map(|i| drv(&format!("pt-pend-{i}"))).collect();
    let mut unstarted_pt = ready_pt.clone();
    for d in &pending_drvs {
        unstarted_pt.push(cand_with_kind(d, BuildKind::Standard, 45.0, 0.0));
    }
    let BatchPlan::Launch(pt_allocs) = plan_ready_batch(&ready_pt, &unstarted_pt, &[], &ctx) else {
        panic!("expected 3-way launch for cold ParallelTooling choke point + 5 leaves");
    };
    let pt_cores: Vec<u16> = pt_allocs.iter().map(|a| a.cores).collect();
    assert_eq!(pt_allocs[0].drv_path, d_prereq);
    assert!(
        pt_allocs[0].cores >= 15 && pt_cores.len() == 3 && pt_cores.iter().sum::<u16>() == 30,
        "expected choke point >= 15c in 3-way split on B=30 (not [6,6,6,6,6]), got {pt_cores:?}"
    );
    assert_eq!(pt_cores, vec![15, 8, 7]);

    // With heavier downstream work (20 x 210s), greedy tilts another core onto prereq: [16, 7, 7].
    ready_pt[0].downstream_compute_work_sec = 20.0 * 210.0;
    let BatchPlan::Launch(pt_heavy_allocs) = plan_ready_batch(&ready_pt, &unstarted_pt, &[], &ctx)
    else {
        panic!("expected [16, 7, 7] launch");
    };
    let pt_heavy_cores: Vec<u16> = pt_heavy_allocs.iter().map(|a| a.cores).collect();
    assert_eq!(pt_heavy_cores, vec![16, 7, 7]);

    // Cold gcc (BigParallel blocking 30 builds) + 1 BigParallel + 1 ParallelTooling -> [16, 8, 6].
    let d_gcc = drv("gcc-16");
    let d_h1 = drv("heavy-a");
    let d_h2 = drv("heavy-b");
    let mut gcc = cand_with_kind(&d_gcc, BuildKind::BigParallel, 600.0, 400.0);
    gcc.downstream_compute_count = 30;
    gcc.downstream_compute_work_sec = 30.0 * 600.0;
    let ready_gcc = vec![
        gcc,
        cand_with_kind(&d_h1, BuildKind::BigParallel, 197.0, 0.0),
        cand_with_kind(&d_h2, BuildKind::ParallelTooling, 35.5, 0.0),
    ];
    let gcc_pend_drvs: Vec<DrvPath> = (0..30).map(|i| drv(&format!("gcc-pend-{i}"))).collect();
    let mut unstarted_gcc = ready_gcc.clone();
    let pend_600 = timing_profile("gcc-pend", 60.0, 540.0);
    for d in &gcc_pend_drvs {
        unstarted_gcc.push(profiled_cand(
            d,
            BuildKind::Standard,
            &pend_600,
            0.0,
            0,
            0.0,
        ));
    }
    let BatchPlan::Launch(gcc_allocs) = plan_ready_batch(&ready_gcc, &unstarted_gcc, &[], &ctx)
    else {
        panic!("expected [16, 8, 6] for cold gcc choke point + 2 heavy");
    };
    let gcc_cores: Vec<u16> = gcc_allocs.iter().map(|a| a.cores).collect();
    assert_eq!(gcc_cores, vec![16, 8, 6]);

    // Cold xgcc (blocking 8 stage2 builds) + cold binutils -> xgcc gets strictly more cores.
    let d_xgcc = drv("cold-xgcc");
    let d_bin = drv("cold-binutils");
    let mut cold_xgcc = cand_with_kind(&d_xgcc, BuildKind::ParallelTooling, 120.0, 85.0);
    cold_xgcc.downstream_compute_count = 8;
    cold_xgcc.downstream_compute_work_sec = 8.0 * 300.0;
    let ready_cold_pair = vec![
        cold_xgcc,
        cand_with_kind(&d_bin, BuildKind::ParallelTooling, 35.5, 0.0),
    ];
    let BatchPlan::Launch(cold_pair) =
        plan_ready_batch(&ready_cold_pair, &ready_cold_pair, &[], &ctx)
    else {
        panic!("expected 2-way launch for cold xgcc + binutils");
    };
    assert_eq!(cold_pair.len(), 2);
    assert!(cold_pair[0].cores >= 17 && cold_pair[1].cores <= 13);
    assert_eq!(cold_pair[0].cores + cold_pair[1].cores, 30);
}

#[test]
fn tail_idle_accounting_concentrates_blocked_prerequisites_while_preserving_balanced_heavy_waves() {
    let ctx = workstation_30_ctx(0, 30, 8, 100);

    // Scenario A: Profiled 15m build blocking 50 pending builds + 4x60s siblings -> Solo [32].
    let d_blocker = drv("prereq-15m");
    let sib_drvs: Vec<DrvPath> = (0..4).map(|i| drv(&format!("s60_{i}"))).collect();
    let pend_drvs: Vec<DrvPath> = (0..50).map(|i| drv(&format!("pend_{i}"))).collect();
    let blocker_prof = timing_profile("prereq-15m", 60.0, 26_880.0); // wall(32) = 900s
    let sib_prof = timing_profile("s60", 12.0, 336.0); // wall(7) = 60s
    let pend_prof = timing_profile("pend", 60.0, 540.0); // wall(1) = 600s

    let mut ready_a = vec![profiled_cand(
        &d_blocker,
        BuildKind::BigParallel,
        &blocker_prof,
        150.0,
        50,
        50.0 * 600.0,
    )];
    for d in &sib_drvs {
        ready_a.push(profiled_cand(
            d,
            BuildKind::BigParallel,
            &sib_prof,
            0.0,
            0,
            0.0,
        ));
    }
    let mut unstarted_a = ready_a.clone();
    for d in &pend_drvs {
        unstarted_a.push(profiled_cand(
            d,
            BuildKind::BigParallel,
            &pend_prof,
            0.0,
            0,
            0.0,
        ));
    }
    assert_eq!(
        plan_ready_batch(&ready_a, &unstarted_a, &[], &ctx),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_blocker,
            cores: 32,
            reason: AllocationReason::Solo,
        }])
    );

    // Scenario B: Profiled 3m prereq blocking 20 builds + 3x60s siblings -> [23, 7].
    let d_p3 = drv("prereq-3m");
    let p3_prof = timing_profile("prereq-3m", 30.0, 2_760.0); // wall(23)=150s, wall(7)=424s
    let pend20_drvs: Vec<DrvPath> = (0..20).map(|i| drv(&format!("p20_{i}"))).collect();
    let mut ready_b = vec![profiled_cand(
        &d_p3,
        BuildKind::BigParallel,
        &p3_prof,
        60.0,
        20,
        20.0 * 348.0,
    )];
    for d in &sib_drvs[..3] {
        ready_b.push(profiled_cand(
            d,
            BuildKind::BigParallel,
            &sib_prof,
            0.0,
            0,
            0.0,
        ));
    }
    let mut unstarted_b = ready_b.clone();
    for d in &pend20_drvs {
        unstarted_b.push(profiled_cand(
            d,
            BuildKind::BigParallel,
            &sib_prof,
            0.0,
            0,
            0.0,
        ));
    }
    let BatchPlan::Launch(b_allocs) = plan_ready_batch(&ready_b, &unstarted_b, &[], &ctx) else {
        panic!("expected concentrated launch for 3m prereq + 3x60s");
    };
    assert_eq!(b_allocs[0].drv_path, d_p3);
    assert!(
        b_allocs[0].cores >= 23,
        "expected 3m prereq blocking 20 builds to get >= 23c (not 7c), got {b_allocs:?}"
    );

    // Scenario C: Balanced 2x15m heavy + 3x60s (both 94% high-parallel and w/s=5 bimodal)
    // -> [15, 15] (zero regression on balanced multi-heavy waves).
    let d_h1 = drv("heavy-15m-1");
    let d_h2 = drv("heavy-15m-2");
    for (serial, par) in [(300.0, 19_200.0), (600.0, 9_600.0), (600.0, 3_000.0)] {
        let hp = timing_profile("heavy-15m", serial, par);
        let mut ready_c = vec![
            profiled_cand(&d_h1, BuildKind::BigParallel, &hp, 0.0, 0, 0.0),
            profiled_cand(&d_h2, BuildKind::BigParallel, &hp, 0.0, 0, 0.0),
        ];
        for d in &sib_drvs[..3] {
            ready_c.push(profiled_cand(
                d,
                BuildKind::BigParallel,
                &sib_prof,
                0.0,
                0,
                0.0,
            ));
        }
        let BatchPlan::Launch(c_allocs) = plan_ready_batch(&ready_c, &ready_c, &[], &ctx) else {
            panic!("expected [15, 15] launch for balanced 2x15m wave");
        };
        assert_eq!(
            c_allocs,
            vec![
                CoreAllocation {
                    drv_path: d_h1.clone(),
                    cores: 15,
                    reason: AllocationReason::Batch,
                },
                CoreAllocation {
                    drv_path: d_h2.clone(),
                    cores: 15,
                    reason: AllocationReason::Batch,
                },
            ]
        );
    }
}

#[test]
fn active_host_wait_for_cores_concentrates_builds_with_bounded_backfill_and_90s_cap() {
    // Case 1: Profiled 15m build arrives with 10c free while 2 active builds have 45s left
    // -> waits 45s for Solo 32c instead of locking into 10c for 2400s+.
    let d_15m = drv("heavy-arriving");
    let d_long_1c = drv("long-serial");
    let d_short = drv("quick-20s");
    let prof_15m = timing_profile("heavy-arriving", 120.0, 24_960.0); // wall(10)=2616s, wall(32)=900s
    let active_two = vec![
        active_compute_build("act1", 10, 100.0, 60.0), // 40s left
        active_compute_build("act2", 10, 100.0, 55.0), // 45s left
    ];
    let ctx_10free = workstation_30_ctx(2, 10, 6, 80);

    // Long 1c sibling (60s > 1.05 * 45s) must NOT backfill and block Solo!
    let long_1c_prof = timing_profile("long-serial", 60.0, 0.0);
    let mut long_1c = profiled_cand(
        &d_long_1c,
        BuildKind::SingleCore,
        &long_1c_prof,
        0.0,
        0,
        0.0,
    );
    long_1c.timing.max_useful_cores = Some(1);
    long_1c.mode = ScheduleMode::Serial;

    let ready_wait = vec![
        profiled_cand(&d_15m, BuildKind::BigParallel, &prof_15m, 0.0, 0, 0.0),
        long_1c,
    ];
    match plan_ready_batch(&ready_wait, &ready_wait, &active_two, &ctx_10free) {
        BatchPlan::WaitForCores {
            waiting_for,
            needed_cores,
            available_cores,
            estimated_wait_sec,
        } => {
            assert_eq!(waiting_for, d_15m);
            assert_eq!(needed_cores, 32);
            assert_eq!(available_cores, 10);
            assert!((estimated_wait_sec - 45.0).abs() < 1e-6);
        }
        other => panic!("expected WaitForCores for Solo 32c, got {other:?}"),
    }

    // Short 20s sibling (20s <= 1.05 * 45s) DOES backfill cleanly while waiting.
    let short_prof = timing_profile("quick-20s", 20.0, 0.0);
    let mut short_sib = profiled_cand(&d_short, BuildKind::SingleCore, &short_prof, 0.0, 0, 0.0);
    short_sib.timing.max_useful_cores = Some(1);
    short_sib.mode = ScheduleMode::Serial;
    let ready_bf = vec![
        profiled_cand(&d_15m, BuildKind::BigParallel, &prof_15m, 0.0, 0, 0.0),
        short_sib,
    ];
    assert_eq!(
        plan_ready_batch(&ready_bf, &ready_bf, &active_two, &ctx_10free),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_short,
            cores: 1,
            reason: AllocationReason::Backfill,
        }])
    );

    // Case 2: Active builds with > 90s remaining exceed MAX_CORE_WAIT_SEC -> launches now.
    let active_slow = vec![
        active_compute_build("slow1", 10, 300.0, 50.0), // 250s left
        active_compute_build("slow2", 10, 300.0, 50.0), // 250s left
    ];
    let ready_solo = vec![profiled_cand(
        &d_15m,
        BuildKind::BigParallel,
        &prof_15m,
        0.0,
        0,
        0.0,
    )];
    match plan_ready_batch(&ready_solo, &ready_solo, &active_slow, &ctx_10free) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs.len(), 1);
            assert_eq!(allocs[0].drv_path, d_15m);
            assert_eq!(allocs[0].cores, 10);
        }
        other => panic!("expected immediate Launch when active rem > 90s, got {other:?}"),
    }

    // Case 3: bison arriving ~0.97s before libmpc(20c) finishes -> WaitForCores -> Solo 32c.
    let d_bison = drv("bison");
    let bison_prof = timing_profile("bison", 66.3, 421.3); // w/s=6.35; wall(10)=108.4s, wall(32)=79.5s
    let libmpc = vec![active_compute_build("libmpc", 20, 4.0, 3.03)]; // rem = max(0.97, 0.25*4) = 1.0s
    let ctx_bison = workstation_30_ctx(1, 10, 7, 80);
    let ready_bison = vec![profiled_cand(
        &d_bison,
        BuildKind::ParallelTooling,
        &bison_prof,
        0.0,
        0,
        0.0,
    )];
    match plan_ready_batch(&ready_bison, &ready_bison, &libmpc, &ctx_bison) {
        BatchPlan::WaitForCores {
            waiting_for,
            needed_cores,
            available_cores,
            estimated_wait_sec,
        } => {
            assert_eq!(waiting_for, d_bison);
            assert_eq!(needed_cores, 32);
            assert_eq!(available_cores, 10);
            assert!((estimated_wait_sec - 1.0).abs() < 1e-6);
        }
        other => panic!("expected WaitForCores for bison before libmpc ends, got {other:?}"),
    }
    // Once libmpc completes, bison immediately gets Solo 32c.
    let ctx_idle = workstation_30_ctx(0, 30, 8, 100);
    assert_eq!(
        plan_ready_batch(&ready_bison, &ready_bison, &[], &ctx_idle),
        BatchPlan::Launch(vec![CoreAllocation {
            drv_path: d_bison,
            cores: 32,
            reason: AllocationReason::Solo,
        }])
    );
}

#[test]
fn active_host_wait_for_cores_accounts_for_ready_siblings_avoiding_phantom_waits() {
    // (a) [heavy_A(15m), heavy_B(15m)] with 15c free & active(15c, rem=85s):
    //     post-wait batch splits [15c, 15c] (same 15c heavy_A already has) -> launches now!
    let da = drv("heavy-a");
    let db = drv("heavy-b");
    let pa = timing_profile("heavy-a", 60.0, 12_600.0); // 900s @ 15c
    let pb = timing_profile("heavy-b", 60.0, 12_600.0);
    let ready_pair = vec![
        profiled_cand(&da, BuildKind::BigParallel, &pa, 0.0, 0, 0.0),
        profiled_cand(&db, BuildKind::BigParallel, &pb, 0.0, 0, 0.0),
    ];

    let act_15c_85s = vec![active_compute_build("act1", 15, 200.0, 115.0)]; // rem=85s
    let ctx_15free = workstation_30_ctx(1, 15, 7, 80);
    match plan_ready_batch(&ready_pair, &ready_pair, &act_15c_85s, &ctx_15free) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs[0].drv_path, da);
            assert_eq!(allocs[0].cores, 15);
        }
        other => panic!("expected immediate launch (no phantom wait for 15c), got {other:?}"),
    }

    // With 14c free & active(16c, rem=80s): post-wait only gives 15c (60s saving < 80s wait)
    // -> launches immediately instead of waiting 80s for 1 extra core.
    let act_16c_80s = vec![active_compute_build("act1", 16, 200.0, 120.0)]; // rem=80s
    let ctx_14free = workstation_30_ctx(1, 14, 7, 80);
    match plan_ready_batch(&ready_pair, &ready_pair, &act_16c_80s, &ctx_14free) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs[0].drv_path, da);
            assert_eq!(allocs[0].cores, 14);
        }
        other => {
            panic!("expected immediate launch when +1c cannot beat 80s wait, got {other:?}")
        }
    }

    // (b) 4 cold BigParallel behind active(20c, rem=5s) with 10c free:
    //     post-wait batch splits [8c, 8c, 7c, 7c] (8c < 10c now) -> launches immediately!
    let cold_drvs: Vec<DrvPath> = (1..=4).map(|i| drv(&format!("cold-bp-{i}"))).collect();
    let cold_ready: Vec<SizerCandidate<'_>> = cold_drvs
        .iter()
        .map(|d| cand_with_kind(d, BuildKind::BigParallel, 180.0, 0.0))
        .collect();
    let act_20c_5s = vec![active_compute_build("act1", 20, 20.0, 15.0)]; // rem=5s
    let ctx_10free = workstation_30_ctx(1, 10, 7, 80);
    match plan_ready_batch(&cold_ready, &cold_ready, &act_20c_5s, &ctx_10free) {
        BatchPlan::Launch(allocs) => {
            assert_eq!(allocs.len(), 1);
            assert_eq!(allocs[0].drv_path, cold_drvs[0]);
            assert_eq!(allocs[0].cores, 10);
        }
        other => panic!("expected immediate launch for 4 cold BigParallel, got {other:?}"),
    }

    // (c1) [heavy_A(15m), heavy_B(15m)] with 10c free & active(20c, rem=30s):
    //      post-wait batch gives [15c, 15c] (`1.5*30 + 900 = 945 <= 0.90*1320`) -> waits cleanly!
    let act_20c_30s = vec![active_compute_build("act1", 20, 100.0, 70.0)]; // rem=30s
    match plan_ready_batch(&ready_pair, &ready_pair, &act_20c_30s, &ctx_10free) {
        BatchPlan::WaitForCores {
            waiting_for,
            needed_cores,
            available_cores,
            estimated_wait_sec,
        } => {
            assert_eq!(waiting_for, da);
            assert_eq!(needed_cores, 15);
            assert_eq!(available_cores, 10);
            assert!((estimated_wait_sec - 30.0).abs() < 1e-6);
        }
        other => panic!("expected WaitForCores for [15c, 15c] concentration, got {other:?}"),
    }

    // (c2) [giant_15m, tiny_1c(60s)] with 10c free & active(20c, rem=30s):
    //      post-wait selects Solo 32c (not blocked by 60s tiny_1c) -> waits cleanly for 32c!
    let d_giant = drv("giant-15m");
    let d_tiny = drv("tiny-60s");
    let p_giant = timing_profile("giant-15m", 60.0, 26_880.0); // 900s @ 32c, 2748s @ 10c
    let p_tiny = timing_profile("tiny-60s", 60.0, 0.0);
    let mut tiny_cand = profiled_cand(&d_tiny, BuildKind::SingleCore, &p_tiny, 0.0, 0, 0.0);
    tiny_cand.timing.max_useful_cores = Some(1);
    tiny_cand.mode = ScheduleMode::Serial;
    let ready_giant_tiny = vec![
        profiled_cand(&d_giant, BuildKind::BigParallel, &p_giant, 0.0, 0, 0.0),
        tiny_cand,
    ];
    match plan_ready_batch(
        &ready_giant_tiny,
        &ready_giant_tiny,
        &act_20c_30s,
        &ctx_10free,
    ) {
        BatchPlan::WaitForCores {
            waiting_for,
            needed_cores,
            available_cores,
            estimated_wait_sec,
        } => {
            assert_eq!(waiting_for, d_giant);
            assert_eq!(needed_cores, 32);
            assert_eq!(available_cores, 10);
            assert!((estimated_wait_sec - 30.0).abs() < 1e-6);
        }
        other => panic!("expected WaitForCores for Solo 32c with tiny sibling, got {other:?}"),
    }
}
