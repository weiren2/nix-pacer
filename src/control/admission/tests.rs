use super::*;
use crate::config::policy::QuietGateConfig;
use crate::control::drain::DrainController;
use crate::types::{
    Accelerator, BuildKind, BuildTiming, DaemonConfig, MIB, MemInfo, ModeSource, PkgKey, PsiMetric,
    SwapInfo, SwapKind, ZfsArc,
};

fn drv(name: &str) -> DrvPath {
    DrvPath::from(format!("/nix/store/{name:0<32}-{name}.drv"))
}

fn workstation_caps(static_uids: Option<u16>) -> HostCapabilities {
    HostCapabilities {
        host_threads: 32,
        online_threads: 32,
        mem_total_bytes: 128 * GIB,
        swap_kind: SwapKind::DiskOnly,
        zfs_present: true,
        psi_mem_io_available: true,
        psi_cpu_available: true,
        dedicated_build_slice: true,
        cgroup_attribution_available: true,
        daemon: DaemonConfig {
            build_users_group: static_uids.map(|_| "nixbld".into()),
            static_build_users: static_uids,
            ..Default::default()
        },
        daemon_cpu_weight: None,
        user_slice_cpu_weight: None,
        daemon_nice: None,
        daemon_cpu_sched_policy: None,
        daemon_io_weight: None,
    }
}

fn workstation_snapshot(mem_avail_gib: u64, arc_gib: u64, swap_used_pct: f64) -> SystemSnapshot {
    let swap_total = 128 * GIB;
    let swap_used = (swap_total as f64 * swap_used_pct) as u64;
    SystemSnapshot {
        timestamp_unix: 1_700_000_000,
        mem: MemInfo {
            mem_total_bytes: 128 * GIB,
            mem_available_bytes: mem_avail_gib * GIB,
            swap: SwapInfo {
                disk_total_bytes: swap_total,
                disk_used_bytes: swap_used,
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
        zfs_arc: (arc_gib > 0).then_some(ZfsArc {
            size_bytes: arc_gib * GIB,
            c_min_bytes: 4 * GIB,
            c_max_bytes: 124 * GIB,
            dnode_size_bytes: 4 * GIB,
        }),
        loadavg_1m: 1.0,
        host_threads: 32,
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    }
}

struct ActiveJobSpec<'a> {
    name: &'a str,
    mode: ScheduleMode,
    is_lightweight: bool,
    cores: u16,
    predicted_gib: u64,
    live_gib: u64,
    ram_gib: u64,
    elapsed_sec: f64,
    is_mem_heavy: bool,
}

fn active_job(spec: ActiveJobSpec<'_>) -> ActiveBuild {
    ActiveBuild {
        drv_path: drv(spec.name),
        pkg_key: PkgKey::from(spec.name),
        mode: spec.mode,
        mode_source: ModeSource::Default,
        accelerator: Accelerator::None,
        quiet_host: spec.mode.is_exclusive(),
        force_solo: spec.mode.is_exclusive(),
        is_mem_heavy: spec.is_mem_heavy,
        is_lightweight: spec.is_lightweight,
        assigned_cores: spec.cores,
        effective_core_footprint: if spec.mode == ScheduleMode::Fetch || spec.is_lightweight {
            0
        } else {
            spec.cores
        },
        predicted_peak_bytes: spec.predicted_gib * GIB,
        live_commit_bytes: spec.live_gib * GIB,
        ram_commit_bytes: spec.ram_gib * GIB,
        est_wall_sec: 120.0,
        slack_sec: 0.0,
        phase_profile: None,
        phase_started_elapsed_sec: 0.0,
        started_unix: 1_700_000_000,
        elapsed_sec: spec.elapsed_sec,
        current_phase: Some("buildPhase".into()),
        in_safe_tail: false,
        attempt: 1,
        concurrent_jobs_max: 2,
        pressure_band_at_start: PressureBand::Green,
        preempting: false,
    }
}

fn candidate<'a>(
    drv_path: &'a DrvPath,
    mode: ScheduleMode,
    build_kind: BuildKind,
) -> LaunchCandidate<'a> {
    let timing = build_kind.initial_timing();
    let is_lightweight = build_kind == BuildKind::Lightweight && mode == ScheduleMode::Parallel;
    LaunchCandidate {
        sizer: SizerCandidate {
            drv_path,
            mode,
            mode_source: ModeSource::Default,
            build_kind,
            profile: None,
            timing,
            manual_min_cores: None,
            manual_max_cores: None,
            retry_cores_cap: None,
            retry_mem_multiplier: 1.0,
            critical_path_sec: timing.wall_sec_at(4).max(1.0),
            downstream_critical_path_sec: 0.0,
            downstream_compute_count: 0,
            downstream_compute_work_sec: 0.0,
            should_reprobe: false,
            is_mem_heavy: matches!(
                build_kind,
                BuildKind::Cuda | BuildKind::Rocm | BuildKind::ExclusivePgo
            ),
        },
        is_lightweight,
        quiet_host: mode.is_exclusive(),
        force_solo: mode.is_exclusive(),
    }
}

fn plan_compute_only(
    ctrl: &mut AdmissionController,
    compute: &[LaunchCandidate<'_>],
    active: &[ActiveBuild],
    snap: &SystemSnapshot,
    drain: &mut DrainController,
    now_sec: f64,
) -> DispatchPlan {
    let unstarted: Vec<SizerCandidate<'_>> = compute
        .iter()
        .map(LaunchCandidate::as_sizer_candidate)
        .collect();
    ctrl.plan_next_launches(
        DispatchInput {
            ready_fetch: &[],
            ready_lightweight: &[],
            ready_compute: compute,
            unstarted_compute: &unstarted,
            active,
            snapshot: snap,
            auto_apply_profiles: true,
            now_sec,
        },
        drain,
    )
}

#[test]
fn fast_lane_fetch_and_lightweight_enforce_all_five_invariants() {
    // Host with max_jobs = 8 and static UID pool = 10.
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(10)));
    assert_eq!(ctrl.fetch_cap(), 4);
    assert_eq!(ctrl.lightweight_cap(), 4);

    let mut drain = DrainController::new(QuietGateConfig::default());
    let snap = workstation_snapshot(80, 0, 0.0);
    let d_fetch = drv("src");
    let d_lw1 = drv("lw1");
    let d_lw2 = drv("lw2");

    // All 8 compute slots full (using all 28 compute cores): Fetch & Lightweight STILL admit
    // with 0 core footprint up to remaining UID slots (10 - 8 = 2)!
    let active_full: Vec<ActiveBuild> = (0..8)
        .map(|i| {
            let name = format!("c{i}");
            active_job(ActiveJobSpec {
                name: &name,
                mode: ScheduleMode::Parallel,
                is_lightweight: false,
                cores: 4,
                predicted_gib: 2,
                live_gib: 1,
                ram_gib: 1,
                elapsed_sec: 20.0,
                is_mem_heavy: false,
            })
        })
        .collect();
    let plan = ctrl.plan_next_launches(
        DispatchInput {
            ready_fetch: &[candidate(&d_fetch, ScheduleMode::Fetch, BuildKind::Fetch)],
            ready_lightweight: &[
                candidate(&d_lw1, ScheduleMode::Parallel, BuildKind::Lightweight),
                candidate(&d_lw2, ScheduleMode::Parallel, BuildKind::Lightweight),
            ],
            ready_compute: &[],
            unstarted_compute: &[],
            active: &active_full,
            snapshot: &snap,
            auto_apply_profiles: true,
            now_sec: 0.0,
        },
        &mut drain,
    );
    assert_eq!(plan.launches.len(), 2);
    assert_eq!(plan.launches[0].drv_path, d_fetch);
    assert_eq!(plan.launches[0].effective_core_footprint, 0);
    assert!(!plan.launches[0].is_lightweight);
    assert_eq!(plan.launches[1].drv_path, d_lw1);
    assert_eq!(plan.launches[1].cores, 1);
    assert_eq!(plan.launches[1].effective_core_footprint, 0);
    assert!(plan.launches[1].is_lightweight);

    // lightweight_cap scales down on small hosts (4T/8G -> max_jobs = 2 -> cap = 2).
    let small_caps = HostCapabilities {
        host_threads: 4,
        mem_total_bytes: 8 * GIB,
        swap_kind: SwapKind::DiskOnly,
        psi_mem_io_available: true,
        ..Default::default()
    };
    let small_ctrl = AdmissionController::new(BudgetsConfig::default(), small_caps);
    assert_eq!(small_ctrl.lightweight_cap(), 2);
    assert_eq!(small_ctrl.fetch_cap(), 2);

    // Active Lightweight does NOT break Strict Solo for a lone ready compute build!
    let mut ctrl32 = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let active_lw = vec![active_job(ActiveJobSpec {
        name: "lw-running",
        mode: ScheduleMode::Parallel,
        is_lightweight: true,
        cores: 1,
        predicted_gib: 0,
        live_gib: 0,
        ram_gib: 0,
        elapsed_sec: 0.5,
        is_mem_heavy: false,
    })];
    let d_big = drv("llvm");
    let solo_plan = plan_compute_only(
        &mut ctrl32,
        &[candidate(
            &d_big,
            ScheduleMode::Parallel,
            BuildKind::BigParallel,
        )],
        &active_lw,
        &snap,
        &mut drain,
        1.0,
    );
    assert_eq!(solo_plan.launches.len(), 1);
    assert_eq!(solo_plan.launches[0].cores, 32);

    // DrainController ReservedGiant blocks Lightweight (while keeping non-force_solo Fetch).
    let d_giant = drv("giant");
    drain.update_reservation(
        Some(crate::control::drain::TopReadyJob {
            drv_path: &d_giant,
            min_mem_bytes: 40 * GIB,
            force_solo: false,
        }),
        60 * GIB,
        20 * GIB,
        1,
        0.0,
    );
    drain.update_reservation(
        Some(crate::control::drain::TopReadyJob {
            drv_path: &d_giant,
            min_mem_bytes: 40 * GIB,
            force_solo: false,
        }),
        60 * GIB,
        20 * GIB,
        1,
        60.0,
    );
    let drained_plan = ctrl32.plan_next_launches(
        DispatchInput {
            ready_fetch: &[candidate(&d_fetch, ScheduleMode::Fetch, BuildKind::Fetch)],
            ready_lightweight: &[candidate(
                &d_lw1,
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
            )],
            ready_compute: &[],
            unstarted_compute: &[],
            active: &active_lw,
            snapshot: &snap,
            auto_apply_profiles: true,
            now_sec: 61.0,
        },
        &mut drain,
    );
    assert_eq!(drained_plan.launches.len(), 1);
    assert_eq!(drained_plan.launches[0].drv_path, d_fetch);

    // In Yellow pressure: Lightweight is exempt from YellowPacing AND does not arm it!
    let mut yellow_ctrl =
        AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut yellow_drain = DrainController::new(QuietGateConfig::default());
    let mut yellow_snap = workstation_snapshot(80, 0, 0.0);
    yellow_snap.psi_memory.some_avg10 = 12.0;
    yellow_ctrl.update_pressure(&yellow_snap, 0.0);
    assert_eq!(yellow_ctrl.band(), PressureBand::Yellow);

    yellow_ctrl.record_launch(ScheduleMode::Parallel, false, 0.0, false);
    let lw_during_pace = yellow_ctrl.plan_next_launches(
        DispatchInput {
            ready_fetch: &[],
            ready_lightweight: &[candidate(
                &d_lw1,
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
            )],
            ready_compute: &[candidate(
                &d_big,
                ScheduleMode::Parallel,
                BuildKind::Standard,
            )],
            unstarted_compute: &[],
            active: &[],
            snapshot: &yellow_snap,
            auto_apply_profiles: true,
            now_sec: 2.0,
        },
        &mut yellow_drain,
    );
    assert_eq!(lw_during_pace.launches.len(), 1);
    assert_eq!(lw_during_pace.launches[0].drv_path, d_lw1);
    assert_eq!(lw_during_pace.defer_reason, Some(DeferReason::YellowPacing));

    // Recording the Lightweight launch must NOT reset the Yellow pacing clock!
    yellow_ctrl.record_planned_launch(&lw_during_pace.launches[0], 9.0);
    let after_pace = plan_compute_only(
        &mut yellow_ctrl,
        &[candidate(
            &d_big,
            ScheduleMode::Parallel,
            BuildKind::Standard,
        )],
        &[],
        &yellow_snap,
        &mut yellow_drain,
        10.5,
    );
    assert_eq!(after_pace.launches.len(), 1);

    // 1 heavy compute + 1 Lightweight in Critical must NEVER trigger preemption!
    let mut crit_ctrl =
        AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut crit_snap = workstation_snapshot(10, 0, 0.50);
    crit_snap.psi_memory.full_avg10 = 30.0;
    crit_ctrl.update_pressure(&crit_snap, 0.0);
    assert_eq!(crit_ctrl.band(), PressureBand::Critical);
    let one_heavy_one_lw = vec![
        active_job(ActiveJobSpec {
            name: "h1",
            mode: ScheduleMode::Parallel,
            is_lightweight: false,
            cores: 8,
            predicted_gib: 20,
            live_gib: 18,
            ram_gib: 18,
            elapsed_sec: 100.0,
            is_mem_heavy: true,
        }),
        active_job(ActiveJobSpec {
            name: "lw",
            mode: ScheduleMode::Parallel,
            is_lightweight: true,
            cores: 1,
            predicted_gib: 0,
            live_gib: 0,
            ram_gib: 0,
            elapsed_sec: 1.0,
            is_mem_heavy: false,
        }),
    ];
    assert_eq!(crit_ctrl.check_preemption(&one_heavy_one_lw, 20.0), None);
    assert_eq!(select_preemption_victim(&one_heavy_one_lw, GIB), None);
}

#[test]
fn atomic_batch_dispatch_launches_balanced_wave_and_paces_second_item_on_warm_arc() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut drain = DrainController::new(QuietGateConfig::default());
    let d1 = drv("big1");
    let d2 = drv("big2");

    // Ample direct RAM: both BigParallel jobs launch atomically at [15c, 15c] on B_green=30.
    let cold_snap = workstation_snapshot(80, 0, 0.0);
    let cands = vec![
        candidate(&d1, ScheduleMode::Parallel, BuildKind::BigParallel),
        candidate(&d2, ScheduleMode::Parallel, BuildKind::BigParallel),
    ];
    let plan = plan_compute_only(&mut ctrl, &cands, &[], &cold_snap, &mut drain, 0.0);
    assert_eq!(plan.launches.len(), 2);
    assert_eq!(plan.launches[0].cores, 15);
    assert_eq!(plan.launches[1].cores, 15);

    // Warm ZFS ARC (direct_ram == 0, 50 GiB reclaimable): item 0 launches at its balanced
    // 15c width while item 1 stops cleanly on ArcRampPacing for 9s!
    let warm_arc = workstation_snapshot(6, 54, 0.0);
    let warm_plan = plan_compute_only(&mut ctrl, &cands, &[], &warm_arc, &mut drain, 0.0);
    assert_eq!(warm_plan.launches.len(), 1);
    assert_eq!(warm_plan.launches[0].drv_path, d1);
    assert_eq!(warm_plan.launches[0].cores, 15);
    assert!(warm_plan.launches[0].uses_arc_reclaim);
    ctrl.record_planned_launch(&warm_plan.launches[0], 0.0);

    // At t=4s, item 1 is still ARC-paced; at t=9s it admits into the reserved 15 cores.
    let active_one = vec![active_job(ActiveJobSpec {
        name: "big1",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 15,
        predicted_gib: 16,
        live_gib: 1,
        ram_gib: 1,
        elapsed_sec: 4.0,
        is_mem_heavy: false,
    })];
    let paced = plan_compute_only(
        &mut ctrl,
        &cands[1..],
        &active_one,
        &warm_arc,
        &mut drain,
        4.0,
    );
    assert!(paced.launches.is_empty());
    assert_eq!(paced.defer_reason, Some(DeferReason::ArcRampPacing));

    let unpaced = plan_compute_only(
        &mut ctrl,
        &cands[1..],
        &active_one,
        &warm_arc,
        &mut drain,
        9.0,
    );
    assert_eq!(unpaced.launches.len(), 1);
    assert_eq!(unpaced.launches[0].drv_path, d2);
    assert_eq!(unpaced.launches[0].cores, 15);
}

#[test]
fn stateless_tail_phase_core_release_and_restore_on_install_check_phase() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut drain = DrainController::new(QuietGateConfig::default());
    let snap = workstation_snapshot(80, 0, 0.0);

    // Active 24c build leaves 4c free (below BigParallel's 7c floor -> WaitingForCores).
    let mut running = active_job(ActiveJobSpec {
        name: "orca",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 24,
        predicted_gib: 10,
        live_gib: 4,
        ram_gib: 4,
        elapsed_sec: 60.0,
        is_mem_heavy: false,
    });
    let d_next = drv("next-big");
    let next_cands = vec![candidate(
        &d_next,
        ScheduleMode::Parallel,
        BuildKind::BigParallel,
    )];

    let waiting = plan_compute_only(
        &mut ctrl,
        &next_cands,
        std::slice::from_ref(&running),
        &snap,
        &mut drain,
        1.0,
    );
    assert!(waiting.launches.is_empty());
    assert_eq!(waiting.defer_reason, Some(DeferReason::WaitingForCores));

    // Entering fixupPhase dynamically drops active_core_footprint() from 24 -> 1 (29c free!).
    running.update_phase(Some("fixupPhase".into()));
    assert_eq!(running.active_core_footprint(), 1);
    let released = plan_compute_only(
        &mut ctrl,
        &next_cands,
        std::slice::from_ref(&running),
        &snap,
        &mut drain,
        2.0,
    );
    assert_eq!(released.launches.len(), 1);
    assert_eq!(released.launches[0].cores, 29);

    // Benign post-fixup hook (`postPatchMkspecs`) keeps safe-tail core release active!
    running.update_phase(Some("postPatchMkspecs".into()));
    assert!(running.is_in_safe_tail());
    assert_eq!(running.active_core_footprint(), 1);
    let hook_released = plan_compute_only(
        &mut ctrl,
        &next_cands,
        std::slice::from_ref(&running),
        &snap,
        &mut drain,
        2.5,
    );
    assert_eq!(hook_released.launches.len(), 1);
    assert_eq!(hook_released.launches[0].cores, 29);

    // Transitioning into installCheckPhase restores active_core_footprint() back to 24!
    running.update_phase(Some("installCheckPhase".into()));
    assert!(!running.is_in_safe_tail());
    assert_eq!(running.active_core_footprint(), 24);
    let restored = plan_compute_only(
        &mut ctrl,
        &next_cands,
        std::slice::from_ref(&running),
        &snap,
        &mut drain,
        3.0,
    );
    assert!(restored.launches.is_empty());
    assert_eq!(restored.defer_reason, Some(DeferReason::WaitingForCores));
}

#[test]
fn solo_giant_uses_disk_swap_only_and_zram_only_caps_force_admit_at_2_cores() {
    let d_cuda = drv("cuda");
    let mut drain = DrainController::new(QuietGateConfig::default());

    // DiskOnly host: CUDA (4G + 2253M/c). E_ram = 1.6G, E_swap = 11.9G -> total 13.5G.
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut tight_disk = workstation_snapshot(8, 0, 0.0);
    tight_disk.mem.swap.disk_total_bytes = 28 * GIB;
    tight_disk.mem.swap.disk_used_bytes = 0;

    let plan = plan_compute_only(
        &mut ctrl,
        &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &tight_disk,
        &mut drain,
        0.0,
    );
    assert_eq!(plan.launches.len(), 1);
    assert_eq!(plan.launches[0].cores, 4);
    assert!(plan.launches[0].solo_with_swap);
    assert!(!plan.launches[0].forced_progress);

    // ZramOnly host: solo_swap_headroom == 0; defers at t=10s and force-admits at 2c at t=130s.
    let zram_caps = HostCapabilities {
        host_threads: 16,
        mem_total_bytes: 16 * GIB,
        swap_kind: SwapKind::ZramOnly,
        psi_mem_io_available: true,
        ..Default::default()
    };
    let mut zram_ctrl = AdmissionController::new(BudgetsConfig::default(), zram_caps);
    let zram_snap = SystemSnapshot {
        mem: MemInfo {
            mem_total_bytes: 16 * GIB,
            mem_available_bytes: 4 * GIB,
            swap: SwapInfo {
                zram_total_bytes: 16 * GIB,
                zram_used_bytes: 2 * GIB,
                zram_mem_used_bytes: 512 * MIB,
                ..Default::default()
            },
        },
        host_threads: 16,
        ..Default::default()
    };
    let defer = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        10.0,
    );
    assert!(defer.launches.is_empty());
    assert_eq!(
        defer.defer_reason,
        Some(DeferReason::MemHeadroomInsufficient)
    );

    let forced = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_cuda, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        130.0,
    );
    assert_eq!(forced.launches.len(), 1);
    assert_eq!(forced.launches[0].cores, 2);
    assert!(!forced.launches[0].solo_with_swap);
    assert!(forced.launches[0].forced_progress);
}

#[test]
fn unified_unmat_uses_zram_ram_factor_and_tail_phase_releases_reserve() {
    let ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let zram_snap = SystemSnapshot {
        mem: MemInfo {
            mem_total_bytes: 32 * GIB,
            mem_available_bytes: 16 * GIB,
            swap: SwapInfo {
                zram_total_bytes: 8 * GIB,
                zram_used_bytes: 4 * GIB,
                zram_mem_used_bytes: GIB,
                ..Default::default()
            },
        },
        host_threads: 16,
        ..Default::default()
    };

    let cg_stats = CgroupStats {
        anon_bytes: 6 * GIB,
        swap_current_bytes: 4 * GIB,
        ..Default::default()
    };
    let ram_commit = sample_ram_commit_bytes(&cg_stats, &zram_snap);
    assert_eq!(ram_commit, 7 * GIB);

    let mut job = active_job(ActiveJobSpec {
        name: "a",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 8,
        predicted_gib: 10,
        live_gib: 10,
        ram_gib: 0,
        elapsed_sec: 30.0,
        is_mem_heavy: false,
    });
    job.ram_commit_bytes = ram_commit;
    let hr = ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job));
    assert_eq!(hr.unmaterialized_bytes, 3 * GIB);

    // Tail phase releases unmaterialized peak reserve; installPhase retains it.
    job.predicted_peak_bytes = 32 * GIB;
    job.ram_commit_bytes = 2 * GIB;
    job.update_phase(Some("installPhase".into()));
    assert_eq!(
        ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
            .unmaterialized_bytes,
        30 * GIB
    );
    job.update_phase(Some("fixupPhase".into()));
    assert_eq!(
        ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
            .unmaterialized_bytes,
        0
    );
    // Custom post-fixup hook preserves safe-tail RAM release; installCheckPhase restores it.
    job.update_phase(Some("postPatchMkspecs".into()));
    assert_eq!(
        ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
            .unmaterialized_bytes,
        0
    );
    job.update_phase(Some("installCheckPhase".into()));
    assert_eq!(
        ctrl.compute_headroom(&zram_snap, std::slice::from_ref(&job))
            .unmaterialized_bytes,
        30 * GIB
    );
}

#[test]
fn yellow_blocks_heavy_co_scheduling_and_critical_preemption_works_with_cooldown() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut drain = DrainController::new(QuietGateConfig::default());
    let d_heavy2 = drv("heavy2");

    let mut yellow_snap = workstation_snapshot(80, 40, 0.0);
    yellow_snap.psi_memory.some_avg10 = 12.0;
    ctrl.update_pressure(&yellow_snap, 0.0);
    assert_eq!(ctrl.band(), PressureBand::Yellow);

    let active_heavy = active_job(ActiveJobSpec {
        name: "h1",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 8,
        predicted_gib: 24,
        live_gib: 10,
        ram_gib: 10,
        elapsed_sec: 30.0,
        is_mem_heavy: true,
    });
    let plan = plan_compute_only(
        &mut ctrl,
        &[candidate(
            &d_heavy2,
            ScheduleMode::Parallel,
            BuildKind::Cuda,
        )],
        std::slice::from_ref(&active_heavy),
        &yellow_snap,
        &mut drain,
        5.0,
    );
    assert!(plan.launches.is_empty());
    assert_eq!(plan.defer_reason, Some(DeferReason::HeavyCoScheduleBlocked));

    let mut crit = workstation_snapshot(10, 0, 0.50);
    crit.psi_memory.full_avg10 = 30.0;
    ctrl.update_pressure(&crit, 10.0);
    assert_eq!(ctrl.band(), PressureBand::Critical);

    let big1 = active_job(ActiveJobSpec {
        name: "big1",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 8,
        predicted_gib: 20,
        live_gib: 18,
        ram_gib: 18,
        elapsed_sec: 120.0,
        is_mem_heavy: true,
    });
    let big2 = active_job(ActiveJobSpec {
        name: "big2",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 8,
        predicted_gib: 20,
        live_gib: 12,
        ram_gib: 12,
        elapsed_sec: 40.0,
        is_mem_heavy: true,
    });
    let fetch = active_job(ActiveJobSpec {
        name: "fetch",
        mode: ScheduleMode::Fetch,
        is_lightweight: false,
        cores: 1,
        predicted_gib: 0,
        live_gib: 0,
        ram_gib: 0,
        elapsed_sec: 2.0,
        is_mem_heavy: false,
    });
    let excl = active_job(ActiveJobSpec {
        name: "pgo",
        mode: ScheduleMode::Exclusive,
        is_lightweight: false,
        cores: 16,
        predicted_gib: 20,
        live_gib: 15,
        ram_gib: 15,
        elapsed_sec: 10.0,
        is_mem_heavy: true,
    });

    let active = vec![big1, big2.clone(), fetch, excl];
    assert_eq!(ctrl.check_preemption(&active, 24.9), None);
    let victim = ctrl.check_preemption(&active, 25.0).unwrap();
    assert_eq!(victim, big2.drv_path);

    ctrl.on_preemption_complete(&victim, 27.0);
    assert_eq!(ctrl.check_preemption(&active, 56.0), None);
    assert_eq!(ctrl.check_preemption(&active, 57.0), None);
    assert_eq!(ctrl.check_preemption(&active, 72.0), Some(big2.drv_path));
}

#[test]
fn memory_exhaustion_retry_multiplier_slice_fallback_and_per_drv_starvation_work() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut drain = DrainController::new(QuietGateConfig::default());
    let d_a = drv("giant-a");
    let d_b = drv("giant-b");

    // MemoryExhaustedHalt pauses dispatch when active is empty and RAM/swap are exhausted.
    let exhausted = workstation_snapshot(2, 0, 0.92);
    let halted = plan_compute_only(
        &mut ctrl,
        &[candidate(
            &d_a,
            ScheduleMode::Parallel,
            BuildKind::BigParallel,
        )],
        &[],
        &exhausted,
        &mut drain,
        0.0,
    );
    assert!(halted.launches.is_empty());
    assert_eq!(halted.defer_reason, Some(DeferReason::MemoryExhaustedHalt));

    // Retry memory multiplier scales predicted commit and right-sizes solo cores downward.
    let tight = workstation_snapshot(18, 0, 0.0); // E_ram = 18 - 6.4 = 11.6 GiB
    let mut retry_cand = candidate(&d_a, ScheduleMode::Parallel, BuildKind::BigParallel);
    retry_cand.sizer.retry_mem_multiplier = 1.5; // (1G + 1G*c) * 1.5 <= 11.6G -> c <= 6
    let retry_plan = plan_compute_only(&mut ctrl, &[retry_cand], &[], &tight, &mut drain, 1.0);
    assert_eq!(retry_plan.launches.len(), 1);
    assert_eq!(retry_plan.launches[0].cores, 6);
    assert_eq!(
        retry_plan.launches[0].estimated_commit_bytes,
        (7 * GIB * 3) / 2
    );

    // Slice RAM fallback runs ONLY when per-drv cgroup attribution is unavailable.
    let mut slice_snap = workstation_snapshot(64, 0, 0.0);
    slice_snap.nix_build_slice_ram_commit_bytes = Some(8 * GIB);
    let zero_ram_job = active_job(ActiveJobSpec {
        name: "idle",
        mode: ScheduleMode::Parallel,
        is_lightweight: false,
        cores: 8,
        predicted_gib: 10,
        live_gib: 0,
        ram_gib: 0,
        elapsed_sec: 20.0,
        is_mem_heavy: false,
    });
    assert_eq!(
        ctrl.compute_headroom(&slice_snap, std::slice::from_ref(&zero_ram_job))
            .unmaterialized_bytes,
        10 * GIB
    );
    let mut no_cg_caps = workstation_caps(Some(32));
    no_cg_caps.cgroup_attribution_available = false;
    let ctrl_no_cg = AdmissionController::new(BudgetsConfig::default(), no_cg_caps);
    assert_eq!(
        ctrl_no_cg
            .compute_headroom(&slice_snap, std::slice::from_ref(&zero_ram_job))
            .unmaterialized_bytes,
        2 * GIB
    );

    // Per-derivation solo starvation timer: giant B must NOT inherit giant A's elapsed clock.
    let zram_caps = HostCapabilities {
        host_threads: 16,
        mem_total_bytes: 16 * GIB,
        swap_kind: SwapKind::ZramOnly,
        psi_mem_io_available: true,
        ..Default::default()
    };
    let mut zram_ctrl = AdmissionController::new(BudgetsConfig::default(), zram_caps);
    let zram_snap = SystemSnapshot {
        mem: MemInfo {
            mem_total_bytes: 16 * GIB,
            mem_available_bytes: 4 * GIB,
            swap: SwapInfo {
                zram_total_bytes: 16 * GIB,
                zram_used_bytes: 2 * GIB,
                zram_mem_used_bytes: 512 * MIB,
                ..Default::default()
            },
        },
        host_threads: 16,
        ..Default::default()
    };
    let r1 = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_a, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        0.0,
    );
    assert_eq!(r1.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
    // Switching to d_b at t=115 resets the timer to 115.
    let r2 = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        115.0,
    );
    assert_eq!(r2.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
    let r3 = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        130.0,
    );
    assert_eq!(r3.defer_reason, Some(DeferReason::MemHeadroomInsufficient));
    let r4 = plan_compute_only(
        &mut zram_ctrl,
        &[candidate(&d_b, ScheduleMode::Parallel, BuildKind::Cuda)],
        &[],
        &zram_snap,
        &mut drain,
        235.0,
    );
    assert_eq!(r4.launches.len(), 1);
    assert!(r4.launches[0].forced_progress);
}

#[test]
fn targeted_exclusive_prevents_deadlock_when_higher_cp_exclusive_arrives() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let snap = workstation_snapshot(96, 0, 0.0);
    let excl_1 = drv("excl-1");
    let excl_2 = drv("excl-2");

    let mut drain = DrainController::new(QuietGateConfig::default());
    assert!(drain.request_exclusive(excl_1.clone()));

    let mut c2 = candidate(&excl_2, ScheduleMode::Exclusive, BuildKind::ExclusivePgo);
    c2.sizer.critical_path_sec = 4000.0;
    let mut c1 = candidate(&excl_1, ScheduleMode::Exclusive, BuildKind::ExclusivePgo);
    c1.sizer.critical_path_sec = 1800.0;

    // Higher-CP `excl_2` leads `ready_compute`, yet `DrainTarget::Exclusive(excl_1)` is armed:
    // admission must select and launch `excl_1` cleanly instead of deadlocking on `excl_2`.
    let plan = plan_compute_only(&mut ctrl, &[c2, c1], &[], &snap, &mut drain, 0.0);
    assert_eq!(plan.defer_reason, None);
    assert_eq!(plan.launches.len(), 1);
    assert_eq!(plan.launches[0].drv_path, excl_1);
    assert_eq!(plan.launches[0].cores, 32);
}

#[test]
fn idle_host_solo_selection_commits_against_solo_cores_even_when_siblings_ready() {
    let mut ctrl = AdmissionController::new(BudgetsConfig::default(), workstation_caps(Some(32)));
    let mut drain = DrainController::new(QuietGateConfig::default());
    let snap = workstation_snapshot(96, 0, 0.0);

    let d_giant = drv("office-suite");
    let d_helper = drv("perl-xs-helper");

    let mut giant = candidate(&d_giant, ScheduleMode::Parallel, BuildKind::BigParallel);
    giant.sizer.timing = BuildTiming {
        serial_sec: 90.0,
        parallel_work_sec: 37_500.0,
        max_useful_cores: None,
    };
    giant.sizer.critical_path_sec = giant.sizer.timing.wall_sec_at(7);

    let mut helper = candidate(&d_helper, ScheduleMode::Serial, BuildKind::SingleCore);
    helper.sizer.timing = BuildTiming {
        serial_sec: 10.6,
        parallel_work_sec: 0.0,
        max_useful_cores: Some(1),
    };
    helper.sizer.critical_path_sec = 10.6;

    // Idle host with 2 ready compute derivations: giant chooses Solo at solo_cores (32c,
    // NOT capped to green_cores = 30c) and commits cleanly in Phase 3.
    let plan = plan_compute_only(&mut ctrl, &[giant, helper], &[], &snap, &mut drain, 0.0);
    assert_eq!(plan.defer_reason, None);
    assert_eq!(plan.launches.len(), 1);
    assert_eq!(plan.launches[0].drv_path, d_giant);
    assert_eq!(plan.launches[0].cores, 32);
    assert_eq!(plan.launches[0].effective_core_footprint, 32);
    assert_eq!(plan.launches[0].reason, "solo_fits_ram_budget");
}
