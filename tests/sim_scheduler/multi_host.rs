//! Multi-host portability, swap/ZFS/UID constraints, fast-lane ARC exemption,
//! tail-phase memory release, and accelerator classification simulations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use nix_pacer::config::policy::{PolicyConfig, PolicyRule, RuleMatch};
use nix_pacer::scheduler::engine::{SchedulerConfig, SchedulerEngine};
use nix_pacer::types::{
    Accelerator, ActivateAction, BuildCancel, CoreSpec, DaemonConfig, DrvPath, DryRunPlan, GIB,
    MIB, MemInfo, PkgKey, PressureBand, PsiMetric, RunOutcome, ScheduleMode, SwapInfo, SwapKind,
    SystemSnapshot, UiEvent, ZfsArc,
};
use nix_pacer::ui::format_ram_status;

use crate::harness::{
    FakeNixBackend, FakeSystemProbe, LaunchRecord, RecordingUi, SimAttemptBehavior,
    healthy_snapshot, make_drv, make_drv_idx, make_meta, seed_calibrated_profile, temp_store,
};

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
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.05),
        non_build_busy_cores: None,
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
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.05),
        non_build_busy_cores: None,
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
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.04),
        non_build_busy_cores: None,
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
async fn sim_20_workstation_32t_256gib_solo_100pct_batch_allocation_fast_quiet_gate_and_no_arc_ui()
{
    // 32T / 256 GiB `build-host` (DiskOnly, non-ZFS):
    // - Critical-path `llvm` (direct dependency of Exclusive PGO `firefox-unwrapped`) concentrates
    //   the full `B_solo=32` pool via idle-host Solo selection instead of fragmenting across short
    //   off-CP crates, while the 7 remaining `Standard` crates pack cleanly at `>= 4c` totaling
    //   `B_green=30`.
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
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.04),
        non_build_busy_cores: None,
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
    let llvm_launch = launches.iter().find(|l| l.drv_path == llvm).unwrap();
    assert!(
        llvm_launch.launched_at_sec < 0.5,
        "critical-path llvm must launch immediately at t=0"
    );
    assert_eq!(
        llvm_launch.cores, 32,
        "critical-path llvm feeding Exclusive PGO firefox should concentrate Solo 32c"
    );
    assert!(
        llvm_launch.is_solo,
        "dominant critical-path llvm should launch via idle-host Solo selection"
    );

    let crate_launches: Vec<&LaunchRecord> = launches
        .iter()
        .filter(|l| wave[1..].contains(&l.drv_path))
        .collect();
    assert_eq!(crate_launches.len(), 7);
    assert!(
        crate_launches.iter().all(|l| l.cores >= 4),
        "every parallel crate must receive at least 4 cores when packing 7 into B_green=30: {crate_launches:?}"
    );
    let crate_cores_sum: u16 = crate_launches.iter().map(|l| l.cores).sum();
    assert_eq!(
        crate_cores_sum, 30,
        "7-crate parallel wave must pack exact B_green=30 cores"
    );
    assert!(
        llvm_launch.cores > crate_launches.iter().map(|l| l.cores).max().unwrap(),
        "critical-path llvm must receive more cores than short peers"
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
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.02),
        non_build_busy_cores: None,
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
    // 32T host (`B_green=30`): batch planning reserves core lane(s) for `Serial` peers so they
    // start immediately alongside `llvm` and pipeline cleanly without waiting for `llvm` to end.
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
    assert!(
        (27..=29).contains(&llvm_launch.cores),
        "Parallel job must leave at least 1 core for ready Serial peers on B_green=30 (expected 27..=29, got {})",
        llvm_launch.cores
    );

    let mut serial_launches_at_t0 = 0usize;
    for s in [&s1, &s2, &s3] {
        let launch = launches.iter().find(|l| &l.drv_path == s).unwrap();
        assert_eq!(launch.mode, ScheduleMode::Serial);
        assert_eq!(launch.cores, 1);
        if launch.launched_at_sec < 0.5 {
            serial_launches_at_t0 += 1;
        }
        assert!(
            launch.launched_at_sec < 9.5,
            "Serial build {s} was starved until after 10s llvm finished (launched at {:.2}s)",
            launch.launched_at_sec
        );
    }
    assert!(
        serial_launches_at_t0 >= 1,
        "at least one Serial peer must co-launch immediately at t=0 alongside llvm"
    );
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
async fn sim_24_warm_arc_exempts_fetches_and_lightweight_builds_while_pacing_heavy_builds() {
    // Warm ZFS ARC leaves MemAvailable (6 GiB) <= reserve (6.4 GiB) -> direct_ram_bytes == 0,
    // with 60 GiB reclaimable ARC. Fetch and Lightweight builds must launch immediately with zero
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
    // - Calibrated `BuildKind::Cuda` (4 GiB + 2.2 GiB/c -> 74.4 GiB at 32c <= 83.6 GiB) lets a
    //   solo CUDA compiler build saturate all 32 cores.
    // - CUDA runtime-only wrapper (`cuda_cudart` without `cuda_nvcc`) gets `BuildKind::Standard`
    //   instead of `BuildKind::Cuda` while preserving `+cuda` pkg_key identity in SQLite.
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
        "calibrated BuildKind::Cuda (4G + 2.2G/c) should allow solo 32c on 83.6 GiB E_ram"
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
