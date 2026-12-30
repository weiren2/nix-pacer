//! End-to-end subprocess CLI integration tests for v0.4.0 commands (`logs`, `watch`,
//! `run diff`, `replay`, `profile rebuild`, `profile seed`, and `plan`).

use std::collections::BTreeMap;
use std::process::{Command as StdCommand, Stdio};
use std::time::Duration;

use nix_pacer::profiler::bundle::{
    PROFILE_BUNDLE_SCHEMA_VERSION, export_profile_bundle_for_target,
};
use nix_pacer::profiler::replay::RunDagSidecar;
use nix_pacer::store::{Store, live_state_path, run_dag_sidecar_path, seeded_state_path};
use nix_pacer::supervisor::{LiveStateFile, RunLock};
use nix_pacer::types::{
    ActivateAction, AttributionSource, BuildSample, DeferReason, DrvMeta, DrvPath, DryRunPlan,
    FailureClass, GIB, ModeSource, OomAttributionSource, PkgKey, PkgProfile, PressureBand,
    RunOutcome, RunTelemetrySample, ScheduleMode, StorePath, TelemetryCompleteness, UiSnapshot,
};
use tempfile::TempDir;

use crate::support::{ChildKillGuard, write_fake_nix_wrapper};

struct SampleSpec<'a> {
    run_id: Option<i64>,
    drv: &'a str,
    pkg: &'a str,
    cores: u16,
    wall_sec: f64,
    peak_gib: u64,
    succeeded: bool,
    log_path: Option<&'a str>,
    finished_at: i64,
}

fn make_sample(spec: SampleSpec<'_>) -> BuildSample {
    let SampleSpec {
        run_id,
        drv,
        pkg,
        cores,
        wall_sec,
        peak_gib,
        succeeded,
        log_path,
        finished_at,
    } = spec;
    BuildSample {
        sample_id: None,
        run_id,
        drv_path: DrvPath::from(drv),
        pkg_key: PkgKey::from(pkg),
        pname: pkg.to_owned(),
        version: "1.0".to_owned(),
        assigned_mode: ScheduleMode::Parallel,
        mode_source: ModeSource::Default,
        assigned_cores: cores,
        concurrent_jobs_max: 2,
        wall_sec,
        phase_durations_json: format!(r#"{{"buildPhase":{wall_sec:.1}}}"#),
        phase_timeline_json: None,
        detected_flags_json: "{}".to_owned(),
        cpu_user_sec: Some(wall_sec * f64::from(cores) * 0.85),
        cpu_sys_sec: Some(1.0),
        build_phase_cpu_sec: Some(wall_sec * f64::from(cores) * 0.8),
        peak_active_cores: Some(f64::from(cores) * 0.9),
        peak_total_mem_bytes: Some(peak_gib * GIB),
        cgroup_memory_peak_bytes: Some(peak_gib * GIB),
        peak_swap_bytes: Some(0),
        peak_pids: Some(16),
        io_read_bytes: None,
        io_write_bytes: None,
        attribution_source: AttributionSource::CgroupV2,
        telemetry_completeness: TelemetryCompleteness::Full,
        oom_killed: false,
        oom_attribution_source: OomAttributionSource::None,
        preempted: false,
        exit_code: if succeeded { 0 } else { 2 },
        succeeded,
        failure_class: (!succeeded).then_some(FailureClass::DeterministicCompile),
        failed_phase: (!succeeded).then_some("buildPhase".to_owned()),
        log_path: log_path.map(str::to_owned),
        retry_count: 0,
        flaky_pass: false,
        pressure_band_at_start: PressureBand::Green,
        host_mem_total_bytes: Some(64 * GIB),
        host_threads: Some(16),
        started_ms: (finished_at - wall_sec as i64) * 1000,
        finished_ms: finished_at * 1000,
        finished_at,
    }
}

fn make_drv_meta(drv: &DrvPath, pname: &str, deps: &[&DrvPath]) -> DrvMeta {
    DrvMeta {
        drv_path: drv.clone(),
        name: format!("{pname}-1.0"),
        pname: pname.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: "/bin/bash".to_owned(),
        builder_args: vec!["-e".to_owned(), "default-builder.sh".to_owned()],
        outputs: BTreeMap::from([(
            "out".to_owned(),
            StorePath::from(format!(
                "/nix/store/11111111111111111111111111111111-{pname}-1.0"
            )),
        )]),
        input_drvs: deps
            .iter()
            .map(|d| ((*d).clone(), vec!["out".to_owned()]))
            .collect(),
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: nix_pacer::types::Accelerator::None,
        has_pgo_markers: false,
    }
}

#[test]
fn cli_v040_logs_run_diff_replay_and_profile_rebuild_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path().join("state");
    let db_path = state_dir.join("state.db");
    let logs_dir = state_dir.join("logs");
    std::fs::create_dir_all(&logs_dir).unwrap();

    let dep_drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-dep-lib-1.0.drv");
    let app_drv = DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-my-app-1.0.drv");

    let store = Store::open(&db_path).unwrap();
    let r1 = store
        .create_run(".#host", None, ActivateAction::Build, &app_drv, 1000)
        .unwrap();
    store
        .finish_run(r1, RunOutcome::PartialFailed, 1080)
        .unwrap();

    let log_r1 = logs_dir.join("run-1-my-app-bbbbbbbb-a1.log");
    std::fs::write(&log_r1, "step 1\nstep 2\nerror: undefined symbol foo\n").unwrap();
    store
        .insert_build_sample(&make_sample(SampleSpec {
            run_id: Some(r1),
            drv: dep_drv.as_str(),
            pkg: "dep-lib",
            cores: 8,
            wall_sec: 40.0,
            peak_gib: 4,
            succeeded: true,
            log_path: None,
            finished_at: 1040,
        }))
        .unwrap();
    let log_str = log_r1.to_string_lossy().into_owned();
    store
        .insert_build_sample(&make_sample(SampleSpec {
            run_id: Some(r1),
            drv: app_drv.as_str(),
            pkg: "my-app",
            cores: 8,
            wall_sec: 25.0,
            peak_gib: 2,
            succeeded: false,
            log_path: Some(&log_str),
            finished_at: 1070,
        }))
        .unwrap();

    let r2 = store
        .create_run(".#host", None, ActivateAction::Build, &app_drv, 2000)
        .unwrap();
    store.finish_run(r2, RunOutcome::Succeeded, 2055).unwrap();
    store
        .insert_build_sample(&make_sample(SampleSpec {
            run_id: Some(r2),
            drv: dep_drv.as_str(),
            pkg: "dep-lib",
            cores: 16,
            wall_sec: 22.0,
            peak_gib: 4,
            succeeded: true,
            log_path: None,
            finished_at: 2022,
        }))
        .unwrap();
    store
        .insert_build_sample(&make_sample(SampleSpec {
            run_id: Some(r2),
            drv: app_drv.as_str(),
            pkg: "my-app",
            cores: 16,
            wall_sec: 30.0,
            peak_gib: 6,
            succeeded: true,
            log_path: None,
            finished_at: 2055,
        }))
        .unwrap();
    store
        .insert_run_telemetry(&RunTelemetrySample {
            run_id: r2,
            timestamp_ms: 2_010_000,
            pressure_band: PressureBand::Green,
            active_jobs: 1,
            cores_used: 16,
            core_budget: 16,
            mem_avail_bytes: 50 * GIB,
            effective_ram_bytes: 46 * GIB,
            admit_budget_bytes: 42 * GIB,
            arc_size_bytes: None,
            arc_reclaim_bytes: None,
            disk_swap_used_bytes: 0,
            zram_used_bytes: 0,
            psi_mem_some10: 0.2,
            psi_mem_full10: 0.0,
            psi_io_full10: 0.1,
            cpu_busy_ratio: Some(0.85),
            psi_cpu_some10: Some(1.0),
            user_psi_cpu_some10: Some(0.3),
            system_psi_cpu_some10: Some(0.2),
            non_build_busy_cores: Some(0.5),
        })
        .unwrap();

    let sidecar_path = run_dag_sidecar_path(&state_dir, r2);
    std::fs::create_dir_all(sidecar_path.parent().unwrap()).unwrap();
    let sidecar = RunDagSidecar {
        run_id: r2,
        flake_ref: ".#host".to_owned(),
        top_drv: app_drv.clone(),
        dry_run: DryRunPlan {
            to_build: vec![dep_drv.clone(), app_drv.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        },
        metas: BTreeMap::from([
            (dep_drv.clone(), make_drv_meta(&dep_drv, "dep-lib", &[])),
            (
                app_drv.clone(),
                make_drv_meta(&app_drv, "my-app", &[&dep_drv]),
            ),
        ]),
    };
    std::fs::write(&sidecar_path, serde_json::to_string(&sidecar).unwrap()).unwrap();
    drop(store);

    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    // 1. `nix-pacer logs` (latest has no failures; `--run 1 --tail 2` prints failing log tail).
    let logs_latest = StdCommand::new(nix_pacer_bin)
        .args(["logs", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(logs_latest.status.success());
    assert!(String::from_utf8_lossy(&logs_latest.stdout).contains("No failed build logs found"));

    let logs_r1 = StdCommand::new(nix_pacer_bin)
        .args(["logs", "--run", "1", "--tail", "2", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(logs_r1.status.success());
    let logs_stdout = String::from_utf8_lossy(&logs_r1.stdout);
    assert!(logs_stdout.contains("run #1 | my-app"));
    assert!(!logs_stdout.contains("step 1"));
    assert!(logs_stdout.contains("step 2"));
    assert!(logs_stdout.contains("error: undefined symbol foo"));

    let logs_all_filter = StdCommand::new(nix_pacer_bin)
        .args(["logs", "--all", "my-app", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(logs_all_filter.status.success());
    assert!(String::from_utf8_lossy(&logs_all_filter.stdout).contains("run #1 | my-app"));

    // 2. `nix-pacer run diff 1 --latest` (human + JSON).
    let diff_human = StdCommand::new(nix_pacer_bin)
        .args(["run", "diff", "1", "--latest", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(
        diff_human.status.success(),
        "run diff failed: {}",
        String::from_utf8_lossy(&diff_human.stderr)
    );
    let diff_text = String::from_utf8_lossy(&diff_human.stdout);
    assert!(diff_text.contains("Run #1 ("));
    assert!(diff_text.contains("vs Run #2 ("));
    assert!(diff_text.contains("dep-lib"));

    let diff_json_out = StdCommand::new(nix_pacer_bin)
        .args(["run", "diff", "1", "2", "--json", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(diff_json_out.status.success());
    let diff_json: serde_json::Value = serde_json::from_slice(&diff_json_out.stdout).unwrap();
    assert_eq!(diff_json["run_a"]["run_id"], 1);
    assert_eq!(diff_json["run_b"]["run_id"], 2);

    // 3. `nix-pacer replay --latest --cores 8 --mem-gib 32` (JSON + human).
    let replay_json_out = StdCommand::new(nix_pacer_bin)
        .args([
            "replay",
            "--latest",
            "--cores",
            "8",
            "--mem-gib",
            "32",
            "--json",
            "--state-db",
        ])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(
        replay_json_out.status.success(),
        "replay failed: {}",
        String::from_utf8_lossy(&replay_json_out.stderr)
    );
    let replay_json: serde_json::Value = serde_json::from_slice(&replay_json_out.stdout).unwrap();
    assert_eq!(replay_json["run_id"], 2);
    assert_eq!(replay_json["fidelity"], "exact-sidecar");
    assert_eq!(replay_json["simulated"]["realized_nodes"], 2);
    assert_eq!(replay_json["simulated"]["green_cores"], 8);

    let replay_human = StdCommand::new(nix_pacer_bin)
        .args(["replay", "2", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(replay_human.status.success());
    let replay_text = String::from_utf8_lossy(&replay_human.stdout);
    assert!(replay_text.contains("Replay Run #2"));
    assert!(replay_text.contains("exact-sidecar"));

    // 4. `nix-pacer profile rebuild` (per-package and full rebuild from `build_samples`).
    let rebuild_single = StdCommand::new(nix_pacer_bin)
        .args(["profile", "rebuild", "dep-lib", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(rebuild_single.status.success());
    assert!(String::from_utf8_lossy(&rebuild_single.stdout).contains("Rebuilt profile `dep-lib`"));

    let rebuild_all = StdCommand::new(nix_pacer_bin)
        .args(["profile", "rebuild", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(rebuild_all.status.success());
    assert!(String::from_utf8_lossy(&rebuild_all.stdout).contains("rebuilt=2"));

    let ro = Store::open_read_only(&db_path).unwrap().unwrap();
    let dep_prof = ro
        .get_pkg_profile(&PkgKey::from("dep-lib"))
        .unwrap()
        .unwrap();
    assert_eq!(dep_prof.sample_count, 2);
    assert!(dep_prof.is_calibrated);
}

#[test]
fn cli_v040_watch_idle_and_live_json_stream() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path().join("state");
    let db_path = state_dir.join("state.db");
    let live_path = live_state_path(&state_dir);
    std::fs::create_dir_all(&state_dir).unwrap();

    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    // 1. Idle `nix-pacer watch` (plain and JSON).
    let idle_plain = StdCommand::new(nix_pacer_bin)
        .args(["watch", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(idle_plain.status.success());
    assert!(String::from_utf8_lossy(&idle_plain.stdout).contains("idle"));

    let idle_json = StdCommand::new(nix_pacer_bin)
        .args(["watch", "--ui", "json", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(idle_json.status.success());
    let parsed_idle: serde_json::Value = serde_json::from_slice(&idle_json.stdout).unwrap();
    assert_eq!(parsed_idle["kind"], "idle");
    assert_eq!(parsed_idle["active"], false);

    // 2. Live `nix-pacer watch --ui json` attached to active RunLock + live.json.
    let store = Store::open(&db_path).unwrap();
    let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
    let run_id = store
        .create_run(".#workstation", None, ActivateAction::Build, &top, 1000)
        .unwrap();
    let lock = RunLock::acquire(&state_dir, ".#workstation").unwrap();

    let live_1 = LiveStateFile {
        pid: std::process::id(),
        run_id: Some(run_id),
        flake_ref: ".#workstation".to_owned(),
        started_unix: 1000,
        snapshot: UiSnapshot {
            total_nodes: 4,
            realized: 1,
            pressure_band: PressureBand::Green,
            defer_reason: Some(DeferReason::WaitingForCores),
            cores_used: 8,
            core_budget: 24,
            base_core_budget: 28,
            cpu_contention_trim: 4,
            non_build_busy_cores: Some(5.2),
            user_psi_cpu_some10: Some(11.4),
            elapsed_sec: 4.0,
            timestamp_unix: 1004,
            ..Default::default()
        },
    };
    std::fs::write(&live_path, serde_json::to_string(&live_1).unwrap()).unwrap();

    let child = StdCommand::new(nix_pacer_bin)
        .args(["watch", "--interval-ms", "20", "--ui", "json", "--state-db"])
        .arg(&db_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildKillGuard::new(child);

    std::thread::sleep(Duration::from_millis(120));
    let mut live_2 = live_1;
    live_2.snapshot.realized = 3;
    live_2.snapshot.defer_reason = None;
    live_2.snapshot.cpu_contention_trim = 0;
    live_2.snapshot.core_budget = 28;
    live_2.snapshot.elapsed_sec = 9.0;
    std::fs::write(&live_path, serde_json::to_string(&live_2).unwrap()).unwrap();

    std::thread::sleep(Duration::from_millis(120));
    store
        .finish_run(run_id, RunOutcome::Succeeded, 1010)
        .unwrap();
    let _ = std::fs::remove_file(&live_path);
    lock.release().unwrap();

    let output = {
        let mut child = guard.child_mut().stdout.take().unwrap();
        let mut buf = String::new();
        let status = guard.child_mut().wait().unwrap();
        use std::io::Read as _;
        child.read_to_string(&mut buf).unwrap();
        assert!(status.success(), "watch subprocess failed: {status}");
        buf
    };

    let records: Vec<serde_json::Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(records.iter().any(|r| {
        r["kind"] == "snapshot"
            && r["snapshot"]["base_core_budget"] == 28
            && r["snapshot"]["cpu_contention_trim"] == 4
            && r["snapshot"]["defer_reason"] == "waiting_for_cores"
    }));
    assert!(
        records.iter().any(|r| {
            r["kind"] == "event" && r["event"]["RunFinished"]["outcome"] == "succeeded"
        })
    );
}

#[test]
fn cli_v040_profile_seed_execute_policy_seed_and_plan_parity() {
    let tmp = TempDir::new().unwrap();
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();

    // Real ATerm `.drv` files on disk so `load_derivations` reads them cleanly.
    let leaf_drv_path = tmp
        .path()
        .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-leaf-cc-1.0.drv");
    let app_drv_path = tmp
        .path()
        .join("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-top-app-1.0.drv");

    std::fs::write(
        &leaf_drv_path,
        r#"Derive([("out","/nix/store/88888888888888888888888888888888-leaf-cc-1.0","","")],[],[],"x86_64-linux","/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash/bin/bash",["-e","/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"],[("NIX_CFLAGS_COMPILE","-march=znver3"),("name","leaf-cc-1.0"),("pname","leaf-cc"),("version","1.0")])"#,
    )
    .unwrap();
    std::fs::write(
        &app_drv_path,
        format!(
            r#"Derive([("out","/nix/store/99999999999999999999999999999999-top-app-1.0","","")],[("{}",["out"])],[],"x86_64-linux","/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash/bin/bash",["-e","/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh"],[("name","top-app-1.0"),("pname","top-app"),("version","1.0")])"#,
            leaf_drv_path.display()
        ),
    )
    .unwrap();

    let dry_run_output = format!(
        "these 2 derivations will be built:\n  {}\n  {}\n",
        leaf_drv_path.display(),
        app_drv_path.display(),
    );

    write_fake_nix_wrapper(
        &bin_dir,
        "nix",
        &[
            (
                "FAKE_NIX_EVAL_DRV",
                "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-top-app-1.0.drv".to_owned(),
            ),
            ("FAKE_NIX_DRY_RUN_OUTPUT", dry_run_output),
        ],
    );

    // Export a valid fleet bundle for `leaf-cc` with 5 serial samples so `sample_count >= 3`
    // and `confidence >= 0.70` trigger empirical `Serial` mode on `seed` and `plan`.
    let seed_src = Store::open_in_memory().unwrap();
    let leaf_drv_str = leaf_drv_path.to_string_lossy().into_owned();
    for idx in 0..5_i64 {
        let mut leaf_sample = make_sample(SampleSpec {
            run_id: None,
            drv: &leaf_drv_str,
            pkg: "leaf-cc",
            cores: 16,
            wall_sec: 40.0,
            peak_gib: 2,
            succeeded: true,
            log_path: None,
            finished_at: 1040 + idx * 10,
        });
        leaf_sample.assigned_cores = 16;
        leaf_sample.cpu_user_sec = Some(35.0);
        leaf_sample.cpu_sys_sec = Some(2.0);
        leaf_sample.build_phase_cpu_sec = Some(32.0);
        leaf_sample.peak_active_cores = Some(1.0);
        seed_src.insert_build_sample(&leaf_sample).unwrap();
    }
    seed_src
        .upsert_pkg_profile(&PkgProfile {
            pkg_key: PkgKey::from("leaf-cc"),
            sample_count: 5,
            serial_sec: 40.0,
            parallel_work_sec: 0.0,
            peak_active_cores: Some(1.0),
            max_useful_cores: Some(1),
            peak_commit_bytes: Some(2 * GIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: Some(2 * GIB),
            mem_per_core_bytes: Some(0),
            single_point_ref_cores: Some(16),
            is_calibrated: false,
            max_tested_cores: Some(16),
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Serial),
            observed_pgo: false,
            accelerator: nix_pacer::types::Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: 5,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.90,
            builds_since_mode_change: 5,
            updated_at: 1050,
        })
        .unwrap();
    let bundle = export_profile_bundle_for_target(
        &seed_src,
        &[],
        "0.4.0",
        std::env::consts::ARCH,
        std::env::consts::OS,
        1100,
    )
    .unwrap();
    assert_eq!(bundle.schema_version, PROFILE_BUNDLE_SCHEMA_VERSION);
    let seed_bundle_path = tmp.path().join("seed-bundle.json");
    std::fs::write(&seed_bundle_path, serde_json::to_string(&bundle).unwrap()).unwrap();
    let missing_seed_path = tmp.path().join("missing-seed.json");

    let policy_path = tmp.path().join("policy.json");
    std::fs::write(
        &policy_path,
        serde_json::json!({
            "seedProfiles": [seed_bundle_path, missing_seed_path]
        })
        .to_string(),
    )
    .unwrap();

    let state_dir = tmp.path().join("state");
    let db_path = state_dir.join("state.db");
    let current_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{current_path}", bin_dir.display());
    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    // 1. `nix-pacer profile seed --dry-run` warns on missing file and does NOT create state.db / seeded.json.
    let seed_dry = StdCommand::new(nix_pacer_bin)
        .args(["profile", "seed", "--dry-run", "--policy"])
        .arg(&policy_path)
        .arg("--state-db")
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(seed_dry.status.success());
    assert!(String::from_utf8_lossy(&seed_dry.stderr).contains("skipped"));
    assert!(String::from_utf8_lossy(&seed_dry.stdout).contains("Dry-run profile seed"));
    assert!(!db_path.exists());
    assert!(!seeded_state_path(&state_dir).exists());

    // 2. `nix-pacer plan` (human + JSON) computes Closure ETA, Cache-miss summary, and reads
    //    `seedProfiles` in-memory WITHOUT creating state.db or seeded.json!
    let plan_human = StdCommand::new(nix_pacer_bin)
        .args(["plan", ".#host", "--policy"])
        .arg(&policy_path)
        .arg("--state-db")
        .arg(&db_path)
        .env("PATH", &test_path)
        .output()
        .unwrap();
    assert!(
        plan_human.status.success(),
        "plan human failed: {}",
        String::from_utf8_lossy(&plan_human.stderr)
    );
    let plan_text = String::from_utf8_lossy(&plan_human.stdout);
    assert!(plan_text.contains("Closure ETA :"));
    assert!(
        plan_text.contains(
            "Cache-miss  : 1 root cause(s) -> 1 transitive rebuild(s) (2 total to build)"
        )
    );
    assert!(plan_text.contains("compiler/env-override"));
    assert!(!db_path.exists());
    assert!(!seeded_state_path(&state_dir).exists());

    let plan_json_out = StdCommand::new(nix_pacer_bin)
        .args(["plan", ".#host", "--ui", "json", "--policy"])
        .arg(&policy_path)
        .arg("--state-db")
        .arg(&db_path)
        .env("PATH", &test_path)
        .output()
        .unwrap();
    assert!(plan_json_out.status.success());
    let plan_json: serde_json::Value = serde_json::from_slice(&plan_json_out.stdout).unwrap();
    assert!(plan_json["closure_eta_sec"].as_f64().unwrap() > 0.0);
    assert_eq!(plan_json["cache_miss_summary"]["root_miss_count"], 1);
    assert_eq!(
        plan_json["cache_miss_summary"]["transitive_rebuild_count"],
        1
    );
    let leaf_plan_node = plan_json["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["pkg_key"] == "leaf-cc")
        .expect("leaf-cc in plan nodes");
    assert_eq!(leaf_plan_node["mode"], "serial");
    assert_eq!(leaf_plan_node["mode_source"], "empirical");
    assert!(!db_path.exists());
    assert!(!seeded_state_path(&state_dir).exists());

    // 3. `nix-pacer build` applies `policy.seedProfiles` cleanly (warning on missing, no crash!),
    //    writes `seeded.json`, and seeds `leaf-cc` into `state.db`.
    let build_out = StdCommand::new(nix_pacer_bin)
        .args(["build", ".#host", "--ui", "plain", "--policy"])
        .arg(&policy_path)
        .arg("--state-db")
        .arg(&db_path)
        .env("PATH", &test_path)
        .output()
        .unwrap();
    assert!(
        build_out.status.success(),
        "nix-pacer build with seedProfiles failed: {}",
        String::from_utf8_lossy(&build_out.stderr)
    );
    assert!(String::from_utf8_lossy(&build_out.stderr).contains("skipped"));
    assert!(seeded_state_path(&state_dir).exists());
    let ro = Store::open_read_only(&db_path).unwrap().unwrap();
    assert!(
        ro.get_pkg_profile(&PkgKey::from("leaf-cc"))
            .unwrap()
            .is_some()
    );
    drop(ro);

    // 4. Subsequent `nix-pacer profile seed` sees `already_seeded=1`.
    let seed_repeat = StdCommand::new(nix_pacer_bin)
        .args(["profile", "seed", "--policy"])
        .arg(&policy_path)
        .arg("--state-db")
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(seed_repeat.status.success());
    assert!(String::from_utf8_lossy(&seed_repeat.stdout).contains("already_seeded=1"));
}
