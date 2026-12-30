//! SQLite persistence plus end-to-end scheduler engine and `nix-pacer` CLI flows (build, trace,
//! profile export/import, and schema rejection).

use std::process::Command as StdCommand;

use nix_pacer::nix::RealNixBackend;
use nix_pacer::store::Store;
use nix_pacer::types::{
    ActivateAction, AttributionSource, BuildCancel, BuildRequest, BuildSample, DrvPath,
    DrvStateRecord, DrvStateStatus, ModeSource, NixBackend, NixPassthroughArgs,
    OomAttributionSource, PkgKey, PressureBand, RunOutcome, ScheduleMode, StorePath,
    TelemetryCompleteness,
};
use tempfile::TempDir;
use tokio::sync::mpsc;

use crate::support::{parse_logged_arg_invocations, write_fake_nix_wrapper};

#[tokio::test]
async fn sqlite_wal_schema_and_build_outcome_persistence() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("state").join("state.db");
    let fake_bin = write_fake_nix_wrapper(tmp.path(), "fake-nix", &[]);
    let backend = RealNixBackend::new().with_nix_bin(&fake_bin);

    let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-ok-phases-1.0.drv");
    let (tx, mut rx) = mpsc::channel(64);
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: drv.clone(),
                outputs: vec!["out".into()],
                cores: 8,
                mode: ScheduleMode::Parallel,
                attempt: 1,
                is_solo: false,
                out_link: None,
                extra_args: NixPassthroughArgs::default(),
            },
            tx,
            BuildCancel::new(),
        )
        .await
        .unwrap();
    drain.await.unwrap();
    assert!(outcome.succeeded);

    let run_id = {
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            store.schema_version().unwrap(),
            nix_pacer::store::CURRENT_SCHEMA_VERSION
        );

        let run_id = store
            .create_run(
                ".#workstation",
                None,
                ActivateAction::Build,
                &drv,
                1_700_000_000,
            )
            .unwrap();

        store
            .upsert_drv_state(&DrvStateRecord {
                drv_path: drv.clone(),
                pkg_key: PkgKey::from("ok-phases"),
                status: DrvStateStatus::Realized,
                attempts: 1,
                last_failure_class: None,
                last_tail_hash: None,
                last_error_excerpt: None,
                updated_at: 1_700_000_010,
            })
            .unwrap();

        store
            .insert_build_sample(&BuildSample {
                sample_id: None,
                run_id: Some(run_id),
                drv_path: drv.clone(),
                pkg_key: PkgKey::from("ok-phases"),
                pname: "ok-phases".into(),
                version: "1.0".into(),
                assigned_mode: ScheduleMode::Parallel,
                mode_source: ModeSource::Default,
                assigned_cores: 8,
                concurrent_jobs_max: 1,
                wall_sec: outcome.wall_sec,
                phase_durations_json: serde_json::to_string(&outcome.phase_durations).unwrap(),
                detected_flags_json: serde_json::to_string(&outcome.detected_flags).unwrap(),
                cpu_user_sec: None,
                cpu_sys_sec: None,
                build_phase_cpu_sec: None,
                peak_total_mem_bytes: None,
                cgroup_memory_peak_bytes: None,
                peak_swap_bytes: None,
                peak_pids: None,
                io_read_bytes: None,
                io_write_bytes: None,
                attribution_source: AttributionSource::LogOnly,
                telemetry_completeness: TelemetryCompleteness::LogOnly,
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
                preempted: false,
                exit_code: outcome.exit_code,
                succeeded: outcome.succeeded,
                failure_class: None,
                failed_phase: None,
                retry_count: 0,
                flaky_pass: false,
                pressure_band_at_start: PressureBand::Green,
                host_mem_total_bytes: Some(128 * nix_pacer::types::GIB),
                host_threads: Some(32),
                finished_at: 1_700_000_010,
                started_ms: 1_700_000_000_000,
                finished_ms: 1_700_000_010_000,
                phase_timeline_json: None,
                log_path: None,
                peak_active_cores: None,
            })
            .unwrap();
        run_id
    };

    let mut reopened = Store::open(&db_path).unwrap();
    let report = reopened.run_startup_maintenance(1_700_000_100).unwrap();
    assert_eq!(report.crashed_runs, 1);

    let run = reopened.get_run(run_id).unwrap().unwrap();
    assert_eq!(run.outcome, RunOutcome::Crashed);

    let state = reopened.get_drv_state(&drv).unwrap().unwrap();
    assert_eq!(state.status, DrvStateStatus::Realized);

    let samples = reopened.list_samples_for_run(run_id).unwrap();
    assert_eq!(samples.len(), 1);
    assert!(samples[0].succeeded);
    assert!(samples[0].phase_durations_json.contains("buildPhase"));
    assert!(samples[0].detected_flags_json.contains("\"lto\":true"));
}

#[test]
fn cli_build_pins_top_drv_and_prefetch_in_state_gcroots_recovers_eval_cache_and_cleans_up() {
    use std::os::unix::fs::symlink;

    let tmp = TempDir::new().unwrap();
    let bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();

    let state_dir = tmp.path().join("state");
    let db_path = state_dir.join("state.db");
    let gcroot_dir = state_dir.join("gcroots");
    std::fs::create_dir_all(&gcroot_dir).unwrap();

    let legacy_xdg = tmp.path().join("xdg-runtime");
    let legacy_nix_pacer = legacy_xdg.join("nix-pacer");
    std::fs::create_dir_all(&legacy_nix_pacer).unwrap();

    // Seed dead-PID stale symlinks in BOTH `<state_dir>/gcroots` and legacy `$XDG_RUNTIME_DIR/nix-pacer`.
    let mut dead_child = StdCommand::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = dead_child.id();
    assert!(dead_child.wait().unwrap().success());
    let stale_state_link = gcroot_dir.join(format!("gcroot-{dead_pid}-0"));
    let stale_legacy_link = legacy_nix_pacer.join(format!("gcroot-{dead_pid}-1"));
    symlink(
        "/nix/store/11111111111111111111111111111111-stale-state",
        &stale_state_link,
    )
    .unwrap();
    symlink(
        "/nix/store/22222222222222222222222222222222-stale-legacy",
        &stale_legacy_link,
    )
    .unwrap();

    // Write a real ATerm `.drv` file on disk for `load_derivations` and reference it in dry-run.
    let local_drv_file = tmp
        .path()
        .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-ok-phases-1.0.drv");
    std::fs::write(
        &local_drv_file,
        r#"Derive([("out","/nix/store/88888888888888888888888888888888-built-out","","")],[],[],"x86_64-linux","/bin/sh",[],[("name","ok-phases-1.0"),("pname","ok-phases"),("version","1.0")])"#,
    )
    .unwrap();

    let stale_top_drv = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-stale-top.drv";
    let refreshed_top_drv = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-refreshed-top.drv";
    let dep_a = "/nix/store/11111111111111111111111111111111-dep-a";
    let dep_b = "/nix/store/22222222222222222222222222222222-dep-b";
    let dry_run_output = format!(
        "this derivation will be built:\n  {}\nthese 2 paths will be fetched (1.00 MiB download):\n  {}\n  {}\n",
        local_drv_file.display(),
        dep_a,
        dep_b
    );

    let snapshot_log = tmp.path().join("gcroot_snapshots.log");
    let pin_fail_marker = tmp.path().join("pin_failed_once");
    let arg_lines_log = tmp.path().join("cli_nix_args.log");

    write_fake_nix_wrapper(
        &bin_dir,
        "nix",
        &[
            ("FAKE_NIX_EVAL_DRV", stale_top_drv.to_owned()),
            ("FAKE_NIX_EVAL_REFRESHED_DRV", refreshed_top_drv.to_owned()),
            (
                "FAKE_NIX_PIN_FAIL_ONCE_MARKER",
                pin_fail_marker.to_string_lossy().into_owned(),
            ),
            ("FAKE_NIX_DRY_RUN_OUTPUT", dry_run_output),
            (
                "FAKE_NIX_GCROOT_DIR",
                gcroot_dir.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_NIX_GCROOT_SNAPSHOT_LOG",
                snapshot_log.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_NIX_ARG_LINES_LOG",
                arg_lines_log.to_string_lossy().into_owned(),
            ),
        ],
    );

    let current_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{current_path}", bin_dir.display());
    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    let out = StdCommand::new(nix_pacer_bin)
        .args(["build", ".#workstation", "--ui", "plain", "--state-db"])
        .arg(&db_path)
        .env("PATH", test_path)
        .env("XDG_RUNTIME_DIR", &legacy_xdg)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "nix-pacer build failed: stdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    // Both stale symlinks (state dir + legacy XDG_RUNTIME_DIR) were swept on startup.
    assert!(std::fs::symlink_metadata(&stale_state_link).is_err());
    assert!(std::fs::symlink_metadata(&stale_legacy_link).is_err());
    assert!(
        pin_fail_marker.exists(),
        "first pin attempt should have failed and triggered re-eval"
    );

    // Verify `top_drv` was pinned BEFORE `dry_run_plan` and BOTH `top_drv` + prefetched
    // substitutes remained pinned in `<state_dir>/gcroots` during `run_build`.
    let snapshots = std::fs::read_to_string(&snapshot_log).unwrap();
    let dry_run_section = snapshots
        .split("stage=dry_run\n")
        .nth(1)
        .and_then(|s| s.split("stage=").next())
        .expect("expected dry_run snapshot");
    assert!(
        dry_run_section.contains(&format!("-> {refreshed_top_drv}")),
        "top_drv must already be pinned during dry_run_plan:\n{dry_run_section}"
    );

    let build_section = snapshots
        .split("stage=run_build\n")
        .nth(1)
        .and_then(|s| s.split("stage=").next())
        .expect("expected run_build snapshot");
    assert!(
        build_section.contains(&format!("-> {refreshed_top_drv}")),
        "top_drv must stay pinned during worker build:\n{build_section}"
    );
    assert!(
        build_section.contains(&format!("-> {dep_a}"))
            && build_section.contains(&format!("-> {dep_b}")),
        "prefetched substitutes must stay pinned during worker build:\n{build_section}"
    );

    // Verify logged Nix invocations used hardened `pin_drv_path` flags, re-evaluated with
    // `--option eval-cache false` after the first pin failed, and pinned prefetch via `--out-link`.
    let invocations = parse_logged_arg_invocations(&arg_lines_log);
    let eval_invocations: Vec<&Vec<String>> = invocations
        .iter()
        .filter(|inv| inv.first().map(String::as_str) == Some("eval"))
        .collect();
    assert!(
        eval_invocations.iter().any(|inv| inv
            .windows(3)
            .any(|w| w == ["--option", "eval-cache", "false"])),
        "expected eval retry with `--option eval-cache false`, got: {eval_invocations:?}"
    );
    let pin_invocations: Vec<&Vec<String>> = invocations
        .iter()
        .filter(|inv| {
            inv.first().map(String::as_str) == Some("build")
                && inv.last().is_some_and(|a| a.ends_with(".drv"))
        })
        .collect();
    assert_eq!(
        pin_invocations.len(),
        2,
        "expected initial + retry pin calls"
    );
    for pin_args in &pin_invocations {
        assert!(pin_args.windows(8).any(|w| {
            w == [
                "--max-jobs",
                "0",
                "--option",
                "builders",
                "",
                "--option",
                "substitute",
                "false",
            ]
        }));
        assert!(pin_args.contains(&"--out-link".to_owned()));
    }
    let prefetch_invocation = invocations
        .iter()
        .find(|inv| inv.contains(&dep_a.to_owned()))
        .expect("expected substitute prefetch invocation");
    assert!(prefetch_invocation.contains(&"--out-link".to_owned()));
    assert!(!prefetch_invocation.contains(&"--no-link".to_owned()));

    // After `nix-pacer build` exits, `<state_dir>/gcroots` and legacy `$XDG_RUNTIME_DIR/nix-pacer` are clean.
    assert_eq!(
        std::fs::read_dir(&gcroot_dir).unwrap().count(),
        0,
        "all active-run GC roots must be cleaned up when nix-pacer exits"
    );
    assert_eq!(
        std::fs::read_dir(&legacy_nix_pacer).unwrap().count(),
        0,
        "nix-pacer must not leave or create GC roots in legacy $XDG_RUNTIME_DIR/nix-pacer"
    );
}

#[tokio::test]
async fn engine_failure_logs_telemetry_phase_timeline_and_cli_trace_profile_roundtrip() {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use nix_pacer::config::PolicyConfig;
    use nix_pacer::probe::default_probe;
    use nix_pacer::scheduler::{SchedulerConfig, SchedulerEngine};
    use nix_pacer::types::{Accelerator, DaemonConfig, DrvMeta, DryRunPlan, HostCapabilities};
    use nix_pacer::ui::PlainUi;

    let tmp = TempDir::new().unwrap();
    let arg_lines_log = tmp.path().join("arg_lines.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[(
            "FAKE_NIX_ARG_LINES_LOG",
            arg_lines_log.to_string_lossy().into_owned(),
        )],
    );

    let state_dir = tmp.path().join("state");
    let db_path = state_dir.join("state.db");
    let logs_dir = state_dir.join("logs");

    let ok_drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-ok-phases-1.0.drv");
    let fail_drv =
        DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-fail-compile-1.0.drv");

    let make_meta = |drv: &DrvPath, pname: &str| DrvMeta {
        drv_path: drv.clone(),
        name: format!("{pname}-1.0"),
        pname: pname.to_owned(),
        version: "1.0".to_owned(),
        system: "x86_64-linux".to_owned(),
        builder: String::new(),
        builder_args: Vec::new(),
        outputs: BTreeMap::from([(
            "out".to_owned(),
            StorePath::from(format!(
                "/nix/store/11111111111111111111111111111111-{pname}"
            )),
        )]),
        input_drvs: BTreeMap::new(),
        input_srcs: Vec::new(),
        env: BTreeMap::new(),
        is_fod: false,
        required_system_features: Vec::new(),
        accelerator: Accelerator::None,
        has_pgo_markers: false,
    };

    let metas = BTreeMap::from([
        (ok_drv.clone(), make_meta(&ok_drv, "ok-phases")),
        (fail_drv.clone(), make_meta(&fail_drv, "fail-compile")),
    ]);
    let plan = DryRunPlan {
        to_build: vec![ok_drv.clone(), fail_drv.clone()],
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };

    let backend = Arc::new(RealNixBackend::new().with_nix_bin(&fake_bin));
    let probe = default_probe();
    let store = Store::open(&db_path).unwrap();

    let mut cfg = SchedulerConfig::new(
        PolicyConfig::default(),
        ".#workstation",
        ActivateAction::Build,
    );
    cfg.logs_dir = Some(logs_dir.clone());
    // Pre-probing capabilities avoids a duplicate `nix config show --json` inside engine.run().
    cfg.preprobed_capabilities = Some(HostCapabilities {
        host_threads: 8,
        mem_total_bytes: 32 * nix_pacer::types::GIB,
        daemon: DaemonConfig::default(),
        ..Default::default()
    });

    let ui = Box::new(PlainUi::with_writer(Vec::new()));
    let mut engine = SchedulerEngine::new(cfg, backend, probe, store, ui);
    let result = engine
        .run(&ok_drv, &plan, metas, BuildCancel::new())
        .await
        .unwrap();

    assert_eq!(result.outcome, RunOutcome::PartialFailed);
    assert_eq!(result.realized.len(), 1);
    assert_eq!(result.permanent_failures.len(), 1);
    assert_eq!(result.completed_builds.len(), 1);

    // Pre-probed capabilities prevented `nix config show --json` from being spawned.
    let invocations = parse_logged_arg_invocations(&arg_lines_log);
    assert!(
        !invocations
            .iter()
            .any(|inv| inv.contains(&"config".to_owned()) && inv.contains(&"show".to_owned())),
        "engine spawned redundant `nix config show` despite preprobed_capabilities"
    );

    // Failure log exists ONLY for the failed build (never for the succeeded build).
    let (_, _, ref fail_report) = result.permanent_failures[0];
    let log_path = fail_report
        .log_path
        .as_ref()
        .expect("expected saved failure log path");
    assert!(log_path.is_file());
    let log_files: Vec<_> = std::fs::read_dir(&logs_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(log_files, vec![log_path.clone()]);
    let log_contents = std::fs::read_to_string(log_path).unwrap();
    assert!(log_contents.contains("# pkg_key: fail-compile"));
    assert!(log_contents.contains("undefined reference to foo"));

    // SQLite store persists sub-second timestamps, ordered phase timeline, log_path, and run_telemetry.
    let store = engine.into_store();
    let samples = store.list_samples_for_run(result.run_id).unwrap();
    assert_eq!(samples.len(), 2);
    let ok_sample = samples
        .iter()
        .find(|s| s.pkg_key.as_str() == "ok-phases")
        .unwrap();
    assert!(ok_sample.started_ms > 0);
    assert!(ok_sample.finished_ms >= ok_sample.started_ms);
    assert!(ok_sample.log_path.is_none());
    let timeline_json = ok_sample
        .phase_timeline_json
        .as_deref()
        .expect("expected phase_timeline_json");
    let spans: Vec<nix_pacer::types::PhaseSpan> = serde_json::from_str(timeline_json).unwrap();
    assert!(!spans.is_empty());
    assert_eq!(spans[0].phase, "unpackPhase");

    let fail_sample = samples
        .iter()
        .find(|s| s.pkg_key.as_str() == "fail-compile")
        .unwrap();
    assert_eq!(
        fail_sample.log_path.as_deref(),
        Some(log_path.to_string_lossy().as_ref())
    );

    let telemetry = store.list_telemetry_for_run(result.run_id).unwrap();
    assert!(telemetry.len() >= 2);
    drop(store);

    // Exercise the compiled `nix-pacer` binary CLI end-to-end.
    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    // 1. `--version`
    let ver_out = StdCommand::new(nix_pacer_bin)
        .arg("--version")
        .output()
        .unwrap();
    assert!(ver_out.status.success());
    let ver_stdout = String::from_utf8(ver_out.stdout).unwrap();
    assert!(ver_stdout.starts_with("nix-pacer "));

    // 2. `status --json` includes `"version"`
    let status_out = StdCommand::new(nix_pacer_bin)
        .args(["status", "--json", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert!(
        status_json["version"]
            .as_str()
            .is_some_and(|v| !v.is_empty())
    );
    assert_eq!(status_json["profiled_packages"], 2);

    // 3. `trace --latest -o <path>` emits valid Chrome Trace / Perfetto JSON
    let trace_path = tmp.path().join("trace.json");
    let trace_out = StdCommand::new(nix_pacer_bin)
        .args(["trace", "--latest", "--state-db"])
        .arg(&db_path)
        .arg("-o")
        .arg(&trace_path)
        .output()
        .unwrap();
    assert!(
        trace_out.status.success(),
        "trace CLI failed: {}",
        String::from_utf8_lossy(&trace_out.stderr)
    );
    let trace_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&trace_path).unwrap()).unwrap();
    assert_eq!(trace_json["metadata"]["run_id"], result.run_id);
    assert!(
        trace_json["traceEvents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["ph"] == "X" && e["cat"] == "phase" && e["name"] == "buildPhase")
    );

    // 4. `profile export` -> scrubbed JSON -> `profile import --dry-run` -> `profile import`
    let bundle_path = tmp.path().join("fleet-bundle.json");
    let export_out = StdCommand::new(nix_pacer_bin)
        .args(["profile", "export", "--state-db"])
        .arg(&db_path)
        .arg("-o")
        .arg(&bundle_path)
        .output()
        .unwrap();
    assert!(export_out.status.success());
    let bundle_raw = std::fs::read_to_string(&bundle_path).unwrap();
    assert!(bundle_raw.contains("nix-pacer-profile-bundle/v1"));
    assert!(
        !bundle_raw.contains(log_path.to_str().unwrap()),
        "exported profile bundle must scrub local failure log paths"
    );

    let target_db = tmp.path().join("target-state").join("state.db");
    let dry_out = StdCommand::new(nix_pacer_bin)
        .args(["profile", "import"])
        .arg(&bundle_path)
        .args(["--dry-run", "--state-db"])
        .arg(&target_db)
        .output()
        .unwrap();
    assert!(dry_out.status.success());
    assert!(
        !target_db.exists(),
        "--dry-run must not create target state DB"
    );

    let import_out = StdCommand::new(nix_pacer_bin)
        .args(["profile", "import"])
        .arg(&bundle_path)
        .args(["--strategy", "merge", "--state-db"])
        .arg(&target_db)
        .output()
        .unwrap();
    assert!(import_out.status.success());
    let import_stdout = String::from_utf8(import_out.stdout).unwrap();
    assert!(import_stdout.contains("imported=2"));

    let target_store = Store::open_read_only(&target_db).unwrap().unwrap();
    assert_eq!(target_store.list_all_pkg_profiles().unwrap().len(), 2);
    let imported_samples = target_store
        .list_non_preempted_samples_for_pkg(&PkgKey::from("ok-phases"), 12)
        .unwrap();
    assert_eq!(imported_samples.len(), 1);
    assert_eq!(imported_samples[0].run_id, None);
}

#[test]
fn cli_trace_cpu_contention_tracks_and_incompatible_schema_rejection() {
    let tmp = TempDir::new().unwrap();
    let nix_pacer_bin = env!("CARGO_BIN_EXE_nix-pacer");

    // 1. Fresh Schema v1 DB: `nix-pacer trace --latest` omits CPU contention tracks/rows where NULL
    //    and emits `"CPU PSI (%)"` and `"Non-Build Busy Cores"` once populated.
    let db_path = tmp.path().join("fresh.db");
    let store = Store::open(&db_path).unwrap();
    assert_eq!(nix_pacer::store::CURRENT_SCHEMA_VERSION, 1);
    assert_eq!(
        store.schema_version().unwrap(),
        nix_pacer::store::CURRENT_SCHEMA_VERSION
    );

    let top_drv = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
    let run_id = store
        .create_run(
            ".#workstation",
            None,
            ActivateAction::Build,
            &top_drv,
            1_700_000_000,
        )
        .unwrap();
    store
        .finish_run(run_id, RunOutcome::Succeeded, 1_700_000_120)
        .unwrap();
    store
        .insert_build_sample(&BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-demo-pkg-1.0.drv"),
            pkg_key: PkgKey::from("demo-pkg"),
            pname: "demo-pkg".to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 16,
            concurrent_jobs_max: 1,
            wall_sec: 100.0,
            phase_durations_json: r#"{"buildPhase":90.0,"installPhase":10.0}"#.to_owned(),
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(1100.0),
            cpu_sys_sec: Some(24.0),
            build_phase_cpu_sec: Some(1011.6),
            peak_total_mem_bytes: Some(4 * nix_pacer::types::GIB),
            cgroup_memory_peak_bytes: Some(4 * nix_pacer::types::GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(32),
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
            host_mem_total_bytes: Some(128 * nix_pacer::types::GIB),
            host_threads: Some(32),
            finished_at: 1_700_000_100,
            started_ms: 1_700_000_000_000,
            finished_ms: 1_700_000_100_000,
            phase_timeline_json: None,
            log_path: None,
            peak_active_cores: Some(15.2),
        })
        .unwrap();

    // First telemetry row has NULL CPU contention fields; trace must omit both counter tracks.
    store
        .insert_run_telemetry(&nix_pacer::types::RunTelemetrySample {
            run_id,
            timestamp_ms: 1_700_000_010_000,
            pressure_band: PressureBand::Green,
            active_jobs: 1,
            cores_used: 16,
            core_budget: 30,
            mem_avail_bytes: 100 * nix_pacer::types::GIB,
            effective_ram_bytes: 94 * nix_pacer::types::GIB,
            admit_budget_bytes: 90 * nix_pacer::types::GIB,
            arc_size_bytes: None,
            arc_reclaim_bytes: None,
            disk_swap_used_bytes: 0,
            zram_used_bytes: 0,
            psi_mem_some10: 0.0,
            psi_mem_full10: 0.0,
            psi_io_full10: 0.0,
            cpu_busy_ratio: Some(0.45),
            psi_cpu_some10: None,
            user_psi_cpu_some10: None,
            system_psi_cpu_some10: None,
            non_build_busy_cores: None,
        })
        .unwrap();
    drop(store);

    let null_trace_out = StdCommand::new(nix_pacer_bin)
        .args(["trace", "--latest", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(
        null_trace_out.status.success(),
        "trace CLI failed on NULL CPU contention row: {}",
        String::from_utf8_lossy(&null_trace_out.stderr)
    );
    let null_parsed: serde_json::Value = serde_json::from_slice(&null_trace_out.stdout).unwrap();
    let null_events = null_parsed["traceEvents"].as_array().unwrap();
    assert!(
        !null_events
            .iter()
            .any(|e| e["ph"] == "C" && e["name"] == "CPU PSI (%)"),
        "CPU PSI (%) track must be omitted when all telemetry rows have NULL CPU PSI"
    );
    assert!(
        !null_events
            .iter()
            .any(|e| e["ph"] == "C" && e["name"] == "Non-Build Busy Cores"),
        "Non-Build Busy Cores track must be omitted when all telemetry rows are NULL"
    );

    // Add a second row carrying populated CPU contention fields; only that row should be emitted.
    let store = Store::open(&db_path).unwrap();
    store
        .insert_run_telemetry(&nix_pacer::types::RunTelemetrySample {
            run_id,
            timestamp_ms: 1_700_000_020_000,
            pressure_band: PressureBand::Green,
            active_jobs: 1,
            cores_used: 30,
            core_budget: 30,
            mem_avail_bytes: 100 * nix_pacer::types::GIB,
            effective_ram_bytes: 94 * nix_pacer::types::GIB,
            admit_budget_bytes: 90 * nix_pacer::types::GIB,
            arc_size_bytes: None,
            arc_reclaim_bytes: None,
            disk_swap_used_bytes: 0,
            zram_used_bytes: 0,
            psi_mem_some10: 0.0,
            psi_mem_full10: 0.0,
            psi_io_full10: 0.0,
            cpu_busy_ratio: Some(0.90),
            psi_cpu_some10: Some(14.2),
            user_psi_cpu_some10: Some(3.8),
            system_psi_cpu_some10: Some(1.6),
            non_build_busy_cores: Some(2.25),
        })
        .unwrap();
    drop(store);

    let trace_out = StdCommand::new(nix_pacer_bin)
        .args(["trace", "--latest", "--state-db"])
        .arg(&db_path)
        .output()
        .unwrap();
    assert!(
        trace_out.status.success(),
        "trace CLI failed on populated CPU contention row: {}",
        String::from_utf8_lossy(&trace_out.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&trace_out.stdout).unwrap();
    let events = parsed["traceEvents"].as_array().unwrap();

    let cpu_psi_events: Vec<&serde_json::Value> = events
        .iter()
        .filter(|e| e["ph"] == "C" && e["name"] == "CPU PSI (%)")
        .collect();
    assert_eq!(
        cpu_psi_events.len(),
        1,
        "only the populated telemetry row should emit CPU PSI (%)"
    );
    assert_eq!(cpu_psi_events[0]["args"]["psi_cpu_some10"], 14.2);
    assert_eq!(cpu_psi_events[0]["args"]["user_psi_cpu_some10"], 3.8);
    assert_eq!(cpu_psi_events[0]["args"]["system_psi_cpu_some10"], 1.6);

    let non_build_events: Vec<&serde_json::Value> = events
        .iter()
        .filter(|e| e["ph"] == "C" && e["name"] == "Non-Build Busy Cores")
        .collect();
    assert_eq!(
        non_build_events.len(),
        1,
        "only the populated telemetry row should emit Non-Build Busy Cores"
    );
    assert_eq!(non_build_events[0]["args"]["non_build_busy_cores"], 2.25);

    // 2. Incompatible schema rejection: DB stamped with `PRAGMA user_version = 4` (not `1`) fails
    //    cleanly in `Store` and in `nix-pacer status` / `nix-pacer trace --latest` with actionable hints.
    let incompat_db = tmp.path().join("incompatible-v4.db");
    drop(Store::open(&incompat_db).unwrap());
    {
        let conn = rusqlite::Connection::open(&incompat_db).unwrap();
        conn.pragma_update(None, "user_version", 4u32).unwrap();
    }

    assert!(matches!(
        Store::open_read_only(&incompat_db),
        Err(nix_pacer::store::StoreError::IncompatibleSchemaVersion {
            found: 4,
            expected: nix_pacer::store::CURRENT_SCHEMA_VERSION,
        })
    ));
    assert!(matches!(
        Store::open(&incompat_db),
        Err(nix_pacer::store::StoreError::IncompatibleSchemaVersion {
            found: 4,
            expected: nix_pacer::store::CURRENT_SCHEMA_VERSION,
        })
    ));

    for (label, args) in [
        ("status", ["status", "--json", "--state-db"]),
        ("trace", ["trace", "--latest", "--state-db"]),
    ] {
        let out = StdCommand::new(nix_pacer_bin)
            .args(args)
            .arg(&incompat_db)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "nix-pacer {label} must fail cleanly on incompatible schema version 4"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr_lower = stderr.to_lowercase();
        assert!(
            stderr_lower.contains("incompatible")
                && stderr.contains('4')
                && stderr.contains('1')
                && (stderr_lower.contains("back up") || stderr_lower.contains("remove")),
            "nix-pacer {label} stderr must report incompatible schema version with backup/remove hint, got: {stderr}"
        );
        assert!(
            !stderr_lower.contains("profile export"),
            "nix-pacer {label} stderr must not suggest `nix-pacer profile export` against an incompatible DB: {stderr}"
        );
    }

    // Confirm neither CLI command silently mutated the incompatible DB's `user_version`.
    let conn = rusqlite::Connection::open(&incompat_db).unwrap();
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);
}
