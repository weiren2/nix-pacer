//! Real `RealNixBackend` subprocess behavior against the `fake-nix.sh` fixture: streaming
//! builds, trust/daemon probes, eval-cache recovery, log ring, prefetch batching, and GC-root pinning.

use std::path::Path;
use std::time::Duration;

use nix_pacer::nix::{
    GcRootGuard, LOG_RING_MAX_BYTES, RealNixBackend, allocate_link_path, parse_nix_passthrough_args,
};
use nix_pacer::types::{
    BuildCancel, BuildRequest, DrvPath, NixBackend, NixPassthroughArgs, ScheduleMode, StorePath,
    TrustStatus, WorkerEvent,
};
use tempfile::TempDir;
use tokio::sync::mpsc;

use crate::support::{parse_logged_arg_invocations, write_fake_nix_wrapper};

#[tokio::test]
async fn end_to_end_streaming_phase_timing_out_link_and_sibling_filtering() {
    let tmp = TempDir::new().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let arg_lines_log = tmp.path().join("arg_lines.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[
            ("FAKE_NIX_ARGV_LOG", argv_log.to_string_lossy().into_owned()),
            (
                "FAKE_NIX_ARG_LINES_LOG",
                arg_lines_log.to_string_lossy().into_owned(),
            ),
        ],
    );

    let backend = RealNixBackend::new()
        .with_nix_bin(&fake_bin)
        .with_nix_store_bin(&fake_bin);

    assert_eq!(
        backend.check_trusted_user().await.unwrap(),
        TrustStatus::Trusted
    );

    let extra = parse_nix_passthrough_args(&[
        "--impure".to_owned(),
        "--override-input".to_owned(),
        "nixpkgs".to_owned(),
        "/tmp/nixpkgs".to_owned(),
        "--show-trace".to_owned(),
        "--option".to_owned(),
        "extra-substituters".to_owned(),
        "https://cache.example.org".to_owned(),
        "--fallback".to_owned(),
    ])
    .unwrap();

    let top_drv = backend
        .eval_toplevel(".#workstation", &extra, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(
        top_drv,
        DrvPath::from("/nix/store/00000000000000000000000000000000-toplevel.drv")
    );

    let plan = backend
        .dry_run_plan(&top_drv, &extra, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(plan.to_build.len(), 3);
    assert_eq!(plan.to_fetch.len(), 3);
    assert_eq!(
        plan.required_outputs[&plan.to_build[0]],
        vec!["out".to_owned(), "dev".to_owned()]
    );
    assert!(!plan.required_outputs.contains_key(&plan.to_build[2]));

    let runtime_dir = tmp.path().join("runtime");
    let out_link = allocate_link_path(&runtime_dir);
    let target_drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-ok-phases-1.0.drv");
    let (tx, mut rx) = mpsc::channel(64);
    let collector = tokio::spawn(async move {
        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        events
    });

    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: target_drv.clone(),
                outputs: vec!["out".into(), "dev".into()],
                cores: 12,
                mode: ScheduleMode::Parallel,
                attempt: 1,
                is_solo: false,
                out_link: Some(out_link.clone()),
                extra_args: extra.clone(),
            },
            tx,
            BuildCancel::new(),
        )
        .await
        .unwrap();

    let events = collector.await.unwrap();

    assert!(outcome.succeeded);
    assert!(!outcome.cancelled);
    assert_eq!(outcome.exit_code, 0);
    assert!(outcome.wall_sec >= 0.15);
    assert_eq!(outcome.last_phase.as_deref(), Some("installPhase"));
    assert!(outcome.phase_durations["unpackPhase"] >= 0.04);
    assert!(outcome.phase_durations["buildPhase"] >= 0.05);
    assert!(outcome.phase_durations["installPhase"] >= 0.02);
    assert!(!outcome.phase_durations.contains_key("checkPhase"));
    let timeline_phases: Vec<&str> = outcome
        .phase_timeline
        .iter()
        .map(|span| span.phase.as_str())
        .collect();
    assert_eq!(
        timeline_phases,
        vec!["unpackPhase", "buildPhase", "installPhase"]
    );
    assert!(outcome.phase_timeline.iter().all(|span| span.start_ms > 0));

    // Realized multi-output symlinks are populated from `--out-link` and cleaned up via GcRootGuard.
    assert_eq!(
        outcome.realized_outputs["out"],
        StorePath::from("/nix/store/88888888888888888888888888888888-built-out")
    );
    assert_eq!(
        outcome.realized_outputs["dev"],
        StorePath::from("/nix/store/88888888888888888888888888888889-built-dev")
    );
    let adopted_guard = GcRootGuard::from_existing_link(out_link.clone());
    adopted_guard.release().unwrap();
    assert!(std::fs::symlink_metadata(&out_link).is_err());
    assert!(std::fs::symlink_metadata(format!("{}-dev", out_link.display())).is_err());

    assert!(outcome.detected_flags.lto);
    assert!(!outcome.detected_flags.cuda);
    assert!(!outcome.detected_flags.rocm);
    assert!(
        outcome
            .log_tail
            .iter()
            .any(|l| l == "warning: plain non-json stderr line")
    );
    assert!(!outcome.log_tail.iter().any(|l| l.contains("sibling-only")));

    let invocations = parse_logged_arg_invocations(&arg_lines_log);
    // Invocation 0: store info --json with `--extra-experimental-features nix-command`.
    assert_eq!(
        invocations[0],
        vec![
            "--extra-experimental-features",
            "nix-command",
            "store",
            "info",
            "--json",
        ]
    );

    // Invocations 1..=2: eval_toplevel (attempt 1 + eval-cache refresh since fake .drv isn't on disk)
    // get eval-only + shared flags, never build-only `--fallback`.
    let eval_invocations: Vec<&Vec<String>> = invocations
        .iter()
        .filter(|inv| inv.first().map(String::as_str) == Some("eval"))
        .collect();
    assert_eq!(eval_invocations.len(), 2);
    for eval_args in &eval_invocations {
        assert!(eval_args.contains(&"--impure".to_owned()));
        assert!(eval_args.contains(&"--override-input".to_owned()));
        assert!(eval_args.contains(&"--show-trace".to_owned()));
        assert!(!eval_args.contains(&"--fallback".to_owned()));
    }
    assert!(
        eval_invocations[1]
            .windows(3)
            .any(|w| w == ["--option", "eval-cache", "false"])
    );

    // dry_run_plan passes `--max-jobs 1 --option builders ""` +
    // build/shared args without eval-only flags.
    let dry_run_args = invocations
        .iter()
        .find(|inv| inv.contains(&"--dry-run".to_owned()))
        .expect("expected dry-run invocation");
    assert!(
        dry_run_args
            .windows(5)
            .any(|w| { w == ["--max-jobs", "1", "--option", "builders", ""] })
    );
    assert!(dry_run_args.contains(&"--show-trace".to_owned()));
    assert!(dry_run_args.contains(&"--fallback".to_owned()));
    assert!(!dry_run_args.contains(&"--impure".to_owned()));
    assert_eq!(
        dry_run_args
            .iter()
            .filter(|a| a.as_str() == "--show-trace")
            .count(),
        1,
        "shared flags must not be duplicated"
    );

    // run_build passes passthrough build_args BEFORE nix-pacer's authoritative flags (with
    // unconditional `-L` following `--log-format internal-json -v`).
    let build_args = invocations
        .iter()
        .find(|inv| inv.contains(&"internal-json".to_owned()))
        .expect("expected worker build invocation");
    let fallback_pos = build_args.iter().position(|a| a == "--fallback").unwrap();
    let log_fmt_pos = build_args.iter().position(|a| a == "--log-format").unwrap();
    assert!(fallback_pos < log_fmt_pos);
    assert!(!build_args.contains(&"--impure".to_owned()));
    assert!(
        build_args
            .windows(4)
            .any(|w| w == ["--log-format", "internal-json", "-v", "-L"])
    );
    assert!(build_args.windows(7).any(|w| {
        w == [
            "--max-jobs",
            "1",
            "--cores",
            "12",
            "--option",
            "builders",
            "",
        ]
    }));
    assert!(build_args.contains(&"--out-link".to_owned()));
    assert_eq!(
        build_args.last().map(String::as_str),
        Some(format!("{}^out,dev", target_drv.as_str()).as_str())
    );

    assert!(events.iter().any(|e| matches!(
        e,
        WorkerEvent::Started {
            activity_id: Some(101),
            ..
        }
    )));
    let phases: Vec<&str> = events
        .iter()
        .filter_map(|e| match e {
            WorkerEvent::PhaseChanged { phase, .. } => Some(phase.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(phases, vec!["unpackPhase", "buildPhase", "installPhase"]);
}

#[tokio::test]
async fn check_trusted_user_handles_polymorphic_int_bool_and_store_ping_fallback() {
    let tmp = TempDir::new().unwrap();

    // `store info --json` returning integer `1` (ping disabled so fallback cannot mask info).
    let bin_int_1 = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-int-1",
        &[
            (
                "FAKE_NIX_STORE_INFO_JSON",
                r#"{"storeDir":"/nix/store","trusted":1,"url":"daemon"}"#.to_owned(),
            ),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    assert_eq!(
        RealNixBackend::new()
            .with_nix_bin(&bin_int_1)
            .check_trusted_user()
            .await
            .unwrap(),
        TrustStatus::Trusted
    );

    // `store info --json` returning boolean `true`.
    let bin_bool_true = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-bool-true",
        &[
            (
                "FAKE_NIX_STORE_INFO_JSON",
                r#"{"storeDir":"/nix/store","trusted":true,"url":"daemon"}"#.to_owned(),
            ),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    assert_eq!(
        RealNixBackend::new()
            .with_nix_bin(&bin_bool_true)
            .check_trusted_user()
            .await
            .unwrap(),
        TrustStatus::Trusted
    );

    // `store info --json` returning integer `0` -> Untrusted.
    let bin_int_0 = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-int-0",
        &[
            (
                "FAKE_NIX_STORE_INFO_JSON",
                r#"{"storeDir":"/nix/store","trusted":0,"url":"daemon"}"#.to_owned(),
            ),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    let status = RealNixBackend::new()
        .with_nix_bin(&bin_int_0)
        .check_trusted_user()
        .await
        .unwrap();
    assert!(
        matches!(status, TrustStatus::Untrusted { .. }),
        "expected Untrusted for trusted=0, got {status:?}"
    );

    // `store info --json` returning boolean `false` -> Untrusted.
    let bin_bool_false = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-bool-false",
        &[
            (
                "FAKE_NIX_STORE_INFO_JSON",
                r#"{"storeDir":"/nix/store","trusted":false,"url":"daemon"}"#.to_owned(),
            ),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    let status = RealNixBackend::new()
        .with_nix_bin(&bin_bool_false)
        .check_trusted_user()
        .await
        .unwrap();
    assert!(
        matches!(status, TrustStatus::Untrusted { .. }),
        "expected Untrusted for trusted=false, got {status:?}"
    );

    // `store info` unsupported -> falls back to `store ping --json` (`trusted: true`).
    let arg_log = tmp.path().join("fallback_args.log");
    let bin_fallback_ok = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-fallback-ok",
        &[
            ("FAKE_NIX_STORE_INFO_FAIL", "1".to_owned()),
            (
                "FAKE_NIX_STORE_PING_JSON",
                r#"{"storeDir":"/nix/store","trusted":true}"#.to_owned(),
            ),
            (
                "FAKE_NIX_ARG_LINES_LOG",
                arg_log.to_string_lossy().into_owned(),
            ),
        ],
    );
    assert_eq!(
        RealNixBackend::new()
            .with_nix_bin(&bin_fallback_ok)
            .check_trusted_user()
            .await
            .unwrap(),
        TrustStatus::Trusted
    );
    let invocations = parse_logged_arg_invocations(&arg_log);
    assert_eq!(
        invocations[0],
        vec![
            "--extra-experimental-features",
            "nix-command",
            "store",
            "info",
            "--json",
        ]
    );
    assert_eq!(
        invocations[1],
        vec![
            "--extra-experimental-features",
            "nix-command",
            "store",
            "ping",
            "--json",
        ]
    );

    // Both `store info` and `store ping` fail -> Unknown.
    let bin_both_fail = write_fake_nix_wrapper(
        tmp.path(),
        "fake-trust-both-fail",
        &[
            ("FAKE_NIX_STORE_INFO_FAIL", "1".to_owned()),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    let status = RealNixBackend::new()
        .with_nix_bin(&bin_both_fail)
        .check_trusted_user()
        .await
        .unwrap();
    assert!(
        matches!(status, TrustStatus::Unknown(_)),
        "expected Unknown when both store info and store ping fail, got {status:?}"
    );
}

#[tokio::test]
async fn eval_toplevel_retries_without_eval_cache_when_drv_missing_and_resolve_out_path_pins() {
    let tmp = TempDir::new().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[
            ("FAKE_NIX_ARGV_LOG", argv_log.to_string_lossy().into_owned()),
            (
                "FAKE_NIX_EVAL_DRV",
                "/nix/store/11111111111111111111111111111111-evicted.drv".to_owned(),
            ),
            (
                "FAKE_NIX_EVAL_REFRESHED_DRV",
                "/nix/store/22222222222222222222222222222222-refreshed.drv".to_owned(),
            ),
        ],
    );

    let backend = RealNixBackend::new().with_nix_bin(&fake_bin);
    let extra = NixPassthroughArgs::default();
    let drv = backend
        .eval_toplevel(".#workstation", &extra, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(
        drv,
        DrvPath::from("/nix/store/22222222222222222222222222222222-refreshed.drv")
    );

    let logged = std::fs::read_to_string(&argv_log).unwrap();
    assert!(logged.contains("--option eval-cache false"));

    // `resolve_out_path` atomically resolves and pins realized `$OUT_PATH` at `out_link`.
    let out_link = allocate_link_path(&tmp.path().join("runtime"));
    let resolved = backend
        .resolve_out_path(&drv, &out_link, &extra, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(
        resolved,
        StorePath::from("/nix/store/99999999999999999999999999999999-nixos-system-resolved")
    );
    let guard = GcRootGuard::from_existing_link(out_link.clone());
    assert_eq!(guard.resolved_store_path().as_ref(), Some(&resolved));
    drop(guard);
    assert!(std::fs::symlink_metadata(&out_link).is_err());
}

#[tokio::test]
async fn log_ring_truncates_at_256kib_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let fake_bin = write_fake_nix_wrapper(tmp.path(), "fake-nix", &[]);
    let backend = RealNixBackend::new().with_nix_bin(&fake_bin);

    let (tx, mut rx) = mpsc::channel(64);
    let drain = tokio::spawn(async move {
        let mut count = 0usize;
        while rx.recv().await.is_some() {
            count += 1;
        }
        count
    });

    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: DrvPath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-ring-overflow.drv",
                ),
                outputs: Vec::new(),
                cores: 4,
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

    let event_count = drain.await.unwrap();
    // Only Started + PhaseChanged are sent on the worker channel (LogLine stays in the ring).
    assert_eq!(event_count, 2);
    assert!(outcome.succeeded);

    let accounted_bytes: usize = outcome.log_tail.iter().map(|l| l.len() + 1).sum();
    assert!(
        accounted_bytes <= LOG_RING_MAX_BYTES,
        "ring buffer exceeded 256 KiB: {accounted_bytes}"
    );
    assert_eq!(
        outcome.log_tail.last().map(String::as_str),
        Some("FINAL_SENTINEL_LINE")
    );
    assert!(!outcome.log_tail[0].starts_with("0000:"));
}

#[tokio::test]
async fn prefetch_batches_at_200_paths_and_load_derivations_reads_disk() {
    let tmp = TempDir::new().unwrap();
    let prefetch_log = tmp.path().join("prefetch.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[(
            "FAKE_NIX_PREFETCH_LOG",
            prefetch_log.to_string_lossy().into_owned(),
        )],
    );

    let backend = RealNixBackend::new().with_nix_bin(&fake_bin);

    let paths: Vec<StorePath> = (0..450)
        .map(|i| StorePath::from(format!("/nix/store/{i:032}-pkg-{i}")))
        .collect();
    let unlinked = backend
        .prefetch_substitutes(
            &paths,
            None,
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap();
    assert!(unlinked.is_empty());

    let batch_lines: Vec<String> = std::fs::read_to_string(&prefetch_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(batch_lines.len(), 3);
    assert!(batch_lines[0].starts_with("batch=200 "));
    assert!(batch_lines[1].starts_with("batch=200 "));
    assert!(batch_lines[2].starts_with("batch=50 "));

    // With `gcroot_dir: Some(...)`, every prefetched path across all batches is pinned via
    // `--out-link` (`<link>`, `<link>-1`, ...) and cleaned up when guards drop.
    let gcroot_dir = tmp.path().join("prefetch-gcroots");
    let pinned_links = backend
        .prefetch_substitutes(
            &paths,
            Some(&gcroot_dir),
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap();
    assert_eq!(pinned_links.len(), 3);
    assert_eq!(
        std::fs::read_dir(&gcroot_dir).unwrap().count(),
        450,
        "expected 450 indirect GC root symlinks across 3 prefetch batches"
    );
    assert_eq!(
        std::fs::read_link(&pinned_links[0]).unwrap(),
        Path::new("/nix/store/00000000000000000000000000000000-pkg-0")
    );
    assert_eq!(
        std::fs::read_link(format!("{}-199", pinned_links[0].display())).unwrap(),
        Path::new("/nix/store/00000000000000000000000000000199-pkg-199")
    );
    assert_eq!(
        std::fs::read_link(format!("{}-49", pinned_links[2].display())).unwrap(),
        Path::new("/nix/store/00000000000000000000000000000449-pkg-449")
    );
    let guards: Vec<GcRootGuard> = pinned_links
        .into_iter()
        .map(GcRootGuard::from_existing_link)
        .collect();
    drop(guards);
    assert_eq!(
        std::fs::read_dir(&gcroot_dir).unwrap().count(),
        0,
        "all 450 prefetch GC root symlinks must be removed on Drop"
    );

    // Partial failure in batch 2 must clean up BOTH batch 1 and partial batch 2 symlinks.
    let fail_prefetch_log = tmp.path().join("fail-prefetch.log");
    let fail_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-prefetch-fail",
        &[
            (
                "FAKE_NIX_PREFETCH_LOG",
                fail_prefetch_log.to_string_lossy().into_owned(),
            ),
            ("FAKE_NIX_PREFETCH_FAIL_BATCH", "2".to_owned()),
        ],
    );
    let fail_gcroot_dir = tmp.path().join("fail-prefetch-gcroots");
    let fail_backend = RealNixBackend::new()
        .with_nix_bin(&fail_bin)
        .with_prefetch_batch_size(2);
    let small_paths = &paths[..4];
    let err = fail_backend
        .prefetch_substitutes(
            small_paths,
            Some(&fail_gcroot_dir),
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("failed with exit 1"));
    assert_eq!(
        std::fs::read_dir(&fail_gcroot_dir).unwrap().count(),
        0,
        "failed prefetch must not leak earlier or partial batch symlinks"
    );

    let drv_file = tmp
        .path()
        .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-demo-1.0.drv");
    std::fs::write(
        &drv_file,
        r#"Derive([("out","/nix/store/11111111111111111111111111111111-demo-1.0","","")],[],[],"x86_64-linux","/bin/sh",[],[("name","demo-1.0"),("pname","demo"),("version","1.0")])"#,
    )
    .unwrap();
    let drv_path = DrvPath::from(drv_file.to_string_lossy().into_owned());
    let loaded = backend
        .load_derivations(std::slice::from_ref(&drv_path))
        .await
        .unwrap();
    assert_eq!(loaded[&drv_path].pname, "demo");
    assert_eq!(loaded[&drv_path].version, "1.0");
}

#[tokio::test]
async fn gcroot_guard_pins_with_hardened_flags_and_cleans_up_on_drop() {
    let tmp = TempDir::new().unwrap();
    let runtime_dir = tmp.path().join("runtime");
    let fake_store = write_fake_nix_wrapper(tmp.path(), "fake-nix-store", &[]);

    let out_path = StorePath::from("/nix/store/11111111111111111111111111111111-nixos-system");
    let link_path = {
        let guard = GcRootGuard::pin_store_path(&fake_store, &runtime_dir, &out_path)
            .await
            .unwrap();
        let link = guard.link_path().to_path_buf();
        assert!(std::fs::symlink_metadata(&link).is_ok());
        assert_eq!(guard.resolved_store_path().as_ref(), Some(&out_path));
        link
    };

    assert!(
        std::fs::symlink_metadata(&link_path).is_err(),
        "GC root symlink was not unlinked on Drop"
    );
}

#[tokio::test]
async fn untrusted_user_compile_failure_and_force_cancellable_eval_and_prefetch() {
    let tmp = TempDir::new().unwrap();
    let untrusted_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-untrusted",
        &[
            (
                "FAKE_NIX_STORE_INFO_JSON",
                r#"{"storeDir":"/nix/store","trusted":0,"url":"daemon"}"#.to_owned(),
            ),
            ("FAKE_NIX_STORE_PING_FAIL", "1".to_owned()),
        ],
    );
    let untrusted_backend = RealNixBackend::new().with_nix_bin(&untrusted_bin);
    let trust = untrusted_backend.check_trusted_user().await.unwrap();
    assert!(
        matches!(trust, TrustStatus::Untrusted { .. }),
        "expected Untrusted when store info returns trusted=0, got {trust:?}"
    );

    let (tx, mut rx) = mpsc::channel(32);
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let outcome = untrusted_backend
        .run_build(
            BuildRequest {
                drv_path: DrvPath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-fail-compile.drv",
                ),
                outputs: vec!["out".into()],
                cores: 4,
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
    assert!(!outcome.succeeded);
    assert!(!outcome.cancelled);
    assert_eq!(outcome.exit_code, 1);
    assert_eq!(outcome.last_phase.as_deref(), Some("buildPhase"));
    assert!(
        outcome
            .log_tail
            .iter()
            .any(|l| l.contains("undefined reference to foo"))
    );

    // `eval_toplevel` honors `BuildCancel.force` promptly.
    let slow_eval_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-slow-eval",
        &[("FAKE_NIX_EVAL_SLEEP", "30".to_owned())],
    );
    let slow_eval_backend = RealNixBackend::new()
        .with_nix_bin(&slow_eval_bin)
        .with_grace_period(Duration::from_secs(30));
    let eval_cancel = BuildCancel::new();
    let eval_force = eval_cancel.force.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        eval_force.cancel();
    });
    let eval_err = slow_eval_backend
        .eval_toplevel(".#workstation", &NixPassthroughArgs::default(), eval_cancel)
        .await
        .unwrap_err();
    assert!(eval_err.to_string().contains("cancelled"));

    // `prefetch_substitutes` honors full `BuildCancel` promptly.
    let slow_prefetch_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-slow-prefetch",
        &[("FAKE_NIX_PREFETCH_SLEEP", "30".to_owned())],
    );
    let slow_backend = RealNixBackend::new()
        .with_nix_bin(&slow_prefetch_bin)
        .with_grace_period(Duration::from_millis(150));
    let prefetch_cancel = BuildCancel::new();
    let prefetch_trigger = prefetch_cancel.graceful.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        prefetch_trigger.cancel();
    });
    let err = slow_backend
        .prefetch_substitutes(
            &[StorePath::from(
                "/nix/store/11111111111111111111111111111111-slow-dep",
            )],
            None,
            &NixPassthroughArgs::default(),
            prefetch_cancel,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cancelled"));
}

#[tokio::test]
async fn pin_drv_path_pins_bare_drv_without_building_and_enforces_postcheck() {
    let tmp = TempDir::new().unwrap();
    let arg_lines_log = tmp.path().join("pin_args.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-pin",
        &[(
            "FAKE_NIX_ARG_LINES_LOG",
            arg_lines_log.to_string_lossy().into_owned(),
        )],
    );
    let backend = RealNixBackend::new().with_nix_bin(&fake_bin);
    let gcroot_dir = tmp.path().join("gcroots");
    let link_path = allocate_link_path(&gcroot_dir);
    let top_drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-system-top.drv");

    let extra = parse_nix_passthrough_args(&[
        "--show-trace".to_owned(),
        "--fallback".to_owned(),
        "--substitute".to_owned(),
    ])
    .unwrap();

    let guard = GcRootGuard::from_existing_link(link_path.clone());
    backend
        .pin_drv_path(&top_drv, &link_path, &extra, BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_link(&link_path).unwrap(),
        Path::new(top_drv.as_str())
    );

    let invocations = parse_logged_arg_invocations(&arg_lines_log);
    assert_eq!(invocations.len(), 1);
    let args = &invocations[0];
    assert_eq!(args.first().map(String::as_str), Some("build"));
    assert!(args.contains(&"--show-trace".to_owned()));
    assert!(!args.contains(&"--fallback".to_owned()));
    assert!(!args.contains(&"--substitute".to_owned()));
    assert!(args.windows(8).any(|w| {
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
    assert_eq!(args.last().map(String::as_str), Some(top_drv.as_str()));

    drop(guard);
    assert!(std::fs::symlink_metadata(&link_path).is_err());

    // Rejects invalid / non-`.drv` targets before spawning Nix.
    let bad_link = allocate_link_path(&gcroot_dir);
    assert!(
        backend
            .pin_drv_path(
                &DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-not-a-drv"),
                &bad_link,
                &NixPassthroughArgs::default(),
                BuildCancel::new(),
            )
            .await
            .is_err()
    );

    // Post-check rejects a symlink pointing at an output instead of the `.drv` and cleans it up.
    let wrong_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-pin-wrong",
        &[(
            "FAKE_NIX_PIN_WRONG_TARGET",
            "/nix/store/99999999999999999999999999999999-built-output".to_owned(),
        )],
    );
    let wrong_backend = RealNixBackend::new().with_nix_bin(&wrong_bin);
    let wrong_link = allocate_link_path(&gcroot_dir);
    let err = wrong_backend
        .pin_drv_path(
            &top_drv,
            &wrong_link,
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("expected"));
    assert!(
        std::fs::symlink_metadata(&wrong_link).is_err(),
        "pin_drv_path must unlink unexpected symlinks on post-check failure"
    );
}
