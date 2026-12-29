use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::Duration;

use pacer::nix::{
    GcRootGuard, LOG_RING_MAX_BYTES, NixError, RealNixBackend, allocate_link_path,
    parse_nix_passthrough_args,
};
use pacer::store::Store;
use pacer::supervisor::{LockError, LockProbe, RunLock};
use pacer::types::{
    ActivateAction, AttributionSource, BuildCancel, BuildRequest, BuildSample, DrvPath,
    DrvStateRecord, DrvStateStatus, ModeSource, NixBackend, NixPassthroughArgs,
    OomAttributionSource, PkgKey, PressureBand, RunOutcome, ScheduleMode, StorePath,
    TelemetryCompleteness, TrustStatus, WorkerEvent,
};
use tempfile::TempDir;
use tokio::sync::mpsc;

fn fake_nix_fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("fake-nix.sh")
}

/// Creates a per-test executable wrapper setting environment variables before `exec`ing
/// `fake-nix.sh`, keeping parallel tests isolated without mutating process-global env vars.
///
/// Writes and `chmod`s the script inside a short-lived child `/bin/sh` so the multi-threaded test
/// process never holds an `O_WRONLY` file descriptor on the wrapper's inode (preventing Linux
/// `ETXTBSY` races when sibling test threads `fork`/`exec` concurrently).
fn write_fake_nix_wrapper(dir: &Path, name: &str, env_vars: &[(&str, String)]) -> PathBuf {
    let wrapper = dir.join(name);
    let mut script = String::from("#!/bin/sh\nset -eu\n");
    for (k, v) in env_vars {
        let escaped = v.replace('\'', "'\"'\"'");
        script.push_str(&format!("export {k}='{escaped}'\n"));
    }
    let fixture = fake_nix_fixture();
    let fixture_escaped = fixture.to_string_lossy().replace('\'', "'\"'\"'");
    script.push_str(&format!("exec /bin/sh '{fixture_escaped}' \"$@\"\n"));

    let status = StdCommand::new("/bin/sh")
        .args([
            "-c",
            "printf '%s' \"$WRAPPER_CONTENT\" > \"$1\" && chmod 0755 \"$1\"",
            "sh",
            wrapper.to_str().expect("wrapper path is valid UTF-8"),
        ])
        .env("WRAPPER_CONTENT", &script)
        .stdin(Stdio::null())
        .status()
        .expect("failed to spawn /bin/sh to write fake-nix wrapper");
    assert!(
        status.success(),
        "failed to write fake-nix wrapper {}",
        wrapper.display()
    );
    wrapper
}

struct ChildKillGuard(Option<Child>);

impl ChildKillGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("child still owned")
    }
}

impl Drop for ChildKillGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn process_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: `pid` was verified `> 0` above; signal `0` only probes process existence
    // without delivering a signal or touching Rust memory.
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

fn parse_logged_arg_invocations(path: &Path) -> Vec<Vec<String>> {
    let raw = std::fs::read_to_string(path).unwrap();
    let mut invocations = Vec::new();
    let mut current = Vec::new();
    for line in raw.lines() {
        if line == "===END===" {
            invocations.push(std::mem::take(&mut current));
        } else if let Some(inner) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            current.push(inner.to_owned());
        }
    }
    invocations
}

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

    // run_build passes passthrough build_args BEFORE pacer's authoritative flags (with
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
async fn probe_daemon_config_and_surgical_nix_config_stripping() {
    let tmp = TempDir::new().unwrap();
    let env_log = tmp.path().join("env.log");
    let arg_lines_log = tmp.path().join("arg_lines.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[
            ("FAKE_NIX_ENV_LOG", env_log.to_string_lossy().into_owned()),
            (
                "FAKE_NIX_ARG_LINES_LOG",
                arg_lines_log.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_NIX_CONFIG_SHOW_JSON",
                r#"{
                    "use-cgroups":{"value":true},
                    "experimental-features":{"value":["nix-command","flakes","cgroups"]},
                    "auto-allocate-uids":{"value":false},
                    "build-users-group":{"value":"nixbld"},
                    "cores":{"value":14},
                    "max-jobs":{"value":0},
                    "builders":{"value":""},
                    "extra-builders":{"value":"ssh-ng://remote-builder x86_64-linux"}
                }"#
                .to_owned(),
            ),
        ],
    );

    let mixed_nix_config = "\
experimental-features = nix-command flakes
max-jobs = 16
cores = 32
builders = \\
  ssh://stale-builder1 x86_64-linux ; \\
  ssh://stale-builder2 aarch64-linux
extra-builders = ssh://stale-extra x86_64-linux
keep-going = true
max-silent-time = 1800
timeout = 3600
log-format = bar
use-cgroups = false
fallback = true
extra-substituters = \\
  https://cache1.example.org \\
  https://cache2.example.org
access-tokens = github.com=secret_token
extra-trusted-public-keys = cache.example.org-1:ABCDEF=
";

    let backend = RealNixBackend::new()
        .with_nix_bin(&fake_bin)
        .with_base_nix_config(mixed_nix_config);

    let cfg = backend
        .probe_daemon_config(BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(cfg.use_cgroups, Some(true));
    assert_eq!(cfg.cgroups_experimental_enabled, Some(true));
    assert_eq!(cfg.effective_use_cgroups(), Some(true));
    assert!(!cfg.auto_allocate_uids);
    assert_eq!(cfg.build_users_group.as_deref(), Some("nixbld"));
    assert_eq!(cfg.cores, 14);
    assert_eq!(cfg.max_jobs, Some(0));
    assert!(cfg.has_remote_builders);

    // Explicit empty `build-users-group = ""` (single-user store) and missing `"cgroups"` feature.
    let single_user_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix-single-user",
        &[(
            "FAKE_NIX_CONFIG_SHOW_JSON",
            r#"{
                "store":{"value":"local"},
                "use-cgroups":{"value":true},
                "experimental-features":{"value":["nix-command","flakes"]},
                "auto-allocate-uids":{"value":false},
                "build-users-group":{"value":""},
                "cores":{"value":0},
                "max-jobs":{"value":"auto"},
                "builders":{"value":""},
                "extra-builders":{"value":""}
            }"#
            .to_owned(),
        )],
    );
    let single_cfg = RealNixBackend::new()
        .with_nix_bin(&single_user_bin)
        .probe_daemon_config(BuildCancel::new())
        .await
        .unwrap();
    assert_eq!(single_cfg.use_cgroups, Some(true));
    assert_eq!(single_cfg.cgroups_experimental_enabled, Some(false));
    assert_eq!(single_cfg.effective_use_cgroups(), Some(false));
    assert_eq!(single_cfg.build_users_group.as_deref(), Some(""));
    assert_eq!(single_cfg.static_build_users, None);

    // Run a worker build with mixed `NIX_CONFIG` and `-L` passthrough to verify surgical
    // multiline stripping and unconditional trailing `-L`.
    let (tx, mut rx) = mpsc::channel(32);
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: DrvPath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-rocm-build-1.0.drv",
                ),
                outputs: vec!["out".into()],
                cores: 4,
                mode: ScheduleMode::Parallel,
                attempt: 1,
                is_solo: false,
                out_link: None,
                extra_args: NixPassthroughArgs {
                    eval_args: Vec::new(),
                    build_args: vec!["-L".to_owned()],
                },
            },
            tx,
            BuildCancel::new(),
        )
        .await
        .unwrap();
    drain.await.unwrap();
    assert!(outcome.succeeded);
    assert!(outcome.detected_flags.rocm);
    assert!(!outcome.detected_flags.cuda);

    // Managed-only multiline `NIX_CONFIG` must remove `NIX_CONFIG` completely from the child env.
    let managed_only_backend = RealNixBackend::new()
        .with_nix_bin(&fake_bin)
        .with_base_nix_config("max-jobs = 4\ncores = 8\nbuilders = \\\n  ssh://foo x86_64-linux\n");
    let _ = managed_only_backend
        .dry_run_plan(
            &DrvPath::from("/nix/store/00000000000000000000000000000000-toplevel.drv"),
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap();

    let invocations = parse_logged_arg_invocations(&arg_lines_log);
    assert_eq!(
        invocations[0],
        vec![
            "--extra-experimental-features",
            "nix-command",
            "config",
            "show",
            "--json",
        ]
    );
    assert!(
        invocations[1]
            .windows(4)
            .any(|w| w == ["--log-format", "internal-json", "-v", "-L"])
    );

    let logged = std::fs::read_to_string(&env_log).unwrap();
    let sections: Vec<&str> = logged.split("subcmd=").skip(1).collect();
    assert_eq!(sections.len(), 3);

    // 1. `probe_daemon_config`: NIX_USER_CONF_FILES="" (explicitly set & empty) and NIX_CONFIG unset.
    assert!(sections[0].starts_with("config\n"));
    assert!(sections[0].contains("NIX_USER_CONF_FILES_SET=1\nNIX_USER_CONF_FILES=\n"));
    assert!(sections[0].contains("NIX_CONFIG_SET=0\n"));

    // 2. `run_build` with mixed multiline NIX_CONFIG: only user keys (including multiline
    //    `extra-substituters` and `fallback`) survive, while multiline `builders` is dropped atomically.
    assert!(sections[1].starts_with("build\n"));
    assert!(sections[1].contains("NIX_CONFIG_SET=1\n"));
    assert!(sections[1].contains("experimental-features = nix-command flakes"));
    assert!(sections[1].contains("fallback = true"));
    assert!(sections[1].contains(
        "extra-substituters = \\\n  https://cache1.example.org \\\n  https://cache2.example.org"
    ));
    assert!(sections[1].contains("access-tokens = github.com=secret_token"));
    assert!(sections[1].contains("extra-trusted-public-keys = cache.example.org-1:ABCDEF="));
    assert!(!sections[1].contains("stale-builder1"));
    assert!(!sections[1].contains("stale-builder2"));
    for stripped_key in [
        "max-jobs",
        "cores",
        "builders",
        "extra-builders",
        "keep-going",
        "max-silent-time",
        "timeout",
        "log-format",
        "use-cgroups",
    ] {
        assert!(
            !sections[1].contains(&format!("{stripped_key} =")),
            "managed key `{stripped_key}` leaked into child NIX_CONFIG:\n{}",
            sections[1]
        );
    }

    // 3. `dry_run_plan` with managed-only multiline NIX_CONFIG: NIX_CONFIG removed entirely.
    assert!(sections[2].starts_with("build\n"));
    assert!(sections[2].contains("NIX_CONFIG_SET=0\n"));
}

/// Self-exec helper exercising real process-inherited `NIX_CONFIG` and `NIX_USER_CONF_FILES`
/// without mutating global environment variables inside the main parallel test process.
#[test]
fn real_env_sanitization_child_helper() {
    let Ok(fake_bin) = std::env::var("PACER_ENV_HELPER_FAKE_BIN") else {
        return;
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let backend = RealNixBackend::new().with_nix_bin(&fake_bin);
        let cfg = backend
            .probe_daemon_config(BuildCancel::new())
            .await
            .unwrap();
        assert_eq!(cfg.use_cgroups, Some(true));
        assert_eq!(cfg.cgroups_experimental_enabled, Some(true));
        assert!(!cfg.has_remote_builders);

        let _ = backend
            .dry_run_plan(
                &DrvPath::from("/nix/store/00000000000000000000000000000000-toplevel.drv"),
                &NixPassthroughArgs::default(),
                BuildCancel::new(),
            )
            .await
            .unwrap();
    });
}

#[test]
fn real_process_env_sanitization_strips_inherited_nix_config_and_overrides_user_conf_files() {
    let tmp = TempDir::new().unwrap();
    let env_log = tmp.path().join("real_env.log");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[("FAKE_NIX_ENV_LOG", env_log.to_string_lossy().into_owned())],
    );

    let exe = std::env::current_exe().unwrap();
    let status = StdCommand::new(&exe)
        .args([
            "--exact",
            "real_env_sanitization_child_helper",
            "--nocapture",
        ])
        .env("PACER_ENV_HELPER_FAKE_BIN", &fake_bin)
        .env("NIX_USER_CONF_FILES", "/tmp/custom-user-nix.conf")
        .env(
            "NIX_CONFIG",
            "cores = 2\nmax-jobs = 9\nbuilders = ssh://bad\naccess-tokens = github.com=keepme\n",
        )
        .status()
        .unwrap();
    assert!(status.success());

    let logged = std::fs::read_to_string(&env_log).unwrap();
    let sections: Vec<&str> = logged.split("subcmd=").skip(1).collect();
    assert_eq!(sections.len(), 2);

    // `probe_daemon_config` overrides inherited NIX_USER_CONF_FILES to "" and removes NIX_CONFIG.
    assert!(sections[0].contains("NIX_USER_CONF_FILES_SET=1\nNIX_USER_CONF_FILES=\n"));
    assert!(sections[0].contains("NIX_CONFIG_SET=0\n"));

    // `dry_run_plan` strips managed keys from inherited NIX_CONFIG while preserving user keys.
    assert!(sections[1].contains("NIX_CONFIG_SET=1\n"));
    assert!(sections[1].contains("access-tokens = github.com=keepme"));
    assert!(!sections[1].contains("cores ="));
    assert!(!sections[1].contains("max-jobs ="));
    assert!(!sections[1].contains("builders ="));
}

#[test]
fn passthrough_args_integration_rejects_managed_and_routes_cleanly() {
    let parsed = parse_nix_passthrough_args(&[
        "--impure".into(),
        "--tarball-ttl=60".into(),
        "--refresh".into(),
        "--offline".into(),
        "--option".into(),
        "substituters".into(),
        "https://cache.nixos.org".into(),
        "--check".into(),
        "--repair".into(),
    ])
    .unwrap();

    assert_eq!(
        parsed.eval_args,
        vec![
            "--impure",
            "--tarball-ttl=60",
            "--refresh",
            "--offline",
            "--option",
            "substituters",
            "https://cache.nixos.org",
        ]
    );
    assert_eq!(
        parsed.build_args,
        vec![
            "--refresh",
            "--offline",
            "--option",
            "substituters",
            "https://cache.nixos.org",
            "--check",
            "--repair",
        ]
    );

    for bad in [
        vec!["--max-jobs=4".into()],
        vec!["--use-cgroups".into()],
        vec!["--no-use-cgroups".into()],
        vec!["--timeout".into(), "60".into()],
        vec!["--max-silent-time=60".into()],
        vec!["--build-keep-going".into()],
        vec!["--quiet".into()],
        vec!["-Q".into()],
        vec!["--no-build-output".into()],
        vec!["--no-print-build-logs".into()],
    ] {
        assert!(
            matches!(
                parse_nix_passthrough_args(&bad),
                Err(NixError::ManagedFlagRejected { .. })
            ),
            "expected ManagedFlagRejected for {bad:?}"
        );
    }
    assert!(matches!(
        parse_nix_passthrough_args(&["--option".into(), "extra-builders".into(), "ssh://x".into()]),
        Err(NixError::ManagedOptionRejected { .. })
    ));
    let fallback_opt = parse_nix_passthrough_args(&[
        "--option".into(),
        "fallback".into(),
        "true".into(),
        "--build-fallback".into(),
    ])
    .unwrap();
    assert_eq!(
        fallback_opt.build_args,
        vec!["--option", "fallback", "true", "--build-fallback"]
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
async fn graceful_sigterm_escalates_to_sigkill_and_kills_grandchild() {
    let tmp = TempDir::new().unwrap();
    let gc_pid_file = tmp.path().join("grandchild.pid");
    let fake_bin = write_fake_nix_wrapper(
        tmp.path(),
        "fake-nix",
        &[(
            "FAKE_NIX_GRANDCHILD_PID",
            gc_pid_file.to_string_lossy().into_owned(),
        )],
    );

    let backend = RealNixBackend::new()
        .with_nix_bin(&fake_bin)
        .with_grace_period(Duration::from_millis(200));

    let cancel = BuildCancel::new();
    let trigger = cancel.clone();
    let (tx, mut rx) = mpsc::channel(64);

    let watcher = tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            if let WorkerEvent::PhaseChanged { phase, .. } = ev
                && phase == "buildPhase"
            {
                trigger.graceful.cancel();
            }
        }
    });

    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: DrvPath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-hang-ignore-term.drv",
                ),
                outputs: vec!["out".into()],
                cores: 2,
                mode: ScheduleMode::Parallel,
                attempt: 1,
                is_solo: false,
                out_link: None,
                extra_args: NixPassthroughArgs::default(),
            },
            tx,
            cancel,
        )
        .await
        .unwrap();

    watcher.await.unwrap();

    assert!(outcome.cancelled);
    assert!(!outcome.succeeded);
    assert_eq!(outcome.exit_code, 128 + libc::SIGKILL);

    let gc_pid: i32 = std::fs::read_to_string(&gc_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    let mut dead = false;
    for _ in 0..40 {
        if !process_alive(gc_pid) {
            dead = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        dead,
        "grandchild pid {gc_pid} survived process-group SIGKILL"
    );
}

#[tokio::test]
async fn graceful_sigterm_honors_clean_shutdown_before_sigkill() {
    let tmp = TempDir::new().unwrap();
    let fake_bin = write_fake_nix_wrapper(tmp.path(), "fake-nix", &[]);
    let backend = RealNixBackend::new()
        .with_nix_bin(&fake_bin)
        .with_grace_period(Duration::from_secs(5));

    let cancel = BuildCancel::new();
    let trigger = cancel.clone();
    let (tx, mut rx) = mpsc::channel(64);

    let watcher = tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            if let WorkerEvent::PhaseChanged { phase, .. } = ev
                && phase == "buildPhase"
            {
                trigger.graceful.cancel();
            }
        }
    });

    let outcome = backend
        .run_build(
            BuildRequest {
                drv_path: DrvPath::from(
                    "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-hang-graceful-term.drv",
                ),
                outputs: vec!["out".into()],
                cores: 2,
                mode: ScheduleMode::Parallel,
                attempt: 1,
                is_solo: false,
                out_link: None,
                extra_args: NixPassthroughArgs::default(),
            },
            tx,
            cancel,
        )
        .await
        .unwrap();

    watcher.await.unwrap();

    assert!(outcome.cancelled);
    assert_eq!(outcome.exit_code, 143);
    assert!(outcome.log_tail.iter().any(|l| l == "CLEAN_TERM_SHUTDOWN"));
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

/// Self-exec helper invoked by `run_lock_enforces_cross_process_contention` to exercise real
/// cross-process `flock` contention without depending on external utilities like `flock(1)`.
#[test]
fn run_lock_child_helper() {
    let Ok(state_dir) = std::env::var("PACER_LOCK_HELPER_DIR") else {
        return;
    };
    let mode = std::env::var("PACER_LOCK_HELPER_MODE").unwrap_or_default();
    let state_dir = PathBuf::from(state_dir);

    match mode.as_str() {
        "hold" => {
            let lock = RunLock::acquire(&state_dir, ".#child-holder").unwrap();
            println!("LOCKED:{}", lock.info().pid);
            let _ = std::io::stdout().flush();
            let mut buf = [0u8; 16];
            let _ = std::io::stdin().read(&mut buf);
            lock.release().unwrap();
        }
        "contend" => {
            let err = RunLock::acquire(&state_dir, ".#child-contender").unwrap_err();
            assert!(matches!(err, LockError::AlreadyLocked { .. }));
        }
        other => panic!("unexpected PACER_LOCK_HELPER_MODE: {other:?}"),
    }
}

#[test]
fn run_lock_enforces_cross_process_contention_and_cloexec() {
    let tmp = TempDir::new().unwrap();
    let exe = std::env::current_exe().unwrap();

    // 1. Child process holds RunLock; parent inspects Active(child_pid) and fails AlreadyLocked.
    let mut holder_child = StdCommand::new(&exe)
        .args(["--exact", "run_lock_child_helper", "--nocapture"])
        .env("PACER_LOCK_HELPER_DIR", tmp.path())
        .env("PACER_LOCK_HELPER_MODE", "hold")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    let mut child_stdout = BufReader::new(holder_child.stdout.take().unwrap());
    let mut ready_line = String::new();
    loop {
        ready_line.clear();
        let n = child_stdout.read_line(&mut ready_line).unwrap();
        assert!(n > 0, "holder child exited before signalling LOCKED");
        if ready_line.starts_with("LOCKED:") {
            break;
        }
    }
    let child_pid: u32 = ready_line
        .trim()
        .strip_prefix("LOCKED:")
        .unwrap()
        .parse()
        .unwrap();

    match RunLock::inspect(tmp.path()).unwrap() {
        LockProbe::Active(Some(info)) => {
            assert_eq!(info.pid, child_pid);
            assert_eq!(info.flake_ref, ".#child-holder");
        }
        other => panic!("expected Active(child_pid), got {other:?}"),
    }

    let err = RunLock::acquire(tmp.path(), ".#parent-contender").unwrap_err();
    assert!(matches!(err, LockError::AlreadyLocked { .. }));
    assert!(err.to_string().contains(&child_pid.to_string()));

    // Closing child stdin triggers clean release in the child process.
    drop(holder_child.stdin.take());
    assert!(holder_child.wait().unwrap().success());
    assert_eq!(RunLock::inspect(tmp.path()).unwrap(), LockProbe::Idle);

    // 2. Parent holds RunLock and spawns a child process that must fail contention, PLUS a
    //    long-lived exec'd child to verify O_CLOEXEC prevents lock FD leakage across exec.
    let parent_lock = RunLock::acquire(tmp.path(), ".#parent-holder").unwrap();

    let contender_status = StdCommand::new(&exe)
        .args(["--exact", "run_lock_child_helper", "--nocapture"])
        .env("PACER_LOCK_HELPER_DIR", tmp.path())
        .env("PACER_LOCK_HELPER_MODE", "contend")
        .status()
        .unwrap();
    assert!(contender_status.success());

    let mut sleeper = ChildKillGuard::new(
        StdCommand::new("/bin/sh")
            .args(["-c", "printf 'EXEC_OK\\n'; exec sleep 30"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut sleeper_out = BufReader::new(sleeper.child_mut().stdout.take().unwrap());
    let mut exec_line = String::new();
    sleeper_out.read_line(&mut exec_line).unwrap();
    assert_eq!(exec_line.trim(), "EXEC_OK");

    // Releasing parent's lock while `sleeper` is still alive must immediately free the lock.
    parent_lock.release().unwrap();
    assert_eq!(RunLock::inspect(tmp.path()).unwrap(), LockProbe::Idle);
    let reacquired = RunLock::acquire(tmp.path(), ".#after-cloexec").unwrap();
    assert_eq!(reacquired.info().flake_ref, ".#after-cloexec");
    reacquired.release().unwrap();

    drop(sleeper);
}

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
            pacer::store::CURRENT_SCHEMA_VERSION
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
                concurrent_jobs_start: 1,
                concurrent_jobs_max: 1,
                wall_sec: outcome.wall_sec,
                phase_durations_json: serde_json::to_string(&outcome.phase_durations).unwrap(),
                detected_flags_json: serde_json::to_string(&outcome.detected_flags).unwrap(),
                cpu_user_sec: None,
                cpu_sys_sec: None,
                build_phase_cpu_sec: None,
                peak_anon_commit_bytes: None,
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
                mem_avail_at_start: None,
                host_mem_total_bytes: Some(128 * pacer::types::GIB),
                host_threads: Some(32),
                finished_at: 1_700_000_010,
                started_ms: Some(1_700_000_000_000),
                finished_ms: Some(1_700_000_010_000),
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
    let legacy_pacer = legacy_xdg.join("pacer");
    std::fs::create_dir_all(&legacy_pacer).unwrap();

    // Seed dead-PID stale symlinks in BOTH `<state_dir>/gcroots` and legacy `$XDG_RUNTIME_DIR/pacer`.
    let mut dead_child = StdCommand::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = dead_child.id();
    assert!(dead_child.wait().unwrap().success());
    let stale_state_link = gcroot_dir.join(format!("gcroot-{dead_pid}-0"));
    let stale_legacy_link = legacy_pacer.join(format!("gcroot-{dead_pid}-1"));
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
    let pacer_bin = env!("CARGO_BIN_EXE_pacer");

    let out = StdCommand::new(pacer_bin)
        .args(["build", ".#workstation", "--ui", "plain", "--state-db"])
        .arg(&db_path)
        .env("PATH", test_path)
        .env("XDG_RUNTIME_DIR", &legacy_xdg)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "pacer build failed: stdout={}\nstderr={}",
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

    // After `pacer build` exits, `<state_dir>/gcroots` and legacy `$XDG_RUNTIME_DIR/pacer` are clean.
    assert_eq!(
        std::fs::read_dir(&gcroot_dir).unwrap().count(),
        0,
        "all active-run GC roots must be cleaned up when pacer exits"
    );
    assert_eq!(
        std::fs::read_dir(&legacy_pacer).unwrap().count(),
        0,
        "pacer must not leave or create GC roots in legacy $XDG_RUNTIME_DIR/pacer"
    );
}

#[tokio::test]
async fn engine_failure_logs_telemetry_phase_timeline_and_cli_trace_profile_roundtrip() {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use pacer::config::PolicyConfig;
    use pacer::probe::default_probe;
    use pacer::scheduler::{SchedulerConfig, SchedulerEngine};
    use pacer::types::{Accelerator, DaemonConfig, DrvMeta, DryRunPlan, HostCapabilities};
    use pacer::ui::PlainUi;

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
        mem_total_bytes: 32 * pacer::types::GIB,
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
    assert!(ok_sample.started_ms.is_some());
    assert!(ok_sample.finished_ms.is_some());
    assert!(ok_sample.log_path.is_none());
    let timeline_json = ok_sample
        .phase_timeline_json
        .as_deref()
        .expect("expected phase_timeline_json");
    let spans: Vec<pacer::types::PhaseSpan> = serde_json::from_str(timeline_json).unwrap();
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

    // Exercise the compiled `pacer` binary CLI end-to-end.
    let pacer_bin = env!("CARGO_BIN_EXE_pacer");

    // 1. `--version`
    let ver_out = StdCommand::new(pacer_bin)
        .arg("--version")
        .output()
        .unwrap();
    assert!(ver_out.status.success());
    let ver_stdout = String::from_utf8(ver_out.stdout).unwrap();
    assert!(ver_stdout.starts_with("pacer "));

    // 2. `status --json` includes `"version"`
    let status_out = StdCommand::new(pacer_bin)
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
    let trace_out = StdCommand::new(pacer_bin)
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
    assert_eq!(trace_json["metadata"]["legacy_v1_fallback"], false);
    assert!(
        trace_json["traceEvents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["ph"] == "X" && e["cat"] == "phase" && e["name"] == "buildPhase")
    );

    // 4. `profile export` -> scrubbed JSON -> `profile import --dry-run` -> `profile import`
    let bundle_path = tmp.path().join("fleet-bundle.json");
    let export_out = StdCommand::new(pacer_bin)
        .args(["profile", "export", "--state-db"])
        .arg(&db_path)
        .arg("-o")
        .arg(&bundle_path)
        .output()
        .unwrap();
    assert!(export_out.status.success());
    let bundle_raw = std::fs::read_to_string(&bundle_path).unwrap();
    assert!(bundle_raw.contains("pacer-profile-bundle/v2"));
    assert!(
        !bundle_raw.contains(log_path.to_str().unwrap()),
        "exported profile bundle must scrub local failure log paths"
    );

    let target_db = tmp.path().join("target-state").join("state.db");
    let dry_out = StdCommand::new(pacer_bin)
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

    let import_out = StdCommand::new(pacer_bin)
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
    let pacer_bin = env!("CARGO_BIN_EXE_pacer");

    // 1. Fresh Schema v1 DB: `pacer trace --latest` omits CPU contention tracks/rows where NULL
    //    and emits `"CPU PSI (%)"` and `"Non-Build Busy Cores"` once populated.
    let db_path = tmp.path().join("fresh.db");
    let store = Store::open(&db_path).unwrap();
    assert_eq!(pacer::store::CURRENT_SCHEMA_VERSION, 1);
    assert_eq!(
        store.schema_version().unwrap(),
        pacer::store::CURRENT_SCHEMA_VERSION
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
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            wall_sec: 100.0,
            phase_durations_json: r#"{"buildPhase":90.0,"installPhase":10.0}"#.to_owned(),
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(1100.0),
            cpu_sys_sec: Some(24.0),
            build_phase_cpu_sec: Some(1011.6),
            peak_anon_commit_bytes: Some(4 * pacer::types::GIB),
            peak_total_mem_bytes: Some(4 * pacer::types::GIB),
            cgroup_memory_peak_bytes: Some(4 * pacer::types::GIB),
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
            mem_avail_at_start: None,
            host_mem_total_bytes: Some(128 * pacer::types::GIB),
            host_threads: Some(32),
            finished_at: 1_700_000_100,
            started_ms: Some(1_700_000_000_000),
            finished_ms: Some(1_700_000_100_000),
            phase_timeline_json: None,
            log_path: None,
            peak_active_cores: Some(15.2),
        })
        .unwrap();

    // First telemetry row has NULL CPU contention fields; trace must omit both counter tracks.
    store
        .insert_run_telemetry(&pacer::types::RunTelemetrySample {
            run_id,
            timestamp_ms: 1_700_000_010_000,
            pressure_band: PressureBand::Green,
            active_jobs: 1,
            cores_used: 16,
            core_budget: 30,
            mem_avail_bytes: 100 * pacer::types::GIB,
            effective_ram_bytes: 94 * pacer::types::GIB,
            admit_budget_bytes: 90 * pacer::types::GIB,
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

    let null_trace_out = StdCommand::new(pacer_bin)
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
        .insert_run_telemetry(&pacer::types::RunTelemetrySample {
            run_id,
            timestamp_ms: 1_700_000_020_000,
            pressure_band: PressureBand::Green,
            active_jobs: 1,
            cores_used: 30,
            core_budget: 30,
            mem_avail_bytes: 100 * pacer::types::GIB,
            effective_ram_bytes: 94 * pacer::types::GIB,
            admit_budget_bytes: 90 * pacer::types::GIB,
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

    let trace_out = StdCommand::new(pacer_bin)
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
    //    cleanly in `Store` and in `pacer status` / `pacer trace --latest` with actionable hints.
    let incompat_db = tmp.path().join("incompatible-v4.db");
    drop(Store::open(&incompat_db).unwrap());
    {
        let conn = rusqlite::Connection::open(&incompat_db).unwrap();
        conn.pragma_update(None, "user_version", 4u32).unwrap();
    }

    assert!(matches!(
        Store::open_read_only(&incompat_db),
        Err(pacer::store::StoreError::IncompatibleSchemaVersion {
            found: 4,
            expected: pacer::store::CURRENT_SCHEMA_VERSION,
        })
    ));
    assert!(matches!(
        Store::open(&incompat_db),
        Err(pacer::store::StoreError::IncompatibleSchemaVersion {
            found: 4,
            expected: pacer::store::CURRENT_SCHEMA_VERSION,
        })
    ));

    for (label, args) in [
        ("status", ["status", "--json", "--state-db"]),
        ("trace", ["trace", "--latest", "--state-db"]),
    ] {
        let out = StdCommand::new(pacer_bin)
            .args(args)
            .arg(&incompat_db)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "pacer {label} must fail cleanly on incompatible schema version 4"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr_lower = stderr.to_lowercase();
        assert!(
            stderr_lower.contains("incompatible")
                && stderr.contains('4')
                && stderr.contains('1')
                && (stderr_lower.contains("back up") || stderr_lower.contains("remove")),
            "pacer {label} stderr must report incompatible schema version with backup/remove hint, got: {stderr}"
        );
        assert!(
            !stderr_lower.contains("profile export"),
            "pacer {label} stderr must not suggest `pacer profile export` against an incompatible DB: {stderr}"
        );
    }

    // Confirm neither CLI command silently mutated the incompatible DB's `user_version`.
    let conn = rusqlite::Connection::open(&incompat_db).unwrap();
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);
}
