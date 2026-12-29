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
    backend
        .prefetch_substitutes(&paths, &NixPassthroughArgs::default(), BuildCancel::new())
        .await
        .unwrap();

    let batch_lines: Vec<String> = std::fs::read_to_string(&prefetch_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(batch_lines.len(), 3);
    assert!(batch_lines[0].starts_with("batch=200 "));
    assert!(batch_lines[1].starts_with("batch=200 "));
    assert!(batch_lines[2].starts_with("batch=50 "));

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
async fn sqlite_wal_migrations_and_build_outcome_persistence() {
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
            &NixPassthroughArgs::default(),
            prefetch_cancel,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cancelled"));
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

    // SQLite store has v2 timestamps, ordered phase timeline, log_path, and run_telemetry.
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
fn cli_trace_auto_upgrades_legacy_v1_db_to_v4_and_preserves_v1_fallback() {
    let tmp = TempDir::new().unwrap();
    let v1_db = tmp.path().join("legacy-v1.db");
    {
        let conn = rusqlite::Connection::open(&v1_db).unwrap();
        conn.execute_batch(include_str!("../migrations/0001_init.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 1u32).unwrap();
        conn.execute(
            "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
             VALUES ('.#legacy', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 1000, 1060, 'succeeded')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO build_samples (
                 run_id, drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, finished_at
             ) VALUES (
                 1, '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-legacy-1.0.drv', 'legacy-pkg', 'legacy-pkg', '1.0',
                 'parallel', 'default', 4,
                 1, 1,
                 25.0, '{\"buildPhase\":20.0}', '{}',
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 1040
             )",
            [],
        )
        .unwrap();
    }

    // Direct read-only open flags SchemaUpgradeRequired before CLI auto-upgrade runs.
    let ro_err = Store::open_read_only(&v1_db).err().unwrap();
    assert!(matches!(
        ro_err,
        pacer::store::StoreError::SchemaUpgradeRequired {
            found: 1,
            required: 4,
        }
    ));

    let pacer_bin = env!("CARGO_BIN_EXE_pacer");
    let trace_out = StdCommand::new(pacer_bin)
        .args(["trace", "--latest", "--state-db"])
        .arg(&v1_db)
        .output()
        .unwrap();
    assert!(
        trace_out.status.success(),
        "v1 trace CLI failed: {}",
        String::from_utf8_lossy(&trace_out.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&trace_out.stdout).unwrap();
    assert_eq!(parsed["metadata"]["legacy_v1_fallback"], true);
    assert_eq!(parsed["metadata"]["build_count"], 1);
    assert_eq!(parsed["metadata"]["telemetry_sample_count"], 0);

    // CLI transparently upgraded schema to v4 and rebuilt `pkg_profiles`.
    let ro = Store::open_read_only(&v1_db).unwrap().unwrap();
    assert_eq!(ro.schema_version().unwrap(), 4);
    let prof = ro
        .get_pkg_profile(&PkgKey::from("legacy-pkg"))
        .unwrap()
        .expect("v4 migration must rebuild legacy-pkg profile");
    assert_eq!(prof.sample_count, 1);
}

#[test]
fn cli_status_and_trace_auto_upgrade_v2_db_in_place_to_v4() {
    let tmp = TempDir::new().unwrap();
    let v2_db = tmp.path().join("legacy-v2.db");
    {
        let conn = rusqlite::Connection::open(&v2_db).unwrap();
        conn.execute_batch(include_str!("../migrations/0001_init.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0002_trace_and_logs.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 2u32).unwrap();
        conn.execute(
            "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
             VALUES ('.#workstation', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 1700000000, 1700000120, 'succeeded')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO build_samples (
                 run_id, drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 cgroup_memory_peak_bytes, peak_swap_bytes, peak_pids,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, host_mem_total_bytes, host_threads,
                 finished_at, started_ms, finished_ms
             ) VALUES (
                 1, '/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-v2-pkg-1.0.drv', 'v2-pkg', 'v2-pkg', '1.0',
                 'parallel', 'default', 8,
                 1, 1,
                 80.0, '{\"buildPhase\":70.0}', '{}',
                 540.0, 20.0, 520.0,
                 4294967296, 4294967296,
                 4831838208, 0, 16,
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 137438953472, 32,
                 1700000100, 1700000020000, 1700000100000
             )",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO pkg_profiles (pkg_key, sample_count, ewma_wall_sec, updated_at)
             VALUES ('v2-pkg', 1, 80.0, 1700000100)",
            [],
        )
        .unwrap();
    }

    let ro_err = Store::open_read_only(&v2_db).err().unwrap();
    assert!(matches!(
        ro_err,
        pacer::store::StoreError::SchemaUpgradeRequired {
            found: 2,
            required: 4,
        }
    ));

    let pacer_bin = env!("CARGO_BIN_EXE_pacer");
    let status_out = StdCommand::new(pacer_bin)
        .args(["status", "--json", "--state-db"])
        .arg(&v2_db)
        .output()
        .unwrap();
    assert!(
        status_out.status.success(),
        "v2 status CLI failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["profiled_packages"], 1);

    let ro = Store::open_read_only(&v2_db).unwrap().unwrap();
    assert_eq!(ro.schema_version().unwrap(), 4);
    let prof = ro
        .get_pkg_profile(&PkgKey::from("v2-pkg"))
        .unwrap()
        .expect("v2->v4 auto-upgrade must rebuild pkg_profiles");
    assert_eq!(prof.sample_count, 1);
    assert!((prof.est_wall_sec_at(8) - 80.0).abs() < 1e-6);
    assert!(prof.serial_sec > 0.0 && prof.parallel_work_sec > 0.0);
}

#[test]
fn cli_status_and_trace_auto_upgrade_v3_db_in_place_to_v4_with_self_healing_and_cpu_tracks() {
    let tmp = TempDir::new().unwrap();
    let v3_db = tmp.path().join("legacy-v3.db");
    {
        let conn = rusqlite::Connection::open(&v3_db).unwrap();
        conn.execute_batch(include_str!("../migrations/0001_init.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0002_trace_and_logs.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../migrations/0003_smart_core_allocation.sql"))
            .unwrap();
        conn.pragma_update(None, "user_version", 3u32).unwrap();
        conn.execute(
            "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
             VALUES ('.#workstation', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 1700000000, 1700000120, 'succeeded')",
            [],
        )
        .unwrap();
        // Legacy bimodal sample at 32c with `peak_active_cores = NULL` (avg = 11.24c) that v3
        // falsely capped to `max_useful_cores = 15`.
        conn.execute(
            "INSERT INTO build_samples (
                 run_id, drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 cgroup_memory_peak_bytes, peak_swap_bytes, peak_pids,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, retry_count, flaky_pass,
                 pressure_band_at_start, host_mem_total_bytes, host_threads,
                 finished_at, started_ms, finished_ms, peak_active_cores
             ) VALUES (
                 1, '/nix/store/cccccccccccccccccccccccccccccccc-bimodal-pkg-1.0.drv', 'bimodal-pkg', 'bimodal-pkg', '1.0',
                 'parallel', 'default', 32,
                 1, 1,
                 100.0, '{\"buildPhase\":90.0,\"installPhase\":10.0}', '{}',
                 1100.0, 24.0, 1011.6,
                 4294967296, 4294967296,
                 4831838208, 0, 32,
                 'cgroup_v2', 'full',
                 0, 'none', 0,
                 0, 1, 0, 0,
                 'green', 137438953472, 32,
                 1700000100, 1700000000000, 1700000100000, NULL
             )",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO pkg_profiles (
                 pkg_key, sample_count, serial_sec, parallel_work_sec,
                 peak_active_cores, max_useful_cores, updated_at
             ) VALUES ('bimodal-pkg', 1, 66.9, 1059.5, 11.24, 15, 1700000100)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO run_telemetry (
                 run_id, t_ms, pressure_band, active_jobs,
                 cores_used, core_budget, mem_avail_bytes, effective_ram_bytes,
                 admit_budget_bytes, disk_swap_used, zram_used,
                 psi_mem_some10, psi_mem_full10, psi_io_full10, cpu_busy_ratio
             ) VALUES (
                 1, 1700000010000, 'green', 1,
                 32, 30, 107374182400, 100000000000,
                 96000000000, 0, 0,
                 0.0, 0.0, 0.0, 0.45
             )",
            [],
        )
        .unwrap();
    }

    let ro_err = Store::open_read_only(&v3_db).err().unwrap();
    assert!(matches!(
        ro_err,
        pacer::store::StoreError::SchemaUpgradeRequired {
            found: 3,
            required: 4,
        }
    ));

    let pacer_bin = env!("CARGO_BIN_EXE_pacer");
    let status_out = StdCommand::new(pacer_bin)
        .args(["status", "--json", "--state-db"])
        .arg(&v3_db)
        .output()
        .unwrap();
    assert!(
        status_out.status.success(),
        "v3 status CLI failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["profiled_packages"], 1);

    // Schema is upgraded to v4 and false `max_useful_cores = 15` is cleared to `None`.
    let store = Store::open(&v3_db).unwrap();
    assert_eq!(store.schema_version().unwrap(), 4);
    let prof = store
        .get_pkg_profile(&PkgKey::from("bimodal-pkg"))
        .unwrap()
        .expect("v3->v4 auto-upgrade must rebuild pkg_profiles");
    assert_eq!(prof.max_useful_cores, None);

    // Persist a v4 telemetry row carrying CPU PSI and non-build busy cores and verify `pacer trace`.
    store
        .insert_run_telemetry(&pacer::types::RunTelemetrySample {
            run_id: 1,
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
        .arg(&v3_db)
        .output()
        .unwrap();
    assert!(
        trace_out.status.success(),
        "v4 trace CLI failed: {}",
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
        "only the populated v4 telemetry sample should emit CPU PSI (%)"
    );
    assert_eq!(cpu_psi_events[0]["args"]["psi_cpu_some10"], 14.2);
    assert_eq!(cpu_psi_events[0]["args"]["user_psi_cpu_some10"], 3.8);
    assert_eq!(cpu_psi_events[0]["args"]["system_psi_cpu_some10"], 1.6);

    let non_build_events: Vec<&serde_json::Value> = events
        .iter()
        .filter(|e| e["ph"] == "C" && e["name"] == "Non-Build Busy Cores")
        .collect();
    assert_eq!(non_build_events.len(), 1);
    assert_eq!(non_build_events[0]["args"]["non_build_busy_cores"], 2.25);
}
