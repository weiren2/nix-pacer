//! Nix configuration hygiene: daemon config probing, inherited `NIX_CONFIG` /
//! `NIX_USER_CONF_FILES` sanitization, and passthrough argument routing.

use std::process::Command as StdCommand;

use nix_pacer::nix::{NixError, RealNixBackend, parse_nix_passthrough_args};
use nix_pacer::types::{
    BuildCancel, BuildRequest, DrvPath, NixBackend, NixPassthroughArgs, ScheduleMode,
};
use tempfile::TempDir;
use tokio::sync::mpsc;

use crate::support::{parse_logged_arg_invocations, write_fake_nix_wrapper};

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
    let Ok(fake_bin) = std::env::var("NIX_PACER_ENV_HELPER_FAKE_BIN") else {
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
            "nix_config::real_env_sanitization_child_helper",
            "--nocapture",
        ])
        .env("NIX_PACER_ENV_HELPER_FAKE_BIN", &fake_bin)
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
