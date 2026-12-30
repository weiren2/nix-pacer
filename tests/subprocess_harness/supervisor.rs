//! Process supervision: graceful SIGTERM -> SIGKILL escalation and cross-process run locking.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Command as StdCommand, Stdio};
use std::time::Duration;

use nix_pacer::nix::RealNixBackend;
use nix_pacer::supervisor::{LockError, LockProbe, RunLock};
use nix_pacer::types::{
    BuildCancel, BuildRequest, DrvPath, NixBackend, NixPassthroughArgs, ScheduleMode, WorkerEvent,
};
use tempfile::TempDir;
use tokio::sync::mpsc;

use crate::support::{ChildKillGuard, process_alive, write_fake_nix_wrapper};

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

/// Self-exec helper invoked by `run_lock_enforces_cross_process_contention` to exercise real
/// cross-process `flock` contention without depending on external utilities like `flock(1)`.
#[test]
fn run_lock_child_helper() {
    let Ok(state_dir) = std::env::var("NIX_PACER_LOCK_HELPER_DIR") else {
        return;
    };
    let mode = std::env::var("NIX_PACER_LOCK_HELPER_MODE").unwrap_or_default();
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
        other => panic!("unexpected NIX_PACER_LOCK_HELPER_MODE: {other:?}"),
    }
}

#[test]
fn run_lock_enforces_cross_process_contention_and_cloexec() {
    let tmp = TempDir::new().unwrap();
    let exe = std::env::current_exe().unwrap();

    // 1. Child process holds RunLock; parent inspects Active(child_pid) and fails AlreadyLocked.
    let mut holder_child = StdCommand::new(&exe)
        .args([
            "--exact",
            "supervisor::run_lock_child_helper",
            "--nocapture",
        ])
        .env("NIX_PACER_LOCK_HELPER_DIR", tmp.path())
        .env("NIX_PACER_LOCK_HELPER_MODE", "hold")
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
        .args([
            "--exact",
            "supervisor::run_lock_child_helper",
            "--nocapture",
        ])
        .env("NIX_PACER_LOCK_HELPER_DIR", tmp.path())
        .env("NIX_PACER_LOCK_HELPER_MODE", "contend")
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
