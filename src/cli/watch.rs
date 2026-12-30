use std::collections::BTreeSet;
use std::io::{ErrorKind, IsTerminal, Write};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;

use crate::cli::resolve_db_and_state_dir;
use crate::store::{Store, live_state_path};
use crate::supervisor::lock::{LockInfo, LockProbe, RunLock};
use crate::types::{RunOutcome, UiEvent, UiSink, UiSnapshot};
use crate::ui::{UiMode, create_ui};

use super::args::WatchArgs;

const ANSI_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LiveStateFile {
    pub pid: u32,
    pub run_id: Option<i64>,
    pub flake_ref: String,
    pub started_unix: i64,
    pub snapshot: UiSnapshot,
}

enum LiveReadOutcome {
    Ready(Box<LiveStateFile>),
    Missing,
    Invalid,
}

pub(crate) async fn cmd_watch(args: WatchArgs) -> Result<ExitCode> {
    let resolved_mode = args.ui_mode().resolve(std::io::stderr().is_terminal());
    let is_ansi = resolved_mode == UiMode::Ansi;
    let is_json = resolved_mode == UiMode::Json;
    let mut sink = create_ui(resolved_mode);

    let cancel = CancellationToken::new();
    let cancel_on_sig = cancel.clone();
    let sig_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            cancel_on_sig.cancel();
        }
    });

    let mut stdout = std::io::stdout();
    let res = run_watch_loop(&args, sink.as_mut(), is_ansi, is_json, &mut stdout, cancel).await;

    sig_task.abort();
    res
}

async fn run_watch_loop(
    args: &WatchArgs,
    sink: &mut dyn UiSink,
    is_ansi: bool,
    is_json: bool,
    status_out: &mut (dyn Write + Send),
    cancel: CancellationToken,
) -> Result<ExitCode> {
    let (db_path, state_dir) = resolve_db_and_state_dir(args.state_db.as_deref());
    let live_path = live_state_path(&state_dir);
    let interval = Duration::from_millis(args.interval_ms.max(1));

    let initial_lock = match RunLock::inspect(&state_dir)? {
        LockProbe::Active(info) => info,
        LockProbe::Idle => {
            if !args.wait {
                write_idle_status(&state_dir, is_json, status_out)?;
                return Ok(ExitCode::SUCCESS);
            }
            if !is_json {
                writeln!(
                    status_out,
                    "nix-pacer watch: waiting for an active run in {}...",
                    state_dir.display()
                )?;
                status_out.flush()?;
            }
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        sink.finish();
                        return Ok(ExitCode::from(130));
                    }
                    _ = tokio::time::sleep(interval) => {}
                }
                if let LockProbe::Active(info) = RunLock::inspect(&state_dir)? {
                    break info;
                }
            }
        }
    };

    let mut lock_info = initial_lock;
    let mut observed_run_id: Option<i64> = None;
    let mut had_live_snapshot = false;
    let mut last_snapshot: Option<UiSnapshot> = None;
    let mut last_render: Option<TokioInstant> = None;
    let mut announced_initializing = false;

    loop {
        let probe = RunLock::inspect(&state_dir)?;
        let is_active = match probe {
            LockProbe::Active(info) => {
                if info.is_some() {
                    lock_info = info;
                }
                true
            }
            LockProbe::Idle => false,
        };

        match read_live_state(&live_path) {
            LiveReadOutcome::Ready(live) if live_matches_lock(&live, lock_info.as_ref()) => {
                let live = *live;
                had_live_snapshot = true;
                if let Some(id) = live.run_id {
                    observed_run_id = Some(id);
                }
                let changed = last_snapshot.as_ref() != Some(&live.snapshot);
                let ansi_refresh =
                    is_ansi && last_render.is_none_or(|t| t.elapsed() >= ANSI_REFRESH_INTERVAL);
                if changed || ansi_refresh {
                    sink.on_snapshot(&live.snapshot);
                    last_snapshot = Some(live.snapshot);
                    last_render = Some(TokioInstant::now());
                }
                if !is_active {
                    break;
                }
            }
            LiveReadOutcome::Ready(_) | LiveReadOutcome::Missing | LiveReadOutcome::Invalid => {
                if !is_active {
                    break;
                }
                if had_live_snapshot && run_finished_in_db(&db_path, observed_run_id)? {
                    break;
                }
                if !had_live_snapshot && !announced_initializing {
                    announced_initializing = true;
                    let detail = match &lock_info {
                        Some(info) => format!(
                            "active run initializing (pid {}, flake_ref {:?}); waiting for live snapshot...",
                            info.pid, info.flake_ref
                        ),
                        None => "active run initializing; waiting for live snapshot...".to_owned(),
                    };
                    sink.on_event(&UiEvent::Warning { message: detail });
                }
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => {
                sink.finish();
                return Ok(ExitCode::from(130));
            }
            _ = tokio::time::sleep(interval) => {}
        }
    }

    emit_run_finished_from_store(
        &db_path,
        observed_run_id,
        lock_info.as_ref(),
        last_snapshot.as_ref(),
        sink,
    )?;
    sink.finish();
    Ok(ExitCode::SUCCESS)
}

fn write_idle_status(state_dir: &Path, is_json: bool, out: &mut dyn Write) -> Result<()> {
    if is_json {
        let line = serde_json::json!({
            "kind": "idle",
            "active": false,
            "state_dir": state_dir.display().to_string(),
        });
        writeln!(out, "{line}")?;
    } else {
        writeln!(
            out,
            "nix-pacer watch: idle (no active run in {})",
            state_dir.display()
        )?;
    }
    out.flush()?;
    Ok(())
}

fn live_matches_lock(live: &LiveStateFile, lock_info: Option<&LockInfo>) -> bool {
    let Some(info) = lock_info else {
        return false;
    };
    live.pid == info.pid && live.flake_ref == info.flake_ref
}

fn read_live_state(path: &Path) -> LiveReadOutcome {
    let raw = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) if err.kind() == ErrorKind::NotFound => return LiveReadOutcome::Missing,
        Err(_) => return LiveReadOutcome::Invalid,
    };
    match serde_json::from_str::<LiveStateFile>(&raw) {
        Ok(parsed) => LiveReadOutcome::Ready(Box::new(parsed)),
        Err(_) => LiveReadOutcome::Invalid,
    }
}

fn run_finished_in_db(db_path: &Path, run_id: Option<i64>) -> Result<bool> {
    let Some(id) = run_id else {
        return Ok(false);
    };
    let Some(store) = Store::open_read_only(db_path)? else {
        return Ok(false);
    };
    let Some(run) = store.get_run(id)? else {
        return Ok(false);
    };
    Ok(run.outcome != RunOutcome::Running || run.finished_at.is_some())
}

fn emit_run_finished_from_store(
    db_path: &Path,
    observed_run_id: Option<i64>,
    lock_info: Option<&LockInfo>,
    last_snapshot: Option<&UiSnapshot>,
    sink: &mut dyn UiSink,
) -> Result<()> {
    let Some(store) = Store::open_read_only(db_path)? else {
        return Ok(());
    };
    let run = match observed_run_id {
        Some(id) => store.get_run(id)?,
        None => match (lock_info, store.get_latest_run()?) {
            (Some(info), Some(latest))
                if latest.flake_ref == info.flake_ref && latest.started_at >= info.started_at =>
            {
                Some(latest)
            }
            _ => None,
        },
    };
    let Some(run) = run else {
        return Ok(());
    };

    let outcome = if run.outcome == RunOutcome::Running {
        RunOutcome::Crashed
    } else {
        run.outcome
    };

    let samples = store.list_samples_for_run(run.run_id)?;
    let mut succeeded_drvs = BTreeSet::new();
    let mut failed_drvs = BTreeSet::new();
    for sample in &samples {
        if sample.succeeded {
            succeeded_drvs.insert(sample.drv_path.clone());
        } else if !sample.preempted {
            failed_drvs.insert(sample.drv_path.clone());
        }
    }
    failed_drvs.retain(|drv| !succeeded_drvs.contains(drv));

    let realized = if outcome == RunOutcome::Succeeded {
        last_snapshot.map_or(succeeded_drvs.len(), |s| {
            s.total_nodes.max(succeeded_drvs.len())
        })
    } else {
        last_snapshot.map_or(succeeded_drvs.len(), |s| {
            s.realized.max(succeeded_drvs.len())
        })
    };
    let failed = if outcome == RunOutcome::Succeeded {
        0
    } else {
        last_snapshot.map_or(failed_drvs.len(), |s| s.failed.max(failed_drvs.len()))
    };
    let pruned = if outcome == RunOutcome::Succeeded {
        0
    } else {
        last_snapshot.map_or(0, |s| s.pruned)
    };
    let db_wall = run
        .finished_at
        .map(|finished| (finished - run.started_at).max(0) as f64);
    let elapsed_sec = match (last_snapshot.map(|s| s.elapsed_sec), db_wall) {
        (Some(snap), Some(db)) if db > snap + 1.0 => db,
        (Some(snap), _) => snap,
        (None, Some(db)) => db,
        (None, None) => 0.0,
    };

    sink.on_event(&UiEvent::RunFinished {
        outcome,
        realized,
        failed,
        pruned,
        elapsed_sec,
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tempfile::TempDir;

    use super::*;
    use crate::cli::UiModeArg;
    use crate::types::{
        Accelerator, ActivateAction, ActiveBuildSummary, DeferReason, DrvPath, GIB, PkgKey,
        PressureBand, ScheduleMode,
    };
    use crate::ui::PlainUi;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl SharedBuf {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn base_args(db_path: &Path) -> WatchArgs {
        WatchArgs {
            wait: false,
            interval_ms: 20,
            ui: UiModeArg::Plain,
            state_db: Some(db_path.to_path_buf()),
        }
    }

    #[test]
    fn live_state_file_roundtrips_json() {
        let state = LiveStateFile {
            pid: 4242,
            run_id: Some(17),
            flake_ref: ".#workstation".to_owned(),
            started_unix: 1_700_000_000,
            snapshot: UiSnapshot {
                total_nodes: 12,
                realized: 5,
                pressure_band: PressureBand::Yellow,
                defer_reason: Some(DeferReason::WaitingForCores),
                cores_used: 16,
                core_budget: 24,
                base_core_budget: 28,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(5.5),
                user_psi_cpu_some10: Some(12.5),
                active_builds: vec![ActiveBuildSummary {
                    drv_path: DrvPath::from(
                        "/nix/store/0123456789abcdef0123456789abcdef-llvm-19.drv",
                    ),
                    pkg_key: PkgKey::from("llvm"),
                    mode: ScheduleMode::Parallel,
                    accelerator: Accelerator::None,
                    is_mem_heavy: true,
                    cores: 16,
                    phase: Some("buildPhase".into()),
                    elapsed_sec: 90.0,
                    remaining_sec: Some(252.0),
                    live_commit_bytes: 8 * GIB,
                    predicted_peak_bytes: 16 * GIB,
                    attempt: 1,
                }],
                elapsed_sec: 95.0,
                timestamp_unix: 1_700_000_095,
                ..Default::default()
            },
        };

        let raw = serde_json::to_string(&state).unwrap();
        let parsed: LiveStateFile = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, state);
    }

    #[tokio::test]
    async fn watch_idle_returns_immediately_without_wait_and_cancels_when_waiting() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");

        // Plain idle exits cleanly without creating files.
        let mut sink = PlainUi::with_fixed_timestamp(SharedBuf::default(), "00:00:01");
        let mut status_out = Vec::new();
        let code = run_watch_loop(
            &base_args(&db_path),
            &mut sink,
            false,
            false,
            &mut status_out,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
        let status_text = String::from_utf8(status_out).unwrap();
        assert!(status_text.contains("idle"));

        // JSON idle emits valid JSON.
        let mut json_status = Vec::new();
        let code = run_watch_loop(
            &base_args(&db_path),
            &mut sink,
            false,
            true,
            &mut json_status,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
        let parsed: serde_json::Value = serde_json::from_slice(&json_status).unwrap();
        assert_eq!(parsed["kind"], "idle");
        assert_eq!(parsed["active"], false);

        // --wait polls while idle and exits cleanly with 130 when cancelled.
        let mut wait_args = base_args(&db_path);
        wait_args.wait = true;
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel_trigger.cancel();
        });
        let mut wait_status = Vec::new();
        let code = run_watch_loop(
            &wait_args,
            &mut sink,
            false,
            false,
            &mut wait_status,
            cancel,
        )
        .await
        .unwrap();
        assert_eq!(code, ExitCode::from(130));
        assert!(String::from_utf8(wait_status).unwrap().contains("waiting"));
    }

    #[tokio::test]
    async fn watch_streams_live_snapshots_and_emits_run_finished_on_completion() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path();
        let db_path = state_dir.join("state.db");
        let live_path = live_state_path(state_dir);

        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run_id = store
            .create_run(".#workstation", None, ActivateAction::Build, &top, 1000)
            .unwrap();

        let lock = RunLock::acquire(state_dir, ".#workstation").unwrap();
        let live_1 = LiveStateFile {
            pid: std::process::id(),
            run_id: Some(run_id),
            flake_ref: ".#workstation".to_owned(),
            started_unix: 1000,
            snapshot: UiSnapshot {
                total_nodes: 4,
                realized: 1,
                pressure_band: PressureBand::Green,
                mem_avail_bytes: 64 * GIB,
                cores_used: 8,
                core_budget: 24,
                base_core_budget: 28,
                cpu_contention_trim: 4,
                defer_reason: Some(DeferReason::WaitingForCores),
                elapsed_sec: 5.0,
                timestamp_unix: 1005,
                ..Default::default()
            },
        };
        std::fs::write(&live_path, serde_json::to_string(&live_1).unwrap()).unwrap();

        let buf = SharedBuf::default();
        let mut sink = PlainUi::with_fixed_timestamp(buf.clone(), "12:00:00");
        let args = base_args(&db_path);
        let live_path_bg = live_path.clone();
        let db_path_bg = db_path.clone();

        let updater = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(45)).await;
            let mut live_2 = live_1.clone();
            live_2.snapshot.realized = 2;
            live_2.snapshot.cpu_contention_trim = 0;
            live_2.snapshot.core_budget = 28;
            live_2.snapshot.defer_reason = None;
            live_2.snapshot.elapsed_sec = 8.0;
            std::fs::write(&live_path_bg, serde_json::to_string(&live_2).unwrap()).unwrap();

            tokio::time::sleep(Duration::from_millis(45)).await;
            let store = Store::open(&db_path_bg).unwrap();
            store
                .finish_run(run_id, RunOutcome::Succeeded, 1010)
                .unwrap();
            let _ = std::fs::remove_file(&live_path_bg);
            lock.release().unwrap();
        });

        let mut status_out = Vec::new();
        let code = run_watch_loop(
            &args,
            &mut sink,
            false,
            false,
            &mut status_out,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        updater.await.unwrap();
        assert_eq!(code, ExitCode::SUCCESS);

        let rendered = buf.contents();
        assert!(rendered.contains("contention=24/28 (-4 cpu)"));
        assert!(rendered.contains("defer=waiting for cores"));
        assert!(rendered.contains("Done 2/4"));
        assert!(rendered.contains("DONE outcome=succeeded realized=4 failed=0 pruned=0"));
    }

    #[tokio::test]
    async fn watch_wait_attaches_to_delayed_run_and_emits_partial_failed_json() {
        use crate::ui::JsonUi;

        let dir = TempDir::new().unwrap();
        let state_dir = dir.path().to_path_buf();
        let db_path = state_dir.join("state.db");
        let live_path = live_state_path(&state_dir);

        let mut args = base_args(&db_path);
        args.wait = true;
        args.ui = UiModeArg::Json;

        let buf = SharedBuf::default();
        let mut sink = JsonUi::with_writer(buf.clone());

        let db_bg = db_path.clone();
        let state_bg = state_dir.clone();
        let live_bg = live_path.clone();
        let driver = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(45)).await;
            let store = Store::open(&db_bg).unwrap();
            let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
            let run_id = store
                .create_run(".#host", None, ActivateAction::Build, &top, 2000)
                .unwrap();
            let lock = RunLock::acquire(&state_bg, ".#host").unwrap();
            let live = LiveStateFile {
                pid: std::process::id(),
                run_id: Some(run_id),
                flake_ref: ".#host".to_owned(),
                started_unix: 2000,
                snapshot: UiSnapshot {
                    total_nodes: 5,
                    realized: 2,
                    failed: 1,
                    pruned: 2,
                    pressure_band: PressureBand::Red,
                    defer_reason: Some(DeferReason::PressureRed),
                    cores_used: 4,
                    core_budget: 8,
                    base_core_budget: 16,
                    cpu_contention_trim: 8,
                    elapsed_sec: 15.5,
                    timestamp_unix: 2015,
                    ..Default::default()
                },
            };
            std::fs::write(&live_bg, serde_json::to_string(&live).unwrap()).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            store
                .finish_run(run_id, RunOutcome::PartialFailed, 2016)
                .unwrap();
            let _ = std::fs::remove_file(&live_bg);
            lock.release().unwrap();
        });

        let mut status_out = Vec::new();
        let code = run_watch_loop(
            &args,
            &mut sink,
            false,
            true,
            &mut status_out,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        driver.await.unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
        assert!(status_out.is_empty());

        let text = buf.contents();
        let records: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(records.iter().any(|r| {
            r["kind"] == "snapshot"
                && r["snapshot"]["defer_reason"] == "pressure_red"
                && r["snapshot"]["cpu_contention_trim"] == 8
        }));
        let finished = records
            .iter()
            .find(|r| r["kind"] == "event" && r["event"]["RunFinished"].is_object())
            .expect("expected RunFinished event");
        assert_eq!(
            finished["event"]["RunFinished"]["outcome"],
            "partial_failed"
        );
        assert_eq!(finished["event"]["RunFinished"]["realized"], 2);
        assert_eq!(finished["event"]["RunFinished"]["failed"], 1);
        assert_eq!(finished["event"]["RunFinished"]["pruned"], 2);
    }

    #[tokio::test]
    async fn watch_ignores_stale_live_json_from_previous_crashed_pid() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path();
        let db_path = state_dir.join("state.db");
        let live_path = live_state_path(state_dir);

        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let stale_run_id = store
            .create_run(".#workstation", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store
            .finish_run(stale_run_id, RunOutcome::Crashed, 1050)
            .unwrap();

        // Stale live.json left behind by a dead PID (`u32::MAX`) for the same flake_ref.
        let stale_live = LiveStateFile {
            pid: u32::MAX,
            run_id: Some(stale_run_id),
            flake_ref: ".#workstation".to_owned(),
            started_unix: 1000,
            snapshot: UiSnapshot {
                total_nodes: 99,
                realized: 99,
                pressure_band: PressureBand::Critical,
                elapsed_sec: 999.0,
                timestamp_unix: 1050,
                ..Default::default()
            },
        };
        std::fs::write(&live_path, serde_json::to_string(&stale_live).unwrap()).unwrap();

        // New run acquires RunLock with current PID while stale live.json is still on disk.
        let lock = RunLock::acquire(state_dir, ".#workstation").unwrap();
        let new_run_id = store
            .create_run(
                ".#workstation",
                None,
                ActivateAction::Build,
                &top,
                lock.info().started_at,
            )
            .unwrap();
        drop(store);

        let buf = SharedBuf::default();
        let mut sink = PlainUi::with_fixed_timestamp(buf.clone(), "12:00:00");
        let args = base_args(&db_path);
        let live_bg = live_path.clone();
        let db_bg = db_path.clone();

        let driver = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let live_new = LiveStateFile {
                pid: std::process::id(),
                run_id: Some(new_run_id),
                flake_ref: ".#workstation".to_owned(),
                started_unix: 2000,
                snapshot: UiSnapshot {
                    total_nodes: 3,
                    realized: 1,
                    pressure_band: PressureBand::Green,
                    elapsed_sec: 4.0,
                    timestamp_unix: 2004,
                    ..Default::default()
                },
            };
            std::fs::write(&live_bg, serde_json::to_string(&live_new).unwrap()).unwrap();
            tokio::time::sleep(Duration::from_millis(45)).await;
            let store = Store::open(&db_bg).unwrap();
            store
                .finish_run(new_run_id, RunOutcome::Succeeded, 2010)
                .unwrap();
            let _ = std::fs::remove_file(&live_bg);
            lock.release().unwrap();
        });

        let mut status_out = Vec::new();
        let code = run_watch_loop(
            &args,
            &mut sink,
            false,
            false,
            &mut status_out,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        driver.await.unwrap();
        assert_eq!(code, ExitCode::SUCCESS);

        let rendered = buf.contents();
        assert!(!rendered.contains("99/99"));
        assert!(!rendered.contains("CRIT"));
        assert!(rendered.contains("waiting for live snapshot"));
        assert!(rendered.contains("Done 1/3"));
        assert!(rendered.contains("DONE outcome=succeeded realized=3 failed=0 pruned=0"));
    }
}
