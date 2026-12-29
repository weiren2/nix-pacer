use std::fmt::Write as _;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail};

use crate::config::policy::PolicyConfig;
use crate::nix::activate::{ActivationError, ActivationPlan, activate_with_gcroot_cancellable};
use crate::nix::backend::RealNixBackend;
use crate::nix::cli::parse_nix_passthrough_args;
use crate::nix::gcroot::{
    GcRootGuard, allocate_link_path, default_runtime_dir, sweep_stale_gcroots,
};
use crate::probe::default_probe;
use crate::scheduler::engine::{SchedulerConfig, SchedulerEngine, SchedulerResult};
use crate::store::Store;
use crate::supervisor::lock::RunLock;
use crate::supervisor::signal::spawn_signal_listener;
use crate::types::{
    ActivateAction, BuildCancel, NixBackend, RunOutcome, TrustStatus, unix_now_secs,
};
use crate::ui::{UiMode, create_ui, format_bytes, format_duration, truncate_chars};

use super::args::BuildArgs;
use super::{interrupted_exit_code, probe_host_capabilities, resolve_db_and_state_dir};

const RUN_SUMMARY_TOP_N: usize = 5;

pub(crate) async fn cmd_execute(
    args: BuildArgs,
    action: ActivateAction,
    target_host: Option<String>,
) -> Result<ExitCode> {
    let target = args.target;
    let extra_args = parse_nix_passthrough_args(&target.nix_args)?;
    let policy = PolicyConfig::load(&target.policy_overrides())?;
    let (db_path, state_dir) = resolve_db_and_state_dir(target.paths.state_db.as_deref());

    let backend = Arc::new(RealNixBackend::new());
    match backend.check_trusted_user().await? {
        TrustStatus::Trusted => {}
        TrustStatus::Untrusted { user, detail } => {
            bail!(
                "user {user:?} is not a Nix trusted-user ({detail}). \
                 pacer requires trusted-user access so `--cores`, `--max-jobs 1`, and `--option builders \"\"` are honored by nix-daemon. \
                 Add `nix.settings.trusted-users = [ \"root\" \"@wheel\" ];` to your NixOS configuration."
            );
        }
        TrustStatus::Unknown(reason) => {
            eprintln!("pacer: warning: could not verify Nix trusted-user status ({reason})");
        }
    }

    let probe = default_probe();
    let startup_caps =
        probe_host_capabilities(probe.as_ref(), backend.as_ref(), BuildCancel::new()).await;
    policy.validate_for_host(startup_caps.host_threads.max(1))?;

    let _run_lock = RunLock::acquire(&state_dir, &target.flake_ref)?;
    let runtime_dir = default_runtime_dir();
    let mut swept_gcroots = sweep_stale_gcroots(&runtime_dir);
    let fallback_gcroot_dir = state_dir.join("gcroots");
    if fallback_gcroot_dir != runtime_dir {
        swept_gcroots += sweep_stale_gcroots(&fallback_gcroot_dir);
    }
    if swept_gcroots > 0 {
        eprintln!("pacer: removed {swept_gcroots} stale GC root symlink(s)");
    }

    let mut store = Store::open(&db_path)?;
    let maint = store.run_startup_maintenance(unix_now_secs())?;
    if maint.crashed_runs > 0 {
        eprintln!(
            "pacer: marked {} stale running session(s) as crashed",
            maint.crashed_runs
        );
    }

    // Keep `signal_handle` alive through eval, prefetch, build, and activation so SIGINT/SIGTERM
    // are cleanly propagated and never dropped into a permanently swallowed Tokio signal hook.
    let cancel = BuildCancel::new();
    let signal_handle = spawn_signal_listener(cancel.clone())?;

    let top_drv = match backend
        .eval_toplevel(&target.flake_ref, &extra_args, cancel.clone())
        .await
    {
        Ok(drv) => drv,
        Err(err) => {
            if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
                return Ok(code);
            }
            return Err(err);
        }
    };
    let dry_run = match backend
        .dry_run_plan(&top_drv, &extra_args, cancel.clone())
        .await
    {
        Ok(plan) => plan,
        Err(err) => {
            if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
                return Ok(code);
            }
            return Err(err);
        }
    };

    if !dry_run.to_fetch.is_empty() {
        eprintln!(
            "pacer: pre-fetching {} substitute path(s)...",
            dry_run.to_fetch.len()
        );
        if let Err(err) = backend
            .prefetch_substitutes(&dry_run.to_fetch, &extra_args, cancel.clone())
            .await
        {
            if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
                return Ok(code);
            }
            return Err(err);
        }
    }

    if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
        return Ok(code);
    }

    let metas = backend.load_derivations(&dry_run.to_build).await?;

    let mut sched_cfg = SchedulerConfig::new(policy, &target.flake_ref, action);
    sched_cfg.retry_failed = target.retry_failed;
    sched_cfg.target_host = target_host.clone();
    sched_cfg.gcroot_dir = Some(runtime_dir.clone());
    sched_cfg.logs_dir = Some(state_dir.join("logs"));
    sched_cfg.preprobed_capabilities = Some(startup_caps);
    sched_cfg.extra_args = extra_args.clone();

    let ui = create_ui(target.ui);
    let mut engine = SchedulerEngine::new(sched_cfg, backend.clone(), probe, store, ui);
    let result = engine
        .run(&top_drv, &dry_run, metas, cancel.clone())
        .await?;

    for (pkg, current, observed, conf) in &result.profile_notices {
        eprintln!(
            "pacer: profile notice: {pkg} ran as {current}, empirical profile observed {observed} (conf={conf:.2}); run `pacer profile suggest`"
        );
    }

    if target.ui != UiMode::Json {
        eprint!("{}", format_run_summary(&result, dry_run.to_fetch.len()));
    } else if matches!(
        result.outcome,
        RunOutcome::PartialFailed | RunOutcome::AbortedDiskFull
    ) {
        print_failure_summary(&result);
    }

    // Never run activation if a signal arrived (even if the final build raced to completion).
    if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
        return Ok(code);
    }

    match result.outcome {
        RunOutcome::Interrupted => return Ok(ExitCode::from(130)),
        RunOutcome::PartialFailed | RunOutcome::AbortedDiskFull => {
            return Ok(ExitCode::FAILURE);
        }
        RunOutcome::Succeeded => {}
        RunOutcome::Running | RunOutcome::Crashed => return Ok(ExitCode::FAILURE),
    }

    if matches!(
        action,
        ActivateAction::Switch | ActivateAction::Test | ActivateAction::Boot
    ) {
        if !result.top_drv_realized {
            bail!("top-level derivation {top_drv} was not realized; refusing activation");
        }

        let (gcroot, out_path) = match (result.top_gcroot, result.top_realized_out_path) {
            (Some(guard), Some(path)) => (guard, path),
            (maybe_guard, _) => {
                drop(maybe_guard);
                std::fs::create_dir_all(&runtime_dir).with_context(|| {
                    format!(
                        "failed to prepare GC root directory {}",
                        runtime_dir.display()
                    )
                })?;
                let link_path = allocate_link_path(&runtime_dir);
                let gcroot = GcRootGuard::from_existing_link(link_path.clone());
                let out_path = match backend
                    .resolve_out_path(&top_drv, &link_path, &extra_args, cancel.clone())
                    .await
                {
                    Ok(p) => p,
                    Err(err) => {
                        if let Some(code) = interrupted_exit_code(&signal_handle, &cancel) {
                            return Ok(code);
                        }
                        return Err(err);
                    }
                };
                (gcroot, out_path)
            }
        };

        let activation_plan = ActivationPlan::build(action, &out_path, target_host.as_deref())?;
        if let Err(err) = activate_with_gcroot_cancellable(&activation_plan, gcroot, &cancel).await
        {
            if matches!(err, ActivationError::Interrupted)
                && let Some(code) = interrupted_exit_code(&signal_handle, &cancel)
            {
                return Ok(code);
            }
            return Err(err.into());
        }
    }

    Ok(ExitCode::SUCCESS)
}

pub fn format_run_summary(result: &SchedulerResult, cached_count: usize) -> String {
    let mut out = String::new();
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "pacer: run #{} finished [{}] in {}",
        result.run_id,
        result.outcome,
        format_duration(result.elapsed_sec)
    );
    let _ = writeln!(
        out,
        "  builds  : realized={} cached={} failed={} pruned={} retried={} preempted={}",
        result.stats.realized,
        cached_count,
        result.stats.failed,
        result.stats.pruned,
        result.retry_attempts,
        result.preemptions,
    );

    if !result.completed_builds.is_empty() {
        let mut by_wall = result.completed_builds.clone();
        by_wall.sort_by(|a, b| b.wall_sec.total_cmp(&a.wall_sec));
        let _ = writeln!(out, "  slowest :");
        for (idx, build) in by_wall.iter().take(RUN_SUMMARY_TOP_N).enumerate() {
            let mem_part = build
                .peak_mem_bytes
                .map(|b| format!(", peak {}", format_bytes(b)))
                .unwrap_or_default();
            let _ = writeln!(
                out,
                "    {}. {:<28} {:>9}  ({}c{mem_part})",
                idx + 1,
                truncate_chars(build.pkg_key.as_str(), 28),
                format_duration(build.wall_sec),
                build.assigned_cores,
            );
        }

        let mut by_mem: Vec<_> = result
            .completed_builds
            .iter()
            .filter_map(|b| b.peak_mem_bytes.map(|mem| (mem, b)))
            .collect();
        by_mem.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.wall_sec.total_cmp(&a.1.wall_sec))
        });
        if !by_mem.is_empty() {
            let _ = writeln!(out, "  heaviest:");
            for (idx, (mem, build)) in by_mem.iter().take(RUN_SUMMARY_TOP_N).enumerate() {
                let _ = writeln!(
                    out,
                    "    {}. {:<28} {:>9}  ({}c, {})",
                    idx + 1,
                    truncate_chars(build.pkg_key.as_str(), 28),
                    format_bytes(*mem),
                    build.assigned_cores,
                    format_duration(build.wall_sec),
                );
            }
        }
    }

    append_failure_details(&mut out, result);
    let _ = writeln!(out, "  trace   : pacer trace {}", result.run_id);
    out
}

fn append_failure_details(out: &mut String, result: &SchedulerResult) {
    for (drv, pkg_key, report) in &result.permanent_failures {
        let phase = report.failed_phase.as_deref().unwrap_or("-");
        let _ = writeln!(
            out,
            "  FAILED {pkg_key} [class={}, phase={}, exit={}]",
            report.class, phase, report.exit_code
        );
        let _ = writeln!(out, "    drv : {drv}");
        if !report.excerpt.is_empty() {
            for line in report.excerpt.lines().take(3) {
                let _ = writeln!(out, "    err : {line}");
            }
        }
        if let Some(log_path) = &report.log_path {
            let _ = writeln!(out, "    log : {}", log_path.display());
        } else {
            let _ = writeln!(out, "    log : nix log {drv}");
        }
    }
    if !result.pruned.is_empty() {
        let _ = writeln!(
            out,
            "  PRUNED {} dependent derivation(s) blocked by failed upstream builds.",
            result.pruned.len()
        );
    }
}

fn print_failure_summary(result: &SchedulerResult) {
    let mut out = String::new();
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "pacer: build ended with {} (realized={}, failed={}, pruned={})",
        result.outcome, result.stats.realized, result.stats.failed, result.stats.pruned
    );
    append_failure_details(&mut out, result);
    eprint!("{out}");
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use crate::dag::graph::DagStats;
    use crate::scheduler::engine::CompletedBuildSummary;
    use crate::types::{DrvPath, FailureClass, FailureReport, GIB, OomAttributionSource, PkgKey};

    use super::*;

    #[test]
    fn format_run_summary_includes_run_id_counts_rankings_trace_hint_and_log_paths() {
        let result = SchedulerResult {
            run_id: 19,
            outcome: RunOutcome::PartialFailed,
            stats: DagStats {
                total: 4,
                realized: 2,
                failed: 1,
                pruned: 1,
                ready: 0,
                pending: 0,
                running: 0,
                retry_wait: 0,
            },
            realized: Vec::new(),
            permanent_failures: vec![
                (
                    DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bad-1.0.drv"),
                    PkgKey::from("bad-with-log"),
                    FailureReport {
                        class: FailureClass::DeterministicCompile,
                        exit_code: 2,
                        failed_phase: Some("buildPhase".into()),
                        tail_hash: None,
                        excerpt: "undefined reference to foo".into(),
                        oom_source: OomAttributionSource::None,
                        log_path: Some(PathBuf::from("/tmp/logs/run-19-bad-a1.log")),
                    },
                ),
                (
                    DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-nolog-1.0.drv"),
                    PkgKey::from("bad-no-log"),
                    FailureReport {
                        class: FailureClass::Unknown,
                        exit_code: 1,
                        failed_phase: None,
                        tail_hash: None,
                        excerpt: String::new(),
                        oom_source: OomAttributionSource::None,
                        log_path: None,
                    },
                ),
            ],
            pruned: vec![(
                DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-top.drv"),
                DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bad-1.0.drv"),
            )],
            profile_notices: Vec::new(),
            elapsed_sec: 145.0,
            top_drv_realized: false,
            top_realized_out_path: None,
            top_gcroot: None,
            retry_attempts: 2,
            preemptions: 1,
            completed_builds: vec![
                CompletedBuildSummary {
                    drv_path: DrvPath::from("/nix/store/11111111111111111111111111111111-fast.drv"),
                    pkg_key: PkgKey::from("fast-heavy"),
                    wall_sec: 20.0,
                    peak_mem_bytes: Some(16 * GIB),
                    assigned_cores: 8,
                    attempts: 1,
                },
                CompletedBuildSummary {
                    drv_path: DrvPath::from("/nix/store/22222222222222222222222222222222-slow.drv"),
                    pkg_key: PkgKey::from("slow-light"),
                    wall_sec: 120.0,
                    peak_mem_bytes: Some(2 * GIB),
                    assigned_cores: 4,
                    attempts: 2,
                },
            ],
        };

        let summary = format_run_summary(&result, 15);
        assert!(summary.contains("run #19 finished [partial_failed]"));
        assert!(summary.contains("realized=2 cached=15 failed=1 pruned=1 retried=2 preempted=1"));
        assert!(summary.contains("1. slow-light"));
        assert!(summary.contains("1. fast-heavy"));
        assert!(summary.contains("log : /tmp/logs/run-19-bad-a1.log"));
        assert!(
            summary.contains(
                "log : nix log /nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-nolog-1.0.drv"
            )
        );
        assert!(summary.contains("trace   : pacer trace 19"));
    }
}
