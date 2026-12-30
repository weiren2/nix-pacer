use std::fmt::Write as _;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail};

use crate::config::policy::PolicyConfig;
use crate::nix::activate::{ActivationError, ActivationPlan, activate_with_gcroot_cancellable};
use crate::nix::backend::{RealNixBackend, has_disable_eval_cache_flag, is_raw_drv_target};
use crate::nix::cli::parse_nix_passthrough_args;
use crate::nix::gcroot::{
    GcRootGuard, allocate_link_path, default_gcroot_dir, sweep_stale_gcroots_with_legacy,
};
use crate::probe::default_probe;
use crate::profiler::bundle::{apply_policy_seed_profiles, format_seed_summary};
use crate::scheduler::engine::{SchedulerConfig, SchedulerEngine, SchedulerResult};
use crate::store::Store;
use crate::supervisor::lock::RunLock;
use crate::supervisor::signal::{SignalHandle, spawn_signal_listener};
use crate::types::{
    ActivateAction, BuildCancel, DrvMeta, DrvPath, DryRunPlan, HostCapabilities, NixBackend,
    NixPassthroughArgs, RunOutcome, SystemProbe, TrustStatus, unix_now_secs,
};
use crate::ui::{UiMode, create_ui, format_bytes, format_duration, truncate_chars};

use super::args::{BuildArgs, TargetArgs};
use super::{interrupted_exit_code, probe_host_capabilities, resolve_db_and_state_dir};

const RUN_SUMMARY_TOP_N: usize = 5;

struct ExecuteContext {
    extra_args: NixPassthroughArgs,
    policy: PolicyConfig,
    state_dir: std::path::PathBuf,
    gcroot_dir: std::path::PathBuf,
    backend: Arc<RealNixBackend>,
    probe: Arc<dyn SystemProbe>,
    startup_caps: HostCapabilities,
    store: Store,
    _run_lock: RunLock,
}

struct PlannedClosure {
    top_drv: DrvPath,
    dry_run: DryRunPlan,
    metas: std::collections::BTreeMap<DrvPath, DrvMeta>,
    _top_drv_gcroot: GcRootGuard,
    _prefetch_gcroots: Vec<GcRootGuard>,
}

enum StepOutcome<T> {
    Ready(T),
    Interrupted(ExitCode),
}

fn unwrap_or_interrupted<T>(
    res: Result<T>,
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Result<StepOutcome<T>> {
    match res {
        Ok(value) => Ok(StepOutcome::Ready(value)),
        Err(err) => match interrupted_exit_code(signal_handle, cancel) {
            Some(code) => Ok(StepOutcome::Interrupted(code)),
            None => Err(err),
        },
    }
}

pub(crate) async fn cmd_execute(
    args: BuildArgs,
    action: ActivateAction,
    target_host: Option<String>,
) -> Result<ExitCode> {
    let target = args.target;
    let ctx = load_execute_context(&target).await?;

    // Keep `signal_handle` alive through eval, prefetch, build, and activation so SIGINT/SIGTERM
    // are cleanly propagated and never dropped into a permanently swallowed Tokio signal hook.
    let cancel = BuildCancel::new();
    let signal_handle = spawn_signal_listener(cancel.clone())?;

    let closure = match prepare_planned_closure(&ctx, &target, &signal_handle, &cancel).await? {
        StepOutcome::Ready(closure) => closure,
        StepOutcome::Interrupted(code) => return Ok(code),
    };

    run_and_activate(
        ctx,
        closure,
        &target,
        action,
        target_host,
        &signal_handle,
        &cancel,
    )
    .await
}

async fn load_execute_context(target: &TargetArgs) -> Result<ExecuteContext> {
    let extra_args = parse_nix_passthrough_args(&target.nix_args)?;
    let policy = PolicyConfig::load(&target.policy_overrides())?;
    let (db_path, state_dir) = resolve_db_and_state_dir(target.paths.state_db.as_deref());

    let backend = Arc::new(RealNixBackend::new());
    verify_trusted_user(backend.as_ref()).await?;

    let probe = default_probe();
    let startup_caps =
        probe_host_capabilities(probe.as_ref(), backend.as_ref(), BuildCancel::new()).await;
    policy.validate_for_host(startup_caps.host_threads.max(1))?;

    // Sweep only once `RunLock` is held: no other nix-pacer run on this state dir can then be creating
    // or relying on `gcroot-*` links, so every dead-PID link found is truly orphaned.
    let run_lock = RunLock::acquire(&state_dir, &target.flake_ref)?;
    let _ = std::fs::remove_file(crate::store::live_state_path(&state_dir));
    let gcroot_dir = default_gcroot_dir(&state_dir);
    let swept_gcroots = sweep_stale_gcroots_with_legacy(&gcroot_dir);
    if swept_gcroots > 0 {
        eprintln!("nix-pacer: removed {swept_gcroots} stale GC root symlink(s)");
    }

    let store = open_and_maintain_store(&db_path, &state_dir, &policy, &startup_caps)?;
    Ok(ExecuteContext {
        extra_args,
        policy,
        state_dir,
        gcroot_dir,
        backend,
        probe,
        startup_caps,
        store,
        _run_lock: run_lock,
    })
}

async fn verify_trusted_user(backend: &dyn NixBackend) -> Result<()> {
    match backend.check_trusted_user().await? {
        TrustStatus::Trusted => Ok(()),
        TrustStatus::Untrusted { user, detail } => {
            bail!(
                "user {user:?} is not a Nix trusted-user ({detail}). \
                 nix-pacer requires trusted-user access so `--cores`, `--max-jobs 1`, and `--option builders \"\"` are honored by nix-daemon. \
                 Add `nix.settings.trusted-users = [ \"root\" \"@wheel\" ];` to your NixOS configuration."
            );
        }
        TrustStatus::Unknown(reason) => {
            eprintln!("nix-pacer: warning: could not verify Nix trusted-user status ({reason})");
            Ok(())
        }
    }
}

fn open_and_maintain_store(
    db_path: &Path,
    state_dir: &Path,
    policy: &PolicyConfig,
    startup_caps: &HostCapabilities,
) -> Result<Store> {
    let mut store = Store::open(db_path)?;
    let maint = store.run_startup_maintenance(unix_now_secs())?;
    if maint.crashed_runs > 0 {
        eprintln!(
            "nix-pacer: marked {} stale running session(s) as crashed",
            maint.crashed_runs
        );
    }
    if !policy.seed_profiles.is_empty() {
        match apply_policy_seed_profiles(
            &mut store,
            state_dir,
            &policy.seed_profiles,
            startup_caps,
            unix_now_secs(),
        ) {
            Ok(seed_summary) => {
                for warning in &seed_summary.warnings {
                    eprintln!("nix-pacer: warning: {warning}");
                }
                if seed_summary.newly_seeded_files > 0 {
                    eprint!("nix-pacer: {}", format_seed_summary(&seed_summary));
                }
            }
            Err(err) => {
                eprintln!("nix-pacer: warning: failed to apply policy seed profiles: {err}");
            }
        }
    }
    Ok(store)
}

async fn prepare_planned_closure(
    ctx: &ExecuteContext,
    target: &TargetArgs,
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Result<StepOutcome<PlannedClosure>> {
    // Pin `top_drv` (the `.drv` file itself) immediately after evaluation so concurrent Nix GC
    // cannot reap unbuilt transitive `.drv` files or `inputSrcs` mid-run.
    let (top_drv, top_drv_gcroot) = match unwrap_or_interrupted(
        eval_and_pin_toplevel(
            ctx.backend.as_ref(),
            &target.flake_ref,
            &ctx.gcroot_dir,
            &ctx.extra_args,
            cancel.clone(),
        )
        .await,
        signal_handle,
        cancel,
    )? {
        StepOutcome::Ready(pinned) => pinned,
        StepOutcome::Interrupted(code) => return Ok(StepOutcome::Interrupted(code)),
    };

    let dry_run = match unwrap_or_interrupted(
        ctx.backend
            .dry_run_plan(&top_drv, &ctx.extra_args, cancel.clone())
            .await,
        signal_handle,
        cancel,
    )? {
        StepOutcome::Ready(plan) => plan,
        StepOutcome::Interrupted(code) => return Ok(StepOutcome::Interrupted(code)),
    };

    let prefetch_gcroots = if dry_run.to_fetch.is_empty() {
        Vec::new()
    } else {
        eprintln!(
            "nix-pacer: pre-fetching {} substitute path(s)...",
            dry_run.to_fetch.len()
        );
        let links = match unwrap_or_interrupted(
            ctx.backend
                .prefetch_substitutes(
                    &dry_run.to_fetch,
                    Some(&ctx.gcroot_dir),
                    &ctx.extra_args,
                    cancel.clone(),
                )
                .await,
            signal_handle,
            cancel,
        )? {
            StepOutcome::Ready(links) => links,
            StepOutcome::Interrupted(code) => return Ok(StepOutcome::Interrupted(code)),
        };
        links
            .into_iter()
            .map(GcRootGuard::from_existing_link)
            .collect()
    };

    if let Some(code) = interrupted_exit_code(signal_handle, cancel) {
        return Ok(StepOutcome::Interrupted(code));
    }

    let metas = ctx.backend.load_derivations(&dry_run.to_build).await?;
    Ok(StepOutcome::Ready(PlannedClosure {
        top_drv,
        dry_run,
        metas,
        _top_drv_gcroot: top_drv_gcroot,
        _prefetch_gcroots: prefetch_gcroots,
    }))
}

async fn run_and_activate(
    ctx: ExecuteContext,
    closure: PlannedClosure,
    target: &TargetArgs,
    action: ActivateAction,
    target_host: Option<String>,
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Result<ExitCode> {
    let ExecuteContext {
        extra_args,
        policy,
        state_dir,
        gcroot_dir,
        backend,
        probe,
        startup_caps,
        store,
        _run_lock,
    } = ctx;
    let PlannedClosure {
        top_drv,
        dry_run,
        metas,
        _top_drv_gcroot,
        _prefetch_gcroots,
    } = closure;

    let mut sched_cfg = SchedulerConfig::new(policy, &target.flake_ref, action);
    sched_cfg.retry_failed = target.retry_failed;
    sched_cfg.target_host = target_host.clone();
    sched_cfg.gcroot_dir = Some(gcroot_dir.clone());
    sched_cfg.logs_dir = Some(state_dir.join("logs"));
    sched_cfg.state_dir = Some(state_dir);
    sched_cfg.preprobed_capabilities = Some(startup_caps);
    sched_cfg.extra_args = extra_args.clone();

    let ui = create_ui(target.ui_mode());
    let mut engine = SchedulerEngine::new(
        sched_cfg,
        Arc::clone(&backend) as Arc<dyn NixBackend>,
        probe,
        store,
        ui,
    );
    let result = engine
        .run(&top_drv, &dry_run, metas, cancel.clone())
        .await?;

    report_run_outcome(&result, dry_run.to_fetch.len(), target.ui_mode());

    // Never run activation if a signal arrived (even if the final build raced to completion).
    if let Some(code) = interrupted_exit_code(signal_handle, cancel) {
        return Ok(code);
    }

    match result.outcome {
        RunOutcome::Interrupted => return Ok(ExitCode::from(130)),
        RunOutcome::PartialFailed
        | RunOutcome::AbortedDiskFull
        | RunOutcome::AbortedStorePathMissing
        | RunOutcome::Running
        | RunOutcome::Crashed => return Ok(ExitCode::FAILURE),
        RunOutcome::Succeeded => {}
    }

    if matches!(
        action,
        ActivateAction::Switch | ActivateAction::Test | ActivateAction::Boot
    ) {
        return activate_realized_toplevel(
            ActivationTarget {
                backend: backend.as_ref(),
                top_drv: &top_drv,
                gcroot_dir: &gcroot_dir,
                extra_args: &extra_args,
                action,
                target_host: target_host.as_deref(),
            },
            result,
            signal_handle,
            cancel,
        )
        .await;
    }

    Ok(ExitCode::SUCCESS)
}

fn report_run_outcome(result: &SchedulerResult, cached_count: usize, ui_mode: UiMode) {
    for (pkg, current, observed, conf) in &result.profile_notices {
        eprintln!(
            "nix-pacer: profile notice: {pkg} ran as {current}, empirical profile observed {observed} (conf={conf:.2}); run `nix-pacer profile suggest`"
        );
    }

    if ui_mode != UiMode::Json {
        eprint!("{}", format_run_summary(result, cached_count));
    } else if matches!(
        result.outcome,
        RunOutcome::PartialFailed
            | RunOutcome::AbortedDiskFull
            | RunOutcome::AbortedStorePathMissing
    ) {
        print_failure_summary(result);
    }
}

struct ActivationTarget<'a> {
    backend: &'a dyn NixBackend,
    top_drv: &'a DrvPath,
    gcroot_dir: &'a Path,
    extra_args: &'a NixPassthroughArgs,
    action: ActivateAction,
    target_host: Option<&'a str>,
}

async fn activate_realized_toplevel(
    target: ActivationTarget<'_>,
    result: SchedulerResult,
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Result<ExitCode> {
    if !result.top_drv_realized {
        bail!(
            "top-level derivation {} was not realized; refusing activation",
            target.top_drv
        );
    }

    let (gcroot, out_path) = match (result.top_gcroot, result.top_realized_out_path) {
        (Some(guard), Some(path)) => (guard, path),
        (maybe_guard, _) => {
            drop(maybe_guard);
            std::fs::create_dir_all(target.gcroot_dir).with_context(|| {
                format!(
                    "failed to prepare GC root directory {}",
                    target.gcroot_dir.display()
                )
            })?;
            let link_path = allocate_link_path(target.gcroot_dir);
            let gcroot = GcRootGuard::from_existing_link(link_path.clone());
            let out_path = match unwrap_or_interrupted(
                target
                    .backend
                    .resolve_out_path(
                        target.top_drv,
                        &link_path,
                        target.extra_args,
                        cancel.clone(),
                    )
                    .await,
                signal_handle,
                cancel,
            )? {
                StepOutcome::Ready(path) => path,
                StepOutcome::Interrupted(code) => return Ok(code),
            };
            (gcroot, out_path)
        }
    };

    let activation_plan = ActivationPlan::build(target.action, &out_path, target.target_host)?;
    if let Err(err) = activate_with_gcroot_cancellable(&activation_plan, gcroot, cancel).await {
        if matches!(err, ActivationError::Interrupted)
            && let Some(code) = interrupted_exit_code(signal_handle, cancel)
        {
            return Ok(code);
        }
        return Err(err.into());
    }
    Ok(ExitCode::SUCCESS)
}

async fn eval_and_pin_toplevel(
    backend: &dyn NixBackend,
    flake_ref: &str,
    gcroot_dir: &Path,
    extra_args: &NixPassthroughArgs,
    cancel: BuildCancel,
) -> Result<(DrvPath, GcRootGuard)> {
    let top_drv = backend
        .eval_toplevel(flake_ref, extra_args, cancel.clone())
        .await?;

    std::fs::create_dir_all(gcroot_dir).with_context(|| {
        format!(
            "failed to prepare GC root directory {}",
            gcroot_dir.display()
        )
    })?;

    let link_path = allocate_link_path(gcroot_dir);
    let top_drv_gcroot = GcRootGuard::from_existing_link(link_path.clone());
    match backend
        .pin_drv_path(&top_drv, &link_path, extra_args, cancel.clone())
        .await
    {
        Ok(()) => Ok((top_drv, top_drv_gcroot)),
        Err(pin_err) => {
            drop(top_drv_gcroot);
            let cancelled = cancel.graceful.is_cancelled() || cancel.force.is_cancelled();
            if cancelled
                || is_raw_drv_target(flake_ref)
                || has_disable_eval_cache_flag(&extra_args.eval_args)
            {
                return Err(pin_err);
            }

            // Guard against a GC race between `nix eval` exiting and `pin_drv_path` registering
            // the indirect root by forcing one cache-bypassing re-evaluation and re-pin.
            let mut no_cache_args = extra_args.clone();
            no_cache_args.eval_args.extend([
                "--option".to_owned(),
                "eval-cache".to_owned(),
                "false".to_owned(),
            ]);
            let refreshed_drv = backend
                .eval_toplevel(flake_ref, &no_cache_args, cancel.clone())
                .await?;

            let retry_link = allocate_link_path(gcroot_dir);
            let retry_gcroot = GcRootGuard::from_existing_link(retry_link.clone());
            backend
                .pin_drv_path(&refreshed_drv, &retry_link, extra_args, cancel)
                .await?;
            Ok((refreshed_drv, retry_gcroot))
        }
    }
}

pub fn format_run_summary(result: &SchedulerResult, cached_count: usize) -> String {
    let mut out = String::new();
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "nix-pacer: run #{} finished [{}] in {}",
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
    let _ = writeln!(out, "  trace   : nix-pacer trace {}", result.run_id);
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
        "nix-pacer: build ended with {} (realized={}, failed={}, pruned={})",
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
        assert!(summary.contains("trace   : nix-pacer trace 19"));
    }

    #[tokio::test]
    async fn eval_and_pin_toplevel_recovers_once_from_eval_to_pin_race_on_flake_refs() {
        use std::collections::BTreeMap;
        use std::sync::Mutex;

        use anyhow::bail;
        use async_trait::async_trait;
        use tempfile::TempDir;
        use tokio::sync::mpsc;

        use crate::types::{
            BuildOutcome, BuildRequest, DaemonConfig, DrvMeta, DryRunPlan, StorePath, WorkerEvent,
        };

        struct MockPinBackend {
            eval_calls: Mutex<Vec<Vec<String>>>,
            pin_calls: Mutex<Vec<DrvPath>>,
            fail_first_pin: bool,
            cancel_on_pin: Option<BuildCancel>,
        }

        #[async_trait]
        impl NixBackend for MockPinBackend {
            async fn check_trusted_user(&self) -> Result<TrustStatus> {
                Ok(TrustStatus::Trusted)
            }
            async fn probe_daemon_config(&self, _cancel: BuildCancel) -> Result<DaemonConfig> {
                Ok(DaemonConfig::default())
            }
            async fn eval_toplevel(
                &self,
                flake_ref: &str,
                extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<DrvPath> {
                let mut calls = self.eval_calls.lock().unwrap();
                calls.push(extra.eval_args.clone());
                if is_raw_drv_target(flake_ref) {
                    return Ok(DrvPath::from(flake_ref));
                }
                if has_disable_eval_cache_flag(&extra.eval_args) {
                    Ok(DrvPath::from(
                        "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-refreshed.drv",
                    ))
                } else {
                    Ok(DrvPath::from(
                        "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-stale.drv",
                    ))
                }
            }
            async fn pin_drv_path(
                &self,
                top_drv: &DrvPath,
                out_link: &Path,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<()> {
                let mut calls = self.pin_calls.lock().unwrap();
                calls.push(top_drv.clone());
                if let Some(cancel) = &self.cancel_on_pin {
                    cancel.graceful.cancel();
                    bail!("pin_drv_path cancelled");
                }
                if self.fail_first_pin && calls.len() == 1 {
                    bail!("path '{}' is not valid", top_drv.as_str());
                }
                std::os::unix::fs::symlink(top_drv.as_str(), out_link)?;
                Ok(())
            }
            async fn dry_run_plan(
                &self,
                _top_drv: &DrvPath,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<DryRunPlan> {
                unreachable!()
            }
            async fn prefetch_substitutes(
                &self,
                _paths: &[StorePath],
                _gcroot_dir: Option<&Path>,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<Vec<PathBuf>> {
                Ok(Vec::new())
            }
            async fn load_derivations(
                &self,
                _drvs: &[DrvPath],
            ) -> Result<BTreeMap<DrvPath, DrvMeta>> {
                unreachable!()
            }
            async fn run_build(
                &self,
                _req: BuildRequest,
                _tx: mpsc::Sender<WorkerEvent>,
                _cancel: BuildCancel,
            ) -> Result<BuildOutcome> {
                unreachable!()
            }
            async fn resolve_out_path(
                &self,
                _top_drv: &DrvPath,
                _out_link: &Path,
                _extra: &NixPassthroughArgs,
                _cancel: BuildCancel,
            ) -> Result<StorePath> {
                unreachable!()
            }
        }

        let dir = TempDir::new().unwrap();
        let gcroot_dir = dir.path().join("gcroots");

        // 1. Flake ref whose `.drv` vanished between eval and pin recovers via `--option eval-cache false`.
        let backend = MockPinBackend {
            eval_calls: Mutex::new(Vec::new()),
            pin_calls: Mutex::new(Vec::new()),
            fail_first_pin: true,
            cancel_on_pin: None,
        };
        let (drv, guard) = eval_and_pin_toplevel(
            &backend,
            ".#workstation",
            &gcroot_dir,
            &NixPassthroughArgs::default(),
            BuildCancel::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            drv,
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-refreshed.drv")
        );
        assert_eq!(
            std::fs::read_link(guard.link_path()).unwrap(),
            Path::new("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-refreshed.drv")
        );
        let evals = backend.eval_calls.lock().unwrap().clone();
        assert_eq!(evals.len(), 2);
        assert!(evals[0].is_empty());
        assert_eq!(evals[1], vec!["--option", "eval-cache", "false"]);
        assert_eq!(backend.pin_calls.lock().unwrap().len(), 2);
        let link = guard.link_path().to_path_buf();
        drop(guard);
        assert!(std::fs::symlink_metadata(&link).is_err());

        // 2. Raw `.drv` target does NOT retry eval on pin failure.
        let raw_backend = MockPinBackend {
            eval_calls: Mutex::new(Vec::new()),
            pin_calls: Mutex::new(Vec::new()),
            fail_first_pin: true,
            cancel_on_pin: None,
        };
        assert!(
            eval_and_pin_toplevel(
                &raw_backend,
                "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-raw.drv",
                &gcroot_dir,
                &NixPassthroughArgs::default(),
                BuildCancel::new(),
            )
            .await
            .is_err()
        );
        assert_eq!(raw_backend.eval_calls.lock().unwrap().len(), 1);
        assert_eq!(raw_backend.pin_calls.lock().unwrap().len(), 1);

        // 3. Explicit `--no-eval-cache` does NOT re-eval redundantly on pin failure.
        let nocache_backend = MockPinBackend {
            eval_calls: Mutex::new(Vec::new()),
            pin_calls: Mutex::new(Vec::new()),
            fail_first_pin: true,
            cancel_on_pin: None,
        };
        let nocache_args = NixPassthroughArgs {
            eval_args: vec!["--no-eval-cache".to_owned()],
            build_args: Vec::new(),
        };
        assert!(
            eval_and_pin_toplevel(
                &nocache_backend,
                ".#workstation",
                &gcroot_dir,
                &nocache_args,
                BuildCancel::new(),
            )
            .await
            .is_err()
        );
        assert_eq!(nocache_backend.eval_calls.lock().unwrap().len(), 1);
        assert_eq!(nocache_backend.pin_calls.lock().unwrap().len(), 1);

        // 4. Cancellation during `pin_drv_path` never triggers a retry eval.
        let cancel = BuildCancel::new();
        let cancelled_backend = MockPinBackend {
            eval_calls: Mutex::new(Vec::new()),
            pin_calls: Mutex::new(Vec::new()),
            fail_first_pin: false,
            cancel_on_pin: Some(cancel.clone()),
        };
        assert!(
            eval_and_pin_toplevel(
                &cancelled_backend,
                ".#workstation",
                &gcroot_dir,
                &NixPassthroughArgs::default(),
                cancel,
            )
            .await
            .is_err()
        );
        assert_eq!(cancelled_backend.eval_calls.lock().unwrap().len(), 1);
        assert_eq!(cancelled_backend.pin_calls.lock().unwrap().len(), 1);
    }
}
