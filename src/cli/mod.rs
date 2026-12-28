use std::fmt::Write as _;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;
use tokio::process::Command;

use crate::config::matcher::PolicyMatcher;
use crate::config::policy::{DEFAULT_POLICY_PATH, PolicyConfig, PolicyOverrides};
use crate::nix::activate::{ActivationError, ActivationPlan, activate_with_gcroot_cancellable};
use crate::nix::backend::RealNixBackend;
use crate::nix::cli::parse_nix_passthrough_args;
use crate::nix::gcroot::{
    GcRootGuard, allocate_link_path, default_runtime_dir, sweep_stale_gcroots,
};
use crate::probe::{ProbeDiagnostics, default_probe, host_thread_count, probe_diagnostics};
use crate::profiler::advisor::{
    ReportSort, SuggestFormat, compute_suggestions, format_inspect, format_report, format_suggest,
};
use crate::profiler::bundle::{
    ImportOptions, ImportStrategy, ProfileBundle, export_profile_bundle, format_import_summary,
    import_profile_bundle, preview_profile_import,
};
use crate::profiler::trace::format_trace_json;
use crate::scheduler::engine::{SchedulerConfig, SchedulerEngine, build_planned_dag};
use crate::store::db::{Store, default_db_path, default_state_dir};
use crate::supervisor::lock::{LockInfo, LockProbe, RunLock};
use crate::supervisor::signal::{SignalHandle, spawn_signal_listener};
use crate::types::{
    ActivateAction, BuildCancel, CoreSpec, DaemonConfig, DrvStateStatus, HostCapabilities, MemInfo,
    NixBackend, NodeState, PkgKey, RunOutcome, SwapInfo, SwapKind, SystemProbe, TrustStatus,
    unix_now_secs,
};
use crate::ui::{
    UiMode, collect_build_badges, create_ui, format_bytes, format_duration, truncate_chars,
};

pub const PACER_VERSION: &str = match option_env!("PACER_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

const MIN_NIX_MAJOR: u32 = 2;
const MIN_NIX_MINOR: u32 = 36;
const RUN_SUMMARY_TOP_N: usize = 5;

#[derive(Debug, Parser)]
#[command(
    name = "pacer",
    version = PACER_VERSION,
    about = "Adaptive, profiling local NixOS build orchestrator"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Evaluate a flake target and show the unbuilt DAG, orthogonal modes, and critical-path order.
    Plan(PlanArgs),
    /// Build a flake target with adaptive memory/PSI pacing and empirical profiling.
    Build(BuildArgs),
    /// Build and activate a NixOS configuration (`switch`).
    Switch(ActivateArgs),
    /// Build and test a NixOS configuration without updating `/nix/var/nix/profiles/system`.
    Test(ActivateArgs),
    /// Build and register a NixOS configuration for next boot (`boot`).
    Boot(ActivateArgs),
    /// Inspect, report, suggest, export, import, or reset empirical package build profiles.
    Profile {
        #[command(subcommand)]
        command: ProfileCommands,
    },
    /// Export a Perfetto / Chrome Trace JSON timeline for a recorded build run.
    Trace(TraceArgs),
    /// Show active run lock, recent runs, permanent failures, and profiled package counts.
    Status(StatusArgs),
    /// Verify Nix, trust, cgroup v2 delegation, PSI, build UIDs, swap/ZFS capabilities, policy, and DB.
    Doctor(DoctorArgs),
}

#[derive(Debug, Args)]
pub struct CommonPaths {
    /// Path to policy JSON (defaults to /etc/pacer/policy.json if present).
    #[arg(long)]
    pub policy: Option<PathBuf>,

    /// Path to SQLite state database (defaults to $XDG_STATE_HOME/pacer/state.db).
    #[arg(long)]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct PlanArgs {
    /// Flake reference (e.g. `.#my-host`) or direct `/nix/store/*.drv` path.
    pub flake_ref: String,

    #[command(flatten)]
    pub paths: CommonPaths,

    /// Override concurrent green core budget (integer or percentage like `75%`).
    #[arg(long)]
    pub cores: Option<CoreSpec>,

    /// Override solo/exclusive core budget (integer or percentage like `100%`).
    #[arg(long)]
    pub solo_cores: Option<CoreSpec>,

    /// Override maximum concurrent nix build jobs.
    #[arg(short = 'j', long)]
    pub max_jobs: Option<u16>,

    /// Disable automatic application of empirical package profiles for this plan.
    #[arg(long)]
    pub no_auto_profile: bool,

    /// Ignore cached permanent failure markers from prior runs.
    #[arg(long)]
    pub retry_failed: bool,

    /// Output format (`auto`, `ansi`, `plain`, `json`).
    #[arg(long, default_value = "auto")]
    pub ui: UiMode,

    /// Additional Nix arguments passed after `--` (pacer-managed flags are rejected).
    #[arg(last = true, value_name = "NIX_ARGS")]
    pub nix_args: Vec<String>,
}

#[derive(Debug, Args)]
pub struct BuildArgs {
    /// Flake reference (e.g. `.#my-host`) or direct `/nix/store/*.drv` path.
    pub flake_ref: String,

    #[command(flatten)]
    pub paths: CommonPaths,

    /// Override concurrent green core budget (integer or percentage like `75%`).
    #[arg(long)]
    pub cores: Option<CoreSpec>,

    /// Override solo/exclusive core budget (integer or percentage like `100%`).
    #[arg(long)]
    pub solo_cores: Option<CoreSpec>,

    /// Override maximum concurrent nix build jobs.
    #[arg(short = 'j', long)]
    pub max_jobs: Option<u16>,

    /// Ignore cached permanent failure markers from prior runs.
    #[arg(long)]
    pub retry_failed: bool,

    /// UI renderer (`auto`, `ansi`, `plain`, `json`).
    #[arg(long, default_value = "auto")]
    pub ui: UiMode,

    /// Disable automatic application of empirical package profiles for this run.
    #[arg(long)]
    pub no_auto_profile: bool,

    /// Additional Nix arguments passed after `--` (pacer-managed flags are rejected).
    #[arg(last = true, value_name = "NIX_ARGS")]
    pub nix_args: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ActivateArgs {
    #[command(flatten)]
    pub build: BuildArgs,

    /// Remote target host (`user@host`) for pin-verified `nix copy` + `ssh -t` activation.
    #[arg(long)]
    pub target_host: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum ProfileCommands {
    /// Show ranked empirical package profiles.
    Report {
        #[arg(long, default_value = "mem")]
        sort: ReportSort,

        #[arg(long, default_value_t = 25)]
        top: usize,

        #[arg(long)]
        json: bool,

        #[command(flatten)]
        paths: CommonPaths,
    },
    /// Inspect detailed metrics, phase breakdown, and sample history for one `pkg_key`.
    Inspect {
        pkg_key: String,

        #[arg(long)]
        history: bool,

        #[command(flatten)]
        paths: CommonPaths,
    },
    /// Suggest declarative NixOS rules (`match.pkgKey`) and flag stale manual rules.
    Suggest {
        #[arg(long, default_value = "nix")]
        format: SuggestFormat,

        #[arg(long, default_value_t = 0.5)]
        min_confidence: f64,

        #[command(flatten)]
        paths: CommonPaths,
    },
    /// Reset recorded profile(s) by package key, age, or all.
    Reset {
        /// Specific `pkg_key` to delete.
        pkg_key: Option<String>,

        /// Delete profiles not updated within the last N days.
        #[arg(long)]
        stale_days: Option<u64>,

        /// Delete all profiles and build samples.
        #[arg(long)]
        all: bool,

        /// Path to SQLite state database.
        #[arg(long)]
        state_db: Option<PathBuf>,
    },
    /// Export scrubbed empirical profiles and rolling-window samples as a shareable JSON bundle.
    Export {
        /// Write bundle JSON to this file instead of stdout.
        #[arg(short = 'o', long = "output")]
        output: Option<PathBuf>,

        /// Glob filter(s) on `pkg_key` (e.g. `python3-*`, `*+cuda`). May be repeated.
        #[arg(long = "pkg")]
        pkg: Vec<String>,

        /// Path to SQLite state database.
        #[arg(long)]
        state_db: Option<PathBuf>,
    },
    /// Import a shared `pacer-profile-bundle/v1` JSON file (or `-` for stdin).
    Import {
        /// Path to profile bundle JSON file (or `-` for stdin).
        path: PathBuf,

        /// Conflict strategy: `merge` (default), `prefer-local`, or `replace`.
        #[arg(long, default_value = "merge")]
        strategy: ImportStrategy,

        /// Allow importing a bundle produced on a different CPU architecture or OS.
        #[arg(long)]
        allow_cross_arch: bool,

        /// Validate and preview import counts without modifying SQLite.
        #[arg(long)]
        dry_run: bool,

        /// Path to SQLite state database.
        #[arg(long)]
        state_db: Option<PathBuf>,
    },
}

#[derive(Debug, Args)]
pub struct TraceArgs {
    /// Run ID to export (defaults to the most recent run when omitted).
    pub run_id: Option<i64>,

    /// Explicitly select the most recent run.
    #[arg(long, conflicts_with = "run_id")]
    pub latest: bool,

    /// Write Chrome Trace / Perfetto JSON to this file instead of stdout.
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,

    /// Path to SQLite state database.
    #[arg(long)]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct StatusArgs {
    #[arg(long)]
    pub state_db: Option<PathBuf>,

    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct DoctorArgs {
    #[command(flatten)]
    pub paths: CommonPaths,

    /// Treat Tier 2 recommended checks (cgroups, delegation, PSI, build UIDs) as hard failures.
    #[arg(long)]
    pub strict: bool,

    #[arg(long)]
    pub json: bool,
}

pub async fn run() -> Result<ExitCode> {
    let cli = Cli::parse();
    dispatch(cli).await
}

async fn dispatch(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Commands::Plan(args) => cmd_plan(args).await,
        Commands::Build(args) => cmd_execute(args, ActivateAction::Build, None).await,
        Commands::Switch(args) => {
            cmd_execute(args.build, ActivateAction::Switch, args.target_host).await
        }
        Commands::Test(args) => {
            cmd_execute(args.build, ActivateAction::Test, args.target_host).await
        }
        Commands::Boot(args) => {
            cmd_execute(args.build, ActivateAction::Boot, args.target_host).await
        }
        Commands::Profile { command } => cmd_profile(command),
        Commands::Trace(args) => cmd_trace(args),
        Commands::Status(args) => cmd_status(args),
        Commands::Doctor(args) => cmd_doctor(args).await,
    }
}

fn resolve_db_and_state_dir(state_db: Option<&Path>) -> (PathBuf, PathBuf) {
    match state_db {
        Some(db) => {
            let dir = db
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            (db.to_path_buf(), dir)
        }
        None => (default_db_path(), default_state_dir()),
    }
}

fn interrupted_exit_code(signal_handle: &SignalHandle, cancel: &BuildCancel) -> Option<ExitCode> {
    if let Some(code) = signal_handle.exit_code() {
        return Some(ExitCode::from(code.clamp(1, 255) as u8));
    }
    if cancel.graceful.is_cancelled() || cancel.force.is_cancelled() {
        return Some(ExitCode::from(130));
    }
    None
}

async fn probe_host_capabilities(
    probe: &dyn SystemProbe,
    backend: &dyn NixBackend,
    cancel: BuildCancel,
) -> HostCapabilities {
    let base = probe.host_capabilities().await;
    let daemon = backend
        .probe_daemon_config(cancel)
        .await
        .unwrap_or_default();
    base.with_daemon(daemon)
}

async fn cmd_plan(args: PlanArgs) -> Result<ExitCode> {
    let extra_args = parse_nix_passthrough_args(&args.nix_args)?;
    let policy = PolicyConfig::load(&PolicyOverrides {
        config_path: args.paths.policy.clone(),
        cores: args.cores,
        solo_cores: args.solo_cores,
        max_jobs: args.max_jobs,
        auto_apply_profiles: args.no_auto_profile.then_some(false),
        ..Default::default()
    })?;
    let (db_path, _) = resolve_db_and_state_dir(args.paths.state_db.as_deref());
    let store = Store::open_read_only(&db_path)?;

    let cancel = BuildCancel::new();
    let signal_handle = spawn_signal_listener(cancel.clone())?;

    let backend = RealNixBackend::new();
    let probe = default_probe();
    let caps = probe_host_capabilities(probe.as_ref(), &backend, cancel.child_token()).await;
    policy.validate_for_host(caps.host_threads.max(1))?;

    let top_drv = match backend
        .eval_toplevel(&args.flake_ref, &extra_args, cancel.clone())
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
    let metas = backend.load_derivations(&dry_run.to_build).await?;
    let planned = build_planned_dag(
        &dry_run,
        metas,
        &top_drv,
        &policy,
        &caps,
        store.as_ref(),
        args.retry_failed,
    )?;

    let threads = caps.host_threads.max(1);
    let green_cores = policy.budgets.resolved_green_cores(threads);
    let solo_cores = policy.budgets.resolved_solo_cores(threads);
    let max_jobs = policy.budgets.resolved_max_jobs(&caps);

    let ordered = planned.dag.critical_path_order();
    let exclusive_nodes: Vec<String> = ordered
        .iter()
        .filter(|n| n.is_exclusive())
        .map(|n| n.pkg_key.as_str().to_owned())
        .collect();

    if args.ui == UiMode::Json {
        #[derive(Serialize)]
        struct PlanNodeJson {
            drv_path: String,
            pkg_key: String,
            mode: String,
            mode_source: String,
            accelerator: String,
            quiet_host: bool,
            is_mem_heavy: bool,
            min_cores: u16,
            max_cores: u16,
            est_wall_sec: f64,
            cp_sec: f64,
            state: String,
        }
        #[derive(Serialize)]
        struct PlanJson {
            flake_ref: String,
            top_drv: String,
            host_threads: u16,
            mem_total_bytes: u64,
            green_cores: u16,
            solo_cores: u16,
            max_jobs: u16,
            to_fetch: usize,
            to_build: usize,
            exclusive_nodes: Vec<String>,
            nodes: Vec<PlanNodeJson>,
        }
        let nodes = ordered
            .iter()
            .map(|n| PlanNodeJson {
                drv_path: n.drv_path.as_str().to_owned(),
                pkg_key: n.pkg_key.as_str().to_owned(),
                mode: n.mode.as_str().to_owned(),
                mode_source: n.mode_source.as_str().to_owned(),
                accelerator: n.accelerator.as_str().to_owned(),
                quiet_host: n.quiet_host,
                is_mem_heavy: n.is_mem_heavy,
                min_cores: n.min_cores,
                max_cores: n.max_cores,
                est_wall_sec: n.est_wall_sec,
                cp_sec: n.critical_path_sec,
                state: plan_state_label(&n.state).to_owned(),
            })
            .collect();
        let out = PlanJson {
            flake_ref: args.flake_ref,
            top_drv: top_drv.as_str().to_owned(),
            host_threads: threads,
            mem_total_bytes: caps.mem_total_bytes,
            green_cores,
            solo_cores,
            max_jobs,
            to_fetch: dry_run.to_fetch.len(),
            to_build: dry_run.to_build.len(),
            exclusive_nodes,
            nodes,
        };
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(ExitCode::SUCCESS);
    }

    let stats = planned.dag.stats();
    println!("Target      : {} ({})", args.flake_ref, top_drv);
    println!(
        "Host        : {}T / {} RAM | budgets green={}c solo={}c max_jobs={} | heavy >= {}",
        threads,
        format_bytes(caps.mem_total_bytes),
        green_cores,
        solo_cores,
        max_jobs,
        format_bytes(caps.heavy_mem_threshold_bytes()),
    );
    println!(
        "Dry-run     : {} to fetch, {} to build (pre-failed: {}, pruned: {})",
        dry_run.to_fetch.len(),
        dry_run.to_build.len(),
        stats.failed,
        stats.pruned,
    );
    if !exclusive_nodes.is_empty() {
        println!("Exclusive   : {}", exclusive_nodes.join(", "));
    }

    if ordered.is_empty() {
        println!("Nothing to build locally; target is already realized or substitutable.");
        return Ok(ExitCode::SUCCESS);
    }

    println!();
    println!(
        "{:<28}  {:<26}  {:>7}  {:>9}  {:>9}  {:<10}  DRV",
        "PKG_KEY", "MODE(SRC)[FLAGS]", "CORES", "EST_WALL", "CRIT_PATH", "STATE"
    );
    for node in ordered {
        let badges = collect_build_badges(node.accelerator, node.quiet_host, node.is_mem_heavy);
        let badge_suffix = if badges.is_empty() {
            String::new()
        } else {
            format!("[{}]", badges.join(","))
        };
        let mode_col = format!("{}({}){badge_suffix}", node.mode, node.mode_source);
        let cores_col = if node.min_cores == node.max_cores {
            node.max_cores.to_string()
        } else {
            format!("{}..{}", node.min_cores, node.max_cores)
        };
        println!(
            "{:<28}  {:<26}  {:>7}  {:>9}  {:>9}  {:<10}  {}",
            truncate_chars(node.pkg_key.as_str(), 28),
            truncate_chars(&mode_col, 26),
            cores_col,
            format_duration(node.est_wall_sec),
            format_duration(node.critical_path_sec),
            plan_state_label(&node.state),
            node.drv_path.drv_name(),
        );
    }

    Ok(ExitCode::SUCCESS)
}

async fn cmd_execute(
    args: BuildArgs,
    action: ActivateAction,
    target_host: Option<String>,
) -> Result<ExitCode> {
    let extra_args = parse_nix_passthrough_args(&args.nix_args)?;
    let overrides = PolicyOverrides {
        config_path: args.paths.policy.clone(),
        cores: args.cores,
        solo_cores: args.solo_cores,
        max_jobs: args.max_jobs,
        auto_apply_profiles: args.no_auto_profile.then_some(false),
        ..Default::default()
    };
    let policy = PolicyConfig::load(&overrides)?;
    let (db_path, state_dir) = resolve_db_and_state_dir(args.paths.state_db.as_deref());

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

    let _run_lock = RunLock::acquire(&state_dir, &args.flake_ref)?;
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
        .eval_toplevel(&args.flake_ref, &extra_args, cancel.clone())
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

    let mut sched_cfg = SchedulerConfig::new(policy, &args.flake_ref, action);
    sched_cfg.retry_failed = args.retry_failed;
    sched_cfg.target_host = target_host.clone();
    sched_cfg.gcroot_dir = Some(runtime_dir.clone());
    sched_cfg.logs_dir = Some(state_dir.join("logs"));
    sched_cfg.preprobed_capabilities = Some(startup_caps);
    sched_cfg.extra_args = extra_args.clone();

    let ui = create_ui(args.ui);
    let mut engine = SchedulerEngine::new(sched_cfg, backend.clone(), probe, store, ui);
    let result = engine
        .run(&top_drv, &dry_run, metas, cancel.clone())
        .await?;

    for (pkg, current, observed, conf) in &result.profile_notices {
        eprintln!(
            "pacer: profile notice: {pkg} ran as {current}, empirical profile observed {observed} (conf={conf:.2}); run `pacer profile suggest`"
        );
    }

    if args.ui != UiMode::Json {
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

fn cmd_profile(command: ProfileCommands) -> Result<ExitCode> {
    match command {
        ProfileCommands::Report {
            sort,
            top,
            json,
            paths,
        } => {
            let policy = PolicyConfig::load(&PolicyOverrides {
                config_path: paths.policy,
                ..Default::default()
            })?;
            let (db_path, _) = resolve_db_and_state_dir(paths.state_db.as_deref());
            let profiles = match Store::open_read_only(&db_path)? {
                Some(store) => store.list_all_pkg_profiles()?,
                None => Vec::new(),
            };
            let rendered = format_report(&profiles, &policy, sort, top, json)?;
            print!("{rendered}");
            Ok(ExitCode::SUCCESS)
        }
        ProfileCommands::Inspect {
            pkg_key,
            history,
            paths,
        } => {
            let policy = PolicyConfig::load(&PolicyOverrides {
                config_path: paths.policy,
                ..Default::default()
            })?;
            let (db_path, _) = resolve_db_and_state_dir(paths.state_db.as_deref());
            let key = PkgKey(pkg_key);
            let Some(store) = Store::open_read_only(&db_path)? else {
                bail!("no empirical profile recorded for package key `{key}`");
            };
            let Some(profile) = store.get_pkg_profile(&key)? else {
                bail!("no empirical profile recorded for package key `{key}`");
            };
            let samples = store.list_samples_for_pkg(&key, 24)?;
            print!("{}", format_inspect(&profile, &samples, &policy, history));
            Ok(ExitCode::SUCCESS)
        }
        ProfileCommands::Suggest {
            format,
            min_confidence,
            paths,
        } => {
            let policy = PolicyConfig::load(&PolicyOverrides {
                config_path: paths.policy,
                ..Default::default()
            })?;
            let (db_path, _) = resolve_db_and_state_dir(paths.state_db.as_deref());
            let profiles = match Store::open_read_only(&db_path)? {
                Some(store) => store.list_all_pkg_profiles()?,
                None => Vec::new(),
            };
            let result = compute_suggestions(&profiles, &policy, min_confidence);
            print!("{}", format_suggest(&result, format)?);
            Ok(ExitCode::SUCCESS)
        }
        ProfileCommands::Reset {
            pkg_key,
            stale_days,
            all,
            state_db,
        } => {
            let selected = usize::from(pkg_key.is_some())
                + usize::from(stale_days.is_some())
                + usize::from(all);
            if selected != 1 {
                bail!("specify exactly one of <pkg_key>, --stale-days <N>, or --all");
            }

            let (db_path, _) = resolve_db_and_state_dir(state_db.as_deref());
            let mut store = Store::open(&db_path)?;
            if all {
                let removed = store.reset_all_profiles()?;
                println!(
                    "Reset all profiles ({removed} profile(s) and all build samples cleared)."
                );
            } else if let Some(days) = stale_days {
                let (profiles, samples) = store.reset_stale_profiles(days, unix_now_secs())?;
                println!(
                    "Deleted {profiles} profile(s) and {samples} sample(s) older than {days} day(s)."
                );
            } else if let Some(raw_key) = pkg_key {
                let key = PkgKey(raw_key);
                let deleted_profile = store.delete_pkg_profile(&key)?;
                let deleted_samples = store.delete_samples_for_pkg(&key)?;
                if deleted_profile || deleted_samples > 0 {
                    println!(
                        "Reset profile `{key}` (profile_removed={deleted_profile}, samples_removed={deleted_samples})."
                    );
                } else {
                    println!("No profile or samples found for `{key}`.");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        ProfileCommands::Export {
            output,
            pkg,
            state_db,
        } => {
            let (db_path, _) = resolve_db_and_state_dir(state_db.as_deref());
            let now = unix_now_secs();
            let bundle = match Store::open_read_only(&db_path)? {
                Some(store) => export_profile_bundle(&store, &pkg, PACER_VERSION, now)?,
                None => {
                    let empty = Store::open_in_memory()?;
                    export_profile_bundle(&empty, &pkg, PACER_VERSION, now)?
                }
            };
            let rendered = serde_json::to_string_pretty(&bundle)?;
            if let Some(out_path) = output {
                if let Some(parent) = out_path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!(
                            "failed to create parent directory for {}",
                            out_path.display()
                        )
                    })?;
                }
                std::fs::write(&out_path, format!("{rendered}\n")).with_context(|| {
                    format!("failed to write profile bundle to {}", out_path.display())
                })?;
                eprintln!(
                    "Exported {} profile(s) and {} sample(s) to {}",
                    bundle.profiles.len(),
                    bundle.samples.len(),
                    out_path.display()
                );
            } else {
                println!("{rendered}");
            }
            Ok(ExitCode::SUCCESS)
        }
        ProfileCommands::Import {
            path,
            strategy,
            allow_cross_arch,
            dry_run,
            state_db,
        } => {
            let raw = if path == Path::new("-") {
                let mut buf = String::new();
                std::io::stdin()
                    .read_to_string(&mut buf)
                    .context("failed to read profile bundle from stdin")?;
                buf
            } else {
                std::fs::read_to_string(&path).with_context(|| {
                    format!("failed to read profile bundle from {}", path.display())
                })?
            };
            let bundle: ProfileBundle = serde_json::from_str(&raw).with_context(|| {
                format!(
                    "failed to parse profile bundle JSON from {}",
                    path.display()
                )
            })?;
            let (db_path, _) = resolve_db_and_state_dir(state_db.as_deref());
            let opts = ImportOptions::for_current_host(
                strategy,
                allow_cross_arch,
                dry_run,
                host_thread_count(),
                unix_now_secs(),
            );
            let summary = if dry_run {
                let store = Store::open_read_only(&db_path)?;
                preview_profile_import(store.as_ref(), &bundle, &opts)?
            } else {
                let mut store = Store::open(&db_path)?;
                import_profile_bundle(&mut store, &bundle, &opts)?
            };
            print!("{}", format_import_summary(&summary, strategy));
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn cmd_trace(args: TraceArgs) -> Result<ExitCode> {
    let (db_path, _) = resolve_db_and_state_dir(args.state_db.as_deref());
    let Some(store) = Store::open_read_only(&db_path)? else {
        bail!(
            "state database {} does not exist yet; run a build first",
            db_path.display()
        );
    };

    let run = match args.run_id {
        Some(id) => store
            .get_run(id)?
            .with_context(|| format!("run #{id} not found in {}", db_path.display()))?,
        None => store
            .get_latest_run()?
            .with_context(|| format!("no runs recorded in {}", db_path.display()))?,
    };

    let samples = store.list_samples_for_run(run.run_id)?;
    let telemetry = store.list_telemetry_for_run(run.run_id)?;
    let trace_json = format_trace_json(&run, &samples, &telemetry)?;

    if let Some(out_path) = args.output {
        if let Some(parent) = out_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create parent directory for {}",
                    out_path.display()
                )
            })?;
        }
        std::fs::write(&out_path, format!("{trace_json}\n"))
            .with_context(|| format!("failed to write trace JSON to {}", out_path.display()))?;
        eprintln!(
            "Wrote Perfetto/Chrome trace for run #{} ({} build(s), {} telemetry sample(s)) to {}",
            run.run_id,
            samples.len(),
            telemetry.len(),
            out_path.display()
        );
    } else {
        println!("{trace_json}");
    }

    Ok(ExitCode::SUCCESS)
}

fn cmd_status(args: StatusArgs) -> Result<ExitCode> {
    let (db_path, state_dir) = resolve_db_and_state_dir(args.state_db.as_deref());
    let lock_probe = RunLock::inspect(&state_dir)?;
    let (recent_runs, perm_failed_count, profiles_count) = match Store::open_read_only(&db_path)? {
        Some(store) => (
            store.list_recent_runs(10)?,
            store
                .list_drv_states_by_status(DrvStateStatus::FailedPermanent)?
                .len(),
            store.list_all_pkg_profiles()?.len(),
        ),
        None => (Vec::new(), 0, 0),
    };

    if args.json {
        #[derive(Serialize)]
        struct StatusJson {
            version: &'static str,
            db_path: String,
            active: bool,
            active_lock: Option<LockInfo>,
            profiled_packages: usize,
            permanent_failures: usize,
            recent_runs: Vec<crate::types::RunRecord>,
        }
        let (active, active_lock) = match lock_probe {
            LockProbe::Idle => (false, None),
            LockProbe::Active(info) => (true, info),
        };
        let payload = StatusJson {
            version: PACER_VERSION,
            db_path: db_path.display().to_string(),
            active,
            active_lock,
            profiled_packages: profiles_count,
            permanent_failures: perm_failed_count,
            recent_runs,
        };
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(ExitCode::SUCCESS);
    }

    println!("State DB          : {}", db_path.display());
    match lock_probe {
        LockProbe::Active(Some(info)) => println!(
            "Active Run        : pid {} building {:?} (started_at {})",
            info.pid, info.flake_ref, info.started_at
        ),
        LockProbe::Active(None) => {
            println!("Active Run        : active (lock held, metadata initializing)")
        }
        LockProbe::Idle => println!("Active Run        : idle (no active run lock)"),
    }
    println!("Profiled Packages : {profiles_count}");
    println!("Permanent Fails   : {perm_failed_count}");

    if recent_runs.is_empty() {
        println!("\nNo runs recorded yet.");
    } else {
        println!("\nRecent Runs:");
        println!(
            "  {:>5}  {:<8}  {:<18}  {:<24}  TARGET",
            "ID", "ACTION", "OUTCOME", "FLAKE_REF"
        );
        for run in &recent_runs {
            println!(
                "  {:>5}  {:<8}  {:<18}  {:<24}  {}",
                run.run_id,
                run.action,
                run.outcome,
                truncate_chars(&run.flake_ref, 24),
                run.target_host.as_deref().unwrap_or("local"),
            );
        }
    }

    Ok(ExitCode::SUCCESS)
}

#[derive(Clone, Debug, Serialize)]
struct DoctorCheck {
    tier: &'static str,
    name: &'static str,
    status: &'static str,
    detail: String,
    fix_hint: Option<String>,
}

async fn cmd_doctor(args: DoctorArgs) -> Result<ExitCode> {
    let diag: ProbeDiagnostics = tokio::task::spawn_blocking(probe_diagnostics)
        .await
        .context("probe diagnostics task panicked")?;
    let host_threads = diag.host_threads.max(1);

    let backend = RealNixBackend::new();
    let nix_version_res = query_nix_version().await;
    let trust_res = backend.check_trusted_user().await;
    let daemon_cfg_result = backend.probe_daemon_config(BuildCancel::new()).await;
    let daemon_cfg = daemon_cfg_result.as_ref().ok().cloned().unwrap_or_default();

    let policy_display = args
        .paths
        .policy
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| DEFAULT_POLICY_PATH.to_owned());
    let loaded_policy = PolicyConfig::load(&PolicyOverrides {
        config_path: args.paths.policy.clone(),
        ..Default::default()
    })
    .and_then(|cfg| {
        cfg.validate_for_host(host_threads)?;
        PolicyMatcher::new(&cfg)?;
        Ok(cfg)
    });
    let (db_path, _) = resolve_db_and_state_dir(args.paths.state_db.as_deref());

    let caps = HostCapabilities {
        host_threads,
        mem_total_bytes: diag.mem_total_bytes,
        swap_kind: diag.swap_info.kind(),
        zfs_present: diag.zfs_arcstats_readable,
        psi_mem_io_available: diag.psi_memory_readable && diag.psi_io_readable,
        psi_cpu_available: diag.psi_cpu_readable,
        dedicated_build_slice: diag.dedicated_build_slice,
        cgroup_attribution_available: diag.cgroup_delegation_ok,
        daemon: daemon_cfg.clone(),
    };

    let mut checks = Vec::new();
    collect_required_doctor_checks(
        &mut checks,
        &diag,
        host_threads,
        &nix_version_res,
        &trust_res,
        &policy_display,
        &loaded_policy,
        &db_path,
    );
    collect_recommended_doctor_checks(
        &mut checks,
        &diag,
        &nix_version_res,
        &trust_res,
        &daemon_cfg_result,
        &daemon_cfg,
        loaded_policy.as_ref().ok(),
        &caps,
    );
    collect_optional_doctor_checks(
        &mut checks,
        &diag,
        host_threads,
        loaded_policy.as_ref().ok(),
        &caps,
    );

    let tier1_fail = checks
        .iter()
        .any(|c| c.tier == "required" && c.status == "fail");
    let tier2_warn = checks
        .iter()
        .any(|c| c.tier == "recommended" && matches!(c.status, "warn" | "fail"));
    let doctor_ok = !tier1_fail && !(args.strict && tier2_warn);

    if args.json {
        #[derive(Serialize)]
        struct DoctorJson {
            version: &'static str,
            ok: bool,
            strict: bool,
            checks: Vec<DoctorCheck>,
            probe_warnings: Vec<String>,
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&DoctorJson {
                version: PACER_VERSION,
                ok: doctor_ok,
                strict: args.strict,
                checks,
                probe_warnings: diag.warnings,
            })?
        );
    } else {
        for (tier_key, header) in [
            ("required", "Tier 1: Required"),
            ("recommended", "Tier 2: Recommended (--strict)"),
            ("optional", "Tier 3: Optional / Host Capabilities"),
        ] {
            let group: Vec<&DoctorCheck> = checks.iter().filter(|c| c.tier == tier_key).collect();
            if group.is_empty() {
                continue;
            }
            println!("{header}");
            for c in group {
                let badge = match c.status {
                    "ok" => "OK  ",
                    "warn" => "WARN",
                    "fail" => "FAIL",
                    "skip" => "SKIP",
                    _ => "INFO",
                };
                println!("  [{badge}] {:<22} {}", c.name, c.detail);
                if let Some(hint) = &c.fix_hint {
                    println!("         hint: {hint}");
                }
            }
        }
    }

    if doctor_ok {
        Ok(ExitCode::SUCCESS)
    } else {
        Ok(ExitCode::FAILURE)
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_required_doctor_checks(
    checks: &mut Vec<DoctorCheck>,
    diag: &ProbeDiagnostics,
    host_threads: u16,
    nix_version_res: &Result<(String, Option<(u32, u32)>)>,
    trust_res: &Result<TrustStatus>,
    policy_display: &str,
    loaded_policy: &std::result::Result<PolicyConfig, crate::config::policy::ConfigError>,
    db_path: &Path,
) {
    match nix_version_res {
        Ok((raw, _)) => checks.push(DoctorCheck {
            tier: "required",
            name: "nix_binary",
            status: "ok",
            detail: raw.clone(),
            fix_hint: None,
        }),
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "nix_binary",
            status: "fail",
            detail: format!("failed to execute `nix --version`: {err}"),
            fix_hint: Some("Ensure `nix` is installed and on PATH.".to_owned()),
        }),
    }

    match trust_res {
        Ok(TrustStatus::Trusted) => checks.push(DoctorCheck {
            tier: "required",
            name: "trusted_user",
            status: "ok",
            detail: "current user is trusted by nix-daemon".to_owned(),
            fix_hint: None,
        }),
        Ok(TrustStatus::Untrusted { user, detail }) => checks.push(DoctorCheck {
            tier: "required",
            name: "trusted_user",
            status: "fail",
            detail: format!("user {user:?} is untrusted ({detail})"),
            fix_hint: Some(
                "Set `nix.settings.trusted-users = [ \"root\" \"@wheel\" ];` in NixOS configuration."
                    .to_owned(),
            ),
        }),
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "trusted_user",
            status: "fail",
            detail: format!("check error: {err}"),
            fix_hint: Some("Verify `nix-daemon` is running and reachable.".to_owned()),
        }),
        Ok(TrustStatus::Unknown(_)) => {}
    }

    match loaded_policy {
        Ok(cfg) => {
            let exists = Path::new(policy_display).exists();
            checks.push(DoctorCheck {
                tier: "required",
                name: "policy_config",
                status: "ok",
                detail: if exists {
                    format!(
                        "{policy_display} valid for {host_threads}T host ({} rule(s), autoApplyProfiles={})",
                        cfg.rules.len(),
                        cfg.auto_apply_profiles
                    )
                } else {
                    format!(
                        "{policy_display} not present (using hardware auto defaults, autoApplyProfiles={})",
                        cfg.auto_apply_profiles
                    )
                },
                fix_hint: None,
            });
        }
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "policy_config",
            status: "fail",
            detail: format!("{policy_display}: {err}"),
            fix_hint: Some(
                "Fix invalid JSON, regex, XOR fields, or CoreSpec bounds in policy.json / `programs.pacer`."
                    .to_owned(),
            ),
        }),
    }

    match Store::open_read_only(db_path).and_then(|opt| match opt {
        Some(s) => Ok(Some((
            s.schema_version()?,
            s.list_all_pkg_profiles()?.len(),
        ))),
        None => Ok(None),
    }) {
        Ok(Some((schema_ver, profile_count))) => checks.push(DoctorCheck {
            tier: "required",
            name: "sqlite_store",
            status: "ok",
            detail: format!(
                "{} healthy (schema v{schema_ver}, {profile_count} profile(s))",
                db_path.display()
            ),
            fix_hint: None,
        }),
        Ok(None) => {
            let parent_ok = db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .is_none_or(|p| !p.exists() || p.is_dir());
            checks.push(DoctorCheck {
                tier: "required",
                name: "sqlite_store",
                status: if parent_ok { "ok" } else { "fail" },
                detail: if parent_ok {
                    format!(
                        "{} not created yet (will initialize on first build)",
                        db_path.display()
                    )
                } else {
                    format!("{} parent path is not a directory", db_path.display())
                },
                fix_hint: (!parent_ok)
                    .then(|| "Fix state DB parent path or pass `--state-db`.".to_owned()),
            });
        }
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "sqlite_store",
            status: "fail",
            detail: format!("{}: {err}", db_path.display()),
            fix_hint: Some("Verify directory permissions or remove corrupt state DB.".to_owned()),
        }),
    }

    if diag.platform == "linux" {
        checks.push(DoctorCheck {
            tier: "required",
            name: "cgroup_v2_mount",
            status: if diag.cgroup_v2_mounted { "ok" } else { "fail" },
            detail: if diag.cgroup_v2_mounted {
                "/sys/fs/cgroup unified cgroup v2 hierarchy mounted".to_owned()
            } else {
                "/sys/fs/cgroup/cgroup.controllers not found".to_owned()
            },
            fix_hint: (!diag.cgroup_v2_mounted)
                .then(|| "Boot with unified cgroup v2 hierarchy enabled.".to_owned()),
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_recommended_doctor_checks(
    checks: &mut Vec<DoctorCheck>,
    diag: &ProbeDiagnostics,
    nix_version_res: &Result<(String, Option<(u32, u32)>)>,
    trust_res: &Result<TrustStatus>,
    daemon_cfg_result: &Result<DaemonConfig>,
    daemon_cfg: &DaemonConfig,
    policy: Option<&PolicyConfig>,
    caps: &HostCapabilities,
) {
    if let Ok((raw, parsed)) = nix_version_res {
        match parsed {
            Some((major, minor)) if (*major, *minor) >= (MIN_NIX_MAJOR, MIN_NIX_MINOR) => {
                checks.push(DoctorCheck {
                    tier: "recommended",
                    name: "nix_version",
                    status: "ok",
                    detail: format!("{raw} (>= {MIN_NIX_MAJOR}.{MIN_NIX_MINOR})"),
                    fix_hint: None,
                });
            }
            Some(_) => checks.push(DoctorCheck {
                tier: "recommended",
                name: "nix_version",
                status: "warn",
                detail: format!("{raw} (< {MIN_NIX_MAJOR}.{MIN_NIX_MINOR}; solo-only profiling)"),
                fix_hint: Some(
                    "Upgrade Nix to >= 2.36 for per-derivation `nix-build@<hash>-<uid>` cgroups."
                        .to_owned(),
                ),
            }),
            None => checks.push(DoctorCheck {
                tier: "recommended",
                name: "nix_version",
                status: "warn",
                detail: format!("could not parse Nix version from {raw:?}"),
                fix_hint: None,
            }),
        }
    }

    if let Ok(TrustStatus::Unknown(reason)) = trust_res {
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "trusted_user",
            status: "warn",
            detail: reason.clone(),
            fix_hint: None,
        });
    }

    if diag.platform == "linux" {
        checks.push(use_cgroups_check(daemon_cfg_result, daemon_cfg));

        let delegation_detail = if diag.subtree_has_all_controllers {
            format!(
                "root={} subtree_control=[{}]",
                diag.daemon_cgroup_root
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "-".into()),
                diag.cgroup_subtree_control.join(" ")
            )
        } else if diag.daemon_idle_socket_ready {
            format!(
                "idle socket-activated nix-daemon ready (delegate={}, accounting={}, controllers=[{}])",
                diag.daemon_delegate,
                diag.daemon_accounting_ok,
                diag.cgroup_controllers.join(" ")
            )
        } else if diag.cgroup_delegation_ok {
            format!(
                "delegated; subtree_control activates on first build (root={}, controllers=[{}])",
                diag.daemon_cgroup_root
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "-".into()),
                diag.cgroup_controllers.join(" ")
            )
        } else {
            format!(
                "mounted={} delegate={} accounting={} root={:?} controllers=[{}] subtree_control=[{}]",
                diag.cgroup_v2_mounted,
                diag.daemon_delegate,
                diag.daemon_accounting_ok,
                diag.daemon_cgroup_root,
                diag.cgroup_controllers.join(" "),
                diag.cgroup_subtree_control.join(" ")
            )
        };
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "cgroup_v2_delegation",
            status: if diag.cgroup_delegation_ok {
                "ok"
            } else {
                "warn"
            },
            detail: delegation_detail,
            fix_hint: (!diag.cgroup_delegation_ok).then(|| {
                "Set `systemd.services.nix-daemon.serviceConfig = { Delegate = true; CPUAccounting = true; MemoryAccounting = true; IOAccounting = true; TasksAccounting = true; };`.".to_owned()
            }),
        });

        let psi_ok = diag.psi_memory_readable && diag.psi_io_readable;
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "psi_pressure",
            status: if psi_ok { "ok" } else { "warn" },
            detail: if psi_ok {
                "/proc/pressure/memory and /proc/pressure/io readable".to_owned()
            } else {
                format!(
                    "memory={} io={}",
                    diag.psi_memory_readable, diag.psi_io_readable
                )
            },
            fix_hint: (!psi_ok)
                .then(|| "Ensure Linux PSI (`CONFIG_PSI=y`, `psi=1`) is enabled.".to_owned()),
        });
    }

    checks.push(build_users_check(daemon_cfg, policy, caps));

    if daemon_cfg.has_remote_builders {
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "remote_builders",
            status: "info",
            detail: "nix-daemon configures remote builders; pacer forces `--option builders \"\"` on workers for local pacing".to_owned(),
            fix_hint: None,
        });
    }
}

fn use_cgroups_check(
    daemon_cfg_result: &Result<DaemonConfig>,
    daemon_cfg: &DaemonConfig,
) -> DoctorCheck {
    if let Err(err) = daemon_cfg_result {
        return DoctorCheck {
            tier: "recommended",
            name: "use_cgroups",
            status: "warn",
            detail: format!("failed to query nix config: {err}"),
            fix_hint: Some(
                "Enable `nix.settings.experimental-features = [ \"cgroups\" ];` and `nix.settings.use-cgroups = true;`."
                    .to_owned(),
            ),
        };
    }

    match daemon_cfg.effective_use_cgroups() {
        Some(true) => DoctorCheck {
            tier: "recommended",
            name: "use_cgroups",
            status: "ok",
            detail: "nix-daemon `use-cgroups = true` (`cgroups` experimental feature active)"
                .to_owned(),
            fix_hint: None,
        },
        Some(false)
            if daemon_cfg.use_cgroups == Some(true)
                && daemon_cfg.cgroups_experimental_enabled == Some(false) =>
        {
            DoctorCheck {
                tier: "recommended",
                name: "use_cgroups",
                status: "warn",
                detail: "nix-daemon has `use-cgroups = true`, but `cgroups` is absent from `experimental-features` (inert)".to_owned(),
                fix_hint: Some(
                    "Add `\"cgroups\"` to `nix.settings.experimental-features` in NixOS configuration."
                        .to_owned(),
                ),
            }
        }
        Some(false) => DoctorCheck {
            tier: "recommended",
            name: "use_cgroups",
            status: "warn",
            detail: "nix-daemon `use-cgroups = false`".to_owned(),
            fix_hint: Some(
                "Enable `nix.settings.experimental-features = [ \"cgroups\" ];` and `nix.settings.use-cgroups = true;`."
                    .to_owned(),
            ),
        },
        None => DoctorCheck {
            tier: "recommended",
            name: "use_cgroups",
            status: "warn",
            detail: "nix-daemon `use-cgroups` status could not be determined".to_owned(),
            fix_hint: Some(
                "Enable `nix.settings.experimental-features = [ \"cgroups\" ];` and `nix.settings.use-cgroups = true;`."
                    .to_owned(),
            ),
        },
    }
}

fn collect_optional_doctor_checks(
    checks: &mut Vec<DoctorCheck>,
    diag: &ProbeDiagnostics,
    host_threads: u16,
    policy: Option<&PolicyConfig>,
    caps: &HostCapabilities,
) {
    if diag.platform == "linux" {
        checks.push(DoctorCheck {
            tier: "optional",
            name: "nix_build_slice",
            status: if diag.dedicated_build_slice {
                "ok"
            } else {
                "info"
            },
            detail: if diag.dedicated_build_slice {
                format!(
                    "dedicated build slice active ({})",
                    diag.daemon_slice.as_deref().unwrap_or("nix-build.slice")
                )
            } else {
                format!(
                    "nix-daemon runs in {} (optional dedicated nix-build.slice improves OS isolation)",
                    diag.daemon_slice.as_deref().unwrap_or("system.slice")
                )
            },
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "zfs_arcstats",
            status: if diag.zfs_arcstats_readable {
                "ok"
            } else {
                "skip"
            },
            detail: if diag.zfs_arcstats_readable {
                "/proc/spl/kstat/zfs/arcstats readable".to_owned()
            } else {
                "not present (non-ZFS host)".to_owned()
            },
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "swap_topology",
            status: "info",
            detail: format_swap_topology(&diag.swap_info),
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "psi_cpu",
            status: if diag.psi_cpu_readable { "ok" } else { "info" },
            detail: if diag.psi_cpu_readable {
                "/proc/pressure/cpu readable (used by quietGate)".to_owned()
            } else {
                "/proc/pressure/cpu unavailable (quietGate uses /proc/stat + loadavg)".to_owned()
            },
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "kernel_oom_journal",
            status: if diag.journalctl_kernel_readable {
                "ok"
            } else {
                "info"
            },
            detail: if diag.journalctl_kernel_readable {
                "`journalctl -k -n 1` readable for fallback task_memcg OOM attribution".to_owned()
            } else {
                "`journalctl -k` not readable (relying on cgroup memory.events and log signatures)"
                    .to_owned()
            },
            fix_hint: None,
        });
    } else {
        checks.push(DoctorCheck {
            tier: "optional",
            name: "platform_probe",
            status: "info",
            detail: format!(
                "platform={} (Linux cgroup v2/PSI/ARC telemetry uses stub probe)",
                diag.platform
            ),
            fix_hint: None,
        });
    }

    let avail_par = std::thread::available_parallelism()
        .map(|n| n.get().min(usize::from(u16::MAX)) as u16)
        .unwrap_or(host_threads);
    let cpu_detail = if host_threads != avail_par {
        format!(
            "{host_threads} effective build threads (cpuset-constrained from {avail_par} online CPUs)"
        )
    } else {
        format!("{host_threads} effective build threads (matches {avail_par} online CPUs)")
    };
    checks.push(DoctorCheck {
        tier: "optional",
        name: "effective_cpus",
        status: "info",
        detail: cpu_detail,
        fix_hint: None,
    });

    if let Ok(cfg) = policy.ok_or(()) {
        let green = cfg.budgets.resolved_green_cores(host_threads);
        let solo = cfg.budgets.resolved_solo_cores(host_threads);
        let yellow = cfg.budgets.resolved_yellow_cores(host_threads);
        let jobs = cfg.budgets.resolved_max_jobs(caps);
        let reserve = MemInfo {
            mem_total_bytes: caps.mem_total_bytes,
            ..Default::default()
        }
        .reserve_bytes();
        checks.push(DoctorCheck {
            tier: "optional",
            name: "resolved_budgets",
            status: "info",
            detail: format!(
                "{}T / {} RAM -> green={}c solo={}c yellow={}c max_jobs={} | reserve={} | heavy>={}",
                host_threads,
                format_bytes(caps.mem_total_bytes),
                green,
                solo,
                yellow,
                jobs,
                format_bytes(reserve),
                format_bytes(caps.heavy_mem_threshold_bytes()),
            ),
            fix_hint: None,
        });
    }
}

fn build_users_check(
    daemon: &DaemonConfig,
    policy: Option<&PolicyConfig>,
    caps: &HostCapabilities,
) -> DoctorCheck {
    if daemon.auto_allocate_uids {
        return DoctorCheck {
            tier: "recommended",
            name: "nix_build_users",
            status: "ok",
            detail: "auto-allocate-uids enabled (no static build-user cap)".to_owned(),
            fix_hint: None,
        };
    }
    if matches!(
        daemon.build_users_group.as_deref(),
        Some(group) if group.trim().is_empty()
    ) {
        return DoctorCheck {
            tier: "recommended",
            name: "nix_build_users",
            status: "ok",
            detail: "single-user store (`build-users-group` empty)".to_owned(),
            fix_hint: None,
        };
    }
    if let Some(count) = daemon.static_build_users {
        let group = daemon.build_users_group.as_deref().unwrap_or("nixbld");
        let requested_explicit = policy.and_then(|p| p.budgets.max_concurrent_jobs);
        let auto_jobs = policy
            .map(|p| p.budgets.resolved_max_jobs(caps))
            .unwrap_or(count);
        if let Some(req) = requested_explicit
            && req > count
        {
            return DoctorCheck {
                tier: "recommended",
                name: "nix_build_users",
                status: "warn",
                detail: format!(
                    "{count} static build users in `{group}` < configured maxConcurrentJobs={req} (clamped to {count})"
                ),
                fix_hint: Some(
                    "Increase `nix.nrBuildUsers` or enable `nix.settings.auto-allocate-uids = true;`."
                        .to_owned(),
                ),
            };
        }
        return DoctorCheck {
            tier: "recommended",
            name: "nix_build_users",
            status: "ok",
            detail: format!(
                "{count} static build users in `{group}` (effective max_jobs={auto_jobs})"
            ),
            fix_hint: None,
        };
    }
    DoctorCheck {
        tier: "recommended",
        name: "nix_build_users",
        status: "warn",
        detail: "could not determine static build-user count from nix-daemon config / /etc/group"
            .to_owned(),
        fix_hint: Some(
            "Verify `nix.settings.build-users-group` or enable `auto-allocate-uids`.".to_owned(),
        ),
    }
}

fn format_swap_topology(swap: &SwapInfo) -> String {
    let zswap_tag = if swap.zswap_enabled { " + zswap" } else { "" };
    match swap.kind() {
        SwapKind::None => format!("none (swapless{zswap_tag})"),
        SwapKind::DiskOnly => format!(
            "disk_only: {} disk ({} used){zswap_tag}",
            format_bytes(swap.disk_total_bytes),
            format_bytes(swap.disk_used_bytes),
        ),
        SwapKind::ZramOnly => format!(
            "zram_only: {} zram ({} used, {} RAM; excluded from disk swap headroom){zswap_tag}",
            format_bytes(swap.zram_total_bytes),
            format_bytes(swap.zram_used_bytes),
            format_bytes(swap.zram_mem_used_bytes),
        ),
        SwapKind::Hybrid => format!(
            "hybrid: {} disk + {} zram ({} RAM){zswap_tag}",
            format_bytes(swap.disk_total_bytes),
            format_bytes(swap.zram_total_bytes),
            format_bytes(swap.zram_mem_used_bytes),
        ),
    }
}

pub fn format_run_summary(
    result: &crate::scheduler::engine::SchedulerResult,
    cached_count: usize,
) -> String {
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

fn append_failure_details(out: &mut String, result: &crate::scheduler::engine::SchedulerResult) {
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

fn print_failure_summary(result: &crate::scheduler::engine::SchedulerResult) {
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

fn plan_state_label(state: &NodeState) -> &'static str {
    match state {
        NodeState::Pending { .. } => "pending",
        NodeState::Ready => "ready",
        NodeState::Running(_) => "running",
        NodeState::RetryWait { .. } => "retry-wait",
        NodeState::Realized(_) => "realized",
        NodeState::FailedPermanent(_) => "failed",
        NodeState::Pruned { .. } => "pruned",
    }
}

async fn query_nix_version() -> Result<(String, Option<(u32, u32)>)> {
    let out = Command::new("nix")
        .arg("--version")
        .output()
        .await
        .context("failed to execute `nix --version`")?;
    if !out.status.success() {
        bail!("`nix --version` exited with {}", out.status);
    }
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let parsed = parse_nix_major_minor(&raw);
    Ok((raw, parsed))
}

pub fn parse_nix_major_minor(raw: &str) -> Option<(u32, u32)> {
    for token in raw.split_whitespace() {
        let mut parts = token.split('.');
        let (Some(maj), Some(min_raw)) = (parts.next(), parts.next()) else {
            continue;
        };
        let min_digits: String = min_raw.chars().take_while(|c| c.is_ascii_digit()).collect();
        if min_digits.is_empty() {
            continue;
        }
        if let (Ok(major), Ok(minor)) = (maj.parse::<u32>(), min_digits.parse::<u32>()) {
            return Some((major, minor));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nix_version_strings_including_prereleases() {
        assert_eq!(parse_nix_major_minor("nix (Nix) 2.36.1"), Some((2, 36)));
        assert_eq!(parse_nix_major_minor("nix (Nix) 2.35.6"), Some((2, 35)));
        assert_eq!(
            parse_nix_major_minor("nix (Nix) 2.36pre20261101_abcdef"),
            Some((2, 36))
        );
        assert_eq!(
            parse_nix_major_minor("nix (Lix, like Nix) 2.93.0"),
            Some((2, 93))
        );
        assert_eq!(parse_nix_major_minor("unknown"), None);
    }

    #[test]
    fn clap_parses_all_subcommands_core_spec_and_passthrough_args() {
        let cli = Cli::try_parse_from([
            "pacer",
            "plan",
            ".#my-host",
            "--ui",
            "json",
            "--",
            "--impure",
            "--show-trace",
        ])
        .unwrap();
        match cli.command {
            Commands::Plan(p) => assert_eq!(p.nix_args, vec!["--impure", "--show-trace"]),
            _ => panic!("expected plan"),
        }

        let cli = Cli::try_parse_from([
            "pacer",
            "switch",
            ".#remote-host",
            "--target-host",
            "user@remote-host",
            "--cores",
            "75%",
            "--solo-cores",
            "100%",
            "-j",
            "4",
            "--no-auto-profile",
            "--",
            "--offline",
        ])
        .unwrap();
        match cli.command {
            Commands::Switch(s) => {
                assert_eq!(s.build.cores, Some(CoreSpec::Percent(75.0)));
                assert_eq!(s.build.solo_cores, Some(CoreSpec::Percent(100.0)));
                assert_eq!(s.build.max_jobs, Some(4));
                assert_eq!(s.build.nix_args, vec!["--offline"]);
            }
            _ => panic!("expected switch"),
        }

        let cli = Cli::try_parse_from([
            "pacer",
            "profile",
            "suggest",
            "--format",
            "nix",
            "--min-confidence",
            "0.7",
        ])
        .unwrap();
        assert!(matches!(cli.command, Commands::Profile { .. }));

        let cli = Cli::try_parse_from(["pacer", "doctor", "--strict", "--json"]).unwrap();
        match cli.command {
            Commands::Doctor(d) => {
                assert!(d.strict);
                assert!(d.json);
            }
            _ => panic!("expected doctor"),
        }

        let cli = Cli::try_parse_from(["pacer", "status"]).unwrap();
        assert!(matches!(cli.command, Commands::Status(_)));

        let cli = Cli::try_parse_from([
            "pacer",
            "plan",
            ".#my-host",
            "--cores",
            "50%",
            "--solo-cores",
            "100%",
            "-j",
            "4",
            "--no-auto-profile",
        ])
        .unwrap();
        match cli.command {
            Commands::Plan(p) => {
                assert_eq!(p.cores, Some(CoreSpec::Percent(50.0)));
                assert_eq!(p.solo_cores, Some(CoreSpec::Percent(100.0)));
                assert_eq!(p.max_jobs, Some(4));
                assert!(p.no_auto_profile);
            }
            _ => panic!("expected plan"),
        }

        let cli = Cli::try_parse_from(["pacer", "trace"]).unwrap();
        match cli.command {
            Commands::Trace(t) => {
                assert_eq!(t.run_id, None);
                assert!(!t.latest);
                assert_eq!(t.output, None);
            }
            _ => panic!("expected trace"),
        }

        let cli = Cli::try_parse_from(["pacer", "trace", "42", "-o", "run42.json"]).unwrap();
        match cli.command {
            Commands::Trace(t) => {
                assert_eq!(t.run_id, Some(42));
                assert_eq!(t.output, Some(PathBuf::from("run42.json")));
            }
            _ => panic!("expected trace"),
        }
        assert!(Cli::try_parse_from(["pacer", "trace", "42", "--latest"]).is_err());

        let cli = Cli::try_parse_from([
            "pacer",
            "profile",
            "export",
            "-o",
            "fleet.json",
            "--pkg",
            "python3-*",
            "--pkg",
            "*+cuda",
        ])
        .unwrap();
        match cli.command {
            Commands::Profile {
                command: ProfileCommands::Export { output, pkg, .. },
            } => {
                assert_eq!(output, Some(PathBuf::from("fleet.json")));
                assert_eq!(pkg, vec!["python3-*", "*+cuda"]);
            }
            _ => panic!("expected profile export"),
        }

        let cli = Cli::try_parse_from([
            "pacer",
            "profile",
            "import",
            "fleet.json",
            "--strategy",
            "prefer-local",
            "--allow-cross-arch",
            "--dry-run",
        ])
        .unwrap();
        match cli.command {
            Commands::Profile {
                command:
                    ProfileCommands::Import {
                        path,
                        strategy,
                        allow_cross_arch,
                        dry_run,
                        ..
                    },
            } => {
                assert_eq!(path, PathBuf::from("fleet.json"));
                assert_eq!(strategy, ImportStrategy::PreferLocal);
                assert!(allow_cross_arch);
                assert!(dry_run);
            }
            _ => panic!("expected profile import"),
        }

        use clap::CommandFactory as _;
        assert_eq!(Cli::command().get_version(), Some(PACER_VERSION));
    }

    #[test]
    fn format_run_summary_includes_run_id_counts_rankings_trace_hint_and_log_paths() {
        use crate::dag::graph::DagStats;
        use crate::scheduler::engine::{CompletedBuildSummary, SchedulerResult};
        use crate::types::{DrvPath, FailureClass, FailureReport, GIB, OomAttributionSource};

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

    #[test]
    fn doctor_tiers_handle_vanilla_nixos_strict_single_user_and_inert_cgroups() {
        let mut diag = ProbeDiagnostics {
            platform: "linux".to_owned(),
            cgroup_v2_mounted: true,
            cgroup_delegation_ok: true,
            daemon_idle_socket_ready: true,
            dedicated_build_slice: false,
            daemon_slice: Some("system.slice".to_owned()),
            psi_memory_readable: true,
            psi_io_readable: true,
            zfs_arcstats_readable: false,
            host_threads: 16,
            mem_total_bytes: 32 * 1024 * 1024 * 1024,
            ..Default::default()
        };
        let daemon = DaemonConfig {
            use_cgroups: Some(true),
            cgroups_experimental_enabled: Some(true),
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            cores: 0,
            max_jobs: Some(1),
            has_remote_builders: false,
        };
        let caps = HostCapabilities {
            host_threads: 16,
            mem_total_bytes: diag.mem_total_bytes,
            daemon: daemon.clone(),
            ..Default::default()
        };
        let policy = PolicyConfig::default();
        let nix_ver = Ok(("nix (Nix) 2.36.0".to_owned(), Some((2, 36))));
        let trust = Ok(TrustStatus::Trusted);
        let daemon_res = Ok(daemon.clone());

        let mut checks = Vec::new();
        collect_recommended_doctor_checks(
            &mut checks,
            &diag,
            &nix_ver,
            &trust,
            &daemon_res,
            &daemon,
            Some(&policy),
            &caps,
        );
        collect_optional_doctor_checks(&mut checks, &diag, 16, Some(&policy), &caps);

        // Vanilla NixOS in `system.slice` + single-user store must have 0 Tier 2 warnings (`--strict` passes).
        assert!(
            !checks
                .iter()
                .any(|c| c.tier == "recommended" && matches!(c.status, "warn" | "fail")),
            "unexpected Tier 2 warning on vanilla NixOS: {checks:?}"
        );
        let slice_check = checks.iter().find(|c| c.name == "nix_build_slice").unwrap();
        assert_eq!(slice_check.tier, "optional");
        assert_eq!(slice_check.status, "info");

        let users_check = checks.iter().find(|c| c.name == "nix_build_users").unwrap();
        assert_eq!(users_check.status, "ok");

        // `use-cgroups = true` without `cgroups` experimental feature must warn with exact hint.
        let mut inert_daemon = daemon.clone();
        inert_daemon.cgroups_experimental_enabled = Some(false);
        let cg = use_cgroups_check(&Ok(inert_daemon.clone()), &inert_daemon);
        assert_eq!(cg.status, "warn");
        assert!(cg.detail.contains("experimental-features"));

        // `check_trusted_user()` Err must be Tier 1 hard failure.
        diag.platform = "macos".to_owned();
        let mut req_checks = Vec::new();
        collect_required_doctor_checks(
            &mut req_checks,
            &diag,
            16,
            &nix_ver,
            &Err(anyhow::anyhow!("daemon unreachable")),
            DEFAULT_POLICY_PATH,
            &Ok(policy),
            Path::new("/tmp/nonexistent-pacer-test.db"),
        );
        let trust_check = req_checks
            .iter()
            .find(|c| c.name == "trusted_user")
            .unwrap();
        assert_eq!(trust_check.tier, "required");
        assert_eq!(trust_check.status, "fail");
    }
}
