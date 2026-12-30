/// Unwraps a cancellable step's `Result`; when the failure was caused by SIGINT/SIGTERM, returns
/// the signal-derived exit code instead so interrupts never surface as spurious step errors.
macro_rules! ok_or_interrupted {
    ($result:expr, $signal_handle:expr, $cancel:expr $(,)?) => {
        match $result {
            Ok(value) => value,
            Err(err) => {
                if let Some(code) = $crate::cli::interrupted_exit_code($signal_handle, $cancel) {
                    return Ok(code);
                }
                return Err(err);
            }
        }
    };
}

mod args;
mod def;
mod doctor;
mod execute;
mod logs;
mod plan;
mod profile_ops;
mod replay;
mod run_cmd;
mod watch;

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::Parser as _;
use serde::Serialize;

use crate::config::policy::{PolicyConfig, PolicyOverrides};
use crate::probe::host_thread_count;
use crate::profiler::advisor::{
    compute_suggestions, format_inspect, format_report, format_suggest,
};
use crate::profiler::bundle::{
    ImportOptions, ProfileBundle, export_profile_bundle, format_import_summary,
    import_profile_bundle, preview_profile_import,
};
use crate::profiler::trace::format_trace_json;
use crate::store::{Store, default_db_path, default_state_dir};
use crate::supervisor::lock::{LockInfo, LockProbe, RunLock};
use crate::supervisor::signal::SignalHandle;
use crate::types::{
    ActivateAction, BuildCancel, DrvStateStatus, HostCapabilities, NixBackend, PkgKey, RunRecord,
    SystemProbe, unix_now_secs,
};
use crate::ui::truncate_chars;

pub use args::{
    ActivateArgs, BuildArgs, Cli, Commands, CommonPaths, DoctorArgs, ImportStrategyArg, LogsArgs,
    NIX_PACER_VERSION, PlanArgs, ProfileCommands, ReplayArgs, ReportSortArg, RunCommands,
    RunDiffArgs, StatusArgs, SuggestFormatArg, TargetArgs, TraceArgs, UiModeArg, WatchArgs,
};
pub use doctor::parse_nix_major_minor;
pub use execute::format_run_summary;

pub async fn run() -> Result<ExitCode> {
    let cli = Cli::parse();
    dispatch(cli).await
}

async fn dispatch(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Commands::Plan(args) => plan::cmd_plan(args).await,
        Commands::Build(args) => execute::cmd_execute(args, ActivateAction::Build, None).await,
        Commands::Switch(args) => {
            execute::cmd_execute(args.build, ActivateAction::Switch, args.target_host).await
        }
        Commands::Test(args) => {
            execute::cmd_execute(args.build, ActivateAction::Test, args.target_host).await
        }
        Commands::Boot(args) => {
            execute::cmd_execute(args.build, ActivateAction::Boot, args.target_host).await
        }
        Commands::Profile { command } => cmd_profile(command),
        Commands::Trace(args) => cmd_trace(args),
        Commands::Logs(args) => logs::cmd_logs(args),
        Commands::Watch(args) => watch::cmd_watch(args).await,
        Commands::Run { command } => run_cmd::cmd_run(command),
        Commands::Replay(args) => replay::cmd_replay(args).await,
        Commands::Status(args) => cmd_status(args),
        Commands::Doctor(args) => doctor::cmd_doctor(args).await,
    }
}

pub(crate) fn resolve_db_and_state_dir(state_db: Option<&Path>) -> (PathBuf, PathBuf) {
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

pub(crate) fn interrupted_exit_code(
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Option<ExitCode> {
    if let Some(code) = signal_handle.exit_code() {
        return Some(ExitCode::from(code.clamp(1, 255) as u8));
    }
    if cancel.graceful.is_cancelled() || cancel.force.is_cancelled() {
        return Some(ExitCode::from(130));
    }
    None
}

pub(crate) async fn probe_host_capabilities(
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

fn write_output_or_stdout(path: Option<&Path>, content: &str) -> Result<()> {
    if let Some(out_path) = path {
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
        std::fs::write(out_path, format!("{content}\n"))
            .with_context(|| format!("failed to write output to {}", out_path.display()))?;
    } else {
        println!("{content}");
    }
    Ok(())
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
            let rendered = format_report(&profiles, &policy, sort.into(), top, json)?;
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
            print!("{}", format_suggest(&result, format.into())?);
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
                Some(store) => export_profile_bundle(&store, &pkg, NIX_PACER_VERSION, now)?,
                None => {
                    let empty = Store::open_in_memory()?;
                    export_profile_bundle(&empty, &pkg, NIX_PACER_VERSION, now)?
                }
            };
            let rendered = serde_json::to_string_pretty(&bundle)?;
            write_output_or_stdout(output.as_deref(), &rendered)?;
            if let Some(out_path) = output {
                eprintln!(
                    "Exported {} profile(s) and {} sample(s) to {}",
                    bundle.profiles.len(),
                    bundle.samples.len(),
                    out_path.display()
                );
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
            let strategy = strategy.into();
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
        ProfileCommands::Rebuild { pkg_key, state_db } => {
            profile_ops::cmd_profile_rebuild(pkg_key, state_db)
        }
        ProfileCommands::Seed {
            paths,
            dry_run,
            common,
        } => profile_ops::cmd_profile_seed(paths, dry_run, common),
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

    write_output_or_stdout(args.output.as_deref(), &trace_json)?;
    if let Some(out_path) = args.output {
        eprintln!(
            "Wrote Perfetto/Chrome trace for run #{} ({} build(s), {} telemetry sample(s)) to {}",
            run.run_id,
            samples.len(),
            telemetry.len(),
            out_path.display()
        );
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
            recent_runs: Vec<RunRecord>,
        }
        let (active, active_lock) = match lock_probe {
            LockProbe::Idle => (false, None),
            LockProbe::Active(info) => (true, info),
        };
        let payload = StatusJson {
            version: NIX_PACER_VERSION,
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
            println!("Active Run        : active (lock held, metadata initializing)");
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
            "  {:>5}  {:<8}  {:<26}  {:<24}  TARGET",
            "ID", "ACTION", "OUTCOME", "FLAKE_REF"
        );
        for run in &recent_runs {
            println!(
                "  {:>5}  {:<8}  {:<26}  {:<24}  {}",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_output_or_stdout_creates_parent_dirs_and_appends_newline() {
        let dir = tempfile::tempdir().unwrap();
        let out_path = dir.path().join("nested/sub/out.json");
        write_output_or_stdout(Some(&out_path), "{\"ok\":true}").unwrap();
        assert_eq!(
            std::fs::read_to_string(&out_path).unwrap(),
            "{\"ok\":true}\n"
        );
    }
}
