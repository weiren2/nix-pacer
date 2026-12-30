use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

pub const NIX_PACER_VERSION: &str = match option_env!("NIX_PACER_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum UiModeArg {
    #[default]
    Auto,
    Ansi,
    Plain,
    Json,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum ReportSortArg {
    #[default]
    Mem,
    Time,
    Oversub,
    Flaky,
    Efficiency,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum SuggestFormatArg {
    #[default]
    Nix,
    Diff,
    Json,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum ImportStrategyArg {
    #[default]
    Merge,
    PreferLocal,
    Replace,
}

/// Validates a `CoreSpec` string (`1..=65535` or `"50%"`, `"87.5%"` in `(0, 100]`) using only
/// `std` so `build.rs` can compile CLI definitions independently of the library crate.
pub fn validate_core_spec(raw: &str) -> Result<String, String> {
    if let Some(num) = raw.strip_suffix('%') {
        if !is_strict_unsigned_decimal(num) {
            return Err(format!(
                "invalid CoreSpec {raw:?}: percentage must be a positive decimal in (0, 100] followed by '%'"
            ));
        }
        let pct = num
            .parse::<f64>()
            .map_err(|_| format!("invalid CoreSpec {raw:?}: invalid percentage number"))?;
        if !pct.is_finite() || pct <= 0.0 || pct > 100.0 {
            return Err(format!(
                "invalid CoreSpec {raw:?}: percentage must be within (0, 100]"
            ));
        }
        return Ok(raw.to_owned());
    }

    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "invalid CoreSpec {raw:?}: expected integer in 1..=65535 or percentage string like \"50%\""
        ));
    }
    let n = raw
        .parse::<u16>()
        .map_err(|_| format!("invalid CoreSpec {raw:?}: integer must be within 1..=65535"))?;
    if n == 0 {
        return Err(format!("invalid CoreSpec {raw:?}: core count must be >= 1"));
    }
    Ok(raw.to_owned())
}

fn is_strict_unsigned_decimal(s: &str) -> bool {
    let (int_part, frac_part) = match s.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (s, None),
    };
    let int_ok = match int_part.as_bytes() {
        [] => false,
        [b'0'] => true,
        [first, rest @ ..] => (b'1'..=b'9').contains(first) && rest.iter().all(u8::is_ascii_digit),
    };
    let frac_ok = match frac_part {
        None => true,
        Some(f) => !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()),
    };
    int_ok && frac_ok
}

/// Validates a strictly positive finite `f64` value for CLI overrides such as `--mem-gib`.
pub fn validate_positive_f64(raw: &str) -> Result<f64, String> {
    let val = raw
        .parse::<f64>()
        .map_err(|_| format!("invalid positive number {raw:?}"))?;
    if !val.is_finite() || val <= 0.0 {
        return Err(format!("value {raw:?} must be a finite positive number"));
    }
    Ok(val)
}

#[derive(Debug, Parser)]
#[command(
    name = "nix-pacer",
    version = NIX_PACER_VERSION,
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
    /// Inspect, report, suggest, export, import, rebuild, seed, or reset empirical package profiles.
    Profile {
        #[command(subcommand)]
        command: ProfileCommands,
    },
    /// Export a Perfetto / Chrome Trace JSON timeline for a recorded build run.
    Trace(TraceArgs),
    /// Inspect saved failure logs from recorded build runs.
    Logs(LogsArgs),
    /// Attach read-only to a live nix-pacer build run.
    Watch(WatchArgs),
    /// Inspect or compare recorded build runs.
    Run {
        #[command(subcommand)]
        command: RunCommands,
    },
    /// Replay a recorded run offline under alternative core, memory, or policy budgets.
    Replay(ReplayArgs),
    /// Show active run lock, recent runs, permanent failures, and profiled package counts.
    Status(StatusArgs),
    /// Verify Nix, trust, cgroup v2 delegation, PSI, build UIDs, swap/ZFS capabilities, policy, and DB.
    Doctor(DoctorArgs),
}

#[derive(Debug, Args)]
pub struct CommonPaths {
    /// Path to policy JSON (defaults to /etc/nix-pacer/policy.json if present).
    #[arg(long)]
    pub policy: Option<PathBuf>,

    /// Path to SQLite state database (defaults to $XDG_STATE_HOME/nix-pacer/state.db).
    #[arg(long)]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct TargetArgs {
    /// Flake reference (e.g. `.#my-host`) or direct `/nix/store/*.drv` path.
    pub flake_ref: String,

    #[command(flatten)]
    pub paths: CommonPaths,

    /// Override concurrent green core budget (integer or percentage like `75%`).
    #[arg(long, value_parser = validate_core_spec, value_name = "CORES")]
    pub cores: Option<String>,

    /// Override solo/exclusive core budget (integer or percentage like `100%`).
    #[arg(long, value_parser = validate_core_spec, value_name = "CORES")]
    pub solo_cores: Option<String>,

    /// Override maximum concurrent nix build jobs.
    #[arg(short = 'j', long)]
    pub max_jobs: Option<u16>,

    /// Disable automatic application of empirical package profiles for this run.
    #[arg(long)]
    pub no_auto_profile: bool,

    /// Ignore cached permanent failure markers from prior runs.
    #[arg(long)]
    pub retry_failed: bool,

    /// Output / UI renderer (`auto`, `ansi`, `plain`, `json`).
    #[arg(long, value_enum, default_value_t = UiModeArg::Auto)]
    pub ui: UiModeArg,

    /// Additional Nix arguments passed after `--` (nix-pacer-managed flags are rejected).
    #[arg(last = true, value_name = "NIX_ARGS")]
    pub nix_args: Vec<String>,
}

#[derive(Debug, Args)]
pub struct PlanArgs {
    #[command(flatten)]
    pub target: TargetArgs,

    /// Probe configured binary caches to attribute cache-miss root causes across the DAG.
    #[arg(long)]
    pub check_cache: bool,
}

#[derive(Debug, Args)]
pub struct BuildArgs {
    #[command(flatten)]
    pub target: TargetArgs,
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
        #[arg(long, value_enum, default_value_t = ReportSortArg::Mem)]
        sort: ReportSortArg,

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
        #[arg(long, value_enum, default_value_t = SuggestFormatArg::Nix)]
        format: SuggestFormatArg,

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
    /// Import a shared `nix-pacer-profile-bundle/v1` JSON file (or `-` for stdin).
    Import {
        /// Path to profile bundle JSON file (or `-` for stdin).
        path: PathBuf,

        /// Conflict strategy: `merge` (default), `prefer-local`, or `replace`.
        #[arg(long, value_enum, default_value_t = ImportStrategyArg::Merge)]
        strategy: ImportStrategyArg,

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
    /// Recompute empirical package profiles from existing SQLite build samples.
    Rebuild {
        /// Specific `pkg_key` to rebuild (rebuilds all packages when omitted).
        pkg_key: Option<String>,

        /// Path to SQLite state database.
        #[arg(long)]
        state_db: Option<PathBuf>,
    },
    /// Seed empirical profiles from explicit bundle paths or `policy.seedProfiles`.
    Seed {
        /// Bundle JSON file path(s) to seed (defaults to `policy.seedProfiles` when omitted).
        paths: Vec<PathBuf>,

        /// Validate and preview seed imports without modifying SQLite or state tracking.
        #[arg(long)]
        dry_run: bool,

        #[command(flatten)]
        common: CommonPaths,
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
pub struct LogsArgs {
    /// Package key, derivation path, or log filename substring to filter failed builds.
    pub target: Option<String>,

    /// Run ID to inspect logs for (defaults to the most recent run when omitted).
    #[arg(long = "run", value_name = "ID")]
    pub run_id: Option<i64>,

    /// Explicitly select the most recent run.
    #[arg(long, conflicts_with_all = ["run_id", "all"])]
    pub latest: bool,

    /// Search failure logs across all recorded runs.
    #[arg(long, conflicts_with_all = ["run_id", "latest"])]
    pub all: bool,

    /// Number of trailing lines to print per matching log file.
    #[arg(long, value_name = "N")]
    pub tail: Option<usize>,

    /// Path to SQLite state database.
    #[arg(long, value_name = "PATH")]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct WatchArgs {
    /// Wait for an active nix-pacer run to start instead of exiting when idle.
    #[arg(long)]
    pub wait: bool,

    /// Poll interval in milliseconds when watching live run state.
    #[arg(
        long,
        default_value_t = 250,
        value_parser = clap::value_parser!(u64).range(1..),
        value_name = "MS"
    )]
    pub interval_ms: u64,

    /// Output / UI renderer (`auto`, `ansi`, `plain`, `json`).
    #[arg(long, value_enum, default_value_t = UiModeArg::Auto, value_name = "MODE")]
    pub ui: UiModeArg,

    /// Path to SQLite state database.
    #[arg(long, value_name = "PATH")]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum RunCommands {
    /// Compare timing, peak memory, concurrency, and pressure between two recorded runs.
    Diff(RunDiffArgs),
}

#[derive(Debug, Args)]
pub struct RunDiffArgs {
    /// Baseline run ID (first run to compare).
    pub run_a: i64,

    /// Target run ID to compare against (defaults to the latest run when omitted).
    pub run_b: Option<i64>,

    /// Explicitly compare against the most recent recorded run.
    #[arg(long, conflicts_with = "run_b")]
    pub latest: bool,

    /// Maximum number of per-package regressions/improvements to display.
    #[arg(long, default_value_t = 15, value_name = "N")]
    pub top: usize,

    /// Emit machine-readable JSON diff output.
    #[arg(long)]
    pub json: bool,

    /// Path to SQLite state database.
    #[arg(long, value_name = "PATH")]
    pub state_db: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// Run ID to replay offline (defaults to the most recent run when omitted).
    pub run_id: Option<i64>,

    /// Explicitly select the most recent run.
    #[arg(long, conflicts_with = "run_id")]
    pub latest: bool,

    /// Override concurrent green core budget (integer or percentage like `75%`).
    #[arg(long, value_parser = validate_core_spec, value_name = "CORES")]
    pub cores: Option<String>,

    /// Override solo/exclusive core budget (integer or percentage like `100%`).
    #[arg(long, value_parser = validate_core_spec, value_name = "CORES")]
    pub solo_cores: Option<String>,

    /// Override maximum concurrent nix build jobs.
    #[arg(short = 'j', long)]
    pub max_jobs: Option<u16>,

    /// Override simulated host RAM capacity in GiB for what-if replay.
    #[arg(long, value_parser = validate_positive_f64, value_name = "GIB")]
    pub mem_gib: Option<f64>,

    /// Path to policy JSON (defaults to /etc/nix-pacer/policy.json if present).
    #[arg(long, value_name = "PATH")]
    pub policy: Option<PathBuf>,

    /// Emit machine-readable JSON replay summary.
    #[arg(long)]
    pub json: bool,

    /// Path to SQLite state database.
    #[arg(long, value_name = "PATH")]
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
