use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::config::policy::PolicyOverrides;
use crate::profiler::advisor::{ReportSort, SuggestFormat};
use crate::profiler::bundle::ImportStrategy;
use crate::types::CoreSpec;
use crate::ui::UiMode;

use super::NIX_PACER_VERSION;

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
    #[arg(long)]
    pub cores: Option<CoreSpec>,

    /// Override solo/exclusive core budget (integer or percentage like `100%`).
    #[arg(long)]
    pub solo_cores: Option<CoreSpec>,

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
    #[arg(long, default_value = "auto")]
    pub ui: UiMode,

    /// Additional Nix arguments passed after `--` (nix-pacer-managed flags are rejected).
    #[arg(last = true, value_name = "NIX_ARGS")]
    pub nix_args: Vec<String>,
}

impl TargetArgs {
    pub(crate) fn policy_overrides(&self) -> PolicyOverrides {
        PolicyOverrides {
            config_path: self.paths.policy.clone(),
            cores: self.cores,
            solo_cores: self.solo_cores,
            max_jobs: self.max_jobs,
            auto_apply_profiles: self.no_auto_profile.then_some(false),
            ..Default::default()
        }
    }
}

#[derive(Debug, Args)]
pub struct PlanArgs {
    #[command(flatten)]
    pub target: TargetArgs,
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
    /// Import a shared `nix-pacer-profile-bundle/v1` JSON file (or `-` for stdin).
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

#[cfg(test)]
mod tests {
    use clap::CommandFactory as _;

    use super::*;

    #[test]
    fn clap_parses_all_subcommands_core_spec_and_passthrough_args() {
        Cli::command().debug_assert();

        let cli = Cli::try_parse_from([
            "nix-pacer",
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
            Commands::Plan(p) => {
                assert_eq!(p.target.ui, UiMode::Json);
                assert_eq!(p.target.nix_args, vec!["--impure", "--show-trace"]);
            }
            _ => panic!("expected plan"),
        }

        let cli = Cli::try_parse_from([
            "nix-pacer",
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
                assert_eq!(s.target_host.as_deref(), Some("user@remote-host"));
                assert_eq!(s.build.target.cores, Some(CoreSpec::Percent(75.0)));
                assert_eq!(s.build.target.solo_cores, Some(CoreSpec::Percent(100.0)));
                assert_eq!(s.build.target.max_jobs, Some(4));
                assert!(s.build.target.no_auto_profile);
                assert_eq!(s.build.target.nix_args, vec!["--offline"]);
            }
            _ => panic!("expected switch"),
        }

        let cli = Cli::try_parse_from([
            "nix-pacer",
            "profile",
            "suggest",
            "--format",
            "nix",
            "--min-confidence",
            "0.7",
        ])
        .unwrap();
        assert!(matches!(cli.command, Commands::Profile { .. }));

        let cli = Cli::try_parse_from(["nix-pacer", "doctor", "--strict", "--json"]).unwrap();
        match cli.command {
            Commands::Doctor(d) => {
                assert!(d.strict);
                assert!(d.json);
            }
            _ => panic!("expected doctor"),
        }

        let cli = Cli::try_parse_from(["nix-pacer", "status"]).unwrap();
        assert!(matches!(cli.command, Commands::Status(_)));

        let cli = Cli::try_parse_from([
            "nix-pacer",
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
                assert_eq!(p.target.cores, Some(CoreSpec::Percent(50.0)));
                assert_eq!(p.target.solo_cores, Some(CoreSpec::Percent(100.0)));
                assert_eq!(p.target.max_jobs, Some(4));
                assert!(p.target.no_auto_profile);
            }
            _ => panic!("expected plan"),
        }

        let cli = Cli::try_parse_from(["nix-pacer", "trace"]).unwrap();
        match cli.command {
            Commands::Trace(t) => {
                assert_eq!(t.run_id, None);
                assert!(!t.latest);
                assert_eq!(t.output, None);
            }
            _ => panic!("expected trace"),
        }

        let cli = Cli::try_parse_from(["nix-pacer", "trace", "42", "-o", "run42.json"]).unwrap();
        match cli.command {
            Commands::Trace(t) => {
                assert_eq!(t.run_id, Some(42));
                assert_eq!(t.output, Some(PathBuf::from("run42.json")));
            }
            _ => panic!("expected trace"),
        }
        assert!(Cli::try_parse_from(["nix-pacer", "trace", "42", "--latest"]).is_err());

        let cli = Cli::try_parse_from([
            "nix-pacer",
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
            "nix-pacer",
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

        assert_eq!(Cli::command().get_version(), Some(NIX_PACER_VERSION));
    }
}
