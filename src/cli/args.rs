use std::path::PathBuf;
use std::str::FromStr;

use crate::config::policy::PolicyOverrides;
use crate::profiler::advisor::{ReportSort, SuggestFormat};
use crate::profiler::bundle::ImportStrategy;
use crate::types::CoreSpec;
use crate::ui::UiMode;

pub use super::def::*;

impl From<UiModeArg> for UiMode {
    fn from(value: UiModeArg) -> Self {
        match value {
            UiModeArg::Auto => Self::Auto,
            UiModeArg::Ansi => Self::Ansi,
            UiModeArg::Plain => Self::Plain,
            UiModeArg::Json => Self::Json,
        }
    }
}

impl From<ReportSortArg> for ReportSort {
    fn from(value: ReportSortArg) -> Self {
        match value {
            ReportSortArg::Mem => Self::Mem,
            ReportSortArg::Time => Self::Time,
            ReportSortArg::Oversub => Self::Oversub,
            ReportSortArg::Flaky => Self::Flaky,
            ReportSortArg::Efficiency => Self::Efficiency,
        }
    }
}

impl From<SuggestFormatArg> for SuggestFormat {
    fn from(value: SuggestFormatArg) -> Self {
        match value {
            SuggestFormatArg::Nix => Self::Nix,
            SuggestFormatArg::Diff => Self::Diff,
            SuggestFormatArg::Json => Self::Json,
        }
    }
}

impl From<ImportStrategyArg> for ImportStrategy {
    fn from(value: ImportStrategyArg) -> Self {
        match value {
            ImportStrategyArg::Merge => Self::Merge,
            ImportStrategyArg::PreferLocal => Self::PreferLocal,
            ImportStrategyArg::Replace => Self::Replace,
        }
    }
}

pub fn parse_core_spec_opt(raw: Option<&str>) -> Option<CoreSpec> {
    raw.and_then(|s| CoreSpec::from_str(s).ok())
}

impl BudgetOverrideArgs {
    pub fn parsed_cores(&self) -> Option<CoreSpec> {
        parse_core_spec_opt(self.cores.as_deref())
    }

    pub fn parsed_solo_cores(&self) -> Option<CoreSpec> {
        parse_core_spec_opt(self.solo_cores.as_deref())
    }

    pub fn policy_overrides(
        &self,
        config_path: Option<PathBuf>,
        auto_apply_profiles: Option<bool>,
    ) -> PolicyOverrides {
        PolicyOverrides {
            config_path,
            cores: self.parsed_cores(),
            solo_cores: self.parsed_solo_cores(),
            max_jobs: self.max_jobs,
            auto_apply_profiles,
            ..Default::default()
        }
    }
}

impl TargetArgs {
    pub fn parsed_cores(&self) -> Option<CoreSpec> {
        self.budgets.parsed_cores()
    }

    pub fn parsed_solo_cores(&self) -> Option<CoreSpec> {
        self.budgets.parsed_solo_cores()
    }

    pub fn ui_mode(&self) -> UiMode {
        self.ui.into()
    }

    pub fn policy_overrides(&self) -> PolicyOverrides {
        self.budgets.policy_overrides(
            self.paths.policy.clone(),
            self.no_auto_profile.then_some(false),
        )
    }
}

impl WatchArgs {
    pub fn ui_mode(&self) -> UiMode {
        self.ui.into()
    }
}

impl ReplayArgs {
    pub fn parsed_cores(&self) -> Option<CoreSpec> {
        self.budgets.parsed_cores()
    }

    pub fn parsed_solo_cores(&self) -> Option<CoreSpec> {
        self.budgets.parsed_solo_cores()
    }

    pub fn policy_overrides(&self) -> PolicyOverrides {
        self.budgets.policy_overrides(self.policy.clone(), None)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::CommandFactory as _;
    use clap::Parser as _;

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
            "--check-cache",
            "--",
            "--impure",
            "--show-trace",
        ])
        .unwrap();
        match cli.command {
            Commands::Plan(p) => {
                assert_eq!(p.target.ui_mode(), UiMode::Json);
                assert!(p.check_cache);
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
                assert_eq!(s.build.target.parsed_cores(), Some(CoreSpec::Percent(75.0)));
                assert_eq!(
                    s.build.target.parsed_solo_cores(),
                    Some(CoreSpec::Percent(100.0))
                );
                assert_eq!(s.build.target.budgets.max_jobs, Some(4));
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
                assert!(!p.check_cache);
                assert_eq!(p.target.parsed_cores(), Some(CoreSpec::Percent(50.0)));
                assert_eq!(p.target.parsed_solo_cores(), Some(CoreSpec::Percent(100.0)));
                assert_eq!(p.target.budgets.max_jobs, Some(4));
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
                assert_eq!(ImportStrategy::from(strategy), ImportStrategy::PreferLocal);
                assert!(allow_cross_arch);
                assert!(dry_run);
            }
            _ => panic!("expected profile import"),
        }

        assert_eq!(Cli::command().get_version(), Some(NIX_PACER_VERSION));
    }

    #[test]
    fn clap_parses_v04_subcommands_and_validators() {
        let logs = Cli::try_parse_from([
            "nix-pacer",
            "logs",
            "chromium",
            "--run",
            "7",
            "--tail",
            "120",
            "--state-db",
            "/tmp/state.db",
        ])
        .unwrap();
        match logs.command {
            Commands::Logs(l) => {
                assert_eq!(l.target.as_deref(), Some("chromium"));
                assert_eq!(l.run_id, Some(7));
                assert!(!l.latest);
                assert!(!l.all);
                assert_eq!(l.tail, Some(120));
                assert_eq!(l.state_db, Some(PathBuf::from("/tmp/state.db")));
            }
            _ => panic!("expected logs"),
        }
        assert!(Cli::try_parse_from(["nix-pacer", "logs", "--run", "1", "--latest"]).is_err());
        assert!(Cli::try_parse_from(["nix-pacer", "logs", "--latest", "--all"]).is_err());

        let watch = Cli::try_parse_from([
            "nix-pacer",
            "watch",
            "--wait",
            "--interval-ms",
            "500",
            "--ui",
            "plain",
        ])
        .unwrap();
        match watch.command {
            Commands::Watch(w) => {
                assert!(w.wait);
                assert_eq!(w.interval_ms, 500);
                assert_eq!(w.ui_mode(), UiMode::Plain);
            }
            _ => panic!("expected watch"),
        }
        assert!(Cli::try_parse_from(["nix-pacer", "watch", "--interval-ms", "0"]).is_err());

        let run_diff = Cli::try_parse_from([
            "nix-pacer",
            "run",
            "diff",
            "10",
            "12",
            "--top",
            "5",
            "--json",
        ])
        .unwrap();
        match run_diff.command {
            Commands::Run {
                command: RunCommands::Diff(d),
            } => {
                assert_eq!(d.run_a, 10);
                assert_eq!(d.run_b, Some(12));
                assert!(!d.latest);
                assert_eq!(d.top, 5);
                assert!(d.json);
            }
            _ => panic!("expected run diff"),
        }
        assert!(Cli::try_parse_from(["nix-pacer", "run", "diff", "10", "12", "--latest"]).is_err());

        let replay = Cli::try_parse_from([
            "nix-pacer",
            "replay",
            "9",
            "--cores",
            "16",
            "--solo-cores",
            "100%",
            "-j",
            "4",
            "--mem-gib",
            "64.5",
            "--json",
        ])
        .unwrap();
        match replay.command {
            Commands::Replay(r) => {
                assert_eq!(r.run_id, Some(9));
                assert_eq!(r.parsed_cores(), Some(CoreSpec::Absolute(16)));
                assert_eq!(r.parsed_solo_cores(), Some(CoreSpec::Percent(100.0)));
                assert_eq!(r.budgets.max_jobs, Some(4));
                assert_eq!(r.mem_gib, Some(64.5));
                assert!(r.json);
                let overrides = r.policy_overrides();
                assert_eq!(overrides.cores, Some(CoreSpec::Absolute(16)));
                assert_eq!(overrides.solo_cores, Some(CoreSpec::Percent(100.0)));
                assert_eq!(overrides.max_jobs, Some(4));
            }
            _ => panic!("expected replay"),
        }
        assert!(Cli::try_parse_from(["nix-pacer", "replay", "9", "--latest"]).is_err());
        assert!(Cli::try_parse_from(["nix-pacer", "replay", "--cores", "0"]).is_err());
        assert!(Cli::try_parse_from(["nix-pacer", "replay", "--cores", "101%"]).is_err());
        assert!(Cli::try_parse_from(["nix-pacer", "replay", "--mem-gib", "0"]).is_err());
        assert!(Cli::try_parse_from(["nix-pacer", "replay", "--mem-gib", "-2"]).is_err());

        let rebuild = Cli::try_parse_from(["nix-pacer", "profile", "rebuild", "firefox"]).unwrap();
        match rebuild.command {
            Commands::Profile {
                command: ProfileCommands::Rebuild { pkg_key, state_db },
            } => {
                assert_eq!(pkg_key.as_deref(), Some("firefox"));
                assert_eq!(state_db, None);
            }
            _ => panic!("expected profile rebuild"),
        }

        let seed = Cli::try_parse_from([
            "nix-pacer",
            "profile",
            "seed",
            "a.json",
            "b.json",
            "--dry-run",
            "--policy",
            "/etc/nix-pacer/policy.json",
        ])
        .unwrap();
        match seed.command {
            Commands::Profile {
                command:
                    ProfileCommands::Seed {
                        paths,
                        dry_run,
                        common,
                    },
            } => {
                assert_eq!(
                    paths,
                    vec![PathBuf::from("a.json"), PathBuf::from("b.json")]
                );
                assert!(dry_run);
                assert_eq!(
                    common.policy,
                    Some(PathBuf::from("/etc/nix-pacer/policy.json"))
                );
            }
            _ => panic!("expected profile seed"),
        }
    }
}
