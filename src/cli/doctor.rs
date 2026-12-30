use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use tokio::process::Command;

use crate::config::matcher::PolicyMatcher;
use crate::config::policy::{ConfigError, DEFAULT_POLICY_PATH, PolicyConfig, PolicyOverrides};
use crate::control::sizer::pool_min_parallel_cores;
use crate::nix::backend::RealNixBackend;
use crate::probe::{ProbeDiagnostics, probe_diagnostics};
use crate::store::{Store, StoreError};
use crate::types::{
    BuildCancel, DaemonConfig, HostCapabilities, MemInfo, NixBackend, SwapInfo, SwapKind,
    TrustStatus,
};
use crate::ui::format_bytes;

use super::args::DoctorArgs;
use super::{NIX_PACER_VERSION, resolve_db_and_state_dir};

const MIN_NIX_MAJOR: u32 = 2;
const MIN_NIX_MINOR: u32 = 36;

#[derive(Clone, Debug, Serialize)]
struct DoctorCheck {
    tier: &'static str,
    name: &'static str,
    status: &'static str,
    detail: String,
    fix_hint: Option<String>,
}

#[derive(Serialize)]
struct DoctorJson {
    version: &'static str,
    ok: bool,
    strict: bool,
    checks: Vec<DoctorCheck>,
    probe_warnings: Vec<String>,
}

struct DoctorContext<'a> {
    diag: &'a ProbeDiagnostics,
    host_threads: u16,
    nix_version: &'a Result<(String, Option<(u32, u32)>)>,
    trust: &'a Result<TrustStatus>,
    daemon_cfg_result: &'a Result<DaemonConfig>,
    daemon_cfg: &'a DaemonConfig,
    policy_display: &'a str,
    loaded_policy: &'a std::result::Result<PolicyConfig, ConfigError>,
    db_path: &'a Path,
    caps: &'a HostCapabilities,
}

pub(crate) async fn cmd_doctor(args: DoctorArgs) -> Result<ExitCode> {
    let diag: ProbeDiagnostics = tokio::task::spawn_blocking(probe_diagnostics)
        .await
        .context("probe diagnostics task panicked")?;
    let host_threads = diag.host_threads.max(1);

    let backend = RealNixBackend::new();
    let nix_version = query_nix_version().await;
    let trust = backend.check_trusted_user().await;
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
        online_threads: if diag.online_threads > 0 {
            diag.online_threads
        } else {
            host_threads
        },
        mem_total_bytes: diag.mem_total_bytes,
        swap_kind: diag.swap_info.kind(),
        zfs_present: diag.zfs_arcstats_readable,
        psi_mem_io_available: diag.psi_memory_readable && diag.psi_io_readable,
        psi_cpu_available: diag.psi_cpu_readable,
        dedicated_build_slice: diag.dedicated_build_slice,
        cgroup_attribution_available: diag.cgroup_delegation_ok,
        daemon: daemon_cfg.clone(),
        daemon_cpu_weight: diag.daemon_cpu_weight,
        user_slice_cpu_weight: diag.user_slice_cpu_weight,
        daemon_nice: diag.daemon_nice,
        daemon_cpu_sched_policy: diag.daemon_cpu_sched_policy.clone(),
        daemon_io_weight: diag.daemon_io_weight,
    };

    let ctx = DoctorContext {
        diag: &diag,
        host_threads,
        nix_version: &nix_version,
        trust: &trust,
        daemon_cfg_result: &daemon_cfg_result,
        daemon_cfg: &daemon_cfg,
        policy_display: &policy_display,
        loaded_policy: &loaded_policy,
        db_path: &db_path,
        caps: &caps,
    };

    let mut checks = Vec::new();
    collect_required_doctor_checks(&mut checks, &ctx);
    collect_recommended_doctor_checks(&mut checks, &ctx);
    collect_optional_doctor_checks(&mut checks, &ctx);

    let tier1_fail = checks
        .iter()
        .any(|c| c.tier == "required" && c.status == "fail");
    let tier2_warn = checks
        .iter()
        .any(|c| c.tier == "recommended" && matches!(c.status, "warn" | "fail"));
    let doctor_ok = !tier1_fail && !(args.strict && tier2_warn);

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&DoctorJson {
                version: NIX_PACER_VERSION,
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

fn collect_required_doctor_checks(checks: &mut Vec<DoctorCheck>, ctx: &DoctorContext<'_>) {
    match ctx.nix_version {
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

    match ctx.trust {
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

    match ctx.loaded_policy {
        Ok(cfg) => {
            let exists = Path::new(ctx.policy_display).exists();
            checks.push(DoctorCheck {
                tier: "required",
                name: "policy_config",
                status: "ok",
                detail: if exists {
                    format!(
                        "{} valid for {}T host ({} rule(s), autoApplyProfiles={})",
                        ctx.policy_display,
                        ctx.host_threads,
                        cfg.rules.len(),
                        cfg.auto_apply_profiles
                    )
                } else {
                    format!(
                        "{} not present (using hardware auto defaults, autoApplyProfiles={})",
                        ctx.policy_display, cfg.auto_apply_profiles
                    )
                },
                fix_hint: None,
            });
        }
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "policy_config",
            status: "fail",
            detail: format!("{}: {err}", ctx.policy_display),
            fix_hint: Some(
                "Fix invalid JSON, regex, XOR fields, or CoreSpec bounds in policy.json / `programs.nix-pacer`."
                    .to_owned(),
            ),
        }),
    }

    match Store::open_read_only(ctx.db_path).and_then(|opt| match opt {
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
                ctx.db_path.display()
            ),
            fix_hint: None,
        }),
        Ok(None) => {
            let parent_ok = ctx
                .db_path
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
                        ctx.db_path.display()
                    )
                } else {
                    format!("{} parent path is not a directory", ctx.db_path.display())
                },
                fix_hint: (!parent_ok)
                    .then(|| "Fix state DB parent path or pass `--state-db`.".to_owned()),
            });
        }
        Err(StoreError::IncompatibleSchemaVersion { found, expected }) => {
            checks.push(DoctorCheck {
                tier: "required",
                name: "sqlite_store",
                status: "fail",
                detail: format!(
                    "{} has incompatible schema v{found} (expected v{expected})",
                    ctx.db_path.display()
                ),
                fix_hint: Some(format!(
                    "Back up or remove the old state database (e.g. `mv {0} {0}.bak`) to initialize a fresh schema v{expected} database.",
                    ctx.db_path.display()
                )),
            });
        }
        Err(err) => checks.push(DoctorCheck {
            tier: "required",
            name: "sqlite_store",
            status: "fail",
            detail: format!("{}: {err}", ctx.db_path.display()),
            fix_hint: Some("Verify directory permissions or remove corrupt state DB.".to_owned()),
        }),
    }

    if ctx.diag.platform == "linux" {
        checks.push(DoctorCheck {
            tier: "required",
            name: "cgroup_v2_mount",
            status: if ctx.diag.cgroup_v2_mounted {
                "ok"
            } else {
                "fail"
            },
            detail: if ctx.diag.cgroup_v2_mounted {
                "/sys/fs/cgroup unified cgroup v2 hierarchy mounted".to_owned()
            } else {
                "/sys/fs/cgroup/cgroup.controllers not found".to_owned()
            },
            fix_hint: (!ctx.diag.cgroup_v2_mounted)
                .then(|| "Boot with unified cgroup v2 hierarchy enabled.".to_owned()),
        });
    }
}

fn collect_recommended_doctor_checks(checks: &mut Vec<DoctorCheck>, ctx: &DoctorContext<'_>) {
    if let Ok((raw, parsed)) = ctx.nix_version {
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

    if let Ok(TrustStatus::Unknown(reason)) = ctx.trust {
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "trusted_user",
            status: "warn",
            detail: reason.clone(),
            fix_hint: None,
        });
    }

    if ctx.diag.platform == "linux" {
        checks.push(use_cgroups_check(ctx.daemon_cfg_result, ctx.daemon_cfg));

        let delegation_detail = if ctx.diag.subtree_has_all_controllers {
            format!(
                "root={} subtree_control=[{}]",
                ctx.diag
                    .daemon_cgroup_root
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "-".into()),
                ctx.diag.cgroup_subtree_control.join(" ")
            )
        } else if ctx.diag.daemon_idle_socket_ready {
            format!(
                "idle socket-activated nix-daemon ready (delegate={}, accounting={}, controllers=[{}])",
                ctx.diag.daemon_delegate,
                ctx.diag.daemon_accounting_ok,
                ctx.diag.cgroup_controllers.join(" ")
            )
        } else if ctx.diag.cgroup_delegation_ok {
            format!(
                "delegated; subtree_control activates on first build (root={}, controllers=[{}])",
                ctx.diag
                    .daemon_cgroup_root
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "-".into()),
                ctx.diag.cgroup_controllers.join(" ")
            )
        } else {
            format!(
                "mounted={} delegate={} accounting={} root={:?} controllers=[{}] subtree_control=[{}]",
                ctx.diag.cgroup_v2_mounted,
                ctx.diag.daemon_delegate,
                ctx.diag.daemon_accounting_ok,
                ctx.diag.daemon_cgroup_root,
                ctx.diag.cgroup_controllers.join(" "),
                ctx.diag.cgroup_subtree_control.join(" ")
            )
        };
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "cgroup_v2_delegation",
            status: if ctx.diag.cgroup_delegation_ok {
                "ok"
            } else {
                "warn"
            },
            detail: delegation_detail,
            fix_hint: (!ctx.diag.cgroup_delegation_ok).then(|| {
                "Set `systemd.services.nix-daemon.serviceConfig = { Delegate = true; CPUAccounting = true; MemoryAccounting = true; IOAccounting = true; TasksAccounting = true; };`.".to_owned()
            }),
        });

        let psi_ok = ctx.diag.psi_memory_readable && ctx.diag.psi_io_readable;
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "psi_pressure",
            status: if psi_ok { "ok" } else { "warn" },
            detail: if psi_ok {
                "/proc/pressure/memory and /proc/pressure/io readable".to_owned()
            } else {
                format!(
                    "memory={} io={}",
                    ctx.diag.psi_memory_readable, ctx.diag.psi_io_readable
                )
            },
            fix_hint: (!psi_ok)
                .then(|| "Ensure Linux PSI (`CONFIG_PSI=y`, `psi=1`) is enabled.".to_owned()),
        });
    }

    checks.push(build_users_check(
        ctx.daemon_cfg,
        ctx.loaded_policy.as_ref().ok(),
        ctx.caps,
    ));

    if ctx.daemon_cfg.has_remote_builders {
        checks.push(DoctorCheck {
            tier: "recommended",
            name: "remote_builders",
            status: "info",
            detail: "nix-daemon configures remote builders; nix-pacer forces `--option builders \"\"` on workers for local pacing".to_owned(),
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

fn collect_optional_doctor_checks(checks: &mut Vec<DoctorCheck>, ctx: &DoctorContext<'_>) {
    if ctx.diag.platform == "linux" {
        checks.push(DoctorCheck {
            tier: "optional",
            name: "nix_build_slice",
            status: if ctx.diag.dedicated_build_slice {
                "ok"
            } else {
                "info"
            },
            detail: if ctx.diag.dedicated_build_slice {
                format!(
                    "dedicated build slice active ({})",
                    ctx.diag.daemon_slice.as_deref().unwrap_or("nix-build.slice")
                )
            } else {
                format!(
                    "nix-daemon runs in {} (optional dedicated nix-build.slice improves OS isolation)",
                    ctx.diag.daemon_slice.as_deref().unwrap_or("system.slice")
                )
            },
            fix_hint: None,
        });

        checks.push(daemon_priority_check(&ctx.diag.platform, ctx.caps));

        checks.push(DoctorCheck {
            tier: "optional",
            name: "zfs_arcstats",
            status: if ctx.diag.zfs_arcstats_readable {
                "ok"
            } else {
                "skip"
            },
            detail: if ctx.diag.zfs_arcstats_readable {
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
            detail: format_swap_topology(&ctx.diag.swap_info),
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "psi_cpu",
            status: if ctx.diag.psi_cpu_readable {
                "ok"
            } else {
                "info"
            },
            detail: if ctx.diag.psi_cpu_readable {
                "/proc/pressure/cpu readable (used by quietGate and telemetry)".to_owned()
            } else {
                "/proc/pressure/cpu unavailable (quietGate uses /proc/stat + loadavg)".to_owned()
            },
            fix_hint: None,
        });

        checks.push(DoctorCheck {
            tier: "optional",
            name: "kernel_oom_journal",
            status: if ctx.diag.journalctl_kernel_readable {
                "ok"
            } else {
                "info"
            },
            detail: if ctx.diag.journalctl_kernel_readable {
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
                ctx.diag.platform
            ),
            fix_hint: None,
        });
        checks.push(daemon_priority_check(&ctx.diag.platform, ctx.caps));
    }

    let avail_par = if ctx.diag.online_threads > 0 {
        ctx.diag.online_threads
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get().min(usize::from(u16::MAX)) as u16)
            .unwrap_or(ctx.host_threads)
    };
    let cpu_detail = if ctx.host_threads != avail_par {
        format!(
            "{} effective build threads (cpuset-constrained from {avail_par} online CPUs)",
            ctx.host_threads
        )
    } else {
        format!(
            "{} effective build threads (matches {avail_par} online CPUs)",
            ctx.host_threads
        )
    };
    checks.push(DoctorCheck {
        tier: "optional",
        name: "effective_cpus",
        status: "info",
        detail: cpu_detail,
        fix_hint: None,
    });

    if let Ok(cfg) = ctx.loaded_policy {
        let green = cfg.budgets.resolved_green_cores(ctx.host_threads);
        let solo = cfg.budgets.resolved_solo_cores(ctx.host_threads);
        let yellow = cfg.budgets.resolved_yellow_cores(ctx.host_threads);
        let min_par = pool_min_parallel_cores(green);
        let jobs = cfg.budgets.resolved_max_jobs(ctx.caps);
        let reserve = MemInfo {
            mem_total_bytes: ctx.caps.mem_total_bytes,
            ..Default::default()
        }
        .reserve_bytes();
        checks.push(DoctorCheck {
            tier: "optional",
            name: "resolved_budgets",
            status: "info",
            detail: format!(
                "{}T / {} RAM -> green={}c solo={}c yellow={}c min_par={}c max_jobs={} | reserve={} | heavy>={}",
                ctx.host_threads,
                format_bytes(ctx.caps.mem_total_bytes),
                green,
                solo,
                yellow,
                min_par,
                jobs,
                format_bytes(reserve),
                format_bytes(ctx.caps.heavy_mem_threshold_bytes()),
            ),
            fix_hint: None,
        });
    }
}

fn daemon_priority_check(platform: &str, caps: &HostCapabilities) -> DoctorCheck {
    if platform != "linux" {
        return DoctorCheck {
            tier: "optional",
            name: "daemon_priority",
            status: "skip",
            detail: format!("not applicable on {platform} (Linux cgroup/systemd priority check)"),
            fix_hint: None,
        };
    }

    let mut attrs = Vec::new();
    if let Some(dw) = caps.daemon_cpu_weight {
        if let Some(uw) = caps.user_slice_cpu_weight {
            attrs.push(format!("CPUWeight={dw} (user.slice={uw})"));
        } else {
            attrs.push(format!("CPUWeight={dw}"));
        }
    }
    if let Some(nice) = caps.daemon_nice {
        attrs.push(format!("Nice={nice}"));
    }
    if let Some(policy) = caps.daemon_cpu_sched_policy.as_deref() {
        attrs.push(format!("policy={policy}"));
    }
    if let Some(iow) = caps.daemon_io_weight {
        attrs.push(format!("IOWeight={iow}"));
    }

    if caps.daemon_cpu_weight.is_none()
        && caps.daemon_nice.is_none()
        && caps.daemon_cpu_sched_policy.is_none()
    {
        return DoctorCheck {
            tier: "optional",
            name: "daemon_priority",
            status: "info",
            detail: if attrs.is_empty() {
                "nix-daemon CPU priority signals unavailable (cgroup/systemd attributes unreadable)"
                    .to_owned()
            } else {
                format!(
                    "nix-daemon CPU priority signals unavailable ({})",
                    attrs.join(", ")
                )
            },
            fix_hint: None,
        };
    }

    let weight_deprioritized = match (caps.daemon_cpu_weight, caps.user_slice_cpu_weight) {
        (Some(dw), Some(uw)) => dw < uw,
        (Some(dw), None) => dw < 100,
        (None, _) => false,
    };
    let nice_deprioritized = caps.daemon_nice.is_some_and(|n| n > 0);
    let policy_deprioritized = caps
        .daemon_cpu_sched_policy
        .as_deref()
        .is_some_and(|p| matches!(p.to_ascii_lowercase().as_str(), "batch" | "idle"));

    let summary = attrs.join(", ");
    if weight_deprioritized || nice_deprioritized || policy_deprioritized {
        DoctorCheck {
            tier: "optional",
            name: "daemon_priority",
            status: "ok",
            detail: format!(
                "nix-daemon deprioritized relative to interactive workloads ({summary})"
            ),
            fix_hint: None,
        }
    } else {
        DoctorCheck {
            tier: "optional",
            name: "daemon_priority",
            status: "warn",
            detail: format!(
                "nix-daemon is not deprioritized relative to interactive workloads ({summary})"
            ),
            fix_hint: Some(
                "Deprioritize builds in NixOS: `systemd.slices.nix.sliceConfig = { CPUWeight = 20; IOWeight = 20; }; systemd.services.nix-daemon.serviceConfig.Slice = \"nix-build.slice\"; nix.daemonCPUSchedPolicy = \"batch\"; nix.daemonIOSchedClass = \"idle\";`"
                    .to_owned(),
            ),
        }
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
    use crate::types::GIB;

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
            mem_total_bytes: 32 * GIB,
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
        let policy = Ok(PolicyConfig::default());
        let nix_ver = Ok(("nix (Nix) 2.36.0".to_owned(), Some((2, 36))));
        let trust = Ok(TrustStatus::Trusted);
        let daemon_res = Ok(daemon.clone());
        let db_path = Path::new("/tmp/nonexistent-nix-pacer-test.db");

        let ctx = DoctorContext {
            diag: &diag,
            host_threads: 16,
            nix_version: &nix_ver,
            trust: &trust,
            daemon_cfg_result: &daemon_res,
            daemon_cfg: &daemon,
            policy_display: DEFAULT_POLICY_PATH,
            loaded_policy: &policy,
            db_path,
            caps: &caps,
        };

        let mut checks = Vec::new();
        collect_recommended_doctor_checks(&mut checks, &ctx);
        collect_optional_doctor_checks(&mut checks, &ctx);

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
        let failed_trust = Err(anyhow::anyhow!("daemon unreachable"));
        let req_ctx = DoctorContext {
            diag: &diag,
            host_threads: 16,
            nix_version: &nix_ver,
            trust: &failed_trust,
            daemon_cfg_result: &daemon_res,
            daemon_cfg: &daemon,
            policy_display: DEFAULT_POLICY_PATH,
            loaded_policy: &policy,
            db_path,
            caps: &caps,
        };
        let mut req_checks = Vec::new();
        collect_required_doctor_checks(&mut req_checks, &req_ctx);
        let trust_check = req_checks
            .iter()
            .find(|c| c.name == "trusted_user")
            .unwrap();
        assert_eq!(trust_check.tier, "required");
        assert_eq!(trust_check.status, "fail");
    }

    #[test]
    fn incompatible_schema_version_fails_doctor_and_open_read_only() {
        use crate::store::CURRENT_SCHEMA_VERSION;

        let dir = tempfile::tempdir().unwrap();
        let missing_path = dir.path().join("missing.db");

        // Missing DB returns Ok(None) without creating a file.
        assert!(Store::open_read_only(&missing_path).unwrap().is_none());
        assert!(!missing_path.exists());

        // Fresh schema v1 DB opens read-only and passes `doctor`.
        let fresh_path = dir.path().join("state.db");
        {
            let store = Store::open(&fresh_path).unwrap();
            let ver = store.schema_version().unwrap();
            assert_eq!(ver, CURRENT_SCHEMA_VERSION);
            assert_eq!(ver, 1);
        }

        let diag = ProbeDiagnostics {
            platform: "macos".to_owned(),
            host_threads: 16,
            ..Default::default()
        };
        let nix_ver = Ok(("nix (Nix) 2.36.0".to_owned(), Some((2, 36))));
        let trust = Ok(TrustStatus::Trusted);
        let daemon = DaemonConfig::default();
        let daemon_res = Ok(daemon.clone());
        let policy = Ok(PolicyConfig::default());
        let caps = HostCapabilities {
            host_threads: 16,
            ..Default::default()
        };

        let fresh_ctx = DoctorContext {
            diag: &diag,
            host_threads: 16,
            nix_version: &nix_ver,
            trust: &trust,
            daemon_cfg_result: &daemon_res,
            daemon_cfg: &daemon,
            policy_display: DEFAULT_POLICY_PATH,
            loaded_policy: &policy,
            db_path: &fresh_path,
            caps: &caps,
        };
        let mut fresh_checks = Vec::new();
        collect_required_doctor_checks(&mut fresh_checks, &fresh_ctx);
        let fresh_db_check = fresh_checks
            .iter()
            .find(|c| c.name == "sqlite_store")
            .unwrap();
        assert_eq!(fresh_db_check.status, "ok");
        assert!(fresh_db_check.detail.contains("schema v1"));

        // Incompatible schema version (e.g. legacy v4) fails read-only open and `doctor`.
        let legacy_path = dir.path().join("legacy.db");
        {
            let conn = rusqlite::Connection::open(&legacy_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE legacy_marker (id INTEGER PRIMARY KEY); PRAGMA user_version = 4;",
            )
            .unwrap();
        }

        let ro_err = Store::open_read_only(&legacy_path).err().unwrap();
        assert!(matches!(
            ro_err,
            StoreError::IncompatibleSchemaVersion {
                found: 4,
                expected: CURRENT_SCHEMA_VERSION,
            }
        ));

        let legacy_ctx = DoctorContext {
            db_path: &legacy_path,
            ..fresh_ctx
        };
        let mut legacy_checks = Vec::new();
        collect_required_doctor_checks(&mut legacy_checks, &legacy_ctx);
        let legacy_db_check = legacy_checks
            .iter()
            .find(|c| c.name == "sqlite_store")
            .unwrap();
        assert_eq!(legacy_db_check.tier, "required");
        assert_eq!(legacy_db_check.status, "fail");
        assert!(legacy_db_check.detail.contains("v4"));
        assert!(legacy_db_check.detail.contains("v1"));
        let hint = legacy_db_check.fix_hint.as_deref().unwrap();
        assert!(hint.contains(".bak"));
        assert!(!hint.contains("profile export"));

        // `doctor` must not mutate the incompatible database.
        assert!(matches!(
            Store::open_read_only(&legacy_path),
            Err(StoreError::IncompatibleSchemaVersion {
                found: 4,
                expected: CURRENT_SCHEMA_VERSION,
            })
        ));
    }

    #[test]
    fn daemon_priority_doctor_check_handles_isolated_default_missing_and_non_linux() {
        // Deprioritized via dedicated nix-build.slice CPUWeight < user.slice CPUWeight.
        let isolated_weight = HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            daemon_cpu_weight: Some(20),
            user_slice_cpu_weight: Some(100),
            daemon_nice: Some(0),
            daemon_cpu_sched_policy: Some("other".into()),
            daemon_io_weight: Some(20),
            ..Default::default()
        };
        let chk = daemon_priority_check("linux", &isolated_weight);
        assert_eq!(chk.tier, "optional");
        assert_eq!(chk.status, "ok");
        assert!(chk.detail.contains("CPUWeight=20 (user.slice=100)"));
        assert!(chk.detail.contains("IOWeight=20"));
        assert!(chk.fix_hint.is_none());

        // Deprioritized via Nice > 0 even at default CPUWeight=100.
        let isolated_nice = HostCapabilities {
            daemon_cpu_weight: Some(100),
            user_slice_cpu_weight: Some(100),
            daemon_nice: Some(10),
            daemon_cpu_sched_policy: Some("other".into()),
            ..Default::default()
        };
        let chk = daemon_priority_check("linux", &isolated_nice);
        assert_eq!(chk.status, "ok");
        assert!(chk.fix_hint.is_none());

        // Deprioritized via `batch` or `idle` scheduling policy.
        for policy in ["batch", "idle"] {
            let isolated_policy = HostCapabilities {
                daemon_cpu_weight: Some(100),
                user_slice_cpu_weight: Some(100),
                daemon_nice: Some(0),
                daemon_cpu_sched_policy: Some(policy.into()),
                ..Default::default()
            };
            let chk = daemon_priority_check("linux", &isolated_policy);
            assert_eq!(chk.status, "ok", "expected ok for policy={policy}");
            assert!(chk.fix_hint.is_none());
        }

        // Default 1:1 CPU priority emits optional `warn` with copy-pasteable NixOS snippet
        // placing weights on the top-level `nix.slice` sibling of `user.slice`.
        let default_1to1 = HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            daemon_cpu_weight: Some(100),
            user_slice_cpu_weight: Some(100),
            daemon_nice: Some(0),
            daemon_cpu_sched_policy: Some("other".into()),
            daemon_io_weight: Some(100),
            ..Default::default()
        };
        let chk = daemon_priority_check("linux", &default_1to1);
        assert_eq!(chk.tier, "optional");
        assert_eq!(chk.status, "warn");
        assert!(
            chk.detail
                .contains("not deprioritized relative to interactive workloads")
        );
        let hint = chk.fix_hint.as_deref().unwrap();
        assert!(hint.contains("systemd.slices.nix.sliceConfig"));
        assert!(hint.contains("Slice = \"nix-build.slice\""));
        assert!(hint.contains("CPUWeight = 20"));
        assert!(hint.contains("IOWeight = 20"));
        assert!(hint.contains("nix.daemonCPUSchedPolicy = \"batch\""));
        assert!(hint.contains("nix.daemonIOSchedClass = \"idle\""));

        // Elevated priority (`Nice < 0`, `CPUWeight > user.slice`, `fifo`) also warns accurately.
        let elevated = HostCapabilities {
            daemon_cpu_weight: Some(200),
            user_slice_cpu_weight: Some(100),
            daemon_nice: Some(-5),
            daemon_cpu_sched_policy: Some("fifo".into()),
            ..Default::default()
        };
        let chk = daemon_priority_check("linux", &elevated);
        assert_eq!(chk.status, "warn");
        assert!(
            chk.detail
                .contains("not deprioritized relative to interactive workloads")
        );

        // Missing Linux priority data reports `info` cleanly without false warnings.
        let missing = HostCapabilities::default();
        let chk = daemon_priority_check("linux", &missing);
        assert_eq!(chk.tier, "optional");
        assert_eq!(chk.status, "info");
        assert!(chk.fix_hint.is_none());

        // Non-Linux skips cleanly without false alarms.
        let chk = daemon_priority_check("macos", &default_1to1);
        assert_eq!(chk.tier, "optional");
        assert_eq!(chk.status, "skip");
        assert!(chk.fix_hint.is_none());
    }

    #[test]
    fn resolved_budgets_doctor_check_reports_30_of_32_green_cores() {
        let diag = ProbeDiagnostics {
            platform: "linux".to_owned(),
            host_threads: 32,
            online_threads: 32,
            mem_total_bytes: 128 * GIB,
            daemon_cpu_weight: Some(100),
            user_slice_cpu_weight: Some(100),
            daemon_nice: Some(0),
            daemon_cpu_sched_policy: Some("other".into()),
            ..Default::default()
        };
        let caps = HostCapabilities {
            host_threads: 32,
            online_threads: 32,
            mem_total_bytes: 128 * GIB,
            daemon_cpu_weight: diag.daemon_cpu_weight,
            user_slice_cpu_weight: diag.user_slice_cpu_weight,
            daemon_nice: diag.daemon_nice,
            daemon_cpu_sched_policy: diag.daemon_cpu_sched_policy.clone(),
            ..Default::default()
        };
        let policy = Ok(PolicyConfig::default());
        let nix_ver = Ok(("nix (Nix) 2.36.0".to_owned(), Some((2, 36))));
        let trust = Ok(TrustStatus::Trusted);
        let daemon = DaemonConfig::default();
        let daemon_res = Ok(daemon.clone());

        let ctx = DoctorContext {
            diag: &diag,
            host_threads: 32,
            nix_version: &nix_ver,
            trust: &trust,
            daemon_cfg_result: &daemon_res,
            daemon_cfg: &daemon,
            policy_display: DEFAULT_POLICY_PATH,
            loaded_policy: &policy,
            db_path: Path::new("/tmp/nonexistent-nix-pacer-test.db"),
            caps: &caps,
        };

        let mut checks = Vec::new();
        collect_optional_doctor_checks(&mut checks, &ctx);

        let prio = checks.iter().find(|c| c.name == "daemon_priority").unwrap();
        assert_eq!(prio.tier, "optional");
        assert_eq!(prio.status, "warn");

        let budgets = checks
            .iter()
            .find(|c| c.name == "resolved_budgets")
            .unwrap();
        assert!(
            budgets.detail.contains("green=30c solo=32c yellow=16c"),
            "unexpected resolved_budgets detail: {}",
            budgets.detail
        );
    }
}
