use std::process::Stdio;

use tokio::process::Command;

use crate::nix::gcroot::GcRootGuard;
use crate::types::{ActivateAction, BuildCancel, StorePath};

pub const SYSTEM_PROFILE_PATH: &str = "/nix/var/nix/profiles/system";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationBins {
    pub nix_bin: String,
    pub nix_env_bin: String,
    pub sudo_bin: String,
    pub ssh_bin: String,
}

impl Default for ActivationBins {
    fn default() -> Self {
        Self {
            nix_bin: "nix".to_owned(),
            nix_env_bin: "nix-env".to_owned(),
            sudo_bin: "sudo".to_owned(),
            ssh_bin: "ssh".to_owned(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandStep {
    pub program: String,
    pub args: Vec<String>,
    pub description: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivationPlan {
    pub action: ActivateAction,
    pub out_path: StorePath,
    pub target_host: Option<String>,
    pub steps: Vec<CommandStep>,
}

#[derive(Debug, thiserror::Error)]
pub enum ActivationError {
    #[error("action '{0}' does not activate a NixOS configuration")]
    NonActivatableAction(ActivateAction),
    #[error("invalid realized output path for activation: {0:?}")]
    InvalidOutPath(String),
    #[error("invalid remote target host: {0:?}")]
    InvalidTargetHost(String),
    #[error("activation interrupted by signal")]
    Interrupted,
    #[error("failed to execute activation step '{description}' ({program}): {source}")]
    Spawn {
        description: String,
        program: String,
        #[source]
        source: std::io::Error,
    },
    #[error("activation step '{description}' failed with exit code {code}")]
    StepFailed { description: String, code: i32 },
}

impl ActivationPlan {
    pub fn build(
        action: ActivateAction,
        out_path: &StorePath,
        target_host: Option<&str>,
    ) -> Result<Self, ActivationError> {
        Self::build_with_bins(action, out_path, target_host, &ActivationBins::default())
    }

    pub fn build_with_bins(
        action: ActivateAction,
        out_path: &StorePath,
        target_host: Option<&str>,
        bins: &ActivationBins,
    ) -> Result<Self, ActivationError> {
        let local_is_root = unsafe { libc::geteuid() } == 0;
        Self::build_with_options(action, out_path, target_host, bins, local_is_root)
    }

    /// Constructs a pin-verified activation plan against an already-realized `$OUT_PATH`.
    /// Never re-evaluates the flake; `test` never updates `/nix/var/nix/profiles/system`;
    /// remote `--target-host` deploys copy via `ssh-ng://` without local `sudo`, and omits
    /// `sudo` when local `euid == 0` or the remote target logs in as `root@`.
    pub fn build_with_options(
        action: ActivateAction,
        out_path: &StorePath,
        target_host: Option<&str>,
        bins: &ActivationBins,
        local_is_root: bool,
    ) -> Result<Self, ActivationError> {
        let action_arg = match action {
            ActivateAction::Switch => "switch",
            ActivateAction::Boot => "boot",
            ActivateAction::Test => "test",
            other => return Err(ActivationError::NonActivatableAction(other)),
        };

        let out_str = out_path.as_str().trim().trim_end_matches('/');
        if !is_valid_store_out_path(out_str) {
            return Err(ActivationError::InvalidOutPath(
                out_path.as_str().to_owned(),
            ));
        }

        let switch_bin = format!("{out_str}/bin/switch-to-configuration");
        let updates_profile = matches!(action, ActivateAction::Switch | ActivateAction::Boot);

        let parsed_host = match target_host {
            Some(raw) => Some(parse_target_host(raw)?),
            None => None,
        };

        let steps = match &parsed_host {
            None => {
                let mut steps = Vec::new();
                if updates_profile {
                    let (program, args) = if local_is_root {
                        (
                            bins.nix_env_bin.clone(),
                            vec![
                                "-p".to_owned(),
                                SYSTEM_PROFILE_PATH.to_owned(),
                                "--set".to_owned(),
                                out_str.to_owned(),
                            ],
                        )
                    } else {
                        (
                            bins.sudo_bin.clone(),
                            vec![
                                bins.nix_env_bin.clone(),
                                "-p".to_owned(),
                                SYSTEM_PROFILE_PATH.to_owned(),
                                "--set".to_owned(),
                                out_str.to_owned(),
                            ],
                        )
                    };
                    steps.push(CommandStep {
                        program,
                        args,
                        description: "update local system profile".to_owned(),
                    });
                }

                let (program, args) = if local_is_root {
                    (switch_bin, vec![action_arg.to_owned()])
                } else {
                    (
                        bins.sudo_bin.clone(),
                        vec![switch_bin, action_arg.to_owned()],
                    )
                };
                steps.push(CommandStep {
                    program,
                    args,
                    description: format!("activate local configuration ({action_arg})"),
                });
                steps
            }
            Some(host) => {
                let sudo_prefix = if host.is_root { "" } else { "sudo " };
                let remote_cmd = if updates_profile {
                    format!(
                        "{sudo_prefix}nix-env -p {SYSTEM_PROFILE_PATH} --set {} && {sudo_prefix}{} {action_arg}",
                        shell_quote(out_str),
                        shell_quote(&switch_bin)
                    )
                } else {
                    format!("{sudo_prefix}{} {action_arg}", shell_quote(&switch_bin))
                };

                vec![
                    CommandStep {
                        program: bins.nix_bin.clone(),
                        args: vec![
                            "copy".to_owned(),
                            "--to".to_owned(),
                            host.nix_copy_uri.clone(),
                            out_str.to_owned(),
                        ],
                        description: format!("copy realized closure to {}", host.display),
                    },
                    CommandStep {
                        program: bins.ssh_bin.clone(),
                        args: vec![
                            "-t".to_owned(),
                            "--".to_owned(),
                            host.ssh_dest.clone(),
                            remote_cmd,
                        ],
                        description: format!(
                            "activate remote configuration on {} ({action_arg})",
                            host.display
                        ),
                    },
                ]
            }
        };

        Ok(Self {
            action,
            out_path: StorePath::from(out_str),
            target_host: parsed_host.map(|h| h.display),
            steps,
        })
    }

    pub async fn execute(&self) -> Result<(), ActivationError> {
        self.execute_with_cancel(&BuildCancel::new()).await
    }

    /// Executes activation steps sequentially while observing `cancel` between steps and during
    /// step execution so keeping `SignalHandle` alive never silently ignores `SIGINT`/`SIGTERM`.
    pub async fn execute_with_cancel(&self, cancel: &BuildCancel) -> Result<(), ActivationError> {
        for step in &self.steps {
            if cancel.graceful.is_cancelled() || cancel.force.is_cancelled() {
                return Err(ActivationError::Interrupted);
            }

            let mut child = Command::new(&step.program)
                .args(&step.args)
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()
                .map_err(|source| ActivationError::Spawn {
                    description: step.description.clone(),
                    program: step.program.clone(),
                    source,
                })?;

            let pid = child.id().and_then(|p| libc::pid_t::try_from(p).ok());
            let status = tokio::select! {
                biased;
                _ = cancel.force.cancelled() => {
                    if let Some(pid) = pid {
                        signal_activation_child_or_warn(step, pid, libc::SIGKILL, "SIGKILL");
                    }
                    let _ = child.wait().await;
                    return Err(ActivationError::Interrupted);
                }
                _ = cancel.graceful.cancelled() => {
                    if let Some(pid) = pid {
                        signal_activation_child_or_warn(step, pid, libc::SIGTERM, "SIGTERM");
                    }
                    let wait_fut = child.wait();
                    tokio::pin!(wait_fut);
                    tokio::select! {
                        biased;
                        _ = cancel.force.cancelled() => {
                            if let Some(pid) = pid {
                                signal_activation_child_or_warn(step, pid, libc::SIGKILL, "SIGKILL");
                            }
                            let _ = wait_fut.await;
                        }
                        _ = &mut wait_fut => {}
                    }
                    return Err(ActivationError::Interrupted);
                }
                res = child.wait() => res.map_err(|source| ActivationError::Spawn {
                    description: step.description.clone(),
                    program: step.program.clone(),
                    source,
                })?,
            };

            if !status.success() {
                return Err(ActivationError::StepFailed {
                    description: step.description.clone(),
                    code: status.code().unwrap_or(1),
                });
            }
        }
        Ok(())
    }
}

/// Runs activation while keeping `gc_root` pinned until *after* activation finishes.
pub async fn activate_with_gcroot(
    plan: &ActivationPlan,
    gc_root: GcRootGuard,
) -> Result<(), ActivationError> {
    let result = plan.execute().await;
    let _ = gc_root.release();
    result
}

pub async fn activate_with_gcroot_cancellable(
    plan: &ActivationPlan,
    gc_root: GcRootGuard,
    cancel: &BuildCancel,
) -> Result<(), ActivationError> {
    let result = plan.execute_with_cancel(cancel).await;
    let _ = gc_root.release();
    result
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SignalChildResult {
    Sent,
    AlreadyExited,
    PermissionDenied,
    Failed(i32),
}

fn send_signal_to_child(pid: libc::pid_t, signal: libc::c_int) -> SignalChildResult {
    if pid <= 0 {
        return SignalChildResult::Failed(libc::EINVAL);
    }
    let rc = unsafe { libc::kill(pid, signal) };
    if rc == 0 {
        return SignalChildResult::Sent;
    }
    let errno = std::io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or_default();
    match errno {
        libc::ESRCH => SignalChildResult::AlreadyExited,
        libc::EPERM => SignalChildResult::PermissionDenied,
        other => SignalChildResult::Failed(other),
    }
}

fn format_signal_warning(
    step: &CommandStep,
    pid: libc::pid_t,
    signal_name: &str,
    result: SignalChildResult,
) -> Option<String> {
    match result {
        SignalChildResult::Sent | SignalChildResult::AlreadyExited => None,
        SignalChildResult::PermissionDenied => Some(format!(
            "pacer: warning: cannot send {signal_name} to activation step '{}' ({} pid {pid}): permission denied (for example, setuid sudo); waiting for process to exit",
            step.description, step.program
        )),
        SignalChildResult::Failed(errno) => Some(format!(
            "pacer: warning: failed to send {signal_name} to activation step '{}' ({} pid {pid}): {}",
            step.description,
            step.program,
            std::io::Error::from_raw_os_error(errno)
        )),
    }
}

fn signal_activation_child_or_warn(
    step: &CommandStep,
    pid: libc::pid_t,
    signal: libc::c_int,
    signal_name: &str,
) {
    let result = send_signal_to_child(pid, signal);
    if let Some(warning) = format_signal_warning(step, pid, signal_name, result) {
        eprintln!("{warning}");
    }
}

struct ParsedTargetHost {
    display: String,
    nix_copy_uri: String,
    ssh_dest: String,
    is_root: bool,
}

fn parse_target_host(raw: &str) -> Result<ParsedTargetHost, ActivationError> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("ssh-ng://")
        .or_else(|| trimmed.strip_prefix("ssh://"))
        .unwrap_or(trimmed);

    if stripped.is_empty()
        || stripped.starts_with('-')
        || stripped
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ActivationError::InvalidTargetHost(raw.to_owned()));
    }

    // OpenSSH rejects bare `user@host:2222` unless given the `ssh://` URI form.
    let ssh_dest = if has_explicit_port(stripped) {
        format!("ssh://{stripped}")
    } else {
        stripped.to_owned()
    };

    Ok(ParsedTargetHost {
        display: stripped.to_owned(),
        nix_copy_uri: format!("ssh-ng://{stripped}"),
        ssh_dest,
        is_root: stripped.starts_with("root@"),
    })
}

fn has_explicit_port(authority: &str) -> bool {
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, rest)| rest);
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        return after_bracket
            .split_once("]:")
            .is_some_and(|(_, port)| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()));
    }
    match host_port.split_once(':') {
        Some((_, port)) if !port.contains(':') => {
            !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

fn is_valid_store_out_path(path: &str) -> bool {
    path.starts_with("/nix/store/")
        && path.len() > "/nix/store/".len()
        && !path.ends_with(".drv")
        && !path.chars().any(|c| c.is_whitespace() || c.is_control())
        && !path.split('/').any(|seg| seg == "..")
}

fn shell_quote(s: &str) -> String {
    let mut quoted = String::with_capacity(s.len() + 2);
    quoted.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            quoted.push_str("'\"'\"'");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;

    const OUT_PATH: &str =
        "/nix/store/0123456789abcdef0123456789abcdef-nixos-system-workstation-27.05";

    #[test]
    fn local_non_root_switch_boot_and_test() {
        let bins = ActivationBins::default();
        let out = StorePath::from(OUT_PATH);

        let sw =
            ActivationPlan::build_with_options(ActivateAction::Switch, &out, None, &bins, false)
                .unwrap();
        assert_eq!(sw.steps.len(), 2);
        assert_eq!(sw.steps[0].program, "sudo");
        assert_eq!(
            sw.steps[0].args,
            vec![
                "nix-env",
                "-p",
                "/nix/var/nix/profiles/system",
                "--set",
                OUT_PATH
            ]
        );
        assert_eq!(sw.steps[1].program, "sudo");
        assert_eq!(
            sw.steps[1].args,
            vec![
                format!("{OUT_PATH}/bin/switch-to-configuration"),
                "switch".into()
            ]
        );

        let boot =
            ActivationPlan::build_with_options(ActivateAction::Boot, &out, None, &bins, false)
                .unwrap();
        assert_eq!(boot.steps.len(), 2);
        assert_eq!(boot.steps[1].args[1], "boot");

        let test =
            ActivationPlan::build_with_options(ActivateAction::Test, &out, None, &bins, false)
                .unwrap();
        assert_eq!(test.steps.len(), 1);
        assert_eq!(test.steps[0].program, "sudo");
        assert_eq!(
            test.steps[0].args,
            vec![
                format!("{OUT_PATH}/bin/switch-to-configuration"),
                "test".into()
            ]
        );
        assert!(
            !test
                .steps
                .iter()
                .any(|s| s.args.iter().any(|a| a == "nix-env"))
        );
    }

    #[test]
    fn local_root_omits_sudo() {
        let bins = ActivationBins::default();
        let out = StorePath::from(OUT_PATH);

        let sw =
            ActivationPlan::build_with_options(ActivateAction::Switch, &out, None, &bins, true)
                .unwrap();
        assert_eq!(sw.steps.len(), 2);
        assert_eq!(sw.steps[0].program, "nix-env");
        assert_eq!(
            sw.steps[1].program,
            format!("{OUT_PATH}/bin/switch-to-configuration")
        );
        assert_eq!(sw.steps[1].args, vec!["switch"]);

        let test =
            ActivationPlan::build_with_options(ActivateAction::Test, &out, None, &bins, true)
                .unwrap();
        assert_eq!(test.steps.len(), 1);
        assert_eq!(
            test.steps[0].program,
            format!("{OUT_PATH}/bin/switch-to-configuration")
        );
        assert_eq!(test.steps[0].args, vec!["test"]);
    }

    #[test]
    fn remote_switch_boot_test_use_separator_preserve_port_and_omit_sudo_for_root() {
        let out = StorePath::from(OUT_PATH);

        let sw =
            ActivationPlan::build(ActivateAction::Switch, &out, Some("user@remote-host")).unwrap();
        assert_eq!(sw.steps.len(), 2);
        assert!(sw.steps.iter().all(|s| s.program != "sudo"));
        assert_eq!(sw.steps[0].program, "nix");
        assert_eq!(
            sw.steps[0].args,
            vec!["copy", "--to", "ssh-ng://user@remote-host", OUT_PATH]
        );
        assert_eq!(sw.steps[1].program, "ssh");
        assert_eq!(sw.steps[1].args[0], "-t");
        assert_eq!(sw.steps[1].args[1], "--");
        assert_eq!(sw.steps[1].args[2], "user@remote-host");
        assert_eq!(
            sw.steps[1].args[3],
            format!(
                "sudo nix-env -p /nix/var/nix/profiles/system --set '{OUT_PATH}' && sudo '{OUT_PATH}/bin/switch-to-configuration' switch"
            )
        );

        let boot_port = ActivationPlan::build(
            ActivateAction::Boot,
            &out,
            Some("ssh-ng://user@remote-host:2222"),
        )
        .unwrap();
        assert_eq!(boot_port.steps[0].args[2], "ssh-ng://user@remote-host:2222");
        assert_eq!(boot_port.steps[1].args[1], "--");
        assert_eq!(boot_port.steps[1].args[2], "ssh://user@remote-host:2222");

        let root_remote =
            ActivationPlan::build(ActivateAction::Switch, &out, Some("root@remote-host:2222"))
                .unwrap();
        assert_eq!(root_remote.steps[1].args[2], "ssh://root@remote-host:2222");
        assert!(!root_remote.steps[1].args[3].contains("sudo"));
        assert_eq!(
            root_remote.steps[1].args[3],
            format!(
                "nix-env -p /nix/var/nix/profiles/system --set '{OUT_PATH}' && '{OUT_PATH}/bin/switch-to-configuration' switch"
            )
        );

        let test =
            ActivationPlan::build(ActivateAction::Test, &out, Some("user@remote-host")).unwrap();
        assert_eq!(
            test.steps[1].args[3],
            format!("sudo '{OUT_PATH}/bin/switch-to-configuration' test")
        );
        assert!(!test.steps[1].args[3].contains("nix-env"));
    }

    #[test]
    fn rejects_non_activatable_actions_non_store_paths_and_ssh_flag_injection() {
        let out = StorePath::from(OUT_PATH);
        assert!(matches!(
            ActivationPlan::build(ActivateAction::Build, &out, None),
            Err(ActivationError::NonActivatableAction(ActivateAction::Build))
        ));
        assert!(matches!(
            ActivationPlan::build(ActivateAction::Plan, &out, None),
            Err(ActivationError::NonActivatableAction(ActivateAction::Plan))
        ));
        assert!(matches!(
            ActivationPlan::build(
                ActivateAction::Switch,
                &StorePath::from("/tmp/not-store"),
                None
            ),
            Err(ActivationError::InvalidOutPath(_))
        ));
        assert!(matches!(
            ActivationPlan::build(
                ActivateAction::Switch,
                &StorePath::from("/nix/store/abc def"),
                None
            ),
            Err(ActivationError::InvalidOutPath(_))
        ));
        assert!(matches!(
            ActivationPlan::build(
                ActivateAction::Switch,
                &StorePath::from("/nix/store/0123456789abcdef0123456789abcdef-system.drv"),
                None
            ),
            Err(ActivationError::InvalidOutPath(_))
        ));
        assert!(matches!(
            ActivationPlan::build(ActivateAction::Switch, &out, Some("-oProxyCommand=id")),
            Err(ActivationError::InvalidTargetHost(_))
        ));
        assert!(matches!(
            ActivationPlan::build(ActivateAction::Switch, &out, Some("ssh://-oBad")),
            Err(ActivationError::InvalidTargetHost(_))
        ));
        assert!(matches!(
            ActivationPlan::build(ActivateAction::Switch, &out, Some("bad host")),
            Err(ActivationError::InvalidTargetHost(_))
        ));
    }

    #[tokio::test]
    async fn execute_with_cancel_escalates_to_sigkill_on_force_after_graceful() {
        let plan = ActivationPlan {
            action: ActivateAction::Test,
            out_path: StorePath::from(OUT_PATH),
            target_host: None,
            steps: vec![CommandStep {
                program: "/bin/sh".to_owned(),
                args: vec!["-c".to_owned(), "trap '' TERM; exec sleep 60".to_owned()],
                description: "ignore-sigterm step".to_owned(),
            }],
        };

        let cancel = BuildCancel::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            trigger.graceful.cancel();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            trigger.force.cancel();
        });

        let started = std::time::Instant::now();
        let err = plan.execute_with_cancel(&cancel).await.unwrap_err();
        assert!(matches!(err, ActivationError::Interrupted));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "force cancel after graceful SIGTERM stalled"
        );
    }

    #[test]
    fn signal_warning_reports_eperm_and_silently_accepts_sent_or_exited() {
        let step = CommandStep {
            program: "sudo".to_owned(),
            args: vec!["switch-to-configuration".to_owned(), "switch".to_owned()],
            description: "activate local configuration (switch)".to_owned(),
        };

        assert_eq!(
            format_signal_warning(&step, 1234, "SIGTERM", SignalChildResult::Sent),
            None
        );
        assert_eq!(
            format_signal_warning(&step, 1234, "SIGKILL", SignalChildResult::AlreadyExited),
            None
        );

        let eperm_msg =
            format_signal_warning(&step, 1234, "SIGTERM", SignalChildResult::PermissionDenied)
                .expect("expected warning on EPERM");
        assert!(eperm_msg.contains("SIGTERM"));
        assert!(eperm_msg.contains("sudo"));
        assert!(eperm_msg.contains("permission denied"));

        let failed_msg = format_signal_warning(
            &step,
            1234,
            "SIGKILL",
            SignalChildResult::Failed(libc::EINVAL),
        )
        .expect("expected warning on unexpected kill error");
        assert!(failed_msg.contains("SIGKILL"));

        // Non-positive PIDs must be rejected before calling `kill` (never signal process groups).
        assert_eq!(
            send_signal_to_child(0, libc::SIGTERM),
            SignalChildResult::Failed(libc::EINVAL)
        );
        assert_eq!(
            send_signal_to_child(-1, libc::SIGTERM),
            SignalChildResult::Failed(libc::EINVAL)
        );

        // Exited child PID reports `AlreadyExited`.
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let exited_pid = libc::pid_t::try_from(child.id()).unwrap();
        assert!(child.wait().unwrap().success());
        assert_eq!(
            send_signal_to_child(exited_pid, libc::SIGTERM),
            SignalChildResult::AlreadyExited
        );
    }
}
