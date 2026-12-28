use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::mpsc;

use crate::nix::aterm::parse_drv_file;
use crate::nix::cli::{
    apply_env_sanitized_nix_config, apply_sanitized_nix_config, filter_build_args_for_prefetch,
    filter_build_args_for_resolve,
};
use crate::nix::gcroot::read_out_link_outputs;
use crate::nix::log_stream::LogStreamParser;
use crate::supervisor::child::{DEFAULT_GRACE_PERIOD, TerminationKind, run_piped_command};
use crate::types::{
    AttributionSource, BuildCancel, BuildOutcome, BuildRequest, DaemonConfig, DetectedFlags,
    DrvMeta, DrvPath, DryRunPlan, NixBackend, NixPassthroughArgs, OomAttributionSource, StorePath,
    TelemetryCompleteness, TrustStatus, WorkerEvent, unix_now_ms,
};

pub const DEFAULT_PREFETCH_BATCH_SIZE: usize = 200;

const DEFAULT_BUILD_USERS_GROUP: &str = "nixbld";
const DEFAULT_NIX_CONF_PATH: &str = "/etc/nix/nix.conf";
const DEFAULT_DAEMON_SOCKET_PATH: &str = "/nix/var/nix/daemon-socket/socket";
const MAX_NIX_CONF_INCLUDE_DEPTH: usize = 8;

const FLAKE_OUTPUT_PREFIXES: [&str; 10] = [
    "packages.",
    "legacyPackages.",
    "checks.",
    "apps.",
    "devShells.",
    "hydraJobs.",
    "darwinConfigurations.",
    "homeConfigurations.",
    "defaultPackage.",
    "formatter.",
];

#[derive(Clone, Debug)]
pub struct RealNixBackend {
    nix_bin: PathBuf,
    nix_store_bin: PathBuf,
    grace_period: Duration,
    prefetch_batch_size: usize,
    /// Optional explicit `NIX_CONFIG` input used in tests to verify sanitization without
    /// mutating process-global environment variables. `None` reads the live environment.
    base_nix_config: Option<String>,
}

impl Default for RealNixBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl RealNixBackend {
    pub fn new() -> Self {
        Self {
            nix_bin: PathBuf::from("nix"),
            nix_store_bin: PathBuf::from("nix-store"),
            grace_period: DEFAULT_GRACE_PERIOD,
            prefetch_batch_size: DEFAULT_PREFETCH_BATCH_SIZE,
            base_nix_config: None,
        }
    }

    pub fn with_nix_bin(mut self, path: impl Into<PathBuf>) -> Self {
        self.nix_bin = path.into();
        self
    }

    pub fn with_nix_store_bin(mut self, path: impl Into<PathBuf>) -> Self {
        self.nix_store_bin = path.into();
        self
    }

    pub fn with_grace_period(mut self, grace_period: Duration) -> Self {
        self.grace_period = grace_period;
        self
    }

    pub fn with_prefetch_batch_size(mut self, batch_size: usize) -> Self {
        self.prefetch_batch_size = batch_size.max(1);
        self
    }

    pub fn with_base_nix_config(mut self, raw: impl Into<String>) -> Self {
        self.base_nix_config = Some(raw.into());
        self
    }

    pub fn nix_bin(&self) -> &Path {
        &self.nix_bin
    }

    pub fn nix_store_bin(&self) -> &Path {
        &self.nix_store_bin
    }

    fn apply_nix_config(&self, cmd: &mut Command) {
        match &self.base_nix_config {
            Some(raw) => apply_sanitized_nix_config(cmd, Some(raw.as_str())),
            None => apply_env_sanitized_nix_config(cmd),
        }
    }

    async fn query_store_trust(&self, subcommand: &str, user: &str) -> StoreTrustQuery {
        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        cmd.args([
            "--extra-experimental-features",
            "nix-command",
            "store",
            subcommand,
            "--json",
        ]);

        let output = match cmd.output().await {
            Ok(out) => out,
            Err(err) => {
                return StoreTrustQuery::Failed(format!(
                    "failed to run '{}' store {subcommand} --json: {err}",
                    self.nix_bin.display()
                ));
            }
        };

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            return StoreTrustQuery::Failed(if stderr.is_empty() {
                format!(
                    "nix store {subcommand} --json exited with {}",
                    output.status
                )
            } else {
                stderr
            });
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        match parse_store_trust_json(&stdout, user) {
            Ok(Some(status)) => StoreTrustQuery::Resolved(status),
            Ok(None) => StoreTrustQuery::MissingTrustedField,
            Err(err) => StoreTrustQuery::Failed(format!(
                "invalid JSON from `nix store {subcommand} --json`: {err}"
            )),
        }
    }

    async fn run_eval_raw(
        &self,
        resolved_ref: &str,
        extra: &NixPassthroughArgs,
        disable_eval_cache: bool,
        cancel: BuildCancel,
    ) -> Result<String> {
        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        cmd.args(["eval", "--raw"]);
        cmd.args(&extra.eval_args);
        if disable_eval_cache && !has_disable_eval_cache_flag(&extra.eval_args) {
            cmd.args(["--option", "eval-cache", "false"]);
        }
        cmd.arg(resolved_ref);

        let mut stderr_tail = Vec::new();
        let res = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            push_tail(&mut stderr_tail, line, 32);
            std::future::ready(())
        })
        .await
        .with_context(|| {
            format!(
                "failed to spawn '{}' eval --raw {resolved_ref}",
                self.nix_bin.display()
            )
        })?;

        if res.termination != TerminationKind::Exited {
            bail!("nix eval --raw {resolved_ref} cancelled");
        }
        if res.exit_code != 0 {
            bail!(
                "nix eval --raw {resolved_ref} failed (exit {}): {}",
                res.exit_code,
                stderr_tail.join(" | ")
            );
        }

        let drv = res.stdout.trim().to_owned();
        if drv.is_empty() || !drv.ends_with(".drv") {
            bail!("nix eval --raw {resolved_ref} returned unexpected drvPath: {drv:?}");
        }
        Ok(drv)
    }
}

enum StoreTrustQuery {
    Resolved(TrustStatus),
    MissingTrustedField,
    Failed(String),
}

#[async_trait]
impl NixBackend for RealNixBackend {
    async fn check_trusted_user(&self) -> Result<TrustStatus> {
        let user = current_username();
        let is_root = unsafe { libc::geteuid() } == 0;

        let info_reason = match self.query_store_trust("info", &user).await {
            StoreTrustQuery::Resolved(status) => return Ok(status),
            StoreTrustQuery::MissingTrustedField => {
                "nix store info --json omitted 'trusted'".to_owned()
            }
            StoreTrustQuery::Failed(reason) => reason,
        };

        match self.query_store_trust("ping", &user).await {
            StoreTrustQuery::Resolved(status) => Ok(status),
            StoreTrustQuery::MissingTrustedField => {
                if is_root {
                    Ok(TrustStatus::Trusted)
                } else {
                    Ok(TrustStatus::Unknown(
                        "nix store info/ping --json did not report 'trusted' (single-user or direct local store)".to_owned(),
                    ))
                }
            }
            StoreTrustQuery::Failed(ping_reason) => Ok(TrustStatus::Unknown(format!(
                "{info_reason}; fallback failed: {ping_reason}"
            ))),
        }
    }

    async fn probe_daemon_config(&self, cancel: BuildCancel) -> Result<DaemonConfig> {
        if is_cancelled(&cancel) {
            bail!("nix config show --json cancelled");
        }

        // Empty string (not `env_remove`) tells Nix to skip `~/.config/nix/nix.conf` so we
        // observe authoritative daemon/system settings without user-local overrides; pass
        // `--extra-experimental-features nix-command` so hosts without system-wide nix-command
        // still succeed.
        let mut cmd = Command::new(&self.nix_bin);
        cmd.args([
            "--extra-experimental-features",
            "nix-command",
            "config",
            "show",
            "--json",
        ])
        .env("NIX_USER_CONF_FILES", "")
        .env_remove("NIX_CONFIG");

        let mut stderr_tail = Vec::new();
        let res = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            push_tail(&mut stderr_tail, line, 32);
            std::future::ready(())
        })
        .await
        .with_context(|| {
            format!(
                "failed to spawn '{}' config show --json",
                self.nix_bin.display()
            )
        })?;

        if res.termination != TerminationKind::Exited {
            bail!("nix config show --json cancelled");
        }
        if res.exit_code != 0 {
            bail!(
                "nix config show --json failed (exit {}): {}",
                res.exit_code,
                stderr_tail.join(" | ")
            );
        }

        let mut cfg = parse_daemon_config_json(&res.stdout)?;
        let store_setting = parse_store_setting_from_json(&res.stdout);
        apply_host_multi_user_build_users_fallback(&mut cfg, store_setting.as_deref());
        Ok(cfg)
    }

    async fn eval_toplevel(
        &self,
        flake_ref: &str,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DrvPath> {
        if is_cancelled(&cancel) {
            bail!("nix eval cancelled");
        }

        let trimmed = flake_ref.trim();
        let stripped_drv = strip_drv_output_spec(trimmed);
        if stripped_drv.starts_with("/nix/store/") && stripped_drv.ends_with(".drv") {
            return Ok(DrvPath::from(stripped_drv));
        }

        let resolved = resolve_toplevel_eval_ref(trimmed);
        let drv = self
            .run_eval_raw(&resolved, extra, false, cancel.clone())
            .await?;

        // Nix flake `eval-cache` can return a cached `.drv` path string after GC deleted the
        // actual file from `/nix/store/`; re-evaluating with `--option eval-cache false` forces
        // instantiation so downstream `dry_run_plan` and `load_derivations` find the file.
        if drv.starts_with("/nix/store/")
            && !Path::new(&drv).exists()
            && !has_disable_eval_cache_flag(&extra.eval_args)
        {
            let refreshed = self.run_eval_raw(&resolved, extra, true, cancel).await?;
            return Ok(DrvPath(refreshed));
        }

        Ok(DrvPath(drv))
    }

    async fn dry_run_plan(
        &self,
        top_drv: &DrvPath,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DryRunPlan> {
        if is_cancelled(&cancel) {
            bail!("nix build --dry-run cancelled");
        }

        let target = format!("{}^*", strip_drv_output_spec(top_drv.as_str()));
        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        // Pass `--max-jobs 1` and clear remote builders so dry-run plans strictly locally even
        // when the daemon has `max-jobs = 0` or remote builders configured.
        cmd.env("LC_ALL", "C")
            .arg("build")
            .args(&extra.build_args)
            .args([
                "--dry-run",
                "--no-link",
                "--max-jobs",
                "1",
                "--option",
                "builders",
                "",
                "--log-format",
                "raw",
                &target,
            ]);

        let mut stderr_lines = Vec::new();
        let res = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            stderr_lines.push(line);
            std::future::ready(())
        })
        .await
        .with_context(|| {
            format!(
                "failed to spawn '{}' build --dry-run for {target}",
                self.nix_bin.display()
            )
        })?;

        if res.termination != TerminationKind::Exited {
            bail!("nix build --dry-run for {target} cancelled");
        }
        if res.exit_code != 0 {
            let tail_start = stderr_lines.len().saturating_sub(16);
            bail!(
                "nix build --dry-run for {target} failed (exit {}): {}",
                res.exit_code,
                stderr_lines[tail_start..].join(" | ")
            );
        }

        let stderr = stderr_lines.join("\n");
        let plan = parse_dry_run_output(&stderr);
        if plan.to_build.is_empty() && plan.to_fetch.is_empty() && !res.stdout.trim().is_empty() {
            return Ok(parse_dry_run_output(&res.stdout));
        }
        Ok(plan)
    }

    async fn prefetch_substitutes(
        &self,
        paths: &[StorePath],
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }

        let prefetch_extra = filter_build_args_for_prefetch(&extra.build_args);

        for chunk in paths.chunks(self.prefetch_batch_size) {
            if is_cancelled(&cancel) {
                bail!("substitute prefetch cancelled");
            }

            let mut cmd = Command::new(&self.nix_bin);
            self.apply_nix_config(&mut cmd);
            cmd.arg("build").args(&prefetch_extra).args([
                "--no-link",
                "--max-jobs",
                "0",
                "--option",
                "builders",
                "",
            ]);
            for path in chunk {
                cmd.arg(path.as_str());
            }

            let mut stderr_tail = Vec::new();
            let res = run_piped_command(&mut cmd, cancel.clone(), self.grace_period, |line| {
                push_tail(&mut stderr_tail, line, 32);
                std::future::ready(())
            })
            .await
            .context("failed running substitute prefetch batch")?;

            if res.termination != TerminationKind::Exited {
                bail!("substitute prefetch cancelled");
            }
            if res.exit_code != 0 {
                bail!(
                    "substitute prefetch batch ({} paths) failed with exit {}: {}",
                    chunk.len(),
                    res.exit_code,
                    stderr_tail.join(" | ")
                );
            }
        }

        Ok(())
    }

    async fn load_derivations(&self, drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>> {
        let unique: Vec<DrvPath> = {
            let mut seen = HashSet::with_capacity(drvs.len());
            drvs.iter()
                .filter(|d| seen.insert((*d).clone()))
                .cloned()
                .collect()
        };

        tokio::task::spawn_blocking(move || {
            let mut map = BTreeMap::new();
            for drv in unique {
                let meta = parse_drv_file(&drv)
                    .map_err(|err| anyhow!("failed to parse derivation {}: {err}", drv.as_str()))?;
                map.insert(drv, meta);
            }
            Ok(map)
        })
        .await
        .context("derivation parsing task panicked")?
    }

    async fn run_build(
        &self,
        req: BuildRequest,
        tx: mpsc::Sender<WorkerEvent>,
        cancel: BuildCancel,
    ) -> Result<BuildOutcome> {
        if is_cancelled(&cancel) {
            return Ok(BuildOutcome {
                drv_path: req.drv_path,
                exit_code: 130,
                succeeded: false,
                preempted: false,
                cancelled: true,
                wall_sec: 0.0,
                phase_durations: BTreeMap::new(),
                phase_timeline: Vec::new(),
                last_phase: None,
                detected_flags: DetectedFlags::default(),
                log_tail: Vec::new(),
                realized_outputs: BTreeMap::new(),
                cgroup_summary: None,
                attribution_source: AttributionSource::LogOnly,
                telemetry_completeness: TelemetryCompleteness::LogOnly,
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
            });
        }

        if let Some(ref link) = req.out_link
            && let Some(parent) = link.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create out-link parent directory {}",
                    parent.display()
                )
            })?;
        }

        let target = format_build_target(&req.drv_path, &req.outputs);
        let cores = req.cores.max(1).to_string();

        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        // Forward passthrough args before pacer's authoritative flags so Nix's last-flag-wins
        // precedence always preserves worker isolation and log formatting.
        cmd.arg("build").args(&req.extra_args.build_args).args([
            "--log-format",
            "internal-json",
            "-v",
            "-L",
        ]);
        match &req.out_link {
            Some(link) => {
                cmd.arg("--out-link").arg(link);
            }
            None => {
                cmd.arg("--no-link");
            }
        }
        cmd.args([
            "--max-jobs",
            "1",
            "--cores",
            &cores,
            "--option",
            "builders",
            "",
            &target,
        ]);

        let started = Instant::now();
        let started_unix_ms = unix_now_ms();
        let mut parser =
            LogStreamParser::new(req.drv_path.clone(), started).with_start_unix_ms(started_unix_ms);

        let result = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            let maybe_ev = parser.process_line(&line);
            let tx = tx.clone();
            async move {
                if let Some(ev) = maybe_ev {
                    let _ = tx.send(ev).await;
                }
            }
        })
        .await
        .with_context(|| format!("failed executing nix build for {target}"))?;

        let summary = parser.finish();
        let wall_sec = started.elapsed().as_secs_f64();
        let cancelled = result.termination != TerminationKind::Exited;
        let succeeded = !cancelled && result.exit_code == 0;
        let realized_outputs = if succeeded {
            req.out_link
                .as_deref()
                .map(read_out_link_outputs)
                .unwrap_or_default()
        } else {
            BTreeMap::new()
        };

        Ok(BuildOutcome {
            drv_path: req.drv_path,
            exit_code: result.exit_code,
            succeeded,
            preempted: false,
            cancelled,
            wall_sec,
            phase_durations: summary.phase_durations,
            phase_timeline: summary.phase_timeline,
            last_phase: summary.last_phase,
            detected_flags: summary.detected_flags,
            log_tail: summary.log_tail,
            realized_outputs,
            cgroup_summary: None,
            attribution_source: AttributionSource::LogOnly,
            telemetry_completeness: TelemetryCompleteness::LogOnly,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
        })
    }

    async fn resolve_out_path(
        &self,
        top_drv: &DrvPath,
        out_link: &Path,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<StorePath> {
        if is_cancelled(&cancel) {
            bail!("resolve_out_path cancelled");
        }

        if let Some(parent) = out_link.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create out-link parent directory {}",
                    parent.display()
                )
            })?;
        }

        let clean_drv = strip_drv_output_spec(top_drv.as_str());
        let default_output = select_primary_output_name(top_drv);
        let target = format!("{clean_drv}^{default_output}");
        let resolve_extra = filter_build_args_for_resolve(&extra.build_args);

        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        cmd.arg("build")
            .args(&resolve_extra)
            .args([
                "--max-jobs",
                "0",
                "--option",
                "builders",
                "",
                "--option",
                "substitute",
                "false",
                "--out-link",
            ])
            .arg(out_link)
            .args(["--print-out-paths", &target]);

        let mut stderr_tail = Vec::new();
        let res = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            push_tail(&mut stderr_tail, line, 32);
            std::future::ready(())
        })
        .await
        .with_context(|| format!("failed resolving realized output path for {target}"))?;

        if res.termination != TerminationKind::Exited {
            bail!("resolve_out_path for {target} cancelled");
        }
        if res.exit_code != 0 {
            bail!(
                "resolve_out_path for {target} failed (exit {}): {}",
                res.exit_code,
                stderr_tail.join(" | ")
            );
        }

        let mut link_outputs = read_out_link_outputs(out_link);
        let resolved = link_outputs
            .remove(&default_output)
            .or_else(|| link_outputs.into_values().next())
            .or_else(|| {
                res.stdout
                    .lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .map(StorePath::from)
            })
            .ok_or_else(|| {
                anyhow!("nix build --print-out-paths produced no output path for {target}")
            })?;

        if !resolved.as_str().starts_with("/nix/store/") {
            bail!(
                "resolve_out_path returned unexpected store path {:?} for {target}",
                resolved.as_str()
            );
        }

        Ok(resolved)
    }
}

/// Parses `nix store info --json` or `nix store ping --json` output polymorphically across
/// Nix 2.33–2.36+ (`"trusted": true | false | 1 | 0`). Returns `Ok(None)` when `"trusted"`
/// is absent or `null`.
pub fn parse_store_trust_json(
    raw_json: &str,
    user: &str,
) -> std::result::Result<Option<TrustStatus>, serde_json::Error> {
    let root: Value = serde_json::from_str(raw_json)?;
    let Some(trusted) = root.get("trusted") else {
        return Ok(None);
    };

    match trusted {
        Value::Null => Ok(None),
        Value::Bool(true) => Ok(Some(TrustStatus::Trusted)),
        Value::Bool(false) => Ok(Some(TrustStatus::Untrusted {
            user: user.to_owned(),
            detail: "nix store reported trusted=false for current user".to_owned(),
        })),
        Value::Number(n) if n.as_u64() == Some(1) => Ok(Some(TrustStatus::Trusted)),
        Value::Number(n) if n.as_u64() == Some(0) => Ok(Some(TrustStatus::Untrusted {
            user: user.to_owned(),
            detail: "nix store reported trusted=0 for current user".to_owned(),
        })),
        other => Ok(Some(TrustStatus::Unknown(format!(
            "unexpected 'trusted' value in nix store JSON: {other}"
        )))),
    }
}

/// Parses `nix config show --json` into `DaemonConfig` and resolves `static_build_users`
/// from `/etc/group` + `/etc/passwd` when `!auto_allocate_uids` and `build-users-group` is set.
pub fn parse_daemon_config_json(raw_json: &str) -> Result<DaemonConfig> {
    let mut cfg = parse_daemon_config_json_only(raw_json)?;
    if !cfg.auto_allocate_uids
        && let Some(ref group) = cfg.build_users_group
        && !group.is_empty()
    {
        cfg.static_build_users = count_unix_group_members(group);
    }
    Ok(cfg)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreConnectionMode {
    Daemon,
    Local,
    Auto,
}

fn classify_store_uri(uri: &str) -> StoreConnectionMode {
    let trimmed = uri.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        return StoreConnectionMode::Auto;
    }
    if trimmed.eq_ignore_ascii_case("daemon") || trimmed.starts_with("unix://") {
        return StoreConnectionMode::Daemon;
    }
    StoreConnectionMode::Local
}

fn resolve_store_connection_mode(
    store_setting: Option<&str>,
    nix_remote_env: Option<&str>,
) -> StoreConnectionMode {
    if let Some(store) = store_setting {
        let mode = classify_store_uri(store);
        if mode != StoreConnectionMode::Auto {
            return mode;
        }
    }
    if let Some(remote) = nix_remote_env {
        let mode = classify_store_uri(remote);
        if mode != StoreConnectionMode::Auto {
            return mode;
        }
    }
    StoreConnectionMode::Auto
}

/// Determines whether Nix is operating against a multi-user `nix-daemon` rather than a local
/// single-user store.
pub fn is_nix_daemon_active(
    store_setting: Option<&str>,
    nix_remote_env: Option<&str>,
    daemon_socket_exists: bool,
) -> bool {
    match resolve_store_connection_mode(store_setting, nix_remote_env) {
        StoreConnectionMode::Daemon => true,
        StoreConnectionMode::Local => false,
        StoreConnectionMode::Auto => daemon_socket_exists,
    }
}

/// Extracts the last `build-users-group` setting from raw `nix.conf` contents.
///
/// Returns `None` when omitted, `Some("")` when explicitly cleared (`build-users-group =`),
/// or `Some("<group>")` when set to a group name.
pub fn parse_nix_conf_build_users_group(contents: &str) -> Option<String> {
    let mut resolved = None;
    for line in logical_nix_conf_lines(contents) {
        if let Some((key, value)) = line.split_once('=')
            && key.trim() == "build-users-group"
        {
            resolved = Some(value.trim().to_owned());
        }
    }
    resolved
}

fn read_nix_conf_build_users_group(path: &Path) -> Option<String> {
    let mut visited = HashSet::new();
    let mut resolved = None;
    collect_nix_conf_build_users_group(path, 0, &mut visited, &mut resolved);
    resolved
}

fn collect_nix_conf_build_users_group(
    path: &Path,
    depth: usize,
    visited: &mut HashSet<PathBuf>,
    resolved: &mut Option<String>,
) {
    if depth > MAX_NIX_CONF_INCLUDE_DEPTH {
        return;
    }
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !visited.insert(canonical) {
        return;
    }
    let Ok(contents) = std::fs::read_to_string(path) else {
        return;
    };

    for line in logical_nix_conf_lines(&contents) {
        if let Some(include_target) = parse_nix_conf_include_path(&line) {
            let include_path = if Path::new(include_target).is_absolute() {
                PathBuf::from(include_target)
            } else {
                path.parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(include_target)
            };
            collect_nix_conf_build_users_group(&include_path, depth + 1, visited, resolved);
            continue;
        }
        if let Some((key, value)) = line.split_once('=')
            && key.trim() == "build-users-group"
        {
            *resolved = Some(value.trim().to_owned());
        }
    }
}

fn parse_nix_conf_include_path(line: &str) -> Option<&str> {
    let rest = line
        .strip_prefix("include")
        .or_else(|| line.strip_prefix("!include"))?;
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let target = rest.trim();
    if target.is_empty() {
        None
    } else {
        Some(target)
    }
}

fn logical_nix_conf_lines(contents: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut continuing = false;

    for raw_line in contents.lines() {
        let without_comment = match raw_line.split_once('#') {
            Some((before, _)) => before,
            None => raw_line,
        };
        let trimmed_end = without_comment.trim_end();

        if !continuing && trimmed_end.trim().is_empty() {
            continue;
        }

        let has_continuation = trimmed_end.ends_with('\\');
        let piece = if has_continuation {
            trimmed_end.strip_suffix('\\').unwrap_or(trimmed_end).trim()
        } else {
            trimmed_end.trim()
        };

        if !piece.is_empty() {
            if !current.is_empty() {
                current.push(' ');
            }
            current.push_str(piece);
        }

        if has_continuation {
            continuing = true;
        } else {
            continuing = false;
            if !current.is_empty() {
                lines.push(std::mem::take(&mut current));
            }
        }
    }

    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

/// Resolves static build users on multi-user `nix-daemon` hosts when unprivileged
/// `nix config show --json` reports an empty `build-users-group` (Nix defaults
/// `build-users-group` to `"nixbld"` only when running as root, and `""` otherwise).
pub fn resolve_multi_user_build_users_fallback(
    cfg: &mut DaemonConfig,
    daemon_active: bool,
    nix_conf_build_users_group: Option<&str>,
    etc_group: Option<&str>,
    etc_passwd: Option<&str>,
) {
    if cfg.auto_allocate_uids || !daemon_active {
        return;
    }

    let already_has_group = cfg
        .build_users_group
        .as_deref()
        .is_some_and(|group| !group.trim().is_empty());
    if already_has_group {
        return;
    }

    let candidate_group = match nix_conf_build_users_group {
        // Explicit `build-users-group =` in nix.conf intentionally disables build users.
        Some(explicit) if explicit.trim().is_empty() => return,
        Some(explicit) => explicit.trim(),
        // Omitted in nix.conf -> root nix-daemon uses its built-in default `"nixbld"`.
        None => DEFAULT_BUILD_USERS_GROUP,
    };

    cfg.build_users_group = Some(candidate_group.to_owned());

    if let Some(group_contents) = etc_group
        && let Some(count) =
            count_group_members_from_contents(candidate_group, group_contents, etc_passwd)
    {
        cfg.static_build_users = Some(count);
    }
}

fn parse_store_setting_from_json(raw_json: &str) -> Option<String> {
    let root: Value = serde_json::from_str(raw_json).ok()?;
    extract_setting(&root, "store")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_owned())
}

fn apply_host_multi_user_build_users_fallback(cfg: &mut DaemonConfig, store_setting: Option<&str>) {
    if cfg.auto_allocate_uids
        || cfg
            .build_users_group
            .as_deref()
            .is_some_and(|group| !group.trim().is_empty())
    {
        return;
    }

    let nix_remote = std::env::var("NIX_REMOTE").ok();
    let daemon_active = match resolve_store_connection_mode(store_setting, nix_remote.as_deref()) {
        StoreConnectionMode::Daemon => true,
        StoreConnectionMode::Local => false,
        StoreConnectionMode::Auto => default_daemon_socket_exists(),
    };
    if !daemon_active {
        return;
    }

    let nix_conf_group = read_nix_conf_build_users_group(&system_nix_conf_path());
    let (etc_group, etc_passwd) = read_unix_group_and_passwd();
    resolve_multi_user_build_users_fallback(
        cfg,
        daemon_active,
        nix_conf_group.as_deref(),
        etc_group.as_deref(),
        etc_passwd.as_deref(),
    );
}

fn system_nix_conf_path() -> PathBuf {
    if let Some(conf_dir) = std::env::var_os("NIX_CONF_DIR")
        && !conf_dir.is_empty()
    {
        return PathBuf::from(conf_dir).join("nix.conf");
    }
    PathBuf::from(DEFAULT_NIX_CONF_PATH)
}

#[cfg(unix)]
fn default_daemon_socket_path() -> PathBuf {
    if let Some(path) = std::env::var_os("NIX_DAEMON_SOCKET_PATH")
        && !path.is_empty()
    {
        return PathBuf::from(path);
    }
    if let Some(state_dir) = std::env::var_os("NIX_STATE_DIR")
        && !state_dir.is_empty()
    {
        return PathBuf::from(state_dir).join("daemon-socket/socket");
    }
    PathBuf::from(DEFAULT_DAEMON_SOCKET_PATH)
}

#[cfg(unix)]
fn default_daemon_socket_exists() -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::metadata(default_daemon_socket_path()).is_ok_and(|meta| meta.file_type().is_socket())
}

#[cfg(not(unix))]
fn default_daemon_socket_exists() -> bool {
    false
}

#[cfg(unix)]
fn read_unix_group_and_passwd() -> (Option<String>, Option<String>) {
    (
        std::fs::read_to_string("/etc/group").ok(),
        std::fs::read_to_string("/etc/passwd").ok(),
    )
}

#[cfg(not(unix))]
fn read_unix_group_and_passwd() -> (Option<String>, Option<String>) {
    (None, None)
}

fn parse_daemon_config_json_only(raw_json: &str) -> Result<DaemonConfig> {
    let root: Value =
        serde_json::from_str(raw_json).context("failed to parse `nix config show --json`")?;
    if !root.is_object() {
        bail!("expected JSON object from `nix config show --json`");
    }

    let use_cgroups = parse_bool_setting(extract_setting(&root, "use-cgroups"));
    let cgroups_experimental_enabled =
        parse_cgroups_experimental_enabled(extract_setting(&root, "experimental-features"));
    let auto_allocate_uids =
        parse_bool_setting(extract_setting(&root, "auto-allocate-uids")).unwrap_or(false);
    // Preserve explicit empty `""` (single-user Nix store) as `Some("")` instead of `None`.
    let build_users_group = extract_setting(&root, "build-users-group")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_owned());
    let cores = parse_u16_setting(extract_setting(&root, "cores")).unwrap_or(0);
    let max_jobs = parse_max_jobs_setting(extract_setting(&root, "max-jobs"));
    let has_remote_builders = has_non_empty_builders(extract_setting(&root, "builders"))
        || has_non_empty_builders(extract_setting(&root, "extra-builders"));

    Ok(DaemonConfig {
        use_cgroups,
        cgroups_experimental_enabled,
        auto_allocate_uids,
        build_users_group,
        static_build_users: None,
        cores,
        max_jobs,
        has_remote_builders,
    })
}

fn parse_cgroups_experimental_enabled(val: Option<&Value>) -> Option<bool> {
    match val? {
        Value::Array(items) => Some(items.iter().any(|item| {
            item.as_str()
                .is_some_and(|s| s.split_whitespace().any(|tok| tok == "cgroups"))
        })),
        Value::String(s) => Some(s.split_whitespace().any(|tok| tok == "cgroups")),
        _ => None,
    }
}

fn extract_setting<'a>(root: &'a Value, key: &str) -> Option<&'a Value> {
    let entry = root.get(key)?;
    if let Some(obj) = entry.as_object() {
        obj.get("value")
    } else {
        Some(entry)
    }
}

fn parse_bool_setting(val: Option<&Value>) -> Option<bool> {
    match val? {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => match n.as_u64() {
            Some(1) => Some(true),
            Some(0) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_u16_setting(val: Option<&Value>) -> Option<u16> {
    match val? {
        Value::Number(n) => n.as_u64().map(|v| v.min(u64::from(u16::MAX)) as u16),
        Value::String(s) => s.trim().parse::<u16>().ok(),
        _ => None,
    }
}

fn parse_max_jobs_setting(val: Option<&Value>) -> Option<u16> {
    match val? {
        Value::Number(n) => n.as_u64().map(|v| v.min(u64::from(u16::MAX)) as u16),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
                None
            } else {
                trimmed.parse::<u16>().ok()
            }
        }
        _ => None,
    }
}

fn has_non_empty_builders(val: Option<&Value>) -> bool {
    match val {
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Array(items)) => items
            .iter()
            .any(|item| item.as_str().is_some_and(|s| !s.trim().is_empty())),
        _ => false,
    }
}

/// Counts unique members of `group_name` across `/etc/group` supplementary lists and
/// `/etc/passwd` primary GIDs without shelling out or using `unsafe`.
pub fn count_group_members_from_contents(
    group_name: &str,
    etc_group: &str,
    etc_passwd: Option<&str>,
) -> Option<u16> {
    let target = group_name.trim();
    if target.is_empty() {
        return None;
    }

    let mut found_group = false;
    let mut target_gids: HashSet<u32> = HashSet::new();
    let mut members: HashSet<String> = HashSet::new();

    for line in etc_group.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split(':');
        let (Some(name), Some(_pw), Some(gid_str), Some(member_list)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if name != target {
            continue;
        }
        found_group = true;
        if let Ok(gid) = gid_str.trim().parse::<u32>() {
            target_gids.insert(gid);
        }
        for member in member_list.split(',') {
            let m = member.trim();
            if !m.is_empty() {
                members.insert(m.to_owned());
            }
        }
    }

    if !found_group {
        return None;
    }

    if let Some(passwd) = etc_passwd
        && !target_gids.is_empty()
    {
        for line in passwd.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut fields = trimmed.split(':');
            let (Some(user), Some(_pw), Some(_uid), Some(gid_str)) =
                (fields.next(), fields.next(), fields.next(), fields.next())
            else {
                continue;
            };
            if let Ok(gid) = gid_str.trim().parse::<u32>()
                && target_gids.contains(&gid)
            {
                let u = user.trim();
                if !u.is_empty() {
                    members.insert(u.to_owned());
                }
            }
        }
    }

    if members.is_empty() {
        None
    } else {
        Some(members.len().min(usize::from(u16::MAX)) as u16)
    }
}

#[cfg(unix)]
pub fn count_unix_group_members(group_name: &str) -> Option<u16> {
    let etc_group = std::fs::read_to_string("/etc/group").ok()?;
    let etc_passwd = std::fs::read_to_string("/etc/passwd").ok();
    count_group_members_from_contents(group_name, &etc_group, etc_passwd.as_deref())
}

#[cfg(not(unix))]
pub fn count_unix_group_members(_group_name: &str) -> Option<u16> {
    None
}

fn has_disable_eval_cache_flag(eval_args: &[String]) -> bool {
    if eval_args.iter().any(|a| a == "--no-eval-cache") {
        return true;
    }
    eval_args
        .windows(3)
        .any(|w| w[0] == "--option" && w[1] == "eval-cache" && w[2] == "false")
}

fn select_primary_output_name(top_drv: &DrvPath) -> String {
    if let Ok(meta) = parse_drv_file(top_drv) {
        if meta.outputs.contains_key("out") {
            return "out".to_owned();
        }
        if let Some(first) = meta.outputs.keys().next() {
            return first.clone();
        }
    }
    "out".to_owned()
}

fn is_cancelled(cancel: &BuildCancel) -> bool {
    cancel.graceful.is_cancelled() || cancel.force.is_cancelled()
}

fn push_tail(tail: &mut Vec<String>, line: String, cap: usize) {
    if tail.len() >= cap {
        tail.remove(0);
    }
    tail.push(line);
}

fn current_username() -> String {
    #[cfg(unix)]
    {
        let uid = unsafe { libc::geteuid() };
        if let Ok(passwd) = std::fs::read_to_string("/etc/passwd")
            && let Some(name) = username_for_uid_in_passwd(&passwd, uid)
        {
            return name;
        }
        for key in ["USER", "LOGNAME"] {
            if let Ok(val) = std::env::var(key) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_owned();
                }
            }
        }
        format!("uid:{uid}")
    }
    #[cfg(not(unix))]
    {
        for key in ["USER", "LOGNAME", "USERNAME"] {
            if let Ok(val) = std::env::var(key) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_owned();
                }
            }
        }
        "unknown".to_owned()
    }
}

#[cfg(unix)]
fn username_for_uid_in_passwd(passwd: &str, target_uid: u32) -> Option<String> {
    for line in passwd.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split(':');
        let (Some(user), Some(_pw), Some(uid_str)) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if uid_str.trim().parse::<u32>().ok() == Some(target_uid) {
            let u = user.trim();
            if !u.is_empty() {
                return Some(u.to_owned());
            }
        }
    }
    None
}

/// Expands bare `.#<host>` (including quoted dotted hostnames like `.#"host.example.com"`)
/// to `.#nixosConfigurations.<host>.config.system.build.toplevel.drvPath` while preserving
/// explicit `.#nixosConfigurations...`, `.#packages...`, and already-suffixed `.drvPath` refs.
pub fn resolve_toplevel_eval_ref(flake_ref: &str) -> String {
    let trimmed = flake_ref.trim();
    let Some((base, attr)) = trimmed.split_once('#') else {
        return trimmed.to_owned();
    };
    if attr.is_empty() || attr.ends_with(".drvPath") {
        return trimmed.to_owned();
    }

    if let Some(rest) = attr.strip_prefix("nixosConfigurations.") {
        if has_unquoted_dot(rest) {
            return format!("{base}#{attr}.drvPath");
        }
        return format!("{base}#nixosConfigurations.{rest}.config.system.build.toplevel.drvPath");
    }

    if FLAKE_OUTPUT_PREFIXES
        .iter()
        .any(|prefix| attr.starts_with(prefix))
    {
        return format!("{base}#{attr}.drvPath");
    }

    if !has_unquoted_dot(attr) {
        return format!("{base}#nixosConfigurations.{attr}.config.system.build.toplevel.drvPath");
    }

    format!("{base}#{attr}.drvPath")
}

fn has_unquoted_dot(attr: &str) -> bool {
    let mut in_quotes = false;
    let mut escaped = false;
    for ch in attr.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            '.' if !in_quotes => return true,
            _ => {}
        }
    }
    false
}

pub fn format_build_target(drv_path: &DrvPath, outputs: &[String]) -> String {
    let clean = strip_drv_output_spec(drv_path.as_str());
    if outputs.is_empty() {
        format!("{clean}^*")
    } else {
        format!("{clean}^{}", outputs.join(","))
    }
}

/// Parses `LC_ALL=C nix build --dry-run --no-link --max-jobs 1 --log-format raw` output into
/// `DryRunPlan`, stripping `!out,dev`, `^out,dev`, `^*`, and `(outputs: ...)` suffixes while
/// capturing explicit required outputs when Nix prints them.
pub fn parse_dry_run_output(output: &str) -> DryRunPlan {
    #[derive(Copy, Clone, PartialEq, Eq)]
    enum Section {
        None,
        Build,
        Fetch,
    }

    let mut plan = DryRunPlan::default();
    let mut seen_builds = HashSet::new();
    let mut seen_fetches = HashSet::new();
    let mut section = Section::None;

    for raw_line in output.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            section = Section::None;
            continue;
        }

        let is_indented = raw_line.starts_with(' ') || raw_line.starts_with('\t');
        if !is_indented {
            if is_build_section_header(trimmed) {
                section = Section::Build;
            } else if is_fetch_section_header(trimmed) {
                section = Section::Fetch;
            } else {
                section = Section::None;
            }
            continue;
        }

        match section {
            Section::Build => {
                if let Some((drv, outputs)) = parse_dry_run_build_entry(trimmed) {
                    if !outputs.is_empty() {
                        let entry = plan.required_outputs.entry(drv.clone()).or_default();
                        for out in outputs {
                            if !entry.contains(&out) {
                                entry.push(out);
                            }
                        }
                    }
                    if seen_builds.insert(drv.clone()) {
                        plan.to_build.push(drv);
                    }
                }
            }
            Section::Fetch => {
                if trimmed.starts_with('/') {
                    let path =
                        StorePath::from(trimmed.split_whitespace().next().unwrap_or(trimmed));
                    if seen_fetches.insert(path.clone()) {
                        plan.to_fetch.push(path);
                    }
                }
            }
            Section::None => {}
        }
    }

    plan
}

fn is_build_section_header(line: &str) -> bool {
    (line.starts_with("this derivation will be built:")
        || (line.starts_with("these ") && line.contains("derivations will be built:")))
        && line.ends_with(':')
}

fn is_fetch_section_header(line: &str) -> bool {
    (line.starts_with("this path will be fetched")
        || (line.starts_with("these ") && line.contains("paths will be fetched")))
        && line.ends_with(':')
}

fn parse_dry_run_build_entry(entry: &str) -> Option<(DrvPath, Vec<String>)> {
    if !entry.starts_with('/') {
        return None;
    }

    // Only parse parenthetical annotations as outputs when explicitly labeled `(outputs: ...)`;
    // ignore other parenthetical tags like `(big-parallel)` or `(x86_64-linux)`.
    let (head, paren_outputs) = if let Some((left, right)) = entry.split_once(" (") {
        let inner = right.trim_end_matches(')').trim();
        let parsed = inner
            .strip_prefix("outputs:")
            .map(parse_output_names)
            .unwrap_or_default();
        (left.trim(), parsed)
    } else {
        (entry, Vec::new())
    };

    let (drv_str, suffix_outputs) = if let Some((path, outs)) = head.split_once('^') {
        (path, parse_output_names(outs))
    } else if let Some((path, outs)) = head.split_once('!') {
        (path, parse_output_names(outs))
    } else {
        (head, Vec::new())
    };

    if !drv_str.ends_with(".drv") {
        return None;
    }

    let mut outputs = suffix_outputs;
    for out in paren_outputs {
        if !outputs.contains(&out) {
            outputs.push(out);
        }
    }
    Some((DrvPath::from(drv_str), outputs))
}

fn parse_output_names(raw: &str) -> Vec<String> {
    let mut outputs = Vec::new();
    for part in raw.split([',', ' ']) {
        let token = part.trim();
        if !token.is_empty() && token != "*" && !outputs.iter().any(|o| o == token) {
            outputs.push(token.to_owned());
        }
    }
    outputs
}

fn strip_drv_output_spec(path: &str) -> &str {
    path.split_once('^')
        .or_else(|| path.split_once('!'))
        .map_or(path, |(drv, _)| drv)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_flake_shorthand_quoted_hosts_and_explicit_refs() {
        assert_eq!(
            resolve_toplevel_eval_ref(".#workstation"),
            ".#nixosConfigurations.workstation.config.system.build.toplevel.drvPath"
        );
        assert_eq!(
            resolve_toplevel_eval_ref("/etc/nixos#remote-host"),
            "/etc/nixos#nixosConfigurations.remote-host.config.system.build.toplevel.drvPath"
        );
        assert_eq!(
            resolve_toplevel_eval_ref(".#nixosConfigurations.workstation"),
            ".#nixosConfigurations.workstation.config.system.build.toplevel.drvPath"
        );
        assert_eq!(
            resolve_toplevel_eval_ref(r#".#nixosConfigurations."host.example.com""#),
            r#".#nixosConfigurations."host.example.com".config.system.build.toplevel.drvPath"#
        );
        assert_eq!(
            resolve_toplevel_eval_ref(r#".#"host.example.com""#),
            r#".#nixosConfigurations."host.example.com".config.system.build.toplevel.drvPath"#
        );
        assert_eq!(
            resolve_toplevel_eval_ref(
                r#".#nixosConfigurations."host.example.com".config.system.build.toplevel"#
            ),
            r#".#nixosConfigurations."host.example.com".config.system.build.toplevel.drvPath"#
        );
        assert_eq!(
            resolve_toplevel_eval_ref(
                ".#nixosConfigurations.workstation.config.system.build.toplevel.drvPath"
            ),
            ".#nixosConfigurations.workstation.config.system.build.toplevel.drvPath"
        );
        assert_eq!(
            resolve_toplevel_eval_ref(".#packages.x86_64-linux.hello"),
            ".#packages.x86_64-linux.hello.drvPath"
        );
        assert_eq!(
            resolve_toplevel_eval_ref(".#checks.x86_64-linux.pacer"),
            ".#checks.x86_64-linux.pacer.drvPath"
        );
    }

    #[test]
    fn parses_store_trust_json_polymorphically_for_bool_and_int() {
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":1,"url":"daemon"}"#, "alice").unwrap(),
            Some(TrustStatus::Trusted)
        );
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":true,"url":"daemon"}"#, "alice").unwrap(),
            Some(TrustStatus::Trusted)
        );
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":0}"#, "bob").unwrap(),
            Some(TrustStatus::Untrusted { ref user, .. }) if user == "bob"
        ));
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":false}"#, "bob").unwrap(),
            Some(TrustStatus::Untrusted { ref user, .. }) if user == "bob"
        ));
        assert_eq!(
            parse_store_trust_json(r#"{"trusted":null}"#, "bob").unwrap(),
            None
        );
        assert_eq!(
            parse_store_trust_json(r#"{"url":"local"}"#, "bob").unwrap(),
            None
        );
        assert!(matches!(
            parse_store_trust_json(r#"{"trusted":2}"#, "bob").unwrap(),
            Some(TrustStatus::Unknown(_))
        ));
        assert!(parse_store_trust_json("not json", "bob").is_err());
    }

    #[test]
    fn parses_daemon_config_json_including_auto_max_jobs_experimental_and_single_user_store() {
        let local_json = r#"{
            "use-cgroups": { "value": true },
            "experimental-features": { "value": ["nix-command", "flakes", "cgroups"] },
            "auto-allocate-uids": { "value": false },
            "build-users-group": { "value": "nixbld" },
            "cores": { "value": 0 },
            "max-jobs": { "value": "auto" },
            "builders": { "value": "   " },
            "extra-builders": { "value": "" }
        }"#;
        let local = parse_daemon_config_json_only(local_json).unwrap();
        assert_eq!(local.use_cgroups, Some(true));
        assert_eq!(local.cgroups_experimental_enabled, Some(true));
        assert_eq!(local.effective_use_cgroups(), Some(true));
        assert!(!local.auto_allocate_uids);
        assert_eq!(local.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(local.cores, 0);
        assert_eq!(local.max_jobs, None);
        assert!(!local.has_remote_builders);

        // `use-cgroups = true` without `"cgroups"` in `experimental-features` must report inert.
        let inert_cgroups_json = r#"{
            "use-cgroups": { "value": true },
            "experimental-features": { "value": "nix-command flakes" },
            "build-users-group": { "value": "" }
        }"#;
        let inert = parse_daemon_config_json(inert_cgroups_json).unwrap();
        assert_eq!(inert.use_cgroups, Some(true));
        assert_eq!(inert.cgroups_experimental_enabled, Some(false));
        assert_eq!(inert.effective_use_cgroups(), Some(false));
        assert_eq!(inert.build_users_group.as_deref(), Some(""));
        assert_eq!(inert.static_build_users, None);

        let remote_json = r#"{
            "use-cgroups": { "value": false },
            "auto-allocate-uids": { "value": true },
            "build-users-group": { "value": "nixbld" },
            "cores": { "value": 14 },
            "max-jobs": { "value": 0 },
            "builders": { "value": "" },
            "extra-builders": { "value": "ssh-ng://builder x86_64-linux" }
        }"#;
        let remote = parse_daemon_config_json(remote_json).unwrap();
        assert_eq!(remote.use_cgroups, Some(false));
        assert_eq!(remote.cgroups_experimental_enabled, None);
        assert_eq!(remote.effective_use_cgroups(), Some(false));
        assert!(remote.auto_allocate_uids);
        assert_eq!(remote.static_build_users, None);
        assert_eq!(remote.cores, 14);
        assert_eq!(remote.max_jobs, Some(0));
        assert!(remote.has_remote_builders);

        let minimal = parse_daemon_config_json("{}").unwrap();
        assert_eq!(minimal.use_cgroups, None);
        assert_eq!(minimal.cgroups_experimental_enabled, None);
        assert_eq!(minimal.effective_use_cgroups(), None);
        assert_eq!(minimal.build_users_group, None);
    }

    #[test]
    fn counts_unix_group_members_across_etc_group_and_etc_passwd_deduplicated() {
        let etc_group = "\
# system groups
root:x:0:
nixbld:x:30000:nixbld1,nixbld2,nixbld3
emptygrp:x:30001:
splitgrp:x:30002:u1,u2
splitgrp:x:30002:u2,u3
";
        let etc_passwd = "\
root:x:0:0:System administrator:/root:/bin/sh
nixbld1:x:30001:30000:Nix build user 1:/var/empty:/sbin/nologin
nixbld4:x:30004:30000:Nix build user 4:/var/empty:/sbin/nologin
nixbld5:x:30005:30000:Nix build user 5:/var/empty:/sbin/nologin
other:x:1000:100:User:/home/other:/bin/bash
";
        assert_eq!(
            count_group_members_from_contents("nixbld", etc_group, Some(etc_passwd)),
            Some(5)
        );
        assert_eq!(
            count_group_members_from_contents("nixbld", etc_group, None),
            Some(3)
        );
        assert_eq!(
            count_group_members_from_contents("splitgrp", etc_group, Some(etc_passwd)),
            Some(3)
        );
        assert_eq!(
            count_group_members_from_contents("emptygrp", etc_group, Some(etc_passwd)),
            None
        );
        assert_eq!(
            count_group_members_from_contents("missing", etc_group, Some(etc_passwd)),
            None
        );
    }

    #[test]
    fn parses_dry_run_plan_and_ignores_non_output_parenthetical_tags() {
        let sample = "\
warning: Git tree '/home/user/nixos-config' is dirty
these 4 derivations will be built:
  /nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-openssl-3.4.0.drv!out,dev
  /nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-firefox-135.0.drv (outputs: out, man)
  /nix/store/cccccccccccccccccccccccccccccccc-kernel-6.18.drv (big-parallel)
  /nix/store/dddddddddddddddddddddddddddddddd-top.drv^*
this path will be fetched (1.23 MiB download, 4.56 MiB unpacked):
  /nix/store/11111111111111111111111111111111-glibc-2.40
";

        let plan = parse_dry_run_output(sample);
        assert_eq!(plan.to_build.len(), 4);
        assert_eq!(
            plan.to_build[2],
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-kernel-6.18.drv")
        );
        assert!(
            !plan.required_outputs.contains_key(&plan.to_build[2]),
            "non-output parenthetical tag must not be treated as required outputs"
        );
        assert_eq!(
            plan.required_outputs[&plan.to_build[0]],
            vec!["out".to_owned(), "dev".to_owned()]
        );
        assert_eq!(
            plan.required_outputs[&plan.to_build[1]],
            vec!["out".to_owned(), "man".to_owned()]
        );
        assert!(!plan.required_outputs.contains_key(&plan.to_build[3]));
        assert_eq!(plan.to_fetch.len(), 1);
    }

    #[test]
    fn formats_exact_or_wildcard_build_target() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo.drv");
        assert_eq!(
            format_build_target(&drv, &[]),
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo.drv^*"
        );
        assert_eq!(
            format_build_target(&drv, &["out".into(), "dev".into()]),
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo.drv^out,dev"
        );
    }

    #[test]
    fn parses_nix_conf_build_users_group_with_comments_continuations_and_overrides() {
        assert_eq!(
            parse_nix_conf_build_users_group("experimental-features = nix-command flakes\n"),
            None
        );
        assert_eq!(
            parse_nix_conf_build_users_group("# build-users-group = nixbld\ncores = 0\n"),
            None
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group = nixbld # default\n"),
            Some("nixbld".to_owned())
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group =   # explicitly empty\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_nix_conf_build_users_group(
                "build-users-group = nixbld\nbuild-users-group = custombld\n"
            ),
            Some("custombld".to_owned())
        );
        assert_eq!(
            parse_nix_conf_build_users_group("build-users-group = nixbld\nbuild-users-group =\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_nix_conf_build_users_group(
                "builders = \\\n  build-users-group = ignored\nbuild-users-group = \\\n  continued-grp\n"
            ),
            Some("continued-grp".to_owned())
        );
    }

    #[test]
    fn reads_nix_conf_includes_and_guards_against_cycles() {
        let dir = tempfile::TempDir::new().unwrap();
        let main_conf = dir.path().join("nix.conf");
        let custom_conf = dir.path().join("nix.custom.conf");
        let cycle_conf = dir.path().join("cycle.conf");

        std::fs::write(
            &main_conf,
            "build-users-group = nixbld\n!include nix.custom.conf\ninclude cycle.conf\n",
        )
        .unwrap();
        std::fs::write(&custom_conf, "build-users-group = custombld\n").unwrap();
        std::fs::write(&cycle_conf, "include nix.conf\n").unwrap();

        assert_eq!(
            read_nix_conf_build_users_group(&main_conf).as_deref(),
            Some("custombld")
        );
    }

    #[test]
    fn classifies_nix_daemon_active_state() {
        assert!(is_nix_daemon_active(Some("daemon"), None, false));
        assert!(is_nix_daemon_active(
            Some("unix:///nix/var/nix/daemon-socket/socket"),
            None,
            false
        ));
        assert!(!is_nix_daemon_active(Some("local"), None, true));
        assert!(!is_nix_daemon_active(
            Some("local?root=/tmp/store"),
            None,
            true
        ));
        assert!(!is_nix_daemon_active(Some("/tmp/store"), None, true));
        assert!(!is_nix_daemon_active(
            Some("ssh-ng://remote-host"),
            None,
            true
        ));
        assert!(is_nix_daemon_active(Some("auto"), Some("daemon"), false));
        assert!(!is_nix_daemon_active(Some("auto"), Some("local"), true));
        assert!(is_nix_daemon_active(Some("auto"), None, true));
        assert!(!is_nix_daemon_active(Some("auto"), None, false));
        assert!(is_nix_daemon_active(None, None, true));
        assert!(!is_nix_daemon_active(None, None, false));
    }

    #[test]
    fn multi_user_fallback_recovers_nixbld_and_preserves_single_user_and_explicit_empty() {
        use crate::types::HostCapabilities;

        let etc_group = "nixbld:x:30000:nixbld1,nixbld2\ncustombld:x:30001:cb1,cb2,cb3\n";
        let etc_passwd = "\
nixbld1:x:30001:30000:Nix build user 1:/var/empty:/sbin/nologin
nixbld3:x:30003:30000:Nix build user 3:/var/empty:/sbin/nologin
nixbld4:x:30004:30000:Nix build user 4:/var/empty:/sbin/nologin
";

        // 1. Multi-user daemon active, client reported empty build-users-group, nix.conf omitted
        //    the key (relying on root daemon's default `nixbld`).
        let mut cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(cfg.static_build_users, Some(4));
        let caps = HostCapabilities::default().with_daemon(cfg);
        assert_eq!(caps.effective_uid_cap(), Some(4));

        // 2. Multi-user daemon active, nix.conf specifies a custom build-users-group.
        let mut custom_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut custom_cfg,
            true,
            Some("custombld"),
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(custom_cfg.build_users_group.as_deref(), Some("custombld"));
        assert_eq!(custom_cfg.static_build_users, Some(3));

        // 3. Multi-user daemon active, but nix.conf explicitly sets `build-users-group =` (empty).
        let mut explicit_empty_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut explicit_empty_cfg,
            true,
            Some(""),
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(explicit_empty_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(explicit_empty_cfg.static_build_users, None);
        assert_eq!(
            HostCapabilities::default()
                .with_daemon(explicit_empty_cfg)
                .effective_uid_cap(),
            None
        );

        // 4. Single-user store (`daemon_active = false`) must NOT fall back even if /etc/group has nixbld.
        let mut single_user_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut single_user_cfg,
            false,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(single_user_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(single_user_cfg.static_build_users, None);

        // 5. `auto-allocate-uids = true` must never populate a static UID cap.
        let mut auto_uid_cfg = DaemonConfig {
            auto_allocate_uids: true,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut auto_uid_cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(auto_uid_cfg.build_users_group.as_deref(), Some(""));
        assert_eq!(auto_uid_cfg.static_build_users, None);

        // 6. Missing `build-users-group` (`None`) on active daemon also falls back to `nixbld`.
        let mut missing_key_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: None,
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut missing_key_cfg,
            true,
            None,
            Some(etc_group),
            Some(etc_passwd),
        );
        assert_eq!(missing_key_cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(missing_key_cfg.static_build_users, Some(4));

        // 7. Active daemon with NSS/SSSD users not present in `/etc/group` still records
        //    `build_users_group = Some("nixbld")` with `static_build_users = None` so `doctor`
        //    warns instead of falsely reporting a single-user store.
        let mut nss_cfg = DaemonConfig {
            auto_allocate_uids: false,
            build_users_group: Some(String::new()),
            static_build_users: None,
            ..Default::default()
        };
        resolve_multi_user_build_users_fallback(
            &mut nss_cfg,
            true,
            None,
            Some("root:x:0:\n"),
            None,
        );
        assert_eq!(nss_cfg.build_users_group.as_deref(), Some("nixbld"));
        assert_eq!(nss_cfg.static_build_users, None);
    }
}
