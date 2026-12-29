use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use tokio::process::Command;
use tokio::sync::mpsc;

use crate::nix::aterm::parse_drv_file;
use crate::nix::cli::{
    apply_env_sanitized_nix_config, apply_sanitized_nix_config, filter_build_args_for_prefetch,
    filter_build_args_for_resolve,
};
use crate::nix::daemon_config::{
    apply_host_multi_user_build_users_fallback, parse_store_setting_from_json,
};
pub use crate::nix::daemon_config::{
    count_group_members_from_contents, count_unix_group_members, is_nix_daemon_active,
    parse_daemon_config_json, parse_nix_conf_build_users_group, parse_store_trust_json,
    resolve_multi_user_build_users_fallback,
};
use crate::nix::gcroot::{GcRootGuard, allocate_link_path, read_out_link_outputs};
use crate::nix::is_valid_nix_drv_path;
use crate::nix::log_stream::LogStreamParser;
use crate::supervisor::child::{DEFAULT_GRACE_PERIOD, TerminationKind, run_piped_command};
use crate::types::{
    AttributionSource, BuildCancel, BuildOutcome, BuildRequest, DaemonConfig, DetectedFlags,
    DrvMeta, DrvPath, DryRunPlan, NixBackend, NixPassthroughArgs, OomAttributionSource, StorePath,
    TelemetryCompleteness, TrustStatus, WorkerEvent, unix_now_ms,
};

pub const DEFAULT_PREFETCH_BATCH_SIZE: usize = 200;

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
        // SAFETY: `geteuid()` is thread-safe, takes no pointers, and cannot fail.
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
        if is_raw_drv_target(trimmed) {
            return Ok(DrvPath::from(strip_drv_output_spec(trimmed)));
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

    async fn pin_drv_path(
        &self,
        top_drv: &DrvPath,
        out_link: &Path,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<()> {
        if is_cancelled(&cancel) {
            bail!("pin_drv_path cancelled");
        }

        let clean_top_drv = strip_drv_output_spec(top_drv.as_str()).trim();
        if !is_valid_nix_drv_path(clean_top_drv) {
            bail!(
                "invalid derivation path for GC root pinning: {:?}",
                top_drv.as_str()
            );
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

        // Guard cleanup up front so failures, cancellations, or an unexpected link target never
        // leave orphaned symlinks behind; disarmed only once the post-check succeeds.
        let guard = GcRootGuard::from_existing_link(out_link.to_path_buf());
        let pin_extra = filter_build_args_for_resolve(&extra.build_args);

        let mut cmd = Command::new(&self.nix_bin);
        self.apply_nix_config(&mut cmd);
        // A bare `/nix/store/....drv` (without `^...`) is a `DerivedPath::Opaque` in Nix 2.15+/Lix:
        // `nix build` validates its store presence and registers an indirect GC root pointing to
        // the `.drv` file itself without building outputs. Pinning `top_drv` protects the entire
        // transitive `inputDrvs` + `inputSrcs` closure regardless of `keep-derivations`.
        cmd.arg("build")
            .args(&pin_extra)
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
            .arg(clean_top_drv);

        let mut stderr_tail = Vec::new();
        let res = run_piped_command(&mut cmd, cancel, self.grace_period, |line| {
            push_tail(&mut stderr_tail, line, 32);
            std::future::ready(())
        })
        .await
        .with_context(|| format!("failed pinning derivation GC root for {clean_top_drv}"))?;

        if res.termination != TerminationKind::Exited {
            bail!("pin_drv_path for {clean_top_drv} cancelled");
        }
        if res.exit_code != 0 {
            bail!(
                "pin_drv_path for {clean_top_drv} failed (exit {}): {}",
                res.exit_code,
                stderr_tail.join(" | ")
            );
        }

        let linked = std::fs::read_link(out_link).with_context(|| {
            format!(
                "pin_drv_path did not create GC root symlink at {} for {clean_top_drv}",
                out_link.display()
            )
        })?;
        if linked != Path::new(clean_top_drv) {
            bail!(
                "pin_drv_path linked {} -> {}, expected {clean_top_drv}",
                out_link.display(),
                linked.display()
            );
        }

        let _ = guard.disarm();
        Ok(())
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
        gcroot_dir: Option<&Path>,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<Vec<PathBuf>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }

        if let Some(dir) = gcroot_dir {
            std::fs::create_dir_all(dir).with_context(|| {
                format!("failed to prepare GC root directory {}", dir.display())
            })?;
        }

        let prefetch_extra = filter_build_args_for_prefetch(&extra.build_args);
        let mut batch_guards: Vec<GcRootGuard> = Vec::new();

        for chunk in paths.chunks(self.prefetch_batch_size) {
            if is_cancelled(&cancel) {
                bail!("substitute prefetch cancelled");
            }

            let mut cmd = Command::new(&self.nix_bin);
            self.apply_nix_config(&mut cmd);
            cmd.arg("build").args(&prefetch_extra);
            match gcroot_dir {
                Some(dir) => {
                    let link_path = allocate_link_path(dir);
                    // Register cleanup before spawning so failures or cancellations unlink both
                    // partial symlinks in this batch and all earlier batches automatically.
                    batch_guards.push(GcRootGuard::from_existing_link(link_path.clone()));
                    cmd.arg("--out-link").arg(&link_path);
                }
                None => {
                    cmd.arg("--no-link");
                }
            }
            cmd.args(["--max-jobs", "0", "--option", "builders", ""]);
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

        Ok(batch_guards.into_iter().map(GcRootGuard::disarm).collect())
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

pub(crate) fn is_raw_drv_target(flake_ref: &str) -> bool {
    let stripped = strip_drv_output_spec(flake_ref.trim());
    stripped.starts_with("/nix/store/") && stripped.ends_with(".drv")
}

pub(crate) fn has_disable_eval_cache_flag(eval_args: &[String]) -> bool {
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
        // SAFETY: `geteuid()` is thread-safe, takes no pointers, and cannot fail.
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
    fn validates_raw_drv_targets_and_drv_paths() {
        assert!(is_raw_drv_target(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top.drv"
        ));
        assert!(is_raw_drv_target(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top.drv^*"
        ));
        assert!(!is_raw_drv_target(".#workstation"));
        assert!(!is_raw_drv_target(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-out"
        ));

        assert!(is_valid_nix_drv_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top.drv"
        ));
        assert!(!is_valid_nix_drv_path("/nix/store/.drv"));
        assert!(!is_valid_nix_drv_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-out"
        ));
        assert!(!is_valid_nix_drv_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top.drv^*"
        ));
        assert!(!is_valid_nix_drv_path(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-../top.drv"
        ));
        assert!(!is_valid_nix_drv_path("/nix/store/../top.drv"));
        assert!(!is_valid_nix_drv_path("/nix/store/sub/top.drv"));
        assert!(!is_valid_nix_drv_path("-bad.drv"));
    }
}
