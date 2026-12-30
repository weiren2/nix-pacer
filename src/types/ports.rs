use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::{
    Accelerator, BuildCancel, BuildOutcome, BuildRequest, CgroupSample, CgroupTarget, DaemonConfig,
    DeferReason, DrainTarget, DrvMeta, DrvPath, DryRunPlan, FailureReport, HostCapabilities,
    ModeSource, NixPassthroughArgs, PkgKey, PressureBand, RunOutcome, ScheduleMode, StorePath,
    SystemSnapshot, WorkerEvent,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrustStatus {
    Trusted,
    Untrusted { user: String, detail: String },
    Unknown(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActiveBuildSummary {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub mode: ScheduleMode,
    pub accelerator: Accelerator,
    pub is_mem_heavy: bool,
    pub cores: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_cores: Option<u16>,
    pub phase: Option<String>,
    pub elapsed_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_sec: Option<f64>,
    pub live_commit_bytes: u64,
    pub predicted_peak_bytes: u64,
    pub attempt: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UiSnapshot {
    pub total_nodes: usize,
    pub realized: usize,
    pub failed: usize,
    pub pruned: usize,
    pub ready: usize,
    pub pending: usize,
    pub pressure_band: PressureBand,
    pub drain_target: DrainTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer_reason: Option<DeferReason>,
    pub effective_ram_bytes: u64,
    pub admit_budget_bytes: u64,
    pub mem_avail_bytes: u64,
    pub zfs_present: bool,
    pub arc_reclaimable_bytes: u64,
    pub disk_swap_used_ratio: Option<f64>,
    pub zram_used_ratio: Option<f64>,
    pub psi_mem_some10: f64,
    pub psi_mem_full10: f64,
    pub psi_io_full10: f64,
    pub cores_used: u16,
    pub core_budget: u16,
    #[serde(default)]
    pub base_core_budget: u16,
    #[serde(default)]
    pub cpu_contention_trim: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_build_busy_cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub psi_cpu_some10: Option<f64>,
    pub active_builds: Vec<ActiveBuildSummary>,
    pub elapsed_sec: f64,
    #[serde(default)]
    pub timestamp_unix: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum UiEvent {
    PlanReady {
        to_build: usize,
        to_fetch: usize,
    },
    BuildStarted {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        mode: ScheduleMode,
        mode_source: ModeSource,
        accelerator: Accelerator,
        quiet_host: bool,
        is_mem_heavy: bool,
        cores: u16,
        attempt: u8,
    },
    BuildPhase {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        phase: String,
    },
    BuildSucceeded {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        wall_sec: f64,
        peak_mem_bytes: Option<u64>,
    },
    BuildFailed {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        report: FailureReport,
        will_retry: bool,
        next_cores: Option<u16>,
    },
    BuildPreempted {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        reason: String,
    },
    NodesPruned {
        failed_drv: DrvPath,
        count: usize,
    },
    PressureChanged {
        from: PressureBand,
        to: PressureBand,
    },
    DrainStateChanged {
        target: DrainTarget,
    },
    ProfileNotice {
        pkg_key: PkgKey,
        current_mode: ScheduleMode,
        observed_mode: ScheduleMode,
        confidence: f64,
    },
    Warning {
        message: String,
    },
    RunFinished {
        outcome: RunOutcome,
        realized: usize,
        failed: usize,
        pruned: usize,
        elapsed_sec: f64,
    },
}

#[async_trait]
pub trait SystemProbe: Send + Sync {
    async fn host_capabilities(&self) -> HostCapabilities;
    async fn sample_system(&self) -> Result<SystemSnapshot>;
    async fn sample_cgroup(&self, target: &CgroupTarget) -> Result<Option<CgroupSample>>;
    async fn check_kernel_oom(&self, drv_hash: &str, since_unix: i64) -> Result<bool>;
    fn cgroup_attribution_available(&self) -> bool;
    /// Evicts any cached cgroup directory for `drv_hash` once a build attempt ends so retries
    /// or subsequent runs always discover the new build cgroup cleanly.
    fn evict_drv_cgroup(&self, _drv_hash: &str) {}
}

#[async_trait]
pub trait NixBackend: Send + Sync {
    async fn check_trusted_user(&self) -> Result<TrustStatus>;
    async fn probe_daemon_config(&self, cancel: BuildCancel) -> Result<DaemonConfig>;
    async fn eval_toplevel(
        &self,
        flake_ref: &str,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DrvPath>;
    /// Pins `top_drv` (the `.drv` file itself, protecting its transitive `.drv` and `inputSrcs`
    /// closure from concurrent Nix GC) at `out_link` without building or substituting outputs.
    async fn pin_drv_path(
        &self,
        _top_drv: &DrvPath,
        _out_link: &Path,
        _extra: &NixPassthroughArgs,
        _cancel: BuildCancel,
    ) -> Result<()> {
        Ok(())
    }
    async fn dry_run_plan(
        &self,
        top_drv: &DrvPath,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DryRunPlan>;
    /// Pre-fetches binary substitutes without building. When `gcroot_dir` is `Some`, each batch
    /// creates indirect GC root symlinks under `gcroot_dir` and returns the created link prefixes
    /// so the caller can adopt them into `GcRootGuard`s.
    async fn prefetch_substitutes(
        &self,
        paths: &[StorePath],
        gcroot_dir: Option<&Path>,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<Vec<PathBuf>>;
    async fn load_derivations(&self, drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>>;
    async fn run_build(
        &self,
        req: BuildRequest,
        tx: mpsc::Sender<WorkerEvent>,
        cancel: BuildCancel,
    ) -> Result<BuildOutcome>;
    /// Resolves and pins the already-realized output store path of `top_drv` at `out_link`
    /// without building or substituting, handling both cache-hit closures and CA derivations.
    async fn resolve_out_path(
        &self,
        top_drv: &DrvPath,
        out_link: &Path,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<StorePath>;
}

pub trait UiSink: Send {
    fn on_event(&mut self, event: &UiEvent);
    fn on_snapshot(&mut self, snapshot: &UiSnapshot);
    fn finish(&mut self);
}
