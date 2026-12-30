use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
    Accelerator, AttributionSource, BuildTiming, CgroupStats, DrvPath, ModeSource,
    OomAttributionSource, PkgKey, SAFE_TAIL_MIN_HELD_RAM_BYTES, ScheduleMode, StorePath,
    TelemetryCompleteness, is_compute_reentry_phase, is_safe_tail_phase,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NixPassthroughArgs {
    pub eval_args: Vec<String>,
    pub build_args: Vec<String>,
}

impl NixPassthroughArgs {
    pub fn is_empty(&self) -> bool {
        self.eval_args.is_empty() && self.build_args.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrvMeta {
    pub drv_path: DrvPath,
    pub name: String,
    pub pname: String,
    pub version: String,
    pub system: String,
    #[serde(default)]
    pub builder: String,
    #[serde(default)]
    pub builder_args: Vec<String>,
    pub outputs: BTreeMap<String, StorePath>,
    /// Required output names per input derivation so builds realize exact `^out,dev` sets.
    pub input_drvs: BTreeMap<DrvPath, Vec<String>>,
    pub input_srcs: Vec<StorePath>,
    pub env: BTreeMap<String, String>,
    pub is_fod: bool,
    pub required_system_features: Vec<String>,
    pub accelerator: Accelerator,
    pub has_pgo_markers: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DryRunPlan {
    pub to_build: Vec<DrvPath>,
    pub to_fetch: Vec<StorePath>,
    pub required_outputs: BTreeMap<DrvPath, Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunDagSidecar {
    pub run_id: i64,
    pub flake_ref: String,
    pub top_drv: DrvPath,
    pub dry_run: DryRunPlan,
    pub metas: BTreeMap<DrvPath, DrvMeta>,
}

/// Borrowed serialization view of [`RunDagSidecar`] for zero-copy sidecar writes.
#[derive(Debug, Serialize)]
pub struct RunDagSidecarRef<'a> {
    pub run_id: i64,
    pub flake_ref: &'a str,
    pub top_drv: &'a DrvPath,
    pub dry_run: &'a DryRunPlan,
    pub metas: &'a BTreeMap<DrvPath, DrvMeta>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildRequest {
    pub drv_path: DrvPath,
    /// Exact required outputs for `drvPath^out,dev`; empty requests `^*`.
    pub outputs: Vec<String>,
    pub cores: u16,
    pub mode: ScheduleMode,
    pub attempt: u8,
    pub is_solo: bool,
    /// When set, `nix build` passes `--out-link <path>` instead of `--no-link` so realized
    /// outputs are atomically GC-rooted with zero post-build TOCTOU window.
    pub out_link: Option<PathBuf>,
    #[serde(default)]
    pub extra_args: NixPassthroughArgs,
}

/// Two-stage cancellation tokens: `graceful` initiates SIGTERM -> grace -> SIGKILL,
/// while `force` skips the grace period for an immediate SIGKILL (e.g. second Ctrl-C).
#[derive(Clone, Debug, Default)]
pub struct BuildCancel {
    pub graceful: CancellationToken,
    pub force: CancellationToken,
}

impl BuildCancel {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn child_token(&self) -> Self {
        Self {
            graceful: self.graceful.child_token(),
            force: self.force.child_token(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DetectedFlags {
    pub pgo: bool,
    pub cuda: bool,
    pub rocm: bool,
    pub lto: bool,
    pub pytest_xdist: bool,
    pub parallel_make_race: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CgroupSummary {
    pub cpu_user_sec: Option<f64>,
    pub cpu_sys_sec: Option<f64>,
    pub build_phase_cpu_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    pub peak_total_mem_bytes: Option<u64>,
    pub cgroup_memory_peak_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub peak_pids: Option<u32>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub oom_kill_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseSpan {
    pub phase: String,
    pub start_ms: i64,
    pub dur_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildOutcome {
    pub drv_path: DrvPath,
    pub exit_code: i32,
    pub succeeded: bool,
    pub preempted: bool,
    pub cancelled: bool,
    pub wall_sec: f64,
    pub phase_durations: BTreeMap<String, f64>,
    #[serde(default)]
    pub phase_timeline: Vec<PhaseSpan>,
    pub last_phase: Option<String>,
    pub detected_flags: DetectedFlags,
    pub log_tail: Vec<String>,
    pub realized_outputs: BTreeMap<String, StorePath>,
    pub cgroup_summary: Option<CgroupSummary>,
    pub attribution_source: AttributionSource,
    pub telemetry_completeness: TelemetryCompleteness,
    pub oom_killed: bool,
    pub oom_attribution_source: OomAttributionSource,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkerEvent {
    Started {
        drv_path: DrvPath,
        activity_id: Option<u64>,
    },
    PhaseChanged {
        drv_path: DrvPath,
        phase: String,
        elapsed_sec: f64,
    },
    Telemetry {
        drv_path: DrvPath,
        stats: CgroupStats,
    },
}

#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum PressureBand {
    #[default]
    Green,
    Yellow,
    Red,
    Critical,
}

string_enum!(PressureBand, "PressureBand" {
    Green => "green",
    Yellow => "yellow",
    Red => "red",
    Critical => "critical",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum DrainTarget {
    #[default]
    None,
    Exclusive(DrvPath),
    ReservedGiant(DrvPath),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferReason {
    PressureRed,
    PressureCritical,
    MemHeadroomInsufficient,
    ArcRampPacing,
    YellowPacing,
    CoreBudgetFull,
    MaxJobsReached,
    FetchCapReached,
    UidPoolExhausted,
    HeavyCoScheduleBlocked,
    ExclusiveDraining,
    QuietHostBusy,
    ReservedGiantDraining,
    MemoryExhaustedHalt,
    WaitingForCores,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    DiskFull,
    StorePathMissing,
    DeterministicCompile,
    OomOrResource,
    TransientFlaky,
    Unknown,
}

string_enum!(FailureClass, "FailureClass" {
    DiskFull => "disk_full",
    StorePathMissing => "store_path_missing",
    DeterministicCompile => "deterministic_compile",
    OomOrResource => "oom_or_resource",
    TransientFlaky => "transient_flaky",
    Unknown => "unknown",
});

impl FailureClass {
    /// Host-environment aborts (`ENOSPC`, GC-deleted inputs) that say nothing about the
    /// derivation itself, so they never poison `drv_state` or feed `pkg_profiles`.
    ///
    /// Invariant: the rolling-window SQL in `store::db::list_non_preempted_samples_for_pkg_on`
    /// hard-codes the same set (`'disk_full', 'store_path_missing'`); keep both in sync.
    pub const fn is_environmental_abort(self) -> bool {
        matches!(self, Self::DiskFull | Self::StorePathMissing)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureReport {
    pub class: FailureClass,
    pub exit_code: i32,
    pub failed_phase: Option<String>,
    pub tail_hash: Option<String>,
    pub excerpt: String,
    pub oom_source: OomAttributionSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PhaseProgressProfile {
    #[serde(default)]
    pub phase_durations_sec: BTreeMap<String, f64>,
    #[serde(default)]
    pub total_profiled_sec: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActiveBuild {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub accelerator: Accelerator,
    pub quiet_host: bool,
    pub force_solo: bool,
    pub is_mem_heavy: bool,
    #[serde(default)]
    pub is_lightweight: bool,
    pub assigned_cores: u16,
    pub effective_core_footprint: u16,
    pub predicted_peak_bytes: u64,
    pub live_commit_bytes: u64,
    pub ram_commit_bytes: u64,
    #[serde(default)]
    pub est_wall_sec: f64,
    #[serde(default)]
    pub slack_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_profile: Option<PhaseProgressProfile>,
    #[serde(default)]
    pub phase_started_elapsed_sec: f64,
    pub started_unix: i64,
    pub elapsed_sec: f64,
    pub current_phase: Option<String>,
    #[serde(default)]
    pub in_safe_tail: bool,
    pub attempt: u8,
    pub concurrent_jobs_max: u16,
    pub pressure_band_at_start: PressureBand,
    pub preempting: bool,
}

impl ActiveBuild {
    /// Returns `true` for fast-lane builds (`Fetch` or `is_lightweight`) that execute outside the
    /// compute core and job-slot budgets.
    pub const fn is_fast_lane(&self) -> bool {
        matches!(self.mode, ScheduleMode::Fetch) || self.is_lightweight
    }

    /// Updates `current_phase` and tracks sticky safe-tail state: entering `is_safe_tail_phase`
    /// latches `in_safe_tail = true`, custom post-fixup hooks (e.g. `postPatchMkspecs`) preserve
    /// it, and entering an explicit compute/check phase resets it to `false`.
    pub fn update_phase(&mut self, phase: Option<String>) {
        if self.current_phase != phase {
            self.phase_started_elapsed_sec =
                if self.elapsed_sec.is_finite() && self.elapsed_sec >= 0.0 {
                    self.elapsed_sec
                } else {
                    0.0
                };
        }
        if phase.is_none() {
            self.in_safe_tail = false;
        } else if is_safe_tail_phase(phase.as_deref()) {
            self.in_safe_tail = true;
        } else if is_compute_reentry_phase(phase.as_deref()) {
            self.in_safe_tail = false;
        }
        self.current_phase = phase;
    }

    /// Returns `true` while the build is in a safe post-compile tail phase (including benign
    /// post-fixup hooks reached after entering `fixupPhase`).
    pub fn is_in_safe_tail(&self) -> bool {
        self.in_safe_tail || is_safe_tail_phase(self.current_phase.as_deref())
    }

    /// Dynamic core footprint charged against the active core budget.
    /// Drops to at most `1` during safe tail phases and restores full footprint if the build
    /// re-enters a compute/check phase (such as `installCheckPhase`).
    pub fn active_core_footprint(&self) -> u16 {
        if self.is_fast_lane() {
            0
        } else if self.is_in_safe_tail() {
            self.effective_core_footprint.min(1)
        } else {
            self.effective_core_footprint
        }
    }

    /// Memory forecast still held for this build given its current materialized `ram_used`.
    /// Safe tail phases release post-compile peak reservations down to at least
    /// `SAFE_TAIL_MIN_HELD_RAM_BYTES` (never exceeding `predicted_peak_bytes`).
    pub fn held_ram_forecast_bytes(&self, ram_used: u64) -> u64 {
        if self.is_in_safe_tail() {
            self.predicted_peak_bytes
                .min(ram_used.max(SAFE_TAIL_MIN_HELD_RAM_BYTES))
        } else {
            self.predicted_peak_bytes
        }
    }

    /// Conservative remaining wall-time estimate (seconds) based on `self.elapsed_sec`,
    /// `self.est_wall_sec`, and optional `self.phase_profile` progress, used for batch
    /// makespan scoring, slack calculation, UI ETAs, and short-job backfill checks.
    pub fn estimate_remaining_sec(&self) -> f64 {
        if self.is_in_safe_tail() {
            return 5.0;
        }
        let elapsed = clean_nonneg_sec(self.elapsed_sec);
        let est = clean_nonneg_sec(self.est_wall_sec);

        if let Some(ref prof) = self.phase_profile
            && let Some(ref cur_phase) = self.current_phase
            && let Some(&expected_phase_sec) = prof.phase_durations_sec.get(cur_phase)
            && expected_phase_sec.is_finite()
            && expected_phase_sec >= 0.0
        {
            let phase_started = clean_nonneg_sec(self.phase_started_elapsed_sec);
            let in_phase_elapsed = (elapsed - phase_started).max(0.0);
            let cur_phase_rem = (expected_phase_sec - in_phase_elapsed).max(0.0);

            let sum_phases: f64 = prof
                .phase_durations_sec
                .values()
                .copied()
                .filter(|d| d.is_finite() && *d > 0.0)
                .sum();
            let total_profiled_sec = clean_nonneg_sec(prof.total_profiled_sec).max(sum_phases);

            let completed_prior_phases_sec = match phase_stage(cur_phase) {
                Some(cur_stage) => prof
                    .phase_durations_sec
                    .iter()
                    .filter(|(name, dur)| {
                        name.as_str() != cur_phase.as_str()
                            && dur.is_finite()
                            && **dur > 0.0
                            && phase_stage(name).is_some_and(|s| s < cur_stage)
                    })
                    .map(|(_, &dur)| dur)
                    .sum::<f64>(),
                None => phase_started.min((total_profiled_sec - expected_phase_sec).max(0.0)),
            };

            let remaining_after_cur =
                (total_profiled_sec - completed_prior_phases_sec - expected_phase_sec).max(0.0);
            let phase_raw = cur_phase_rem + remaining_after_cur;

            let eff_est = if est > 0.0 { est } else { total_profiled_sec };
            let anti_optimism_floor = if eff_est > 0.0 && elapsed <= eff_est {
                0.25 * eff_est
            } else {
                0.5 * elapsed
            };
            return phase_raw.max(anti_optimism_floor).max(1.0);
        }

        // Anti-optimism floor: clamping to 0.25 * est near completion and 0.5 * elapsed on overrun
        // prevents stale cold-start estimates from flapping core-concentration wait decisions.
        let raw = if est > 0.0 && elapsed <= est {
            (est - elapsed).max(0.25 * est)
        } else {
            0.5 * elapsed
        };
        raw.max(1.0)
    }
}

fn clean_nonneg_sec(val: f64) -> f64 {
    if val.is_finite() && val > 0.0 {
        val
    } else {
        0.0
    }
}

fn phase_stage(phase: &str) -> Option<u8> {
    let lower = phase.to_ascii_lowercase();
    let is_hook_prefix = |prefix: &str| {
        phase
            .strip_prefix(prefix)
            .and_then(|rest| rest.chars().next())
            .is_some_and(|c| c.is_ascii_uppercase())
    };
    if is_hook_prefix("pre") || is_hook_prefix("post") {
        return None;
    }
    if lower == "unpack" || lower.ends_with("unpackphase") {
        Some(0)
    } else if lower == "patchphase" || lower == "updateautotoolsgnuconfigscriptsphase" {
        Some(1)
    } else if lower == "configure"
        || lower.ends_with("configurephase")
        || lower.ends_with("configurehook")
        || lower == "cargosetuphook"
    {
        Some(2)
    } else if lower == "build"
        || lower == "compile"
        || lower.ends_with("buildphase")
        || lower.ends_with("buildhook")
        || lower.ends_with("compilephase")
    {
        Some(3)
    } else if lower == "profilingphase" {
        Some(4)
    } else if lower.ends_with("installcheckphase") || lower == "installcheck" {
        Some(8)
    } else if lower == "check"
        || lower == "test"
        || lower == "tests"
        || lower.ends_with("checkphase")
        || lower.ends_with("checkhook")
        || lower.ends_with("testphase")
        || lower.ends_with("testsphase")
        || lower.ends_with("testhook")
    {
        Some(5)
    } else if lower == "install"
        || lower.ends_with("installphase")
        || lower.ends_with("installhook")
    {
        Some(6)
    } else if lower == "fixupphase" || lower == "stripphase" {
        Some(7)
    } else if lower == "distphase" || lower == "pythonoutputdistphase" {
        Some(9)
    } else {
        None
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BuildMetrics {
    pub wall_sec: f64,
    pub peak_total_mem_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub assigned_cores: u16,
    pub attempts: u8,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NodeState {
    Pending {
        unmet_deps: usize,
    },
    Ready,
    Running(ActiveBuild),
    RetryWait {
        attempt: u8,
        next_cores: u16,
        force_solo: bool,
        prev_failure_class: FailureClass,
        prev_tail_hash: Option<String>,
    },
    Realized(BuildMetrics),
    FailedPermanent(FailureReport),
    Pruned {
        blocked_by: DrvPath,
    },
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivateAction {
    Build,
    Switch,
    Test,
    Boot,
}

string_enum!(ActivateAction, "ActivateAction" {
    Build => "build",
    Switch => "switch",
    Test => "test",
    Boot => "boot",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    Running,
    Succeeded,
    PartialFailed,
    Interrupted,
    AbortedDiskFull,
    AbortedStorePathMissing,
    Crashed,
}

string_enum!(RunOutcome, "RunOutcome" {
    Running => "running",
    Succeeded => "succeeded",
    PartialFailed => "partial_failed",
    Interrupted => "interrupted",
    AbortedDiskFull => "aborted_disk_full",
    AbortedStorePathMissing => "aborted_store_path_missing",
    Crashed => "crashed",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrvStateStatus {
    Realized,
    FailedPermanent,
    Interrupted,
}

string_enum!(DrvStateStatus, "DrvStateStatus" {
    Realized => "realized",
    FailedPermanent => "failed_permanent",
    Interrupted => "interrupted",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: i64,
    pub flake_ref: String,
    pub target_host: Option<String>,
    pub action: ActivateAction,
    pub top_drv: DrvPath,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub outcome: RunOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrvStateRecord {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub status: DrvStateStatus,
    pub attempts: u32,
    pub last_failure_class: Option<FailureClass>,
    pub last_tail_hash: Option<String>,
    pub last_error_excerpt: Option<String>,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildSample {
    pub sample_id: Option<i64>,
    pub run_id: Option<i64>,
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub pname: String,
    pub version: String,
    pub assigned_mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub assigned_cores: u16,
    pub concurrent_jobs_max: u16,
    pub wall_sec: f64,
    pub phase_durations_json: String,
    #[serde(default)]
    pub phase_timeline_json: Option<String>,
    pub detected_flags_json: String,
    pub cpu_user_sec: Option<f64>,
    pub cpu_sys_sec: Option<f64>,
    pub build_phase_cpu_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    pub peak_total_mem_bytes: Option<u64>,
    pub cgroup_memory_peak_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub peak_pids: Option<u32>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub attribution_source: AttributionSource,
    pub telemetry_completeness: TelemetryCompleteness,
    pub oom_killed: bool,
    pub oom_attribution_source: OomAttributionSource,
    pub preempted: bool,
    pub exit_code: i32,
    pub succeeded: bool,
    pub failure_class: Option<FailureClass>,
    pub failed_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    pub retry_count: u8,
    pub flaky_pass: bool,
    pub pressure_band_at_start: PressureBand,
    pub host_mem_total_bytes: Option<u64>,
    pub host_threads: Option<u16>,
    pub started_ms: i64,
    pub finished_ms: i64,
    pub finished_at: i64,
}

impl BuildSample {
    /// Whether this sample may feed `pkg_profiles` aggregation: preempted builds and
    /// environmental aborts are retained for traces/history but excluded from learning.
    pub fn is_profile_eligible(&self) -> bool {
        !self.preempted
            && !self
                .failure_class
                .is_some_and(FailureClass::is_environmental_abort)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PkgProfile {
    pub pkg_key: PkgKey,
    pub sample_count: u32,
    pub serial_sec: f64,
    pub parallel_work_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_useful_cores: Option<u16>,
    pub peak_commit_bytes: Option<u64>,
    pub p95_peak_swap_bytes: Option<u64>,
    pub base_mem_bytes: Option<u64>,
    pub mem_per_core_bytes: Option<u64>,
    pub single_point_ref_cores: Option<u16>,
    pub is_calibrated: bool,
    pub max_tested_cores: Option<u16>,
    pub oversubscription_max: Option<f64>,
    pub is_oversubscriber: bool,
    pub observed_mode: Option<ScheduleMode>,
    pub observed_pgo: bool,
    pub accelerator: Accelerator,
    pub flaky_rate: f64,
    pub consecutive_clean_passes: u32,
    pub oom_rate: f64,
    pub last_oom_cores: Option<u16>,
    pub last_oom_host_mem_bytes: Option<u64>,
    pub confidence: f64,
    pub builds_since_mode_change: u32,
    pub updated_at: i64,
}

impl PkgProfile {
    pub const fn timing(&self) -> BuildTiming {
        BuildTiming {
            serial_sec: self.serial_sec,
            parallel_work_sec: self.parallel_work_sec,
            max_useful_cores: self.max_useful_cores,
        }
    }

    pub fn est_wall_sec_at(&self, cores: u16) -> f64 {
        self.timing().wall_sec_at(cores)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunTelemetrySample {
    pub run_id: i64,
    pub timestamp_ms: i64,
    pub pressure_band: PressureBand,
    pub active_jobs: u16,
    pub cores_used: u16,
    pub core_budget: u16,
    pub mem_avail_bytes: u64,
    pub effective_ram_bytes: u64,
    pub admit_budget_bytes: u64,
    pub arc_size_bytes: Option<u64>,
    pub arc_reclaim_bytes: Option<u64>,
    pub disk_swap_used_bytes: u64,
    pub zram_used_bytes: u64,
    pub psi_mem_some10: f64,
    pub psi_mem_full10: f64,
    pub psi_io_full10: f64,
    pub cpu_busy_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_build_busy_cores: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{GIB, MIB};

    #[test]
    fn active_build_fast_lane_tail_footprint_and_remaining_estimate() {
        let mut build = ActiveBuild {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-pkg-1.0.drv"),
            pkg_key: PkgKey::from("pkg"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: 4 * GIB,
            live_commit_bytes: 2 * GIB,
            ram_commit_bytes: 2 * GIB,
            est_wall_sec: 100.0,
            slack_sec: 0.0,
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 40.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        };

        assert!(!build.is_fast_lane());
        assert!(!build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 8);
        assert_eq!(build.held_ram_forecast_bytes(2 * GIB), 4 * GIB);
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Near end of estimate clamps to 0.25 * est; overrun uses 0.5 * elapsed.
        build.elapsed_sec = 90.0;
        assert!((build.estimate_remaining_sec() - 25.0).abs() < 1e-9);
        build.elapsed_sec = 120.0;
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Entering safe tail phase latches `in_safe_tail`, dropping footprint to 1,
        // clamping held RAM forecast, and dropping remaining to 5s.
        build.update_phase(Some("fixupPhase".into()));
        assert!(is_safe_tail_phase(build.current_phase.as_deref()));
        assert!(build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 1);
        assert_eq!(build.held_ram_forecast_bytes(2 * GIB), 2 * GIB);
        assert_eq!(
            build.held_ram_forecast_bytes(128 * MIB),
            SAFE_TAIL_MIN_HELD_RAM_BYTES
        );
        assert_eq!(build.held_ram_forecast_bytes(6 * GIB), 4 * GIB);
        assert_eq!(build.estimate_remaining_sec(), 5.0);

        // Custom post-fixup hooks (e.g. `postPatchMkspecs`) preserve `in_safe_tail` without snapping back!
        build.update_phase(Some("postPatchMkspecs".into()));
        assert!(!is_compute_reentry_phase(build.current_phase.as_deref()));
        assert!(build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 1);
        assert_eq!(build.estimate_remaining_sec(), 5.0);

        // Transitioning into an explicit compute/check phase after fixupPhase restores full footprint.
        build.update_phase(Some("installCheckPhase".into()));
        assert!(is_compute_reentry_phase(build.current_phase.as_deref()));
        assert!(!build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 8);
        assert_eq!(build.held_ram_forecast_bytes(128 * MIB), 4 * GIB);
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Re-entering another safe tail phase latches again; explicit compute phases reset cleanly.
        build.update_phase(Some("distPhase".into()));
        assert!(build.is_in_safe_tail());
        build.update_phase(Some("pytestCheckPhase".into()));
        assert!(!build.is_in_safe_tail());
        build.update_phase(Some("stripPhase".into()));
        assert!(build.is_in_safe_tail());
        build.update_phase(Some("cargoBuildHook".into()));
        assert!(!build.is_in_safe_tail());

        // Small predicted peak stays bounded even in safe tail.
        build.predicted_peak_bytes = 256 * MIB;
        build.update_phase(Some("fixupPhase".into()));
        assert_eq!(build.held_ram_forecast_bytes(64 * MIB), 256 * MIB);

        // Fast-lane builds (lightweight and Fetch) always report 0 core footprint.
        build.is_lightweight = true;
        assert!(build.is_fast_lane());
        assert_eq!(build.active_core_footprint(), 0);

        build.is_lightweight = false;
        build.mode = ScheduleMode::Fetch;
        assert!(build.is_fast_lane());
        assert_eq!(build.active_core_footprint(), 0);
    }

    #[test]
    fn failure_class_roundtrips_store_path_missing() {
        use std::str::FromStr;

        assert_eq!(
            FailureClass::StorePathMissing.as_str(),
            "store_path_missing"
        );
        assert_eq!(
            FailureClass::from_str("store_path_missing").unwrap(),
            FailureClass::StorePathMissing
        );
        assert_eq!(
            FailureClass::StorePathMissing.to_string(),
            "store_path_missing"
        );
    }

    #[test]
    fn active_build_update_phase_tracks_phase_started_elapsed_sec_and_serde_defaults() {
        let mut build = ActiveBuild {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-pkg-1.0.drv"),
            pkg_key: PkgKey::from("pkg"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 4,
            effective_core_footprint: 4,
            predicted_peak_bytes: 2 * GIB,
            live_commit_bytes: GIB,
            ram_commit_bytes: GIB,
            est_wall_sec: 60.0,
            slack_sec: 12.5,
            phase_profile: Some(PhaseProgressProfile {
                phase_durations_sec: BTreeMap::from([
                    ("configurePhase".to_owned(), 10.0),
                    ("buildPhase".to_owned(), 50.0),
                ]),
                total_profiled_sec: 60.0,
            }),
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 15.0,
            current_phase: Some("configurePhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        };

        // Re-sending the same phase preserves `phase_started_elapsed_sec`.
        build.update_phase(Some("configurePhase".into()));
        assert_eq!(build.phase_started_elapsed_sec, 0.0);

        // Transitioning to a new phase latches `self.elapsed_sec`.
        build.update_phase(Some("buildPhase".into()));
        assert_eq!(build.phase_started_elapsed_sec, 15.0);

        let json = serde_json::to_string(&build).unwrap();
        let roundtrip: ActiveBuild = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtrip, build);
    }

    #[test]
    fn estimate_remaining_sec_uses_phase_profile_and_preserves_safe_tail_and_floors() {
        let mut build = ActiveBuild {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-pkg-1.0.drv"),
            pkg_key: PkgKey::from("pkg"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: 2 * GIB,
            live_commit_bytes: GIB,
            ram_commit_bytes: GIB,
            est_wall_sec: 100.0,
            slack_sec: 0.0,
            phase_profile: Some(PhaseProgressProfile {
                phase_durations_sec: BTreeMap::from([
                    ("configurePhase".to_owned(), 10.0),
                    ("buildPhase".to_owned(), 70.0),
                    ("checkPhase".to_owned(), 10.0),
                    ("installPhase".to_owned(), 10.0),
                ]),
                total_profiled_sec: 100.0,
            }),
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 4.0,
            current_phase: Some("configurePhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            preempting: false,
        };

        // 4s into 10s configurePhase -> 6s left in configure + 90s remaining phases = 96s.
        assert!((build.estimate_remaining_sec() - 96.0).abs() < 1e-9);

        // If configurePhase finished fast at 2s, entering buildPhase yields 70 + 20 = 90s
        // (and 15s into buildPhase at elapsed=17s yields 55 + 20 = 75s).
        build.elapsed_sec = 2.0;
        build.update_phase(Some("buildPhase".into()));
        assert!((build.estimate_remaining_sec() - 90.0).abs() < 1e-9);
        build.elapsed_sec = 17.0;
        assert!((build.estimate_remaining_sec() - 75.0).abs() < 1e-9);

        // If configurePhase ran slow (took 30s), entering buildPhase still accounts for full
        // remaining build+check+install (90s), rather than under-predicting 100 - 30 = 70s.
        build.current_phase = Some("configurePhase".into());
        build.elapsed_sec = 30.0;
        build.update_phase(Some("buildPhase".into()));
        assert!((build.estimate_remaining_sec() - 90.0).abs() < 1e-9);

        // Near completion in installPhase, anti-optimism floor (0.25 * est = 25s) applies.
        build.elapsed_sec = 92.0;
        build.update_phase(Some("installPhase".into()));
        build.elapsed_sec = 98.0;
        assert!((build.estimate_remaining_sec() - 25.0).abs() < 1e-9);

        // Overrunning est_wall_sec applies 0.5 * elapsed overrun floor.
        build.elapsed_sec = 120.0;
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Safe tail phase always returns 5.0 regardless of phase_profile.
        build.update_phase(Some("fixupPhase".into()));
        assert_eq!(build.estimate_remaining_sec(), 5.0);

        // Unrecognized phase absent from phase_profile falls back to est_wall_sec formula.
        build.update_phase(Some("installCheckPhase".into()));
        build.elapsed_sec = 40.0;
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Custom phase present in phase_profile with no canonical stage uses phase_started_elapsed_sec.
        let mut custom = ActiveBuild {
            phase_profile: Some(PhaseProgressProfile {
                phase_durations_sec: BTreeMap::from([
                    ("configurePhase".to_owned(), 10.0),
                    ("customCompile".to_owned(), 50.0),
                    ("installPhase".to_owned(), 20.0),
                ]),
                total_profiled_sec: 80.0,
            }),
            est_wall_sec: 80.0,
            elapsed_sec: 12.0,
            current_phase: Some("configurePhase".into()),
            ..build
        };
        custom.update_phase(Some("customCompile".into()));
        custom.elapsed_sec = 22.0;
        // 40s left in customCompile + (80 - 50 - 12) = 18s -> 58s.
        assert!((custom.estimate_remaining_sec() - 58.0).abs() < 1e-9);
    }

    #[test]
    fn run_dag_sidecar_ref_serializes_identically_to_owned_sidecar() {
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top-1.0.drv");
        let dry_run = DryRunPlan {
            to_build: vec![top.clone()],
            to_fetch: vec![StorePath::from(
                "/nix/store/11111111111111111111111111111111-cached",
            )],
            required_outputs: BTreeMap::from([(top.clone(), vec!["out".to_owned()])]),
        };
        let metas = BTreeMap::new();
        let owned = RunDagSidecar {
            run_id: 7,
            flake_ref: ".#workstation".to_owned(),
            top_drv: top.clone(),
            dry_run: dry_run.clone(),
            metas: metas.clone(),
        };
        let borrowed = RunDagSidecarRef {
            run_id: 7,
            flake_ref: ".#workstation",
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
        };

        let borrowed_json = serde_json::to_string(&borrowed).unwrap();
        assert_eq!(borrowed_json, serde_json::to_string(&owned).unwrap());
        let decoded: RunDagSidecar = serde_json::from_str(&borrowed_json).unwrap();
        assert_eq!(decoded, owned);
    }
}
