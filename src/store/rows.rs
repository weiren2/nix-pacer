use std::str::FromStr;

use rusqlite::{Row, Statement, params};

use crate::store::db::StoreError;
use crate::types::{
    Accelerator, ActivateAction, AttributionSource, BuildSample, DrvPath, DrvStateRecord,
    DrvStateStatus, FailureClass, ModeSource, OomAttributionSource, PkgKey, PkgProfile,
    PressureBand, RunOutcome, RunRecord, RunTelemetrySample, ScheduleMode, TelemetryCompleteness,
};

pub(super) const BUILD_SAMPLE_COLS: &str = "\
    sample_id, run_id, drv_path, pkg_key, pname, version, \
    assigned_mode, mode_source, assigned_cores, \
    concurrent_jobs_start, concurrent_jobs_max, \
    wall_sec, phase_durations_json, detected_flags_json, \
    cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec, \
    peak_anon_commit_bytes, peak_total_mem_bytes, \
    cgroup_memory_peak_bytes, peak_swap_bytes, peak_pids, \
    io_read_bytes, io_write_bytes, \
    attribution_source, telemetry_completeness, \
    oom_killed, oom_attribution_source, preempted, \
    exit_code, succeeded, failure_class, failed_phase, \
    retry_count, flaky_pass, pressure_band_at_start, \
    mem_avail_at_start, host_mem_total_bytes, host_threads, finished_at, \
    started_ms, finished_ms, phase_timeline_json, log_path, peak_active_cores";

pub(super) const RUN_TELEMETRY_COLS: &str = "\
    run_id, t_ms, pressure_band, active_jobs, cores_used, core_budget, \
    mem_avail_bytes, effective_ram_bytes, admit_budget_bytes, \
    arc_size_bytes, arc_reclaim_bytes, disk_swap_used, zram_used, \
    psi_mem_some10, psi_mem_full10, psi_io_full10, cpu_busy_ratio, \
    psi_cpu_some10, user_psi_cpu_some10, system_psi_cpu_some10, non_build_busy_cores";

pub(super) const PKG_PROFILE_COLS: &str = "\
    pkg_key, sample_count, serial_sec, parallel_work_sec, \
    peak_active_cores, max_useful_cores, \
    peak_commit_bytes, p95_peak_swap_bytes, \
    base_mem_bytes, mem_per_core_bytes, single_point_ref_cores, is_calibrated, \
    max_tested_cores, oversubscription_max, is_oversubscriber, \
    observed_mode, observed_pgo, accelerator, \
    flaky_rate, consecutive_clean_passes, \
    oom_rate, last_oom_cores, last_oom_host_mem_bytes, \
    confidence, builds_since_mode_change, last_mode_change_at, updated_at";

pub(super) const INSERT_RUN_TELEMETRY_SQL: &str = "\
    INSERT INTO run_telemetry (
        run_id, t_ms, pressure_band, active_jobs, cores_used, core_budget,
        mem_avail_bytes, effective_ram_bytes, admit_budget_bytes,
        arc_size_bytes, arc_reclaim_bytes, disk_swap_used, zram_used,
        psi_mem_some10, psi_mem_full10, psi_io_full10, cpu_busy_ratio,
        psi_cpu_some10, user_psi_cpu_some10, system_psi_cpu_some10, non_build_busy_cores
    ) VALUES (
        ?1, ?2, ?3, ?4, ?5, ?6,
        ?7, ?8, ?9,
        ?10, ?11, ?12, ?13,
        ?14, ?15, ?16, ?17,
        ?18, ?19, ?20, ?21
    )";

pub(super) fn execute_insert_run_telemetry(
    stmt: &mut Statement<'_>,
    sample: &RunTelemetrySample,
) -> Result<(), StoreError> {
    stmt.execute(params![
        sample.run_id,
        sample.timestamp_ms,
        sample.pressure_band.as_str(),
        i64::from(sample.active_jobs),
        i64::from(sample.cores_used),
        i64::from(sample.core_budget),
        u64_to_i64("mem_avail_bytes", sample.mem_avail_bytes)?,
        u64_to_i64("effective_ram_bytes", sample.effective_ram_bytes)?,
        u64_to_i64("admit_budget_bytes", sample.admit_budget_bytes)?,
        opt_u64_to_i64("arc_size_bytes", sample.arc_size_bytes)?,
        opt_u64_to_i64("arc_reclaim_bytes", sample.arc_reclaim_bytes)?,
        u64_to_i64("disk_swap_used", sample.disk_swap_used_bytes)?,
        u64_to_i64("zram_used", sample.zram_used_bytes)?,
        sanitize_f64(sample.psi_mem_some10),
        sanitize_f64(sample.psi_mem_full10),
        sanitize_f64(sample.psi_io_full10),
        sanitize_opt_f64(sample.cpu_busy_ratio),
        sanitize_opt_f64(sample.psi_cpu_some10),
        sanitize_opt_f64(sample.user_psi_cpu_some10),
        sanitize_opt_f64(sample.system_psi_cpu_some10),
        sanitize_opt_f64(sample.non_build_busy_cores),
    ])?;
    Ok(())
}

/// SQLite stores IEEE `NaN` as `NULL`, which violates `NOT NULL` REAL columns.
pub(super) fn sanitize_f64(v: f64) -> f64 {
    if v.is_finite() { v } else { 0.0 }
}

pub(super) fn sanitize_opt_f64(v: Option<f64>) -> Option<f64> {
    v.filter(|x| x.is_finite())
}

pub(super) fn bool_to_int(v: bool) -> i64 {
    i64::from(v)
}

pub(super) fn usize_to_i64(column: &'static str, v: usize) -> Result<i64, StoreError> {
    i64::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn u64_to_i64(column: &'static str, v: u64) -> Result<i64, StoreError> {
    i64::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

pub(super) fn opt_u64_to_i64(
    column: &'static str,
    v: Option<u64>,
) -> Result<Option<i64>, StoreError> {
    v.map(|n| u64_to_i64(column, n)).transpose()
}

fn i64_to_u64(column: &'static str, v: i64) -> Result<u64, StoreError> {
    u64::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn opt_i64_to_u64(column: &'static str, v: Option<i64>) -> Result<Option<u64>, StoreError> {
    v.map(|n| i64_to_u64(column, n)).transpose()
}

fn i64_to_u32(column: &'static str, v: i64) -> Result<u32, StoreError> {
    u32::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn opt_i64_to_u32(column: &'static str, v: Option<i64>) -> Result<Option<u32>, StoreError> {
    v.map(|n| i64_to_u32(column, n)).transpose()
}

fn i64_to_u16(column: &'static str, v: i64) -> Result<u16, StoreError> {
    u16::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn opt_i64_to_u16(column: &'static str, v: Option<i64>) -> Result<Option<u16>, StoreError> {
    v.map(|n| i64_to_u16(column, n)).transpose()
}

fn i64_to_u8(column: &'static str, v: i64) -> Result<u8, StoreError> {
    u8::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

pub(super) struct RawRunRow {
    run_id: i64,
    flake_ref: String,
    target_host: Option<String>,
    action: String,
    top_drv: String,
    started_at: i64,
    finished_at: Option<i64>,
    outcome: String,
}

impl RawRunRow {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            run_id: row.get(0)?,
            flake_ref: row.get(1)?,
            target_host: row.get(2)?,
            action: row.get(3)?,
            top_drv: row.get(4)?,
            started_at: row.get(5)?,
            finished_at: row.get(6)?,
            outcome: row.get(7)?,
        })
    }

    pub(super) fn into_record(self) -> Result<RunRecord, StoreError> {
        Ok(RunRecord {
            run_id: self.run_id,
            flake_ref: self.flake_ref,
            target_host: self.target_host,
            action: ActivateAction::from_str(&self.action)?,
            top_drv: DrvPath(self.top_drv),
            started_at: self.started_at,
            finished_at: self.finished_at,
            outcome: RunOutcome::from_str(&self.outcome)?,
        })
    }
}

pub(super) struct RawDrvStateRow {
    drv_path: String,
    pkg_key: String,
    status: String,
    attempts: i64,
    last_failure_class: Option<String>,
    last_tail_hash: Option<String>,
    last_error_excerpt: Option<String>,
    updated_at: i64,
}

impl RawDrvStateRow {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            drv_path: row.get(0)?,
            pkg_key: row.get(1)?,
            status: row.get(2)?,
            attempts: row.get(3)?,
            last_failure_class: row.get(4)?,
            last_tail_hash: row.get(5)?,
            last_error_excerpt: row.get(6)?,
            updated_at: row.get(7)?,
        })
    }

    pub(super) fn into_record(self) -> Result<DrvStateRecord, StoreError> {
        Ok(DrvStateRecord {
            drv_path: DrvPath(self.drv_path),
            pkg_key: PkgKey(self.pkg_key),
            status: DrvStateStatus::from_str(&self.status)?,
            attempts: i64_to_u32("attempts", self.attempts)?,
            last_failure_class: self
                .last_failure_class
                .as_deref()
                .map(FailureClass::from_str)
                .transpose()?,
            last_tail_hash: self.last_tail_hash,
            last_error_excerpt: self.last_error_excerpt,
            updated_at: self.updated_at,
        })
    }
}

pub(super) struct RawBuildSampleRow {
    sample_id: i64,
    run_id: Option<i64>,
    drv_path: String,
    pkg_key: String,
    pname: String,
    version: String,
    assigned_mode: String,
    mode_source: String,
    assigned_cores: i64,
    concurrent_jobs_start: i64,
    concurrent_jobs_max: i64,
    wall_sec: f64,
    phase_durations_json: String,
    detected_flags_json: String,
    cpu_user_sec: Option<f64>,
    cpu_sys_sec: Option<f64>,
    build_phase_cpu_sec: Option<f64>,
    peak_anon_commit_bytes: Option<i64>,
    peak_total_mem_bytes: Option<i64>,
    cgroup_memory_peak_bytes: Option<i64>,
    peak_swap_bytes: Option<i64>,
    peak_pids: Option<i64>,
    io_read_bytes: Option<i64>,
    io_write_bytes: Option<i64>,
    attribution_source: String,
    telemetry_completeness: String,
    oom_killed: i64,
    oom_attribution_source: String,
    preempted: i64,
    exit_code: i32,
    succeeded: i64,
    failure_class: Option<String>,
    failed_phase: Option<String>,
    retry_count: i64,
    flaky_pass: i64,
    pressure_band_at_start: String,
    mem_avail_at_start: Option<i64>,
    host_mem_total_bytes: Option<i64>,
    host_threads: Option<i64>,
    finished_at: i64,
    started_ms: Option<i64>,
    finished_ms: Option<i64>,
    phase_timeline_json: Option<String>,
    log_path: Option<String>,
    peak_active_cores: Option<f64>,
}

impl RawBuildSampleRow {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            sample_id: row.get(0)?,
            run_id: row.get(1)?,
            drv_path: row.get(2)?,
            pkg_key: row.get(3)?,
            pname: row.get(4)?,
            version: row.get(5)?,
            assigned_mode: row.get(6)?,
            mode_source: row.get(7)?,
            assigned_cores: row.get(8)?,
            concurrent_jobs_start: row.get(9)?,
            concurrent_jobs_max: row.get(10)?,
            wall_sec: row.get(11)?,
            phase_durations_json: row.get(12)?,
            detected_flags_json: row.get(13)?,
            cpu_user_sec: row.get(14)?,
            cpu_sys_sec: row.get(15)?,
            build_phase_cpu_sec: row.get(16)?,
            peak_anon_commit_bytes: row.get(17)?,
            peak_total_mem_bytes: row.get(18)?,
            cgroup_memory_peak_bytes: row.get(19)?,
            peak_swap_bytes: row.get(20)?,
            peak_pids: row.get(21)?,
            io_read_bytes: row.get(22)?,
            io_write_bytes: row.get(23)?,
            attribution_source: row.get(24)?,
            telemetry_completeness: row.get(25)?,
            oom_killed: row.get(26)?,
            oom_attribution_source: row.get(27)?,
            preempted: row.get(28)?,
            exit_code: row.get(29)?,
            succeeded: row.get(30)?,
            failure_class: row.get(31)?,
            failed_phase: row.get(32)?,
            retry_count: row.get(33)?,
            flaky_pass: row.get(34)?,
            pressure_band_at_start: row.get(35)?,
            mem_avail_at_start: row.get(36)?,
            host_mem_total_bytes: row.get(37)?,
            host_threads: row.get(38)?,
            finished_at: row.get(39)?,
            started_ms: row.get(40)?,
            finished_ms: row.get(41)?,
            phase_timeline_json: row.get(42)?,
            log_path: row.get(43)?,
            peak_active_cores: row.get(44)?,
        })
    }

    pub(super) fn into_sample(self) -> Result<BuildSample, StoreError> {
        Ok(BuildSample {
            sample_id: Some(self.sample_id),
            run_id: self.run_id,
            drv_path: DrvPath(self.drv_path),
            pkg_key: PkgKey(self.pkg_key),
            pname: self.pname,
            version: self.version,
            assigned_mode: ScheduleMode::from_str(&self.assigned_mode)?,
            mode_source: ModeSource::from_str(&self.mode_source)?,
            assigned_cores: i64_to_u16("assigned_cores", self.assigned_cores)?,
            concurrent_jobs_start: i64_to_u16("concurrent_jobs_start", self.concurrent_jobs_start)?,
            concurrent_jobs_max: i64_to_u16("concurrent_jobs_max", self.concurrent_jobs_max)?,
            wall_sec: self.wall_sec,
            phase_durations_json: self.phase_durations_json,
            detected_flags_json: self.detected_flags_json,
            cpu_user_sec: self.cpu_user_sec,
            cpu_sys_sec: self.cpu_sys_sec,
            build_phase_cpu_sec: self.build_phase_cpu_sec,
            peak_anon_commit_bytes: opt_i64_to_u64(
                "peak_anon_commit_bytes",
                self.peak_anon_commit_bytes,
            )?,
            peak_total_mem_bytes: opt_i64_to_u64(
                "peak_total_mem_bytes",
                self.peak_total_mem_bytes,
            )?,
            cgroup_memory_peak_bytes: opt_i64_to_u64(
                "cgroup_memory_peak_bytes",
                self.cgroup_memory_peak_bytes,
            )?,
            peak_swap_bytes: opt_i64_to_u64("peak_swap_bytes", self.peak_swap_bytes)?,
            peak_pids: opt_i64_to_u32("peak_pids", self.peak_pids)?,
            io_read_bytes: opt_i64_to_u64("io_read_bytes", self.io_read_bytes)?,
            io_write_bytes: opt_i64_to_u64("io_write_bytes", self.io_write_bytes)?,
            attribution_source: AttributionSource::from_str(&self.attribution_source)?,
            telemetry_completeness: TelemetryCompleteness::from_str(&self.telemetry_completeness)?,
            oom_killed: self.oom_killed != 0,
            oom_attribution_source: OomAttributionSource::from_str(&self.oom_attribution_source)?,
            preempted: self.preempted != 0,
            exit_code: self.exit_code,
            succeeded: self.succeeded != 0,
            failure_class: self
                .failure_class
                .as_deref()
                .map(FailureClass::from_str)
                .transpose()?,
            failed_phase: self.failed_phase,
            retry_count: i64_to_u8("retry_count", self.retry_count)?,
            flaky_pass: self.flaky_pass != 0,
            pressure_band_at_start: PressureBand::from_str(&self.pressure_band_at_start)?,
            mem_avail_at_start: opt_i64_to_u64("mem_avail_at_start", self.mem_avail_at_start)?,
            host_mem_total_bytes: opt_i64_to_u64(
                "host_mem_total_bytes",
                self.host_mem_total_bytes,
            )?,
            host_threads: opt_i64_to_u16("host_threads", self.host_threads)?,
            finished_at: self.finished_at,
            started_ms: self.started_ms,
            finished_ms: self.finished_ms,
            phase_timeline_json: self.phase_timeline_json,
            log_path: self.log_path,
            peak_active_cores: self.peak_active_cores,
        })
    }
}

pub(super) struct RawRunTelemetryRow {
    run_id: i64,
    timestamp_ms: i64,
    pressure_band: String,
    active_jobs: i64,
    cores_used: i64,
    core_budget: i64,
    mem_avail_bytes: i64,
    effective_ram_bytes: i64,
    admit_budget_bytes: i64,
    arc_size_bytes: Option<i64>,
    arc_reclaim_bytes: Option<i64>,
    disk_swap_used: i64,
    zram_used: i64,
    psi_mem_some10: f64,
    psi_mem_full10: f64,
    psi_io_full10: f64,
    cpu_busy_ratio: Option<f64>,
    psi_cpu_some10: Option<f64>,
    user_psi_cpu_some10: Option<f64>,
    system_psi_cpu_some10: Option<f64>,
    non_build_busy_cores: Option<f64>,
}

impl RawRunTelemetryRow {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            run_id: row.get(0)?,
            timestamp_ms: row.get(1)?,
            pressure_band: row.get(2)?,
            active_jobs: row.get(3)?,
            cores_used: row.get(4)?,
            core_budget: row.get(5)?,
            mem_avail_bytes: row.get(6)?,
            effective_ram_bytes: row.get(7)?,
            admit_budget_bytes: row.get(8)?,
            arc_size_bytes: row.get(9)?,
            arc_reclaim_bytes: row.get(10)?,
            disk_swap_used: row.get(11)?,
            zram_used: row.get(12)?,
            psi_mem_some10: row.get(13)?,
            psi_mem_full10: row.get(14)?,
            psi_io_full10: row.get(15)?,
            cpu_busy_ratio: row.get(16)?,
            psi_cpu_some10: row.get(17)?,
            user_psi_cpu_some10: row.get(18)?,
            system_psi_cpu_some10: row.get(19)?,
            non_build_busy_cores: row.get(20)?,
        })
    }

    pub(super) fn into_sample(self) -> Result<RunTelemetrySample, StoreError> {
        Ok(RunTelemetrySample {
            run_id: self.run_id,
            timestamp_ms: self.timestamp_ms,
            pressure_band: PressureBand::from_str(&self.pressure_band)?,
            active_jobs: i64_to_u16("active_jobs", self.active_jobs)?,
            cores_used: i64_to_u16("cores_used", self.cores_used)?,
            core_budget: i64_to_u16("core_budget", self.core_budget)?,
            mem_avail_bytes: i64_to_u64("mem_avail_bytes", self.mem_avail_bytes)?,
            effective_ram_bytes: i64_to_u64("effective_ram_bytes", self.effective_ram_bytes)?,
            admit_budget_bytes: i64_to_u64("admit_budget_bytes", self.admit_budget_bytes)?,
            arc_size_bytes: opt_i64_to_u64("arc_size_bytes", self.arc_size_bytes)?,
            arc_reclaim_bytes: opt_i64_to_u64("arc_reclaim_bytes", self.arc_reclaim_bytes)?,
            disk_swap_used_bytes: i64_to_u64("disk_swap_used", self.disk_swap_used)?,
            zram_used_bytes: i64_to_u64("zram_used", self.zram_used)?,
            psi_mem_some10: self.psi_mem_some10,
            psi_mem_full10: self.psi_mem_full10,
            psi_io_full10: self.psi_io_full10,
            cpu_busy_ratio: self.cpu_busy_ratio,
            psi_cpu_some10: self.psi_cpu_some10,
            user_psi_cpu_some10: self.user_psi_cpu_some10,
            system_psi_cpu_some10: self.system_psi_cpu_some10,
            non_build_busy_cores: self.non_build_busy_cores,
        })
    }
}

pub(super) struct RawPkgProfileRow {
    pkg_key: String,
    sample_count: i64,
    serial_sec: f64,
    parallel_work_sec: f64,
    peak_active_cores: Option<f64>,
    max_useful_cores: Option<i64>,
    peak_commit_bytes: Option<i64>,
    p95_peak_swap_bytes: Option<i64>,
    base_mem_bytes: Option<i64>,
    mem_per_core_bytes: Option<i64>,
    single_point_ref_cores: Option<i64>,
    is_calibrated: i64,
    max_tested_cores: Option<i64>,
    oversubscription_max: Option<f64>,
    is_oversubscriber: i64,
    observed_mode: Option<String>,
    observed_pgo: i64,
    accelerator: String,
    flaky_rate: f64,
    consecutive_clean_passes: i64,
    oom_rate: f64,
    last_oom_cores: Option<i64>,
    last_oom_host_mem_bytes: Option<i64>,
    confidence: f64,
    builds_since_mode_change: i64,
    last_mode_change_at: Option<i64>,
    updated_at: i64,
}

impl RawPkgProfileRow {
    pub(super) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            pkg_key: row.get(0)?,
            sample_count: row.get(1)?,
            serial_sec: row.get(2)?,
            parallel_work_sec: row.get(3)?,
            peak_active_cores: row.get(4)?,
            max_useful_cores: row.get(5)?,
            peak_commit_bytes: row.get(6)?,
            p95_peak_swap_bytes: row.get(7)?,
            base_mem_bytes: row.get(8)?,
            mem_per_core_bytes: row.get(9)?,
            single_point_ref_cores: row.get(10)?,
            is_calibrated: row.get(11)?,
            max_tested_cores: row.get(12)?,
            oversubscription_max: row.get(13)?,
            is_oversubscriber: row.get(14)?,
            observed_mode: row.get(15)?,
            observed_pgo: row.get(16)?,
            accelerator: row.get(17)?,
            flaky_rate: row.get(18)?,
            consecutive_clean_passes: row.get(19)?,
            oom_rate: row.get(20)?,
            last_oom_cores: row.get(21)?,
            last_oom_host_mem_bytes: row.get(22)?,
            confidence: row.get(23)?,
            builds_since_mode_change: row.get(24)?,
            last_mode_change_at: row.get(25)?,
            updated_at: row.get(26)?,
        })
    }

    pub(super) fn into_profile(self) -> Result<PkgProfile, StoreError> {
        Ok(PkgProfile {
            pkg_key: PkgKey(self.pkg_key),
            sample_count: i64_to_u32("sample_count", self.sample_count)?,
            serial_sec: self.serial_sec,
            parallel_work_sec: self.parallel_work_sec,
            peak_active_cores: self.peak_active_cores,
            max_useful_cores: opt_i64_to_u16("max_useful_cores", self.max_useful_cores)?,
            peak_commit_bytes: opt_i64_to_u64("peak_commit_bytes", self.peak_commit_bytes)?,
            p95_peak_swap_bytes: opt_i64_to_u64("p95_peak_swap_bytes", self.p95_peak_swap_bytes)?,
            base_mem_bytes: opt_i64_to_u64("base_mem_bytes", self.base_mem_bytes)?,
            mem_per_core_bytes: opt_i64_to_u64("mem_per_core_bytes", self.mem_per_core_bytes)?,
            single_point_ref_cores: opt_i64_to_u16(
                "single_point_ref_cores",
                self.single_point_ref_cores,
            )?,
            is_calibrated: self.is_calibrated != 0,
            max_tested_cores: opt_i64_to_u16("max_tested_cores", self.max_tested_cores)?,
            oversubscription_max: self.oversubscription_max,
            is_oversubscriber: self.is_oversubscriber != 0,
            observed_mode: self
                .observed_mode
                .as_deref()
                .map(ScheduleMode::from_str)
                .transpose()?,
            observed_pgo: self.observed_pgo != 0,
            accelerator: Accelerator::from_str(&self.accelerator)?,
            flaky_rate: self.flaky_rate,
            consecutive_clean_passes: i64_to_u32(
                "consecutive_clean_passes",
                self.consecutive_clean_passes,
            )?,
            oom_rate: self.oom_rate,
            last_oom_cores: opt_i64_to_u16("last_oom_cores", self.last_oom_cores)?,
            last_oom_host_mem_bytes: opt_i64_to_u64(
                "last_oom_host_mem_bytes",
                self.last_oom_host_mem_bytes,
            )?,
            confidence: self.confidence,
            builds_since_mode_change: i64_to_u32(
                "builds_since_mode_change",
                self.builds_since_mode_change,
            )?,
            last_mode_change_at: self.last_mode_change_at,
            updated_at: self.updated_at,
        })
    }
}
