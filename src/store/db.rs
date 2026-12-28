use std::path::{Path, PathBuf};
use std::str::FromStr;

use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, params};

use crate::store::migrations::{CURRENT_SCHEMA_VERSION, current_user_version, run_migrations};
use crate::types::{
    Accelerator, ActivateAction, AttributionSource, BuildSample, DrvPath, DrvStateRecord,
    DrvStateStatus, EnumParseError, FailureClass, ModeSource, OomAttributionSource, PkgKey,
    PkgProfile, PressureBand, RunOutcome, RunRecord, ScheduleMode, TelemetryCompleteness,
};

pub const DEFAULT_RETENTION_DAYS: u64 = 180;
pub const DEFAULT_MIN_SAMPLES_PER_PKG: usize = 24;

const BUILD_SAMPLE_COLS: &str = "\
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
    mem_avail_at_start, host_mem_total_bytes, host_threads, finished_at";

const PKG_PROFILE_COLS: &str = "\
    pkg_key, sample_count, ewma_wall_sec, \
    peak_commit_bytes, p95_peak_swap_bytes, \
    base_mem_bytes, mem_per_core_bytes, single_point_ref_cores, is_calibrated, \
    build_parallelism_p50, core_efficiency, max_tested_cores, \
    oversubscription_max, is_oversubscriber, \
    observed_mode, observed_pgo, accelerator, \
    flaky_rate, consecutive_clean_passes, \
    oom_rate, last_oom_cores, last_oom_host_mem_bytes, \
    confidence, builds_since_mode_change, last_mode_change_at, updated_at";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("failed to prepare state directory {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("database schema version {found} is newer than supported version {max_supported}")]
    UnsupportedSchemaVersion { found: u32, max_supported: u32 },
    #[error("database exists but is uninitialized (schema version 0)")]
    UninitializedSchema,
    #[error("corrupt enum value in database: {0}")]
    InvalidEnum(#[from] EnumParseError),
    #[error("integer conversion error for column {column}: {value}")]
    IntegerRange { column: &'static str, value: String },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MaintenanceReport {
    pub crashed_runs: usize,
    pub pruned_samples: usize,
}

pub fn cutoff_unix_days_ago(now_unix: i64, days: u64) -> i64 {
    let secs = i64::try_from(days.saturating_mul(86_400)).unwrap_or(i64::MAX);
    now_unix.saturating_sub(secs)
}

pub fn default_state_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("pacer");
    }
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("pacer");
    }
    PathBuf::from(".pacer-state")
}

pub fn default_db_path() -> PathBuf {
    default_state_dir().join("state.db")
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|source| StoreError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn, true)
    }

    /// Opens an existing SQLite store strictly read-only without creating directories, DB files,
    /// or WAL journals. Returns `Ok(None)` when `path` does not exist yet.
    pub fn open_read_only(path: &Path) -> Result<Option<Self>, StoreError> {
        if !path.exists() {
            return Ok(None);
        }
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.pragma_update(None, "busy_timeout", 5000i64)?;
        let ver = current_user_version(&conn)?;
        if ver > CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: ver,
                max_supported: CURRENT_SCHEMA_VERSION,
            });
        }
        if ver == 0 {
            return Err(StoreError::UninitializedSchema);
        }
        Ok(Some(Self { conn }))
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn, false)
    }

    fn init(mut conn: Connection, enable_wal: bool) -> Result<Self, StoreError> {
        if enable_wal {
            conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
                row.get::<_, String>(0)
            })?;
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000i64)?;
        run_migrations(&mut conn)?;
        Ok(Self { conn })
    }

    pub fn schema_version(&self) -> Result<u32, StoreError> {
        current_user_version(&self.conn)
    }

    /// Marks stale in-progress runs from prior crashes and prunes samples older than 180 days
    /// while preserving at least the newest 24 samples per `pkg_key`.
    pub fn run_startup_maintenance(
        &mut self,
        now_unix: i64,
    ) -> Result<MaintenanceReport, StoreError> {
        let tx = self.conn.transaction()?;
        let crashed_runs = mark_stale_runs_crashed_on(&tx, now_unix)?;
        let pruned_samples = prune_old_samples_on(
            &tx,
            now_unix,
            DEFAULT_RETENTION_DAYS,
            DEFAULT_MIN_SAMPLES_PER_PKG,
        )?;
        tx.commit()?;
        Ok(MaintenanceReport {
            crashed_runs,
            pruned_samples,
        })
    }

    pub fn create_run(
        &self,
        flake_ref: &str,
        target_host: Option<&str>,
        action: ActivateAction,
        top_drv: &DrvPath,
        started_at: i64,
    ) -> Result<i64, StoreError> {
        self.conn.execute(
            "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, outcome)
             VALUES (?1, ?2, ?3, ?4, ?5, 'running')",
            params![
                flake_ref,
                target_host,
                action.as_str(),
                top_drv.as_str(),
                started_at,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn finish_run(
        &self,
        run_id: i64,
        outcome: RunOutcome,
        finished_at: i64,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE runs SET outcome = ?1, finished_at = ?2 WHERE run_id = ?3",
            params![outcome.as_str(), finished_at, run_id],
        )?;
        Ok(())
    }

    pub fn get_run(&self, run_id: i64) -> Result<Option<RunRecord>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT run_id, flake_ref, target_host, action, top_drv, started_at, finished_at, outcome
                 FROM runs WHERE run_id = ?1",
                params![run_id],
                RawRunRow::from_row,
            )
            .optional()?;
        row.map(RawRunRow::into_record).transpose()
    }

    pub fn list_recent_runs(&self, limit: usize) -> Result<Vec<RunRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT run_id, flake_ref, target_host, action, top_drv, started_at, finished_at, outcome
             FROM runs
             ORDER BY started_at DESC, run_id DESC
             LIMIT ?1",
        )?;
        let rows = stmt
            .query_map(params![usize_to_i64("limit", limit)?], RawRunRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter().map(RawRunRow::into_record).collect()
    }

    pub fn mark_stale_runs_crashed(&self, now_unix: i64) -> Result<usize, StoreError> {
        mark_stale_runs_crashed_on(&self.conn, now_unix)
    }

    pub fn upsert_drv_state(&self, record: &DrvStateRecord) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO drv_state (
                 drv_path, pkg_key, status, attempts,
                 last_failure_class, last_tail_hash, last_error_excerpt, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(drv_path) DO UPDATE SET
                 pkg_key = excluded.pkg_key,
                 status = excluded.status,
                 attempts = excluded.attempts,
                 last_failure_class = excluded.last_failure_class,
                 last_tail_hash = excluded.last_tail_hash,
                 last_error_excerpt = excluded.last_error_excerpt,
                 updated_at = excluded.updated_at",
            params![
                record.drv_path.as_str(),
                record.pkg_key.as_str(),
                record.status.as_str(),
                i64::from(record.attempts),
                record.last_failure_class.map(FailureClass::as_str),
                record.last_tail_hash.as_deref(),
                record.last_error_excerpt.as_deref(),
                record.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_drv_state(&self, drv_path: &DrvPath) -> Result<Option<DrvStateRecord>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT drv_path, pkg_key, status, attempts,
                        last_failure_class, last_tail_hash, last_error_excerpt, updated_at
                 FROM drv_state WHERE drv_path = ?1",
                params![drv_path.as_str()],
                RawDrvStateRow::from_row,
            )
            .optional()?;
        row.map(RawDrvStateRow::into_record).transpose()
    }

    pub fn list_drv_states_by_status(
        &self,
        status: DrvStateStatus,
    ) -> Result<Vec<DrvStateRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT drv_path, pkg_key, status, attempts,
                    last_failure_class, last_tail_hash, last_error_excerpt, updated_at
             FROM drv_state
             WHERE status = ?1
             ORDER BY updated_at DESC, drv_path ASC",
        )?;
        let rows = stmt
            .query_map(params![status.as_str()], RawDrvStateRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter().map(RawDrvStateRow::into_record).collect()
    }

    pub fn delete_drv_state(&self, drv_path: &DrvPath) -> Result<bool, StoreError> {
        let affected = self.conn.execute(
            "DELETE FROM drv_state WHERE drv_path = ?1",
            params![drv_path.as_str()],
        )?;
        Ok(affected > 0)
    }

    pub fn insert_build_sample(&self, sample: &BuildSample) -> Result<i64, StoreError> {
        self.conn.execute(
            "INSERT INTO build_samples (
                 run_id, drv_path, pkg_key, pname, version,
                 assigned_mode, mode_source, assigned_cores,
                 concurrent_jobs_start, concurrent_jobs_max,
                 wall_sec, phase_durations_json, detected_flags_json,
                 cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                 peak_anon_commit_bytes, peak_total_mem_bytes,
                 cgroup_memory_peak_bytes, peak_swap_bytes, peak_pids,
                 io_read_bytes, io_write_bytes,
                 attribution_source, telemetry_completeness,
                 oom_killed, oom_attribution_source, preempted,
                 exit_code, succeeded, failure_class, failed_phase,
                 retry_count, flaky_pass, pressure_band_at_start,
                 mem_avail_at_start, host_mem_total_bytes, host_threads, finished_at
             ) VALUES (
                 ?1, ?2, ?3, ?4, ?5,
                 ?6, ?7, ?8,
                 ?9, ?10,
                 ?11, ?12, ?13,
                 ?14, ?15, ?16,
                 ?17, ?18,
                 ?19, ?20, ?21,
                 ?22, ?23,
                 ?24, ?25,
                 ?26, ?27, ?28,
                 ?29, ?30, ?31, ?32,
                 ?33, ?34, ?35,
                 ?36, ?37, ?38, ?39
             )",
            params![
                sample.run_id,
                sample.drv_path.as_str(),
                sample.pkg_key.as_str(),
                &sample.pname,
                &sample.version,
                sample.assigned_mode.as_str(),
                sample.mode_source.as_str(),
                i64::from(sample.assigned_cores),
                i64::from(sample.concurrent_jobs_start),
                i64::from(sample.concurrent_jobs_max),
                sanitize_f64(sample.wall_sec),
                &sample.phase_durations_json,
                &sample.detected_flags_json,
                sanitize_opt_f64(sample.cpu_user_sec),
                sanitize_opt_f64(sample.cpu_sys_sec),
                sanitize_opt_f64(sample.build_phase_cpu_sec),
                opt_u64_to_i64("peak_anon_commit_bytes", sample.peak_anon_commit_bytes)?,
                opt_u64_to_i64("peak_total_mem_bytes", sample.peak_total_mem_bytes)?,
                opt_u64_to_i64("cgroup_memory_peak_bytes", sample.cgroup_memory_peak_bytes)?,
                opt_u64_to_i64("peak_swap_bytes", sample.peak_swap_bytes)?,
                sample.peak_pids.map(i64::from),
                opt_u64_to_i64("io_read_bytes", sample.io_read_bytes)?,
                opt_u64_to_i64("io_write_bytes", sample.io_write_bytes)?,
                sample.attribution_source.as_str(),
                sample.telemetry_completeness.as_str(),
                bool_to_int(sample.oom_killed),
                sample.oom_attribution_source.as_str(),
                bool_to_int(sample.preempted),
                sample.exit_code,
                bool_to_int(sample.succeeded),
                sample.failure_class.map(FailureClass::as_str),
                sample.failed_phase.as_deref(),
                i64::from(sample.retry_count),
                bool_to_int(sample.flaky_pass),
                sample.pressure_band_at_start.as_str(),
                opt_u64_to_i64("mem_avail_at_start", sample.mem_avail_at_start)?,
                opt_u64_to_i64("host_mem_total_bytes", sample.host_mem_total_bytes)?,
                sample.host_threads.map(i64::from),
                sample.finished_at,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    pub fn list_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
        limit: usize,
    ) -> Result<Vec<BuildSample>, StoreError> {
        let sql = format!(
            "SELECT {BUILD_SAMPLE_COLS}
             FROM build_samples
             WHERE pkg_key = ?1
             ORDER BY finished_at DESC, sample_id DESC
             LIMIT ?2"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(
                params![pkg_key.as_str(), usize_to_i64("limit", limit)?],
                RawBuildSampleRow::from_row,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawBuildSampleRow::into_sample)
            .collect()
    }

    /// Queries only non-preempted samples so a burst of `CRITICAL` preemptions cannot starve
    /// the profiler's rolling window.
    pub fn list_non_preempted_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
        limit: usize,
    ) -> Result<Vec<BuildSample>, StoreError> {
        let sql = format!(
            "SELECT {BUILD_SAMPLE_COLS}
             FROM build_samples
             WHERE pkg_key = ?1 AND preempted = 0
             ORDER BY finished_at DESC, sample_id DESC
             LIMIT ?2"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(
                params![pkg_key.as_str(), usize_to_i64("limit", limit)?],
                RawBuildSampleRow::from_row,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawBuildSampleRow::into_sample)
            .collect()
    }

    pub fn list_samples_for_run(&self, run_id: i64) -> Result<Vec<BuildSample>, StoreError> {
        let sql = format!(
            "SELECT {BUILD_SAMPLE_COLS}
             FROM build_samples
             WHERE run_id = ?1
             ORDER BY finished_at ASC, sample_id ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![run_id], RawBuildSampleRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawBuildSampleRow::into_sample)
            .collect()
    }

    pub fn delete_samples_for_pkg(&self, pkg_key: &PkgKey) -> Result<usize, StoreError> {
        let count = self.conn.execute(
            "DELETE FROM build_samples WHERE pkg_key = ?1",
            params![pkg_key.as_str()],
        )?;
        Ok(count)
    }

    pub fn prune_old_samples(
        &self,
        now_unix: i64,
        retention_days: u64,
        min_keep_per_pkg: usize,
    ) -> Result<usize, StoreError> {
        prune_old_samples_on(&self.conn, now_unix, retention_days, min_keep_per_pkg)
    }

    pub fn upsert_pkg_profile(&self, profile: &PkgProfile) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO pkg_profiles (
                 pkg_key, sample_count, ewma_wall_sec,
                 peak_commit_bytes, p95_peak_swap_bytes,
                 base_mem_bytes, mem_per_core_bytes, single_point_ref_cores, is_calibrated,
                 build_parallelism_p50, core_efficiency, max_tested_cores,
                 oversubscription_max, is_oversubscriber,
                 observed_mode, observed_pgo, accelerator,
                 flaky_rate, consecutive_clean_passes,
                 oom_rate, last_oom_cores, last_oom_host_mem_bytes,
                 confidence, builds_since_mode_change, last_mode_change_at, updated_at
             ) VALUES (
                 ?1, ?2, ?3,
                 ?4, ?5,
                 ?6, ?7, ?8, ?9,
                 ?10, ?11, ?12,
                 ?13, ?14,
                 ?15, ?16, ?17,
                 ?18, ?19,
                 ?20, ?21, ?22,
                 ?23, ?24, ?25, ?26
             )
             ON CONFLICT(pkg_key) DO UPDATE SET
                 sample_count = excluded.sample_count,
                 ewma_wall_sec = excluded.ewma_wall_sec,
                 peak_commit_bytes = excluded.peak_commit_bytes,
                 p95_peak_swap_bytes = excluded.p95_peak_swap_bytes,
                 base_mem_bytes = excluded.base_mem_bytes,
                 mem_per_core_bytes = excluded.mem_per_core_bytes,
                 single_point_ref_cores = excluded.single_point_ref_cores,
                 is_calibrated = excluded.is_calibrated,
                 build_parallelism_p50 = excluded.build_parallelism_p50,
                 core_efficiency = excluded.core_efficiency,
                 max_tested_cores = excluded.max_tested_cores,
                 oversubscription_max = excluded.oversubscription_max,
                 is_oversubscriber = excluded.is_oversubscriber,
                 observed_mode = excluded.observed_mode,
                 observed_pgo = excluded.observed_pgo,
                 accelerator = excluded.accelerator,
                 flaky_rate = excluded.flaky_rate,
                 consecutive_clean_passes = excluded.consecutive_clean_passes,
                 oom_rate = excluded.oom_rate,
                 last_oom_cores = excluded.last_oom_cores,
                 last_oom_host_mem_bytes = excluded.last_oom_host_mem_bytes,
                 confidence = excluded.confidence,
                 builds_since_mode_change = excluded.builds_since_mode_change,
                 last_mode_change_at = excluded.last_mode_change_at,
                 updated_at = excluded.updated_at",
            params![
                profile.pkg_key.as_str(),
                i64::from(profile.sample_count),
                sanitize_f64(profile.ewma_wall_sec),
                opt_u64_to_i64("peak_commit_bytes", profile.peak_commit_bytes)?,
                opt_u64_to_i64("p95_peak_swap_bytes", profile.p95_peak_swap_bytes)?,
                opt_u64_to_i64("base_mem_bytes", profile.base_mem_bytes)?,
                opt_u64_to_i64("mem_per_core_bytes", profile.mem_per_core_bytes)?,
                profile.single_point_ref_cores.map(i64::from),
                bool_to_int(profile.is_calibrated),
                sanitize_opt_f64(profile.build_parallelism_p50),
                sanitize_opt_f64(profile.core_efficiency),
                profile.max_tested_cores.map(i64::from),
                sanitize_opt_f64(profile.oversubscription_max),
                bool_to_int(profile.is_oversubscriber),
                profile.observed_mode.map(ScheduleMode::as_str),
                bool_to_int(profile.observed_pgo),
                profile.accelerator.as_str(),
                sanitize_f64(profile.flaky_rate),
                i64::from(profile.consecutive_clean_passes),
                sanitize_f64(profile.oom_rate),
                profile.last_oom_cores.map(i64::from),
                opt_u64_to_i64("last_oom_host_mem_bytes", profile.last_oom_host_mem_bytes)?,
                sanitize_f64(profile.confidence),
                i64::from(profile.builds_since_mode_change),
                profile.last_mode_change_at,
                profile.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_pkg_profile(&self, pkg_key: &PkgKey) -> Result<Option<PkgProfile>, StoreError> {
        let sql = format!("SELECT {PKG_PROFILE_COLS} FROM pkg_profiles WHERE pkg_key = ?1");
        let row = self
            .conn
            .query_row(&sql, params![pkg_key.as_str()], RawPkgProfileRow::from_row)
            .optional()?;
        row.map(RawPkgProfileRow::into_profile).transpose()
    }

    pub fn list_all_pkg_profiles(&self) -> Result<Vec<PkgProfile>, StoreError> {
        let sql = format!("SELECT {PKG_PROFILE_COLS} FROM pkg_profiles ORDER BY pkg_key ASC");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map([], RawPkgProfileRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawPkgProfileRow::into_profile)
            .collect()
    }

    pub fn delete_pkg_profile(&self, pkg_key: &PkgKey) -> Result<bool, StoreError> {
        let affected = self.conn.execute(
            "DELETE FROM pkg_profiles WHERE pkg_key = ?1",
            params![pkg_key.as_str()],
        )?;
        Ok(affected > 0)
    }

    /// Atomically deletes stale `pkg_profiles` and their associated `build_samples` so stale
    /// history cannot resurrect deleted profiles on the next build.
    pub fn reset_stale_profiles(
        &mut self,
        days: u64,
        now_unix: i64,
    ) -> Result<(usize, usize), StoreError> {
        let cutoff = cutoff_unix_days_ago(now_unix, days);
        let tx = self.conn.transaction()?;
        let samples = tx.execute(
            "DELETE FROM build_samples
             WHERE pkg_key IN (SELECT pkg_key FROM pkg_profiles WHERE updated_at < ?1)",
            params![cutoff],
        )?;
        let profiles = tx.execute(
            "DELETE FROM pkg_profiles WHERE updated_at < ?1",
            params![cutoff],
        )?;
        tx.commit()?;
        Ok((profiles, samples))
    }

    pub fn reset_all_profiles(&mut self) -> Result<usize, StoreError> {
        let tx = self.conn.transaction()?;
        let profiles = tx.execute("DELETE FROM pkg_profiles", [])?;
        tx.execute("DELETE FROM build_samples", [])?;
        tx.commit()?;
        Ok(profiles)
    }
}

fn mark_stale_runs_crashed_on(conn: &Connection, now_unix: i64) -> Result<usize, StoreError> {
    let count = conn.execute(
        "UPDATE runs
         SET outcome = 'crashed',
             finished_at = COALESCE(finished_at, ?1)
         WHERE outcome = 'running'",
        params![now_unix],
    )?;
    Ok(count)
}

fn prune_old_samples_on(
    conn: &Connection,
    now_unix: i64,
    retention_days: u64,
    min_keep_per_pkg: usize,
) -> Result<usize, StoreError> {
    let cutoff = cutoff_unix_days_ago(now_unix, retention_days);
    let min_keep = usize_to_i64("min_keep_per_pkg", min_keep_per_pkg)?;
    let count = conn.execute(
        "DELETE FROM build_samples
         WHERE sample_id IN (
             SELECT sample_id FROM (
                 SELECT
                     sample_id,
                     finished_at,
                     ROW_NUMBER() OVER (
                         PARTITION BY pkg_key
                         ORDER BY finished_at DESC, sample_id DESC
                     ) AS rn
                 FROM build_samples
             )
             WHERE finished_at < ?1 AND rn > ?2
         )",
        params![cutoff, min_keep],
    )?;
    Ok(count)
}

/// SQLite stores IEEE `NaN` as `NULL`, which violates `NOT NULL` REAL columns.
fn sanitize_f64(v: f64) -> f64 {
    if v.is_finite() { v } else { 0.0 }
}

fn sanitize_opt_f64(v: Option<f64>) -> Option<f64> {
    v.filter(|x| x.is_finite())
}

fn bool_to_int(v: bool) -> i64 {
    i64::from(v)
}

fn usize_to_i64(column: &'static str, v: usize) -> Result<i64, StoreError> {
    i64::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn opt_u64_to_i64(column: &'static str, v: Option<u64>) -> Result<Option<i64>, StoreError> {
    v.map(|n| {
        i64::try_from(n).map_err(|_| StoreError::IntegerRange {
            column,
            value: n.to_string(),
        })
    })
    .transpose()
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

struct RawRunRow {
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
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

    fn into_record(self) -> Result<RunRecord, StoreError> {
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

struct RawDrvStateRow {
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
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

    fn into_record(self) -> Result<DrvStateRecord, StoreError> {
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

struct RawBuildSampleRow {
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
}

impl RawBuildSampleRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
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
        })
    }

    fn into_sample(self) -> Result<BuildSample, StoreError> {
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
        })
    }
}

struct RawPkgProfileRow {
    pkg_key: String,
    sample_count: i64,
    ewma_wall_sec: f64,
    peak_commit_bytes: Option<i64>,
    p95_peak_swap_bytes: Option<i64>,
    base_mem_bytes: Option<i64>,
    mem_per_core_bytes: Option<i64>,
    single_point_ref_cores: Option<i64>,
    is_calibrated: i64,
    build_parallelism_p50: Option<f64>,
    core_efficiency: Option<f64>,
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            pkg_key: row.get(0)?,
            sample_count: row.get(1)?,
            ewma_wall_sec: row.get(2)?,
            peak_commit_bytes: row.get(3)?,
            p95_peak_swap_bytes: row.get(4)?,
            base_mem_bytes: row.get(5)?,
            mem_per_core_bytes: row.get(6)?,
            single_point_ref_cores: row.get(7)?,
            is_calibrated: row.get(8)?,
            build_parallelism_p50: row.get(9)?,
            core_efficiency: row.get(10)?,
            max_tested_cores: row.get(11)?,
            oversubscription_max: row.get(12)?,
            is_oversubscriber: row.get(13)?,
            observed_mode: row.get(14)?,
            observed_pgo: row.get(15)?,
            accelerator: row.get(16)?,
            flaky_rate: row.get(17)?,
            consecutive_clean_passes: row.get(18)?,
            oom_rate: row.get(19)?,
            last_oom_cores: row.get(20)?,
            last_oom_host_mem_bytes: row.get(21)?,
            confidence: row.get(22)?,
            builds_since_mode_change: row.get(23)?,
            last_mode_change_at: row.get(24)?,
            updated_at: row.get(25)?,
        })
    }

    fn into_profile(self) -> Result<PkgProfile, StoreError> {
        Ok(PkgProfile {
            pkg_key: PkgKey(self.pkg_key),
            sample_count: i64_to_u32("sample_count", self.sample_count)?,
            ewma_wall_sec: self.ewma_wall_sec,
            peak_commit_bytes: opt_i64_to_u64("peak_commit_bytes", self.peak_commit_bytes)?,
            p95_peak_swap_bytes: opt_i64_to_u64("p95_peak_swap_bytes", self.p95_peak_swap_bytes)?,
            base_mem_bytes: opt_i64_to_u64("base_mem_bytes", self.base_mem_bytes)?,
            mem_per_core_bytes: opt_i64_to_u64("mem_per_core_bytes", self.mem_per_core_bytes)?,
            single_point_ref_cores: opt_i64_to_u16(
                "single_point_ref_cores",
                self.single_point_ref_cores,
            )?,
            is_calibrated: self.is_calibrated != 0,
            build_parallelism_p50: self.build_parallelism_p50,
            core_efficiency: self.core_efficiency,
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

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::store::CURRENT_SCHEMA_VERSION;
    use crate::types::GIB;

    fn sample_fixture(pkg_key: &str, run_id: Option<i64>, finished_at: i64) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id,
            drv_path: DrvPath::from(format!(
                "/nix/store/0123456789abcdef0123456789abcdef-{pkg_key}-{finished_at}.drv"
            )),
            pkg_key: PkgKey::from(pkg_key),
            pname: pkg_key.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Manual,
            assigned_cores: 16,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 2,
            wall_sec: 342.5,
            phase_durations_json: r#"{"unpackPhase":2.1,"buildPhase":330.0}"#.into(),
            detected_flags_json: r#"{"lto":true}"#.into(),
            cpu_user_sec: Some(4100.2),
            cpu_sys_sec: Some(180.5),
            build_phase_cpu_sec: Some(4050.0),
            peak_anon_commit_bytes: Some(22 * GIB),
            peak_total_mem_bytes: Some(24 * GIB),
            cgroup_memory_peak_bytes: Some(30 * GIB),
            peak_swap_bytes: Some(2 * GIB),
            peak_pids: Some(96),
            io_read_bytes: Some(5 * GIB),
            io_write_bytes: Some(8 * GIB),
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 0,
            succeeded: true,
            failure_class: None,
            failed_phase: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: Some(90 * GIB),
            host_mem_total_bytes: Some(256 * GIB),
            host_threads: Some(32),
            finished_at,
        }
    }

    #[test]
    fn opens_with_wal_pragmas_and_idempotent_migrations() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("nested").join("state.db");

        {
            let store = Store::open(&db_path).unwrap();
            assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
            let mode: String = store
                .conn
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "wal");
            let fk: i64 = store
                .conn
                .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
                .unwrap();
            assert_eq!(fk, 1);
            let timeout: i64 = store
                .conn
                .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
                .unwrap();
            assert_eq!(timeout, 5000);
        }

        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    }

    #[test]
    fn open_read_only_returns_none_without_creating_files_and_reads_existing_db() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("absent").join("state.db");
        assert!(Store::open_read_only(&missing).unwrap().is_none());
        assert!(!missing.parent().unwrap().exists());

        {
            let store = Store::open(&missing).unwrap();
            store
                .insert_build_sample(&sample_fixture("ro-pkg", None, 1000))
                .unwrap();
        }
        let ro = Store::open_read_only(&missing).unwrap().unwrap();
        assert_eq!(ro.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
        assert_eq!(
            ro.list_samples_for_pkg(&PkgKey::from("ro-pkg"), 10)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn rejects_newer_schema_version() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("future.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION + 1)
                .unwrap();
        }
        let err = Store::open(&db_path).err().unwrap();
        assert!(matches!(
            err,
            StoreError::UnsupportedSchemaVersion {
                found: 2,
                max_supported: 1
            }
        ));
    }

    #[test]
    fn runs_and_crash_recovery_lifecycle() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-nixos-system.drv");

        let (stale_id, done_id) = {
            let store = Store::open(&db_path).unwrap();
            let stale_id = store
                .create_run(".#workstation", None, ActivateAction::Switch, &top, 1000)
                .unwrap();
            let done_id = store
                .create_run(
                    ".#remote-host",
                    Some("user@remote-host"),
                    ActivateAction::Build,
                    &top,
                    1100,
                )
                .unwrap();
            store
                .finish_run(done_id, RunOutcome::Succeeded, 1500)
                .unwrap();
            (stale_id, done_id)
        };

        let mut store = Store::open(&db_path).unwrap();
        let report = store.run_startup_maintenance(2000).unwrap();
        assert_eq!(report.crashed_runs, 1);
        assert_eq!(report.pruned_samples, 0);

        let stale = store.get_run(stale_id).unwrap().unwrap();
        assert_eq!(stale.outcome, RunOutcome::Crashed);
        assert_eq!(stale.finished_at, Some(2000));

        let done = store.get_run(done_id).unwrap().unwrap();
        assert_eq!(done.outcome, RunOutcome::Succeeded);
        assert_eq!(done.target_host.as_deref(), Some("user@remote-host"));
        assert_eq!(done.finished_at, Some(1500));

        let recent = store.list_recent_runs(10).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].run_id, done_id);
        assert_eq!(recent[1].run_id, stale_id);
    }

    #[test]
    fn drv_state_build_samples_and_pkg_profiles_full_crud() {
        let dir = TempDir::new().unwrap();
        let mut store = Store::open(&dir.path().join("state.db")).unwrap();

        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");
        let run_id = store
            .create_run(".#build-host", None, ActivateAction::Build, &top, 1000)
            .unwrap();

        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-chromium-135.drv");
        let state = DrvStateRecord {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("chromium"),
            status: DrvStateStatus::Interrupted,
            attempts: 1,
            last_failure_class: Some(FailureClass::OomOrResource),
            last_tail_hash: Some("deadbeef".into()),
            last_error_excerpt: Some("killed by OOM".into()),
            updated_at: 1050,
        };
        store.upsert_drv_state(&state).unwrap();
        assert_eq!(store.get_drv_state(&drv).unwrap(), Some(state));

        let realized = DrvStateRecord {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("chromium"),
            status: DrvStateStatus::Realized,
            attempts: 2,
            last_failure_class: None,
            last_tail_hash: None,
            last_error_excerpt: None,
            updated_at: 1200,
        };
        store.upsert_drv_state(&realized).unwrap();
        assert_eq!(store.get_drv_state(&drv).unwrap(), Some(realized.clone()));
        assert_eq!(
            store
                .list_drv_states_by_status(DrvStateStatus::Realized)
                .unwrap(),
            vec![realized]
        );
        assert!(store.delete_drv_state(&drv).unwrap());
        assert!(store.get_drv_state(&drv).unwrap().is_none());

        let sample = sample_fixture("chromium", Some(run_id), 1200);
        let sample_id = store.insert_build_sample(&sample).unwrap();
        let by_pkg = store
            .list_samples_for_pkg(&PkgKey::from("chromium"), 10)
            .unwrap();
        assert_eq!(by_pkg.len(), 1);
        assert_eq!(by_pkg[0].sample_id, Some(sample_id));
        assert_eq!(by_pkg[0].assigned_mode, ScheduleMode::Parallel);
        assert_eq!(by_pkg[0].mode_source, ModeSource::Manual);
        assert_eq!(by_pkg[0].peak_total_mem_bytes, Some(24 * GIB));
        assert_eq!(by_pkg[0].host_mem_total_bytes, Some(256 * GIB));
        assert_eq!(by_pkg[0].host_threads, Some(32));
        assert_eq!(by_pkg[0].attribution_source, AttributionSource::CgroupV2);

        let by_run = store.list_samples_for_run(run_id).unwrap();
        assert_eq!(by_run.len(), 1);

        let profile = PkgProfile {
            pkg_key: PkgKey::from("chromium"),
            sample_count: 4,
            ewma_wall_sec: 1200.0,
            peak_commit_bytes: Some(26 * GIB),
            p95_peak_swap_bytes: Some(2 * GIB),
            base_mem_bytes: Some(4 * GIB),
            mem_per_core_bytes: Some(2 * GIB),
            single_point_ref_cores: Some(16),
            is_calibrated: true,
            build_parallelism_p50: Some(14.5),
            core_efficiency: Some(0.91),
            max_tested_cores: Some(16),
            oversubscription_max: Some(1.4),
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::Rocm,
            flaky_rate: 0.0,
            consecutive_clean_passes: 4,
            oom_rate: 0.25,
            last_oom_cores: Some(24),
            last_oom_host_mem_bytes: Some(128 * GIB),
            confidence: 0.80,
            builds_since_mode_change: 2,
            last_mode_change_at: Some(1100),
            updated_at: 1200,
        };
        store.upsert_pkg_profile(&profile).unwrap();
        assert_eq!(
            store.get_pkg_profile(&PkgKey::from("chromium")).unwrap(),
            Some(profile.clone())
        );
        assert_eq!(store.list_all_pkg_profiles().unwrap(), vec![profile]);

        assert_eq!(store.reset_stale_profiles(u64::MAX, 1200).unwrap(), (0, 0));
        assert_eq!(store.reset_stale_profiles(1, 1200).unwrap(), (0, 0));
        assert_eq!(
            store.reset_stale_profiles(1, 1200 + 86_400 + 1).unwrap(),
            (1, 1)
        );
        assert!(store.list_all_pkg_profiles().unwrap().is_empty());
        assert!(
            store
                .list_samples_for_pkg(&PkgKey::from("chromium"), 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn non_preempted_query_and_nan_float_sanitization() {
        let store = Store::open_in_memory().unwrap();
        for i in 0..5 {
            let mut s = sample_fixture("busy-pkg", None, 1000 + i);
            s.wall_sec = f64::NAN;
            s.cpu_user_sec = Some(f64::INFINITY);
            store.insert_build_sample(&s).unwrap();
        }
        for i in 0..15 {
            let mut p = sample_fixture("busy-pkg", None, 2000 + i);
            p.preempted = true;
            store.insert_build_sample(&p).unwrap();
        }

        let non_preempted = store
            .list_non_preempted_samples_for_pkg(&PkgKey::from("busy-pkg"), 12)
            .unwrap();
        assert_eq!(non_preempted.len(), 5);
        assert_eq!(non_preempted[0].wall_sec, 0.0);
        assert_eq!(non_preempted[0].cpu_user_sec, None);
    }

    #[test]
    fn retention_prunes_over_180_days_while_keeping_at_least_24_per_pkg() {
        let dir = TempDir::new().unwrap();
        let mut store = Store::open(&dir.path().join("state.db")).unwrap();

        let day = 86_400_i64;
        let now = 300 * day;
        let old_base = 50 * day;
        let recent_base = 290 * day;

        for i in 0..20 {
            store
                .insert_build_sample(&sample_fixture("few-old", None, old_base + i))
                .unwrap();
        }
        for i in 0..30 {
            store
                .insert_build_sample(&sample_fixture("many-old", None, old_base + i))
                .unwrap();
        }
        for i in 0..30 {
            store
                .insert_build_sample(&sample_fixture("many-recent", None, recent_base + i))
                .unwrap();
        }
        for i in 0..20 {
            store
                .insert_build_sample(&sample_fixture("mixed", None, old_base + i))
                .unwrap();
        }
        for i in 0..10 {
            store
                .insert_build_sample(&sample_fixture("mixed", None, recent_base + i))
                .unwrap();
        }

        let report = store.run_startup_maintenance(now).unwrap();
        assert_eq!(report.pruned_samples, 12);

        let few_old = store
            .list_samples_for_pkg(&PkgKey::from("few-old"), 100)
            .unwrap();
        assert_eq!(few_old.len(), 20);

        let many_old = store
            .list_samples_for_pkg(&PkgKey::from("many-old"), 100)
            .unwrap();
        assert_eq!(many_old.len(), 24);
        assert_eq!(many_old.first().unwrap().finished_at, old_base + 29);
        assert_eq!(many_old.last().unwrap().finished_at, old_base + 6);

        let many_recent = store
            .list_samples_for_pkg(&PkgKey::from("many-recent"), 100)
            .unwrap();
        assert_eq!(many_recent.len(), 30);

        let mixed = store
            .list_samples_for_pkg(&PkgKey::from("mixed"), 100)
            .unwrap();
        assert_eq!(mixed.len(), 24);
        assert_eq!(mixed.first().unwrap().finished_at, recent_base + 9);
        assert_eq!(mixed.last().unwrap().finished_at, old_base + 6);
    }
}
