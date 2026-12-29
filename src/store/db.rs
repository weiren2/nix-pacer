use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::UNIX_EPOCH;

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, Row, Transaction, params};

use crate::store::migrations::{CURRENT_SCHEMA_VERSION, current_user_version, run_migrations};
use crate::types::{
    Accelerator, ActivateAction, AttributionSource, BuildSample, DrvPath, DrvStateRecord,
    DrvStateStatus, EnumParseError, FailureClass, ModeSource, OomAttributionSource, PkgKey,
    PkgProfile, PressureBand, RunOutcome, RunRecord, RunTelemetrySample, ScheduleMode,
    TelemetryCompleteness,
};

pub const DEFAULT_RETENTION_DAYS: u64 = 180;
pub const DEFAULT_MIN_SAMPLES_PER_PKG: usize = 24;
pub const DEFAULT_TELEMETRY_RETENTION_DAYS: u64 = 30;
pub const DEFAULT_TELEMETRY_KEEP_RUNS: usize = 20;
pub const DEFAULT_LOG_RETENTION_DAYS: u64 = 30;
pub const DEFAULT_LOG_KEEP_FILES: usize = 100;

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
    mem_avail_at_start, host_mem_total_bytes, host_threads, finished_at, \
    started_ms, finished_ms, phase_timeline_json, log_path, peak_active_cores";

const RUN_TELEMETRY_COLS: &str = "\
    run_id, t_ms, pressure_band, active_jobs, cores_used, core_budget, \
    mem_avail_bytes, effective_ram_bytes, admit_budget_bytes, \
    arc_size_bytes, arc_reclaim_bytes, disk_swap_used, zram_used, \
    psi_mem_some10, psi_mem_full10, psi_io_full10, cpu_busy_ratio, \
    psi_cpu_some10, user_psi_cpu_some10, system_psi_cpu_some10, non_build_busy_cores";

const PKG_PROFILE_COLS: &str = "\
    pkg_key, sample_count, serial_sec, parallel_work_sec, \
    peak_active_cores, max_useful_cores, \
    peak_commit_bytes, p95_peak_swap_bytes, \
    base_mem_bytes, mem_per_core_bytes, single_point_ref_cores, is_calibrated, \
    max_tested_cores, oversubscription_max, is_oversubscriber, \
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
    #[error("database schema version {found} requires upgrade to version {required}")]
    SchemaUpgradeRequired { found: u32, required: u32 },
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
    pub pruned_telemetry_rows: usize,
    pub pruned_log_files: usize,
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
    logs_dir: Option<PathBuf>,
}

/// Active SQLite write transaction for atomic multi-step store mutations (such as profile imports).
pub struct StoreTx<'conn> {
    tx: Transaction<'conn>,
}

impl StoreTx<'_> {
    pub fn get_pkg_profile(&self, pkg_key: &PkgKey) -> Result<Option<PkgProfile>, StoreError> {
        get_pkg_profile_on(&self.tx, pkg_key)
    }

    pub fn list_all_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
    ) -> Result<Vec<BuildSample>, StoreError> {
        list_all_samples_for_pkg_on(&self.tx, pkg_key)
    }

    pub fn list_non_preempted_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
        limit: usize,
    ) -> Result<Vec<BuildSample>, StoreError> {
        list_non_preempted_samples_for_pkg_on(&self.tx, pkg_key, limit)
    }

    pub fn insert_build_sample(&self, sample: &BuildSample) -> Result<i64, StoreError> {
        insert_build_sample_on(&self.tx, sample)
    }

    pub fn delete_samples_for_pkg(&self, pkg_key: &PkgKey) -> Result<usize, StoreError> {
        delete_samples_for_pkg_on(&self.tx, pkg_key)
    }

    pub fn delete_pkg_profile(&self, pkg_key: &PkgKey) -> Result<bool, StoreError> {
        delete_pkg_profile_on(&self.tx, pkg_key)
    }

    pub fn upsert_pkg_profile(&self, profile: &PkgProfile) -> Result<(), StoreError> {
        upsert_pkg_profile_on(&self.tx, profile)
    }

    pub fn commit(self) -> Result<(), StoreError> {
        self.tx.commit()?;
        Ok(())
    }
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
        let logs_dir = Some(sibling_logs_dir(path));
        let conn = Connection::open(path)?;
        Self::init(conn, true, logs_dir)
    }

    /// Opens an existing SQLite store read-only without creating missing directories, DB files,
    /// or mutating schema versions. Returns `Err(StoreError::SchemaUpgradeRequired)` when the
    /// database is on an older schema version so callers can run an explicit in-place upgrade via
    /// `Store::open`.
    ///
    /// Note: SQLite may create a `-shm` index file when opening a WAL-mode DB in a writable
    /// directory. If the directory is read-only and no active `-wal` file is present, this falls
    /// back to `immutable=1` URI mode so read-only inspection still succeeds.
    /// Returns `Ok(None)` when `path` does not exist yet.
    pub fn open_read_only(path: &Path) -> Result<Option<Self>, StoreError> {
        if !path.exists() {
            return Ok(None);
        }
        let (conn, ver) = open_read_only_connection(path)?;
        if ver > CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: ver,
                max_supported: CURRENT_SCHEMA_VERSION,
            });
        }
        if ver == 0 {
            return Err(StoreError::UninitializedSchema);
        }
        if ver < CURRENT_SCHEMA_VERSION {
            return Err(StoreError::SchemaUpgradeRequired {
                found: ver,
                required: CURRENT_SCHEMA_VERSION,
            });
        }
        Ok(Some(Self {
            conn,
            logs_dir: None,
        }))
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn, false, None)
    }

    fn init(
        mut conn: Connection,
        enable_wal: bool,
        logs_dir: Option<PathBuf>,
    ) -> Result<Self, StoreError> {
        if enable_wal {
            conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
                row.get::<_, String>(0)
            })?;
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000i64)?;
        run_migrations(&mut conn)?;
        Ok(Self { conn, logs_dir })
    }

    pub fn begin_tx(&mut self) -> Result<StoreTx<'_>, StoreError> {
        let tx = self.conn.transaction()?;
        Ok(StoreTx { tx })
    }

    pub fn schema_version(&self) -> Result<u32, StoreError> {
        current_user_version(&self.conn)
    }

    /// Marks stale in-progress runs from prior crashes, prunes old build samples (>180 days while
    /// keeping >=24 per `pkg_key`), prunes old `run_telemetry` (>30 days or beyond newest 20 runs),
    /// and prunes saved failure logs in `<state_dir>/logs/` (>30 days or beyond newest 100 files).
    pub fn run_startup_maintenance(
        &mut self,
        now_unix: i64,
    ) -> Result<MaintenanceReport, StoreError> {
        let default_logs = self.logs_dir.clone();
        self.run_startup_maintenance_with_logs(now_unix, default_logs.as_deref())
    }

    pub fn run_startup_maintenance_with_logs(
        &mut self,
        now_unix: i64,
        logs_dir: Option<&Path>,
    ) -> Result<MaintenanceReport, StoreError> {
        let tx = self.conn.transaction()?;
        let crashed_runs = mark_stale_runs_crashed_on(&tx, now_unix)?;
        let pruned_samples = prune_old_samples_on(
            &tx,
            now_unix,
            DEFAULT_RETENTION_DAYS,
            DEFAULT_MIN_SAMPLES_PER_PKG,
        )?;
        let pruned_telemetry_rows = prune_run_telemetry_on(
            &tx,
            now_unix,
            DEFAULT_TELEMETRY_RETENTION_DAYS,
            DEFAULT_TELEMETRY_KEEP_RUNS,
        )?;
        tx.commit()?;

        let pruned_log_files = match logs_dir {
            Some(dir) => prune_failure_logs(
                dir,
                now_unix,
                DEFAULT_LOG_RETENTION_DAYS,
                DEFAULT_LOG_KEEP_FILES,
            )
            .map_err(|source| StoreError::Io {
                path: dir.to_path_buf(),
                source,
            })?,
            None => 0,
        };

        Ok(MaintenanceReport {
            crashed_runs,
            pruned_samples,
            pruned_telemetry_rows,
            pruned_log_files,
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

    pub fn get_latest_run(&self) -> Result<Option<RunRecord>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT run_id, flake_ref, target_host, action, top_drv, started_at, finished_at, outcome
                 FROM runs
                 ORDER BY started_at DESC, run_id DESC
                 LIMIT 1",
                [],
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
        upsert_drv_state_on(&self.conn, record)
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
        insert_build_sample_on(&self.conn, sample)
    }

    /// Atomically persists a completed build's `drv_state` (optional), `build_samples` row,
    /// and recomputed `pkg_profiles` row in a single SQLite transaction.
    pub fn commit_build_completion<F>(
        &mut self,
        drv_state: Option<&DrvStateRecord>,
        sample: &BuildSample,
        rolling_window: usize,
        compute_profile: Option<F>,
    ) -> Result<Option<PkgProfile>, StoreError>
    where
        F: FnOnce(&[BuildSample]) -> PkgProfile,
    {
        let tx = self.conn.transaction()?;
        if let Some(state) = drv_state {
            upsert_drv_state_on(&tx, state)?;
        }
        insert_build_sample_on(&tx, sample)?;
        let updated_profile = if let Some(compute) = compute_profile {
            let window =
                list_non_preempted_samples_for_pkg_on(&tx, &sample.pkg_key, rolling_window)?;
            if window.is_empty() {
                None
            } else {
                let profile = compute(&window);
                upsert_pkg_profile_on(&tx, &profile)?;
                Some(profile)
            }
        } else {
            None
        };
        tx.commit()?;
        Ok(updated_profile)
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

    pub fn list_all_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
    ) -> Result<Vec<BuildSample>, StoreError> {
        list_all_samples_for_pkg_on(&self.conn, pkg_key)
    }

    /// Queries only non-preempted samples so a burst of `CRITICAL` preemptions cannot starve
    /// the profiler's rolling window.
    pub fn list_non_preempted_samples_for_pkg(
        &self,
        pkg_key: &PkgKey,
        limit: usize,
    ) -> Result<Vec<BuildSample>, StoreError> {
        list_non_preempted_samples_for_pkg_on(&self.conn, pkg_key, limit)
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

    pub fn insert_run_telemetry(&self, sample: &RunTelemetrySample) -> Result<(), StoreError> {
        insert_run_telemetry_on(&self.conn, sample)
    }

    pub fn insert_run_telemetry_batch(
        &mut self,
        samples: &[RunTelemetrySample],
    ) -> Result<usize, StoreError> {
        if samples.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO run_telemetry (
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
                 )",
            )?;
            for sample in samples {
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
            }
        }
        tx.commit()?;
        Ok(samples.len())
    }

    pub fn list_telemetry_for_run(
        &self,
        run_id: i64,
    ) -> Result<Vec<RunTelemetrySample>, StoreError> {
        let sql = format!(
            "SELECT {RUN_TELEMETRY_COLS}
             FROM run_telemetry
             WHERE run_id = ?1
             ORDER BY t_ms ASC, rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![run_id], RawRunTelemetryRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawRunTelemetryRow::into_sample)
            .collect()
    }

    pub fn prune_run_telemetry(
        &self,
        now_unix: i64,
        retention_days: u64,
        keep_newest_runs: usize,
    ) -> Result<usize, StoreError> {
        prune_run_telemetry_on(&self.conn, now_unix, retention_days, keep_newest_runs)
    }

    pub fn delete_samples_for_pkg(&self, pkg_key: &PkgKey) -> Result<usize, StoreError> {
        delete_samples_for_pkg_on(&self.conn, pkg_key)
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
        upsert_pkg_profile_on(&self.conn, profile)
    }

    pub fn get_pkg_profile(&self, pkg_key: &PkgKey) -> Result<Option<PkgProfile>, StoreError> {
        get_pkg_profile_on(&self.conn, pkg_key)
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
        delete_pkg_profile_on(&self.conn, pkg_key)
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

fn sibling_logs_dir(db_path: &Path) -> PathBuf {
    db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.join("logs"))
        .unwrap_or_else(|| PathBuf::from("logs"))
}

fn open_read_only_connection(path: &Path) -> Result<(Connection, u32), StoreError> {
    let try_standard = || -> Result<(Connection, u32), rusqlite::Error> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.pragma_update(None, "busy_timeout", 5000i64)?;
        let ver: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        Ok((conn, ver))
    };

    match try_standard() {
        Ok(res) => Ok(res),
        Err(err) if is_readonly_shm_open_error(&err) && !has_nonempty_wal_file(path) => {
            let uri = sqlite_immutable_ro_uri(path);
            let conn = Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            let ver = current_user_version(&conn)?;
            Ok((conn, ver))
        }
        Err(err) => Err(StoreError::Sqlite(err)),
    }
}

fn is_readonly_shm_open_error(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(code, _)
            if matches!(code.code, ErrorCode::ReadOnly | ErrorCode::CannotOpen)
    )
}

fn has_nonempty_wal_file(db_path: &Path) -> bool {
    let mut wal_os = db_path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal_path = PathBuf::from(wal_os);
    std::fs::metadata(wal_path)
        .map(|meta| meta.len() > 0)
        .unwrap_or(false)
}

fn sqlite_immutable_ro_uri(path: &Path) -> String {
    let raw = path.to_string_lossy();
    let mut encoded = String::with_capacity(raw.len() + 32);
    encoded.push_str("file:");
    for ch in raw.chars() {
        match ch {
            '%' => encoded.push_str("%25"),
            '?' => encoded.push_str("%3F"),
            '#' => encoded.push_str("%23"),
            other => encoded.push(other),
        }
    }
    encoded.push_str("?mode=ro&immutable=1");
    encoded
}

fn upsert_drv_state_on(conn: &Connection, record: &DrvStateRecord) -> Result<(), StoreError> {
    conn.execute(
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

fn insert_build_sample_on(conn: &Connection, sample: &BuildSample) -> Result<i64, StoreError> {
    conn.execute(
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
             mem_avail_at_start, host_mem_total_bytes, host_threads, finished_at,
             started_ms, finished_ms, phase_timeline_json, log_path, peak_active_cores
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
             ?36, ?37, ?38, ?39,
             ?40, ?41, ?42, ?43, ?44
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
            sample.started_ms,
            sample.finished_ms,
            sample.phase_timeline_json.as_deref(),
            sample.log_path.as_deref(),
            sanitize_opt_f64(sample.peak_active_cores),
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

fn list_all_samples_for_pkg_on(
    conn: &Connection,
    pkg_key: &PkgKey,
) -> Result<Vec<BuildSample>, StoreError> {
    let sql = format!(
        "SELECT {BUILD_SAMPLE_COLS}
         FROM build_samples
         WHERE pkg_key = ?1
         ORDER BY finished_at DESC, sample_id DESC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![pkg_key.as_str()], RawBuildSampleRow::from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(RawBuildSampleRow::into_sample)
        .collect()
}

pub(crate) fn list_non_preempted_samples_for_pkg_on(
    conn: &Connection,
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
    let mut stmt = conn.prepare(&sql)?;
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

fn delete_samples_for_pkg_on(conn: &Connection, pkg_key: &PkgKey) -> Result<usize, StoreError> {
    let count = conn.execute(
        "DELETE FROM build_samples WHERE pkg_key = ?1",
        params![pkg_key.as_str()],
    )?;
    Ok(count)
}

pub(crate) fn upsert_pkg_profile_on(
    conn: &Connection,
    profile: &PkgProfile,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO pkg_profiles (
             pkg_key, sample_count, serial_sec, parallel_work_sec,
             peak_active_cores, max_useful_cores,
             peak_commit_bytes, p95_peak_swap_bytes,
             base_mem_bytes, mem_per_core_bytes, single_point_ref_cores, is_calibrated,
             max_tested_cores, oversubscription_max, is_oversubscriber,
             observed_mode, observed_pgo, accelerator,
             flaky_rate, consecutive_clean_passes,
             oom_rate, last_oom_cores, last_oom_host_mem_bytes,
             confidence, builds_since_mode_change, last_mode_change_at, updated_at
         ) VALUES (
             ?1, ?2, ?3, ?4,
             ?5, ?6,
             ?7, ?8,
             ?9, ?10, ?11, ?12,
             ?13, ?14, ?15,
             ?16, ?17, ?18,
             ?19, ?20,
             ?21, ?22, ?23,
             ?24, ?25, ?26, ?27
         )
         ON CONFLICT(pkg_key) DO UPDATE SET
             sample_count = excluded.sample_count,
             serial_sec = excluded.serial_sec,
             parallel_work_sec = excluded.parallel_work_sec,
             peak_active_cores = excluded.peak_active_cores,
             max_useful_cores = excluded.max_useful_cores,
             peak_commit_bytes = excluded.peak_commit_bytes,
             p95_peak_swap_bytes = excluded.p95_peak_swap_bytes,
             base_mem_bytes = excluded.base_mem_bytes,
             mem_per_core_bytes = excluded.mem_per_core_bytes,
             single_point_ref_cores = excluded.single_point_ref_cores,
             is_calibrated = excluded.is_calibrated,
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
            sanitize_f64(profile.serial_sec),
            sanitize_f64(profile.parallel_work_sec),
            sanitize_opt_f64(profile.peak_active_cores),
            profile.max_useful_cores.map(i64::from),
            opt_u64_to_i64("peak_commit_bytes", profile.peak_commit_bytes)?,
            opt_u64_to_i64("p95_peak_swap_bytes", profile.p95_peak_swap_bytes)?,
            opt_u64_to_i64("base_mem_bytes", profile.base_mem_bytes)?,
            opt_u64_to_i64("mem_per_core_bytes", profile.mem_per_core_bytes)?,
            profile.single_point_ref_cores.map(i64::from),
            bool_to_int(profile.is_calibrated),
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

fn get_pkg_profile_on(
    conn: &Connection,
    pkg_key: &PkgKey,
) -> Result<Option<PkgProfile>, StoreError> {
    let sql = format!("SELECT {PKG_PROFILE_COLS} FROM pkg_profiles WHERE pkg_key = ?1");
    let row = conn
        .query_row(&sql, params![pkg_key.as_str()], RawPkgProfileRow::from_row)
        .optional()?;
    row.map(RawPkgProfileRow::into_profile).transpose()
}

fn delete_pkg_profile_on(conn: &Connection, pkg_key: &PkgKey) -> Result<bool, StoreError> {
    let affected = conn.execute(
        "DELETE FROM pkg_profiles WHERE pkg_key = ?1",
        params![pkg_key.as_str()],
    )?;
    Ok(affected > 0)
}

fn insert_run_telemetry_on(
    conn: &Connection,
    sample: &RunTelemetrySample,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO run_telemetry (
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
         )",
        params![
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
        ],
    )?;
    Ok(())
}

/// Prunes whole runs from `run_telemetry` whose newest sample is older than `retention_days`
/// or that fall outside the newest `keep_newest_runs` runs.
fn prune_run_telemetry_on(
    conn: &Connection,
    now_unix: i64,
    retention_days: u64,
    keep_newest_runs: usize,
) -> Result<usize, StoreError> {
    let cutoff_ms = cutoff_unix_days_ago(now_unix, retention_days).saturating_mul(1000);
    let keep_runs = usize_to_i64("keep_newest_runs", keep_newest_runs)?;
    let count = conn.execute(
        "DELETE FROM run_telemetry
         WHERE run_id NOT IN (
             SELECT run_id
             FROM run_telemetry
             GROUP BY run_id
             HAVING MAX(t_ms) >= ?1
             ORDER BY MAX(t_ms) DESC, run_id DESC
             LIMIT ?2
         )",
        params![cutoff_ms, keep_runs],
    )?;
    Ok(count)
}

/// Prunes regular `.log` files in `logs_dir` older than `retention_days` or exceeding
/// `max_files` newest files. Symlinks, subdirectories, and non-`.log` files are ignored.
pub fn prune_failure_logs(
    logs_dir: &Path,
    now_unix: i64,
    retention_days: u64,
    max_files: usize,
) -> std::io::Result<usize> {
    if !logs_dir.is_dir() {
        return Ok(0);
    }

    let cutoff_unix = cutoff_unix_days_ago(now_unix, retention_days);
    let mut entries: Vec<(i64, String, PathBuf)> = Vec::new();

    for entry in std::fs::read_dir(logs_dir)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if !file_type.is_file() {
            continue;
        }
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("log") {
            continue;
        }
        let mtime_unix = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let name = entry.file_name().to_string_lossy().into_owned();
        entries.push((mtime_unix, name, path));
    }

    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));

    let mut removed = 0usize;
    for (idx, (mtime_unix, _, path)) in entries.into_iter().enumerate() {
        if mtime_unix < cutoff_unix || idx >= max_files {
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
    }

    Ok(removed)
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

fn u64_to_i64(column: &'static str, v: u64) -> Result<i64, StoreError> {
    i64::try_from(v).map_err(|_| StoreError::IntegerRange {
        column,
        value: v.to_string(),
    })
}

fn opt_u64_to_i64(column: &'static str, v: Option<u64>) -> Result<Option<i64>, StoreError> {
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
    started_ms: Option<i64>,
    finished_ms: Option<i64>,
    phase_timeline_json: Option<String>,
    log_path: Option<String>,
    peak_active_cores: Option<f64>,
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
            started_ms: row.get(40)?,
            finished_ms: row.get(41)?,
            phase_timeline_json: row.get(42)?,
            log_path: row.get(43)?,
            peak_active_cores: row.get(44)?,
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
            started_ms: self.started_ms,
            finished_ms: self.finished_ms,
            phase_timeline_json: self.phase_timeline_json,
            log_path: self.log_path,
            peak_active_cores: self.peak_active_cores,
        })
    }
}

struct RawRunTelemetryRow {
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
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

    fn into_sample(self) -> Result<RunTelemetrySample, StoreError> {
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

struct RawPkgProfileRow {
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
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

    fn into_profile(self) -> Result<PkgProfile, StoreError> {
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
            started_ms: Some((finished_at - 342) * 1000),
            finished_ms: Some(finished_at * 1000),
            phase_timeline_json: Some(
                r#"[{"phase":"unpackPhase","start_ms":1000,"dur_ms":2100}]"#.into(),
            ),
            log_path: None,
            peak_active_cores: Some(14.5),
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
                found,
                max_supported,
            } if found == CURRENT_SCHEMA_VERSION + 1 && max_supported == CURRENT_SCHEMA_VERSION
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
        assert_eq!(by_pkg[0].peak_active_cores, Some(14.5));

        let by_run = store.list_samples_for_run(run_id).unwrap();
        assert_eq!(by_run.len(), 1);

        let profile = PkgProfile {
            pkg_key: PkgKey::from("chromium"),
            sample_count: 4,
            serial_sec: 120.0,
            parallel_work_sec: 17_280.0,
            peak_active_cores: Some(14.5),
            max_useful_cores: None,
            peak_commit_bytes: Some(26 * GIB),
            p95_peak_swap_bytes: Some(2 * GIB),
            base_mem_bytes: Some(4 * GIB),
            mem_per_core_bytes: Some(2 * GIB),
            single_point_ref_cores: Some(16),
            is_calibrated: true,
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

    fn telemetry_fixture(run_id: i64, timestamp_ms: i64, band: PressureBand) -> RunTelemetrySample {
        RunTelemetrySample {
            run_id,
            timestamp_ms,
            pressure_band: band,
            active_jobs: 2,
            cores_used: 16,
            core_budget: 28,
            mem_avail_bytes: 64 * GIB,
            effective_ram_bytes: 80 * GIB,
            admit_budget_bytes: 50 * GIB,
            arc_size_bytes: Some(32 * GIB),
            arc_reclaim_bytes: Some(24 * GIB),
            disk_swap_used_bytes: 2 * GIB,
            zram_used_bytes: 0,
            psi_mem_some10: 1.25,
            psi_mem_full10: 0.1,
            psi_io_full10: 2.5,
            cpu_busy_ratio: Some(0.62),
            psi_cpu_some10: Some(3.1),
            user_psi_cpu_some10: Some(0.45),
            system_psi_cpu_some10: Some(0.2),
            non_build_busy_cores: Some(1.8),
        }
    }

    #[test]
    fn migrates_v2_database_in_place_rebuilds_pkg_profiles_and_flags_ro_upgrade() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy_v2.db");

        // Build an authentic schema v2 database from 0001_init.sql + 0002_trace_and_logs.sql.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(include_str!("../../migrations/0001_init.sql"))
                .unwrap();
            conn.execute_batch(include_str!("../../migrations/0002_trace_and_logs.sql"))
                .unwrap();
            conn.pragma_update(None, "user_version", 2u32).unwrap();
            conn.execute(
                "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
                 VALUES ('.#workstation', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 1000, 1100, 'succeeded')",
                [],
            )
            .unwrap();
            // Insert a multi-core full sample (c=16, wall=100s, cpu=1100s -> serial ~ 33.3s, par ~ 1066.7s),
            // a non-saturated low-scaling sample (c=10, wall=50s, cpu=52s), a log_only sample,
            // a preempted sample, and a FOD sample (which must NOT appear in pkg_profiles).
            conn.execute(
                "INSERT INTO build_samples (
                     run_id, drv_path, pkg_key, pname, version,
                     assigned_mode, mode_source, assigned_cores,
                     concurrent_jobs_start, concurrent_jobs_max,
                     wall_sec, phase_durations_json, detected_flags_json,
                     cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                     peak_anon_commit_bytes, peak_total_mem_bytes,
                     attribution_source, telemetry_completeness,
                     oom_killed, oom_attribution_source, preempted,
                     exit_code, succeeded, retry_count, flaky_pass,
                     pressure_band_at_start, host_mem_total_bytes, host_threads, finished_at
                 ) VALUES
                 (
                     1, '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-cmake-app-1.0.drv', 'cmake-app', 'cmake-app', '1.0',
                     'parallel', 'default', 16,
                     1, 1,
                     100.0, '{\"buildPhase\":95.0}', '{}',
                     1050.0, 50.0, 1080.0,
                     4294967296, 4294967296,
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 1080
                 ),
                 (
                     1, '/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-wheel-pkg-1.0.drv', 'wheel-pkg', 'wheel-pkg', '1.0',
                     'parallel', 'default', 10,
                     1, 1,
                     50.0, '{\"buildPhase\":48.0}', '{}',
                     50.0, 2.0, 51.0,
                     536870912, 536870912,
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 1090
                 ),
                 (
                     1, '/nix/store/cccccccccccccccccccccccccccccccc-logonly-app-1.0.drv', 'logonly-app', 'logonly-app', '1.0',
                     'parallel', 'default', 8,
                     1, 1,
                     40.0, '{\"unpackPhase\":4.0,\"buildPhase\":36.0}', '{}',
                     NULL, NULL, NULL,
                     NULL, NULL,
                     'log_only', 'log_only',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 1095
                 ),
                 (
                     1, '/nix/store/dddddddddddddddddddddddddddddddd-source-1.0.drv', 'fod:source', 'source', '1.0',
                     'fetch', 'heuristic', 1,
                     1, 1,
                     12.0, '{}', '{}',
                     NULL, NULL, NULL,
                     NULL, NULL,
                     'log_only', 'wall_only',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 1096
                 )",
                [],
            )
            .unwrap();
            // Stale v2 pkg_profiles row that must be dropped and rebuilt cleanly.
            conn.execute(
                "INSERT INTO pkg_profiles (pkg_key, sample_count, ewma_wall_sec, updated_at)
                 VALUES ('zombie-stale', 1, 99.0, 900)",
                [],
            )
            .unwrap();
        }

        // Opening strictly read-only on v2 returns SchemaUpgradeRequired instead of running legacy shims.
        let ro_err = Store::open_read_only(&db_path).err().unwrap();
        assert!(matches!(
            ro_err,
            StoreError::SchemaUpgradeRequired {
                found: 2,
                required: CURRENT_SCHEMA_VERSION,
            }
        ));

        // Opening read-write migrates v2 -> v4 atomically, preserving samples and rebuilding pkg_profiles.
        let mut store = Store::open(&db_path).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);

        let all_samples = store.list_samples_for_run(1).unwrap();
        assert_eq!(all_samples.len(), 4);
        assert_eq!(all_samples[0].peak_active_cores, None);

        // Stale v2 row without samples is gone; fod:source is excluded; 3 real profiles are rebuilt.
        assert!(
            store
                .get_pkg_profile(&PkgKey::from("zombie-stale"))
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_pkg_profile(&PkgKey::from("fod:source"))
                .unwrap()
                .is_none()
        );

        let cmake = store
            .get_pkg_profile(&PkgKey::from("cmake-app"))
            .unwrap()
            .unwrap();
        assert_eq!(cmake.sample_count, 1);
        assert!((cmake.est_wall_sec_at(16) - 100.0).abs() < 1e-6);
        assert!(cmake.parallel_work_sec > 1000.0);
        // Fallback build_par = 1080/95 = 11.37 >= 0.70 * 16 (11.2) => saturated => max_useful_cores = None.
        assert_eq!(cmake.max_useful_cores, None);
        assert_eq!(cmake.peak_commit_bytes, Some(4 * GIB));
        assert_eq!(cmake.updated_at, 1080);

        // Legacy v2 samples have peak_active_cores = NULL, so max_useful_cores stays None (never
        // inferred from whole-build average parallelism), while timing still predicts accurately.
        let wheel = store
            .get_pkg_profile(&PkgKey::from("wheel-pkg"))
            .unwrap()
            .unwrap();
        assert!((wheel.serial_sec + wheel.parallel_work_sec / 10.0 - 50.0).abs() < 1e-6);
        assert_eq!(wheel.max_useful_cores, None);
        assert!((wheel.est_wall_sec_at(10) - 50.0).abs() < 1e-6);
        assert!((wheel.est_wall_sec_at(2) - 50.8889).abs() < 0.01);

        let logonly = store
            .get_pkg_profile(&PkgKey::from("logonly-app"))
            .unwrap()
            .unwrap();
        assert!((logonly.est_wall_sec_at(8) - 40.0).abs() < 1e-6);
        assert_eq!(logonly.max_useful_cores, None);

        // Read-only access now succeeds cleanly on the upgraded v3 DB.
        let ro = Store::open_read_only(&db_path).unwrap().unwrap();
        assert_eq!(ro.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
        assert_eq!(ro.list_all_pkg_profiles().unwrap().len(), 3);

        // New v3 samples with peak_active_cores and telemetry persist cleanly.
        let mut v3_sample = sample_fixture("modern", Some(1), 1200);
        v3_sample.log_path = Some("/tmp/run-1-modern.log".into());
        v3_sample.peak_active_cores = Some(15.2);
        store.insert_build_sample(&v3_sample).unwrap();
        store
            .insert_run_telemetry_batch(&[telemetry_fixture(1, 1_050_000, PressureBand::Green)])
            .unwrap();

        let modern_samples = store
            .list_samples_for_pkg(&PkgKey::from("modern"), 10)
            .unwrap();
        assert_eq!(modern_samples.len(), 1);
        assert_eq!(
            modern_samples[0].log_path.as_deref(),
            Some("/tmp/run-1-modern.log")
        );
        assert_eq!(modern_samples[0].peak_active_cores, Some(15.2));
        let tel = store.list_telemetry_for_run(1).unwrap();
        assert_eq!(tel.len(), 1);
        assert_eq!(tel[0].cores_used, 16);
    }

    #[test]
    fn migrates_v1_database_through_v3_cleanly() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy_v1.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(include_str!("../../migrations/0001_init.sql"))
                .unwrap();
            conn.pragma_update(None, "user_version", 1u32).unwrap();
            conn.execute(
                "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
                 VALUES ('.#workstation', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 1000, 1100, 'succeeded')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO build_samples (
                     run_id, drv_path, pkg_key, pname, version,
                     assigned_mode, mode_source, assigned_cores,
                     concurrent_jobs_start, concurrent_jobs_max,
                     wall_sec, phase_durations_json, detected_flags_json,
                     attribution_source, telemetry_completeness,
                     oom_killed, oom_attribution_source, preempted,
                     exit_code, succeeded, retry_count, flaky_pass,
                     pressure_band_at_start, finished_at
                 ) VALUES (
                     1, '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-legacy-1.0.drv', 'legacy', 'legacy', '1.0',
                     'parallel', 'default', 8,
                     1, 1,
                     42.5, '{\"buildPhase\":40.0}', '{}',
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 1080
                 )",
                [],
            )
            .unwrap();
        }

        let ro_err = Store::open_read_only(&db_path).err().unwrap();
        assert!(matches!(
            ro_err,
            StoreError::SchemaUpgradeRequired {
                found: 1,
                required: CURRENT_SCHEMA_VERSION,
            }
        ));

        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
        let samples = store.list_samples_for_run(1).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].wall_sec, 42.5);
        assert_eq!(samples[0].started_ms, None);
        assert_eq!(samples[0].peak_active_cores, None);
        let prof = store
            .get_pkg_profile(&PkgKey::from("legacy"))
            .unwrap()
            .unwrap();
        assert!((prof.est_wall_sec_at(8) - 42.5).abs() < 1e-6);
    }

    #[test]
    fn migrates_v3_database_to_v4_heals_legacy_max_useful_cores_and_roundtrips_cpu_telemetry() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("legacy_v3.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(include_str!("../../migrations/0001_init.sql"))
                .unwrap();
            conn.execute_batch(include_str!("../../migrations/0002_trace_and_logs.sql"))
                .unwrap();
            conn.execute_batch(include_str!(
                "../../migrations/0003_smart_core_allocation.sql"
            ))
            .unwrap();
            conn.pragma_update(None, "user_version", 3u32).unwrap();
            conn.execute(
                "INSERT INTO runs (flake_ref, target_host, action, top_drv, started_at, finished_at, outcome)
                 VALUES ('.#workstation', NULL, 'build', '/nix/store/00000000000000000000000000000000-top.drv', 2000, 3000, 'succeeded')",
                [],
            )
            .unwrap();
            // Pre-existing v3 run_telemetry row (lacking the 4 new v4 columns).
            conn.execute(
                "INSERT INTO run_telemetry (
                     run_id, t_ms, pressure_band, active_jobs, cores_used, core_budget,
                     mem_avail_bytes, effective_ram_bytes, admit_budget_bytes,
                     arc_size_bytes, arc_reclaim_bytes, disk_swap_used, zram_used,
                     psi_mem_some10, psi_mem_full10, psi_io_full10, cpu_busy_ratio
                 ) VALUES (
                     1, 2000000, 'green', 2, 16, 28,
                     68719476736, 68719476736, 53687091200,
                     NULL, NULL, 0, 0,
                     0.0, 0.0, 0.0, 0.50
                 )",
                [],
            )
            .unwrap();
            // 1) Legacy v2 bimodal sample (peak_active_cores = NULL, c=32, avg_par=11.24)
            //    paired with a falsely capped v3 pkg_profiles row (max_useful_cores = 15).
            // 2) Measured v3 sample (peak_active_cores = 4.2 at 16c) whose cap (6) MUST remain.
            conn.execute(
                "INSERT INTO build_samples (
                     run_id, drv_path, pkg_key, pname, version,
                     assigned_mode, mode_source, assigned_cores,
                     concurrent_jobs_start, concurrent_jobs_max,
                     wall_sec, phase_durations_json, detected_flags_json,
                     cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec,
                     peak_anon_commit_bytes, peak_total_mem_bytes,
                     attribution_source, telemetry_completeness,
                     oom_killed, oom_attribution_source, preempted,
                     exit_code, succeeded, retry_count, flaky_pass,
                     pressure_band_at_start, host_mem_total_bytes, host_threads, finished_at,
                     peak_active_cores
                 ) VALUES
                 (
                     1, '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bimodal-1.0.drv', 'bimodal-app', 'bimodal-app', '1.0',
                     'parallel', 'default', 32,
                     1, 1,
                     1000.0, '{\"buildPhase\":1000.0}', '{}',
                     10800.0, 440.0, 11240.0,
                     8589934592, 8589934592,
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 2900,
                     NULL
                 ),
                 (
                     1, '/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-measured-1.0.drv', 'measured-cap', 'measured-cap', '1.0',
                     'parallel', 'default', 16,
                     1, 1,
                     120.0, '{\"buildPhase\":115.0}', '{}',
                     380.0, 20.0, 400.0,
                     2147483648, 2147483648,
                     'cgroup_v2', 'full',
                     0, 'none', 0,
                     0, 1, 0, 0,
                     'green', 137438953472, 32, 2950,
                     4.2
                 )",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO pkg_profiles (
                     pkg_key, sample_count, serial_sec, parallel_work_sec,
                     peak_active_cores, max_useful_cores, updated_at
                 ) VALUES
                 ('bimodal-app', 1, 669.0, 10590.0, 11.24, 15, 2900),
                 ('measured-cap', 1, 100.0, 320.0, 4.2, 6, 2950)",
                [],
            )
            .unwrap();
        }

        let ro_err = Store::open_read_only(&db_path).err().unwrap();
        assert!(matches!(
            ro_err,
            StoreError::SchemaUpgradeRequired {
                found: 3,
                required: CURRENT_SCHEMA_VERSION,
            }
        ));

        let mut store = Store::open(&db_path).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);

        // Legacy unmeasured cap self-heals to None while measured v3 cap stays Some(6).
        let bimodal = store
            .get_pkg_profile(&PkgKey::from("bimodal-app"))
            .unwrap()
            .unwrap();
        assert_eq!(bimodal.max_useful_cores, None);
        assert!((bimodal.peak_active_cores.unwrap() - 11.24).abs() < 1e-6);

        let measured = store
            .get_pkg_profile(&PkgKey::from("measured-cap"))
            .unwrap()
            .unwrap();
        assert_eq!(measured.max_useful_cores, Some(6));

        // Pre-existing v3 telemetry row reads back with NULL -> None for all 4 v4 columns.
        let initial_tel = store.list_telemetry_for_run(1).unwrap();
        assert_eq!(initial_tel.len(), 1);
        assert_eq!(initial_tel[0].psi_cpu_some10, None);
        assert_eq!(initial_tel[0].user_psi_cpu_some10, None);
        assert_eq!(initial_tel[0].system_psi_cpu_some10, None);
        assert_eq!(initial_tel[0].non_build_busy_cores, None);

        // Roundtrip populated v4 CPU telemetry rows via both single and batch insert (with NaN sanitization).
        let row_single = telemetry_fixture(1, 2_005_000, PressureBand::Green);
        store.insert_run_telemetry(&row_single).unwrap();

        let mut row_batch = telemetry_fixture(1, 2_010_000, PressureBand::Yellow);
        row_batch.psi_cpu_some10 = Some(8.75);
        row_batch.user_psi_cpu_some10 = Some(1.25);
        row_batch.system_psi_cpu_some10 = Some(f64::NAN);
        row_batch.non_build_busy_cores = Some(3.4);
        store.insert_run_telemetry_batch(&[row_batch]).unwrap();

        let tel = store.list_telemetry_for_run(1).unwrap();
        assert_eq!(tel.len(), 3);
        assert_eq!(tel[1].psi_cpu_some10, Some(3.1));
        assert_eq!(tel[1].user_psi_cpu_some10, Some(0.45));
        assert_eq!(tel[1].system_psi_cpu_some10, Some(0.2));
        assert_eq!(tel[1].non_build_busy_cores, Some(1.8));
        assert_eq!(tel[2].psi_cpu_some10, Some(8.75));
        assert_eq!(tel[2].user_psi_cpu_some10, Some(1.25));
        assert_eq!(tel[2].system_psi_cpu_some10, None);
        assert_eq!(tel[2].non_build_busy_cores, Some(3.4));
    }

    #[test]
    fn telemetry_batch_and_retention_prunes_by_age_and_run_cap() {
        let dir = TempDir::new().unwrap();
        let mut store = Store::open(&dir.path().join("state.db")).unwrap();
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");

        let day = 86_400_i64;
        let now = 100 * day;

        // 1 old run (> 30 days ago) with 2 telemetry points.
        let old_run = store
            .create_run(".#host", None, ActivateAction::Build, &top, 10 * day)
            .unwrap();
        store
            .insert_run_telemetry_batch(&[
                telemetry_fixture(old_run, 10 * day * 1000, PressureBand::Green),
                telemetry_fixture(old_run, (10 * day + 5) * 1000, PressureBand::Yellow),
            ])
            .unwrap();

        // 25 recent runs (within last 25 days), each with 2 points.
        let mut recent_runs = Vec::new();
        for idx in 0..25_i64 {
            let started = (75 + idx) * day;
            let rid = store
                .create_run(".#host", None, ActivateAction::Build, &top, started)
                .unwrap();
            store
                .insert_run_telemetry_batch(&[
                    telemetry_fixture(rid, started * 1000, PressureBand::Green),
                    telemetry_fixture(rid, (started + 2) * 1000, PressureBand::Green),
                ])
                .unwrap();
            recent_runs.push(rid);
        }

        // Maintenance should drop the 1 old run (2 rows) + oldest 5 recent runs (10 rows) = 12 rows.
        let report = store.run_startup_maintenance(now).unwrap();
        assert_eq!(report.pruned_telemetry_rows, 12);
        assert!(store.list_telemetry_for_run(old_run).unwrap().is_empty());
        for &dropped in &recent_runs[..5] {
            assert!(store.list_telemetry_for_run(dropped).unwrap().is_empty());
        }
        for &kept in &recent_runs[5..] {
            assert_eq!(store.list_telemetry_for_run(kept).unwrap().len(), 2);
        }
    }

    #[test]
    fn prune_failure_logs_enforces_age_and_count_caps_and_skips_non_logs() {
        let dir = TempDir::new().unwrap();
        let logs_dir = dir.path().join("logs");
        std::fs::create_dir_all(&logs_dir).unwrap();

        // Non-.log file and subdirectory must never be deleted.
        let keep_txt = logs_dir.join("notes.txt");
        std::fs::write(&keep_txt, "keep me").unwrap();
        let sub_dir = logs_dir.join("nested.log");
        std::fs::create_dir_all(&sub_dir).unwrap();

        // Create 5 `.log` files with current mtime and cap at 3.
        for i in 0..5 {
            std::fs::write(logs_dir.join(format!("run-1-pkg-{i:02}.log")), "err").unwrap();
        }
        let now_unix = std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let pruned = prune_failure_logs(&logs_dir, now_unix, 30, 3).unwrap();
        assert_eq!(pruned, 2);
        assert!(keep_txt.exists());
        assert!(sub_dir.is_dir());

        // Simulating a future clock >30 days ahead removes the remaining 3 `.log` files.
        let pruned_old = prune_failure_logs(&logs_dir, now_unix + 31 * 86_400, 30, 100).unwrap();
        assert_eq!(pruned_old, 3);
        assert!(keep_txt.exists());
        assert!(sub_dir.is_dir());
    }

    #[test]
    fn open_read_only_falls_back_cleanly_in_readonly_directory() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let ro_dir = dir.path().join("readonly");
        std::fs::create_dir_all(&ro_dir).unwrap();
        let db_path = ro_dir.join("state.db");

        {
            let store = Store::open(&db_path).unwrap();
            store
                .insert_build_sample(&sample_fixture("ro-dir-pkg", None, 1000))
                .unwrap();
            // Switch to DELETE journal mode / checkpoint so no active -wal remains on close.
            store
                .conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
        }
        let _ = std::fs::remove_file(ro_dir.join("state.db-wal"));
        let _ = std::fs::remove_file(ro_dir.join("state.db-shm"));

        // Make directory read-only so SQLite cannot create `-shm`.
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let ro_result = Store::open_read_only(&db_path);
        let sample_count = ro_result
            .as_ref()
            .ok()
            .and_then(|opt| opt.as_ref())
            .map(|s| {
                s.list_samples_for_pkg(&PkgKey::from("ro-dir-pkg"), 10)
                    .unwrap()
                    .len()
            });
        // Restore permissions before asserting so TempDir cleanup always succeeds.
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(
            ro_result.is_ok(),
            "open_read_only failed: {:?}",
            ro_result.err()
        );
        assert_eq!(sample_count, Some(1));
    }

    #[test]
    fn commit_build_completion_updates_state_sample_and_profile_atomically() {
        let mut store = Store::open_in_memory().unwrap();
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-atomic-1.0.drv");
        let state = DrvStateRecord {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("atomic"),
            status: DrvStateStatus::Realized,
            attempts: 1,
            last_failure_class: None,
            last_tail_hash: None,
            last_error_excerpt: None,
            updated_at: 1200,
        };
        let mut sample = sample_fixture("atomic", None, 1200);
        sample.drv_path = drv.clone();

        let updated = store
            .commit_build_completion(
                Some(&state),
                &sample,
                12,
                Some(|window: &[BuildSample]| PkgProfile {
                    pkg_key: PkgKey::from("atomic"),
                    sample_count: window.len() as u32,
                    serial_sec: 42.5,
                    parallel_work_sec: 4800.0,
                    peak_active_cores: window[0].peak_active_cores,
                    max_useful_cores: None,
                    peak_commit_bytes: window[0].peak_total_mem_bytes,
                    p95_peak_swap_bytes: window[0].peak_swap_bytes,
                    base_mem_bytes: None,
                    mem_per_core_bytes: None,
                    single_point_ref_cores: Some(window[0].assigned_cores),
                    is_calibrated: false,
                    max_tested_cores: Some(window[0].assigned_cores),
                    oversubscription_max: None,
                    is_oversubscriber: false,
                    observed_mode: Some(ScheduleMode::Parallel),
                    observed_pgo: false,
                    accelerator: Accelerator::None,
                    flaky_rate: 0.0,
                    consecutive_clean_passes: 1,
                    oom_rate: 0.0,
                    last_oom_cores: None,
                    last_oom_host_mem_bytes: None,
                    confidence: 0.33,
                    builds_since_mode_change: 1,
                    last_mode_change_at: None,
                    updated_at: 1200,
                }),
            )
            .unwrap();

        assert!(updated.is_some());
        assert_eq!(store.get_drv_state(&drv).unwrap(), Some(state));
        assert_eq!(
            store
                .list_samples_for_pkg(&PkgKey::from("atomic"), 10)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .get_pkg_profile(&PkgKey::from("atomic"))
                .unwrap()
                .unwrap()
                .sample_count,
            1
        );
    }
}
