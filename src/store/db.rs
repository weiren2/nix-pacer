use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::{Deserialize, Serialize};

use crate::store::rows::{
    BUILD_SAMPLE_COLS, INSERT_RUN_TELEMETRY_SQL, PKG_PROFILE_COLS, RUN_TELEMETRY_COLS,
    RawBuildSampleRow, RawDrvStateRow, RawFailedSampleRow, RawPkgProfileRow, RawRunRow,
    RawRunTelemetryRow, bool_to_int, execute_insert_run_telemetry, sanitize_f64, sanitize_opt_f64,
    try_int, try_opt_int,
};
use crate::types::{
    ActivateAction, BuildSample, DrvPath, DrvStateRecord, DrvStateStatus, EnumParseError,
    FailureClass, OomAttributionSource, PkgKey, PkgProfile, RunOutcome, RunRecord,
    RunTelemetrySample, ScheduleMode,
};

pub const CURRENT_SCHEMA_VERSION: u32 = 1;
const SCHEMA_SQL: &str = include_str!("schema.sql");

pub const DEFAULT_RETENTION_DAYS: u64 = 180;
pub const DEFAULT_MIN_SAMPLES_PER_PKG: usize = 24;
pub const DEFAULT_TELEMETRY_RETENTION_DAYS: u64 = 30;
pub const DEFAULT_TELEMETRY_KEEP_RUNS: usize = 20;
pub const DEFAULT_LOG_RETENTION_DAYS: u64 = 30;
pub const DEFAULT_LOG_KEEP_FILES: usize = 100;
pub const DEFAULT_DAG_SIDECAR_RETENTION_DAYS: u64 = DEFAULT_TELEMETRY_RETENTION_DAYS;
pub const DEFAULT_DAG_SIDECAR_KEEP_RUNS: usize = DEFAULT_TELEMETRY_KEEP_RUNS;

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
    #[error(
        "incompatible nix-pacer database schema version {found} (expected {expected}); back up or remove the state database (e.g., mv state.db state.db.bak) so nix-pacer can initialize a fresh schema v{expected} database"
    )]
    IncompatibleSchemaVersion { found: u32, expected: u32 },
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
    pub pruned_dag_sidecars: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedSampleRecord {
    pub run_id: Option<i64>,
    pub pkg_key: PkgKey,
    pub drv_path: DrvPath,
    pub attempt: u8,
    pub assigned_cores: u16,
    pub failure_class: Option<FailureClass>,
    pub failed_phase: Option<String>,
    pub exit_code: i32,
    pub oom_source: OomAttributionSource,
    pub log_path: Option<String>,
    pub finished_at: i64,
}

pub fn cutoff_unix_days_ago(now_unix: i64, days: u64) -> i64 {
    let secs = i64::try_from(days.saturating_mul(86_400)).unwrap_or(i64::MAX);
    now_unix.saturating_sub(secs)
}

pub fn default_state_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("nix-pacer");
    }
    if let Some(home) = std::env::var_os("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("nix-pacer");
    }
    PathBuf::from(".nix-pacer-state")
}

pub fn default_db_path() -> PathBuf {
    default_state_dir().join("state.db")
}

pub fn live_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("live.json")
}

pub fn run_dag_sidecar_path(state_dir: &Path, run_id: i64) -> PathBuf {
    state_dir
        .join("runs")
        .join(format!("run-{run_id}-dag.json"))
}

pub fn seeded_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("seeded.json")
}

pub struct Store {
    conn: Connection,
    logs_dir: Option<PathBuf>,
    runs_dir: Option<PathBuf>,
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
        let logs_dir = Some(sibling_subdir(path, "logs"));
        let runs_dir = Some(sibling_subdir(path, "runs"));
        let conn = Connection::open(path)?;
        Self::init(conn, true, logs_dir, runs_dir)
    }

    /// Opens an existing SQLite store read-only without creating missing directories, DB files,
    /// or mutating schema versions. Returns `Err(StoreError::UninitializedSchema)` when the
    /// database has `user_version = 0`, and `Err(StoreError::IncompatibleSchemaVersion)` when its
    /// schema version does not match [`CURRENT_SCHEMA_VERSION`].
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
        match ver {
            CURRENT_SCHEMA_VERSION => Ok(Some(Self {
                conn,
                logs_dir: None,
                runs_dir: None,
            })),
            0 => Err(StoreError::UninitializedSchema),
            found => Err(StoreError::IncompatibleSchemaVersion {
                found,
                expected: CURRENT_SCHEMA_VERSION,
            }),
        }
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn, false, None, None)
    }

    fn init(
        mut conn: Connection,
        enable_wal: bool,
        logs_dir: Option<PathBuf>,
        runs_dir: Option<PathBuf>,
    ) -> Result<Self, StoreError> {
        conn.pragma_update(None, "busy_timeout", 5000i64)?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        init_schema(&mut conn)?;
        if enable_wal {
            conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
                row.get::<_, String>(0)
            })?;
        }
        Ok(Self {
            conn,
            logs_dir,
            runs_dir,
        })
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
    /// prunes saved failure logs in `<state_dir>/logs/` (>30 days or beyond newest 100 files), and
    /// prunes stale `run-*-dag.json` sidecars in `<state_dir>/runs/` (>30 days or beyond newest 20).
    pub fn run_startup_maintenance(
        &mut self,
        now_unix: i64,
    ) -> Result<MaintenanceReport, StoreError> {
        let default_logs = self.logs_dir.clone();
        let default_runs = self.runs_dir.clone();
        self.run_startup_maintenance_with_dirs(
            now_unix,
            default_logs.as_deref(),
            default_runs.as_deref(),
        )
    }

    pub fn run_startup_maintenance_with_logs(
        &mut self,
        now_unix: i64,
        logs_dir: Option<&Path>,
    ) -> Result<MaintenanceReport, StoreError> {
        self.run_startup_maintenance_with_dirs(now_unix, logs_dir, None)
    }

    pub fn run_startup_maintenance_with_dirs(
        &mut self,
        now_unix: i64,
        logs_dir: Option<&Path>,
        runs_dir: Option<&Path>,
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

        let pruned_dag_sidecars = match runs_dir {
            Some(dir) => prune_run_dag_sidecars(
                dir,
                now_unix,
                DEFAULT_DAG_SIDECAR_RETENTION_DAYS,
                DEFAULT_DAG_SIDECAR_KEEP_RUNS,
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
            pruned_dag_sidecars,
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
            .query_map(
                params![try_int::<_, i64>("limit", limit)?],
                RawRunRow::from_row,
            )?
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
                params![pkg_key.as_str(), try_int::<_, i64>("limit", limit)?],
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

    /// Queries only profile-eligible samples (excluding `CRITICAL` preemptions and environmental
    /// aborts `disk_full` / `store_path_missing`) so bursts of either cannot starve the profiler's
    /// rolling window.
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
             ORDER BY started_ms ASC, sample_id ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![run_id], RawBuildSampleRow::from_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawBuildSampleRow::into_sample)
            .collect()
    }

    pub fn list_failed_samples(
        &self,
        run_id: Option<i64>,
        pkg_or_drv: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FailedSampleRecord>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if matches!(pkg_or_drv, Some(s) if s.trim().is_empty()) {
            return Ok(Vec::new());
        }
        let needle = pkg_or_drv.map(str::trim);
        let mut stmt = self.conn.prepare(
            "SELECT run_id, pkg_key, drv_path, retry_count, assigned_cores,
                    failure_class, failed_phase, exit_code, oom_attribution_source,
                    log_path, finished_at
             FROM build_samples
             WHERE succeeded = 0
               AND preempted = 0
               AND (?1 IS NULL OR run_id = ?1)
               AND (
                 ?2 IS NULL
                 OR pkg_key = ?2
                 OR drv_path = ?2
                 OR instr(drv_path, ?2) > 0
                 OR instr(pkg_key, ?2) > 0
                 OR (log_path IS NOT NULL AND instr(log_path, ?2) > 0)
               )
             ORDER BY finished_at DESC, sample_id DESC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(
                params![run_id, needle, try_int::<_, i64>("limit", limit)?],
                RawFailedSampleRow::from_row,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(RawFailedSampleRow::into_record)
            .collect()
    }

    pub fn list_distinct_sample_pkg_keys(&self) -> Result<Vec<PkgKey>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT DISTINCT pkg_key FROM build_samples ORDER BY pkg_key ASC")?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows.into_iter().map(PkgKey).collect())
    }

    pub fn list_recent_phase_duration_samples(
        &self,
        per_pkg_limit: usize,
    ) -> Result<Vec<(PkgKey, String, f64, u16)>, StoreError> {
        if per_pkg_limit == 0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT pkg_key, phase_durations_json, wall_sec, assigned_cores
             FROM (
                 SELECT
                     pkg_key,
                     phase_durations_json,
                     wall_sec,
                     assigned_cores,
                     ROW_NUMBER() OVER (
                         PARTITION BY pkg_key
                         ORDER BY finished_at DESC, sample_id DESC
                     ) AS rn
                 FROM build_samples
                 WHERE succeeded = 1
                   AND preempted = 0
                   AND (failure_class IS NULL OR failure_class NOT IN ('disk_full', 'store_path_missing'))
             )
             WHERE rn <= ?1
             ORDER BY pkg_key ASC, rn ASC",
        )?;
        let rows = stmt
            .query_map(
                params![try_int::<_, i64>("per_pkg_limit", per_pkg_limit)?],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, f64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(pkg, json, wall_sec, cores)| {
                Ok((
                    PkgKey(pkg),
                    json,
                    wall_sec,
                    try_int("assigned_cores", cores)?,
                ))
            })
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
            let mut stmt = tx.prepare_cached(INSERT_RUN_TELEMETRY_SQL)?;
            for sample in samples {
                execute_insert_run_telemetry(&mut stmt, sample)?;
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
             ORDER BY timestamp_ms ASC, rowid ASC"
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
        let pruned =
            prune_run_telemetry_on(&self.conn, now_unix, retention_days, keep_newest_runs)?;
        if let Some(dir) = self.runs_dir.as_deref() {
            prune_run_dag_sidecars(dir, now_unix, retention_days, keep_newest_runs).map_err(
                |source| StoreError::Io {
                    path: dir.to_path_buf(),
                    source,
                },
            )?;
        }
        Ok(pruned)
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

fn current_user_version(conn: &Connection) -> Result<u32, StoreError> {
    let version: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version)
}

fn count_user_tables(conn: &Connection) -> Result<i64, StoreError> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |row| row.get(0),
    )?;
    Ok(count)
}

fn init_schema(conn: &mut Connection) -> Result<(), StoreError> {
    match current_user_version(conn)? {
        CURRENT_SCHEMA_VERSION => Ok(()),
        0 => {
            // Check before acquiring a write lock so foreign SQLite databases are rejected read-only.
            if count_user_tables(conn)? > 0 {
                return Err(StoreError::UninitializedSchema);
            }
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            match current_user_version(&tx)? {
                CURRENT_SCHEMA_VERSION => return Ok(()),
                0 => {}
                found => {
                    return Err(StoreError::IncompatibleSchemaVersion {
                        found,
                        expected: CURRENT_SCHEMA_VERSION,
                    });
                }
            }
            if count_user_tables(&tx)? > 0 {
                return Err(StoreError::UninitializedSchema);
            }
            tx.execute_batch(SCHEMA_SQL)?;
            tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)?;
            tx.commit()?;
            Ok(())
        }
        found => Err(StoreError::IncompatibleSchemaVersion {
            found,
            expected: CURRENT_SCHEMA_VERSION,
        }),
    }
}

fn sibling_subdir(db_path: &Path, subdir: &str) -> PathBuf {
    db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.join(subdir))
        .unwrap_or_else(|| PathBuf::from(subdir))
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
             assigned_mode, mode_source, assigned_cores, concurrent_jobs_max,
             wall_sec, phase_durations_json, phase_timeline_json, detected_flags_json,
             cpu_user_sec, cpu_sys_sec, build_phase_cpu_sec, peak_active_cores,
             peak_total_mem_bytes, cgroup_memory_peak_bytes, peak_swap_bytes, peak_pids,
             io_read_bytes, io_write_bytes,
             attribution_source, telemetry_completeness,
             oom_killed, oom_attribution_source, preempted,
             exit_code, succeeded, failure_class, failed_phase, log_path,
             retry_count, flaky_pass, pressure_band_at_start,
             host_mem_total_bytes, host_threads, started_ms, finished_ms, finished_at
         ) VALUES (
             ?1, ?2, ?3, ?4, ?5,
             ?6, ?7, ?8, ?9,
             ?10, ?11, ?12, ?13,
             ?14, ?15, ?16, ?17,
             ?18, ?19, ?20, ?21,
             ?22, ?23,
             ?24, ?25,
             ?26, ?27, ?28,
             ?29, ?30, ?31, ?32, ?33,
             ?34, ?35, ?36,
             ?37, ?38, ?39, ?40, ?41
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
            i64::from(sample.concurrent_jobs_max),
            sanitize_f64(sample.wall_sec),
            &sample.phase_durations_json,
            sample.phase_timeline_json.as_deref(),
            &sample.detected_flags_json,
            sanitize_opt_f64(sample.cpu_user_sec),
            sanitize_opt_f64(sample.cpu_sys_sec),
            sanitize_opt_f64(sample.build_phase_cpu_sec),
            sanitize_opt_f64(sample.peak_active_cores),
            try_opt_int::<_, i64>("peak_total_mem_bytes", sample.peak_total_mem_bytes)?,
            try_opt_int::<_, i64>("cgroup_memory_peak_bytes", sample.cgroup_memory_peak_bytes)?,
            try_opt_int::<_, i64>("peak_swap_bytes", sample.peak_swap_bytes)?,
            sample.peak_pids.map(i64::from),
            try_opt_int::<_, i64>("io_read_bytes", sample.io_read_bytes)?,
            try_opt_int::<_, i64>("io_write_bytes", sample.io_write_bytes)?,
            sample.attribution_source.as_str(),
            sample.telemetry_completeness.as_str(),
            bool_to_int(sample.oom_killed),
            sample.oom_attribution_source.as_str(),
            bool_to_int(sample.preempted),
            sample.exit_code,
            bool_to_int(sample.succeeded),
            sample.failure_class.map(FailureClass::as_str),
            sample.failed_phase.as_deref(),
            sample.log_path.as_deref(),
            i64::from(sample.retry_count),
            bool_to_int(sample.flaky_pass),
            sample.pressure_band_at_start.as_str(),
            try_opt_int::<_, i64>("host_mem_total_bytes", sample.host_mem_total_bytes)?,
            sample.host_threads.map(i64::from),
            sample.started_ms,
            sample.finished_ms,
            sample.finished_at,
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

fn list_non_preempted_samples_for_pkg_on(
    conn: &Connection,
    pkg_key: &PkgKey,
    limit: usize,
) -> Result<Vec<BuildSample>, StoreError> {
    let sql = format!(
        "SELECT {BUILD_SAMPLE_COLS}
         FROM build_samples
         WHERE pkg_key = ?1
           AND preempted = 0
           -- Mirrors `BuildSample::is_profile_eligible` / `FailureClass::is_environmental_abort`.
           AND (failure_class IS NULL OR failure_class NOT IN ('disk_full', 'store_path_missing'))
         ORDER BY finished_at DESC, sample_id DESC
         LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(
            params![pkg_key.as_str(), try_int::<_, i64>("limit", limit)?],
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

fn upsert_pkg_profile_on(conn: &Connection, profile: &PkgProfile) -> Result<(), StoreError> {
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
             confidence, builds_since_mode_change, updated_at
         ) VALUES (
             ?1, ?2, ?3, ?4,
             ?5, ?6,
             ?7, ?8,
             ?9, ?10, ?11, ?12,
             ?13, ?14, ?15,
             ?16, ?17, ?18,
             ?19, ?20,
             ?21, ?22, ?23,
             ?24, ?25, ?26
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
             updated_at = excluded.updated_at",
        params![
            profile.pkg_key.as_str(),
            i64::from(profile.sample_count),
            sanitize_f64(profile.serial_sec),
            sanitize_f64(profile.parallel_work_sec),
            sanitize_opt_f64(profile.peak_active_cores),
            profile.max_useful_cores.map(i64::from),
            try_opt_int::<_, i64>("peak_commit_bytes", profile.peak_commit_bytes)?,
            try_opt_int::<_, i64>("p95_peak_swap_bytes", profile.p95_peak_swap_bytes)?,
            try_opt_int::<_, i64>("base_mem_bytes", profile.base_mem_bytes)?,
            try_opt_int::<_, i64>("mem_per_core_bytes", profile.mem_per_core_bytes)?,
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
            try_opt_int::<_, i64>("last_oom_host_mem_bytes", profile.last_oom_host_mem_bytes)?,
            sanitize_f64(profile.confidence),
            i64::from(profile.builds_since_mode_change),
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
    let mut stmt = conn.prepare_cached(INSERT_RUN_TELEMETRY_SQL)?;
    execute_insert_run_telemetry(&mut stmt, sample)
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
    let keep_runs = try_int::<_, i64>("keep_newest_runs", keep_newest_runs)?;
    let count = conn.execute(
        "DELETE FROM run_telemetry
         WHERE run_id NOT IN (
             SELECT run_id
             FROM run_telemetry
             GROUP BY run_id
             HAVING MAX(timestamp_ms) >= ?1
             ORDER BY MAX(timestamp_ms) DESC, run_id DESC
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
    prune_dated_dir_entries(logs_dir, now_unix, retention_days, max_files, |name| {
        (Path::new(name).extension().and_then(|e| e.to_str()) == Some("log"))
            .then(|| name.to_owned())
    })
}

/// Prunes regular `run-<id>-dag.json` sidecar files in `runs_dir` older than `retention_days` or
/// exceeding `max_files` newest files. Symlinks, subdirectories, and unrelated files are ignored.
pub fn prune_run_dag_sidecars(
    runs_dir: &Path,
    now_unix: i64,
    retention_days: u64,
    max_files: usize,
) -> std::io::Result<usize> {
    prune_dated_dir_entries(runs_dir, now_unix, retention_days, max_files, |name| {
        parse_run_dag_sidecar_id(name).map(|id| (id, name.to_owned()))
    })
}

fn parse_run_dag_sidecar_id(name: &str) -> Option<i64> {
    let rest = name.strip_prefix("run-")?.strip_suffix("-dag.json")?;
    let id = rest.parse::<i64>().ok()?;
    (id.to_string() == rest).then_some(id)
}

fn prune_dated_dir_entries<K, F>(
    dir: &Path,
    now_unix: i64,
    retention_days: u64,
    max_files: usize,
    mut extract_key: F,
) -> std::io::Result<usize>
where
    K: Ord,
    F: FnMut(&str) -> Option<K>,
{
    if !dir.is_dir() {
        return Ok(0);
    }

    let cutoff_unix = cutoff_unix_days_ago(now_unix, retention_days);
    let mut entries: Vec<(i64, K, PathBuf)> = Vec::new();

    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if !file_type.is_file() {
            continue;
        }
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        let Some(sort_key) = extract_key(&name) else {
            continue;
        };
        let mtime_unix = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        entries.push((mtime_unix, sort_key, entry.path()));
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
    let min_keep = try_int::<_, i64>("min_keep_per_pkg", min_keep_per_pkg)?;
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

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::store::CURRENT_SCHEMA_VERSION;
    use crate::types::{
        Accelerator, AttributionSource, GIB, ModeSource, OomAttributionSource, PressureBand,
        TelemetryCompleteness,
    };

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
            concurrent_jobs_max: 2,
            wall_sec: 342.5,
            phase_durations_json: r#"{"unpackPhase":2.1,"buildPhase":330.0}"#.into(),
            detected_flags_json: r#"{"lto":true}"#.into(),
            cpu_user_sec: Some(4100.2),
            cpu_sys_sec: Some(180.5),
            build_phase_cpu_sec: Some(4050.0),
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
            host_mem_total_bytes: Some(256 * GIB),
            host_threads: Some(32),
            finished_at,
            started_ms: (finished_at - 342) * 1000,
            finished_ms: finished_at * 1000,
            phase_timeline_json: Some(
                r#"[{"phase":"unpackPhase","start_ms":1000,"dur_ms":2100}]"#.into(),
            ),
            log_path: None,
            peak_active_cores: Some(14.5),
        }
    }

    #[test]
    fn opens_with_wal_pragmas_and_idempotent_schema_init() {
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

            // Verify canonical schema tables, column counts, and indexes.
            let expected_tables = [
                ("runs", 8_i64),
                ("drv_state", 8_i64),
                ("build_samples", 42_i64),
                ("pkg_profiles", 26_i64),
                ("run_telemetry", 21_i64),
            ];
            assert_eq!(count_user_tables(&store.conn).unwrap(), 5);
            for (table, expected_cols) in expected_tables {
                let col_count: i64 = store
                    .conn
                    .query_row(
                        &format!("SELECT COUNT(*) FROM pragma_table_info('{table}')"),
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(col_count, expected_cols, "column count mismatch on {table}");
            }
            let mut idx_stmt = store
                .conn
                .prepare(
                    "SELECT name FROM sqlite_master
                     WHERE type = 'index' AND name NOT LIKE 'sqlite_%'
                     ORDER BY name ASC",
                )
                .unwrap();
            let indexes: Vec<String> = idx_stmt
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                indexes,
                vec![
                    "idx_drv_state_status",
                    "idx_run_telemetry_run_time",
                    "idx_samples_pkg_time",
                    "idx_samples_run",
                ]
            );
        }

        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    }

    #[test]
    fn schema_check_constraints_reject_out_of_domain_values() {
        let store = Store::open_in_memory().unwrap();
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");

        // `nix-pacer plan` is read-only and never records a run.
        assert!(
            store
                .conn
                .execute(
                    "INSERT INTO runs (flake_ref, action, top_drv, started_at)
                     VALUES ('.#host', 'plan', ?1, 1)",
                    params![top.as_str()],
                )
                .is_err()
        );

        let run_id = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store
            .finish_run(run_id, RunOutcome::AbortedStorePathMissing, 1100)
            .unwrap();
        assert_eq!(
            store.get_run(run_id).unwrap().unwrap().outcome,
            RunOutcome::AbortedStorePathMissing
        );

        let sample_id = store
            .insert_build_sample(&sample_fixture("checked", Some(run_id), 1100))
            .unwrap();
        for (column, value) in [
            ("failure_class", "'bogus'"),
            ("oom_killed", "2"),
            ("preempted", "-1"),
            ("succeeded", "2"),
            ("flaky_pass", "2"),
            ("assigned_cores", "0"),
            ("retry_count", "-1"),
            ("started_ms", "NULL"),
            ("finished_ms", "NULL"),
        ] {
            let sql = format!("UPDATE build_samples SET {column} = {value} WHERE sample_id = ?1");
            assert!(
                store.conn.execute(&sql, params![sample_id]).is_err(),
                "build_samples.{column} = {value} must violate a CHECK/NOT NULL constraint"
            );
        }

        let mut state = DrvStateRecord {
            drv_path: top.clone(),
            pkg_key: PkgKey::from("top"),
            status: DrvStateStatus::Interrupted,
            attempts: 1,
            last_failure_class: Some(FailureClass::StorePathMissing),
            last_tail_hash: None,
            last_error_excerpt: None,
            updated_at: 1100,
        };
        store.upsert_drv_state(&state).unwrap();
        for sql in [
            "UPDATE drv_state SET last_failure_class = 'bogus'",
            "UPDATE drv_state SET attempts = -1",
        ] {
            assert!(store.conn.execute(sql, []).is_err(), "{sql} must fail");
        }
        state.last_failure_class = None;
        store.upsert_drv_state(&state).unwrap();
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
    fn rejects_incompatible_schema_version_on_open_and_read_only() {
        let dir = TempDir::new().unwrap();
        for incompatible_ver in [CURRENT_SCHEMA_VERSION + 1, 4] {
            let db_path = dir.path().join(format!("schema_v{incompatible_ver}.db"));
            {
                let conn = Connection::open(&db_path).unwrap();
                conn.pragma_update(None, "user_version", incompatible_ver)
                    .unwrap();
            }

            let rw_err = Store::open(&db_path).err().unwrap();
            assert!(matches!(
                rw_err,
                StoreError::IncompatibleSchemaVersion { found, expected }
                    if found == incompatible_ver && expected == CURRENT_SCHEMA_VERSION
            ));
            let msg = rw_err.to_string();
            assert!(msg.contains("state.db.bak"), "unexpected error text: {msg}");
            assert!(
                !msg.contains("profile export"),
                "error must not suggest running profile export on a rejected DB: {msg}"
            );

            let ro_err = Store::open_read_only(&db_path).err().unwrap();
            assert!(matches!(
                ro_err,
                StoreError::IncompatibleSchemaVersion { found, expected }
                    if found == incompatible_ver && expected == CURRENT_SCHEMA_VERSION
            ));
        }
    }

    #[test]
    fn rejects_uninitialized_foreign_database_without_clobbering() {
        let dir = TempDir::new().unwrap();
        let foreign_path = dir.path().join("foreign.db");
        {
            let conn = Connection::open(&foreign_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE foreign_data (id INTEGER PRIMARY KEY, note TEXT NOT NULL);
                 INSERT INTO foreign_data (id, note) VALUES (1, 'preserve-me');",
            )
            .unwrap();
        }

        assert!(matches!(
            Store::open(&foreign_path).err().unwrap(),
            StoreError::UninitializedSchema
        ));
        assert!(matches!(
            Store::open_read_only(&foreign_path).err().unwrap(),
            StoreError::UninitializedSchema
        ));

        // Verify the foreign database was left completely untouched.
        let conn = Connection::open(&foreign_path).unwrap();
        assert_eq!(current_user_version(&conn).unwrap(), 0);
        assert_eq!(count_user_tables(&conn).unwrap(), 1);
        let note: String = conn
            .query_row("SELECT note FROM foreign_data WHERE id = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(note, "preserve-me");

        // An empty user_version = 0 file is rejected read-only, but initializes cleanly on open.
        let empty_path = dir.path().join("empty.db");
        drop(Connection::open(&empty_path).unwrap());
        assert!(matches!(
            Store::open_read_only(&empty_path).err().unwrap(),
            StoreError::UninitializedSchema
        ));
        let initialized = Store::open(&empty_path).unwrap();
        assert_eq!(
            initialized.schema_version().unwrap(),
            CURRENT_SCHEMA_VERSION
        );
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
    fn fresh_db_roundtrips_cpu_contention_telemetry_and_build_sample_metadata() {
        let dir = TempDir::new().unwrap();
        let mut store = Store::open(&dir.path().join("state.db")).unwrap();
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");
        let run_id = store
            .create_run(".#workstation", None, ActivateAction::Build, &top, 2000)
            .unwrap();

        let mut with_meta = sample_fixture("modern", Some(run_id), 2100);
        with_meta.log_path = Some("/tmp/run-1-modern.log".into());
        with_meta.peak_active_cores = Some(15.2);
        store.insert_build_sample(&with_meta).unwrap();

        let mut without_meta = sample_fixture("minimal", Some(run_id), 2110);
        without_meta.log_path = None;
        without_meta.peak_active_cores = None;
        store.insert_build_sample(&without_meta).unwrap();

        let samples = store.list_samples_for_run(run_id).unwrap();
        assert_eq!(samples.len(), 2);
        assert_eq!(
            samples[0].log_path.as_deref(),
            Some("/tmp/run-1-modern.log")
        );
        assert_eq!(samples[0].peak_active_cores, Some(15.2));
        assert_eq!(samples[1].log_path, None);
        assert_eq!(samples[1].peak_active_cores, None);

        // Single insert with all CPU contention columns populated.
        let row_single = telemetry_fixture(run_id, 2_005_000, PressureBand::Green);
        store.insert_run_telemetry(&row_single).unwrap();

        // Batch insert exercising non-finite sanitization (NaN/Inf -> None) and NULL preservation.
        let mut row_batch_nan = telemetry_fixture(run_id, 2_010_000, PressureBand::Yellow);
        row_batch_nan.psi_cpu_some10 = Some(8.75);
        row_batch_nan.user_psi_cpu_some10 = Some(1.25);
        row_batch_nan.system_psi_cpu_some10 = Some(f64::NAN);
        row_batch_nan.non_build_busy_cores = Some(f64::INFINITY);

        let mut row_batch_none = telemetry_fixture(run_id, 2_015_000, PressureBand::Green);
        row_batch_none.psi_cpu_some10 = None;
        row_batch_none.user_psi_cpu_some10 = None;
        row_batch_none.system_psi_cpu_some10 = None;
        row_batch_none.non_build_busy_cores = None;

        store
            .insert_run_telemetry_batch(&[row_batch_nan, row_batch_none])
            .unwrap();

        let tel = store.list_telemetry_for_run(run_id).unwrap();
        assert_eq!(tel.len(), 3);
        assert_eq!(tel[0].psi_cpu_some10, Some(3.1));
        assert_eq!(tel[0].user_psi_cpu_some10, Some(0.45));
        assert_eq!(tel[0].system_psi_cpu_some10, Some(0.2));
        assert_eq!(tel[0].non_build_busy_cores, Some(1.8));
        assert_eq!(tel[1].psi_cpu_some10, Some(8.75));
        assert_eq!(tel[1].user_psi_cpu_some10, Some(1.25));
        assert_eq!(tel[1].system_psi_cpu_some10, None);
        assert_eq!(tel[1].non_build_busy_cores, None);
        assert_eq!(tel[2].psi_cpu_some10, None);
        assert_eq!(tel[2].user_psi_cpu_some10, None);
        assert_eq!(tel[2].system_psi_cpu_some10, None);
        assert_eq!(tel[2].non_build_busy_cores, None);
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

    #[test]
    fn rolling_window_excludes_environmental_aborts_while_run_and_pkg_history_retain_them() {
        let store = Store::open_in_memory().unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run_id = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        let key = PkgKey::from("window-pkg");

        for i in 0..12i64 {
            let s = sample_fixture("window-pkg", Some(run_id), 1000 + i);
            store.insert_build_sample(&s).unwrap();
        }
        for (offset, class) in [
            (20, FailureClass::DiskFull),
            (21, FailureClass::StorePathMissing),
            (22, FailureClass::StorePathMissing),
        ] {
            let mut abort = sample_fixture("window-pkg", Some(run_id), 1000 + offset);
            abort.succeeded = false;
            abort.exit_code = 1;
            abort.failure_class = Some(class);
            store.insert_build_sample(&abort).unwrap();
        }

        // Rolling window returns all 12 valid samples without eviction by the 3 newer aborts.
        let window = store.list_non_preempted_samples_for_pkg(&key, 12).unwrap();
        assert_eq!(window.len(), 12);
        assert!(window.iter().all(BuildSample::is_profile_eligible));

        // Trace (`list_samples_for_run`) and history (`list_samples_for_pkg`) still retain all 15 rows.
        assert_eq!(store.list_samples_for_run(run_id).unwrap().len(), 15);
        assert_eq!(store.list_samples_for_pkg(&key, 20).unwrap().len(), 15);
    }

    #[test]
    fn sidecar_paths_and_dag_sidecar_pruning_respect_retention_and_non_sidecars() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path();
        assert_eq!(live_state_path(state_dir), state_dir.join("live.json"));
        assert_eq!(seeded_state_path(state_dir), state_dir.join("seeded.json"));
        assert_eq!(
            run_dag_sidecar_path(state_dir, 42),
            state_dir.join("runs/run-42-dag.json")
        );

        let db_path = state_dir.join("state.db");
        let mut store = Store::open(&db_path).unwrap();
        let runs_dir = state_dir.join("runs");
        std::fs::create_dir_all(&runs_dir).unwrap();

        let keep_note = runs_dir.join("notes.json");
        std::fs::write(&keep_note, "{}").unwrap();
        let sub_dir = runs_dir.join("run-99-dag.json");
        std::fs::create_dir_all(&sub_dir).unwrap();

        for id in 1..=25 {
            std::fs::write(run_dag_sidecar_path(state_dir, id), "{}").unwrap();
        }
        let now_unix = std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let report = store.run_startup_maintenance(now_unix).unwrap();
        assert_eq!(report.pruned_dag_sidecars, 5);
        assert!(keep_note.exists());
        assert!(sub_dir.is_dir());
        for id in 1..=5 {
            assert!(!run_dag_sidecar_path(state_dir, id).exists());
        }
        for id in 6..=25 {
            assert!(run_dag_sidecar_path(state_dir, id).exists());
        }

        // Age cutoff clears remaining sidecars while leaving unrelated files untouched.
        let pruned_old =
            prune_run_dag_sidecars(&runs_dir, now_unix + 31 * 86_400, 30, 100).unwrap();
        assert_eq!(pruned_old, 20);
        assert!(keep_note.exists());
        assert!(sub_dir.is_dir());
    }

    #[test]
    fn list_failed_samples_distinct_pkg_keys_and_phase_duration_samples() {
        let store = Store::open_in_memory().unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        let run2 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 2000)
            .unwrap();

        // Succeeded non-preempted samples for phase duration helper (ordered newest first per pkg).
        for idx in 0..4_i64 {
            let mut ok = sample_fixture("alpha", Some(run1), 1100 + idx);
            ok.phase_durations_json = format!(r#"{{"buildPhase":{}}}"#, 10 + idx);
            ok.wall_sec = (12 + idx) as f64;
            ok.assigned_cores = 8;
            store.insert_build_sample(&ok).unwrap();
        }
        // Preempted non-succeeded sample must be excluded from BOTH failed samples and phase durations.
        let mut preempted = sample_fixture("alpha", Some(run1), 1150);
        preempted.succeeded = false;
        preempted.preempted = true;
        preempted.exit_code = 143;
        store.insert_build_sample(&preempted).unwrap();

        // Environmental abort is excluded from phase durations, included in failed samples.
        let mut failed_r1 = sample_fixture("beta", Some(run1), 1200);
        failed_r1.drv_path =
            DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-beta-1.0.drv");
        failed_r1.succeeded = false;
        failed_r1.exit_code = 2;
        failed_r1.retry_count = 1;
        failed_r1.assigned_cores = 4;
        failed_r1.failure_class = Some(FailureClass::OomOrResource);
        failed_r1.failed_phase = Some("buildPhase".into());
        failed_r1.oom_attribution_source = OomAttributionSource::CgroupMemoryEvents;
        failed_r1.log_path = Some("/var/lib/nix-pacer/logs/run-1-beta-bbbbbbbb-a2.log".into());
        store.insert_build_sample(&failed_r1).unwrap();

        let mut failed_r2 = sample_fixture("gamma", Some(run2), 2100);
        failed_r2.drv_path =
            DrvPath::from("/nix/store/cccccccccccccccccccccccccccccccc-gamma-1.0.drv");
        failed_r2.succeeded = false;
        failed_r2.exit_code = 1;
        failed_r2.failure_class = Some(FailureClass::DeterministicCompile);
        failed_r2.failed_phase = Some("checkPhase".into());
        failed_r2.log_path = Some("/var/lib/nix-pacer/logs/run-2-gamma-cccccccc-a1.log".into());
        store.insert_build_sample(&failed_r2).unwrap();

        // Distinct pkg keys sorted lexicographically.
        assert_eq!(
            store.list_distinct_sample_pkg_keys().unwrap(),
            vec![
                PkgKey::from("alpha"),
                PkgKey::from("beta"),
                PkgKey::from("gamma"),
            ]
        );

        // Recent phase duration samples cap per pkg and return newest first within each pkg.
        let phases = store.list_recent_phase_duration_samples(2).unwrap();
        assert_eq!(phases.len(), 2);
        assert_eq!(phases[0].0, PkgKey::from("alpha"));
        assert_eq!(phases[0].1, r#"{"buildPhase":13}"#);
        assert_eq!(phases[0].2, 15.0);
        assert_eq!(phases[0].3, 8);
        assert_eq!(phases[1].1, r#"{"buildPhase":12}"#);

        // Failed samples query across runs, by run_id, and by pkg/drv/log substring.
        let all_failed = store.list_failed_samples(None, None, 10).unwrap();
        assert_eq!(all_failed.len(), 2);
        assert_eq!(all_failed[0].pkg_key, PkgKey::from("gamma"));
        assert_eq!(all_failed[0].attempt, 1);
        assert_eq!(all_failed[1].pkg_key, PkgKey::from("beta"));
        assert_eq!(all_failed[1].attempt, 2);
        assert_eq!(all_failed[1].assigned_cores, 4);
        assert_eq!(
            all_failed[1].oom_source,
            OomAttributionSource::CgroupMemoryEvents
        );

        let by_run1 = store.list_failed_samples(Some(run1), None, 10).unwrap();
        assert_eq!(by_run1.len(), 1);
        assert_eq!(by_run1[0].run_id, Some(run1));
        assert_eq!(by_run1[0].failed_phase.as_deref(), Some("buildPhase"));

        assert_eq!(
            store
                .list_failed_samples(None, Some("cccccccc"), 10)
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .list_failed_samples(None, Some("   "), 10)
                .unwrap()
                .is_empty()
        );
    }
}
