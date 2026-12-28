-- Unified canonical SQLite schema (PRAGMA user_version = 1).

CREATE TABLE runs (
  run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  flake_ref   TEXT NOT NULL,
  target_host TEXT,
  action      TEXT NOT NULL CHECK (action IN ('plan','build','switch','test','boot')),
  top_drv     TEXT NOT NULL,
  started_at  INTEGER NOT NULL,
  finished_at INTEGER,
  outcome     TEXT NOT NULL DEFAULT 'running'
              CHECK (outcome IN ('running','succeeded','partial_failed','interrupted','aborted_disk_full','crashed'))
);

-- Metadata and fast-fail cache only; Nix dry-run remains the source of truth for unbuilt status.
CREATE TABLE drv_state (
  drv_path           TEXT PRIMARY KEY,
  pkg_key            TEXT NOT NULL,
  status             TEXT NOT NULL CHECK (status IN ('realized','failed_permanent','interrupted')),
  attempts           INTEGER NOT NULL DEFAULT 0,
  last_failure_class TEXT,
  last_tail_hash     TEXT,
  last_error_excerpt TEXT,
  updated_at         INTEGER NOT NULL
);
CREATE INDEX idx_drv_state_status ON drv_state(status);

CREATE TABLE build_samples (
  sample_id                INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id                   INTEGER REFERENCES runs(run_id) ON DELETE SET NULL,
  drv_path                 TEXT NOT NULL,
  pkg_key                  TEXT NOT NULL,
  pname                    TEXT NOT NULL,
  version                  TEXT NOT NULL,
  assigned_mode            TEXT NOT NULL CHECK (assigned_mode IN (
                             'fetch','serial','parallel','flaky','exclusive'
                           )),
  mode_source              TEXT NOT NULL CHECK (mode_source IN ('manual','empirical','heuristic','default')),
  assigned_cores           INTEGER NOT NULL,
  concurrent_jobs_start    INTEGER NOT NULL,
  concurrent_jobs_max      INTEGER NOT NULL,
  wall_sec                 REAL NOT NULL,
  phase_durations_json     TEXT NOT NULL,
  detected_flags_json      TEXT NOT NULL DEFAULT '{}',
  cpu_user_sec             REAL,
  cpu_sys_sec              REAL,
  build_phase_cpu_sec      REAL,
  peak_anon_commit_bytes   INTEGER, -- max_t(anon+shmem+kernel_stack+pagetables+slab_unreclaimable)
  peak_total_mem_bytes     INTEGER, -- max_t(anon_commit + memory.swap.current) [canonical working set]
  cgroup_memory_peak_bytes INTEGER, -- raw kernel memory.peak watermark
  peak_swap_bytes          INTEGER, -- raw kernel memory.swap.peak watermark
  peak_pids                INTEGER,
  io_read_bytes            INTEGER,
  io_write_bytes           INTEGER,
  attribution_source       TEXT NOT NULL CHECK (attribution_source IN ('cgroup_v2','proc_solo','log_only')),
  telemetry_completeness   TEXT NOT NULL CHECK (telemetry_completeness IN ('full','wall_only','log_only')),
  oom_killed               INTEGER NOT NULL DEFAULT 0,
  oom_attribution_source   TEXT NOT NULL DEFAULT 'none'
                           CHECK (oom_attribution_source IN ('none','cgroup_memory_events','kernel_task_memcg','log_signature')),
  preempted                INTEGER NOT NULL DEFAULT 0,
  exit_code                INTEGER NOT NULL,
  succeeded                INTEGER NOT NULL,
  failure_class            TEXT,
  failed_phase             TEXT,
  retry_count              INTEGER NOT NULL DEFAULT 0,
  flaky_pass               INTEGER NOT NULL DEFAULT 0,
  pressure_band_at_start   TEXT NOT NULL CHECK (pressure_band_at_start IN ('green','yellow','red','critical')),
  mem_avail_at_start       INTEGER,
  host_mem_total_bytes     INTEGER,
  host_threads             INTEGER,
  finished_at              INTEGER NOT NULL
);
CREATE INDEX idx_samples_pkg_time ON build_samples(pkg_key, finished_at DESC);
CREATE INDEX idx_samples_drv      ON build_samples(drv_path);
CREATE INDEX idx_samples_run      ON build_samples(run_id);

CREATE TABLE pkg_profiles (
  pkg_key                  TEXT PRIMARY KEY,
  sample_count             INTEGER NOT NULL,
  ewma_wall_sec            REAL NOT NULL,
  peak_commit_bytes        INTEGER, -- P90 (n<5) / P95 (n>=5) of peak_total_mem_bytes
  p95_peak_swap_bytes      INTEGER,
  base_mem_bytes           INTEGER,
  mem_per_core_bytes       INTEGER,
  single_point_ref_cores   INTEGER,
  is_calibrated            INTEGER NOT NULL DEFAULT 0,
  build_parallelism_p50    REAL,
  core_efficiency          REAL,
  max_tested_cores         INTEGER,
  oversubscription_max     REAL,
  is_oversubscriber        INTEGER NOT NULL DEFAULT 0,
  observed_mode            TEXT CHECK (observed_mode IS NULL OR observed_mode IN (
                             'fetch','serial','parallel','flaky','exclusive'
                           )),
  observed_pgo             INTEGER NOT NULL DEFAULT 0,
  accelerator              TEXT NOT NULL DEFAULT 'none'
                           CHECK (accelerator IN ('none','cuda','rocm')),
  flaky_rate               REAL NOT NULL DEFAULT 0.0,
  consecutive_clean_passes INTEGER NOT NULL DEFAULT 0,
  oom_rate                 REAL NOT NULL DEFAULT 0.0,
  last_oom_cores           INTEGER,
  last_oom_host_mem_bytes  INTEGER,
  confidence               REAL NOT NULL DEFAULT 0.0,
  builds_since_mode_change INTEGER NOT NULL DEFAULT 0,
  last_mode_change_at      INTEGER,
  updated_at               INTEGER NOT NULL
);
