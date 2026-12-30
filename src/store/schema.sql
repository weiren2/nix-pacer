-- Canonical SQLite schema for nix-pacer (PRAGMA user_version = 1).

-- One row per mutating nix-pacer invocation (build, switch, test, or boot); `nix-pacer plan` is read-only.
CREATE TABLE runs (
  run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  flake_ref   TEXT NOT NULL,
  target_host TEXT,
  action      TEXT NOT NULL CHECK (action IN ('build','switch','test','boot')),
  top_drv     TEXT NOT NULL,
  started_at  INTEGER NOT NULL,
  finished_at INTEGER,
  outcome     TEXT NOT NULL DEFAULT 'running'
              CHECK (outcome IN (
                'running','succeeded','partial_failed','interrupted',
                'aborted_disk_full','aborted_store_path_missing','crashed'
              ))
);

-- Metadata and fast-fail cache only; Nix dry-run remains the source of truth for unbuilt status.
CREATE TABLE drv_state (
  drv_path           TEXT PRIMARY KEY,
  pkg_key            TEXT NOT NULL,
  status             TEXT NOT NULL CHECK (status IN ('realized','failed_permanent','interrupted')),
  attempts           INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  last_failure_class TEXT CHECK (last_failure_class IS NULL OR last_failure_class IN (
                       'disk_full','store_path_missing','deterministic_compile',
                       'oom_or_resource','transient_flaky','unknown'
                     )),
  last_tail_hash     TEXT,
  last_error_excerpt TEXT,
  updated_at         INTEGER NOT NULL
);
CREATE INDEX idx_drv_state_status ON drv_state(status, updated_at DESC, drv_path);

-- Per-derivation execution samples used to aggregate empirical pkg_profiles and export run traces.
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
  assigned_cores           INTEGER NOT NULL CHECK (assigned_cores >= 1),
  concurrent_jobs_max      INTEGER NOT NULL,
  wall_sec                 REAL NOT NULL,
  phase_durations_json     TEXT NOT NULL,
  phase_timeline_json      TEXT,
  detected_flags_json      TEXT NOT NULL DEFAULT '{}',
  cpu_user_sec             REAL,
  cpu_sys_sec              REAL,
  build_phase_cpu_sec      REAL,
  peak_active_cores        REAL,
  peak_total_mem_bytes     INTEGER, -- max_t(anon_commit + memory.swap.current) [canonical working set]
  cgroup_memory_peak_bytes INTEGER, -- raw kernel memory.peak watermark
  peak_swap_bytes          INTEGER, -- raw kernel memory.swap.peak watermark
  peak_pids                INTEGER,
  io_read_bytes            INTEGER,
  io_write_bytes           INTEGER,
  attribution_source       TEXT NOT NULL CHECK (attribution_source IN ('cgroup_v2','proc_solo','log_only')),
  telemetry_completeness   TEXT NOT NULL CHECK (telemetry_completeness IN ('full','wall_only','log_only')),
  oom_killed               INTEGER NOT NULL DEFAULT 0 CHECK (oom_killed IN (0, 1)),
  oom_attribution_source   TEXT NOT NULL DEFAULT 'none'
                           CHECK (oom_attribution_source IN ('none','cgroup_memory_events','kernel_task_memcg','log_signature')),
  preempted                INTEGER NOT NULL DEFAULT 0 CHECK (preempted IN (0, 1)),
  exit_code                INTEGER NOT NULL,
  succeeded                INTEGER NOT NULL CHECK (succeeded IN (0, 1)),
  failure_class            TEXT CHECK (failure_class IS NULL OR failure_class IN (
                             'disk_full','store_path_missing','deterministic_compile',
                             'oom_or_resource','transient_flaky','unknown'
                           )),
  failed_phase             TEXT,
  log_path                 TEXT,
  retry_count              INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
  flaky_pass               INTEGER NOT NULL DEFAULT 0 CHECK (flaky_pass IN (0, 1)),
  pressure_band_at_start   TEXT NOT NULL CHECK (pressure_band_at_start IN ('green','yellow','red','critical')),
  host_mem_total_bytes     INTEGER,
  host_threads             INTEGER,
  started_ms               INTEGER NOT NULL,
  finished_ms              INTEGER NOT NULL,
  finished_at              INTEGER NOT NULL
);
CREATE INDEX idx_samples_pkg_time ON build_samples(pkg_key, finished_at DESC, sample_id DESC);
CREATE INDEX idx_samples_run      ON build_samples(run_id, finished_at ASC, sample_id ASC);

-- Empirical per-package timing (serial_sec + parallel_work_sec / c), core ceiling, and memory model.
CREATE TABLE pkg_profiles (
  pkg_key                  TEXT PRIMARY KEY,
  sample_count             INTEGER NOT NULL CHECK (sample_count >= 0),
  serial_sec               REAL NOT NULL,
  parallel_work_sec        REAL NOT NULL,
  peak_active_cores        REAL,
  max_useful_cores         INTEGER,
  peak_commit_bytes        INTEGER, -- P90 (n<5) / P95 (n>=5) of peak_total_mem_bytes
  p95_peak_swap_bytes      INTEGER,
  base_mem_bytes           INTEGER,
  mem_per_core_bytes       INTEGER,
  single_point_ref_cores   INTEGER,
  is_calibrated            INTEGER NOT NULL DEFAULT 0 CHECK (is_calibrated IN (0, 1)),
  max_tested_cores         INTEGER,
  oversubscription_max     REAL,
  is_oversubscriber        INTEGER NOT NULL DEFAULT 0 CHECK (is_oversubscriber IN (0, 1)),
  observed_mode            TEXT CHECK (observed_mode IS NULL OR observed_mode IN (
                             'fetch','serial','parallel','flaky','exclusive'
                           )),
  observed_pgo             INTEGER NOT NULL DEFAULT 0 CHECK (observed_pgo IN (0, 1)),
  accelerator              TEXT NOT NULL DEFAULT 'none'
                           CHECK (accelerator IN ('none','cuda','rocm')),
  flaky_rate               REAL NOT NULL DEFAULT 0.0,
  consecutive_clean_passes INTEGER NOT NULL DEFAULT 0,
  oom_rate                 REAL NOT NULL DEFAULT 0.0,
  last_oom_cores           INTEGER,
  last_oom_host_mem_bytes  INTEGER,
  confidence               REAL NOT NULL DEFAULT 0.0,
  builds_since_mode_change INTEGER NOT NULL DEFAULT 0,
  updated_at               INTEGER NOT NULL
);

-- Time-series host pressure, memory, and CPU contention samples captured during a run.
CREATE TABLE run_telemetry (
  run_id                INTEGER NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  timestamp_ms          INTEGER NOT NULL,
  pressure_band         TEXT NOT NULL CHECK (pressure_band IN ('green','yellow','red','critical')),
  active_jobs           INTEGER NOT NULL,
  cores_used            INTEGER NOT NULL,
  core_budget           INTEGER NOT NULL,
  mem_avail_bytes       INTEGER NOT NULL,
  effective_ram_bytes   INTEGER NOT NULL,
  admit_budget_bytes    INTEGER NOT NULL,
  arc_size_bytes        INTEGER,
  arc_reclaim_bytes     INTEGER,
  disk_swap_used_bytes  INTEGER NOT NULL,
  zram_used_bytes       INTEGER NOT NULL,
  psi_mem_some10        REAL NOT NULL,
  psi_mem_full10        REAL NOT NULL,
  psi_io_full10         REAL NOT NULL,
  cpu_busy_ratio        REAL,
  psi_cpu_some10        REAL,
  user_psi_cpu_some10   REAL,
  system_psi_cpu_some10 REAL,
  non_build_busy_cores  REAL
);
CREATE INDEX idx_run_telemetry_run_time ON run_telemetry(run_id, timestamp_ms);
