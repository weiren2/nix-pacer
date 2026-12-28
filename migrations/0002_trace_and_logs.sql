-- Schema v2: per-run telemetry time-series, sub-second build timestamps, phase timelines, and failure log paths.

CREATE TABLE run_telemetry (
  run_id              INTEGER NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  t_ms                INTEGER NOT NULL,
  pressure_band       TEXT NOT NULL CHECK (pressure_band IN ('green','yellow','red','critical')),
  active_jobs         INTEGER NOT NULL,
  cores_used          INTEGER NOT NULL,
  core_budget         INTEGER NOT NULL,
  mem_avail_bytes     INTEGER NOT NULL,
  effective_ram_bytes INTEGER NOT NULL,
  admit_budget_bytes  INTEGER NOT NULL,
  arc_size_bytes      INTEGER,
  arc_reclaim_bytes   INTEGER,
  disk_swap_used      INTEGER NOT NULL,
  zram_used           INTEGER NOT NULL,
  psi_mem_some10      REAL NOT NULL,
  psi_mem_full10      REAL NOT NULL,
  psi_io_full10       REAL NOT NULL,
  cpu_busy_ratio      REAL
);
CREATE INDEX idx_run_telemetry_run_time ON run_telemetry(run_id, t_ms);

ALTER TABLE build_samples ADD COLUMN started_ms INTEGER;
ALTER TABLE build_samples ADD COLUMN finished_ms INTEGER;
ALTER TABLE build_samples ADD COLUMN phase_timeline_json TEXT;
ALTER TABLE build_samples ADD COLUMN log_path TEXT;
