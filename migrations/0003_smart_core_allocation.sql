-- Schema v3: two-parameter build timing model, peak active core tracking,
-- and clean pkg_profiles table rebuilt atomically from build_samples.

ALTER TABLE build_samples ADD COLUMN peak_active_cores REAL;

DROP TABLE IF EXISTS pkg_profiles;

CREATE TABLE pkg_profiles (
  pkg_key                  TEXT PRIMARY KEY,
  sample_count             INTEGER NOT NULL,
  serial_sec               REAL NOT NULL,
  parallel_work_sec        REAL NOT NULL,
  peak_active_cores        REAL,
  max_useful_cores         INTEGER,
  peak_commit_bytes        INTEGER, -- P90 (n<5) / P95 (n>=5) of peak_total_mem_bytes
  p95_peak_swap_bytes      INTEGER,
  base_mem_bytes           INTEGER,
  mem_per_core_bytes       INTEGER,
  single_point_ref_cores   INTEGER,
  is_calibrated            INTEGER NOT NULL DEFAULT 0,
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
