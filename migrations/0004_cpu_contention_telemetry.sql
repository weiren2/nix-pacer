-- Schema v4: CPU contention telemetry columns on run_telemetry.
-- Combined with atomic pkg_profiles rebuild in run_migrations so legacy v2/v3 profiles
-- with unmeasured max_useful_cores caps self-heal automatically.

ALTER TABLE run_telemetry ADD COLUMN psi_cpu_some10 REAL;
ALTER TABLE run_telemetry ADD COLUMN user_psi_cpu_some10 REAL;
ALTER TABLE run_telemetry ADD COLUMN system_psi_cpu_some10 REAL;
ALTER TABLE run_telemetry ADD COLUMN non_build_busy_cores REAL;
