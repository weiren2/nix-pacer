use rusqlite::{Connection, Transaction};

use crate::profiler::aggregator::{ROLLING_WINDOW, aggregate_profile};
use crate::store::db::{StoreError, list_non_preempted_samples_for_pkg_on, upsert_pkg_profile_on};
use crate::types::{PkgKey, unix_now_secs};

pub const CURRENT_SCHEMA_VERSION: u32 = 4;

const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../../migrations/0001_init.sql")),
    (2, include_str!("../../migrations/0002_trace_and_logs.sql")),
    (
        3,
        include_str!("../../migrations/0003_smart_core_allocation.sql"),
    ),
    (
        4,
        include_str!("../../migrations/0004_cpu_contention_telemetry.sql"),
    ),
];

pub fn current_user_version(conn: &Connection) -> Result<u32, StoreError> {
    let version: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version)
}

pub fn run_migrations(conn: &mut Connection) -> Result<u32, StoreError> {
    let current = current_user_version(conn)?;
    if current > CURRENT_SCHEMA_VERSION {
        return Err(StoreError::UnsupportedSchemaVersion {
            found: current,
            max_supported: CURRENT_SCHEMA_VERSION,
        });
    }

    for &(target_version, sql) in MIGRATIONS {
        if target_version > current {
            let tx = conn.transaction()?;
            tx.execute_batch(sql)?;
            if target_version == 4 {
                rebuild_pkg_profiles(&tx)?;
            }
            tx.pragma_update(None, "user_version", target_version)?;
            tx.commit()?;
        }
    }

    Ok(CURRENT_SCHEMA_VERSION)
}

/// Rebuilds `pkg_profiles` atomically from existing `build_samples` inside the v4 migration
/// transaction so both v2 -> v4 upgrades and v3 -> v4 self-healing (clearing legacy
/// unmeasured `max_useful_cores` caps) run exactly once with zero data loss.
fn rebuild_pkg_profiles(tx: &Transaction<'_>) -> Result<(), StoreError> {
    let pkg_keys: Vec<String> = {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT pkg_key
             FROM build_samples
             WHERE pkg_key NOT LIKE 'fod:%'
             ORDER BY pkg_key ASC",
        )?;
        stmt.query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };

    for raw_key in pkg_keys {
        let key = PkgKey(raw_key);
        let window = list_non_preempted_samples_for_pkg_on(tx, &key, ROLLING_WINDOW)?;
        if window.is_empty() {
            continue;
        }
        let host_threads = window
            .iter()
            .filter_map(|s| s.host_threads)
            .max()
            .unwrap_or(16)
            .max(1);
        let now_unix = window
            .iter()
            .map(|s| s.finished_at)
            .max()
            .unwrap_or_else(unix_now_secs);
        let profile = aggregate_profile(&key, &window, None, host_threads, now_unix);
        upsert_pkg_profile_on(tx, &profile)?;
    }

    Ok(())
}
