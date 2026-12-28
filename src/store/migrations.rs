use rusqlite::Connection;

use crate::store::db::StoreError;

pub const CURRENT_SCHEMA_VERSION: u32 = 2;

const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../../migrations/0001_init.sql")),
    (2, include_str!("../../migrations/0002_trace_and_logs.sql")),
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
            tx.pragma_update(None, "user_version", target_version)?;
            tx.commit()?;
        }
    }

    Ok(CURRENT_SCHEMA_VERSION)
}
