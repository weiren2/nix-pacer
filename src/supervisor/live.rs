//! Live run-state sidecar publisher (`<state_dir>/live.json`) and atomic JSON helpers.

use std::fs::OpenOptions;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::store::live_state_path;
use crate::types::UiSnapshot;

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LiveStateFile {
    pub pid: u32,
    pub run_id: Option<i64>,
    pub flake_ref: String,
    pub started_unix: i64,
    pub snapshot: UiSnapshot,
}

#[derive(Serialize)]
struct LiveStateFileRef<'a> {
    pid: u32,
    run_id: Option<i64>,
    flake_ref: &'a str,
    started_unix: i64,
    snapshot: &'a UiSnapshot,
}

fn write_bytes_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;

    let pid = std::process::id();
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("state.json");

    let (tmp_path, mut tmp_file) = loop {
        let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{file_name}.{pid}.{seq}.tmp"));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => break (candidate, file),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    };

    let write_res = tmp_file.write_all(bytes).and_then(|()| tmp_file.flush());
    drop(tmp_file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }

    Ok(())
}

/// Atomically writes compact JSON to `path` by creating a unique temporary file in the same
/// directory and renaming over `path`, ensuring concurrent readers never observe partial JSON.
pub fn write_json_atomic<T: Serialize + ?Sized>(path: &Path, value: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    write_bytes_atomic(path, &bytes)
}

/// Atomically writes pretty-printed JSON (with a trailing newline) to `path` using a unique
/// temporary file and atomic rename, ensuring concurrent readers never observe partial JSON.
pub fn write_json_pretty_atomic<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    bytes.push(b'\n');
    write_bytes_atomic(path, &bytes)
}

/// RAII publisher for `<state_dir>/live.json`, writing atomic `UiSnapshot` updates during
/// an active run and unlinking the live file on `Drop`.
#[derive(Debug)]
pub struct LiveStateGuard {
    path: PathBuf,
    pid: u32,
    run_id: Option<i64>,
    flake_ref: String,
    started_unix: i64,
}

impl LiveStateGuard {
    pub fn new(
        state_dir: &Path,
        run_id: Option<i64>,
        flake_ref: impl Into<String>,
        started_unix: i64,
    ) -> Self {
        Self::at_path(live_state_path(state_dir), run_id, flake_ref, started_unix)
    }

    pub fn at_path(
        path: PathBuf,
        run_id: Option<i64>,
        flake_ref: impl Into<String>,
        started_unix: i64,
    ) -> Self {
        Self {
            path,
            pid: std::process::id(),
            run_id,
            flake_ref: flake_ref.into(),
            started_unix,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn set_run_id(&mut self, run_id: i64) {
        self.run_id = Some(run_id);
    }

    pub fn write_snapshot(&self, snapshot: &UiSnapshot) -> std::io::Result<()> {
        let payload = LiveStateFileRef {
            pid: self.pid,
            run_id: self.run_id,
            flake_ref: &self.flake_ref,
            started_unix: self.started_unix,
            snapshot,
        };
        write_json_atomic(&self.path, &payload)
    }
}

impl Drop for LiveStateGuard {
    fn drop(&mut self) {
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use crate::types::{DeferReason, PressureBand};

    use super::*;

    #[test]
    fn live_state_guard_writes_atomic_json_and_unlinks_on_drop() {
        let dir = TempDir::new().unwrap();
        let state_dir = dir.path().join("state");
        let expected_path = live_state_path(&state_dir);

        let snap = UiSnapshot {
            total_nodes: 5,
            realized: 2,
            pressure_band: PressureBand::Yellow,
            defer_reason: Some(DeferReason::YellowPacing),
            cores_used: 8,
            core_budget: 16,
            base_core_budget: 16,
            cpu_contention_trim: 0,
            non_build_busy_cores: Some(2.5),
            user_psi_cpu_some10: Some(1.1),
            elapsed_sec: 12.5,
            timestamp_unix: 1_700_000_012,
            ..Default::default()
        };

        {
            let mut guard = LiveStateGuard::new(&state_dir, None, ".#workstation", 1_700_000_000);
            assert_eq!(guard.path(), expected_path);
            guard.set_run_id(42);
            guard.write_snapshot(&snap).unwrap();

            assert!(expected_path.exists());
            let raw = std::fs::read_to_string(&expected_path).unwrap();
            let parsed: LiveStateFile = serde_json::from_str(&raw).unwrap();
            assert_eq!(parsed.pid, std::process::id());
            assert_eq!(parsed.run_id, Some(42));
            assert_eq!(parsed.flake_ref, ".#workstation");
            assert_eq!(parsed.started_unix, 1_700_000_000);
            assert_eq!(parsed.snapshot, snap);

            // Second write overwrites cleanly leaving no stray temp files behind.
            let mut snap2 = snap.clone();
            snap2.realized = 3;
            snap2.defer_reason = None;
            guard.write_snapshot(&snap2).unwrap();
            let parsed2: LiveStateFile =
                serde_json::from_str(&std::fs::read_to_string(&expected_path).unwrap()).unwrap();
            assert_eq!(parsed2.snapshot.realized, 3);
            assert_eq!(parsed2.snapshot.defer_reason, None);

            let leftover_temps: Vec<_> = std::fs::read_dir(&state_dir)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
                .collect();
            assert!(leftover_temps.is_empty());
        }

        assert!(!expected_path.exists());
    }

    #[test]
    fn write_json_pretty_atomic_supports_unsized_values_and_cleans_temp_on_failure() {
        let dir = TempDir::new().unwrap();
        let pretty_path = dir.path().join("nested").join("seeded.json");

        let slice: &[i32] = &[1, 2, 3];
        write_json_pretty_atomic(&pretty_path, slice).unwrap();
        let raw = std::fs::read_to_string(&pretty_path).unwrap();
        assert!(raw.ends_with('\n'));
        assert!(raw.contains('\n'));
        let decoded: Vec<i32> = serde_json::from_str(&raw).unwrap();
        assert_eq!(decoded, vec![1, 2, 3]);

        // Unsized `&str` works with both `write_json_atomic` and `write_json_pretty_atomic`.
        let str_path = dir.path().join("msg.json");
        write_json_atomic(&str_path, "hello").unwrap();
        assert_eq!(std::fs::read_to_string(&str_path).unwrap(), "\"hello\"");

        // Rename onto an existing directory fails cleanly and unlinks the temporary file.
        let dir_target = dir.path().join("target_dir");
        std::fs::create_dir_all(&dir_target).unwrap();
        let err = write_json_pretty_atomic(&dir_target, &decoded).unwrap_err();
        assert_ne!(err.kind(), std::io::ErrorKind::InvalidData);
        let leftover_temps: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftover_temps.is_empty());
    }
}
