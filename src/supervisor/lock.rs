use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::unix_now_secs;

pub const LOCK_FILE_NAME: &str = "run.lock";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockInfo {
    pub pid: u32,
    pub flake_ref: String,
    pub started_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockProbe {
    Idle,
    Active(Option<LockInfo>),
}

#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error("failed to access run lock {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("{}", format_already_locked(.path, .holder.as_ref(), .raw_content.as_deref()))]
    AlreadyLocked {
        path: PathBuf,
        holder: Option<LockInfo>,
        raw_content: Option<String>,
    },
}

fn format_already_locked(
    path: &Path,
    holder: Option<&LockInfo>,
    raw_content: Option<&str>,
) -> String {
    match holder {
        Some(info) => format!(
            "another nix-pacer run is already active (pid {}, flake_ref {:?}, started_at {}, lock {})",
            info.pid,
            info.flake_ref,
            info.started_at,
            path.display()
        ),
        None => match raw_content.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => format!(
                "another nix-pacer run is already active (lock {}, metadata: {raw})",
                path.display()
            ),
            None => format!(
                "another nix-pacer run is already active (lock {})",
                path.display()
            ),
        },
    }
}

/// Exclusive non-blocking advisory lock (`flock`) guarding mutating `nix-pacer` runs.
///
/// The lockfile is intentionally never unlinked on drop: unlinking an `flock`'d path creates an
/// inode race where a newcomer creates a fresh inode and acquires a parallel lock while an
/// earlier contender still references the old inode.
#[derive(Debug)]
pub struct RunLock {
    file: File,
    path: PathBuf,
    info: LockInfo,
    released: bool,
}

impl RunLock {
    pub fn acquire(state_dir: &Path, flake_ref: impl Into<String>) -> Result<Self, LockError> {
        std::fs::create_dir_all(state_dir).map_err(|source| LockError::Io {
            path: state_dir.to_path_buf(),
            source,
        })?;
        Self::acquire_at(&state_dir.join(LOCK_FILE_NAME), flake_ref)
    }

    pub fn acquire_at(lock_path: &Path, flake_ref: impl Into<String>) -> Result<Self, LockError> {
        if let Some(parent) = lock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|source| LockError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }

        // Never truncate before acquiring the lock or a rejected contender would erase the holder's PID.
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|source| LockError::Io {
                path: lock_path.to_path_buf(),
                source,
            })?;

        if let Err(err) = flock_with_retry(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) {
            if is_would_block(&err) {
                let raw = read_lock_contents(&mut file);
                let holder = serde_json::from_str::<LockInfo>(&raw).ok();
                let raw_content = (!raw.trim().is_empty()).then_some(raw);
                return Err(LockError::AlreadyLocked {
                    path: lock_path.to_path_buf(),
                    holder,
                    raw_content,
                });
            }
            return Err(LockError::Io {
                path: lock_path.to_path_buf(),
                source: err,
            });
        }

        let info = LockInfo {
            pid: std::process::id(),
            flake_ref: flake_ref.into(),
            started_at: unix_now_secs(),
        };

        let payload = serde_json::to_string(&info).unwrap_or_else(|_| {
            format!(
                r#"{{"pid":{},"flake_ref":"","started_at":{}}}"#,
                info.pid, info.started_at
            )
        });

        write_lock_metadata(&mut file, &payload).map_err(|source| LockError::Io {
            path: lock_path.to_path_buf(),
            source,
        })?;

        Ok(Self {
            file,
            path: lock_path.to_path_buf(),
            info,
            released: false,
        })
    }

    /// Non-destructively checks whether `run.lock` is held without creating missing directories or files.
    pub fn inspect(state_dir: &Path) -> Result<LockProbe, LockError> {
        Self::inspect_at(&state_dir.join(LOCK_FILE_NAME))
    }

    pub fn inspect_at(lock_path: &Path) -> Result<LockProbe, LockError> {
        let mut file = match OpenOptions::new().read(true).open(lock_path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(LockProbe::Idle),
            Err(source) => {
                return Err(LockError::Io {
                    path: lock_path.to_path_buf(),
                    source,
                });
            }
        };

        match flock_with_retry(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) {
            Ok(()) => {
                let _ = flock_with_retry(file.as_raw_fd(), libc::LOCK_UN);
                Ok(LockProbe::Idle)
            }
            Err(err) if is_would_block(&err) => {
                let raw = read_lock_contents(&mut file);
                Ok(LockProbe::Active(
                    serde_json::from_str::<LockInfo>(&raw).ok(),
                ))
            }
            Err(source) => Err(LockError::Io {
                path: lock_path.to_path_buf(),
                source,
            }),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn info(&self) -> &LockInfo {
        &self.info
    }

    pub fn release(mut self) -> Result<(), std::io::Error> {
        self.unlock_inner()
    }

    fn unlock_inner(&mut self) -> Result<(), std::io::Error> {
        if self.released {
            return Ok(());
        }
        self.released = true;
        let _ = self.file.set_len(0);
        flock_with_retry(self.file.as_raw_fd(), libc::LOCK_UN)
    }
}

impl Drop for RunLock {
    fn drop(&mut self) {
        let _ = self.unlock_inner();
    }
}

fn flock_with_retry(fd: RawFd, operation: libc::c_int) -> std::io::Result<()> {
    loop {
        // SAFETY: `fd` is an open file descriptor owned by the caller's `File` for the duration
        // of this call, and `flock` dereferences no pointers.
        let rc = unsafe { libc::flock(fd, operation) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

fn is_would_block(err: &std::io::Error) -> bool {
    err.kind() == ErrorKind::WouldBlock
        || matches!(
            err.raw_os_error(),
            Some(code) if code == libc::EWOULDBLOCK || code == libc::EAGAIN
        )
}

fn read_lock_contents(file: &mut File) -> String {
    let mut raw = String::new();
    let _ = file.seek(SeekFrom::Start(0));
    let _ = file.read_to_string(&mut raw);
    raw
}

fn write_lock_metadata(file: &mut File, payload: &str) -> Result<(), std::io::Error> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(payload.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_data()
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn acquire_writes_metadata_and_blocks_contender_with_pid() {
        let dir = TempDir::new().unwrap();

        let lock = RunLock::acquire(dir.path(), ".#workstation").unwrap();
        assert_eq!(lock.info().pid, std::process::id());
        assert_eq!(lock.info().flake_ref, ".#workstation");
        assert!(lock.info().started_at > 0);

        let raw = std::fs::read_to_string(lock.path()).unwrap();
        let parsed: LockInfo = serde_json::from_str(&raw).unwrap();
        assert_eq!(&parsed, lock.info());

        let err = RunLock::acquire(dir.path(), ".#other").unwrap_err();
        match &err {
            LockError::AlreadyLocked { holder, .. } => {
                let holder = holder.as_ref().expect("holder metadata should be parsed");
                assert_eq!(holder.pid, std::process::id());
                assert_eq!(holder.flake_ref, ".#workstation");
            }
            other => panic!("expected AlreadyLocked, got {other:?}"),
        }
        assert!(err.to_string().contains(&std::process::id().to_string()));

        drop(lock);
        let second = RunLock::acquire(dir.path(), ".#other").unwrap();
        assert_eq!(second.info().flake_ref, ".#other");
        second.release().unwrap();
    }

    #[test]
    fn inspect_reports_idle_without_creating_files_and_active_when_locked() {
        let dir = TempDir::new().unwrap();
        let missing_dir = dir.path().join("nonexistent-state");

        assert_eq!(RunLock::inspect(&missing_dir).unwrap(), LockProbe::Idle);
        assert!(!missing_dir.exists());

        let lock = RunLock::acquire(&missing_dir, ".#workstation").unwrap();
        assert_eq!(
            RunLock::inspect(&missing_dir).unwrap(),
            LockProbe::Active(Some(lock.info().clone()))
        );

        lock.release().unwrap();
        assert_eq!(RunLock::inspect(&missing_dir).unwrap(), LockProbe::Idle);
    }

    #[test]
    fn release_sets_guard_so_drop_never_truncates_new_holder_metadata() {
        let dir = TempDir::new().unwrap();
        let mut first = RunLock::acquire(dir.path(), ".#first").unwrap();
        let lock_path = first.path().to_path_buf();

        first.unlock_inner().unwrap();

        let second = RunLock::acquire(dir.path(), ".#second").unwrap();
        // Dropping `first` after it was already released must not touch `second`'s lock or file.
        drop(first);

        let raw = std::fs::read_to_string(&lock_path).unwrap();
        let parsed: LockInfo = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed.flake_ref, ".#second");
        assert_eq!(
            RunLock::inspect(dir.path()).unwrap(),
            LockProbe::Active(Some(second.info().clone()))
        );
        second.release().unwrap();
    }
}
