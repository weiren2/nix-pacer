use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::process::Command;

use crate::nix::cli::apply_env_sanitized_nix_config;
use crate::nix::is_valid_nix_store_path;
use crate::types::StorePath;

static GCROOT_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, thiserror::Error)]
pub enum GcRootError {
    #[error("invalid GC root target {0:?} (expected a realized /nix/store/... non-.drv path)")]
    InvalidTarget(String),
    #[error("failed to prepare GC root directory {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to execute {program} to register GC root for {target}: {source}")]
    Spawn {
        program: PathBuf,
        target: String,
        #[source]
        source: std::io::Error,
    },
    #[error("GC root registration failed for {target} (exit {code}): {stderr}")]
    CommandFailed {
        target: String,
        code: i32,
        stderr: String,
    },
}

/// Returns the durable active-run GC root directory colocated with `state.db` and `run.lock`
/// (`<state_dir>/gcroots`). Avoiding `$XDG_RUNTIME_DIR` prevents `systemd-logind` from wiping
/// active GC roots when a non-lingering SSH session exits during a detached build.
pub fn default_gcroot_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("gcroots")
}

/// Returns the legacy `$XDG_RUNTIME_DIR/nix-pacer` directory when set and non-empty so startup
/// sweeping can clean dead-PID symlinks left by older `nix-pacer` releases.
pub fn legacy_runtime_gcroot_dir() -> Option<PathBuf> {
    let xdg = std::env::var_os("XDG_RUNTIME_DIR")?;
    if xdg.is_empty() {
        return None;
    }
    Some(PathBuf::from(xdg).join("nix-pacer"))
}

/// Allocates a collision-free symlink path (`<runtime_dir>/gcroot-<pid>-<seq>`) suitable for
/// `nix build --out-link` or `nix-store --add-root`.
pub fn allocate_link_path(runtime_dir: &Path) -> PathBuf {
    let seq = GCROOT_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    runtime_dir.join(format!("gcroot-{pid}-{seq}"))
}

/// Removes leftover `gcroot-<pid>-*` symlinks from `runtime_dir` whose owning PID is no longer
/// alive. Safe to invoke after acquiring `RunLock`; never removes symlinks owned by the current
/// process, symlinks owned by another live process, regular files, or unrelated entries.
pub fn sweep_stale_gcroots(runtime_dir: &Path) -> usize {
    sweep_stale_gcroots_with(runtime_dir, std::process::id(), is_process_alive)
}

fn sweep_stale_gcroots_with<F>(runtime_dir: &Path, current_pid: u32, is_alive: F) -> usize
where
    F: Fn(u32) -> bool,
{
    let Ok(entries) = std::fs::read_dir(runtime_dir) else {
        return 0;
    };

    let mut removed = 0usize;
    for entry in entries.flatten() {
        let is_symlink = entry.file_type().is_ok_and(|ft| ft.is_symlink());
        if !is_symlink {
            continue;
        }
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(owner_pid) = parse_gcroot_owner_pid(name) else {
            continue;
        };
        if owner_pid == current_pid || is_alive(owner_pid) {
            continue;
        }
        if std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

fn parse_gcroot_owner_pid(file_name: &str) -> Option<u32> {
    let rest = file_name.strip_prefix("gcroot-")?;
    let (pid_str, suffix) = rest.split_once('-')?;
    if suffix.is_empty() {
        return None;
    }
    let pid = pid_str.parse::<u32>().ok()?;
    (pid > 0).then_some(pid)
}

#[cfg(unix)]
fn is_process_alive(pid: u32) -> bool {
    let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if raw_pid <= 0 {
        return false;
    }
    // SAFETY: `raw_pid` was verified `> 0` above; signal `0` only probes process existence
    // without delivering a signal or touching Rust memory.
    let rc = unsafe { libc::kill(raw_pid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(not(unix))]
fn is_process_alive(_pid: u32) -> bool {
    false
}

/// Reads output symlinks created by `nix build --out-link <link_path>` (single-output `<link>`
/// and multi-output `<link>-<output>` siblings).
pub fn read_out_link_outputs(link_path: &Path) -> BTreeMap<String, StorePath> {
    let mut outputs = BTreeMap::new();

    if let Ok(target) = std::fs::read_link(link_path) {
        outputs.insert(
            "out".to_owned(),
            StorePath(target.to_string_lossy().into_owned()),
        );
    }

    if let (Some(parent), Some(base_name)) = (
        link_path.parent(),
        link_path.file_name().and_then(|n| n.to_str()),
    ) {
        let sibling_prefix = format!("{base_name}-");
        if let Ok(entries) = std::fs::read_dir(parent) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && let Some(suffix) = name.strip_prefix(&sibling_prefix)
                    && !suffix.is_empty()
                    && let Ok(target) = std::fs::read_link(entry.path())
                {
                    outputs.insert(
                        suffix.to_owned(),
                        StorePath(target.to_string_lossy().into_owned()),
                    );
                }
            }
        }
    }

    outputs
}

/// RAII indirect GC root symlink (`<runtime_dir>/gcroot-<pid>-<seq>`).
///
/// Must stay alive until *after* system profile update and activation succeed so concurrent
/// `nix-collect-garbage` cannot reap the realized closure before activation completes.
#[derive(Debug)]
pub struct GcRootGuard {
    link_path: PathBuf,
    released: bool,
}

impl GcRootGuard {
    /// Pins an already-realized non-`.drv` `StorePath` via
    /// `nix-store --max-jobs 0 --option builders "" --option substitute false --add-root <link> --indirect -r <store_path>`.
    pub async fn pin_store_path(
        nix_store_bin: impl AsRef<Path>,
        runtime_dir: &Path,
        store_path: &StorePath,
    ) -> Result<Self, GcRootError> {
        let target = store_path.as_str().trim();
        if !is_valid_nix_store_path(target) {
            return Err(GcRootError::InvalidTarget(store_path.as_str().to_owned()));
        }

        std::fs::create_dir_all(runtime_dir).map_err(|source| GcRootError::Io {
            path: runtime_dir.to_path_buf(),
            source,
        })?;

        let link_path = allocate_link_path(runtime_dir);
        let nix_store_bin = nix_store_bin.as_ref();

        // Suppress builds, remote builders, and substitution so `-r` only validates local store
        // presence and registers the indirect GC root.
        let mut cmd = Command::new(nix_store_bin);
        apply_env_sanitized_nix_config(&mut cmd);
        let output = cmd
            .args([
                "--max-jobs",
                "0",
                "--option",
                "builders",
                "",
                "--option",
                "substitute",
                "false",
                "--add-root",
            ])
            .arg(&link_path)
            .args(["--indirect", "-r", target])
            .output()
            .await
            .map_err(|source| GcRootError::Spawn {
                program: nix_store_bin.to_path_buf(),
                target: target.to_owned(),
                source,
            })?;

        if !output.status.success() {
            let _ = cleanup_link_and_siblings(&link_path);
            let code = output.status.code().unwrap_or(1);
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            return Err(GcRootError::CommandFailed {
                target: target.to_owned(),
                code,
                stderr,
            });
        }

        Ok(Self {
            link_path,
            released: false,
        })
    }

    /// Adopts an already-created indirect root symlink prefix (e.g. from `nix build --out-link`),
    /// ensuring both `<link>` and any `<link>-<output>` multi-output symlinks are removed on
    /// `release()` or `Drop`.
    pub fn from_existing_link(link_path: PathBuf) -> Self {
        Self {
            link_path,
            released: false,
        }
    }

    pub fn link_path(&self) -> &Path {
        &self.link_path
    }

    pub fn resolved_outputs(&self) -> BTreeMap<String, StorePath> {
        read_out_link_outputs(&self.link_path)
    }

    pub fn resolved_store_path(&self) -> Option<StorePath> {
        if let Ok(path) = std::fs::read_link(&self.link_path) {
            return Some(StorePath(path.to_string_lossy().into_owned()));
        }
        self.resolved_outputs().into_values().next()
    }

    /// Disarms automatic cleanup on drop and returns the link prefix path so ownership can be
    /// handed off to a longer-lived `GcRootGuard` without removing the symlink.
    pub fn disarm(mut self) -> PathBuf {
        self.released = true;
        std::mem::take(&mut self.link_path)
    }

    pub fn release(mut self) -> Result<(), std::io::Error> {
        self.released = true;
        cleanup_link_and_siblings(&self.link_path)
    }
}

impl Drop for GcRootGuard {
    fn drop(&mut self) {
        if !self.released {
            let _ = cleanup_link_and_siblings(&self.link_path);
            self.released = true;
        }
    }
}

fn cleanup_link_and_siblings(link_path: &Path) -> Result<(), std::io::Error> {
    let mut first_err: Option<std::io::Error> = None;

    if let Err(err) = std::fs::remove_file(link_path)
        && err.kind() != ErrorKind::NotFound
    {
        first_err = Some(err);
    }

    // Multi-output builds create `<link>-dev`, `<link>-bin`, or `<link>-2` alongside `<link>`.
    if let (Some(parent), Some(base_name)) = (
        link_path.parent(),
        link_path.file_name().and_then(|n| n.to_str()),
    ) {
        let sibling_prefix = format!("{base_name}-");
        if let Ok(entries) = std::fs::read_dir(parent) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && name.starts_with(&sibling_prefix)
                    && let Err(err) = std::fs::remove_file(entry.path())
                    && err.kind() != ErrorKind::NotFound
                    && first_err.is_none()
                {
                    first_err = Some(err);
                }
            }
        }
    }

    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn from_existing_link_reads_and_cleans_single_and_multi_output_symlinks() {
        let dir = TempDir::new().unwrap();
        let link1 = allocate_link_path(dir.path());
        let dev_sibling = PathBuf::from(format!("{}-dev", link1.display()));
        let other_link = allocate_link_path(dir.path());

        symlink(
            "/nix/store/11111111111111111111111111111111-pkg-out",
            &link1,
        )
        .unwrap();
        symlink(
            "/nix/store/22222222222222222222222222222222-pkg-dev",
            &dev_sibling,
        )
        .unwrap();
        symlink(
            "/nix/store/33333333333333333333333333333333-other-out",
            &other_link,
        )
        .unwrap();

        {
            let guard = GcRootGuard::from_existing_link(link1.clone());
            let outputs = guard.resolved_outputs();
            assert_eq!(outputs.len(), 2);
            assert_eq!(
                outputs["out"],
                StorePath::from("/nix/store/11111111111111111111111111111111-pkg-out")
            );
            assert_eq!(
                outputs["dev"],
                StorePath::from("/nix/store/22222222222222222222222222222222-pkg-dev")
            );
            assert_eq!(
                guard.resolved_store_path(),
                Some(StorePath::from(
                    "/nix/store/11111111111111111111111111111111-pkg-out"
                ))
            );
        }

        assert!(std::fs::symlink_metadata(&link1).is_err());
        assert!(std::fs::symlink_metadata(&dev_sibling).is_err());
        assert!(std::fs::symlink_metadata(&other_link).is_ok());

        let guard2 = GcRootGuard::from_existing_link(other_link.clone());
        guard2.release().unwrap();
        assert!(std::fs::symlink_metadata(&other_link).is_err());
    }

    #[tokio::test]
    async fn pin_store_path_rejects_drv_and_invalid_targets() {
        let dir = TempDir::new().unwrap();
        let err = GcRootGuard::pin_store_path(
            "nix-store",
            dir.path(),
            &StorePath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo.drv"),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, GcRootError::InvalidTarget(_)));

        let err2 =
            GcRootGuard::pin_store_path("nix-store", dir.path(), &StorePath::from("-bad-flag"))
                .await
                .unwrap_err();
        assert!(matches!(err2, GcRootError::InvalidTarget(_)));

        let err3 = GcRootGuard::pin_store_path(
            "nix-store",
            dir.path(),
            &StorePath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo/../bar"),
        )
        .await
        .unwrap_err();
        assert!(matches!(err3, GcRootError::InvalidTarget(_)));
    }

    #[test]
    fn sweep_stale_gcroots_removes_only_dead_pid_symlinks_and_preserves_live_and_non_symlinks() {
        let dir = TempDir::new().unwrap();
        let current_pid = 4242u32;
        let live_other_pid = 5151u32;
        let dead_pid = 9001u32;

        let dead_main = dir.path().join(format!("gcroot-{dead_pid}-0"));
        let dead_multi = dir.path().join(format!("gcroot-{dead_pid}-0-dev"));
        let self_link = dir.path().join(format!("gcroot-{current_pid}-1"));
        let live_link = dir.path().join(format!("gcroot-{live_other_pid}-2"));
        let regular_file = dir.path().join(format!("gcroot-{dead_pid}-regular"));
        let unrelated_link = dir.path().join("other-link");
        let malformed_link = dir.path().join("gcroot-0-1");

        symlink(
            "/nix/store/11111111111111111111111111111111-dead-out",
            &dead_main,
        )
        .unwrap();
        symlink(
            "/nix/store/22222222222222222222222222222222-dead-dev",
            &dead_multi,
        )
        .unwrap();
        symlink(
            "/nix/store/33333333333333333333333333333333-self-out",
            &self_link,
        )
        .unwrap();
        symlink(
            "/nix/store/44444444444444444444444444444444-live-out",
            &live_link,
        )
        .unwrap();
        std::fs::write(&regular_file, "keep me").unwrap();
        symlink(
            "/nix/store/55555555555555555555555555555555-unrelated",
            &unrelated_link,
        )
        .unwrap();
        symlink(
            "/nix/store/66666666666666666666666666666666-zero-pid",
            &malformed_link,
        )
        .unwrap();

        let removed =
            sweep_stale_gcroots_with(dir.path(), current_pid, |pid| pid == live_other_pid);
        assert_eq!(removed, 2);

        assert!(std::fs::symlink_metadata(&dead_main).is_err());
        assert!(std::fs::symlink_metadata(&dead_multi).is_err());
        assert!(std::fs::symlink_metadata(&self_link).is_ok());
        assert!(std::fs::symlink_metadata(&live_link).is_ok());
        assert!(std::fs::symlink_metadata(&regular_file).is_ok());
        assert!(std::fs::symlink_metadata(&unrelated_link).is_ok());
        assert!(std::fs::symlink_metadata(&malformed_link).is_ok());
    }

    #[test]
    fn sweep_stale_gcroots_handles_missing_dir_and_real_exited_pid() {
        let dir = TempDir::new().unwrap();
        assert_eq!(sweep_stale_gcroots(&dir.path().join("does-not-exist")), 0);

        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let dead_pid = child.id();
        assert!(child.wait().unwrap().success());

        let stale_link = dir.path().join(format!("gcroot-{dead_pid}-0"));
        let current_link = allocate_link_path(dir.path());
        symlink(
            "/nix/store/11111111111111111111111111111111-stale",
            &stale_link,
        )
        .unwrap();
        symlink(
            "/nix/store/22222222222222222222222222222222-active",
            &current_link,
        )
        .unwrap();

        assert_eq!(sweep_stale_gcroots(dir.path()), 1);
        assert!(std::fs::symlink_metadata(&stale_link).is_err());
        assert!(std::fs::symlink_metadata(&current_link).is_ok());
    }

    #[test]
    fn default_gcroot_dir_colocates_under_state_dir_and_disarm_preserves_siblings() {
        let dir = TempDir::new().unwrap();
        let gcroot_dir = default_gcroot_dir(dir.path());
        assert_eq!(gcroot_dir, dir.path().join("gcroots"));
        std::fs::create_dir_all(&gcroot_dir).unwrap();

        let link = allocate_link_path(&gcroot_dir);
        let sib1 = PathBuf::from(format!("{}-1", link.display()));
        let sib2 = PathBuf::from(format!("{}-2", link.display()));
        symlink("/nix/store/11111111111111111111111111111111-p0", &link).unwrap();
        symlink("/nix/store/22222222222222222222222222222222-p1", &sib1).unwrap();
        symlink("/nix/store/33333333333333333333333333333333-p2", &sib2).unwrap();

        let handed_off = GcRootGuard::from_existing_link(link.clone()).disarm();
        assert_eq!(handed_off, link);
        assert!(std::fs::symlink_metadata(&link).is_ok());
        assert!(std::fs::symlink_metadata(&sib1).is_ok());
        assert!(std::fs::symlink_metadata(&sib2).is_ok());

        // Re-arming and dropping removes both `<link>` and all multi-path `-1`, `-2` siblings.
        drop(GcRootGuard::from_existing_link(handed_off));
        assert!(std::fs::symlink_metadata(&link).is_err());
        assert!(std::fs::symlink_metadata(&sib1).is_err());
        assert!(std::fs::symlink_metadata(&sib2).is_err());

        // Prefetch sibling filenames (`gcroot-<dead_pid>-<seq>-199`) parse owner PID cleanly.
        assert_eq!(parse_gcroot_owner_pid("gcroot-4242-0-199"), Some(4242));
    }
}
