use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::process::Command;

use crate::nix::cli::apply_env_sanitized_nix_config;
use crate::store::db::default_state_dir;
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

pub fn default_runtime_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("pacer");
    }
    default_state_dir().join("gcroots")
}

/// Allocates a collision-free symlink path (`<runtime_dir>/gcroot-<pid>-<seq>`) suitable for
/// `nix build --out-link` or `nix-store --add-root`.
pub fn allocate_link_path(runtime_dir: &Path) -> PathBuf {
    let seq = GCROOT_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    runtime_dir.join(format!("gcroot-{pid}-{seq}"))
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
        if !is_valid_realized_store_path(target) {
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
                "extra-builders",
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

fn is_valid_realized_store_path(target: &str) -> bool {
    target.starts_with("/nix/store/")
        && target.len() > "/nix/store/".len()
        && !target.ends_with(".drv")
        && !target.chars().any(|c| c.is_whitespace() || c.is_control())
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
    }
}
