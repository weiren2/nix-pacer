//! Shared fixtures and helpers for the subprocess integration tests.

use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};

pub(crate) fn fake_nix_fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("fake-nix.sh")
}

/// Creates a per-test executable wrapper setting environment variables before `exec`ing
/// `fake-nix.sh`, keeping parallel tests isolated without mutating process-global env vars.
///
/// Writes and `chmod`s the script inside a short-lived child `/bin/sh` so the multi-threaded test
/// process never holds an `O_WRONLY` file descriptor on the wrapper's inode (preventing Linux
/// `ETXTBSY` races when sibling test threads `fork`/`exec` concurrently).
pub(crate) fn write_fake_nix_wrapper(
    dir: &Path,
    name: &str,
    env_vars: &[(&str, String)],
) -> PathBuf {
    let wrapper = dir.join(name);
    let mut script = String::from("#!/bin/sh\nset -eu\n");
    for (k, v) in env_vars {
        let escaped = v.replace('\'', "'\"'\"'");
        script.push_str(&format!("export {k}='{escaped}'\n"));
    }
    let fixture = fake_nix_fixture();
    let fixture_escaped = fixture.to_string_lossy().replace('\'', "'\"'\"'");
    script.push_str(&format!("exec /bin/sh '{fixture_escaped}' \"$@\"\n"));

    let status = StdCommand::new("/bin/sh")
        .args([
            "-c",
            "printf '%s' \"$WRAPPER_CONTENT\" > \"$1\" && chmod 0755 \"$1\"",
            "sh",
            wrapper.to_str().expect("wrapper path is valid UTF-8"),
        ])
        .env("WRAPPER_CONTENT", &script)
        .stdin(Stdio::null())
        .status()
        .expect("failed to spawn /bin/sh to write fake-nix wrapper");
    assert!(
        status.success(),
        "failed to write fake-nix wrapper {}",
        wrapper.display()
    );
    wrapper
}

pub(crate) struct ChildKillGuard(Option<Child>);

impl ChildKillGuard {
    pub(crate) fn new(child: Child) -> Self {
        Self(Some(child))
    }

    pub(crate) fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("child still owned")
    }
}

impl Drop for ChildKillGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub(crate) fn process_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: `pid` was verified `> 0` above; signal `0` only probes process existence
    // without delivering a signal or touching Rust memory.
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

pub(crate) fn parse_logged_arg_invocations(path: &Path) -> Vec<Vec<String>> {
    let raw = std::fs::read_to_string(path).unwrap();
    let mut invocations = Vec::new();
    let mut current = Vec::new();
    for line in raw.lines() {
        if line == "===END===" {
            invocations.push(std::mem::take(&mut current));
        } else if let Some(inner) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            current.push(inner.to_owned());
        }
    }
    invocations
}
