use std::env;
use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=NIX_PACER_GIT_REV");
    println!("cargo:rerun-if-env-changed=NIX_PACER_GIT_BRANCH");
    println!("cargo:rerun-if-env-changed=NIX_PACER_BUILD_SOURCE");

    let pkg_version = env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.0.0".to_owned());
    let (resolved_rev, formatted_version) = resolve_version(&pkg_version);

    println!("cargo:rustc-env=NIX_PACER_GIT_REV={resolved_rev}");
    println!("cargo:rustc-env=NIX_PACER_VERSION={formatted_version}");
}

fn resolve_version(pkg_version: &str) -> (String, String) {
    // Tier 1: Explicit environment metadata (for example, pure Nix flake builds).
    if let Some(env_rev) = non_empty_env("NIX_PACER_GIT_REV") {
        let branch = non_empty_env("NIX_PACER_GIT_BRANCH");
        let source = non_empty_env("NIX_PACER_BUILD_SOURCE").unwrap_or_else(|| "env".to_owned());
        let formatted = format_version(pkg_version, &env_rev, branch.as_deref(), &source);
        return (env_rev, formatted);
    }

    // Tier 2: Cargo build inside a local Git checkout or worktree.
    if let Some(short_rev) = run_git(&["rev-parse", "--short=7", "HEAD"]) {
        emit_git_rerun_hints();

        let resolved_rev = if git_worktree_is_dirty() {
            format!("{short_rev}-dirty")
        } else {
            short_rev
        };
        let branch = run_git(&["rev-parse", "--abbrev-ref", "HEAD"]).filter(|name| name != "HEAD");
        let formatted = format_version(pkg_version, &resolved_rev, branch.as_deref(), "cargo");
        return (resolved_rev, formatted);
    }

    // Tier 3: Tarball or non-Git source fallback.
    ("unknown".to_owned(), format!("{pkg_version} (unknown)"))
}

fn format_version(pkg_version: &str, rev: &str, branch: Option<&str>, source: &str) -> String {
    match branch {
        Some(branch_name) => format!("{pkg_version} ({rev} {branch_name}, {source})"),
        None => format!("{pkg_version} ({rev}, {source})"),
    }
}

fn non_empty_env(key: &str) -> Option<String> {
    let raw = env::var(key).ok()?;
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|&c| c != '\r' && c != '\n')
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn run_git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8(output.stdout).ok()?;
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn git_worktree_is_dirty() -> bool {
    Command::new("git")
        .args(["diff-index", "--quiet", "HEAD", "--"])
        .status()
        .is_ok_and(|status| !status.success())
}

fn emit_git_rerun_hints() {
    emit_git_path_if_exists("HEAD");
    emit_git_path_if_exists("index");

    if let Some(symbolic_ref) = run_git(&["symbolic-ref", "-q", "HEAD"])
        && !emit_git_path_if_exists(&symbolic_ref)
    {
        // Packed branch refs live in `packed-refs` until a loose ref file is written.
        emit_git_path_if_exists("packed-refs");
    }
}

fn emit_git_path_if_exists(git_rel_path: &str) -> bool {
    let Some(resolved) = run_git(&["rev-parse", "--git-path", git_rel_path]) else {
        return false;
    };
    if Path::new(&resolved).exists() {
        println!("cargo:rerun-if-changed={resolved}");
        true
    } else {
        false
    }
}
