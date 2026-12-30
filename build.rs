#[path = "src/cli/def.rs"]
mod cli_def;

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

use clap::CommandFactory as _;
use clap_complete::{Shell, generate_to};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/cli/def.rs");
    println!("cargo:rerun-if-env-changed=NIX_PACER_GIT_REV");
    println!("cargo:rerun-if-env-changed=NIX_PACER_GIT_BRANCH");
    println!("cargo:rerun-if-env-changed=NIX_PACER_BUILD_SOURCE");
    println!("cargo:rerun-if-env-changed=NIX_PACER_GEN_DIR");

    let pkg_version = env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.0.0".to_owned());
    let (resolved_rev, formatted_version) = resolve_version(&pkg_version);

    println!("cargo:rustc-env=NIX_PACER_GIT_REV={resolved_rev}");
    println!("cargo:rustc-env=NIX_PACER_VERSION={formatted_version}");

    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR must be set by Cargo"));
    generate_packaging_assets(&out_dir)
        .expect("failed to generate shell completions and man pages");

    if let Some(gen_dir) = non_empty_path_env("NIX_PACER_GEN_DIR") {
        copy_packaging_assets(&out_dir, &gen_dir)
            .expect("failed to copy generated assets to NIX_PACER_GEN_DIR");
    }
}

fn generate_packaging_assets(out_dir: &Path) -> io::Result<()> {
    let completions_dir = out_dir.join("completions");
    let man_dir = out_dir.join("man");
    recreate_dir(&completions_dir)?;
    recreate_dir(&man_dir)?;

    let mut cmd = cli_def::Cli::command();
    for shell in [Shell::Bash, Shell::Zsh, Shell::Fish] {
        generate_to(shell, &mut cmd, "nix-pacer", &completions_dir)?;
    }

    let source = format!("nix-pacer {}", cli_def::NIX_PACER_VERSION);
    generate_man_pages(cli_def::Cli::command(), &man_dir, &source)?;
    Ok(())
}

fn generate_man_pages(cmd: clap::Command, man_dir: &Path, source: &str) -> io::Result<()> {
    let mut cmd = cmd.disable_help_subcommand(true);
    cmd.build();
    write_man_pages_recursive(&cmd, man_dir, source)
}

fn write_man_pages_recursive(cmd: &clap::Command, man_dir: &Path, source: &str) -> io::Result<()> {
    for sub in cmd
        .get_subcommands()
        .filter(|sub| !sub.is_hide_set() && sub.get_name() != "help")
    {
        write_man_pages_recursive(sub, man_dir, source)?;
    }
    clap_mangen::Man::new(cmd.clone())
        .source(source)
        .generate_to(man_dir)?;
    Ok(())
}

fn copy_packaging_assets(out_dir: &Path, gen_dir: &Path) -> io::Result<()> {
    for subdir in ["completions", "man"] {
        let src_dir = out_dir.join(subdir);
        let dst_dir = gen_dir.join(subdir);
        recreate_dir(&dst_dir)?;
        for entry in fs::read_dir(&src_dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                let dst_file = dst_dir.join(entry.file_name());
                fs::copy(entry.path(), dst_file)?;
            }
        }
    }
    Ok(())
}

fn recreate_dir(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    fs::create_dir_all(dir)
}

fn non_empty_path_env(key: &str) -> Option<PathBuf> {
    let raw = env::var_os(key)?;
    if raw.is_empty() || raw.to_str().is_some_and(|s| s.trim().is_empty()) {
        return None;
    }
    Some(PathBuf::from(raw))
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
