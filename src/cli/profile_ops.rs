use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, bail};

use super::args::CommonPaths;

pub(crate) fn cmd_profile_rebuild(
    _pkg_key: Option<String>,
    _state_db: Option<PathBuf>,
) -> Result<ExitCode> {
    bail!("`nix-pacer profile rebuild` is not yet implemented")
}

pub(crate) fn cmd_profile_seed(
    _paths: Vec<PathBuf>,
    _dry_run: bool,
    _common: CommonPaths,
) -> Result<ExitCode> {
    bail!("`nix-pacer profile seed` is not yet implemented")
}
