use std::process::ExitCode;

use anyhow::{Result, bail};

use super::args::ReplayArgs;

pub(crate) async fn cmd_replay(_args: ReplayArgs) -> Result<ExitCode> {
    bail!("`nix-pacer replay` is not yet implemented")
}
