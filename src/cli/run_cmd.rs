use std::process::ExitCode;

use anyhow::{Result, bail};

use super::args::RunCommands;

pub(crate) fn cmd_run(command: RunCommands) -> Result<ExitCode> {
    match command {
        RunCommands::Diff(_) => bail!("`nix-pacer run diff` is not yet implemented"),
    }
}
