use std::process::ExitCode;

use anyhow::{Result, bail};

use super::args::LogsArgs;

pub(crate) fn cmd_logs(_args: LogsArgs) -> Result<ExitCode> {
    bail!("`nix-pacer logs` is not yet implemented")
}
