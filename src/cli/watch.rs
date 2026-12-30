use std::process::ExitCode;

use anyhow::{Result, bail};

use super::args::WatchArgs;

pub(crate) async fn cmd_watch(_args: WatchArgs) -> Result<ExitCode> {
    bail!("`nix-pacer watch` is not yet implemented")
}
