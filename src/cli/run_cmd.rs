use std::process::ExitCode;

use anyhow::{Result, bail};

use crate::profiler::run_diff::{compute_run_diff, format_run_diff_human, format_run_diff_json};
use crate::store::Store;

use super::args::{RunCommands, RunDiffArgs};
use super::resolve_db_and_state_dir;

pub(crate) fn cmd_run(command: RunCommands) -> Result<ExitCode> {
    match command {
        RunCommands::Diff(args) => cmd_run_diff(args),
    }
}

fn cmd_run_diff(args: RunDiffArgs) -> Result<ExitCode> {
    let (db_path, state_dir) = resolve_db_and_state_dir(args.state_db.as_deref());
    let Some(store) = Store::open_read_only(&db_path)? else {
        bail!(
            "state database {} does not exist yet; run a build first",
            db_path.display()
        );
    };

    let target_b = if args.latest { None } else { args.run_b };
    let report = compute_run_diff(&store, Some(&state_dir), args.run_a, target_b, args.top)?;
    if args.json {
        println!("{}", format_run_diff_json(&report)?);
    } else {
        print!("{}", format_run_diff_human(&report));
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use crate::types::{ActivateAction, DrvPath, RunOutcome};

    use super::*;

    #[test]
    fn cmd_run_diff_errors_cleanly_when_db_missing_or_run_missing() {
        let dir = TempDir::new().unwrap();
        let missing_db = dir.path().join("missing.db");

        let err = cmd_run(RunCommands::Diff(RunDiffArgs {
            run_a: 1,
            run_b: Some(2),
            latest: false,
            top: 15,
            json: false,
            state_db: Some(missing_db.clone()),
        }))
        .unwrap_err();
        assert!(err.to_string().contains("does not exist yet"));

        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");
        let r1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store.finish_run(r1, RunOutcome::Succeeded, 1050).unwrap();
        let r2 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 2000)
            .unwrap();
        store.finish_run(r2, RunOutcome::Succeeded, 2040).unwrap();
        drop(store);

        let code = cmd_run(RunCommands::Diff(RunDiffArgs {
            run_a: r1,
            run_b: None,
            latest: true,
            top: 5,
            json: true,
            state_db: Some(db_path),
        }))
        .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
    }
}
