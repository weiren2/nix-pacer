use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail};

use crate::cli::resolve_db_and_state_dir;
use crate::store::{FailedSampleRecord, Store};
use crate::types::OomAttributionSource;

use super::args::LogsArgs;

const DEFAULT_LOGS_LIMIT: usize = 200;

pub(crate) fn cmd_logs(args: LogsArgs) -> Result<ExitCode> {
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    render_logs(&args, &mut out)
}

fn render_logs(args: &LogsArgs, out: &mut dyn Write) -> Result<ExitCode> {
    let (db_path, state_dir) = resolve_db_and_state_dir(args.state_db.as_deref());
    let logs_dir = state_dir.join("logs");
    let store = Store::open_read_only(&db_path)?;

    let selected_run_id = if args.all {
        None
    } else if let Some(id) = args.run_id {
        if let Some(ref db) = store
            && db.get_run(id)?.is_none()
            && find_fallback_logs(&logs_dir, Some(id), args.target.as_deref())?.is_empty()
        {
            bail!("run #{id} not found in {}", db_path.display());
        }
        Some(id)
    } else {
        match store.as_ref().map(Store::get_latest_run).transpose()? {
            Some(Some(run)) => Some(run.run_id),
            Some(None) | None => None,
        }
    };

    let records = match store.as_ref() {
        Some(db) => {
            db.list_failed_samples(selected_run_id, args.target.as_deref(), DEFAULT_LOGS_LIMIT)?
        }
        None => Vec::new(),
    };

    if !records.is_empty() {
        for (idx, rec) in records.iter().enumerate() {
            if idx > 0 {
                writeln!(out)?;
            }
            print_failed_record(rec, &logs_dir, args.tail, out)?;
        }
        return Ok(ExitCode::SUCCESS);
    }

    let fallback_files = find_fallback_logs(&logs_dir, selected_run_id, args.target.as_deref())?;
    if !fallback_files.is_empty() {
        for (idx, path) in fallback_files.iter().enumerate() {
            if idx > 0 {
                writeln!(out)?;
            }
            print_fallback_log(path, args.tail, out)?;
        }
        return Ok(ExitCode::SUCCESS);
    }

    print_empty_message(selected_run_id, args, out)?;
    Ok(ExitCode::SUCCESS)
}

fn print_failed_record(
    rec: &FailedSampleRecord,
    logs_dir: &Path,
    tail: Option<usize>,
    out: &mut dyn Write,
) -> Result<()> {
    let run_label = rec
        .run_id
        .map_or_else(|| "-".to_owned(), |id| format!("#{id}"));
    let class_label = rec
        .failure_class
        .map_or_else(|| "unknown".to_owned(), |c| c.to_string());
    let phase_label = rec.failed_phase.as_deref().unwrap_or("-");
    let oom_part = if rec.oom_source != OomAttributionSource::None {
        format!(" | oom={}", rec.oom_source)
    } else {
        String::new()
    };

    writeln!(
        out,
        "=== run {run_label} | {} | attempt {} ({}c) | class={class_label} | phase={phase_label} | exit={}{oom_part} ===",
        rec.pkg_key, rec.attempt, rec.assigned_cores, rec.exit_code,
    )?;
    writeln!(out, "drv : {}", rec.drv_path)?;

    if let Some(path) = resolve_record_log_path(rec, logs_dir) {
        writeln!(out, "log : {}", path.display())?;
        match std::fs::read(&path) {
            Ok(bytes) => {
                let text = String::from_utf8_lossy(&bytes);
                write_log_contents(&text, tail, out)?;
            }
            Err(err) => {
                writeln!(out, "warn: failed to read log file ({err})")?;
                writeln!(out, "hint: nix log {}", rec.drv_path)?;
            }
        }
    } else {
        match &rec.log_path {
            Some(recorded) => {
                writeln!(out, "log : {recorded} (missing or pruned on disk)")?;
            }
            None => {
                writeln!(out, "log : (not saved on disk)")?;
            }
        }
        writeln!(out, "hint: nix log {}", rec.drv_path)?;
    }
    Ok(())
}

fn resolve_record_log_path(rec: &FailedSampleRecord, logs_dir: &Path) -> Option<PathBuf> {
    if let Some(raw) = &rec.log_path {
        let recorded = PathBuf::from(raw);
        if recorded.is_file() {
            return Some(recorded);
        }
        if let Some(name) = recorded.file_name() {
            let candidate = logs_dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }

    if !logs_dir.is_dir() {
        return None;
    }
    let run_id = rec.run_id?;
    let hash = rec.drv_path.hash_part()?;
    let hash8 = &hash[..8.min(hash.len())];
    let prefix = format!("run-{run_id}-");
    let suffix = format!("-{hash8}-a{}.log", rec.attempt);

    let entries = std::fs::read_dir(logs_dir).ok()?;
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&prefix) && name.ends_with(&suffix) {
            return Some(entry.path());
        }
    }
    None
}

fn find_fallback_logs(
    logs_dir: &Path,
    selected_run_id: Option<i64>,
    target: Option<&str>,
) -> Result<Vec<PathBuf>> {
    if !logs_dir.is_dir() {
        return Ok(Vec::new());
    }
    let needle = match target {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            Some(trimmed)
        }
        None => None,
    };
    let run_prefix = selected_run_id.map(|id| format!("run-{id}-"));

    let mut matched: Vec<(u128, String, PathBuf)> = Vec::new();
    let mut seen_names = BTreeSet::new();
    let entries = std::fs::read_dir(logs_dir)
        .with_context(|| format!("failed to read logs directory {}", logs_dir.display()))?;
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("log") {
            continue;
        }
        let file_name = entry.file_name().to_string_lossy().into_owned();
        if let Some(ref prefix) = run_prefix
            && !file_name.starts_with(prefix)
        {
            continue;
        }
        if let Some(n) = needle
            && !file_name.contains(n)
        {
            continue;
        }
        if !seen_names.insert(file_name.clone()) {
            continue;
        }
        let mtime_nanos = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos());
        matched.push((mtime_nanos, file_name, path));
    }

    matched.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    matched.truncate(DEFAULT_LOGS_LIMIT);
    Ok(matched.into_iter().map(|(_, _, p)| p).collect())
}

fn print_fallback_log(path: &Path, tail: Option<usize>, out: &mut dyn Write) -> Result<()> {
    let name = path.file_name().map_or_else(
        || path.display().to_string(),
        |n| n.to_string_lossy().into_owned(),
    );
    writeln!(out, "=== log file: {name} ===")?;
    writeln!(out, "log : {}", path.display())?;
    let bytes =
        std::fs::read(path).with_context(|| format!("failed to read log {}", path.display()))?;
    let text = String::from_utf8_lossy(&bytes);
    write_log_contents(&text, tail, out)?;
    Ok(())
}

fn write_log_contents(text: &str, tail: Option<usize>, out: &mut dyn Write) -> Result<()> {
    let lines: Vec<&str> = text.lines().collect();
    match tail {
        Some(0) => Ok(()),
        Some(n) => {
            let start = lines.len().saturating_sub(n);
            if start > 0 {
                writeln!(out, "--- showing last {n} of {} line(s) ---", lines.len())?;
            }
            for line in &lines[start..] {
                writeln!(out, "{line}")?;
            }
            Ok(())
        }
        None => {
            for line in lines {
                writeln!(out, "{line}")?;
            }
            Ok(())
        }
    }
}

fn print_empty_message(
    selected_run_id: Option<i64>,
    args: &LogsArgs,
    out: &mut dyn Write,
) -> Result<()> {
    let target_desc = args
        .target
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match (selected_run_id, target_desc) {
        (Some(id), Some(t)) => {
            writeln!(
                out,
                "No failed build logs found for run #{id} matching {t:?}."
            )?;
        }
        (Some(id), None) => {
            if !args.all && args.run_id.is_none() {
                writeln!(
                    out,
                    "No failed build logs found for latest run #{id} (use --all to search earlier runs)."
                )?;
            } else {
                writeln!(out, "No failed build logs found for run #{id}.")?;
            }
        }
        (None, Some(t)) => {
            writeln!(out, "No failed build logs found matching {t:?}.")?;
        }
        (None, None) => {
            writeln!(out, "No failed build logs found.")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::types::{
        ActivateAction, AttributionSource, BuildSample, DrvPath, FailureClass, ModeSource,
        OomAttributionSource, PkgKey, PressureBand, RunOutcome, ScheduleMode,
        TelemetryCompleteness,
    };

    fn make_failed_sample(
        run_id: i64,
        pkg: &str,
        drv: &str,
        log_path: Option<&Path>,
        finished_at: i64,
    ) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: DrvPath::from(drv),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 8,
            concurrent_jobs_max: 1,
            wall_sec: 12.0,
            phase_durations_json: "{}".to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: None,
            cpu_sys_sec: None,
            build_phase_cpu_sec: None,
            peak_active_cores: None,
            peak_total_mem_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_swap_bytes: None,
            peak_pids: None,
            io_read_bytes: None,
            io_write_bytes: None,
            attribution_source: AttributionSource::LogOnly,
            telemetry_completeness: TelemetryCompleteness::LogOnly,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 2,
            succeeded: false,
            failure_class: Some(FailureClass::DeterministicCompile),
            failed_phase: Some("buildPhase".into()),
            log_path: log_path.map(|p| p.to_string_lossy().into_owned()),
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            host_mem_total_bytes: None,
            host_threads: None,
            started_ms: finished_at * 1000,
            finished_ms: finished_at * 1000 + 12_000,
            finished_at,
        }
    }

    fn base_args(db_path: &Path) -> LogsArgs {
        LogsArgs {
            target: None,
            run_id: None,
            latest: false,
            all: false,
            tail: None,
            state_db: Some(db_path.to_path_buf()),
        }
    }

    #[test]
    fn logs_reads_latest_run_supports_tail_and_run_and_all_filters() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let logs_dir = dir.path().join("logs");
        std::fs::create_dir_all(&logs_dir).unwrap();

        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store
            .finish_run(run1, RunOutcome::PartialFailed, 1050)
            .unwrap();
        let run2 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 2000)
            .unwrap();
        store
            .finish_run(run2, RunOutcome::PartialFailed, 2050)
            .unwrap();

        let log1 = logs_dir.join("run-1-alpha-aaaaaaaa-a1.log");
        std::fs::write(&log1, "alpha line 1\nalpha line 2\n").unwrap();
        let log2 = logs_dir.join("run-2-beta-bbbbbbbb-a1.log");
        std::fs::write(
            &log2,
            "beta line 1\nbeta line 2\nbeta line 3\nbeta line 4\n",
        )
        .unwrap();

        store
            .insert_build_sample(&make_failed_sample(
                run1,
                "alpha",
                "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-alpha-1.0.drv",
                Some(&log1),
                1020,
            ))
            .unwrap();
        store
            .insert_build_sample(&make_failed_sample(
                run2,
                "beta",
                "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-beta-1.0.drv",
                Some(&log2),
                2020,
            ))
            .unwrap();
        drop(store);

        // Default selects latest run (run 2) and respects --tail.
        let mut latest_args = base_args(&db_path);
        latest_args.tail = Some(2);
        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&latest_args, &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run #2 | beta | attempt 1 (8c) | class=deterministic_compile | phase=buildPhase | exit=2"));
        assert!(!out.contains("alpha line"));
        assert!(!out.contains("beta line 2"));
        assert!(out.contains("showing last 2 of 4 line(s)"));
        assert!(out.contains("beta line 3"));
        assert!(out.contains("beta line 4"));

        // --run 1 selects run 1.
        let mut run1_args = base_args(&db_path);
        run1_args.run_id = Some(run1);
        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&run1_args, &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run #1 | alpha"));
        assert!(out.contains("alpha line 1"));
        assert!(!out.contains("beta line"));

        // --all searches across all runs.
        let mut all_args = base_args(&db_path);
        all_args.all = true;
        let mut buf = Vec::new();
        assert_eq!(render_logs(&all_args, &mut buf).unwrap(), ExitCode::SUCCESS);
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run #1 | alpha"));
        assert!(out.contains("run #2 | beta"));

        // --target filters by pkg_key/drv/filename substring.
        let mut target_args = base_args(&db_path);
        target_args.all = true;
        target_args.target = Some("aaaaaaaa".into());
        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&target_args, &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run #1 | alpha"));
        assert!(!out.contains("run #2 | beta"));

        // Unknown --run returns a clear error.
        let mut bogus_run = base_args(&db_path);
        bogus_run.run_id = Some(999);
        assert!(render_logs(&bogus_run, &mut Vec::new()).is_err());
    }

    #[test]
    fn logs_handles_missing_log_file_with_nix_log_hint_and_fallback_dir_scan() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let logs_dir = dir.path().join("logs");
        std::fs::create_dir_all(&logs_dir).unwrap();

        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let run1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        let missing_drv = "/nix/store/cccccccccccccccccccccccccccccccc-pruned-1.0.drv";
        let missing_path = logs_dir.join("run-1-pruned-cccccccc-a1.log");
        store
            .insert_build_sample(&make_failed_sample(
                run1,
                "pruned",
                missing_drv,
                Some(&missing_path),
                1020,
            ))
            .unwrap();
        drop(store);

        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&base_args(&db_path), &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("missing or pruned on disk"));
        assert!(out.contains(&format!("nix log {missing_drv}")));

        // Fallback search when DB does not exist yet: scans `<state_dir>/logs/`.
        let fallback_dir = TempDir::new().unwrap();
        let missing_db = fallback_dir.path().join("state.db");
        let fb_logs_dir = fallback_dir.path().join("logs");
        std::fs::create_dir_all(&fb_logs_dir).unwrap();
        std::fs::write(
            fb_logs_dir.join("run-9-chromium-12345678-a1.log"),
            "fatal: out of memory\n",
        )
        .unwrap();

        let mut fb_args = base_args(&missing_db);
        fb_args.target = Some("chromium-12345678".into());
        let mut buf = Vec::new();
        assert_eq!(render_logs(&fb_args, &mut buf).unwrap(), ExitCode::SUCCESS);
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run-9-chromium-12345678-a1.log"));
        assert!(out.contains("fatal: out of memory"));

        // Fallback search when DB has `log_path = None` but `<state_dir>/logs/` has matching file.
        let dir2 = TempDir::new().unwrap();
        let db2 = dir2.path().join("state.db");
        let logs2 = dir2.path().join("logs");
        std::fs::create_dir_all(&logs2).unwrap();
        let store2 = Store::open(&db2).unwrap();
        let top2 = DrvPath::from("/nix/store/00000000000000000000000000000000-top.drv");
        let r1 = store2
            .create_run(".#host", None, ActivateAction::Build, &top2, 1000)
            .unwrap();
        store2
            .insert_build_sample(&make_failed_sample(
                r1,
                "firefox",
                "/nix/store/dddddddddddddddddddddddddddddddd-firefox-1.0.drv",
                None,
                1020,
            ))
            .unwrap();
        drop(store2);
        std::fs::write(
            logs2.join("run-1-firefox-dddddddd-a1.log"),
            "error: linker failed\n",
        )
        .unwrap();
        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&base_args(&db2), &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("run-1-firefox-dddddddd-a1.log"));
        assert!(out.contains("error: linker failed"));

        // Informative exit when nothing matches.
        let mut none_args = base_args(&missing_db);
        none_args.target = Some("nonexistent".into());
        let mut buf = Vec::new();
        assert_eq!(
            render_logs(&none_args, &mut buf).unwrap(),
            ExitCode::SUCCESS
        );
        let out = String::from_utf8(buf).unwrap();
        assert!(out.contains("No failed build logs found"));
    }
}
