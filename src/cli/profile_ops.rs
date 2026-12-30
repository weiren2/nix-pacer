use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;

use crate::config::policy::{PolicyConfig, PolicyOverrides};
use crate::probe::host_thread_count;
use crate::profiler::bundle::{
    apply_policy_seed_profiles, format_seed_summary, preview_policy_seed_profiles,
    rebuild_pkg_profiles,
};
use crate::store::Store;
use crate::types::{HostCapabilities, PkgKey, unix_now_secs};

use super::args::CommonPaths;
use super::resolve_db_and_state_dir;

pub(crate) fn cmd_profile_rebuild(
    pkg_key: Option<String>,
    state_db: Option<PathBuf>,
) -> Result<ExitCode> {
    let (db_path, _) = resolve_db_and_state_dir(state_db.as_deref());
    if !db_path.exists() {
        if let Some(key) = pkg_key {
            anyhow::bail!("no build samples recorded for package key `{key}`");
        }
        println!(
            "No state database found at {}; nothing to rebuild.",
            db_path.display()
        );
        return Ok(ExitCode::SUCCESS);
    }

    let mut store = Store::open(&db_path)?;
    let target = pkg_key.map(PkgKey);
    let summary = rebuild_pkg_profiles(
        &mut store,
        target.as_ref(),
        host_thread_count(),
        unix_now_secs(),
    )?;

    if let Some(key) = target {
        println!(
            "Rebuilt profile `{key}` (rebuilt={}, skipped_fod={}, skipped_ineligible={}).",
            summary.rebuilt_packages, summary.skipped_fod, summary.skipped_no_eligible_samples,
        );
    } else {
        println!(
            "Profile rebuild complete: rebuilt={} skipped_fod={} skipped_ineligible={}.",
            summary.rebuilt_packages, summary.skipped_fod, summary.skipped_no_eligible_samples,
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn cmd_profile_seed(
    paths: Vec<PathBuf>,
    dry_run: bool,
    common: CommonPaths,
) -> Result<ExitCode> {
    let policy = PolicyConfig::load(&PolicyOverrides {
        config_path: common.policy,
        ..Default::default()
    })?;
    let seed_paths = if paths.is_empty() {
        policy.seed_profiles
    } else {
        paths
    };
    if seed_paths.is_empty() {
        println!("No seed profile paths provided and policy.seedProfiles is empty.");
        return Ok(ExitCode::SUCCESS);
    }

    let (db_path, state_dir) = resolve_db_and_state_dir(common.state_db.as_deref());
    let caps = HostCapabilities {
        host_threads: host_thread_count(),
        ..Default::default()
    };
    let now = unix_now_secs();

    let summary = if dry_run {
        let store = Store::open_read_only(&db_path)?;
        preview_policy_seed_profiles(store.as_ref(), &state_dir, &seed_paths, &caps, now)?
    } else {
        let mut store = Store::open(&db_path)?;
        apply_policy_seed_profiles(&mut store, &state_dir, &seed_paths, &caps, now)?
    };

    for warning in &summary.warnings {
        eprintln!("nix-pacer: warning: {warning}");
    }
    print!("{}", format_seed_summary(&summary));
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use crate::profiler::bundle::export_profile_bundle_for_target;
    use crate::types::{
        AttributionSource, BuildSample, DrvPath, GIB, ModeSource, OomAttributionSource,
        PressureBand, ScheduleMode, TelemetryCompleteness,
    };

    use super::*;

    fn test_sample(pkg: &str, drv_suffix: &str, wall_sec: f64) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id: None,
            drv_path: DrvPath::from(format!(
                "/nix/store/0123456789abcdef0123456789abcdef-{pkg}-{drv_suffix}.drv"
            )),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 8,
            concurrent_jobs_max: 1,
            wall_sec,
            phase_durations_json: r#"{"buildPhase":30.0}"#.to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(wall_sec * 6.0),
            cpu_sys_sec: Some(1.0),
            build_phase_cpu_sec: Some(wall_sec * 6.0),
            peak_active_cores: Some(7.0),
            peak_total_mem_bytes: Some(4 * GIB),
            cgroup_memory_peak_bytes: Some(4 * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(16),
            io_read_bytes: None,
            io_write_bytes: None,
            attribution_source: AttributionSource::CgroupV2,
            telemetry_completeness: TelemetryCompleteness::Full,
            oom_killed: false,
            oom_attribution_source: OomAttributionSource::None,
            preempted: false,
            exit_code: 0,
            succeeded: true,
            failure_class: None,
            failed_phase: None,
            log_path: None,
            retry_count: 0,
            flaky_pass: false,
            pressure_band_at_start: PressureBand::Green,
            host_mem_total_bytes: Some(64 * GIB),
            host_threads: Some(16),
            started_ms: 1_000_000,
            finished_ms: 1_040_000,
            finished_at: 1040,
        }
    }

    #[test]
    fn cmd_profile_rebuild_and_seed_work_end_to_end() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        store
            .insert_build_sample(&test_sample("pkg-a", "v1", 40.0))
            .unwrap();
        drop(store);

        assert_eq!(
            cmd_profile_rebuild(None, Some(db_path.clone())).unwrap(),
            ExitCode::SUCCESS
        );
        let ro = Store::open_read_only(&db_path).unwrap().unwrap();
        assert!(
            ro.get_pkg_profile(&PkgKey::from("pkg-a"))
                .unwrap()
                .is_some()
        );
        drop(ro);

        // Export bundle into a seed file and seed into a fresh DB via policy.json.
        let ro = Store::open_read_only(&db_path).unwrap().unwrap();
        let bundle = export_profile_bundle_for_target(
            &ro,
            &[],
            "0.3.0",
            std::env::consts::ARCH,
            std::env::consts::OS,
            2000,
        )
        .unwrap();
        drop(ro);
        let seed_file = dir.path().join("seed-bundle.json");
        std::fs::write(&seed_file, serde_json::to_string(&bundle).unwrap()).unwrap();

        let target_dir = TempDir::new().unwrap();
        let target_db = target_dir.path().join("state.db");
        let policy_path = target_dir.path().join("policy.json");
        std::fs::write(
            &policy_path,
            serde_json::json!({ "seedProfiles": [seed_file] }).to_string(),
        )
        .unwrap();

        // Dry run does not create DB or seeded.json.
        assert_eq!(
            cmd_profile_seed(
                Vec::new(),
                true,
                CommonPaths {
                    policy: Some(policy_path.clone()),
                    state_db: Some(target_db.clone()),
                }
            )
            .unwrap(),
            ExitCode::SUCCESS
        );
        assert!(!target_db.exists());
        assert!(!crate::store::seeded_state_path(target_dir.path()).exists());

        // Live seed imports bundle and records seeded.json.
        assert_eq!(
            cmd_profile_seed(
                Vec::new(),
                false,
                CommonPaths {
                    policy: Some(policy_path),
                    state_db: Some(target_db.clone()),
                }
            )
            .unwrap(),
            ExitCode::SUCCESS
        );
        let seeded_ro = Store::open_read_only(&target_db).unwrap().unwrap();
        assert!(
            seeded_ro
                .get_pkg_profile(&PkgKey::from("pkg-a"))
                .unwrap()
                .is_some()
        );
        assert!(crate::store::seeded_state_path(target_dir.path()).exists());
    }
}
