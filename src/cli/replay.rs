use std::process::ExitCode;

use anyhow::{Result, bail};

use crate::config::policy::PolicyConfig;
use crate::probe::default_probe;
use crate::profiler::replay::{
    build_replay_report, format_replay_human, format_replay_json, reconstruct_replay_scenario,
};
use crate::store::Store;
use crate::types::GIB;

use super::args::ReplayArgs;
use super::resolve_db_and_state_dir;

pub(crate) async fn cmd_replay(args: ReplayArgs) -> Result<ExitCode> {
    let overrides = args.policy_overrides();
    let policy = PolicyConfig::load(&overrides)?;
    let (db_path, state_dir) = resolve_db_and_state_dir(args.state_db.as_deref());
    let Some(store) = Store::open_read_only(&db_path)? else {
        bail!(
            "state database {} does not exist yet; run a build first",
            db_path.display()
        );
    };

    let target_run_id = if args.latest { None } else { args.run_id };
    let scenario = reconstruct_replay_scenario(&store, Some(&state_dir), target_run_id)?;

    let mut caps = default_probe().host_capabilities().await;
    if caps.host_threads == 0 {
        caps.host_threads = scenario
            .samples
            .iter()
            .filter_map(|s| s.host_threads)
            .max()
            .unwrap_or(1);
        caps.online_threads = caps.host_threads;
    }
    if let Some(mem_gib) = args.mem_gib {
        caps.mem_total_bytes = (mem_gib * (GIB as f64)).round().max(1.0) as u64;
    } else if caps.mem_total_bytes == 0 {
        caps.mem_total_bytes = scenario
            .samples
            .iter()
            .filter_map(|s| s.host_mem_total_bytes)
            .max()
            .unwrap_or(64 * GIB);
    }

    let report = build_replay_report(&scenario, Some(&state_dir), &policy, &caps)?;
    if args.json {
        println!("{}", format_replay_json(&report)?);
    } else {
        print!("{}", format_replay_human(&report));
    }

    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tempfile::TempDir;

    use crate::store::run_dag_sidecar_path;
    use crate::types::{
        ActivateAction, AttributionSource, BuildSample, DrvMeta, DrvPath, DryRunPlan, ModeSource,
        OomAttributionSource, PkgKey, PressureBand, RunOutcome, ScheduleMode,
        TelemetryCompleteness,
    };

    use super::*;

    #[tokio::test]
    async fn cmd_replay_supports_overrides_and_json_output_offline() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        let top = DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-top.drv");
        let run_id = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store
            .finish_run(run_id, RunOutcome::Succeeded, 1060)
            .unwrap();

        let sample = BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: top.clone(),
            pkg_key: PkgKey::from("top"),
            pname: "top".to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: 8,
            concurrent_jobs_max: 1,
            wall_sec: 60.0,
            phase_durations_json: "{}".to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(400.0),
            cpu_sys_sec: Some(10.0),
            build_phase_cpu_sec: None,
            peak_active_cores: Some(7.0),
            peak_total_mem_bytes: Some(4 * GIB),
            cgroup_memory_peak_bytes: Some(4 * GIB),
            peak_swap_bytes: Some(0),
            peak_pids: Some(8),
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
            finished_ms: 1_060_000,
            finished_at: 1060,
        };
        store.insert_build_sample(&sample).unwrap();

        let sidecar_path = run_dag_sidecar_path(dir.path(), run_id);
        std::fs::create_dir_all(sidecar_path.parent().unwrap()).unwrap();
        let sidecar = crate::profiler::replay::RunDagSidecar {
            run_id,
            flake_ref: ".#host".to_owned(),
            top_drv: top.clone(),
            dry_run: DryRunPlan {
                to_build: vec![top.clone()],
                to_fetch: Vec::new(),
                required_outputs: BTreeMap::new(),
            },
            metas: BTreeMap::from([(
                top.clone(),
                DrvMeta {
                    drv_path: top,
                    name: "top-1.0".to_owned(),
                    pname: "top".to_owned(),
                    version: "1.0".to_owned(),
                    system: "x86_64-linux".to_owned(),
                    builder: "bash".to_owned(),
                    builder_args: Vec::new(),
                    outputs: BTreeMap::new(),
                    input_drvs: BTreeMap::new(),
                    input_srcs: Vec::new(),
                    env: BTreeMap::new(),
                    is_fod: false,
                    required_system_features: Vec::new(),
                    accelerator: crate::types::Accelerator::None,
                    has_pgo_markers: false,
                },
            )]),
        };
        std::fs::write(&sidecar_path, serde_json::to_string(&sidecar).unwrap()).unwrap();
        drop(store);

        let code = cmd_replay(ReplayArgs {
            run_id: Some(run_id),
            latest: false,
            cores: Some("8".to_owned()),
            solo_cores: Some("100%".to_owned()),
            max_jobs: Some(4),
            mem_gib: Some(32.0),
            policy: None,
            json: true,
            state_db: Some(db_path),
        })
        .await
        .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
    }
}
