use std::collections::BTreeMap;
use std::process::ExitCode;

use anyhow::Result;
use serde::Serialize;

use crate::config::policy::PolicyConfig;
use crate::control::sizer::{SizerCandidate, pool_min_parallel_cores, resolve_core_bounds};
use crate::dag::graph::DagNode;
use crate::nix::backend::RealNixBackend;
use crate::nix::cli::parse_nix_passthrough_args;
use crate::probe::default_probe;
use crate::profiler::bundle::load_policy_seed_profiles_in_memory;
use crate::profiler::cache_miss::{
    CacheMissSummary, attribute_cache_misses, format_cache_miss_summary_human,
    probe_leaf_cache_status,
};
use crate::profiler::replay::{SimulationInput, simulate_dag};
use crate::scheduler::engine::{
    PlannedDagInput, build_planned_dag, build_planned_dag_with_profiles,
};
use crate::store::Store;
use crate::supervisor::signal::spawn_signal_listener;
use crate::types::{BuildCancel, NixBackend, NodeState, PkgProfile, ScheduleMode, unix_now_secs};
use crate::ui::{UiMode, collect_plan_badges, format_bytes, format_duration, truncate_chars};

use super::args::PlanArgs;
use super::{probe_host_capabilities, resolve_db_and_state_dir};

#[derive(Serialize)]
struct PlanNodeJson {
    drv_path: String,
    pkg_key: String,
    build_kind: String,
    is_lightweight: bool,
    mode: String,
    mode_source: String,
    accelerator: String,
    quiet_host: bool,
    is_mem_heavy: bool,
    manual_min_cores: Option<u16>,
    manual_max_cores: Option<u16>,
    max_useful_cores: Option<u16>,
    effective_max_cores: u16,
    serial_sec: f64,
    parallel_work_sec: f64,
    est_wall_sec: f64,
    cp_sec: f64,
    state: String,
}

#[derive(Serialize)]
struct PlanJson {
    flake_ref: String,
    top_drv: String,
    host_threads: u16,
    mem_total_bytes: u64,
    green_cores: u16,
    solo_cores: u16,
    min_parallel_cores: u16,
    max_jobs: u16,
    to_fetch: usize,
    to_build: usize,
    cp_sec: f64,
    total_work_sec: f64,
    closure_eta_sec: f64,
    cache_miss_summary: CacheMissSummary,
    exclusive_nodes: Vec<String>,
    nodes: Vec<PlanNodeJson>,
}

pub(crate) async fn cmd_plan(args: PlanArgs) -> Result<ExitCode> {
    let check_cache = args.check_cache;
    let target = args.target;
    let extra_args = parse_nix_passthrough_args(&target.nix_args)?;
    let policy = PolicyConfig::load(&target.policy_overrides())?;
    let (db_path, state_dir) = resolve_db_and_state_dir(target.paths.state_db.as_deref());
    let store = Store::open_read_only(&db_path)?;

    let cancel = BuildCancel::new();
    let signal_handle = spawn_signal_listener(cancel.clone())?;

    let backend = RealNixBackend::new();
    let probe = default_probe();
    let caps = probe_host_capabilities(probe.as_ref(), &backend, cancel.child_token()).await;
    policy.validate_for_host(caps.host_threads.max(1))?;

    let top_drv = ok_or_interrupted!(
        backend
            .eval_toplevel(&target.flake_ref, &extra_args, cancel.clone())
            .await,
        &signal_handle,
        &cancel
    );
    let dry_run = ok_or_interrupted!(
        backend
            .dry_run_plan(&top_drv, &extra_args, cancel.clone())
            .await,
        &signal_handle,
        &cancel
    );
    let metas = backend.load_derivations(&dry_run.to_build).await?;
    let planned = if policy.seed_profiles.is_empty() {
        build_planned_dag(
            &dry_run,
            metas,
            &top_drv,
            &policy,
            &caps,
            store.as_ref(),
            target.retry_failed,
        )?
    } else {
        let (merged_profiles, warnings) = load_policy_seed_profiles_in_memory(
            store.as_ref(),
            &state_dir,
            &policy.seed_profiles,
            &caps,
            unix_now_secs(),
        )?;
        for warning in &warnings {
            eprintln!("nix-pacer: warning: {warning}");
        }
        build_planned_dag_with_profiles(PlannedDagInput {
            plan: &dry_run,
            metas,
            top_drv: &top_drv,
            policy: &policy,
            caps: &caps,
            profiles: merged_profiles,
            store: store.as_ref(),
            retry_failed: target.retry_failed,
        })?
    };

    let threads = caps.host_threads.max(1);
    let green_cores = policy.budgets.resolved_green_cores(threads);
    let solo_cores = policy.budgets.resolved_solo_cores(threads);
    let min_parallel_cores = pool_min_parallel_cores(green_cores);
    let max_jobs = policy.budgets.resolved_max_jobs(&caps);

    let cp_sec = planned
        .dag
        .nodes()
        .map(|n| n.critical_path_sec)
        .fold(0.0_f64, f64::max);
    let total_work_sec: f64 = planned
        .dag
        .nodes()
        .filter(|n| {
            !matches!(
                n.state,
                NodeState::FailedPermanent(_) | NodeState::Pruned { .. }
            )
        })
        .map(|n| n.timing.wall_sec_at(1))
        .filter(|w| w.is_finite() && *w > 0.0)
        .sum();
    let empty_overrides = BTreeMap::new();
    let sim = simulate_dag(SimulationInput {
        top_drv: &top_drv,
        dry_run: &dry_run,
        metas: &planned.metas,
        policy: &policy,
        caps: &caps,
        profiles: &planned.profiles,
        sample_overrides: &empty_overrides,
        base_snapshot: None,
    })?;
    let closure_eta_sec = sim.makespan_sec;

    let mut cache_miss_summary = attribute_cache_misses(&dry_run, &planned.metas);
    if check_cache && !dry_run.to_build.is_empty() {
        probe_leaf_cache_status(
            backend.nix_bin(),
            &mut cache_miss_summary,
            cancel.child_token(),
        )
        .await;
    }

    let ordered = planned.dag.critical_path_order();
    let exclusive_nodes: Vec<String> = ordered
        .iter()
        .filter(|n| n.is_exclusive())
        .map(|n| n.pkg_key.as_str().to_owned())
        .collect();

    if target.ui_mode() == UiMode::Json {
        let nodes = ordered
            .iter()
            .map(|n| {
                let effective_max_cores = plan_effective_core_cap(
                    n,
                    planned.profiles.get(&n.pkg_key),
                    green_cores,
                    solo_cores,
                    threads,
                    caps.mem_total_bytes,
                    policy.auto_apply_profiles,
                );
                PlanNodeJson {
                    drv_path: n.drv_path.as_str().to_owned(),
                    pkg_key: n.pkg_key.as_str().to_owned(),
                    build_kind: n.build_kind.as_str().to_owned(),
                    is_lightweight: n.is_lightweight,
                    mode: n.mode.as_str().to_owned(),
                    mode_source: n.mode_source.as_str().to_owned(),
                    accelerator: n.accelerator.as_str().to_owned(),
                    quiet_host: n.quiet_host,
                    is_mem_heavy: n.is_mem_heavy,
                    manual_min_cores: n.manual_min_cores,
                    manual_max_cores: n.manual_max_cores,
                    max_useful_cores: n.timing.max_useful_cores,
                    effective_max_cores,
                    serial_sec: n.timing.serial_sec,
                    parallel_work_sec: n.timing.parallel_work_sec,
                    est_wall_sec: n.est_wall_sec,
                    cp_sec: n.critical_path_sec,
                    state: plan_state_label(&n.state).to_owned(),
                }
            })
            .collect();
        let out = PlanJson {
            flake_ref: target.flake_ref,
            top_drv: top_drv.as_str().to_owned(),
            host_threads: threads,
            mem_total_bytes: caps.mem_total_bytes,
            green_cores,
            solo_cores,
            min_parallel_cores,
            max_jobs,
            to_fetch: dry_run.to_fetch.len(),
            to_build: dry_run.to_build.len(),
            cp_sec,
            total_work_sec,
            closure_eta_sec,
            cache_miss_summary,
            exclusive_nodes,
            nodes,
        };
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(ExitCode::SUCCESS);
    }

    let stats = planned.dag.stats();
    println!("Target      : {} ({})", target.flake_ref, top_drv);
    println!(
        "Host        : {}T / {} RAM | budgets green={}c solo={}c min_par={}c max_jobs={} | heavy >= {}",
        threads,
        format_bytes(caps.mem_total_bytes),
        green_cores,
        solo_cores,
        min_parallel_cores,
        max_jobs,
        format_bytes(caps.heavy_mem_threshold_bytes()),
    );
    println!(
        "Dry-run     : {} to fetch, {} to build (pre-failed: {}, pruned: {})",
        dry_run.to_fetch.len(),
        dry_run.to_build.len(),
        stats.failed,
        stats.pruned,
    );
    if !dry_run.to_build.is_empty() {
        println!(
            "Closure ETA : {} (critical path: {}, total 1c work: {})",
            format_duration(closure_eta_sec),
            format_duration(cp_sec),
            format_duration(total_work_sec),
        );
        print!("{}", format_cache_miss_summary_human(&cache_miss_summary));
    }
    if !exclusive_nodes.is_empty() {
        println!("Exclusive   : {}", exclusive_nodes.join(", "));
    }

    if ordered.is_empty() {
        println!("Nothing to build locally; target is already realized or substitutable.");
        return Ok(ExitCode::SUCCESS);
    }

    println!();
    println!(
        "{:<28}  {:<16}  {:<26}  {:>7}  {:>9}  {:>9}  {:<10}  DRV",
        "PKG_KEY", "KIND", "MODE(SRC)[FLAGS]", "MAX_C", "EST_WALL", "CRIT_PATH", "STATE"
    );
    for node in ordered {
        let badges = collect_plan_badges(
            node.accelerator,
            node.quiet_host,
            node.is_mem_heavy,
            node.is_lightweight,
        );
        let badge_suffix = if badges.is_empty() {
            String::new()
        } else {
            format!("[{}]", badges.join(","))
        };
        let mode_col = format!("{}({}){badge_suffix}", node.mode, node.mode_source);
        let effective_max = plan_effective_core_cap(
            node,
            planned.profiles.get(&node.pkg_key),
            green_cores,
            solo_cores,
            threads,
            caps.mem_total_bytes,
            policy.auto_apply_profiles,
        );
        let cores_col = format_plan_core_cap(
            node.mode,
            node.is_lightweight,
            node.manual_min_cores,
            effective_max,
        );
        println!(
            "{:<28}  {:<16}  {:<26}  {:>7}  {:>9}  {:>9}  {:<10}  {}",
            truncate_chars(node.pkg_key.as_str(), 28),
            node.build_kind.as_str(),
            truncate_chars(&mode_col, 26),
            cores_col,
            format_duration(node.est_wall_sec),
            format_duration(node.critical_path_sec),
            plan_state_label(&node.state),
            node.drv_path.drv_name(),
        );
    }

    Ok(ExitCode::SUCCESS)
}

fn plan_effective_core_cap(
    node: &DagNode,
    profile: Option<&PkgProfile>,
    green_cores: u16,
    solo_cores: u16,
    host_threads: u16,
    host_mem_total_bytes: u64,
    auto_apply_profiles: bool,
) -> u16 {
    if node.mode.is_single_core() || node.is_lightweight {
        return 1;
    }
    let pool_cores = if node.mode.is_exclusive() {
        solo_cores.max(1)
    } else {
        green_cores.max(1)
    };
    let sc = SizerCandidate {
        drv_path: &node.drv_path,
        mode: node.mode,
        mode_source: node.mode_source,
        build_kind: node.build_kind,
        profile,
        timing: node.timing,
        manual_min_cores: node.manual_min_cores,
        manual_max_cores: node.manual_max_cores,
        retry_cores_cap: None,
        retry_mem_multiplier: 1.0,
        critical_path_sec: node.critical_path_sec,
        downstream_critical_path_sec: node.downstream_critical_path_sec(),
        downstream_compute_count: node.downstream_compute_count,
        downstream_compute_work_sec: node.downstream_compute_work_sec,
        should_reprobe: false,
        is_mem_heavy: node.is_mem_heavy,
    };
    resolve_core_bounds(
        &sc,
        pool_cores,
        host_threads,
        host_mem_total_bytes,
        auto_apply_profiles,
    )
    .max_cores
}

fn format_plan_core_cap(
    mode: ScheduleMode,
    is_lightweight: bool,
    manual_min_cores: Option<u16>,
    effective_max_cores: u16,
) -> String {
    if mode.is_single_core() || is_lightweight {
        return "1".to_owned();
    }
    match manual_min_cores {
        Some(lo) => {
            let lo = lo.clamp(1, effective_max_cores);
            if lo == effective_max_cores {
                effective_max_cores.to_string()
            } else {
                format!("{lo}..{effective_max_cores}")
            }
        }
        None => effective_max_cores.to_string(),
    }
}

fn plan_state_label(state: &NodeState) -> &'static str {
    match state {
        NodeState::Pending { .. } => "pending",
        NodeState::Ready => "ready",
        NodeState::Running(_) => "running",
        NodeState::RetryWait { .. } => "retry-wait",
        NodeState::Realized(_) => "realized",
        NodeState::FailedPermanent(_) => "failed",
        NodeState::Pruned { .. } => "pruned",
    }
}

#[cfg(test)]
mod tests {
    use crate::types::{Accelerator, BuildKind, BuildTiming, DrvPath, GIB, ModeSource, PkgKey};

    use super::*;

    #[test]
    fn plan_core_cap_and_formatting_respect_lightweight_useful_oom_and_manual_bounds() {
        let make_node = |mode, lw, min_c, max_c, useful| DagNode {
            drv_path: DrvPath::from("/nix/store/00000000000000000000000000000000-pkg.drv"),
            pkg_key: PkgKey::from("pkg"),
            name: "pkg-1.0".into(),
            pname: "pkg".into(),
            version: "1.0".into(),
            mode,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            build_kind: BuildKind::Standard,
            is_lightweight: lw,
            manual_min_cores: min_c,
            manual_max_cores: max_c,
            timing: BuildTiming {
                serial_sec: 20.0,
                parallel_work_sec: 160.0,
                max_useful_cores: useful,
            },
            max_retries: 2,
            is_mem_heavy: false,
            matched_rule: None,
            required_outputs: vec!["out".into()],
            est_wall_sec: 40.0,
            critical_path_sec: 40.0,
            downstream_compute_count: 0,
            downstream_compute_work_sec: 0.0,
            attempts: 0,
            prior_tail_hash: None,
            retry_constraint: None,
            state: NodeState::Ready,
        };
        let make_prof = |useful: Option<u16>, last_oom: Option<u16>| PkgProfile {
            pkg_key: PkgKey::from("pkg"),
            sample_count: 4,
            serial_sec: 20.0,
            parallel_work_sec: 160.0,
            peak_active_cores: useful.map(f64::from),
            max_useful_cores: useful,
            peak_commit_bytes: Some(2 * GIB),
            p95_peak_swap_bytes: None,
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: Some(8),
            is_calibrated: false,
            max_tested_cores: Some(16),
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: if last_oom.is_some() { 0 } else { 4 },
            oom_rate: if last_oom.is_some() { 0.25 } else { 0.0 },
            last_oom_cores: last_oom,
            last_oom_host_mem_bytes: last_oom.map(|_| 128 * GIB),
            confidence: 0.85,
            builds_since_mode_change: 4,
            updated_at: 1_750_000_000,
        };
        let cap = |node: &DagNode, prof: Option<&PkgProfile>, auto_apply: bool| {
            plan_effective_core_cap(node, prof, 30, 32, 32, 128 * GIB, auto_apply)
        };

        let lw = make_node(ScheduleMode::Parallel, true, None, None, Some(1));
        assert_eq!(cap(&lw, None, true), 1);
        assert_eq!(
            format_plan_core_cap(ScheduleMode::Parallel, true, None, 1),
            "1"
        );

        let capped_prof = make_prof(Some(6), None);
        let capped = make_node(ScheduleMode::Parallel, false, None, None, Some(6));
        assert_eq!(cap(&capped, Some(&capped_prof), true), 6);
        assert_eq!(cap(&capped, Some(&capped_prof), false), 30);
        assert_eq!(
            format_plan_core_cap(ScheduleMode::Parallel, false, None, 6),
            "6"
        );

        let floor_prof = make_prof(Some(2), None);
        let floored = make_node(ScheduleMode::Parallel, false, Some(4), Some(12), Some(2));
        assert_eq!(cap(&floored, Some(&floor_prof), true), 4);
        assert_eq!(
            format_plan_core_cap(ScheduleMode::Parallel, false, Some(4), 12),
            "4..12"
        );
        assert_eq!(
            format_plan_core_cap(ScheduleMode::Parallel, false, Some(4), 4),
            "4"
        );

        // OOM safety cap applies in `nix-pacer plan` just as in live admission (even w/o auto-profile).
        let oom_prof = make_prof(None, Some(16));
        let normal = make_node(ScheduleMode::Parallel, false, None, None, None);
        assert_eq!(cap(&normal, Some(&oom_prof), false), 8);

        let excl = make_node(ScheduleMode::Exclusive, false, None, None, None);
        assert_eq!(cap(&excl, None, true), 32);

        // Flaky defaults to safe_retry_cap (8c on 32T), while explicit manual_min_cores raises it.
        let flaky = make_node(ScheduleMode::Flaky, false, None, None, None);
        assert_eq!(cap(&flaky, None, true), 8);
        let flaky_raised = make_node(ScheduleMode::Flaky, false, Some(12), None, None);
        assert_eq!(cap(&flaky_raised, None, true), 12);
    }

    #[test]
    fn plan_json_serializes_closure_eta_and_cache_miss_summary() {
        let out = PlanJson {
            flake_ref: ".#workstation".to_owned(),
            top_drv: "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top.drv".to_owned(),
            host_threads: 16,
            mem_total_bytes: 64 * GIB,
            green_cores: 15,
            solo_cores: 16,
            min_parallel_cores: 3,
            max_jobs: 4,
            to_fetch: 10,
            to_build: 2,
            cp_sec: 45.0,
            total_work_sec: 120.0,
            closure_eta_sec: 32.5,
            cache_miss_summary: CacheMissSummary {
                total_to_build: 2,
                root_miss_count: 1,
                transitive_rebuild_count: 1,
                ..Default::default()
            },
            exclusive_nodes: Vec::new(),
            nodes: Vec::new(),
        };
        let rendered = serde_json::to_string(&out).unwrap();
        let val: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(val["closure_eta_sec"], 32.5);
        assert_eq!(val["cp_sec"], 45.0);
        assert_eq!(val["total_work_sec"], 120.0);
        assert_eq!(val["cache_miss_summary"]["root_miss_count"], 1);
        assert_eq!(val["cache_miss_summary"]["transitive_rebuild_count"], 1);
    }
}
