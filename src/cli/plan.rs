use std::collections::BTreeMap;
use std::path::Path;
use std::process::ExitCode;

use anyhow::Result;
use serde::Serialize;

use crate::config::policy::PolicyConfig;
use crate::control::sizer::{pool_min_parallel_cores, resolve_core_bounds};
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
use crate::scheduler::dispatch_common::node_to_sizer_candidate;
use crate::scheduler::engine::{
    PlannedDag, PlannedDagInput, build_planned_dag, build_planned_dag_with_profiles,
};
use crate::store::Store;
use crate::supervisor::signal::{SignalHandle, spawn_signal_listener};
use crate::types::{
    BuildCancel, DrvMeta, DrvPath, DryRunPlan, HostCapabilities, NixBackend, NodeState, PkgProfile,
    ScheduleMode, unix_now_secs,
};
use crate::ui::{UiMode, collect_plan_badges, format_bytes, format_duration, truncate_chars};

use super::args::PlanArgs;
use super::{interrupted_exit_code, probe_host_capabilities, resolve_db_and_state_dir};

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

struct PlanContext {
    flake_ref: String,
    ui_mode: UiMode,
    top_drv: DrvPath,
    dry_run: DryRunPlan,
    planned: PlannedDag,
    policy: PolicyConfig,
    caps: HostCapabilities,
    threads: u16,
    green_cores: u16,
    solo_cores: u16,
    min_parallel_cores: u16,
    max_jobs: u16,
    cp_sec: f64,
    total_work_sec: f64,
    closure_eta_sec: f64,
    cache_miss_summary: CacheMissSummary,
}

enum PlanStep<T> {
    Ready(T),
    Interrupted(ExitCode),
}

fn unwrap_or_interrupted<T>(
    res: Result<T>,
    signal_handle: &SignalHandle,
    cancel: &BuildCancel,
) -> Result<PlanStep<T>> {
    match res {
        Ok(value) => Ok(PlanStep::Ready(value)),
        Err(err) => match interrupted_exit_code(signal_handle, cancel) {
            Some(code) => Ok(PlanStep::Interrupted(code)),
            None => Err(err),
        },
    }
}

pub(crate) async fn cmd_plan(args: PlanArgs) -> Result<ExitCode> {
    let ctx = match load_plan_context(args).await? {
        PlanStep::Ready(ctx) => ctx,
        PlanStep::Interrupted(code) => return Ok(code),
    };
    render_plan_output(ctx)?;
    Ok(ExitCode::SUCCESS)
}

async fn load_plan_context(args: PlanArgs) -> Result<PlanStep<PlanContext>> {
    let check_cache = args.check_cache;
    let target = args.target;
    let ui_mode = target.ui_mode();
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

    let top_drv = match unwrap_or_interrupted(
        backend
            .eval_toplevel(&target.flake_ref, &extra_args, cancel.clone())
            .await,
        &signal_handle,
        &cancel,
    )? {
        PlanStep::Ready(drv) => drv,
        PlanStep::Interrupted(code) => return Ok(PlanStep::Interrupted(code)),
    };
    let dry_run = match unwrap_or_interrupted(
        backend
            .dry_run_plan(&top_drv, &extra_args, cancel.clone())
            .await,
        &signal_handle,
        &cancel,
    )? {
        PlanStep::Ready(plan) => plan,
        PlanStep::Interrupted(code) => return Ok(PlanStep::Interrupted(code)),
    };

    let metas = backend.load_derivations(&dry_run.to_build).await?;
    let planned = build_plan_dag(PlanDagBuildArgs {
        dry_run: &dry_run,
        metas,
        top_drv: &top_drv,
        policy: &policy,
        caps: &caps,
        store: store.as_ref(),
        state_dir: &state_dir,
        retry_failed: target.retry_failed,
    })?;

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

    Ok(PlanStep::Ready(PlanContext {
        flake_ref: target.flake_ref,
        ui_mode,
        top_drv,
        dry_run,
        planned,
        policy,
        caps,
        threads,
        green_cores,
        solo_cores,
        min_parallel_cores,
        max_jobs,
        cp_sec,
        total_work_sec,
        closure_eta_sec,
        cache_miss_summary,
    }))
}

struct PlanDagBuildArgs<'a> {
    dry_run: &'a DryRunPlan,
    metas: BTreeMap<DrvPath, DrvMeta>,
    top_drv: &'a DrvPath,
    policy: &'a PolicyConfig,
    caps: &'a HostCapabilities,
    store: Option<&'a Store>,
    state_dir: &'a Path,
    retry_failed: bool,
}

fn build_plan_dag(args: PlanDagBuildArgs<'_>) -> Result<PlannedDag> {
    if args.policy.seed_profiles.is_empty() {
        return build_planned_dag(
            args.dry_run,
            args.metas,
            args.top_drv,
            args.policy,
            args.caps,
            args.store,
            args.retry_failed,
        );
    }
    let (merged_profiles, warnings) = load_policy_seed_profiles_in_memory(
        args.store,
        args.state_dir,
        &args.policy.seed_profiles,
        args.caps,
        unix_now_secs(),
    )?;
    for warning in &warnings {
        eprintln!("nix-pacer: warning: {warning}");
    }
    build_planned_dag_with_profiles(PlannedDagInput {
        plan: args.dry_run,
        metas: args.metas,
        top_drv: args.top_drv,
        policy: args.policy,
        caps: args.caps,
        profiles: merged_profiles,
        store: args.store,
        retry_failed: args.retry_failed,
    })
}

fn render_plan_output(ctx: PlanContext) -> Result<()> {
    let ordered = ctx.planned.dag.critical_path_order();
    let exclusive_nodes: Vec<String> = ordered
        .iter()
        .filter(|n| n.is_exclusive())
        .map(|n| n.pkg_key.as_str().to_owned())
        .collect();

    if ctx.ui_mode == UiMode::Json {
        return render_plan_json(&ctx, &ordered, exclusive_nodes);
    }
    render_plan_human(&ctx, &ordered, &exclusive_nodes);
    Ok(())
}

fn render_plan_json(
    ctx: &PlanContext,
    ordered: &[&DagNode],
    exclusive_nodes: Vec<String>,
) -> Result<()> {
    let nodes = ordered
        .iter()
        .map(|n| {
            let effective_max_cores = plan_effective_core_cap(
                n,
                ctx.planned.profiles.get(&n.pkg_key),
                ctx.green_cores,
                ctx.solo_cores,
                ctx.threads,
                ctx.caps.mem_total_bytes,
                ctx.policy.auto_apply_profiles,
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
        flake_ref: ctx.flake_ref.clone(),
        top_drv: ctx.top_drv.as_str().to_owned(),
        host_threads: ctx.threads,
        mem_total_bytes: ctx.caps.mem_total_bytes,
        green_cores: ctx.green_cores,
        solo_cores: ctx.solo_cores,
        min_parallel_cores: ctx.min_parallel_cores,
        max_jobs: ctx.max_jobs,
        to_fetch: ctx.dry_run.to_fetch.len(),
        to_build: ctx.dry_run.to_build.len(),
        cp_sec: ctx.cp_sec,
        total_work_sec: ctx.total_work_sec,
        closure_eta_sec: ctx.closure_eta_sec,
        cache_miss_summary: ctx.cache_miss_summary.clone(),
        exclusive_nodes,
        nodes,
    };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

fn render_plan_human(ctx: &PlanContext, ordered: &[&DagNode], exclusive_nodes: &[String]) {
    let stats = ctx.planned.dag.stats();
    println!("Target      : {} ({})", ctx.flake_ref, ctx.top_drv);
    println!(
        "Host        : {}T / {} RAM | budgets green={}c solo={}c min_par={}c max_jobs={} | heavy >= {}",
        ctx.threads,
        format_bytes(ctx.caps.mem_total_bytes),
        ctx.green_cores,
        ctx.solo_cores,
        ctx.min_parallel_cores,
        ctx.max_jobs,
        format_bytes(ctx.caps.heavy_mem_threshold_bytes()),
    );
    println!(
        "Dry-run     : {} to fetch, {} to build (pre-failed: {}, pruned: {})",
        ctx.dry_run.to_fetch.len(),
        ctx.dry_run.to_build.len(),
        stats.failed,
        stats.pruned,
    );
    if !ctx.dry_run.to_build.is_empty() {
        println!(
            "Closure ETA : {} (critical path: {}, total 1c work: {})",
            format_duration(ctx.closure_eta_sec),
            format_duration(ctx.cp_sec),
            format_duration(ctx.total_work_sec),
        );
        print!(
            "{}",
            format_cache_miss_summary_human(&ctx.cache_miss_summary)
        );
    }
    if !exclusive_nodes.is_empty() {
        println!("Exclusive   : {}", exclusive_nodes.join(", "));
    }

    if ordered.is_empty() {
        println!("Nothing to build locally; target is already realized or substitutable.");
        return;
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
            ctx.planned.profiles.get(&node.pkg_key),
            ctx.green_cores,
            ctx.solo_cores,
            ctx.threads,
            ctx.caps.mem_total_bytes,
            ctx.policy.auto_apply_profiles,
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
    let sc = node_to_sizer_candidate(node, profile, None, auto_apply_profiles);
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
