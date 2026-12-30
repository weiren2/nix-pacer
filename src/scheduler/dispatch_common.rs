//! Shared pure dispatch-candidate construction, drain-barrier updates, core-footprint
//! accounting, and active-record builders used across live scheduling, offline simulation,
//! and dry-run planning.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::matcher::profile_disqualifies_lightweight;
use crate::control::admission::{
    AdmissionController, DispatchInput, LaunchCandidate, PlannedLaunch,
};
use crate::control::drain::{DrainController, TopReadyJob};
use crate::control::sizer::{
    SizerCandidate, effective_admit_mem_bytes, min_parallel_cores, pool_min_parallel_cores,
    resolve_core_bounds,
};
use crate::dag::graph::{BuildDag, DagNode};
use crate::scheduler::classify::resolve_node_timing;
use crate::types::{
    ActiveBuild, DrainTarget, DrvPath, HostCapabilities, ModeSource, PkgKey, PkgProfile,
    PressureBand, ScheduleMode, SystemSnapshot,
};

/// Active core consumption alongside the effective pool core budget.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct EffectiveCores {
    pub cores_used: u16,
    pub core_budget: u16,
}

/// Ready and unstarted dispatch candidates collected for a single admission step.
pub struct DispatchBatchCandidates<'a> {
    pub ready_fetch: Vec<LaunchCandidate<'a>>,
    pub ready_lightweight: Vec<LaunchCandidate<'a>>,
    pub ready_compute: Vec<LaunchCandidate<'a>>,
    pub unstarted_compute: Vec<SizerCandidate<'a>>,
}

impl<'a> DispatchBatchCandidates<'a> {
    /// Borrows the collected candidates as an [`AdmissionController`] [`DispatchInput`].
    pub fn as_dispatch_input<'b>(
        &'b self,
        active: &'b [ActiveBuild],
        snapshot: &'b SystemSnapshot,
        auto_apply_profiles: bool,
        now_sec: f64,
    ) -> DispatchInput<'b, 'a> {
        DispatchInput {
            ready_fetch: &self.ready_fetch,
            ready_lightweight: &self.ready_lightweight,
            ready_compute: &self.ready_compute,
            unstarted_compute: &self.unstarted_compute,
            active,
            snapshot,
            auto_apply_profiles,
            now_sec,
        }
    }
}

/// Inputs required to refresh [`DrainController`] state for ready exclusive/giant derivations.
#[derive(Clone, Copy, Debug)]
pub struct DrainBarrierInput<'a> {
    pub dag: &'a BuildDag,
    pub admission: &'a AdmissionController,
    pub profiles: &'a BTreeMap<PkgKey, PkgProfile>,
    pub reprobe_keys: Option<&'a BTreeSet<PkgKey>>,
    pub active_builds: &'a [ActiveBuild],
    pub snapshot: &'a SystemSnapshot,
    pub host_threads: u16,
    pub host_mem_total: u64,
    pub auto_apply_profiles: bool,
    pub now_sec: f64,
}

/// Inputs for constructing an initial [`ActiveBuild`] record when a planned launch starts.
#[derive(Clone, Copy, Debug)]
pub struct ActiveBuildInit<'a> {
    pub node: &'a DagNode,
    pub launch: &'a PlannedLaunch,
    pub profile: Option<&'a PkgProfile>,
    pub caps: &'a HostCapabilities,
    pub pressure_band: PressureBand,
    pub concurrent_jobs_max: u16,
    pub started_unix: i64,
    pub auto_apply_profiles: bool,
}

/// Resolves total host memory bytes, preferring live snapshot telemetry and falling back to
/// probed [`HostCapabilities`].
pub fn resolve_host_mem_total(snapshot: &SystemSnapshot, caps: &HostCapabilities) -> u64 {
    if snapshot.mem.mem_total_bytes > 0 {
        snapshot.mem.mem_total_bytes
    } else {
        caps.mem_total_bytes
    }
}

/// Builds a stateless [`SizerCandidate`] from a [`DagNode`] and optional [`PkgProfile`].
pub fn node_to_sizer_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: Option<&BTreeSet<PkgKey>>,
    auto_apply_profiles: bool,
) -> SizerCandidate<'a> {
    let should_reprobe = auto_apply_profiles
        && node.mode_source != ModeSource::Manual
        && reprobe_keys.is_some_and(|keys| keys.contains(&node.pkg_key));
    let timing = resolve_node_timing(node.build_kind, profile, auto_apply_profiles);
    SizerCandidate {
        drv_path: &node.drv_path,
        mode: node.mode,
        mode_source: node.mode_source,
        build_kind: node.build_kind,
        profile,
        timing,
        manual_min_cores: node.manual_min_cores,
        manual_max_cores: node.manual_max_cores,
        retry_cores_cap: node.retry_constraint.as_ref().map(|c| c.cores),
        retry_mem_multiplier: node.retry_mem_multiplier(),
        critical_path_sec: node.critical_path_sec,
        downstream_critical_path_sec: node.downstream_critical_path_sec(),
        downstream_compute_count: node.downstream_compute_count,
        downstream_compute_work_sec: node.downstream_compute_work_sec,
        should_reprobe,
        is_mem_heavy: node.is_mem_heavy,
    }
}

/// Builds a [`LaunchCandidate`] from a [`DagNode`] and optional [`PkgProfile`].
pub fn node_to_launch_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: Option<&BTreeSet<PkgKey>>,
    auto_apply_profiles: bool,
    is_lightweight: bool,
) -> LaunchCandidate<'a> {
    LaunchCandidate {
        sizer: node_to_sizer_candidate(node, profile, reprobe_keys, auto_apply_profiles),
        is_lightweight,
        quiet_host: node.quiet_host,
        force_solo: node.force_solo(),
    }
}

/// Computes currently used active core footprint and the effective pool core budget
/// (`solo_core_budget` when a single active compute build intentionally exceeds `core_budget`,
/// otherwise `core_budget`).
pub fn compute_effective_cores<'a>(
    active_builds: impl IntoIterator<Item = &'a ActiveBuild>,
    admission: &AdmissionController,
    host_threads: u16,
) -> EffectiveCores {
    let mut cores_used_sum = 0u32;
    let mut active_compute = 0usize;
    for active in active_builds {
        cores_used_sum = cores_used_sum.saturating_add(u32::from(active.active_core_footprint()));
        if !active.is_fast_lane() {
            active_compute += 1;
        }
    }
    let cores_used = cores_used_sum.min(u32::from(u16::MAX)) as u16;
    let green_budget = admission.core_budget(host_threads);
    let solo_budget = admission.solo_core_budget(host_threads);
    let core_budget = if active_compute == 1 && cores_used > green_budget {
        solo_budget
    } else {
        green_budget
    };
    EffectiveCores {
        cores_used,
        core_budget,
    }
}

/// Updates `drain` for ready `Exclusive` derivations or memory-reservation giants, returning
/// `true` when the drain target changed.
pub fn update_drain_barrier_for(
    drain: &mut DrainController,
    input: &DrainBarrierInput<'_>,
) -> bool {
    let core_budget = input.admission.core_budget(input.host_threads);
    let ready_exclusives: Vec<DrvPath> = input
        .dag
        .ready_compute_candidates_for(core_budget)
        .into_iter()
        .filter(|n| n.mode.is_exclusive())
        .map(|n| n.drv_path.clone())
        .collect();

    if let Some(first_excl) = ready_exclusives.first() {
        let target_still_ready = matches!(
            drain.target(),
            DrainTarget::Exclusive(cur) if ready_exclusives.contains(cur)
        );
        if !target_still_ready {
            return drain.request_exclusive(first_excl.clone());
        }
        return false;
    }

    let mut changed = false;
    if matches!(drain.target(), DrainTarget::Exclusive(_)) {
        changed |= drain.clear();
    }

    let headroom = input
        .admission
        .compute_headroom(input.snapshot, input.active_builds);
    let top_compute = input
        .dag
        .ready_compute_candidates_for(core_budget)
        .into_iter()
        .next()
        .map(|n| {
            let prof = input.profiles.get(&n.pkg_key);
            let sc =
                node_to_sizer_candidate(n, prof, input.reprobe_keys, input.auto_apply_profiles);
            let bounds = resolve_core_bounds(
                &sc,
                core_budget,
                input.host_threads,
                input.host_mem_total,
                input.auto_apply_profiles,
            );
            let min_c = min_parallel_cores(&sc, bounds, core_budget, headroom.effective_ram_bytes);
            let min_mem = effective_admit_mem_bytes(&sc, min_c);
            (n.drv_path.clone(), min_mem, n.force_solo())
        });
    let top_job = top_compute
        .as_ref()
        .map(|(drv_path, min_mem_bytes, force_solo)| TopReadyJob {
            drv_path,
            min_mem_bytes: *min_mem_bytes,
            force_solo: *force_solo,
        });
    changed
        | drain.update_reservation(
            top_job,
            headroom.effective_ram_bytes,
            headroom.admit_budget_bytes,
            input.active_builds.len(),
            input.now_sec,
        )
}

/// Collects ready fetch, lightweight, and compute candidates plus unstarted compute lookahead
/// candidates, demoting lightweight nodes whose empirical profile disqualifies them and
/// re-sorting `ready_compute` by priority when any demotion occurred.
pub fn collect_ready_dispatch_candidates<'a>(
    dag: &'a BuildDag,
    profiles: &'a BTreeMap<PkgKey, PkgProfile>,
    reprobe_keys: Option<&BTreeSet<PkgKey>>,
    auto_apply_profiles: bool,
    pool_cores: u16,
) -> Option<DispatchBatchCandidates<'a>> {
    let pool_cores = pool_cores.max(1);
    let ready_fetch_nodes = dag.ready_fetch_candidates();
    let ready_lw_nodes = dag.ready_lightweight_candidates();
    let ready_compute_nodes = dag.ready_compute_candidates_for(pool_cores);
    if ready_fetch_nodes.is_empty() && ready_lw_nodes.is_empty() && ready_compute_nodes.is_empty() {
        return None;
    }

    let ready_fetch: Vec<LaunchCandidate<'a>> = ready_fetch_nodes
        .iter()
        .map(|n| {
            node_to_launch_candidate(
                n,
                profiles.get(&n.pkg_key),
                reprobe_keys,
                auto_apply_profiles,
                false,
            )
        })
        .collect();

    let mut ready_lightweight: Vec<LaunchCandidate<'a>> = Vec::with_capacity(ready_lw_nodes.len());
    let mut ready_compute: Vec<LaunchCandidate<'a>> = Vec::with_capacity(ready_compute_nodes.len());
    let mut demoted_any_lightweight = false;

    for n in ready_lw_nodes {
        let profile = profiles.get(&n.pkg_key);
        let still_lightweight = n.is_active_lightweight()
            && n.mode == ScheduleMode::Parallel
            && !profile_disqualifies_lightweight(profile);
        if still_lightweight {
            ready_lightweight.push(node_to_launch_candidate(
                n,
                profile,
                reprobe_keys,
                auto_apply_profiles,
                true,
            ));
        } else {
            ready_compute.push(node_to_launch_candidate(
                n,
                profile,
                reprobe_keys,
                auto_apply_profiles,
                false,
            ));
            demoted_any_lightweight = true;
        }
    }

    for n in ready_compute_nodes {
        ready_compute.push(node_to_launch_candidate(
            n,
            profiles.get(&n.pkg_key),
            reprobe_keys,
            auto_apply_profiles,
            false,
        ));
    }

    if demoted_any_lightweight {
        let nominal_c = pool_min_parallel_cores(pool_cores);
        ready_compute.sort_by(|a, b| {
            let pa = a.sizer.effective_priority_sec(
                pool_cores,
                if a.sizer.mode.is_single_core() {
                    1
                } else {
                    nominal_c
                },
            );
            let pb = b.sizer.effective_priority_sec(
                pool_cores,
                if b.sizer.mode.is_single_core() {
                    1
                } else {
                    nominal_c
                },
            );
            pb.total_cmp(&pa)
                .then_with(|| a.sizer.drv_path.cmp(b.sizer.drv_path))
        });
    }

    let unstarted_compute: Vec<SizerCandidate<'a>> = dag
        .unstarted_compute_nodes_for(pool_cores)
        .into_iter()
        .map(|n| {
            node_to_sizer_candidate(
                n,
                profiles.get(&n.pkg_key),
                reprobe_keys,
                auto_apply_profiles,
            )
        })
        .collect();

    Some(DispatchBatchCandidates {
        ready_fetch,
        ready_lightweight,
        ready_compute,
        unstarted_compute,
    })
}

/// Constructs an initial [`ActiveBuild`] record for a newly launched derivation.
pub fn build_active_build_record(init: ActiveBuildInit<'_>) -> ActiveBuild {
    let live_timing =
        resolve_node_timing(init.node.build_kind, init.profile, init.auto_apply_profiles);
    let est_wall_sec = live_timing.wall_sec_at(init.launch.cores);
    let is_mem_heavy = !init.launch.is_lightweight
        && init.node.mode != ScheduleMode::Fetch
        && init
            .caps
            .is_mem_heavy(init.launch.estimated_commit_bytes, init.profile);

    ActiveBuild {
        drv_path: init.node.drv_path.clone(),
        pkg_key: init.node.pkg_key.clone(),
        mode: init.node.mode,
        mode_source: init.node.mode_source,
        accelerator: init.node.accelerator,
        quiet_host: init.node.quiet_host,
        force_solo: init.node.force_solo(),
        is_mem_heavy,
        is_lightweight: init.launch.is_lightweight,
        assigned_cores: init.launch.cores,
        effective_core_footprint: init.launch.effective_core_footprint,
        predicted_peak_bytes: init.launch.estimated_commit_bytes,
        live_commit_bytes: 0,
        ram_commit_bytes: 0,
        est_wall_sec,
        slack_sec: 0.0,
        phase_profile: None,
        phase_started_elapsed_sec: 0.0,
        started_unix: init.started_unix,
        elapsed_sec: 0.0,
        current_phase: None,
        in_safe_tail: false,
        attempt: init.node.next_attempt(),
        concurrent_jobs_max: init.concurrent_jobs_max,
        pressure_band_at_start: init.pressure_band,
        preempting: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::policy::{BudgetsConfig, QuietGateConfig};
    use crate::dag::graph::DagNodeSpec;
    use crate::types::{
        Accelerator, BuildKind, DrvMeta, GIB, MIB, MemInfo, NodeState, PsiMetric, SystemSnapshot,
    };

    fn drv(id: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{id}-1.0.drv"
        ))
    }

    fn meta(drv_path: &DrvPath, name: &str) -> DrvMeta {
        DrvMeta {
            drv_path: drv_path.clone(),
            name: format!("{name}-1.0"),
            pname: name.to_owned(),
            version: "1.0".to_owned(),
            system: "x86_64-linux".to_owned(),
            builder: "/bin/sh".to_owned(),
            builder_args: Vec::new(),
            outputs: BTreeMap::new(),
            input_drvs: BTreeMap::new(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    fn spec(
        drv_path: &DrvPath,
        name: &str,
        mode: ScheduleMode,
        is_lightweight: bool,
        est_wall_sec: f64,
    ) -> DagNodeSpec {
        DagNodeSpec {
            drv_path: drv_path.clone(),
            pkg_key: PkgKey::from(name),
            mode,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            build_kind: if is_lightweight {
                BuildKind::Lightweight
            } else {
                BuildKind::Standard
            },
            is_lightweight,
            manual_min_cores: None,
            manual_max_cores: None,
            timing: BuildKind::Standard.initial_timing(),
            max_retries: 1,
            is_mem_heavy: false,
            matched_rule: None,
            est_wall_sec: Some(est_wall_sec),
            explicit_outputs: vec!["out".to_owned()],
        }
    }

    #[test]
    fn collect_ready_dispatch_candidates_demotes_heavy_lightweight_and_resorts() {
        let lw_ok = drv("lw-ok");
        let lw_demoted = drv("lw-demoted");
        let comp = drv("comp");
        let metas = BTreeMap::from([
            (lw_ok.clone(), meta(&lw_ok, "lw-ok")),
            (lw_demoted.clone(), meta(&lw_demoted, "lw-demoted")),
            (comp.clone(), meta(&comp, "comp")),
        ]);
        let specs = BTreeMap::from([
            (
                lw_ok.clone(),
                spec(&lw_ok, "lw-ok", ScheduleMode::Parallel, true, 1.0),
            ),
            (
                lw_demoted.clone(),
                spec(&lw_demoted, "lw-demoted", ScheduleMode::Parallel, true, 1.0),
            ),
            (
                comp.clone(),
                spec(&comp, "comp", ScheduleMode::Parallel, false, 30.0),
            ),
        ]);
        let dag = BuildDag::new(
            &[lw_ok.clone(), lw_demoted.clone(), comp.clone()],
            &metas,
            specs,
            None,
            16,
        )
        .unwrap();

        // Empirical profile disqualifies `lw-demoted` from lightweight (large peak commit)
        // and sets long timing so it sorts ahead of `comp` once promoted into `ready_compute`.
        let profiles = BTreeMap::from([(
            PkgKey::from("lw-demoted"),
            PkgProfile {
                pkg_key: PkgKey::from("lw-demoted"),
                sample_count: 3,
                serial_sec: 40.0,
                parallel_work_sec: 400.0,
                peak_active_cores: Some(8.0),
                max_useful_cores: None,
                peak_commit_bytes: Some(4 * GIB),
                p95_peak_swap_bytes: None,
                base_mem_bytes: Some(GIB),
                mem_per_core_bytes: Some(512 * MIB),
                single_point_ref_cores: Some(8),
                is_calibrated: false,
                max_tested_cores: Some(8),
                oversubscription_max: None,
                is_oversubscriber: false,
                observed_mode: Some(ScheduleMode::Parallel),
                observed_pgo: false,
                accelerator: Accelerator::None,
                flaky_rate: 0.0,
                consecutive_clean_passes: 3,
                oom_rate: 0.0,
                last_oom_cores: None,
                last_oom_host_mem_bytes: None,
                confidence: 0.8,
                builds_since_mode_change: 3,
                updated_at: 1000,
            },
        )]);

        let batch =
            collect_ready_dispatch_candidates(&dag, &profiles, None, true, 16).expect("ready");
        assert_eq!(batch.ready_lightweight.len(), 1);
        assert_eq!(batch.ready_lightweight[0].sizer.drv_path, &lw_ok);
        assert_eq!(batch.ready_compute.len(), 2);
        assert_eq!(batch.ready_compute[0].sizer.drv_path, &lw_demoted);
        assert_eq!(batch.ready_compute[1].sizer.drv_path, &comp);
        assert_eq!(batch.unstarted_compute.len(), 1);
    }

    #[test]
    fn update_drain_barrier_for_tracks_exclusive_and_clears_back_to_none() {
        let excl = drv("excl");
        let par = drv("par");
        let metas = BTreeMap::from([
            (excl.clone(), meta(&excl, "excl")),
            (par.clone(), meta(&par, "par")),
        ]);
        let specs = BTreeMap::from([
            (
                excl.clone(),
                spec(&excl, "excl", ScheduleMode::Exclusive, false, 60.0),
            ),
            (
                par.clone(),
                spec(&par, "par", ScheduleMode::Parallel, false, 20.0),
            ),
        ]);
        let mut dag = BuildDag::new(&[excl.clone(), par.clone()], &metas, specs, None, 16).unwrap();

        let caps = HostCapabilities {
            host_threads: 16,
            online_threads: 16,
            mem_total_bytes: 64 * GIB,
            ..Default::default()
        };
        let admission = AdmissionController::new(BudgetsConfig::default(), caps);
        let mut drain = DrainController::new(QuietGateConfig::default());
        let snapshot = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 64 * GIB,
                mem_available_bytes: 48 * GIB,
                ..Default::default()
            },
            psi_memory: PsiMetric::default(),
            host_threads: 16,
            ..Default::default()
        };
        let profiles = BTreeMap::new();

        let changed = update_drain_barrier_for(
            &mut drain,
            &DrainBarrierInput {
                dag: &dag,
                admission: &admission,
                profiles: &profiles,
                reprobe_keys: None,
                active_builds: &[],
                snapshot: &snapshot,
                host_threads: 16,
                host_mem_total: 64 * GIB,
                auto_apply_profiles: true,
                now_sec: 1.0,
            },
        );
        assert!(changed);
        assert_eq!(drain.target(), &DrainTarget::Exclusive(excl.clone()));

        // Once the exclusive node starts running, no ready exclusives remain and drain clears.
        let excl_node = dag.node(&excl).unwrap();
        let active_excl = build_active_build_record(ActiveBuildInit {
            node: excl_node,
            launch: &PlannedLaunch {
                drv_path: excl.clone(),
                mode: ScheduleMode::Exclusive,
                is_lightweight: false,
                cores: 16,
                estimated_commit_bytes: 2 * GIB,
                effective_core_footprint: 16,
                uses_arc_reclaim: false,
                solo_with_swap: false,
                forced_progress: false,
                reason: "exclusive",
            },
            profile: None,
            caps: &HostCapabilities {
                host_threads: 16,
                mem_total_bytes: 64 * GIB,
                ..Default::default()
            },
            pressure_band: PressureBand::Green,
            concurrent_jobs_max: 1,
            started_unix: 1000,
            auto_apply_profiles: true,
        });
        assert!(matches!(excl_node.state, NodeState::Ready));
        dag.mark_started(&excl, active_excl).unwrap();

        let active_vec: Vec<ActiveBuild> = dag.active_builds().into_iter().cloned().collect();
        let cleared = update_drain_barrier_for(
            &mut drain,
            &DrainBarrierInput {
                dag: &dag,
                admission: &admission,
                profiles: &profiles,
                reprobe_keys: None,
                active_builds: &active_vec,
                snapshot: &snapshot,
                host_threads: 16,
                host_mem_total: 64 * GIB,
                auto_apply_profiles: true,
                now_sec: 2.0,
            },
        );
        assert!(cleared);
        assert_eq!(drain.target(), &DrainTarget::None);
    }
}
