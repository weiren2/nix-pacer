use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::config::matcher::profile_disqualifies_lightweight;
use crate::control::admission::{
    AdmissionController, DispatchInput, LaunchCandidate, PlannedLaunch,
};
use crate::control::drain::TopReadyJob;
use crate::control::sizer::{
    SizerCandidate, effective_admit_mem_bytes, min_parallel_cores, pool_min_parallel_cores,
    resolve_core_bounds,
};
use crate::dag::graph::{BuildDag, DagNode};
use crate::nix::gcroot::allocate_link_path;
use crate::scheduler::classify::resolve_node_timing;
use crate::types::{
    ActiveBuild, BuildRequest, DeferReason, DrainTarget, DrvPath, ModeSource, PkgKey, PkgProfile,
    ScheduleMode, UiEvent,
};

use super::tracker::{RunningBuildTracker, TrackerInit};
use super::{RunState, SchedulerEngine, scale_phase_profile};

struct DispatchCandidates<'a> {
    ready_fetch: Vec<LaunchCandidate<'a>>,
    ready_lightweight: Vec<LaunchCandidate<'a>>,
    ready_compute: Vec<LaunchCandidate<'a>>,
    unstarted_compute: Vec<SizerCandidate<'a>>,
}

impl SchedulerEngine {
    pub(super) fn try_dispatch(&mut self, state: &mut RunState, now_sec: f64) -> Result<()> {
        let host_threads = state.caps.host_threads.max(1);
        let host_mem_total = if state.snapshot.mem.mem_total_bytes > 0 {
            state.snapshot.mem.mem_total_bytes
        } else {
            state.caps.mem_total_bytes
        };
        let auto_apply = self.config.policy.auto_apply_profiles;

        let active_vec: Vec<ActiveBuild> = state.dag.active_builds().into_iter().cloned().collect();
        self.update_drain_barrier(state, &active_vec, host_threads, host_mem_total, now_sec);

        let pool_cores = state.admission.core_budget(host_threads);
        let plan = {
            let Some(candidates) = collect_dispatch_candidates(
                &state.dag,
                &state.profiles,
                &state.reprobe_keys,
                auto_apply,
                pool_cores,
            ) else {
                state.last_defer_reason = None;
                return Ok(());
            };
            state.admission.plan_next_launches(
                DispatchInput {
                    ready_fetch: &candidates.ready_fetch,
                    ready_lightweight: &candidates.ready_lightweight,
                    ready_compute: &candidates.ready_compute,
                    unstarted_compute: &candidates.unstarted_compute,
                    active: &active_vec,
                    snapshot: &state.snapshot,
                    auto_apply_profiles: auto_apply,
                    now_sec,
                },
                &mut state.drain,
            )
        };

        let has_compute_launch = plan
            .launches
            .iter()
            .any(|l| l.mode != ScheduleMode::Fetch && !l.is_lightweight);
        state.last_defer_reason = if has_compute_launch {
            None
        } else {
            plan.defer_reason
        };

        if plan.defer_reason == Some(DeferReason::MemoryExhaustedHalt) {
            let should_warn = state
                .last_exhaustion_warn_sec
                .is_none_or(|t| now_sec - t >= 30.0);
            if should_warn {
                state.last_exhaustion_warn_sec = Some(now_sec);
                self.ui.on_event(&UiEvent::Warning {
                    message: "memory/swap near exhaustion; pausing dispatches until host headroom recovers".to_owned(),
                });
            }
        }

        let batch_len = plan.launches.len();
        let initially_idle = active_vec.is_empty();
        for (active_count_before, launch) in (active_vec.len()..).zip(plan.launches) {
            self.launch_admitted_build(
                state,
                active_count_before,
                initially_idle && batch_len == 1,
                launch,
                now_sec,
            )?;
        }

        Ok(())
    }

    fn update_drain_barrier(
        &mut self,
        state: &mut RunState,
        active_vec: &[ActiveBuild],
        host_threads: u16,
        host_mem_total: u64,
        now_sec: f64,
    ) {
        let core_budget = state.admission.core_budget(host_threads);
        let ready_exclusives: Vec<DrvPath> = state
            .dag
            .ready_compute_candidates_for(core_budget)
            .into_iter()
            .filter(|n| n.mode.is_exclusive())
            .map(|n| n.drv_path.clone())
            .collect();

        if let Some(first_excl) = ready_exclusives.first() {
            let target_still_ready = matches!(
                state.drain.target(),
                DrainTarget::Exclusive(cur) if ready_exclusives.contains(cur)
            );
            if !target_still_ready {
                let changed = state.drain.request_exclusive(first_excl.clone());
                self.emit_drain_change(state, changed);
            }
            return;
        }

        if matches!(state.drain.target(), DrainTarget::Exclusive(_)) {
            let changed = state.drain.clear();
            self.emit_drain_change(state, changed);
        }

        let auto_apply = self.config.policy.auto_apply_profiles;
        let headroom = state
            .admission
            .compute_headroom(&state.snapshot, active_vec);
        let top_compute = state
            .dag
            .ready_compute_candidates_for(core_budget)
            .into_iter()
            .next()
            .map(|n| {
                let prof = state.profiles.get(&n.pkg_key);
                let sc = node_sizer_candidate(n, prof, &state.reprobe_keys, auto_apply);
                let bounds =
                    resolve_core_bounds(&sc, core_budget, host_threads, host_mem_total, auto_apply);
                let min_c =
                    min_parallel_cores(&sc, bounds, core_budget, headroom.effective_ram_bytes);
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
        let changed = state.drain.update_reservation(
            top_job,
            headroom.effective_ram_bytes,
            headroom.admit_budget_bytes,
            active_vec.len(),
            now_sec,
        );
        self.emit_drain_change(state, changed);
    }

    fn launch_admitted_build(
        &mut self,
        state: &mut RunState,
        active_count_before: usize,
        is_sole_launch: bool,
        launch: PlannedLaunch,
        now_sec: f64,
    ) -> Result<()> {
        let now_unix = state.now_unix(now_sec);
        let now_ms = state.now_unix_ms(now_sec);
        let drv = launch.drv_path.clone();
        let new_concurrency = (active_count_before + 1).min(usize::from(u16::MAX)) as u16;
        let (active, outputs) = {
            let node = state.dag.node(&drv).expect("ready drv exists");
            let active = build_active_record(
                node,
                &launch,
                state,
                new_concurrency,
                now_unix,
                self.config.policy.auto_apply_profiles,
            );
            (active, node.required_outputs.clone())
        };
        let is_solo = active.force_solo || is_sole_launch;
        let out_link = self.config.gcroot_dir.as_deref().map(allocate_link_path);

        let drain_changed = state.drain.on_launched(&drv);
        self.emit_drain_change(state, drain_changed);
        state.admission.record_planned_launch(&launch, now_sec);
        // Consume the reprobe token at launch (not completion) so sibling derivations sharing
        // `pkg_key` cannot spawn concurrent duplicate parallel probes.
        if self.config.policy.auto_apply_profiles && active.mode_source != ModeSource::Manual {
            state.reprobe_keys.remove(&active.pkg_key);
        }

        // Retroactively raise `concurrent_jobs_max` on already-running siblings so `ProcSolo`
        // attribution invalidation and `Unknown` failure retry eligibility reflect true overlap.
        for running_drv in state.running_trackers.keys() {
            let _ = state.dag.update_active_build(running_drv, |a| {
                a.concurrent_jobs_max = a.concurrent_jobs_max.max(new_concurrency);
            });
        }

        let pkg_key = active.pkg_key.clone();
        let mode = active.mode;
        let attempt = active.attempt;
        let cores = active.assigned_cores;
        let started_event = UiEvent::BuildStarted {
            drv_path: drv.clone(),
            pkg_key: pkg_key.clone(),
            mode,
            mode_source: active.mode_source,
            accelerator: active.accelerator,
            quiet_host: active.quiet_host,
            is_mem_heavy: active.is_mem_heavy,
            cores,
            attempt,
        };

        state
            .dag
            .mark_started(&drv, active)
            .context("failed to transition DAG node to Running")?;
        self.ui.on_event(&started_event);

        let child_cancel = state.engine_cancel.child_token();
        let task_cancel = child_cancel.clone();
        state.running_trackers.insert(
            drv.clone(),
            RunningBuildTracker::new(TrackerInit {
                drv_path: drv.clone(),
                pkg_key,
                child_cancel,
                out_link: out_link.clone(),
                started_unix: now_unix,
                started_ms: now_ms,
                host_threads: state.caps.host_threads.max(1),
                slice_oom_kills_at_start: state.snapshot.nix_build_slice_oom_kills,
            }),
        );

        let req = BuildRequest {
            drv_path: drv.clone(),
            outputs,
            cores,
            mode,
            attempt,
            is_solo,
            out_link,
            extra_args: self.config.extra_args.clone(),
        };
        let backend = Arc::clone(&self.backend);
        let tx = state.worker_tx.clone();
        let drv_clone = drv.clone();
        let handle = state.join_set.spawn(async move {
            let res = backend.run_build(req, tx, task_cancel).await;
            (drv_clone, res)
        });
        state.task_drvs.insert(handle.id(), drv);
        Ok(())
    }
}

fn collect_dispatch_candidates<'a>(
    dag: &'a BuildDag,
    profiles: &'a BTreeMap<PkgKey, PkgProfile>,
    reprobe_keys: &BTreeSet<PkgKey>,
    auto_apply: bool,
    pool_cores: u16,
) -> Option<DispatchCandidates<'a>> {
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
            node_launch_candidate(n, profiles.get(&n.pkg_key), reprobe_keys, auto_apply, false)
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
            ready_lightweight.push(node_launch_candidate(
                n,
                profile,
                reprobe_keys,
                auto_apply,
                true,
            ));
        } else {
            ready_compute.push(node_launch_candidate(
                n,
                profile,
                reprobe_keys,
                auto_apply,
                false,
            ));
            demoted_any_lightweight = true;
        }
    }

    for n in ready_compute_nodes {
        ready_compute.push(node_launch_candidate(
            n,
            profiles.get(&n.pkg_key),
            reprobe_keys,
            auto_apply,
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
        .map(|n| node_sizer_candidate(n, profiles.get(&n.pkg_key), reprobe_keys, auto_apply))
        .collect();

    Some(DispatchCandidates {
        ready_fetch,
        ready_lightweight,
        ready_compute,
        unstarted_compute,
    })
}

fn build_active_record(
    node: &DagNode,
    launch: &PlannedLaunch,
    state: &RunState,
    new_concurrency: u16,
    now_unix: i64,
    auto_apply_profiles: bool,
) -> ActiveBuild {
    let profile = state.profiles.get(&node.pkg_key);
    let live_timing = resolve_node_timing(node.build_kind, profile, auto_apply_profiles);
    let est_wall_sec = live_timing.wall_sec_at(launch.cores);
    let is_mem_heavy = !launch.is_lightweight
        && node.mode != ScheduleMode::Fetch
        && state
            .caps
            .is_mem_heavy(launch.estimated_commit_bytes, profile);

    let phase_profile = state
        .phase_profiles
        .get(&node.pkg_key)
        .map(|p| scale_phase_profile(p, est_wall_sec));

    ActiveBuild {
        drv_path: node.drv_path.clone(),
        pkg_key: node.pkg_key.clone(),
        mode: node.mode,
        mode_source: node.mode_source,
        accelerator: node.accelerator,
        quiet_host: node.quiet_host,
        force_solo: node.force_solo(),
        is_mem_heavy,
        is_lightweight: launch.is_lightweight,
        assigned_cores: launch.cores,
        effective_core_footprint: launch.effective_core_footprint,
        predicted_peak_bytes: launch.estimated_commit_bytes,
        live_commit_bytes: 0,
        ram_commit_bytes: 0,
        est_wall_sec,
        slack_sec: 0.0,
        phase_profile,
        phase_started_elapsed_sec: 0.0,
        started_unix: now_unix,
        elapsed_sec: 0.0,
        current_phase: None,
        in_safe_tail: false,
        attempt: node.next_attempt(),
        concurrent_jobs_max: new_concurrency,
        pressure_band_at_start: state.admission.band(),
        preempting: false,
    }
}

pub(super) fn compute_effective_cores(
    active_builds: &[ActiveBuild],
    admission: &AdmissionController,
    host_threads: u16,
) -> (u16, u16) {
    let cores_used = active_builds
        .iter()
        .map(|a| u32::from(a.active_core_footprint()))
        .sum::<u32>()
        .min(u32::from(u16::MAX)) as u16;
    let active_compute = active_builds.iter().filter(|a| !a.is_fast_lane()).count();
    let green_budget = admission.core_budget(host_threads);
    let solo_budget = admission.solo_core_budget(host_threads);
    let core_budget = if active_compute == 1 && cores_used > green_budget {
        solo_budget
    } else {
        green_budget
    };
    (cores_used, core_budget)
}

pub(super) fn node_sizer_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: &BTreeSet<PkgKey>,
    auto_apply_profiles: bool,
) -> SizerCandidate<'a> {
    let should_reprobe = auto_apply_profiles
        && node.mode_source != ModeSource::Manual
        && reprobe_keys.contains(&node.pkg_key);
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

pub(super) fn node_launch_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    reprobe_keys: &BTreeSet<PkgKey>,
    auto_apply_profiles: bool,
    is_lightweight: bool,
) -> LaunchCandidate<'a> {
    LaunchCandidate {
        sizer: node_sizer_candidate(node, profile, reprobe_keys, auto_apply_profiles),
        is_lightweight,
        quiet_host: node.quiet_host,
        force_solo: node.force_solo(),
    }
}
