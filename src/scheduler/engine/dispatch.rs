use std::sync::Arc;

use anyhow::{Context, Result};

use crate::control::admission::PlannedLaunch;
use crate::nix::gcroot::allocate_link_path;
use crate::scheduler::dispatch_common::{
    ActiveBuildInit, DrainBarrierInput, build_active_build_record,
    collect_ready_dispatch_candidates, resolve_host_mem_total, update_drain_barrier_for,
};
use crate::types::{ActiveBuild, BuildRequest, DeferReason, ModeSource, ScheduleMode, UiEvent};

use super::tracker::{RunningBuildTracker, TrackerInit};
use super::{RunState, SchedulerEngine, scale_phase_profile};

impl SchedulerEngine {
    pub(super) fn try_dispatch(&mut self, state: &mut RunState, now_sec: f64) -> Result<()> {
        let host_threads = state.caps.host_threads.max(1);
        let host_mem_total = resolve_host_mem_total(&state.snapshot, &state.caps);
        let auto_apply = self.config.policy.auto_apply_profiles;

        let active_vec: Vec<ActiveBuild> = state.dag.active_builds().into_iter().cloned().collect();
        let drain_changed = update_drain_barrier_for(
            &mut state.drain,
            &DrainBarrierInput {
                dag: &state.dag,
                admission: &state.admission,
                profiles: &state.profiles,
                reprobe_keys: Some(&state.reprobe_keys),
                active_builds: &active_vec,
                snapshot: &state.snapshot,
                host_threads,
                host_mem_total,
                auto_apply_profiles: auto_apply,
                now_sec,
            },
        );
        self.emit_drain_change(state, drain_changed);

        let pool_cores = state.admission.core_budget(host_threads);
        let plan = {
            let Some(candidates) = collect_ready_dispatch_candidates(
                &state.dag,
                &state.profiles,
                Some(&state.reprobe_keys),
                auto_apply,
                pool_cores,
            ) else {
                state.last_defer_reason = None;
                return Ok(());
            };
            state.admission.plan_next_launches(
                candidates.as_dispatch_input(&active_vec, &state.snapshot, auto_apply, now_sec),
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
        let (mut active, outputs) = {
            let node = state.dag.node(&drv).expect("ready drv exists");
            let active = build_active_build_record(ActiveBuildInit {
                node,
                launch: &launch,
                profile: state.profiles.get(&node.pkg_key),
                caps: &state.caps,
                pressure_band: state.admission.band(),
                concurrent_jobs_max: new_concurrency,
                started_unix: now_unix,
                auto_apply_profiles: self.config.policy.auto_apply_profiles,
            });
            (active, node.required_outputs.clone())
        };
        active.phase_profile = state
            .phase_profiles
            .get(&active.pkg_key)
            .map(|p| scale_phase_profile(p, active.est_wall_sec));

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
