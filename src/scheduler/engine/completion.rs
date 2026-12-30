use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};

use crate::config::matcher::{detect_fod, is_empirical_applicable};
use crate::dag::graph::BuildDag;
use crate::nix::gcroot::GcRootGuard;
use crate::profiler::aggregator::{
    ROLLING_WINDOW, aggregate_profile_with_fallback, should_reprobe_parallelism,
};
use crate::scheduler::classify::{
    FailureInput, active_phase_tail, classify_failure_report, classify_to_dag_spec,
    detect_parallel_make_race, resolve_node_timing,
};
use crate::scheduler::retry::{RetryDecision, RetryDecisionInput, decide_retry};
use crate::types::{
    ActiveBuild, AttributionSource, BuildKind, BuildMetrics, BuildOutcome, BuildSample,
    DetectedFlags, DrvPath, DrvStateRecord, DrvStateStatus, FailureClass, FailureReport, NodeState,
    OomAttributionSource, PhaseSpan, PkgKey, PkgProfile, TelemetryCompleteness, UiEvent,
};

use super::tracker::{
    FailureLogMetadata, RunningBuildTracker, SampleMeta, build_sample_record, merge_telemetry,
    write_failure_log,
};
use super::{
    AbortReason, CompletedBuildSummary, RunState, SchedulerEngine, build_pkg_phase_progress_profile,
};

const KERNEL_OOM_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

struct CompletedNodeSnapshot {
    pkg_key: PkgKey,
    active: ActiveBuild,
    prev_failure_class: Option<FailureClass>,
    prev_tail_hash: Option<String>,
    max_retries: u8,
}

struct CompletionContext {
    active: ActiveBuild,
    started_ms: i64,
    finished_ms: i64,
    now_unix: i64,
    phase_timeline: Option<Vec<PhaseSpan>>,
}

fn snapshot_completed_node(dag: &BuildDag, drv_path: &DrvPath) -> Result<CompletedNodeSnapshot> {
    let node = dag.node(drv_path).expect("completed node exists");
    let NodeState::Running(active) = &node.state else {
        anyhow::bail!(
            "expected node {drv_path} in Running state on completion, found {:?}",
            node.state
        );
    };
    Ok(CompletedNodeSnapshot {
        pkg_key: node.pkg_key.clone(),
        active: active.clone(),
        prev_failure_class: node.retry_constraint.as_ref().map(|c| c.prev_failure_class),
        prev_tail_hash: node.prev_tail_hash().map(str::to_owned),
        max_retries: node.effective_max_retries(),
    })
}

impl SchedulerEngine {
    pub(super) async fn handle_build_completion(
        &mut self,
        tracker: RunningBuildTracker,
        mut outcome: BuildOutcome,
        state: &mut RunState,
        now_sec: f64,
    ) -> Result<Option<AbortReason>> {
        self.probe.evict_drv_cgroup(&tracker.drv_hash);
        let now_unix = state.now_unix(now_sec);
        let finished_ms = state.now_unix_ms(now_sec).max(tracker.started_ms);
        let drv_path = tracker.drv_path.clone();
        let out_link_guard = tracker
            .out_link
            .clone()
            .map(GcRootGuard::from_existing_link);
        let run_shutting_down = state.shutting_down || state.engine_cancel.graceful.is_cancelled();

        // Always clear `preempt_in_flight` even if the victim raced ahead and succeeded or failed.
        if tracker.preempted {
            state.admission.on_preemption_complete(&drv_path, now_sec);
            if !outcome.succeeded && outcome.cancelled {
                self.handle_preempted_completion(
                    &tracker,
                    &mut outcome,
                    state,
                    now_unix,
                    finished_ms,
                )?;
                drop(out_link_guard);
                return Ok(None);
            }
        }

        let snap = snapshot_completed_node(&state.dag, &drv_path)?;
        merge_telemetry(
            &tracker,
            &snap.active,
            self.probe.cgroup_attribution_available(),
            &mut outcome,
        );

        if (run_shutting_down || outcome.cancelled) && !outcome.succeeded {
            self.handle_interrupted_completion(
                state,
                &drv_path,
                snap.pkg_key,
                snap.active.attempt,
                now_unix,
            );
            drop(out_link_guard);
            return Ok(None);
        }

        let phase_timeline = tracker.resolve_phase_timeline(
            finished_ms,
            &outcome.phase_timeline,
            &outcome.phase_durations,
        );
        let ctx = CompletionContext {
            active: snap.active,
            started_ms: tracker.started_ms,
            finished_ms,
            now_unix,
            phase_timeline,
        };

        if outcome.succeeded {
            self.handle_succeeded_build(
                state,
                ctx,
                &outcome,
                snap.prev_failure_class,
                out_link_guard,
            )?;
            return Ok(None);
        }

        drop(out_link_guard);
        self.handle_failed_build(
            state,
            &tracker,
            ctx,
            &mut outcome,
            snap.prev_tail_hash.as_deref(),
            snap.max_retries,
        )
        .await
    }

    fn handle_preempted_completion(
        &mut self,
        tracker: &RunningBuildTracker,
        outcome: &mut BuildOutcome,
        state: &mut RunState,
        now_unix: i64,
        finished_ms: i64,
    ) -> Result<()> {
        let drv_path = &tracker.drv_path;
        state.preemptions += 1;
        let active = state
            .dag
            .mark_preempted(drv_path)
            .context("failed to mark preempted build Ready")?;
        merge_telemetry(
            tracker,
            &active,
            self.probe.cgroup_attribution_available(),
            outcome,
        );
        let phase_timeline = tracker.resolve_phase_timeline(
            finished_ms,
            &outcome.phase_timeline,
            &outcome.phase_durations,
        );
        let node = state.dag.node(drv_path).expect("preempted node exists");
        let sample = build_sample_record(
            state.run_id,
            node,
            &active,
            outcome,
            &state.caps,
            SampleMeta {
                preempted: true,
                succeeded: false,
                failure_class: None,
                flaky_pass: false,
                finished_at: now_unix,
                started_ms: tracker.started_ms,
                finished_ms,
                phase_timeline,
                log_path: None,
            },
        );
        self.store
            .insert_build_sample(&sample)
            .context("failed to store preempted sample")?;
        self.ui.on_event(&UiEvent::BuildPreempted {
            drv_path: drv_path.clone(),
            pkg_key: active.pkg_key,
            reason: "CRITICAL memory pressure".to_owned(),
        });
        Ok(())
    }

    fn handle_interrupted_completion(
        &mut self,
        state: &mut RunState,
        drv_path: &DrvPath,
        pkg_key: PkgKey,
        attempt: u8,
        now_unix: i64,
    ) {
        let _ = state.dag.mark_preempted(drv_path);
        let state_rec = DrvStateRecord {
            drv_path: drv_path.clone(),
            pkg_key,
            status: DrvStateStatus::Interrupted,
            attempts: u32::from(attempt),
            last_failure_class: None,
            last_tail_hash: None,
            last_error_excerpt: Some("interrupted by signal".to_owned()),
            updated_at: now_unix,
        };
        let _ = self.store.upsert_drv_state(&state_rec);
    }

    fn handle_succeeded_build(
        &mut self,
        state: &mut RunState,
        ctx: CompletionContext,
        outcome: &BuildOutcome,
        prev_failure_class: Option<FailureClass>,
        out_link_guard: Option<GcRootGuard>,
    ) -> Result<()> {
        let drv_path = &ctx.active.drv_path;
        let pkg_key = &ctx.active.pkg_key;
        let retry_count = ctx.active.attempt.saturating_sub(1);
        let flaky_pass =
            retry_count > 0 && prev_failure_class == Some(FailureClass::TransientFlaky);
        let peak_mem = outcome
            .cgroup_summary
            .as_ref()
            .and_then(|c| c.peak_total_mem_bytes);
        let peak_swap = outcome
            .cgroup_summary
            .as_ref()
            .and_then(|c| c.peak_swap_bytes);

        let sample = {
            let node = state.dag.node(drv_path).expect("succeeded node exists");
            build_sample_record(
                state.run_id,
                node,
                &ctx.active,
                outcome,
                &state.caps,
                SampleMeta {
                    preempted: false,
                    succeeded: true,
                    failure_class: None,
                    flaky_pass,
                    finished_at: ctx.now_unix,
                    started_ms: ctx.started_ms,
                    finished_ms: ctx.finished_ms,
                    phase_timeline: ctx.phase_timeline,
                    log_path: None,
                },
            )
        };

        let _promoted = state
            .dag
            .mark_realized(
                drv_path,
                BuildMetrics {
                    wall_sec: outcome.wall_sec,
                    peak_total_mem_bytes: peak_mem,
                    peak_swap_bytes: peak_swap,
                    assigned_cores: ctx.active.assigned_cores,
                    attempts: ctx.active.attempt,
                },
            )
            .context("failed to mark DAG node Realized")?;

        if drv_path == &state.top_drv {
            let resolved = outcome
                .realized_outputs
                .get("out")
                .or_else(|| outcome.realized_outputs.values().next())
                .cloned()
                .or_else(|| {
                    out_link_guard
                        .as_ref()
                        .and_then(GcRootGuard::resolved_store_path)
                });
            if resolved.is_some() {
                state.top_realized_out_path = resolved;
            }
            if let Some(guard) = out_link_guard {
                state.top_gcroot = Some(guard);
            }
        } else if let Some(guard) = out_link_guard {
            state.intermediate_gcroots.push(guard);
        }

        let drv_state = DrvStateRecord {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            status: DrvStateStatus::Realized,
            attempts: u32::from(ctx.active.attempt),
            last_failure_class: None,
            last_tail_hash: None,
            last_error_excerpt: None,
            updated_at: ctx.now_unix,
        };

        self.commit_completion_and_notify(
            state,
            Some(&drv_state),
            &sample,
            &ctx.active,
            ctx.now_unix,
        )?;

        state.completed_builds.push(CompletedBuildSummary {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            wall_sec: outcome.wall_sec,
            peak_mem_bytes: peak_mem,
            assigned_cores: ctx.active.assigned_cores,
            attempts: ctx.active.attempt,
        });

        self.ui.on_event(&UiEvent::BuildSucceeded {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            wall_sec: outcome.wall_sec,
            peak_mem_bytes: peak_mem,
        });
        Ok(())
    }

    async fn handle_failed_build(
        &mut self,
        state: &mut RunState,
        tracker: &RunningBuildTracker,
        ctx: CompletionContext,
        outcome: &mut BuildOutcome,
        prev_tail_hash: Option<&str>,
        max_retries: u8,
    ) -> Result<Option<AbortReason>> {
        let drv_path = &ctx.active.drv_path;
        let pkg_key = &ctx.active.pkg_key;
        let host_threads = state.caps.host_threads.max(1);

        self.check_per_drv_oom(tracker, outcome).await;

        let is_fod = state.metas.get(drv_path).is_some_and(detect_fod);
        // Without per-build cgroups, fall back to the shared slice's `memory.events` OOM counter.
        // Take a fresh sample: the periodic 1s `state.snapshot` can predate the kernel's increment
        // for the build that was just killed.
        let shared_cgroup_oom = if !self.probe.cgroup_attribution_available() {
            let latest_slice_oom_kills = match self.probe.sample_system().await {
                Ok(fresh) => fresh.nix_build_slice_oom_kills,
                Err(_) => state.snapshot.nix_build_slice_oom_kills,
            };
            latest_slice_oom_kills
                .zip(tracker.slice_oom_kills_at_start)
                .is_some_and(|(now_kills, start_kills)| now_kills > start_kills)
        } else {
            false
        };

        let mut failure_input = FailureInput::from_outcome(outcome, is_fod);
        failure_input.shared_cgroup_oom_detected = shared_cgroup_oom;
        let mut report = classify_failure_report(&failure_input);

        if report.class == FailureClass::OomOrResource {
            outcome.oom_killed = true;
            if outcome.oom_attribution_source == OomAttributionSource::None {
                outcome.oom_attribution_source = report.oom_source;
            }
        }

        let parallel_make_race = outcome.detected_flags.parallel_make_race
            || detect_parallel_make_race(active_phase_tail(&outcome.log_tail));
        outcome.detected_flags.parallel_make_race = parallel_make_race;

        let saved_log_path = self.try_save_failure_log(
            state.run_id,
            &ctx.active,
            &report,
            ctx.now_unix,
            &outcome.log_tail,
        );
        report.log_path = saved_log_path.clone();

        let decision = decide_retry(&RetryDecisionInput {
            failure_class: report.class,
            mode: ctx.active.mode,
            host_threads,
            failed_attempt: ctx.active.attempt,
            max_retries,
            prev_cores: ctx.active.assigned_cores,
            concurrent_jobs: ctx.active.concurrent_jobs_max,
            parallel_make_race,
            tail_hash: report.tail_hash.as_deref(),
            prev_tail_hash,
        });

        let sample = {
            let node = state.dag.node(drv_path).expect("failed node exists");
            build_sample_record(
                state.run_id,
                node,
                &ctx.active,
                outcome,
                &state.caps,
                SampleMeta {
                    preempted: false,
                    succeeded: false,
                    failure_class: Some(report.class),
                    flaky_pass: false,
                    finished_at: ctx.now_unix,
                    started_ms: ctx.started_ms,
                    finished_ms: ctx.finished_ms,
                    phase_timeline: ctx.phase_timeline,
                    log_path: saved_log_path.map(|p| p.display().to_string()),
                },
            )
        };

        match decision {
            RetryDecision::AbortAll { reason } => {
                let abort_reason = match report.class {
                    FailureClass::StorePathMissing => AbortReason::StorePathMissing,
                    _ => AbortReason::DiskFull,
                };
                let warning_message = match abort_reason {
                    AbortReason::DiskFull => format!(
                        "{reason} (triggered by {pkg_key}); halting scheduling — re-running `nix-pacer` after freeing disk space will resume cleanly"
                    ),
                    AbortReason::StorePathMissing => format!(
                        "derivation {drv_path} ({pkg_key}) vanished from /nix/store mid-run (likely removed by Nix garbage collection); halting scheduling — re-running `nix-pacer` will re-instantiate it cleanly without `--retry-failed`"
                    ),
                };
                self.ui.on_event(&UiEvent::Warning {
                    message: warning_message,
                });
                // Environmental aborts (`DiskFull`, `StorePathMissing`) are not broken derivations;
                // persist `Interrupted` so the next run resumes cleanly without `--retry-failed`.
                self.finalize_terminal_failure(
                    state,
                    &ctx.active,
                    &sample,
                    report,
                    DrvStateStatus::Interrupted,
                    ctx.now_unix,
                )?;
                Ok(Some(abort_reason))
            }
            RetryDecision::FailPermanent { .. } => {
                self.finalize_terminal_failure(
                    state,
                    &ctx.active,
                    &sample,
                    report,
                    DrvStateStatus::FailedPermanent,
                    ctx.now_unix,
                )?;
                Ok(None)
            }
            RetryDecision::Retry {
                next_cores,
                force_solo,
                mem_multiplier,
                ..
            } => {
                state.retry_attempts += 1;
                self.commit_completion_and_notify(state, None, &sample, &ctx.active, ctx.now_unix)?;
                self.ui.on_event(&UiEvent::BuildFailed {
                    drv_path: drv_path.clone(),
                    pkg_key: pkg_key.clone(),
                    report: report.clone(),
                    will_retry: true,
                    next_cores: Some(next_cores),
                });
                state
                    .dag
                    .mark_retry_wait(
                        drv_path,
                        next_cores,
                        force_solo,
                        mem_multiplier,
                        report.class,
                        report.tail_hash,
                    )
                    .context("failed to transition node to RetryWait")?;
                state
                    .dag
                    .promote_retry_ready(drv_path)
                    .context("failed to promote RetryWait node to Ready")?;
                Ok(None)
            }
        }
    }

    fn try_save_failure_log(
        &mut self,
        run_id: i64,
        active: &ActiveBuild,
        report: &FailureReport,
        now_unix: i64,
        log_tail: &[String],
    ) -> Option<PathBuf> {
        let logs_dir = self.config.logs_dir.as_deref()?;
        let meta = FailureLogMetadata {
            run_id,
            drv_path: &active.drv_path,
            pkg_key: &active.pkg_key,
            attempt: active.attempt,
            cores: active.assigned_cores,
            phase: report.failed_phase.as_deref(),
            exit_code: report.exit_code,
            failure_class: report.class,
            oom_source: report.oom_source,
            timestamp_unix: now_unix,
        };
        match write_failure_log(logs_dir, &meta, log_tail) {
            Ok(path) => Some(path),
            Err(err) => {
                self.ui.on_event(&UiEvent::Warning {
                    message: format!("failed to write failure log for {}: {err}", active.pkg_key),
                });
                None
            }
        }
    }

    fn finalize_terminal_failure(
        &mut self,
        state: &mut RunState,
        active: &ActiveBuild,
        sample: &BuildSample,
        report: FailureReport,
        persisted_status: DrvStateStatus,
        now_unix: i64,
    ) -> Result<()> {
        let drv_path = &active.drv_path;
        let pkg_key = &active.pkg_key;
        let drv_state = DrvStateRecord {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            status: persisted_status,
            attempts: u32::from(active.attempt),
            last_failure_class: Some(report.class),
            last_tail_hash: report.tail_hash.clone(),
            last_error_excerpt: (!report.excerpt.is_empty()).then_some(report.excerpt.clone()),
            updated_at: now_unix,
        };

        self.commit_completion_and_notify(state, Some(&drv_state), sample, active, now_unix)?;

        self.ui.on_event(&UiEvent::BuildFailed {
            drv_path: drv_path.clone(),
            pkg_key: pkg_key.clone(),
            report: report.clone(),
            will_retry: false,
            next_cores: None,
        });
        let pruned = state
            .dag
            .mark_failed_permanent(drv_path, report)
            .context("failed to mark node FailedPermanent")?;
        let changed = state.drain.on_removed(drv_path);
        self.emit_drain_change(state, changed);
        for p in &pruned {
            let changed = state.drain.on_removed(p);
            self.emit_drain_change(state, changed);
        }
        if !pruned.is_empty() {
            self.ui.on_event(&UiEvent::NodesPruned {
                failed_drv: drv_path.clone(),
                count: pruned.len(),
            });
        }
        Ok(())
    }

    pub(super) fn commit_completion_and_notify(
        &mut self,
        state: &mut RunState,
        drv_state: Option<&DrvStateRecord>,
        sample: &BuildSample,
        active: &ActiveBuild,
        now_unix: i64,
    ) -> Result<()> {
        let pkg_key = &active.pkg_key;
        let current_mode = active.mode;
        let host_threads = state.caps.host_threads.max(1);
        // Still persist the `build_samples` row for traces/history, but FODs are network-bound
        // and environmental aborts say nothing about the derivation, so neither may reshape the
        // package's learned profile.
        let skip_profile = pkg_key.as_str().starts_with("fod:")
            || sample
                .failure_class
                .is_some_and(FailureClass::is_environmental_abort);
        let prev_profile = state.profiles.get(pkg_key).cloned();
        let fallback_parallel_fraction = state
            .dag
            .node(&active.drv_path)
            .map_or(BuildKind::Standard.default_parallel_fraction(), |n| {
                n.build_kind.default_parallel_fraction()
            });
        let mut next_reprobe = false;

        let updated = if skip_profile {
            self.store
                .commit_build_completion::<fn(&[BuildSample]) -> PkgProfile>(
                    drv_state,
                    sample,
                    ROLLING_WINDOW,
                    None,
                )
                .context("failed to commit build completion in SQLite")?
        } else {
            self.store
                .commit_build_completion(
                    drv_state,
                    sample,
                    ROLLING_WINDOW,
                    Some(|window: &[BuildSample]| {
                        let profile = aggregate_profile_with_fallback(
                            pkg_key,
                            window,
                            prev_profile.as_ref(),
                            host_threads,
                            now_unix,
                            fallback_parallel_fraction,
                        );
                        next_reprobe = should_reprobe_parallelism(&profile, window);
                        profile
                    }),
                )
                .context("failed to commit build completion and profile in SQLite")?
        };

        if sample.succeeded
            && !sample.preempted
            && !sample
                .failure_class
                .is_some_and(FailureClass::is_environmental_abort)
            && sample.phase_durations_json != "{}"
        {
            let pkg_samples = self
                .store
                .list_non_preempted_samples_for_pkg(pkg_key, ROLLING_WINDOW)
                .context("failed to refresh phase progress profile")?;
            if let Some(phase_profile) = build_pkg_phase_progress_profile(&pkg_samples) {
                state.phase_profiles.insert(pkg_key.clone(), phase_profile);
            } else {
                state.phase_profiles.remove(pkg_key);
            }
        }

        if let Some(updated_profile) = updated {
            if let Some(observed) = updated_profile.observed_mode
                && observed != current_mode
                && is_empirical_applicable(&updated_profile, observed)
                && state.noticed_profiles.insert(pkg_key.clone())
            {
                state.profile_notices.push((
                    pkg_key.clone(),
                    current_mode,
                    observed,
                    updated_profile.confidence,
                ));
                self.ui.on_event(&UiEvent::ProfileNotice {
                    pkg_key: pkg_key.clone(),
                    current_mode,
                    observed_mode: observed,
                    confidence: updated_profile.confidence,
                });
            }
            if self.config.policy.auto_apply_profiles && next_reprobe {
                state.reprobe_keys.insert(pkg_key.clone());
            } else {
                state.reprobe_keys.remove(pkg_key);
            }
            state.profiles.insert(pkg_key.clone(), updated_profile);
            // Refresh policy, empirical mode, memory heaviness, lightweight flag, and timing
            // mid-run so still-unstarted nodes of this `pkg_key` adapt within the same run.
            let solo_budget = self.config.policy.budgets.resolved_solo_cores(host_threads);
            let refreshed = {
                let matcher = &state.matcher;
                let metas = &state.metas;
                let profile = state.profiles.get(pkg_key);
                let caps = &state.caps;
                state
                    .dag
                    .refresh_pkg_policy(pkg_key, solo_budget, host_threads, |node| {
                        let meta = metas.get(&node.drv_path)?;
                        classify_to_dag_spec(
                            matcher,
                            node.pkg_key.clone(),
                            meta,
                            profile,
                            caps,
                            node.required_outputs.clone(),
                        )
                        .ok()
                    })
            };
            if refreshed == 0 {
                let build_kind = state
                    .dag
                    .node(&active.drv_path)
                    .map_or(BuildKind::Standard, |n| n.build_kind);
                let refreshed_timing = resolve_node_timing(
                    build_kind,
                    state.profiles.get(pkg_key),
                    self.config.policy.auto_apply_profiles,
                );
                state
                    .dag
                    .refresh_pkg_timing(pkg_key, refreshed_timing, solo_budget, host_threads);
            }
        }
        Ok(())
    }

    async fn check_per_drv_oom(&self, tracker: &RunningBuildTracker, outcome: &mut BuildOutcome) {
        let cgroup_oom = tracker.max_oom_kill_count > 0
            || outcome
                .cgroup_summary
                .as_ref()
                .is_some_and(|c| c.oom_kill_count > 0);
        if cgroup_oom {
            outcome.oom_killed = true;
            outcome.oom_attribution_source = OomAttributionSource::CgroupMemoryEvents;
            return;
        }

        if outcome.oom_killed && outcome.oom_attribution_source != OomAttributionSource::None {
            return;
        }

        if !tracker.drv_hash.is_empty()
            && let Ok(Ok(true)) = tokio::time::timeout(
                KERNEL_OOM_QUERY_TIMEOUT,
                self.probe
                    .check_kernel_oom(&tracker.drv_hash, tracker.started_unix.saturating_sub(2)),
            )
            .await
        {
            outcome.oom_killed = true;
            outcome.oom_attribution_source = OomAttributionSource::KernelTaskMemcg;
        }
    }
}

pub(super) fn synthetic_error_outcome(drv_path: DrvPath, err: &anyhow::Error) -> BuildOutcome {
    BuildOutcome {
        drv_path,
        exit_code: 1,
        succeeded: false,
        preempted: false,
        cancelled: false,
        wall_sec: 0.0,
        phase_durations: BTreeMap::new(),
        phase_timeline: Vec::new(),
        last_phase: None,
        detected_flags: DetectedFlags::default(),
        log_tail: vec![format!("backend error: {err:#}")],
        realized_outputs: BTreeMap::new(),
        cgroup_summary: None,
        attribution_source: AttributionSource::LogOnly,
        telemetry_completeness: TelemetryCompleteness::LogOnly,
        oom_killed: false,
        oom_attribution_source: OomAttributionSource::None,
    }
}
