//! Offline discrete-event scheduler simulator for `nix-pacer replay` and `nix-pacer plan` ETAs.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::config::matcher::{PolicyMatcher, profile_disqualifies_lightweight};
use crate::config::policy::PolicyConfig;
use crate::control::admission::{
    AdmissionController, DispatchInput, LaunchCandidate, PlannedLaunch,
};
use crate::control::drain::DrainController;
use crate::control::sizer::{
    SizerCandidate, effective_admit_mem_bytes, min_parallel_cores, pool_min_parallel_cores,
    resolve_core_bounds,
};
use crate::dag::graph::{BuildDag, DagNode};
use crate::nix::aterm::parse_drv_file;
use crate::profiler::aggregator::{estimate_sample_timing, predict_mem_bytes};
use crate::profiler::identity::pkg_key;
use crate::profiler::run_diff::{RunSummary, summarize_run};
use crate::scheduler::classify::{classify_to_dag_spec, resolve_node_timing};
use crate::store::{Store, run_dag_sidecar_path};
use crate::types::{
    Accelerator, ActiveBuild, BuildKind, BuildMetrics, BuildSample, BuildTiming, DeferReason,
    DetectedFlags, DrainTarget, DrvMeta, DrvPath, DryRunPlan, GIB, HostCapabilities, MemInfo,
    ModeSource, NodeState, PkgKey, PkgProfile, PressureBand, PsiMetric, RunRecord,
    RunTelemetrySample, SAFE_TAIL_MIN_HELD_RAM_BYTES, ScheduleMode, SwapInfo, SystemSnapshot,
};
use crate::ui::{format_bytes, format_duration};

const SIM_WARMUP_SEC: f64 = 5.0;
const SIM_SAFE_TAIL_WINDOW_SEC: f64 = 5.0;
const SIM_MAX_IDLE_WAIT_STEPS: usize = 600;
const SIM_MAX_PREEMPTIONS_PER_DRV: u8 = 2;

pub use crate::types::RunDagSidecar;

pub fn load_run_dag_sidecar(state_dir: &Path, run_id: i64) -> Result<Option<RunDagSidecar>> {
    let path = run_dag_sidecar_path(state_dir, run_id);
    let raw = match std::fs::read_to_string(&path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read DAG sidecar {}", path.display()));
        }
    };
    let sidecar: RunDagSidecar = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse DAG sidecar {}", path.display()))?;
    Ok(Some(sidecar))
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReplayFidelity {
    ExactSidecar,
    StoreDrvParsed,
    FlatSamples,
}

impl ReplayFidelity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExactSidecar => "exact-sidecar",
            Self::StoreDrvParsed => "store-drv",
            Self::FlatSamples => "flat-samples",
        }
    }
}

impl fmt::Display for ReplayFidelity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SampleReplayModel {
    pub timing: BuildTiming,
    pub assigned_cores: u16,
    pub peak_mem_bytes: Option<u64>,
    pub is_oversubscriber: bool,
    pub recorded_mode: ScheduleMode,
}

impl SampleReplayModel {
    pub fn peak_mem_at(
        &self,
        cores: u16,
        fallback_kind: BuildKind,
        profile: Option<&PkgProfile>,
    ) -> u64 {
        let Some(peak) = self.peak_mem_bytes else {
            return predict_mem_bytes(profile, fallback_kind, cores);
        };
        if self.is_oversubscriber || cores == self.assigned_cores {
            return peak;
        }
        let ref_c = f64::from(self.assigned_cores.max(1));
        let factor = (0.35 + 0.65 * (f64::from(cores.max(1)) / ref_c)).clamp(0.45, 1.50);
        (peak as f64 * factor).round() as u64
    }
}

#[derive(Clone, Debug)]
pub struct ReplayScenario {
    pub run: RunRecord,
    pub samples: Vec<BuildSample>,
    pub telemetry: Vec<RunTelemetrySample>,
    pub profiles: BTreeMap<PkgKey, PkgProfile>,
    pub top_drv: DrvPath,
    pub dry_run: DryRunPlan,
    pub metas: BTreeMap<DrvPath, DrvMeta>,
    pub sample_overrides: BTreeMap<DrvPath, SampleReplayModel>,
    pub fidelity: ReplayFidelity,
    pub fidelity_note: String,
}

pub fn reconstruct_replay_scenario(
    store: &Store,
    state_dir: Option<&Path>,
    run_id: Option<i64>,
) -> Result<ReplayScenario> {
    let run = match run_id {
        Some(id) => store
            .get_run(id)?
            .with_context(|| format!("run #{id} not found"))?,
        None => store
            .get_latest_run()?
            .context("no runs recorded in state database")?,
    };

    let samples = store.list_samples_for_run(run.run_id)?;
    let telemetry = store.list_telemetry_for_run(run.run_id)?;
    let profiles: BTreeMap<PkgKey, PkgProfile> = store
        .list_all_pkg_profiles()?
        .into_iter()
        .map(|p| (p.pkg_key.clone(), p))
        .collect();
    let sample_overrides = build_sample_overrides(&samples, &profiles);

    if let Some(dir) = state_dir
        && let Ok(Some(sidecar)) = load_run_dag_sidecar(dir, run.run_id)
        && sidecar.run_id == run.run_id
        && sidecar
            .dry_run
            .to_build
            .iter()
            .all(|d| sidecar.metas.contains_key(d))
    {
        return Ok(ReplayScenario {
            run,
            samples,
            telemetry,
            profiles,
            top_drv: sidecar.top_drv,
            dry_run: sidecar.dry_run,
            metas: sidecar.metas,
            sample_overrides,
            fidelity: ReplayFidelity::ExactSidecar,
            fidelity_note: "exact DAG edges and derivation metadata loaded from run sidecar"
                .to_owned(),
        });
    }

    if samples.is_empty() {
        bail!(
            "cannot replay run #{}: no DAG sidecar and no recorded build samples",
            run.run_id
        );
    }

    let rep_samples = representative_samples_by_drv(&samples);
    let unique_drvs: Vec<DrvPath> = ordered_unique_sample_drvs(&samples);

    let mut metas = BTreeMap::new();
    let mut parsed_count = 0usize;
    let mut synthesized_count = 0usize;

    for drv in &unique_drvs {
        if let Ok(meta) = parse_drv_file(drv) {
            metas.insert(drv.clone(), meta);
            parsed_count += 1;
        } else if let Some(rep) = rep_samples.get(drv) {
            metas.insert(drv.clone(), synthesize_drv_meta_from_sample(rep));
            synthesized_count += 1;
        }
    }

    let (fidelity, fidelity_note) = if synthesized_count == 0 {
        (
            ReplayFidelity::StoreDrvParsed,
            format!(
                "reconstructed DAG from {parsed_count} /nix/store/*.drv file(s) (sidecar unavailable)"
            ),
        )
    } else if parsed_count > 0 {
        (
            ReplayFidelity::FlatSamples,
            format!(
                "partial DAG: {parsed_count} .drv file(s) parsed from /nix/store, {synthesized_count} synthesized from build_samples (dependencies missing on GC'd nodes)"
            ),
        )
    } else {
        (
            ReplayFidelity::FlatSamples,
            format!(
                "flat dependency-less DAG reconstructed from {synthesized_count} build_samples (sidecar missing and .drv files GC'd)"
            ),
        )
    };

    let dry_run = DryRunPlan {
        to_build: unique_drvs,
        to_fetch: Vec::new(),
        required_outputs: BTreeMap::new(),
    };
    let top_drv = run.top_drv.clone();

    Ok(ReplayScenario {
        run,
        samples,
        telemetry,
        profiles,
        top_drv,
        dry_run,
        metas,
        sample_overrides,
        fidelity,
        fidelity_note,
    })
}

fn ordered_unique_sample_drvs(samples: &[BuildSample]) -> Vec<DrvPath> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for s in samples {
        if seen.insert(s.drv_path.clone()) {
            out.push(s.drv_path.clone());
        }
    }
    out
}

fn representative_samples_by_drv(samples: &[BuildSample]) -> BTreeMap<DrvPath, &BuildSample> {
    let mut grouped: BTreeMap<&DrvPath, Vec<&BuildSample>> = BTreeMap::new();
    for s in samples {
        grouped.entry(&s.drv_path).or_default().push(s);
    }
    let mut out = BTreeMap::new();
    for (drv, list) in grouped {
        let chosen = list
            .iter()
            .copied()
            .rev()
            .find(|s| s.succeeded && !s.preempted)
            .or_else(|| list.iter().copied().rev().find(|s| !s.preempted))
            .or_else(|| list.last().copied());
        if let Some(rep) = chosen {
            out.insert(drv.clone(), rep);
        }
    }
    out
}

fn build_sample_overrides(
    samples: &[BuildSample],
    profiles: &BTreeMap<PkgKey, PkgProfile>,
) -> BTreeMap<DrvPath, SampleReplayModel> {
    let reps = representative_samples_by_drv(samples);
    let mut out = BTreeMap::new();
    for (drv, s) in reps {
        let profile = profiles.get(&s.pkg_key);
        let fallback_frac = if s.assigned_mode.is_single_core() {
            0.0
        } else if s.pkg_key.as_str().ends_with("+cuda") || s.pkg_key.as_str().ends_with("+rocm") {
            0.94
        } else {
            BuildKind::Standard.default_parallel_fraction()
        };
        let (mut serial_sec, mut parallel_work_sec) = estimate_sample_timing(s, fallback_frac);
        if serial_sec + parallel_work_sec <= 0.0 {
            serial_sec = 0.5;
            parallel_work_sec = 0.0;
        }
        let max_useful_cores = profile
            .and_then(|p| p.max_useful_cores)
            .filter(|&cap| cap >= s.assigned_cores.max(1));
        out.insert(
            drv,
            SampleReplayModel {
                timing: BuildTiming {
                    serial_sec,
                    parallel_work_sec,
                    max_useful_cores,
                },
                assigned_cores: s.assigned_cores.max(1),
                peak_mem_bytes: s.peak_total_mem_bytes,
                is_oversubscriber: profile.is_some_and(|p| p.is_oversubscriber),
                recorded_mode: s.assigned_mode,
            },
        );
    }
    out
}

fn synthesize_drv_meta_from_sample(sample: &BuildSample) -> DrvMeta {
    let flags: DetectedFlags =
        serde_json::from_str(&sample.detected_flags_json).unwrap_or_default();
    let phases: BTreeMap<String, f64> =
        serde_json::from_str(&sample.phase_durations_json).unwrap_or_default();
    let is_fod =
        sample.assigned_mode == ScheduleMode::Fetch || sample.pkg_key.as_str().starts_with("fod:");
    let has_pgo_markers = flags.pgo || phases.contains_key("profilingPhase");
    let accelerator = if flags.cuda || sample.pkg_key.as_str().ends_with("+cuda") {
        Accelerator::Cuda
    } else if flags.rocm || sample.pkg_key.as_str().ends_with("+rocm") {
        Accelerator::Rocm
    } else {
        Accelerator::None
    };

    let mut env = BTreeMap::new();
    if is_fod {
        env.insert("outputHash".to_owned(), "synthetic".to_owned());
    }
    if has_pgo_markers {
        env.insert("enablePgo".to_owned(), "1".to_owned());
    }
    if accelerator == Accelerator::Cuda {
        env.insert("cudaSupport".to_owned(), "1".to_owned());
    } else if accelerator == Accelerator::Rocm {
        env.insert("rocmSupport".to_owned(), "1".to_owned());
    }
    if sample.assigned_mode == ScheduleMode::Parallel
        && sample.assigned_cores == 1
        && sample.wall_sec < 2.0
        && phases.is_empty()
    {
        env.insert("preferLocalBuild".to_owned(), "1".to_owned());
        env.insert("allowSubstitutes".to_owned(), "0".to_owned());
    }

    let name = if sample.version.is_empty() {
        sample.pname.clone()
    } else {
        format!("{}-{}", sample.pname, sample.version)
    };

    DrvMeta {
        drv_path: sample.drv_path.clone(),
        name,
        pname: sample.pname.clone(),
        version: sample.version.clone(),
        system: format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS),
        builder: "/nix/store/00000000000000000000000000000000-bash/bin/bash".to_owned(),
        builder_args: vec![
            "-e".to_owned(),
            "/nix/store/00000000000000000000000000000000-default-builder.sh".to_owned(),
        ],
        outputs: BTreeMap::new(),
        input_drvs: BTreeMap::new(),
        input_srcs: Vec::new(),
        env,
        is_fod,
        required_system_features: Vec::new(),
        accelerator,
        has_pgo_markers,
    }
}

pub struct SimulationInput<'a> {
    pub top_drv: &'a DrvPath,
    pub dry_run: &'a DryRunPlan,
    pub metas: &'a BTreeMap<DrvPath, DrvMeta>,
    pub policy: &'a PolicyConfig,
    pub caps: &'a HostCapabilities,
    pub profiles: &'a BTreeMap<PkgKey, PkgProfile>,
    pub sample_overrides: &'a BTreeMap<DrvPath, SampleReplayModel>,
    pub base_snapshot: Option<&'a SystemSnapshot>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PressureTransition {
    pub time_sec: f64,
    pub from: PressureBand,
    pub to: PressureBand,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SimulationResult {
    pub makespan_sec: f64,
    pub critical_path_sec: f64,
    pub total_work_sec: f64,
    pub total_nodes: usize,
    pub realized_nodes: usize,
    pub green_cores: u16,
    pub solo_cores: u16,
    pub max_jobs: u16,
    pub mean_concurrency: f64,
    pub peak_jobs: u16,
    pub mean_cores_used: f64,
    pub peak_cores_used: u16,
    pub core_utilization: f64,
    pub peak_ram_bytes: u64,
    pub preemptions: usize,
    pub pressure_transitions: Vec<PressureTransition>,
    pub final_pressure_band: PressureBand,
}

struct SimActiveJob {
    started_sec: f64,
    finish_sec: f64,
    dur_sec: f64,
    actual_peak_bytes: u64,
}

impl SimActiveJob {
    fn current_ram_bytes(&self, now_sec: f64) -> u64 {
        let elapsed = (now_sec - self.started_sec).max(0.0);
        let ramp = (self.dur_sec * 0.5).clamp(0.05, SIM_WARMUP_SEC);
        let rem = (self.finish_sec - now_sec).max(0.0);
        if self.dur_sec > 15.0 && rem <= SIM_SAFE_TAIL_WINDOW_SEC {
            let tail_floor = SAFE_TAIL_MIN_HELD_RAM_BYTES.max(self.actual_peak_bytes / 2);
            return self.actual_peak_bytes.min(tail_floor);
        }
        if elapsed < ramp {
            let frac = (elapsed / ramp).clamp(0.0, 1.0);
            ((self.actual_peak_bytes as f64) * frac).round() as u64
        } else {
            self.actual_peak_bytes
        }
    }

    fn is_in_safe_tail(&self, now_sec: f64) -> bool {
        self.dur_sec > 15.0 && (self.finish_sec - now_sec) <= SIM_SAFE_TAIL_WINDOW_SEC
    }
}

pub fn simulate_dag(input: SimulationInput<'_>) -> Result<SimulationResult> {
    let threads = input.caps.host_threads.max(1);
    input
        .policy
        .validate_for_host(threads)
        .context("policy configuration is invalid for simulated host")?;

    let green_cores = input.policy.budgets.resolved_green_cores(threads);
    let solo_cores = input.policy.budgets.resolved_solo_cores(threads);
    let max_jobs = input.policy.budgets.resolved_max_jobs(input.caps);

    if input.dry_run.to_build.is_empty() {
        return Ok(SimulationResult {
            makespan_sec: 0.0,
            critical_path_sec: 0.0,
            total_work_sec: 0.0,
            total_nodes: 0,
            realized_nodes: 0,
            green_cores,
            solo_cores,
            max_jobs,
            mean_concurrency: 0.0,
            peak_jobs: 0,
            mean_cores_used: 0.0,
            peak_cores_used: 0,
            core_utilization: 0.0,
            peak_ram_bytes: 0,
            preemptions: 0,
            pressure_transitions: Vec::new(),
            final_pressure_band: PressureBand::Green,
        });
    }

    let matcher =
        PolicyMatcher::new(input.policy).context("failed to compile policy matcher for replay")?;
    let mut specs = BTreeMap::new();
    for drv in &input.dry_run.to_build {
        let meta = input
            .metas
            .get(drv)
            .with_context(|| format!("missing derivation metadata for {drv}"))?;
        let key = pkg_key(meta);
        let profile = input.profiles.get(&key);
        let explicit_outputs = input
            .dry_run
            .required_outputs
            .get(drv)
            .cloned()
            .unwrap_or_default();
        let mut spec =
            classify_to_dag_spec(&matcher, key, meta, profile, input.caps, explicit_outputs)
                .with_context(|| format!("failed to classify derivation {drv}"))?;
        if let Some(ov) = input.sample_overrides.get(drv)
            && spec.mode_source == ModeSource::Default
            && ov.recorded_mode.is_safety_upgrade()
        {
            spec.mode = ov.recorded_mode;
        }
        specs.insert(drv.clone(), spec);
    }

    let mut dag = BuildDag::new(
        &input.dry_run.to_build,
        input.metas,
        specs,
        Some(input.top_drv),
        green_cores,
    )
    .context("failed to build simulation DAG")?;

    let critical_path_sec = dag
        .nodes()
        .map(|n| n.critical_path_sec)
        .fold(0.0_f64, f64::max);
    let total_work_sec: f64 = dag
        .nodes()
        .map(|n| {
            input
                .sample_overrides
                .get(&n.drv_path)
                .map_or_else(|| n.timing.wall_sec_at(1), |ov| ov.timing.wall_sec_at(1))
        })
        .filter(|v| v.is_finite() && *v > 0.0)
        .sum();

    let mut admission = AdmissionController::new(input.policy.budgets.clone(), input.caps.clone())
        .with_online_threads(input.caps.effective_online_threads());
    let mut drain = DrainController::new(input.policy.quiet_gate.clone());

    let mem_total = if input.caps.mem_total_bytes > 0 {
        input.caps.mem_total_bytes
    } else {
        64 * GIB
    };
    let idle_snap = build_idle_snapshot(input.caps, mem_total, input.base_snapshot);
    let idle_avail_bytes = idle_snap.mem.mem_available_bytes;
    let reserve_bytes = MemInfo {
        mem_total_bytes: mem_total,
        ..Default::default()
    }
    .reserve_bytes();

    let mut snapshot = idle_snap.clone();
    let mut active_sim: BTreeMap<DrvPath, SimActiveJob> = BTreeMap::new();
    let mut preempt_counts: BTreeMap<DrvPath, u8> = BTreeMap::new();
    let mut pressure_transitions: Vec<PressureTransition> = Vec::new();
    let mut t = 0.0_f64;
    let mut total_job_sec = 0.0_f64;
    let mut total_core_sec = 0.0_f64;
    let mut total_budget_core_sec = 0.0_f64;
    let mut peak_jobs = 0_u16;
    let mut peak_cores_used = 0_u16;
    let mut peak_ram_bytes = 0_u64;
    let mut preemptions = 0_usize;
    let mut idle_wait_steps = 0_usize;

    loop {
        let finished_drvs: Vec<DrvPath> = active_sim
            .iter()
            .filter(|(_, job)| job.finish_sec <= t + 1e-9)
            .map(|(drv, _)| drv.clone())
            .collect();
        for drv in finished_drvs {
            if let Some(job) = active_sim.remove(&drv) {
                let cores = dag
                    .node(&drv)
                    .and_then(|n| match &n.state {
                        NodeState::Running(a) => Some(a.assigned_cores),
                        _ => None,
                    })
                    .unwrap_or(1);
                let attempts = dag.node(&drv).map_or(1, |n| n.next_attempt());
                dag.mark_realized(
                    &drv,
                    BuildMetrics {
                        wall_sec: job.dur_sec,
                        peak_total_mem_bytes: Some(job.actual_peak_bytes),
                        peak_swap_bytes: Some(0),
                        assigned_cores: cores,
                        attempts,
                    },
                )
                .context("failed to realize simulated DAG node")?;
            }
        }

        sync_active_telemetry(&mut dag, &active_sim, &snapshot, t);
        let used_ram = update_sim_snapshot(
            &mut snapshot,
            &idle_snap,
            &active_sim,
            idle_avail_bytes,
            reserve_bytes,
            input.caps.psi_mem_io_available,
            t,
        );
        peak_ram_bytes = peak_ram_bytes.max(used_ram);

        if let Some((from, to)) = admission.update_pressure(&snapshot, t) {
            pressure_transitions.push(PressureTransition {
                time_sec: t,
                from,
                to,
            });
        }

        dag.update_active_slacks();
        let active_vec: Vec<ActiveBuild> = dag.active_builds().into_iter().cloned().collect();
        if let Some(victim_drv) = admission.check_preemption(&active_vec, t)
            && preempt_counts.get(&victim_drv).copied().unwrap_or(0) < SIM_MAX_PREEMPTIONS_PER_DRV
        {
            *preempt_counts.entry(victim_drv.clone()).or_insert(0) += 1;
            let _ = dag.mark_preempted(&victim_drv);
            admission.on_preemption_complete(&victim_drv, t);
            active_sim.remove(&victim_drv);
            preemptions += 1;

            let used_after = update_sim_snapshot(
                &mut snapshot,
                &idle_snap,
                &active_sim,
                idle_avail_bytes,
                reserve_bytes,
                input.caps.psi_mem_io_available,
                t,
            );
            peak_ram_bytes = peak_ram_bytes.max(used_after);
            if let Some((from, to)) = admission.update_pressure(&snapshot, t) {
                pressure_transitions.push(PressureTransition {
                    time_sec: t,
                    from,
                    to,
                });
            }
        }

        let last_defer = if !dag.is_complete() {
            sim_dispatch_step(SimDispatchArgs {
                dag: &mut dag,
                admission: &mut admission,
                drain: &mut drain,
                active_sim: &mut active_sim,
                profiles: input.profiles,
                sample_overrides: input.sample_overrides,
                caps: input.caps,
                snapshot: &snapshot,
                auto_apply_profiles: input.policy.auto_apply_profiles,
                host_threads: threads,
                mem_total,
                now_sec: t,
            })?
        } else {
            None
        };

        let used_after_launch = update_sim_snapshot(
            &mut snapshot,
            &idle_snap,
            &active_sim,
            idle_avail_bytes,
            reserve_bytes,
            input.caps.psi_mem_io_available,
            t,
        );
        peak_ram_bytes = peak_ram_bytes.max(used_after_launch);

        let active_after: Vec<ActiveBuild> = dag.active_builds().into_iter().cloned().collect();
        let active_total = active_after.len().min(usize::from(u16::MAX)) as u16;
        let cores_used: u16 = active_after
            .iter()
            .map(|a| u32::from(a.active_core_footprint()))
            .sum::<u32>()
            .min(u32::from(u16::MAX)) as u16;
        let active_compute = active_after.iter().filter(|a| !a.is_fast_lane()).count();
        let green_budget = admission.core_budget(threads);
        let solo_budget = admission.solo_core_budget(threads);
        let effective_budget = if active_compute == 1 && cores_used > green_budget {
            solo_budget
        } else {
            green_budget
        };

        peak_jobs = peak_jobs.max(active_total);
        peak_cores_used = peak_cores_used.max(cores_used);

        if dag.is_complete() {
            break;
        }

        let min_finish = active_sim
            .values()
            .map(|j| j.finish_sec)
            .fold(f64::INFINITY, f64::min);

        let next_warmup = active_sim
            .values()
            .filter_map(|j| {
                let ramp = (j.dur_sec * 0.5).clamp(0.05, SIM_WARMUP_SEC);
                let boundary = j.started_sec + ramp;
                (boundary > t + 1e-6).then_some(boundary)
            })
            .fold(f64::INFINITY, f64::min);

        let potential_peak_ram: u64 = active_sim
            .values()
            .map(|j| j.actual_peak_bytes)
            .fold(0u64, u64::saturating_add);
        let under_mem_pressure = admission.band() != PressureBand::Green
            || (input.caps.psi_mem_io_available
                && idle_avail_bytes.saturating_sub(potential_peak_ram) < reserve_bytes);

        let timer_driven_defer = matches!(
            last_defer,
            Some(
                DeferReason::YellowPacing
                    | DeferReason::ArcRampPacing
                    | DeferReason::PressureRed
                    | DeferReason::PressureCritical
                    | DeferReason::QuietHostBusy
                    | DeferReason::MemHeadroomInsufficient
                    | DeferReason::ReservedGiantDraining
            )
        );

        let next_t = if active_sim.is_empty() {
            if idle_wait_steps >= SIM_MAX_IDLE_WAIT_STEPS {
                bail!("simulation stalled at {t:.1}s with defer_reason={last_defer:?}");
            }
            idle_wait_steps += 1;
            t + 1.0
        } else {
            idle_wait_steps = 0;
            let mut candidate = min_finish.min(next_warmup);
            if timer_driven_defer || under_mem_pressure {
                candidate = candidate.min(t + 1.0);
            }
            candidate
        }
        .max(t + 1e-6);

        let dt = next_t - t;
        total_job_sec += dt * f64::from(active_total);
        total_core_sec += dt * f64::from(cores_used);
        total_budget_core_sec += dt * f64::from(effective_budget.max(1));
        t = next_t;
    }

    let stats = dag.stats();
    let mean_concurrency = if t > 0.0 { total_job_sec / t } else { 0.0 };
    let mean_cores_used = if t > 0.0 { total_core_sec / t } else { 0.0 };
    let core_utilization = if total_budget_core_sec > 0.0 {
        total_core_sec / total_budget_core_sec
    } else {
        0.0
    };

    Ok(SimulationResult {
        makespan_sec: t,
        critical_path_sec,
        total_work_sec,
        total_nodes: stats.total,
        realized_nodes: stats.realized,
        green_cores,
        solo_cores,
        max_jobs,
        mean_concurrency,
        peak_jobs,
        mean_cores_used,
        peak_cores_used,
        core_utilization,
        peak_ram_bytes,
        preemptions,
        pressure_transitions,
        final_pressure_band: admission.band(),
    })
}

fn build_idle_snapshot(
    caps: &HostCapabilities,
    mem_total: u64,
    base_snapshot: Option<&SystemSnapshot>,
) -> SystemSnapshot {
    if let Some(base) = base_snapshot {
        let mut snap = base.clone();
        if snap.host_threads == 0 {
            snap.host_threads = caps.host_threads.max(1);
        }
        if snap.mem.mem_total_bytes == 0 {
            snap.mem.mem_total_bytes = mem_total;
        }
        return snap;
    }

    let idle_os_bytes = (mem_total / 16).min(4 * GIB);
    let mem_available_bytes = mem_total.saturating_sub(idle_os_bytes);
    let disk_total_bytes = match caps.swap_kind {
        crate::types::SwapKind::DiskOnly | crate::types::SwapKind::Hybrid => 32 * GIB,
        crate::types::SwapKind::None | crate::types::SwapKind::ZramOnly => 0,
    };

    SystemSnapshot {
        timestamp_unix: 0,
        mem: MemInfo {
            mem_total_bytes: mem_total,
            mem_available_bytes,
            swap: SwapInfo {
                disk_total_bytes,
                ..Default::default()
            },
        },
        psi_memory: PsiMetric::default(),
        psi_io: PsiMetric::default(),
        build_io_psi: None,
        psi_cpu: None,
        user_psi_cpu: None,
        system_psi_cpu: None,
        host_cpu_busy_ratio: Some(0.02),
        non_build_busy_cores: Some(0.0),
        zfs_arc: None,
        loadavg_1m: 0.1,
        host_threads: caps.host_threads.max(1),
        nix_build_slice_ram_commit_bytes: None,
        nix_build_slice_oom_kills: None,
    }
}

fn sync_active_telemetry(
    dag: &mut BuildDag,
    active_sim: &BTreeMap<DrvPath, SimActiveJob>,
    _snapshot: &SystemSnapshot,
    now_sec: f64,
) {
    for (drv, job) in active_sim {
        let elapsed = (now_sec - job.started_sec).max(0.0);
        let ram = job.current_ram_bytes(now_sec);
        let in_tail = job.is_in_safe_tail(now_sec);
        let _ = dag.update_active_build(drv, |a| {
            a.elapsed_sec = elapsed;
            a.live_commit_bytes = ram;
            a.ram_commit_bytes = ram;
            if in_tail && !a.is_in_safe_tail() {
                a.update_phase(Some("fixupPhase".to_owned()));
            }
        });
    }
}

fn update_sim_snapshot(
    snapshot: &mut SystemSnapshot,
    idle_snap: &SystemSnapshot,
    active_sim: &BTreeMap<DrvPath, SimActiveJob>,
    idle_avail_bytes: u64,
    reserve_bytes: u64,
    psi_available: bool,
    now_sec: f64,
) -> u64 {
    let used_ram: u64 = active_sim
        .values()
        .map(|j| j.current_ram_bytes(now_sec))
        .sum();
    let avail = idle_avail_bytes.saturating_sub(used_ram);
    snapshot.mem.mem_available_bytes = avail;
    if used_ram > idle_avail_bytes && idle_snap.mem.swap.disk_total_bytes > 0 {
        let spill = used_ram
            .saturating_sub(idle_avail_bytes)
            .min(idle_snap.mem.swap.disk_total_bytes);
        snapshot.mem.swap.disk_used_bytes = spill;
    } else {
        snapshot.mem.swap.disk_used_bytes = idle_snap.mem.swap.disk_used_bytes;
    }

    if psi_available && reserve_bytes > 0 && avail < reserve_bytes {
        let deficit_ratio = (reserve_bytes.saturating_sub(avail) as f64) / (reserve_bytes as f64);
        if avail < reserve_bytes / 4 {
            snapshot.psi_memory = PsiMetric {
                some_avg10: 18.0,
                full_avg10: 6.0,
                ..Default::default()
            };
        } else if avail < reserve_bytes / 2 {
            snapshot.psi_memory = PsiMetric {
                some_avg10: 8.0,
                full_avg10: 1.5,
                ..Default::default()
            };
        } else {
            snapshot.psi_memory = PsiMetric {
                some_avg10: 2.0 * deficit_ratio,
                full_avg10: 0.0,
                ..Default::default()
            };
        }
    } else {
        snapshot.psi_memory = idle_snap.psi_memory.clone();
    }

    used_ram
}

struct SimDispatchArgs<'a> {
    dag: &'a mut BuildDag,
    admission: &'a mut AdmissionController,
    drain: &'a mut DrainController,
    active_sim: &'a mut BTreeMap<DrvPath, SimActiveJob>,
    profiles: &'a BTreeMap<PkgKey, PkgProfile>,
    sample_overrides: &'a BTreeMap<DrvPath, SampleReplayModel>,
    caps: &'a HostCapabilities,
    snapshot: &'a SystemSnapshot,
    auto_apply_profiles: bool,
    host_threads: u16,
    mem_total: u64,
    now_sec: f64,
}

fn sim_dispatch_step(mut args: SimDispatchArgs<'_>) -> Result<Option<DeferReason>> {
    let active_vec: Vec<ActiveBuild> = args.dag.active_builds().into_iter().cloned().collect();
    sim_update_drain_barrier(&mut args, &active_vec);

    let pool_cores = args.admission.core_budget(args.host_threads).max(1);
    let plan = {
        let ready_fetch_nodes = args.dag.ready_fetch_candidates();
        let ready_lw_nodes = args.dag.ready_lightweight_candidates();
        let ready_compute_nodes = args.dag.ready_compute_candidates_for(pool_cores);
        if ready_fetch_nodes.is_empty()
            && ready_lw_nodes.is_empty()
            && ready_compute_nodes.is_empty()
        {
            return Ok(None);
        }

        let ready_fetch: Vec<LaunchCandidate<'_>> = ready_fetch_nodes
            .iter()
            .map(|n| {
                sim_launch_candidate(
                    n,
                    args.profiles.get(&n.pkg_key),
                    args.auto_apply_profiles,
                    false,
                )
            })
            .collect();

        let mut ready_lightweight = Vec::with_capacity(ready_lw_nodes.len());
        let mut ready_compute = Vec::with_capacity(ready_compute_nodes.len());
        let mut demoted_any = false;
        for n in ready_lw_nodes {
            let prof = args.profiles.get(&n.pkg_key);
            let still_lw = n.is_active_lightweight()
                && n.mode == ScheduleMode::Parallel
                && !profile_disqualifies_lightweight(prof);
            if still_lw {
                ready_lightweight.push(sim_launch_candidate(
                    n,
                    prof,
                    args.auto_apply_profiles,
                    true,
                ));
            } else {
                ready_compute.push(sim_launch_candidate(
                    n,
                    prof,
                    args.auto_apply_profiles,
                    false,
                ));
                demoted_any = true;
            }
        }
        for n in ready_compute_nodes {
            ready_compute.push(sim_launch_candidate(
                n,
                args.profiles.get(&n.pkg_key),
                args.auto_apply_profiles,
                false,
            ));
        }

        if demoted_any {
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

        let unstarted_compute: Vec<SizerCandidate<'_>> = args
            .dag
            .unstarted_compute_nodes_for(pool_cores)
            .into_iter()
            .map(|n| {
                sim_sizer_candidate(n, args.profiles.get(&n.pkg_key), args.auto_apply_profiles)
            })
            .collect();

        args.admission.plan_next_launches(
            DispatchInput {
                ready_fetch: &ready_fetch,
                ready_lightweight: &ready_lightweight,
                ready_compute: &ready_compute,
                unstarted_compute: &unstarted_compute,
                active: &active_vec,
                snapshot: args.snapshot,
                auto_apply_profiles: args.auto_apply_profiles,
                now_sec: args.now_sec,
            },
            args.drain,
        )
    };

    let defer_reason = plan.defer_reason;
    let base_active = active_vec.len();
    for (idx, launch) in plan.launches.into_iter().enumerate() {
        let concurrency = (base_active + idx + 1).min(usize::from(u16::MAX)) as u16;
        launch_sim_build(&mut args, concurrency, launch)?;
    }
    Ok(defer_reason)
}

fn sim_update_drain_barrier(args: &mut SimDispatchArgs<'_>, active_vec: &[ActiveBuild]) {
    let core_budget = args.admission.core_budget(args.host_threads);
    let ready_exclusives: Vec<DrvPath> = args
        .dag
        .ready_compute_candidates_for(core_budget)
        .into_iter()
        .filter(|n| n.mode.is_exclusive())
        .map(|n| n.drv_path.clone())
        .collect();

    if let Some(first_excl) = ready_exclusives.first() {
        let target_still_ready = matches!(
            args.drain.target(),
            DrainTarget::Exclusive(cur) if ready_exclusives.contains(cur)
        );
        if !target_still_ready {
            args.drain.request_exclusive(first_excl.clone());
        }
        return;
    }

    if matches!(args.drain.target(), DrainTarget::Exclusive(_)) {
        args.drain.clear();
    }

    let headroom = args.admission.compute_headroom(args.snapshot, active_vec);
    let top_compute = args
        .dag
        .ready_compute_candidates_for(core_budget)
        .into_iter()
        .next()
        .map(|n| {
            let prof = args.profiles.get(&n.pkg_key);
            let sc = sim_sizer_candidate(n, prof, args.auto_apply_profiles);
            let bounds = resolve_core_bounds(
                &sc,
                core_budget,
                args.host_threads,
                args.mem_total,
                args.auto_apply_profiles,
            );
            let min_c = min_parallel_cores(&sc, bounds, core_budget, headroom.effective_ram_bytes);
            let min_mem = effective_admit_mem_bytes(&sc, min_c);
            (n.drv_path.clone(), min_mem, n.force_solo())
        });
    let top_job = top_compute
        .as_ref()
        .map(
            |(drv_path, min_mem_bytes, force_solo)| crate::control::drain::TopReadyJob {
                drv_path,
                min_mem_bytes: *min_mem_bytes,
                force_solo: *force_solo,
            },
        );
    args.drain.update_reservation(
        top_job,
        headroom.effective_ram_bytes,
        headroom.admit_budget_bytes,
        active_vec.len(),
        args.now_sec,
    );
}

fn launch_sim_build(
    args: &mut SimDispatchArgs<'_>,
    new_concurrency: u16,
    launch: PlannedLaunch,
) -> Result<()> {
    let drv = launch.drv_path.clone();
    let (active, dur_sec, actual_peak_bytes) = {
        let node = args.dag.node(&drv).context("simulated ready drv exists")?;
        let profile = args.profiles.get(&node.pkg_key);
        let live_timing = resolve_node_timing(node.build_kind, profile, args.auto_apply_profiles);
        let est_wall_sec = live_timing.wall_sec_at(launch.cores);
        let is_mem_heavy = !launch.is_lightweight
            && node.mode != ScheduleMode::Fetch
            && args
                .caps
                .is_mem_heavy(launch.estimated_commit_bytes, profile);

        let dur_sec = args
            .sample_overrides
            .get(&drv)
            .map_or_else(
                || live_timing.wall_sec_at(launch.cores),
                |ov| ov.timing.wall_sec_at(launch.cores),
            )
            .max(0.01);
        let actual_peak_bytes = args.sample_overrides.get(&drv).map_or_else(
            || predict_mem_bytes(profile, node.build_kind, launch.cores),
            |ov| ov.peak_mem_at(launch.cores, node.build_kind, profile),
        );

        let active = ActiveBuild {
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
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: args.now_sec.round() as i64,
            elapsed_sec: 0.0,
            current_phase: None,
            in_safe_tail: false,
            attempt: node.next_attempt(),
            concurrent_jobs_max: new_concurrency,
            pressure_band_at_start: args.admission.band(),
            preempting: false,
        };
        (active, dur_sec, actual_peak_bytes)
    };

    args.drain.on_launched(&drv);
    args.admission.record_planned_launch(&launch, args.now_sec);
    let running_keys: Vec<DrvPath> = args.active_sim.keys().cloned().collect();
    for running in running_keys {
        let _ = args.dag.update_active_build(&running, |a| {
            a.concurrent_jobs_max = a.concurrent_jobs_max.max(new_concurrency);
        });
    }
    args.dag
        .mark_started(&drv, active)
        .context("failed to transition simulated DAG node to Running")?;
    args.active_sim.insert(
        drv,
        SimActiveJob {
            started_sec: args.now_sec,
            finish_sec: args.now_sec + dur_sec,
            dur_sec,
            actual_peak_bytes,
        },
    );
    Ok(())
}

fn sim_sizer_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    auto_apply_profiles: bool,
) -> SizerCandidate<'a> {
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
        should_reprobe: false,
        is_mem_heavy: node.is_mem_heavy,
    }
}

fn sim_launch_candidate<'a>(
    node: &'a DagNode,
    profile: Option<&'a PkgProfile>,
    auto_apply_profiles: bool,
    is_lightweight: bool,
) -> LaunchCandidate<'a> {
    LaunchCandidate {
        sizer: sim_sizer_candidate(node, profile, auto_apply_profiles),
        is_lightweight,
        quiet_host: node.quiet_host,
        force_solo: node.force_solo(),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub run_id: i64,
    pub flake_ref: String,
    pub fidelity: ReplayFidelity,
    pub fidelity_note: String,
    pub simulated_host_threads: u16,
    pub simulated_mem_total_bytes: u64,
    pub simulated: SimulationResult,
    pub recorded: RunSummary,
    pub recorded_pressure_transitions: Vec<PressureTransition>,
    pub makespan_delta_sec: f64,
    pub makespan_delta_pct: Option<f64>,
    pub recorded_utilization: Option<f64>,
}

pub fn build_replay_report(
    scenario: &ReplayScenario,
    state_dir: Option<&Path>,
    policy: &PolicyConfig,
    caps: &HostCapabilities,
) -> Result<ReplayReport> {
    let simulated = simulate_dag(SimulationInput {
        top_drv: &scenario.top_drv,
        dry_run: &scenario.dry_run,
        metas: &scenario.metas,
        policy,
        caps,
        profiles: &scenario.profiles,
        sample_overrides: &scenario.sample_overrides,
        base_snapshot: None,
    })?;

    let recorded = summarize_run(
        &scenario.run,
        &scenario.samples,
        &scenario.telemetry,
        state_dir,
    );
    let recorded_pressure_transitions = extract_recorded_pressure_transitions(&scenario.telemetry);

    let makespan_delta_sec = simulated.makespan_sec - recorded.elapsed_sec;
    let makespan_delta_pct = if recorded.elapsed_sec > 0.0 {
        Some(makespan_delta_sec / recorded.elapsed_sec * 100.0)
    } else {
        None
    };

    let recorded_utilization = recorded.mean_active_cores.and_then(|mean_cores| {
        let recorded_budget = scenario
            .telemetry
            .iter()
            .map(|t| f64::from(t.core_budget.max(1)))
            .sum::<f64>()
            / (scenario.telemetry.len().max(1) as f64);
        let denom = if !scenario.telemetry.is_empty() && recorded_budget > 0.0 {
            recorded_budget
        } else {
            f64::from(simulated.green_cores.max(1))
        };
        (denom > 0.0).then_some(mean_cores / denom)
    });

    Ok(ReplayReport {
        run_id: scenario.run.run_id,
        flake_ref: scenario.run.flake_ref.clone(),
        fidelity: scenario.fidelity,
        fidelity_note: scenario.fidelity_note.clone(),
        simulated_host_threads: caps.host_threads.max(1),
        simulated_mem_total_bytes: caps.mem_total_bytes,
        simulated,
        recorded,
        recorded_pressure_transitions,
        makespan_delta_sec,
        makespan_delta_pct,
        recorded_utilization,
    })
}

fn extract_recorded_pressure_transitions(
    telemetry: &[RunTelemetrySample],
) -> Vec<PressureTransition> {
    let Some(first) = telemetry.first() else {
        return Vec::new();
    };
    let origin_ms = first.timestamp_ms;
    let mut prev = first.pressure_band;
    let mut transitions = Vec::new();
    for t in telemetry.iter().skip(1) {
        if t.pressure_band != prev {
            transitions.push(PressureTransition {
                time_sec: (t.timestamp_ms.saturating_sub(origin_ms) as f64) / 1000.0,
                from: prev,
                to: t.pressure_band,
            });
            prev = t.pressure_band;
        }
    }
    transitions
}

pub fn format_replay_json(report: &ReplayReport) -> Result<String> {
    Ok(serde_json::to_string_pretty(report)?)
}

pub fn format_replay_human(report: &ReplayReport) -> String {
    let sim = &report.simulated;
    let rec = &report.recorded;
    let mut out = String::new();

    let _ = writeln!(
        out,
        "Replay Run #{} ({}) | fidelity: {}",
        report.run_id, report.flake_ref, report.fidelity
    );
    let _ = writeln!(out, "  Note   : {}", report.fidelity_note);
    let _ = writeln!(
        out,
        "  Config : {}T / {} RAM | budgets green={}c solo={}c max_jobs={}",
        report.simulated_host_threads,
        format_bytes(report.simulated_mem_total_bytes),
        sim.green_cores,
        sim.solo_cores,
        sim.max_jobs,
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "METRIC", "RECORDED", "SIMULATED", "DELTA",
    );

    let delta_pct = report
        .makespan_delta_pct
        .map_or_else(String::new, |p| format!(" ({p:+.1}%)"));
    let sign = if report.makespan_delta_sec >= 0.0 {
        "+"
    } else {
        "-"
    };
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "Makespan",
        format_duration(rec.elapsed_sec),
        format_duration(sim.makespan_sec),
        format!(
            "{sign}{}{delta_pct}",
            format_duration(report.makespan_delta_sec.abs())
        ),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "Core utilization",
        report
            .recorded_utilization
            .map_or_else(|| "-".to_owned(), |u| format!("{:.1}%", u * 100.0)),
        format!("{:.1}%", sim.core_utilization * 100.0),
        report.recorded_utilization.map_or_else(
            || "-".to_owned(),
            |u| format!("{:+.1}%", (sim.core_utilization - u) * 100.0),
        ),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "Peak RAM",
        rec.peak_ram_bytes
            .map_or_else(|| "-".to_owned(), format_bytes),
        format_bytes(sim.peak_ram_bytes),
        match rec.peak_ram_bytes {
            Some(r) => {
                let d = sim.peak_ram_bytes as i128 - r as i128;
                let s = if d >= 0 { "+" } else { "-" };
                format!("{s}{}", format_bytes(d.unsigned_abs() as u64))
            }
            None => "-".to_owned(),
        },
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "Peak concurrent jobs",
        rec.peak_concurrency
            .map_or_else(|| "-".to_owned(), |p| p.to_string()),
        sim.peak_jobs,
        rec.peak_concurrency.map_or_else(
            || "-".to_owned(),
            |p| format!("{:+}", i32::from(sim.peak_jobs) - i32::from(p)),
        ),
    );
    let _ = writeln!(
        out,
        "{:<24}  {:>16}  {:>16}  {:>18}",
        "Pressure transitions",
        if rec.telemetry_samples == 0 {
            "none (pruned)".to_owned()
        } else {
            report.recorded_pressure_transitions.len().to_string()
        },
        sim.pressure_transitions.len(),
        "-",
    );

    if !sim.pressure_transitions.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(out, "Simulated pressure transitions:");
        for tr in &sim.pressure_transitions {
            let _ = writeln!(
                out,
                "  {:>8}: {} -> {}",
                format_duration(tr.time_sec),
                tr.from,
                tr.to
            );
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::types::{
        ActivateAction, AttributionSource, CoreSpec, DaemonConfig, OomAttributionSource,
        RunOutcome, TelemetryCompleteness,
    };

    fn drv(id: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{id}.drv"
        ))
    }

    fn meta(id: &str, deps: Vec<DrvPath>) -> DrvMeta {
        DrvMeta {
            drv_path: drv(id),
            name: format!("{id}-1.0"),
            pname: id.to_owned(),
            version: "1.0".to_owned(),
            system: "x86_64-linux".to_owned(),
            builder: "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash/bin/bash".to_owned(),
            builder_args: vec![
                "-e".to_owned(),
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh".to_owned(),
            ],
            outputs: BTreeMap::new(),
            input_drvs: deps
                .into_iter()
                .map(|d| (d, vec!["out".to_owned()]))
                .collect(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    fn sample(run_id: i64, pkg: &str, cores: u16, wall_sec: f64, peak_gib: u64) -> BuildSample {
        BuildSample {
            sample_id: None,
            run_id: Some(run_id),
            drv_path: drv(pkg),
            pkg_key: PkgKey::from(pkg),
            pname: pkg.to_owned(),
            version: "1.0".to_owned(),
            assigned_mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            assigned_cores: cores,
            concurrent_jobs_max: 2,
            wall_sec,
            phase_durations_json: r#"{"buildPhase":10.0}"#.to_owned(),
            phase_timeline_json: None,
            detected_flags_json: "{}".to_owned(),
            cpu_user_sec: Some(wall_sec * f64::from(cores) * 0.8),
            cpu_sys_sec: Some(1.0),
            build_phase_cpu_sec: None,
            peak_active_cores: Some(f64::from(cores) * 0.9),
            peak_total_mem_bytes: Some(peak_gib * GIB),
            cgroup_memory_peak_bytes: Some(peak_gib * GIB),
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
            host_mem_total_bytes: Some(128 * GIB),
            host_threads: Some(32),
            started_ms: 1_000_000,
            finished_ms: 1_000_000 + (wall_sec * 1000.0) as i64,
            finished_at: 1000 + wall_sec as i64,
        }
    }

    fn caps(threads: u16, mem_gib: u64) -> HostCapabilities {
        HostCapabilities {
            host_threads: threads,
            online_threads: threads,
            mem_total_bytes: mem_gib * GIB,
            psi_mem_io_available: true,
            daemon: DaemonConfig {
                static_build_users: Some(32),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn reconstructs_exact_sidecar_and_falls_back_to_flat_samples_when_drvs_gcd() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        let top = drv("top");

        let r1 = store
            .create_run(".#host", None, ActivateAction::Build, &top, 1000)
            .unwrap();
        store.finish_run(r1, RunOutcome::Succeeded, 1100).unwrap();
        store
            .insert_build_sample(&sample(r1, "leaf", 8, 40.0, 4))
            .unwrap();
        store
            .insert_build_sample(&sample(r1, "top", 8, 60.0, 8))
            .unwrap();

        // Without sidecar and without /nix/store/*.drv on disk -> FlatSamples.
        let flat = reconstruct_replay_scenario(&store, Some(dir.path()), Some(r1)).unwrap();
        assert_eq!(flat.fidelity, ReplayFidelity::FlatSamples);
        assert_eq!(flat.dry_run.to_build.len(), 2);
        assert!(flat.metas[&top].input_drvs.is_empty());

        // With sidecar written -> ExactSidecar preserving dependency edge leaf -> top.
        let sidecar_path = run_dag_sidecar_path(dir.path(), r1);
        std::fs::create_dir_all(sidecar_path.parent().unwrap()).unwrap();
        let sidecar = RunDagSidecar {
            run_id: r1,
            flake_ref: ".#host".to_owned(),
            top_drv: top.clone(),
            dry_run: DryRunPlan {
                to_build: vec![drv("leaf"), top.clone()],
                to_fetch: Vec::new(),
                required_outputs: BTreeMap::new(),
            },
            metas: BTreeMap::from([
                (drv("leaf"), meta("leaf", vec![])),
                (top.clone(), meta("top", vec![drv("leaf")])),
            ]),
        };
        std::fs::write(&sidecar_path, serde_json::to_string(&sidecar).unwrap()).unwrap();

        let exact = reconstruct_replay_scenario(&store, Some(dir.path()), None).unwrap();
        assert_eq!(exact.fidelity, ReplayFidelity::ExactSidecar);
        assert_eq!(exact.metas[&top].input_drvs.len(), 1);
    }

    #[test]
    fn simulator_is_deterministic_respects_dependencies_cores_and_ram_pressure() {
        let a = drv("a");
        let b = drv("b");
        let top = drv("top");
        let dry_run = DryRunPlan {
            to_build: vec![a.clone(), b.clone(), top.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let metas = BTreeMap::from([
            (a.clone(), meta("a", vec![])),
            (b.clone(), meta("b", vec![])),
            (top.clone(), meta("top", vec![a.clone(), b.clone()])),
        ]);
        let overrides = BTreeMap::from([
            (
                a.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 10.0,
                        parallel_work_sec: 160.0,
                        max_useful_cores: None,
                    },
                    assigned_cores: 8,
                    peak_mem_bytes: Some(20 * GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Parallel,
                },
            ),
            (
                b.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 10.0,
                        parallel_work_sec: 160.0,
                        max_useful_cores: None,
                    },
                    assigned_cores: 8,
                    peak_mem_bytes: Some(20 * GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Parallel,
                },
            ),
            (
                top.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 5.0,
                        parallel_work_sec: 80.0,
                        max_useful_cores: None,
                    },
                    assigned_cores: 8,
                    peak_mem_bytes: Some(4 * GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Parallel,
                },
            ),
        ]);

        let make_profile = |pkg: &str, mem_gib: u64| PkgProfile {
            pkg_key: PkgKey::from(pkg),
            sample_count: 4,
            serial_sec: 10.0,
            parallel_work_sec: 160.0,
            peak_active_cores: Some(7.5),
            max_useful_cores: None,
            peak_commit_bytes: Some(mem_gib * GIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: Some(mem_gib * GIB),
            mem_per_core_bytes: Some(0),
            single_point_ref_cores: Some(8),
            is_calibrated: false,
            max_tested_cores: Some(8),
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(ScheduleMode::Parallel),
            observed_pgo: false,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: 4,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: 0.85,
            builds_since_mode_change: 4,
            updated_at: 1000,
        };
        let profiles = BTreeMap::from([
            (PkgKey::from("a"), make_profile("a", 18)),
            (PkgKey::from("b"), make_profile("b", 18)),
        ]);

        let mut policy_big = PolicyConfig::default();
        policy_big.budgets.cores = Some(CoreSpec::Absolute(16));
        let res_64g = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &policy_big,
            caps: &caps(16, 64),
            profiles: &profiles,
            sample_overrides: &overrides,
            base_snapshot: None,
        })
        .unwrap();

        // Determinism: identical inputs produce identical makespan and peak RAM.
        let res_64g_repeat = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &policy_big,
            caps: &caps(16, 64),
            profiles: &profiles,
            sample_overrides: &overrides,
            base_snapshot: None,
        })
        .unwrap();
        assert_eq!(res_64g, res_64g_repeat);
        assert_eq!(res_64g.realized_nodes, 3);
        assert_eq!(res_64g.peak_jobs, 2);

        // Constrained 28 GiB host triggers memory pacing / serialization of a & b -> longer makespan.
        let res_28g = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &policy_big,
            caps: &caps(16, 28),
            profiles: &profiles,
            sample_overrides: &overrides,
            base_snapshot: None,
        })
        .unwrap();
        assert_eq!(res_28g.realized_nodes, 3);
        assert_eq!(res_28g.peak_jobs, 1);
        assert!(
            res_28g.makespan_sec > res_64g.makespan_sec,
            "tight RAM should serialize 18GiB siblings: 28G={} vs 64G={}",
            res_28g.makespan_sec,
            res_64g.makespan_sec
        );

        // Cold start without profiles where actual peaks spike mid-run triggers pressure transition
        // and preemption when two 18GiB builds collide on a 28GiB host.
        let res_cold_pressure = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &policy_big,
            caps: &caps(16, 28),
            profiles: &BTreeMap::new(),
            sample_overrides: &overrides,
            base_snapshot: None,
        })
        .unwrap();
        assert_eq!(res_cold_pressure.realized_nodes, 3);
        assert!(!res_cold_pressure.pressure_transitions.is_empty());
        assert!(res_cold_pressure.preemptions >= 1);
    }

    #[test]
    fn reconstructs_store_drv_tier2_from_aterm_files_without_sidecar() {
        let dir = TempDir::new().unwrap();
        let dep_path = dir
            .path()
            .join("0123456789abcdef0123456789abcdef-dep-1.0.drv");
        let top_path = dir
            .path()
            .join("11111111111111111111111111111111-top-1.0.drv");

        let dep_aterm = r#"Derive([("out","/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-dep-1.0","","")],[],[],"x86_64-linux","/bin/bash",["-e","default-builder.sh"],[("name","dep-1.0"),("pname","dep"),("version","1.0")])"#;
        let top_aterm = format!(
            r#"Derive([("out","/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-top-1.0","","")],[("{}",["out"])],[],"x86_64-linux","/bin/bash",["-e","default-builder.sh"],[("name","top-1.0"),("pname","top"),("version","1.0")])"#,
            dep_path.display()
        );
        std::fs::write(&dep_path, dep_aterm).unwrap();
        std::fs::write(&top_path, top_aterm).unwrap();

        let dep_drv = DrvPath::from(dep_path.display().to_string());
        let top_drv = DrvPath::from(top_path.display().to_string());

        let db_path = dir.path().join("state.db");
        let store = Store::open(&db_path).unwrap();
        let run_id = store
            .create_run(".#host", None, ActivateAction::Build, &top_drv, 1000)
            .unwrap();
        store
            .finish_run(run_id, RunOutcome::Succeeded, 1050)
            .unwrap();

        let mut s_dep = sample(run_id, "dep", 8, 20.0, 2);
        s_dep.drv_path = dep_drv.clone();
        let mut s_top = sample(run_id, "top", 8, 30.0, 2);
        s_top.drv_path = top_drv.clone();
        store.insert_build_sample(&s_dep).unwrap();
        store.insert_build_sample(&s_top).unwrap();

        let scenario = reconstruct_replay_scenario(&store, Some(dir.path()), Some(run_id)).unwrap();
        assert_eq!(scenario.fidelity, ReplayFidelity::StoreDrvParsed);
        assert!(scenario.metas[&top_drv].input_drvs.contains_key(&dep_drv));
    }

    #[test]
    fn simulate_dag_respects_online_threads_under_cpuset_contention() {
        // Cpuset-isolated 16-core daemon (`host_threads = 16`, `base_green = 15`) on a
        // 32-thread host (`online_threads = 32` -> 17 spare non-build threads).
        // `non_build_busy_cores = 12.0` fits inside the 17 spare threads, so `.with_online_threads(32)`
        // prevents false contention trimming and preserves the full 15c green budget!
        // Gate `a` and `b` behind a 3s serial build so the 2.5s contention engage dwell fires
        // before `a` and `b` dispatch.
        let gate = drv("gate");
        let a = drv("a");
        let b = drv("b");
        let top = drv("top");
        let dry_run = DryRunPlan {
            to_build: vec![gate.clone(), a.clone(), b.clone(), top.clone()],
            to_fetch: Vec::new(),
            required_outputs: BTreeMap::new(),
        };
        let mut gate_meta = meta("gate", vec![]);
        gate_meta
            .env
            .insert("enableParallelBuilding".to_owned(), "0".to_owned());
        let mut top_meta = meta("top", vec![a.clone(), b.clone()]);
        top_meta
            .env
            .insert("enableParallelBuilding".to_owned(), "0".to_owned());
        let metas = BTreeMap::from([
            (gate.clone(), gate_meta),
            (a.clone(), meta("a", vec![gate.clone()])),
            (b.clone(), meta("b", vec![gate])),
            (top.clone(), top_meta),
        ]);
        let overrides = BTreeMap::from([
            (
                drv("gate"),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 3.0,
                        parallel_work_sec: 0.0,
                        max_useful_cores: Some(1),
                    },
                    assigned_cores: 1,
                    peak_mem_bytes: Some(GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Serial,
                },
            ),
            (
                a.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 1.0,
                        parallel_work_sec: 120.0,
                        max_useful_cores: None,
                    },
                    assigned_cores: 8,
                    peak_mem_bytes: Some(GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Parallel,
                },
            ),
            (
                b.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 1.0,
                        parallel_work_sec: 120.0,
                        max_useful_cores: None,
                    },
                    assigned_cores: 8,
                    peak_mem_bytes: Some(GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Parallel,
                },
            ),
            (
                top.clone(),
                SampleReplayModel {
                    timing: BuildTiming {
                        serial_sec: 1.0,
                        parallel_work_sec: 0.0,
                        max_useful_cores: Some(1),
                    },
                    assigned_cores: 1,
                    peak_mem_bytes: Some(GIB),
                    is_oversubscriber: false,
                    recorded_mode: ScheduleMode::Serial,
                },
            ),
        ]);

        let mut cpuset_caps = caps(16, 64);
        cpuset_caps.online_threads = 32;
        cpuset_caps.dedicated_build_slice = true;

        let mut busy_snap = build_idle_snapshot(&cpuset_caps, 64 * GIB, None);
        busy_snap.non_build_busy_cores = Some(12.0);
        busy_snap.user_psi_cpu = Some(PsiMetric {
            some_avg10: 4.0,
            ..Default::default()
        });
        busy_snap.system_psi_cpu = Some(PsiMetric {
            some_avg10: 0.2,
            ..Default::default()
        });

        let sim = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &PolicyConfig::default(),
            caps: &cpuset_caps,
            profiles: &BTreeMap::new(),
            sample_overrides: &overrides,
            base_snapshot: Some(&busy_snap),
        })
        .unwrap();
        assert_eq!(sim.realized_nodes, 4);
        assert_eq!(sim.peak_cores_used, 15);

        // With `online_threads = 16` (no spare cpuset threads), the same 12c non-build load
        // trims the green pool after 2.5s dwell and increases makespan compared to cpuset 32T.
        let mut unisolated_caps = cpuset_caps;
        unisolated_caps.online_threads = 16;
        let sim_trimmed = simulate_dag(SimulationInput {
            top_drv: &top,
            dry_run: &dry_run,
            metas: &metas,
            policy: &PolicyConfig::default(),
            caps: &unisolated_caps,
            profiles: &BTreeMap::new(),
            sample_overrides: &overrides,
            base_snapshot: Some(&busy_snap),
        })
        .unwrap();
        assert_eq!(sim_trimmed.realized_nodes, 4);
        assert!(sim_trimmed.peak_cores_used < 15);
        assert!(sim_trimmed.makespan_sec > sim.makespan_sec);
    }
}
