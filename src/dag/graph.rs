use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::dag::state::{
    RetryWaitParams, TransitionError, initial_state, transition_dep_realized,
    transition_fail_permanent, transition_preempt, transition_prune, transition_realize,
    transition_retry_to_ready, transition_retry_wait, transition_seed_failed_permanent,
    transition_start,
};
use crate::types::{
    Accelerator, ActiveBuild, BuildMetrics, ColdPrior, DrvMeta, DrvPath, DrvStateRecord,
    DrvStateStatus, FailureClass, FailureReport, ModeSource, NodeState, OomAttributionSource,
    PkgKey, ScheduleMode,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DagError {
    #[error("missing derivation metadata for {0}")]
    MissingMetadata(DrvPath),
    #[error("missing classification/spec for {0}")]
    MissingNodeSpec(DrvPath),
    #[error("cycle detected in build DAG involving {} derivation(s): {}", nodes.len(), format_drv_list(nodes))]
    CycleDetected { nodes: Vec<DrvPath> },
}

fn format_drv_list(nodes: &[DrvPath]) -> String {
    nodes
        .iter()
        .take(5)
        .map(DrvPath::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Clone, Debug)]
pub struct DagNodeSpec {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub accelerator: Accelerator,
    pub quiet_host: bool,
    pub cold_prior: ColdPrior,
    pub min_cores: u16,
    pub max_cores: u16,
    pub max_retries: u8,
    pub is_mem_heavy: bool,
    pub est_wall_sec: Option<f64>,
    pub explicit_outputs: Vec<String>,
}

/// Persistent retry constraint carried across `RetryWait -> Ready` and `CRITICAL` preemption.
#[derive(Clone, Debug, PartialEq)]
pub struct RetryConstraint {
    pub next_attempt: u8,
    pub cores: u16,
    pub force_solo: bool,
    pub mem_multiplier: f64,
    pub prev_failure_class: FailureClass,
    pub prev_tail_hash: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DagNode {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub name: String,
    pub pname: String,
    pub version: String,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub accelerator: Accelerator,
    pub quiet_host: bool,
    pub cold_prior: ColdPrior,
    pub min_cores: u16,
    pub max_cores: u16,
    pub max_retries: u8,
    pub is_mem_heavy: bool,
    pub required_outputs: Vec<String>,
    pub est_wall_sec: f64,
    pub critical_path_sec: f64,
    /// Number of non-preempted attempts consumed so far.
    pub attempts: u8,
    /// Persisted normalized failure tail hash from a previous run (for cross-run `Unknown` dedup).
    pub prior_tail_hash: Option<String>,
    pub retry_constraint: Option<RetryConstraint>,
    pub state: NodeState,
}

impl DagNode {
    pub fn next_attempt(&self) -> u8 {
        self.retry_constraint
            .as_ref()
            .map_or_else(|| self.attempts.saturating_add(1), |c| c.next_attempt)
    }

    pub const fn effective_max_retries(&self) -> u8 {
        self.max_retries
    }

    pub const fn is_exclusive(&self) -> bool {
        self.mode.is_exclusive()
    }

    pub const fn is_fetch(&self) -> bool {
        matches!(self.mode, ScheduleMode::Fetch)
    }

    pub const fn critical_path_sec(&self) -> f64 {
        self.critical_path_sec
    }

    pub fn force_solo(&self) -> bool {
        self.mode.is_exclusive() || self.retry_constraint.as_ref().is_some_and(|c| c.force_solo)
    }

    pub fn retry_mem_multiplier(&self) -> f64 {
        self.retry_constraint
            .as_ref()
            .map_or(1.0, |c| c.mem_multiplier)
    }

    pub fn prev_tail_hash(&self) -> Option<&str> {
        self.retry_constraint
            .as_ref()
            .and_then(|c| c.prev_tail_hash.as_deref())
            .or(self.prior_tail_hash.as_deref())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DagStats {
    pub total: usize,
    pub realized: usize,
    pub running: usize,
    pub ready: usize,
    pub retry_wait: usize,
    pub pending: usize,
    pub failed: usize,
    pub pruned: usize,
}

impl DagStats {
    pub const fn is_complete(&self) -> bool {
        self.running == 0 && self.ready == 0 && self.retry_wait == 0 && self.pending == 0
    }

    pub const fn all_realized(&self) -> bool {
        self.realized == self.total
    }
}

#[derive(Clone, Debug)]
pub struct BuildDag {
    top_drv: Option<DrvPath>,
    nodes: BTreeMap<DrvPath, DagNode>,
    deps: BTreeMap<DrvPath, Vec<DrvPath>>,
    dependents: BTreeMap<DrvPath, Vec<DrvPath>>,
    topo_order: Vec<DrvPath>,
}

impl BuildDag {
    /// Builds a validated, acyclic build DAG with exact required output unions and
    /// bottom-up `O(V + E)` CP-LPT critical-path scores.
    pub fn new(
        to_build: &[DrvPath],
        metas: &BTreeMap<DrvPath, DrvMeta>,
        mut specs: BTreeMap<DrvPath, DagNodeSpec>,
        top_drv: Option<&DrvPath>,
    ) -> Result<Self, DagError> {
        let build_set: BTreeSet<DrvPath> = to_build.iter().cloned().collect();

        for drv in &build_set {
            if !metas.contains_key(drv) {
                return Err(DagError::MissingMetadata(drv.clone()));
            }
            if !specs.contains_key(drv) {
                return Err(DagError::MissingNodeSpec(drv.clone()));
            }
        }

        let mut deps: BTreeMap<DrvPath, Vec<DrvPath>> = BTreeMap::new();
        let mut dependents: BTreeMap<DrvPath, Vec<DrvPath>> = BTreeMap::new();
        let mut collected_outputs: BTreeMap<DrvPath, BTreeSet<String>> = BTreeMap::new();

        for drv in &build_set {
            deps.insert(drv.clone(), Vec::new());
            dependents.insert(drv.clone(), Vec::new());
            collected_outputs.insert(drv.clone(), BTreeSet::new());
        }

        for drv in &build_set {
            let meta = &metas[drv];
            let mut node_deps = Vec::new();
            for (input_drv, outputs) in &meta.input_drvs {
                if build_set.contains(input_drv) {
                    node_deps.push(input_drv.clone());
                    dependents
                        .get_mut(input_drv)
                        .expect("input_drv is in build_set")
                        .push(drv.clone());
                    let out_set = collected_outputs
                        .get_mut(input_drv)
                        .expect("input_drv is in build_set");
                    for out in outputs {
                        if !out.is_empty() {
                            out_set.insert(out.clone());
                        }
                    }
                }
            }
            deps.insert(drv.clone(), node_deps);
        }

        let topo_order = compute_topological_order(&build_set, &deps, &dependents)?;

        let mut nodes = BTreeMap::new();
        for drv in &build_set {
            let meta = &metas[drv];
            let spec = specs.remove(drv).expect("validated spec presence");

            let out_set = collected_outputs.get_mut(drv).expect("drv is in build_set");
            for out in &spec.explicit_outputs {
                if !out.is_empty() {
                    out_set.insert(out.clone());
                }
            }

            let is_top = top_drv.is_some_and(|top| top == drv);
            // Fall back to `["*"]` only for the top-level target or when no dependent
            // specified exact output names.
            let required_outputs = if out_set.is_empty()
                || out_set.contains("*")
                || (is_top && spec.explicit_outputs.is_empty())
            {
                vec!["*".to_owned()]
            } else {
                out_set.iter().cloned().collect()
            };

            let est_wall_sec = resolve_duration(spec.est_wall_sec, spec.cold_prior);
            let unmet_deps = deps[drv].len();
            let accelerator = if spec.accelerator != Accelerator::None {
                spec.accelerator
            } else {
                meta.accelerator
            };
            let (min_cores, max_cores) = if spec.mode.is_single_core() {
                (1, 1)
            } else {
                let lo = spec.min_cores.max(1);
                (lo, spec.max_cores.max(lo))
            };
            let quiet_host = spec.mode.is_exclusive() && spec.quiet_host;

            nodes.insert(
                drv.clone(),
                DagNode {
                    drv_path: drv.clone(),
                    pkg_key: spec.pkg_key,
                    name: meta.name.clone(),
                    pname: meta.pname.clone(),
                    version: meta.version.clone(),
                    mode: spec.mode,
                    mode_source: spec.mode_source,
                    accelerator,
                    quiet_host,
                    cold_prior: spec.cold_prior,
                    min_cores,
                    max_cores,
                    max_retries: spec.max_retries,
                    is_mem_heavy: spec.is_mem_heavy,
                    required_outputs,
                    est_wall_sec,
                    critical_path_sec: est_wall_sec,
                    attempts: 0,
                    prior_tail_hash: None,
                    retry_constraint: None,
                    state: initial_state(unmet_deps),
                },
            );
        }

        // Bottom-up DP in reverse topological order:
        // critical_path[u] = dur[u] + max_{v in dependents[u]} critical_path[v].
        for drv in topo_order.iter().rev() {
            let max_dep_cp = dependents[drv]
                .iter()
                .map(|dep| nodes[dep].critical_path_sec)
                .fold(0.0_f64, f64::max);
            let node = nodes.get_mut(drv).expect("drv exists in nodes");
            node.critical_path_sec = node.est_wall_sec + max_dep_cp;
        }

        Ok(Self {
            top_drv: top_drv.cloned(),
            nodes,
            deps,
            dependents,
            topo_order,
        })
    }

    pub fn top_drv(&self) -> Option<&DrvPath> {
        self.top_drv.as_ref()
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn node(&self, drv: &DrvPath) -> Option<&DagNode> {
        self.nodes.get(drv)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &DagNode> {
        self.nodes.values()
    }

    pub fn deps(&self, drv: &DrvPath) -> &[DrvPath] {
        self.deps.get(drv).map_or(&[], Vec::as_slice)
    }

    pub fn dependents(&self, drv: &DrvPath) -> &[DrvPath] {
        self.dependents.get(drv).map_or(&[], Vec::as_slice)
    }

    pub fn required_outputs(&self, drv: &DrvPath) -> &[String] {
        self.nodes
            .get(drv)
            .map_or(&[], |n| n.required_outputs.as_slice())
    }

    pub fn topological_order(&self) -> &[DrvPath] {
        &self.topo_order
    }

    /// Returns all nodes ordered by highest `(critical_path_sec, est_wall_sec)` with `drv_path`
    /// tie-breaker, suitable for `pacer plan`.
    pub fn critical_path_order(&self) -> Vec<&DagNode> {
        let mut ordered: Vec<&DagNode> = self.nodes.values().collect();
        ordered.sort_by(|a, b| compare_by_critical_path(a, b));
        ordered
    }

    /// Returns ready nodes sorted deterministically by highest
    /// `(critical_path_sec, est_wall_sec, drv_path)`.
    pub fn ready_candidates(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready))
            .collect();
        ready.sort_by(|a, b| compare_by_critical_path(a, b));
        ready
    }

    /// Returns ready nodes with `ScheduleMode::Fetch` fast-laned first, then critical-path order.
    pub fn ready_candidates_fetch_first(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready))
            .collect();
        ready.sort_by(|a, b| {
            let a_non_fetch = a.mode != ScheduleMode::Fetch;
            let b_non_fetch = b.mode != ScheduleMode::Fetch;
            a_non_fetch
                .cmp(&b_non_fetch)
                .then_with(|| compare_by_critical_path(a, b))
        });
        ready
    }

    /// Returns ready `ScheduleMode::Fetch` nodes sorted by critical path.
    pub fn ready_fetch_candidates(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready) && n.mode == ScheduleMode::Fetch)
            .collect();
        ready.sort_by(|a, b| compare_by_critical_path(a, b));
        ready
    }

    /// Returns ready non-fetch compute nodes sorted by critical path.
    pub fn ready_compute_candidates(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready) && n.mode != ScheduleMode::Fetch)
            .collect();
        ready.sort_by(|a, b| compare_by_critical_path(a, b));
        ready
    }

    /// Returns ready co-schedulable compute candidates (`Parallel`/`Flaky`/`Serial`, not forced
    /// solo) sorted by critical path for lookahead water-filling so ready `Serial` builds reserve
    /// 1 core instead of starving behind a single `Parallel` peer.
    pub fn ready_parallel_queue(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| {
                matches!(n.state, NodeState::Ready)
                    && matches!(
                        n.mode,
                        ScheduleMode::Parallel | ScheduleMode::Flaky | ScheduleMode::Serial
                    )
                    && !n.force_solo()
            })
            .collect();
        ready.sort_by(|a, b| compare_by_critical_path(a, b));
        ready
    }

    /// Returns ready `ScheduleMode::Exclusive` nodes sorted by critical path.
    pub fn ready_exclusive_candidates(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready) && n.mode.is_exclusive())
            .collect();
        ready.sort_by(|a, b| compare_by_critical_path(a, b));
        ready
    }

    pub fn active_builds(&self) -> Vec<&ActiveBuild> {
        self.nodes
            .values()
            .filter_map(|n| match &n.state {
                NodeState::Running(active) => Some(active),
                _ => None,
            })
            .collect()
    }

    pub fn active_compute_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| matches!(&n.state, NodeState::Running(a) if a.mode != ScheduleMode::Fetch))
            .count()
    }

    pub fn active_fetch_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| matches!(&n.state, NodeState::Running(a) if a.mode == ScheduleMode::Fetch))
            .count()
    }

    pub fn update_active_build(
        &mut self,
        drv: &DrvPath,
        update: impl FnOnce(&mut ActiveBuild),
    ) -> Result<(), TransitionError> {
        let node = self
            .nodes
            .get_mut(drv)
            .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
        match &mut node.state {
            NodeState::Running(active) => {
                update(active);
                Ok(())
            }
            other => Err(TransitionError::InvalidTransition {
                drv_path: drv.clone(),
                from_state: crate::dag::state::state_name(other),
                action: "update active build telemetry",
            }),
        }
    }

    pub fn stats(&self) -> DagStats {
        let mut stats = DagStats {
            total: self.nodes.len(),
            ..Default::default()
        };
        for node in self.nodes.values() {
            match node.state {
                NodeState::Pending { .. } => stats.pending += 1,
                NodeState::Ready => stats.ready += 1,
                NodeState::Running(_) => stats.running += 1,
                NodeState::RetryWait { .. } => stats.retry_wait += 1,
                NodeState::Realized(_) => stats.realized += 1,
                NodeState::FailedPermanent(_) => stats.failed += 1,
                NodeState::Pruned { .. } => stats.pruned += 1,
            }
        }
        stats
    }

    pub fn is_complete(&self) -> bool {
        self.stats().is_complete()
    }

    pub fn mark_started(
        &mut self,
        drv: &DrvPath,
        active: ActiveBuild,
    ) -> Result<(), TransitionError> {
        let node = self
            .nodes
            .get_mut(drv)
            .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
        transition_start(drv, &mut node.state, active)
    }

    /// Marks a running node `Realized`, decrements `unmet_deps` of all pending dependents,
    /// and returns the list of dependents newly promoted to `Ready`.
    pub fn mark_realized(
        &mut self,
        drv: &DrvPath,
        metrics: BuildMetrics,
    ) -> Result<Vec<DrvPath>, TransitionError> {
        {
            let node = self
                .nodes
                .get_mut(drv)
                .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
            transition_realize(drv, &mut node.state, metrics)?;
            node.attempts = node.attempts.saturating_add(1);
            node.retry_constraint = None;
        }

        let dep_list = self.dependents.get(drv).cloned().unwrap_or_default();
        let mut promoted = Vec::new();
        for dependent in dep_list {
            let dep_node = self
                .nodes
                .get_mut(&dependent)
                .expect("dependent exists in nodes");
            if matches!(
                dep_node.state,
                NodeState::Pruned { .. } | NodeState::FailedPermanent(_)
            ) {
                continue;
            }
            if transition_dep_realized(&dependent, &mut dep_node.state)? {
                promoted.push(dependent);
            }
        }
        Ok(promoted)
    }

    /// Preempts a `Running` node back to `Ready` without incrementing `attempts`
    /// and while preserving any active `RetryConstraint`.
    pub fn mark_preempted(&mut self, drv: &DrvPath) -> Result<ActiveBuild, TransitionError> {
        let node = self
            .nodes
            .get_mut(drv)
            .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
        transition_preempt(drv, &mut node.state)
    }

    /// Moves a failed `Running` node into `RetryWait`, incrementing consumed `attempts` and
    /// storing the retry constraint so it survives promotion to `Ready` and any later preemption.
    pub fn mark_retry_wait(
        &mut self,
        drv: &DrvPath,
        next_cores: u16,
        force_solo: bool,
        mem_multiplier: f64,
        prev_failure_class: FailureClass,
        prev_tail_hash: Option<String>,
    ) -> Result<u8, TransitionError> {
        let node = self
            .nodes
            .get_mut(drv)
            .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
        let next_attempt = node.attempts.saturating_add(2);
        let mem_multiplier = if mem_multiplier.is_finite() && mem_multiplier >= 1.0 {
            mem_multiplier
        } else {
            1.0
        };
        transition_retry_wait(
            drv,
            &mut node.state,
            RetryWaitParams {
                attempt: next_attempt,
                next_cores,
                force_solo,
                prev_failure_class,
                prev_tail_hash: prev_tail_hash.clone(),
            },
        )?;
        node.attempts = node.attempts.saturating_add(1);
        node.retry_constraint = Some(RetryConstraint {
            next_attempt,
            cores: next_cores,
            force_solo,
            mem_multiplier,
            prev_failure_class,
            prev_tail_hash,
        });
        Ok(next_attempt)
    }

    pub fn promote_retry_ready(&mut self, drv: &DrvPath) -> Result<(), TransitionError> {
        let node = self
            .nodes
            .get_mut(drv)
            .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
        transition_retry_to_ready(drv, &mut node.state)?;
        Ok(())
    }

    /// Seeds persisted `last_tail_hash` values from SQLite so cross-run `--retry-failed`
    /// invocations can deduplicate identical repeating `Unknown` failures on attempt 1.
    pub fn seed_prior_tail_hashes(&mut self, records: &[DrvStateRecord]) {
        for rec in records {
            if let Some(hash) = &rec.last_tail_hash
                && let Some(node) = self.nodes.get_mut(&rec.drv_path)
            {
                node.prior_tail_hash = Some(hash.clone());
            }
        }
    }

    /// Marks a `Running` node `FailedPermanent` and transitively prunes ONLY its downstream
    /// dependents into `NodeState::Pruned { blocked_by }`, leaving independent branches untouched.
    pub fn mark_failed_permanent(
        &mut self,
        drv: &DrvPath,
        report: FailureReport,
    ) -> Result<Vec<DrvPath>, TransitionError> {
        {
            let node = self
                .nodes
                .get_mut(drv)
                .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
            transition_fail_permanent(drv, &mut node.state, report)?;
            node.attempts = node.attempts.saturating_add(1);
            node.retry_constraint = None;
        }
        self.prune_dependents(drv)
    }

    /// Seeds a pre-known `FAILED_PERMANENT` derivation (e.g. from SQLite when `--retry-failed`
    /// is false) at DAG initialization and immediately prunes its transitive dependents.
    pub fn seed_failed_permanent(
        &mut self,
        drv: &DrvPath,
        report: FailureReport,
        prior_attempts: u8,
    ) -> Result<Vec<DrvPath>, TransitionError> {
        {
            let node = self
                .nodes
                .get_mut(drv)
                .ok_or_else(|| TransitionError::UnknownNode(drv.clone()))?;
            if matches!(
                node.state,
                NodeState::Pruned { .. } | NodeState::FailedPermanent(_)
            ) {
                return Ok(Vec::new());
            }
            transition_seed_failed_permanent(drv, &mut node.state, report)?;
            node.attempts = prior_attempts;
            node.retry_constraint = None;
        }
        self.prune_dependents(drv)
    }

    /// Seeds all matching `DrvStateStatus::FailedPermanent` records in topological order so
    /// upstream root-cause failures prune their downstream dependents cleanly.
    pub fn seed_failed_from_records(
        &mut self,
        records: &[DrvStateRecord],
    ) -> Result<Vec<DrvPath>, TransitionError> {
        let mut by_drv: BTreeMap<&DrvPath, &DrvStateRecord> = BTreeMap::new();
        for rec in records {
            if rec.status == DrvStateStatus::FailedPermanent
                && self.nodes.contains_key(&rec.drv_path)
            {
                by_drv.insert(&rec.drv_path, rec);
            }
        }

        let topo = self.topo_order.clone();
        let mut all_pruned = Vec::new();
        for drv in &topo {
            if let Some(rec) = by_drv.get(drv) {
                let report = FailureReport {
                    class: rec.last_failure_class.unwrap_or(FailureClass::Unknown),
                    exit_code: 1,
                    failed_phase: None,
                    tail_hash: rec.last_tail_hash.clone(),
                    excerpt: rec
                        .last_error_excerpt
                        .clone()
                        .unwrap_or_else(|| "previously marked failed_permanent".to_owned()),
                    oom_source: OomAttributionSource::None,
                    log_path: None,
                };
                let attempts = rec.attempts.min(u32::from(u8::MAX)) as u8;
                let pruned = self.seed_failed_permanent(drv, report, attempts)?;
                all_pruned.extend(pruned);
            }
        }
        Ok(all_pruned)
    }

    fn prune_dependents(&mut self, failed_drv: &DrvPath) -> Result<Vec<DrvPath>, TransitionError> {
        let mut queue = VecDeque::new();
        let mut visited = BTreeSet::new();
        let mut newly_pruned = Vec::new();

        if let Some(direct) = self.dependents.get(failed_drv) {
            for dep in direct {
                if visited.insert(dep.clone()) {
                    queue.push_back(dep.clone());
                }
            }
        }

        while let Some(curr) = queue.pop_front() {
            let pruned = {
                let node = self
                    .nodes
                    .get_mut(&curr)
                    .expect("dependent exists in nodes");
                transition_prune(&curr, &mut node.state, failed_drv.clone())?
            };
            if pruned {
                newly_pruned.push(curr.clone());
                if let Some(next_deps) = self.dependents.get(&curr) {
                    for next in next_deps {
                        if visited.insert(next.clone()) {
                            queue.push_back(next.clone());
                        }
                    }
                }
            }
        }

        Ok(newly_pruned)
    }
}

fn resolve_duration(est_wall_sec: Option<f64>, cold_prior: ColdPrior) -> f64 {
    if let Some(sec) = est_wall_sec
        && sec.is_finite()
        && sec > 0.0
    {
        return sec;
    }
    let prior_wall = cold_prior.spec().default_wall_sec;
    if prior_wall.is_finite() && prior_wall > 0.0 {
        prior_wall
    } else {
        1.0
    }
}

fn compare_by_critical_path(a: &DagNode, b: &DagNode) -> std::cmp::Ordering {
    b.critical_path_sec
        .total_cmp(&a.critical_path_sec)
        .then_with(|| b.est_wall_sec.total_cmp(&a.est_wall_sec))
        .then_with(|| a.drv_path.cmp(&b.drv_path))
}

fn compute_topological_order(
    build_set: &BTreeSet<DrvPath>,
    deps: &BTreeMap<DrvPath, Vec<DrvPath>>,
    dependents: &BTreeMap<DrvPath, Vec<DrvPath>>,
) -> Result<Vec<DrvPath>, DagError> {
    let mut in_degree: BTreeMap<DrvPath, usize> = BTreeMap::new();
    let mut ready_queue: BTreeSet<DrvPath> = BTreeSet::new();

    for drv in build_set {
        let deg = deps[drv].len();
        in_degree.insert(drv.clone(), deg);
        if deg == 0 {
            ready_queue.insert(drv.clone());
        }
    }

    let mut order = Vec::with_capacity(build_set.len());
    while let Some(drv) = ready_queue.pop_first() {
        order.push(drv.clone());
        for dependent in &dependents[&drv] {
            let deg = in_degree
                .get_mut(dependent)
                .expect("dependent exists in in_degree");
            *deg -= 1;
            if *deg == 0 {
                ready_queue.insert(dependent.clone());
            }
        }
    }

    if order.len() != build_set.len() {
        let cycle_nodes = in_degree
            .into_iter()
            .filter_map(|(drv, deg)| (deg > 0).then_some(drv))
            .collect();
        return Err(DagError::CycleDetected { nodes: cycle_nodes });
    }

    Ok(order)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PressureBand;

    fn drv(id: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{id}.drv"
        ))
    }

    fn make_meta(id: &str, input_drvs: Vec<(DrvPath, Vec<&str>)>) -> DrvMeta {
        let path = drv(id);
        DrvMeta {
            drv_path: path,
            name: format!("{id}-1.0"),
            pname: id.to_owned(),
            version: "1.0".to_owned(),
            system: "x86_64-linux".to_owned(),
            outputs: BTreeMap::new(),
            input_drvs: input_drvs
                .into_iter()
                .map(|(d, outs)| (d, outs.into_iter().map(str::to_owned).collect()))
                .collect(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    fn make_spec(
        id: &str,
        mode: ScheduleMode,
        cold_prior: ColdPrior,
        est_wall_sec: Option<f64>,
    ) -> (DrvPath, DagNodeSpec) {
        let path = drv(id);
        let (min_cores, max_cores) = if mode.is_single_core() {
            (1, 1)
        } else if mode == ScheduleMode::Flaky {
            (1, 8)
        } else {
            (1, 32)
        };
        let accelerator = match cold_prior {
            ColdPrior::Cuda => Accelerator::Cuda,
            ColdPrior::Rocm => Accelerator::Rocm,
            _ => Accelerator::None,
        };
        (
            path.clone(),
            DagNodeSpec {
                drv_path: path,
                pkg_key: PkgKey::from(id),
                mode,
                mode_source: ModeSource::Default,
                accelerator,
                quiet_host: cold_prior == ColdPrior::ExclusivePgo,
                cold_prior,
                min_cores,
                max_cores,
                max_retries: 2,
                is_mem_heavy: matches!(
                    cold_prior,
                    ColdPrior::Cuda | ColdPrior::Rocm | ColdPrior::ExclusivePgo
                ),
                est_wall_sec,
                explicit_outputs: Vec::new(),
            },
        )
    }

    fn active_for(node: &DagNode) -> ActiveBuild {
        let assigned = node.max_cores.min(8).max(node.min_cores);
        let footprint = if node.is_fetch() { 0 } else { assigned };
        ActiveBuild {
            drv_path: node.drv_path.clone(),
            pkg_key: node.pkg_key.clone(),
            mode: node.mode,
            mode_source: node.mode_source,
            accelerator: node.accelerator,
            quiet_host: node.quiet_host,
            is_mem_heavy: node.is_mem_heavy,
            force_solo: node.force_solo(),
            assigned_cores: assigned,
            effective_core_footprint: footprint,
            predicted_peak_bytes: node.cold_prior.predict_mem_bytes(assigned),
            live_commit_bytes: 0,
            ram_commit_bytes: 0,
            started_unix: 1_700_000_000,
            elapsed_sec: 0.0,
            current_phase: None,
            attempt: node.next_attempt(),
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: 64 * 1024 * 1024 * 1024,
            preempting: false,
        }
    }

    fn compile_failure() -> FailureReport {
        FailureReport {
            class: FailureClass::DeterministicCompile,
            exit_code: 2,
            failed_phase: Some("buildPhase".into()),
            tail_hash: Some("0123456789abcdef".into()),
            excerpt: "undefined reference to `broken_sym`".into(),
            oom_source: OomAttributionSource::None,
            log_path: None,
        }
    }

    #[test]
    fn diamond_dag_realization_and_exact_required_output_unions() {
        // Diamond: A -> B (needs out), A -> C (needs out, dev), B + C -> D (needs out)
        // Plus an external already-built dep X not in to_build that must be ignored.
        let a = drv("liba");
        let b = drv("libb");
        let c = drv("libc");
        let d = drv("toplevel");
        let ext = drv("already-built-glibc");

        let metas = BTreeMap::from([
            (
                a.clone(),
                make_meta("liba", vec![(ext.clone(), vec!["out"])]),
            ),
            (b.clone(), make_meta("libb", vec![(a.clone(), vec!["out"])])),
            (
                c.clone(),
                make_meta("libc", vec![(a.clone(), vec!["out", "dev"])]),
            ),
            (
                d.clone(),
                make_meta(
                    "toplevel",
                    vec![(b.clone(), vec!["out"]), (c.clone(), vec!["bin"])],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "liba",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(20.0),
            ),
            make_spec(
                "libb",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(100.0),
            ),
            make_spec(
                "libc",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(50.0),
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                ColdPrior::Serial,
                Some(10.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[a.clone(), b.clone(), c.clone(), d.clone()],
            &metas,
            specs,
            Some(&d),
        )
        .unwrap();

        assert_eq!(dag.deps(&a), &[]);
        assert_eq!(dag.required_outputs(&a), &["dev", "out"]);
        assert_eq!(dag.required_outputs(&b), &["out"]);
        assert_eq!(dag.required_outputs(&c), &["bin"]);
        assert_eq!(dag.required_outputs(&d), &["*"]);

        // Critical path scores: D=10, B=110, C=60, A=20+max(110,60)=130.
        assert_eq!(dag.node(&d).unwrap().critical_path_sec(), 10.0);
        assert_eq!(dag.node(&b).unwrap().critical_path_sec(), 110.0);
        assert_eq!(dag.node(&c).unwrap().critical_path_sec(), 60.0);
        assert_eq!(dag.node(&a).unwrap().critical_path_sec(), 130.0);

        // Initially only A is Ready.
        let ready: Vec<&DrvPath> = dag.ready_candidates().iter().map(|n| &n.drv_path).collect();
        assert_eq!(ready, vec![&a]);

        // Build & realize A -> promotes B and C, ordered B (cp 110) before C (cp 60).
        dag.mark_started(&a, active_for(dag.node(&a).unwrap()))
            .unwrap();
        assert_eq!(dag.active_compute_count(), 1);
        assert_eq!(dag.active_fetch_count(), 0);
        let promoted = dag.mark_realized(&a, BuildMetrics::default()).unwrap();
        assert_eq!(promoted.len(), 2);

        let ready: Vec<&DrvPath> = dag.ready_candidates().iter().map(|n| &n.drv_path).collect();
        assert_eq!(ready, vec![&b, &c]);
        assert_eq!(
            dag.node(&d).unwrap().state,
            NodeState::Pending { unmet_deps: 2 }
        );

        // Realize B -> D still Pending(1).
        dag.mark_started(&b, active_for(dag.node(&b).unwrap()))
            .unwrap();
        assert!(
            dag.mark_realized(&b, BuildMetrics::default())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            dag.node(&d).unwrap().state,
            NodeState::Pending { unmet_deps: 1 }
        );

        // Realize C -> D promoted to Ready.
        dag.mark_started(&c, active_for(dag.node(&c).unwrap()))
            .unwrap();
        let promoted = dag.mark_realized(&c, BuildMetrics::default()).unwrap();
        assert_eq!(promoted, vec![d.clone()]);

        dag.mark_started(&d, active_for(dag.node(&d).unwrap()))
            .unwrap();
        dag.mark_realized(&d, BuildMetrics::default()).unwrap();
        assert!(dag.stats().all_realized());
        assert!(dag.is_complete());
    }

    #[test]
    fn cp_lpt_launches_long_critical_chains_first_and_exposes_ready_queue_views() {
        // Chain 1: llvm (600) -> rustc (900) -> firefox (1800) -> top (10)  => cp(llvm)=3310
        // Chain 2: cuda (300) -> torch (1200) -> top (10)                   => cp(cuda)=1510
        // Leaf 3:  small (15) -> top (10)                                   => cp(small)=25
        // Fetch 4: tarball (default 10) -> small (15)                       => cp(tarball)=35
        // Exclusive leaf 5: pgo_leaf (default 1800) -> top (10)             => cp(pgo_leaf)=1810
        let llvm = drv("llvm");
        let rustc = drv("rustc");
        let firefox = drv("firefox-unwrapped");
        let cuda = drv("cuda");
        let torch = drv("torch");
        let tarball = drv("tarball");
        let small = drv("small");
        let pgo_leaf = drv("pgo-leaf");
        let top = drv("toplevel");

        let metas = BTreeMap::from([
            (llvm.clone(), make_meta("llvm", vec![])),
            (
                rustc.clone(),
                make_meta("rustc", vec![(llvm.clone(), vec!["out"])]),
            ),
            (
                firefox.clone(),
                make_meta("firefox-unwrapped", vec![(rustc.clone(), vec!["out"])]),
            ),
            (cuda.clone(), make_meta("cuda", vec![])),
            (
                torch.clone(),
                make_meta("torch", vec![(cuda.clone(), vec!["out"])]),
            ),
            (tarball.clone(), make_meta("tarball", vec![])),
            (
                small.clone(),
                make_meta("small", vec![(tarball.clone(), vec!["out"])]),
            ),
            (pgo_leaf.clone(), make_meta("pgo-leaf", vec![])),
            (
                top.clone(),
                make_meta(
                    "toplevel",
                    vec![
                        (firefox.clone(), vec!["out"]),
                        (torch.clone(), vec!["out"]),
                        (small.clone(), vec!["out"]),
                        (pgo_leaf.clone(), vec!["out"]),
                    ],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "llvm",
                ScheduleMode::Parallel,
                ColdPrior::BigParallel,
                Some(600.0),
            ),
            make_spec(
                "rustc",
                ScheduleMode::Parallel,
                ColdPrior::BigParallel,
                Some(900.0),
            ),
            make_spec(
                "firefox-unwrapped",
                ScheduleMode::Exclusive,
                ColdPrior::ExclusivePgo,
                Some(1800.0),
            ),
            make_spec(
                "cuda",
                ScheduleMode::Parallel,
                ColdPrior::BigParallel,
                Some(300.0),
            ),
            make_spec(
                "torch",
                ScheduleMode::Parallel,
                ColdPrior::Cuda,
                Some(1200.0),
            ),
            make_spec("tarball", ScheduleMode::Fetch, ColdPrior::Fetch, None),
            make_spec(
                "small",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(15.0),
            ),
            make_spec(
                "pgo-leaf",
                ScheduleMode::Exclusive,
                ColdPrior::ExclusivePgo,
                None,
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                ColdPrior::Serial,
                Some(10.0),
            ),
        ]);

        let all = vec![
            llvm.clone(),
            rustc.clone(),
            firefox.clone(),
            cuda.clone(),
            torch.clone(),
            tarball.clone(),
            small.clone(),
            pgo_leaf.clone(),
            top.clone(),
        ];
        let mut dag = BuildDag::new(&all, &metas, specs, Some(&top)).unwrap();

        let ready: Vec<&DrvPath> = dag.ready_candidates().iter().map(|n| &n.drv_path).collect();
        assert_eq!(ready, vec![&llvm, &pgo_leaf, &cuda, &tarball]);

        let fetch_first: Vec<&DrvPath> = dag
            .ready_candidates_fetch_first()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(fetch_first, vec![&tarball, &llvm, &pgo_leaf, &cuda]);

        let fetches: Vec<&DrvPath> = dag
            .ready_fetch_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(fetches, vec![&tarball]);

        let compute: Vec<&DrvPath> = dag
            .ready_compute_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(compute, vec![&llvm, &pgo_leaf, &cuda]);

        // Parallel water-filling queue Q_k excludes Fetch and Exclusive nodes.
        let parallel_q: Vec<&DrvPath> = dag
            .ready_parallel_queue()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(parallel_q, vec![&llvm, &cuda]);

        let exclusive: Vec<&DrvPath> = dag
            .ready_exclusive_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(exclusive, vec![&pgo_leaf]);
        assert!(dag.node(&pgo_leaf).unwrap().quiet_host);
        assert_eq!(dag.node(&pgo_leaf).unwrap().est_wall_sec, 1800.0);

        let plan_order: Vec<&DrvPath> = dag
            .critical_path_order()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(plan_order[0], &llvm);
        assert_eq!(plan_order[1], &rustc);
        // `firefox-unwrapped` and `pgo-leaf` tie on `critical_path_sec = 1810s` / `est_wall_sec = 1800s`,
        // so `compare_by_critical_path` breaks the tie lexicographically by `drv_path`.
        assert_eq!(plan_order[2], &firefox);
        assert_eq!(plan_order[3], &pgo_leaf);
        assert_eq!(plan_order[4], &cuda);
        assert_eq!(plan_order[5], &torch);

        // Active fetch vs compute counters track independently.
        dag.mark_started(&tarball, active_for(dag.node(&tarball).unwrap()))
            .unwrap();
        assert_eq!(dag.active_fetch_count(), 1);
        assert_eq!(dag.active_compute_count(), 0);
    }

    #[test]
    fn ready_parallel_queue_includes_serial_peers_and_excludes_force_solo() {
        let par = drv("big-parallel");
        let flaky = drv("flaky-lib");
        let ser_ready = drv("serial-peer");
        let ser_solo = drv("serial-retry");
        let fetch = drv("src-fetch");
        let excl = drv("pgo-excl");

        let metas = BTreeMap::from([
            (par.clone(), make_meta("big-parallel", vec![])),
            (flaky.clone(), make_meta("flaky-lib", vec![])),
            (ser_ready.clone(), make_meta("serial-peer", vec![])),
            (ser_solo.clone(), make_meta("serial-retry", vec![])),
            (fetch.clone(), make_meta("src-fetch", vec![])),
            (excl.clone(), make_meta("pgo-excl", vec![])),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "big-parallel",
                ScheduleMode::Parallel,
                ColdPrior::BigParallel,
                Some(300.0),
            ),
            make_spec(
                "flaky-lib",
                ScheduleMode::Flaky,
                ColdPrior::Standard,
                Some(120.0),
            ),
            make_spec(
                "serial-peer",
                ScheduleMode::Serial,
                ColdPrior::Serial,
                Some(45.0),
            ),
            make_spec(
                "serial-retry",
                ScheduleMode::Serial,
                ColdPrior::Serial,
                Some(60.0),
            ),
            make_spec("src-fetch", ScheduleMode::Fetch, ColdPrior::Fetch, None),
            make_spec(
                "pgo-excl",
                ScheduleMode::Exclusive,
                ColdPrior::ExclusivePgo,
                Some(1800.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[
                par.clone(),
                flaky.clone(),
                ser_ready.clone(),
                ser_solo.clone(),
                fetch.clone(),
                excl.clone(),
            ],
            &metas,
            specs,
            None,
        )
        .unwrap();

        // Initially Parallel, Flaky, and both Serial peers are co-schedulable in CP-LPT order;
        // Fetch and Exclusive are excluded.
        let initial_q: Vec<&DrvPath> = dag
            .ready_parallel_queue()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(initial_q, vec![&par, &flaky, &ser_solo, &ser_ready]);

        // Once a Serial node enters force_solo retry, it leaves ready_parallel_queue while
        // non-solo Serial peers remain so water-filling reserves 1 core for them.
        dag.mark_started(&ser_solo, active_for(dag.node(&ser_solo).unwrap()))
            .unwrap();
        dag.mark_retry_wait(&ser_solo, 1, true, 1.0, FailureClass::TransientFlaky, None)
            .unwrap();
        dag.promote_retry_ready(&ser_solo).unwrap();

        let after_retry_q: Vec<&DrvPath> = dag
            .ready_parallel_queue()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(after_retry_q, vec![&par, &flaky, &ser_ready]);
    }

    #[test]
    fn transitive_pruning_preserves_independent_branches() {
        // Branch 1: broken -> mid -> top
        // Branch 2: indep_a -> indep_b -> top
        // Failure of `broken` must prune `mid` and `top`, while `indep_a` and `indep_b` finish cleanly!
        let broken = drv("broken");
        let mid = drv("mid");
        let indep_a = drv("indep-a");
        let indep_b = drv("indep-b");
        let top = drv("toplevel");

        let metas = BTreeMap::from([
            (broken.clone(), make_meta("broken", vec![])),
            (
                mid.clone(),
                make_meta("mid", vec![(broken.clone(), vec!["out"])]),
            ),
            (indep_a.clone(), make_meta("indep-a", vec![])),
            (
                indep_b.clone(),
                make_meta("indep-b", vec![(indep_a.clone(), vec!["out"])]),
            ),
            (
                top.clone(),
                make_meta(
                    "toplevel",
                    vec![(mid.clone(), vec!["out"]), (indep_b.clone(), vec!["out"])],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "broken",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
            make_spec(
                "mid",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
            make_spec(
                "indep-a",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
            make_spec(
                "indep-b",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                ColdPrior::Serial,
                Some(5.0),
            ),
        ]);
        let mut dag = BuildDag::new(
            &[
                broken.clone(),
                mid.clone(),
                indep_a.clone(),
                indep_b.clone(),
                top.clone(),
            ],
            &metas,
            specs,
            Some(&top),
        )
        .unwrap();

        dag.mark_started(&broken, active_for(dag.node(&broken).unwrap()))
            .unwrap();
        let pruned = dag
            .mark_failed_permanent(&broken, compile_failure())
            .unwrap();
        assert_eq!(pruned.len(), 2);
        assert!(pruned.contains(&mid));
        assert!(pruned.contains(&top));

        assert_eq!(
            dag.node(&mid).unwrap().state,
            NodeState::Pruned {
                blocked_by: broken.clone()
            }
        );
        assert_eq!(
            dag.node(&top).unwrap().state,
            NodeState::Pruned {
                blocked_by: broken.clone()
            }
        );

        // Independent branch remains Ready -> Pending and completes cleanly.
        assert_eq!(dag.node(&indep_a).unwrap().state, NodeState::Ready);
        dag.mark_started(&indep_a, active_for(dag.node(&indep_a).unwrap()))
            .unwrap();
        let promoted = dag
            .mark_realized(&indep_a, BuildMetrics::default())
            .unwrap();
        assert_eq!(promoted, vec![indep_b.clone()]);

        dag.mark_started(&indep_b, active_for(dag.node(&indep_b).unwrap()))
            .unwrap();
        // Realizing indep_b must safely skip already-pruned `top`.
        assert!(
            dag.mark_realized(&indep_b, BuildMetrics::default())
                .unwrap()
                .is_empty()
        );

        let stats = dag.stats();
        assert_eq!(stats.total, 5);
        assert_eq!(stats.realized, 2);
        assert_eq!(stats.failed, 1);
        assert_eq!(stats.pruned, 2);
        assert!(stats.is_complete());
        assert!(!stats.all_realized());
    }

    #[test]
    fn preemption_does_not_burn_attempts_and_preserves_retry_constraint() {
        let pkg = drv("chromium");
        let metas = BTreeMap::from([(pkg.clone(), make_meta("chromium", vec![]))]);
        let specs = BTreeMap::from([make_spec(
            "chromium",
            ScheduleMode::Parallel,
            ColdPrior::BigParallel,
            Some(600.0),
        )]);

        let mut dag = BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg)).unwrap();

        // Attempt 1 starts and gets CRITICAL-preempted.
        assert_eq!(dag.node(&pkg).unwrap().attempts, 0);
        assert_eq!(dag.node(&pkg).unwrap().next_attempt(), 1);
        assert_eq!(dag.node(&pkg).unwrap().retry_mem_multiplier(), 1.0);
        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        dag.mark_preempted(&pkg).unwrap();
        assert_eq!(dag.node(&pkg).unwrap().attempts, 0);
        assert_eq!(dag.node(&pkg).unwrap().next_attempt(), 1);
        assert_eq!(dag.node(&pkg).unwrap().state, NodeState::Ready);

        // Attempt 1 restarts and fails with OOM -> RetryWait(attempt=2, cores=8, solo=true, mult=1.25).
        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        let next = dag
            .mark_retry_wait(&pkg, 8, true, 1.25, FailureClass::OomOrResource, None)
            .unwrap();
        assert_eq!(next, 2);
        assert_eq!(dag.node(&pkg).unwrap().attempts, 1);
        assert_eq!(dag.node(&pkg).unwrap().next_attempt(), 2);

        dag.promote_retry_ready(&pkg).unwrap();
        assert_eq!(dag.node(&pkg).unwrap().state, NodeState::Ready);
        assert!(dag.node(&pkg).unwrap().force_solo());
        assert_eq!(dag.node(&pkg).unwrap().retry_mem_multiplier(), 1.25);
        // Force-solo retry node is excluded from the concurrent parallel water-filling queue.
        assert!(dag.ready_parallel_queue().is_empty());
        assert_eq!(
            dag.node(&pkg)
                .unwrap()
                .retry_constraint
                .as_ref()
                .unwrap()
                .cores,
            8
        );

        // Attempt 2 starts and is preempted -> still attempt 2, still solo @ 8 cores & 1.25x mem!
        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        dag.mark_preempted(&pkg).unwrap();
        assert_eq!(dag.node(&pkg).unwrap().attempts, 1);
        assert_eq!(dag.node(&pkg).unwrap().next_attempt(), 2);
        assert_eq!(dag.node(&pkg).unwrap().retry_mem_multiplier(), 1.25);
        assert_eq!(
            dag.node(&pkg)
                .unwrap()
                .retry_constraint
                .as_ref()
                .unwrap()
                .cores,
            8
        );
    }

    #[test]
    fn seed_pre_known_failed_permanent_prunes_immediately_on_init() {
        let bad = drv("bad-pkg");
        let downstream = drv("depends-on-bad");
        let sibling = drv("healthy-sibling");

        let metas = BTreeMap::from([
            (bad.clone(), make_meta("bad-pkg", vec![])),
            (
                downstream.clone(),
                make_meta("depends-on-bad", vec![(bad.clone(), vec!["out"])]),
            ),
            (sibling.clone(), make_meta("healthy-sibling", vec![])),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "bad-pkg",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(30.0),
            ),
            make_spec(
                "depends-on-bad",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(30.0),
            ),
            make_spec(
                "healthy-sibling",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(30.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[bad.clone(), downstream.clone(), sibling.clone()],
            &metas,
            specs,
            None,
        )
        .unwrap();

        let records = vec![
            DrvStateRecord {
                drv_path: bad.clone(),
                pkg_key: PkgKey::from("bad-pkg"),
                status: DrvStateStatus::FailedPermanent,
                attempts: 1,
                last_failure_class: Some(FailureClass::DeterministicCompile),
                last_tail_hash: Some("abcdef0123456789".into()),
                last_error_excerpt: Some("error[E0308]: mismatched types".into()),
                updated_at: 1_700_000_000,
            },
            // Unrelated record from an older flake.lock must be ignored.
            DrvStateRecord {
                drv_path: drv("stale-old-drv"),
                pkg_key: PkgKey::from("stale"),
                status: DrvStateStatus::FailedPermanent,
                attempts: 2,
                last_failure_class: Some(FailureClass::Unknown),
                last_tail_hash: None,
                last_error_excerpt: None,
                updated_at: 1_700_000_000,
            },
        ];

        let pruned = dag.seed_failed_from_records(&records).unwrap();
        assert_eq!(pruned, vec![downstream.clone()]);
        assert!(matches!(
            dag.node(&bad).unwrap().state,
            NodeState::FailedPermanent(_)
        ));
        assert_eq!(
            dag.node(&downstream).unwrap().state,
            NodeState::Pruned {
                blocked_by: bad.clone()
            }
        );
        assert_eq!(dag.ready_candidates().len(), 1);
        assert_eq!(dag.ready_candidates()[0].drv_path, sibling);
    }

    #[test]
    fn cycle_detection_rejects_malformed_graph() {
        let a = drv("cycle-a");
        let b = drv("cycle-b");
        let metas = BTreeMap::from([
            (
                a.clone(),
                make_meta("cycle-a", vec![(b.clone(), vec!["out"])]),
            ),
            (
                b.clone(),
                make_meta("cycle-b", vec![(a.clone(), vec!["out"])]),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "cycle-a",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
            make_spec(
                "cycle-b",
                ScheduleMode::Parallel,
                ColdPrior::Standard,
                Some(10.0),
            ),
        ]);

        let err = BuildDag::new(&[a.clone(), b.clone()], &metas, specs, None).unwrap_err();
        match err {
            DagError::CycleDetected { nodes } => {
                assert_eq!(nodes.len(), 2);
                assert!(nodes.contains(&a));
                assert!(nodes.contains(&b));
            }
            other => panic!("expected CycleDetected, got {other:?}"),
        }

        // Self-loop must also be rejected.
        let self_drv = drv("self-loop");
        let self_metas = BTreeMap::from([(
            self_drv.clone(),
            make_meta("self-loop", vec![(self_drv.clone(), vec!["out"])]),
        )]);
        let self_specs = BTreeMap::from([make_spec(
            "self-loop",
            ScheduleMode::Parallel,
            ColdPrior::Standard,
            Some(5.0),
        )]);
        assert!(matches!(
            BuildDag::new(&[self_drv], &self_metas, self_specs, None),
            Err(DagError::CycleDetected { .. })
        ));
    }

    #[test]
    fn empty_dag_and_retry_promotion_lifecycle() {
        let empty = BuildDag::new(&[], &BTreeMap::new(), BTreeMap::new(), None).unwrap();
        assert!(empty.is_empty());
        assert!(empty.is_complete());
        assert!(empty.stats().all_realized());

        let pkg = drv("flaky-pkg");
        let metas = BTreeMap::from([(pkg.clone(), make_meta("flaky-pkg", vec![]))]);
        let specs = BTreeMap::from([make_spec(
            "flaky-pkg",
            ScheduleMode::Flaky,
            ColdPrior::Standard,
            Some(f64::NAN),
        )]);
        let mut dag = BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg)).unwrap();
        // NaN estimate falls back to Standard cold prior (45.0s), yielding a clean positive critical_path_sec.
        assert_eq!(dag.node(&pkg).unwrap().est_wall_sec, 45.0);
        assert_eq!(dag.node(&pkg).unwrap().critical_path_sec(), 45.0);

        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        dag.mark_retry_wait(
            &pkg,
            4,
            true,
            1.0,
            FailureClass::TransientFlaky,
            Some("abc".into()),
        )
        .unwrap();
        assert_eq!(dag.stats().retry_wait, 1);

        dag.promote_retry_ready(&pkg).unwrap();
        assert_eq!(dag.stats().ready, 1);

        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        dag.mark_realized(&pkg, BuildMetrics::default()).unwrap();
        assert_eq!(dag.node(&pkg).unwrap().attempts, 2);
        assert!(dag.node(&pkg).unwrap().retry_constraint.is_none());
        assert!(dag.stats().all_realized());
    }

    #[test]
    fn seed_prior_tail_hashes_feeds_attempt1_and_yields_to_in_run_retry_hash() {
        let pkg = drv("mystery-pkg");
        let metas = BTreeMap::from([(pkg.clone(), make_meta("mystery-pkg", vec![]))]);
        let specs = BTreeMap::from([make_spec(
            "mystery-pkg",
            ScheduleMode::Parallel,
            ColdPrior::Standard,
            Some(30.0),
        )]);
        let mut dag = BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg)).unwrap();

        dag.seed_prior_tail_hashes(&[DrvStateRecord {
            drv_path: pkg.clone(),
            pkg_key: PkgKey::from("mystery-pkg"),
            status: DrvStateStatus::FailedPermanent,
            attempts: 1,
            last_failure_class: Some(FailureClass::Unknown),
            last_tail_hash: Some("1111111111111111".into()),
            last_error_excerpt: None,
            updated_at: 1_700_000_000,
        }]);
        assert_eq!(
            dag.node(&pkg).unwrap().prev_tail_hash(),
            Some("1111111111111111")
        );

        dag.mark_started(&pkg, active_for(dag.node(&pkg).unwrap()))
            .unwrap();
        dag.mark_retry_wait(
            &pkg,
            8,
            true,
            1.0,
            FailureClass::Unknown,
            Some("2222222222222222".into()),
        )
        .unwrap();
        assert_eq!(
            dag.node(&pkg).unwrap().prev_tail_hash(),
            Some("2222222222222222")
        );
    }
}
