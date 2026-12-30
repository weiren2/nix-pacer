use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use crate::control::sizer::{NominalCoresInput, nominal_cores_for_node};
use crate::dag::state::{
    RetryWaitParams, TransitionError, initial_state, transition_dep_realized,
    transition_fail_permanent, transition_preempt, transition_prune, transition_realize,
    transition_retry_to_ready, transition_retry_wait, transition_seed_failed_permanent,
    transition_start,
};
use crate::types::{
    Accelerator, ActiveBuild, BuildKind, BuildMetrics, BuildTiming, DrvMeta, DrvPath,
    DrvStateRecord, DrvStateStatus, FailureClass, FailureReport, ModeSource, NodeState,
    OomAttributionSource, PkgKey, ScheduleMode,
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
    pub build_kind: BuildKind,
    pub is_lightweight: bool,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub timing: BuildTiming,
    pub max_retries: u8,
    pub is_mem_heavy: bool,
    pub matched_rule: Option<String>,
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
    pub build_kind: BuildKind,
    pub is_lightweight: bool,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub timing: BuildTiming,
    pub max_retries: u8,
    pub is_mem_heavy: bool,
    pub matched_rule: Option<String>,
    pub required_outputs: Vec<String>,
    pub est_wall_sec: f64,
    pub critical_path_sec: f64,
    pub downstream_compute_count: usize,
    pub downstream_compute_work_sec: f64,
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

    pub const fn is_fast_lane(&self) -> bool {
        matches!(self.mode, ScheduleMode::Fetch) || self.is_lightweight
    }

    pub const fn is_active_lightweight(&self) -> bool {
        self.is_lightweight && self.retry_constraint.is_none()
    }

    pub const fn is_compute(&self) -> bool {
        !matches!(self.mode, ScheduleMode::Fetch) && !self.is_active_lightweight()
    }

    pub const fn critical_path_sec(&self) -> f64 {
        self.critical_path_sec
    }

    pub fn downstream_critical_path_sec(&self) -> f64 {
        (self.critical_path_sec - self.est_wall_sec).max(0.0)
    }

    /// Lower bound on wall time required after this node completes on a `pool_cores`-core host:
    /// `max(downstream_critical_path_sec, downstream_compute_work_sec / pool_cores)`.
    pub fn downstream_lower_bound_sec(&self, pool_cores: u16) -> f64 {
        self.downstream_critical_path_sec()
            .max(self.downstream_compute_work_sec / f64::from(pool_cores.max(1)))
    }

    /// Scheduling priority score (seconds) combining this node's own estimated wall time with
    /// the lower bound on downstream critical-path / blocked-work time.
    pub fn priority_sec(&self, pool_cores: u16) -> f64 {
        self.est_wall_sec + self.downstream_lower_bound_sec(pool_cores)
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
    green_budget: u16,
    nodes: BTreeMap<DrvPath, DagNode>,
    deps: BTreeMap<DrvPath, Vec<DrvPath>>,
    dependents: BTreeMap<DrvPath, Vec<DrvPath>>,
    topo_order: Vec<DrvPath>,
}

impl BuildDag {
    /// Builds a validated, acyclic build DAG with exact required output unions,
    /// bottom-up critical-path scores, and exact transitive downstream compute work.
    pub fn new(
        to_build: &[DrvPath],
        metas: &BTreeMap<DrvPath, DrvMeta>,
        mut specs: BTreeMap<DrvPath, DagNodeSpec>,
        top_drv: Option<&DrvPath>,
        green_budget: u16,
    ) -> Result<Self, DagError> {
        let build_set: BTreeSet<DrvPath> = to_build.iter().cloned().collect();
        validate_build_inputs(&build_set, metas, &specs)?;

        let DependencyGraph {
            deps,
            dependents,
            mut collected_outputs,
        } = build_dependency_graph(&build_set, metas);
        let topo_order = compute_topological_order(&build_set, &deps, &dependents)?;

        let mut nodes = BTreeMap::new();
        for drv in &build_set {
            let meta = &metas[drv];
            let spec = specs.remove(drv).expect("validated spec presence");
            let out_set = collected_outputs.get_mut(drv).expect("drv is in build_set");
            let is_top = top_drv.is_some_and(|top| top == drv);
            nodes.insert(
                drv.clone(),
                build_dag_node(drv, meta, spec, out_set, deps[drv].len(), is_top),
            );
        }

        let mut dag = Self {
            top_drv: top_drv.cloned(),
            green_budget: green_budget.max(1),
            nodes,
            deps,
            dependents,
            topo_order,
        };
        dag.compute_critical_paths();
        Ok(dag)
    }

    pub const fn green_budget(&self) -> u16 {
        self.green_budget
    }

    /// Recomputes `critical_path_sec`, `downstream_compute_count`, and
    /// `downstream_compute_work_sec` in one reverse-topological bitset pass (`O(E * V / 64)`),
    /// excluding `FailedPermanent` and `Pruned` nodes and counting diamond descendants once.
    pub fn compute_critical_paths(&mut self) {
        let n = self.topo_order.len();
        if n == 0 {
            return;
        }

        let words = n.div_ceil(64);
        let mut idx_of: HashMap<&DrvPath, usize> = HashMap::with_capacity(n);
        let mut is_live = vec![false; n];
        let mut is_compute = vec![false; n];
        let mut work_1c = vec![0.0_f64; n];
        let mut est_wall = vec![0.0_f64; n];

        for (i, drv) in self.topo_order.iter().enumerate() {
            idx_of.insert(drv, i);
            let node = &self.nodes[drv];
            let live = !matches!(
                node.state,
                NodeState::FailedPermanent(_) | NodeState::Pruned { .. }
            );
            is_live[i] = live;
            est_wall[i] = node.est_wall_sec;
            let compute = live && node.is_compute();
            is_compute[i] = compute;
            if compute {
                let w = node.timing.wall_sec_at(1);
                work_1c[i] = if w.is_finite() && w > 0.0 { w } else { 0.0 };
            }
        }

        let mut cp = vec![0.0_f64; n];
        let mut desc_bits: Vec<Vec<u64>> = vec![vec![0u64; words]; n];
        let mut down_counts = vec![0usize; n];
        let mut down_works = vec![0.0_f64; n];

        for i in (0..n).rev() {
            let drv = &self.topo_order[i];
            let mut max_dep_cp = 0.0_f64;
            if is_live[i]
                && let Some(deps_out) = self.dependents.get(drv)
            {
                for dep in deps_out {
                    let Some(&j) = idx_of.get(dep) else {
                        continue;
                    };
                    if !is_live[j] {
                        continue;
                    }
                    max_dep_cp = max_dep_cp.max(cp[j]);
                    debug_assert!(i < j, "dependent edge violated topological order");
                    if i < j {
                        let (lo, hi) = desc_bits.split_at_mut(j);
                        for (dst, &src) in lo[i].iter_mut().zip(hi[0].iter()) {
                            *dst |= src;
                        }
                    }
                    if is_compute[j] {
                        desc_bits[i][j / 64] |= 1u64 << (j % 64);
                    }
                }
            }

            cp[i] = est_wall[i] + max_dep_cp;

            let mut count = 0usize;
            let mut work = 0.0_f64;
            for (word_idx, &word) in desc_bits[i].iter().enumerate() {
                let mut bits = word;
                let base = word_idx * 64;
                while bits != 0 {
                    let tz = bits.trailing_zeros() as usize;
                    let target = base + tz;
                    count += 1;
                    work += work_1c[target];
                    bits &= bits - 1;
                }
            }
            down_counts[i] = count;
            down_works[i] = work;
        }

        for i in 0..n {
            let drv = &self.topo_order[i];
            if let Some(node) = self.nodes.get_mut(drv) {
                node.critical_path_sec = cp[i];
                node.downstream_compute_count = down_counts[i];
                node.downstream_compute_work_sec = down_works[i];
            }
        }
    }

    /// Refreshes `timing` and `est_wall_sec` on any unstarted (`Pending`, `Ready`, or
    /// `RetryWait`) nodes matching `pkg_key` after a mid-run profile update, then recomputes
    /// critical paths and downstream blocked work if at least one unstarted node matched.
    pub fn refresh_pkg_timing(
        &mut self,
        pkg_key: &PkgKey,
        timing: BuildTiming,
        solo_budget: u16,
        host_threads: u16,
    ) -> usize {
        let mut updated = 0usize;
        let green_budget = self.green_budget;
        for node in self.nodes.values_mut() {
            if node.pkg_key != *pkg_key || !is_unstarted_state(&node.state) {
                continue;
            }
            apply_node_timing(node, timing, green_budget, solo_budget, host_threads);
            updated += 1;
        }
        if updated > 0 {
            self.compute_critical_paths();
        }
        updated
    }

    /// Refreshes policy classification (`is_mem_heavy` allowing both promotion and demotion,
    /// `is_lightweight`, `mode`, `mode_source`, `quiet_host`, `build_kind`, `accelerator`, and
    /// `timing`) on unstarted (`Pending`, `Ready`, or `RetryWait`) nodes matching `pkg_key`,
    /// strictly preserving `ModeSource::Manual` modes and existing `RetryConstraint`s, then
    /// recomputes critical paths if at least one node updated.
    pub fn refresh_pkg_policy(
        &mut self,
        pkg_key: &PkgKey,
        solo_budget: u16,
        host_threads: u16,
        mut resolve_spec: impl FnMut(&DagNode) -> Option<DagNodeSpec>,
    ) -> usize {
        let mut updated = 0usize;
        let green_budget = self.green_budget;
        for node in self.nodes.values_mut() {
            if node.pkg_key != *pkg_key || !is_unstarted_state(&node.state) {
                continue;
            }
            let Some(spec) = resolve_spec(node) else {
                continue;
            };
            if node.mode_source != ModeSource::Manual {
                node.mode = spec.mode;
                node.mode_source = spec.mode_source;
                node.quiet_host = spec.mode.is_exclusive() && spec.quiet_host;
                node.manual_min_cores = spec.manual_min_cores.map(|c| c.max(1));
                node.manual_max_cores = spec.manual_max_cores.map(|c| c.max(1));
                node.max_retries = spec.max_retries;
                node.matched_rule = spec.matched_rule;
            }
            if node.mode_source != ModeSource::Manual || node.mode == spec.mode {
                node.build_kind = spec.build_kind;
                if spec.accelerator != Accelerator::None || node.mode_source != ModeSource::Manual {
                    node.accelerator = spec.accelerator;
                }
            }
            node.is_lightweight = node.retry_constraint.is_none()
                && node.mode == ScheduleMode::Parallel
                && spec.is_lightweight;
            node.is_mem_heavy = spec.is_mem_heavy;
            apply_node_timing(node, spec.timing, green_budget, solo_budget, host_threads);
            updated += 1;
        }
        if updated > 0 {
            self.compute_critical_paths();
        }
        updated
    }

    /// Recomputes `ActiveBuild::slack_sec` across all currently `Running` nodes relative to the
    /// live makespan horizon over active (`estimate_remaining_sec + downstream_critical_path_sec`)
    /// and unstarted (`critical_path_sec`) DAG nodes. Critical-path bottlenecks get `0.0`; side
    /// branches receive positive slack.
    pub fn update_active_slacks(&mut self) {
        let mut horizon = 0.0_f64;
        for node in self.nodes.values() {
            let proj = match &node.state {
                NodeState::Running(active) => {
                    let rem = clean_nonneg_sec(active.estimate_remaining_sec());
                    let down_cp = clean_nonneg_sec(node.downstream_critical_path_sec());
                    rem + down_cp
                }
                NodeState::Pending { .. } | NodeState::Ready | NodeState::RetryWait { .. } => {
                    clean_nonneg_sec(node.critical_path_sec)
                }
                NodeState::Realized(_)
                | NodeState::FailedPermanent(_)
                | NodeState::Pruned { .. } => continue,
            };
            horizon = horizon.max(proj);
        }

        for node in self.nodes.values_mut() {
            let down_cp = clean_nonneg_sec(node.downstream_critical_path_sec());
            if let NodeState::Running(active) = &mut node.state {
                let rem = clean_nonneg_sec(active.estimate_remaining_sec());
                active.slack_sec = (horizon - (rem + down_cp)).max(0.0);
            }
        }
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

    fn filtered_sorted(&self, pred: impl Fn(&DagNode) -> bool) -> Vec<&DagNode> {
        self.filtered_sorted_for(self.green_budget, pred)
    }

    fn filtered_sorted_for(
        &self,
        pool_cores: u16,
        pred: impl Fn(&DagNode) -> bool,
    ) -> Vec<&DagNode> {
        let pool_cores = pool_cores.max(1);
        let mut matched: Vec<&DagNode> = self.nodes.values().filter(|n| pred(n)).collect();
        matched.sort_by(|a, b| compare_by_priority(a, b, pool_cores));
        matched
    }

    pub fn critical_path_order(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|_| true)
    }

    pub fn ready_candidates(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|n| matches!(n.state, NodeState::Ready))
    }

    pub fn ready_candidates_fetch_first(&self) -> Vec<&DagNode> {
        let mut ready: Vec<&DagNode> = self
            .nodes
            .values()
            .filter(|n| matches!(n.state, NodeState::Ready))
            .collect();
        ready.sort_by(|a, b| {
            let lane_rank = |n: &DagNode| {
                if n.is_fetch() {
                    0u8
                } else if n.is_active_lightweight() {
                    1u8
                } else {
                    2u8
                }
            };
            lane_rank(a)
                .cmp(&lane_rank(b))
                .then_with(|| compare_by_priority(a, b, self.green_budget))
        });
        ready
    }

    pub fn ready_fetch_candidates(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|n| matches!(n.state, NodeState::Ready) && n.is_fetch())
    }

    pub fn ready_lightweight_candidates(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|n| {
            matches!(n.state, NodeState::Ready) && !n.is_fetch() && n.is_active_lightweight()
        })
    }

    pub fn ready_compute_candidates(&self) -> Vec<&DagNode> {
        self.ready_compute_candidates_for(self.green_budget)
    }

    pub fn ready_compute_candidates_for(&self, pool_cores: u16) -> Vec<&DagNode> {
        self.filtered_sorted_for(pool_cores, |n| {
            matches!(n.state, NodeState::Ready) && n.is_compute()
        })
    }

    pub fn unstarted_compute_nodes(&self) -> Vec<&DagNode> {
        self.unstarted_compute_nodes_for(self.green_budget)
    }

    pub fn unstarted_compute_nodes_for(&self, pool_cores: u16) -> Vec<&DagNode> {
        self.filtered_sorted_for(pool_cores, |n| {
            matches!(n.state, NodeState::Pending { .. } | NodeState::Ready) && n.is_compute()
        })
    }

    pub fn ready_parallel_queue(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|n| {
            matches!(n.state, NodeState::Ready)
                && matches!(
                    n.mode,
                    ScheduleMode::Parallel | ScheduleMode::Flaky | ScheduleMode::Serial
                )
                && !n.is_lightweight
                && !n.force_solo()
        })
    }

    pub fn ready_exclusive_candidates(&self) -> Vec<&DagNode> {
        self.filtered_sorted(|n| matches!(n.state, NodeState::Ready) && n.is_exclusive())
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
            .filter(|n| matches!(&n.state, NodeState::Running(a) if !a.is_fast_lane()))
            .count()
    }

    pub fn active_fetch_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| matches!(&n.state, NodeState::Running(a) if a.mode == ScheduleMode::Fetch))
            .count()
    }

    pub fn active_lightweight_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| {
                matches!(
                    &n.state,
                    NodeState::Running(a) if a.mode != ScheduleMode::Fetch && a.is_lightweight
                )
            })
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
        node.is_lightweight = false;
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

        self.compute_critical_paths();
        Ok(newly_pruned)
    }
}

struct DependencyGraph {
    deps: BTreeMap<DrvPath, Vec<DrvPath>>,
    dependents: BTreeMap<DrvPath, Vec<DrvPath>>,
    collected_outputs: BTreeMap<DrvPath, BTreeSet<String>>,
}

fn validate_build_inputs(
    build_set: &BTreeSet<DrvPath>,
    metas: &BTreeMap<DrvPath, DrvMeta>,
    specs: &BTreeMap<DrvPath, DagNodeSpec>,
) -> Result<(), DagError> {
    for drv in build_set {
        if !metas.contains_key(drv) {
            return Err(DagError::MissingMetadata(drv.clone()));
        }
        if !specs.contains_key(drv) {
            return Err(DagError::MissingNodeSpec(drv.clone()));
        }
    }
    Ok(())
}

fn build_dependency_graph(
    build_set: &BTreeSet<DrvPath>,
    metas: &BTreeMap<DrvPath, DrvMeta>,
) -> DependencyGraph {
    let mut deps: BTreeMap<DrvPath, Vec<DrvPath>> = build_set
        .iter()
        .map(|drv| (drv.clone(), Vec::new()))
        .collect();
    let mut dependents: BTreeMap<DrvPath, Vec<DrvPath>> = build_set
        .iter()
        .map(|drv| (drv.clone(), Vec::new()))
        .collect();
    let mut collected_outputs: BTreeMap<DrvPath, BTreeSet<String>> = build_set
        .iter()
        .map(|drv| (drv.clone(), BTreeSet::new()))
        .collect();

    for drv in build_set {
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

    DependencyGraph {
        deps,
        dependents,
        collected_outputs,
    }
}

fn build_dag_node(
    drv: &DrvPath,
    meta: &DrvMeta,
    spec: DagNodeSpec,
    out_set: &mut BTreeSet<String>,
    unmet_deps: usize,
    is_top: bool,
) -> DagNode {
    for out in &spec.explicit_outputs {
        if !out.is_empty() {
            out_set.insert(out.clone());
        }
    }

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

    let timing = sanitize_timing(spec.timing, spec.build_kind);
    let est_wall_sec = resolve_duration(spec.est_wall_sec, &timing, spec.build_kind);
    let accelerator = if spec.accelerator != Accelerator::None {
        spec.accelerator
    } else {
        meta.accelerator
    };
    let manual_min_cores = spec.manual_min_cores.map(|c| c.max(1));
    let manual_max_cores = spec.manual_max_cores.map(|c| c.max(1));
    let is_lightweight = spec.is_lightweight && spec.mode == ScheduleMode::Parallel;
    let quiet_host = spec.mode.is_exclusive() && spec.quiet_host;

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
        build_kind: spec.build_kind,
        is_lightweight,
        manual_min_cores,
        manual_max_cores,
        timing,
        max_retries: spec.max_retries,
        is_mem_heavy: spec.is_mem_heavy,
        matched_rule: spec.matched_rule,
        required_outputs,
        est_wall_sec,
        critical_path_sec: est_wall_sec,
        downstream_compute_count: 0,
        downstream_compute_work_sec: 0.0,
        attempts: 0,
        prior_tail_hash: None,
        retry_constraint: None,
        state: initial_state(unmet_deps),
    }
}

fn is_unstarted_state(state: &NodeState) -> bool {
    matches!(
        state,
        NodeState::Pending { .. } | NodeState::Ready | NodeState::RetryWait { .. }
    )
}

fn clean_nonneg_sec(val: f64) -> f64 {
    if val.is_finite() && val > 0.0 {
        val
    } else {
        0.0
    }
}

fn apply_node_timing(
    node: &mut DagNode,
    timing: BuildTiming,
    green_budget: u16,
    solo_budget: u16,
    host_threads: u16,
) {
    let sanitized = sanitize_timing(timing, node.build_kind);
    let nominal_cores = nominal_cores_for_node(NominalCoresInput {
        mode: node.mode,
        is_lightweight: node.is_lightweight,
        manual_min_cores: node.manual_min_cores,
        manual_max_cores: node.manual_max_cores,
        timing: &sanitized,
        green_budget,
        solo_budget,
        host_threads,
    });
    let est_wall = sanitized.wall_sec_at(nominal_cores);
    node.timing = sanitized;
    node.est_wall_sec = resolve_duration(
        (est_wall.is_finite() && est_wall > 0.0).then_some(est_wall),
        &sanitized,
        node.build_kind,
    );
}

fn sanitize_timing(timing: BuildTiming, build_kind: BuildKind) -> BuildTiming {
    let valid_serial = timing.serial_sec.is_finite() && timing.serial_sec >= 0.0;
    let valid_par = timing.parallel_work_sec.is_finite() && timing.parallel_work_sec >= 0.0;
    if valid_serial && valid_par && (timing.serial_sec + timing.parallel_work_sec) > 0.0 {
        BuildTiming {
            serial_sec: timing.serial_sec,
            parallel_work_sec: timing.parallel_work_sec,
            max_useful_cores: timing.max_useful_cores.map(|c| c.max(1)),
        }
    } else {
        build_kind.initial_timing()
    }
}

fn resolve_duration(est_wall_sec: Option<f64>, timing: &BuildTiming, build_kind: BuildKind) -> f64 {
    if let Some(sec) = est_wall_sec
        && sec.is_finite()
        && sec > 0.0
    {
        return sec;
    }
    let timing_wall = timing.wall_sec_at(1);
    if timing_wall.is_finite() && timing_wall > 0.0 {
        return timing_wall;
    }
    let prior_wall = build_kind.initial_timing().wall_sec_at(1);
    if prior_wall.is_finite() && prior_wall > 0.0 {
        prior_wall
    } else {
        1.0
    }
}

fn compare_by_priority(a: &DagNode, b: &DagNode, pool_cores: u16) -> std::cmp::Ordering {
    b.priority_sec(pool_cores)
        .total_cmp(&a.priority_sec(pool_cores))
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
            builder: "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash".to_owned(),
            builder_args: vec![
                "-e".to_owned(),
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh".to_owned(),
            ],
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
        build_kind: BuildKind,
        est_wall_sec: Option<f64>,
    ) -> (DrvPath, DagNodeSpec) {
        let path = drv(id);
        let accelerator = match build_kind {
            BuildKind::Cuda => Accelerator::Cuda,
            BuildKind::Rocm => Accelerator::Rocm,
            _ => Accelerator::None,
        };
        let is_lightweight = build_kind.is_lightweight() && mode == ScheduleMode::Parallel;
        (
            path.clone(),
            DagNodeSpec {
                drv_path: path,
                pkg_key: PkgKey::from(id),
                mode,
                mode_source: ModeSource::Default,
                accelerator,
                quiet_host: build_kind == BuildKind::ExclusivePgo,
                build_kind,
                is_lightweight,
                manual_min_cores: None,
                manual_max_cores: None,
                timing: build_kind.initial_timing(),
                max_retries: 2,
                is_mem_heavy: matches!(
                    build_kind,
                    BuildKind::Cuda | BuildKind::Rocm | BuildKind::ExclusivePgo
                ),
                matched_rule: None,
                est_wall_sec,
                explicit_outputs: Vec::new(),
            },
        )
    }

    fn active_for(node: &DagNode) -> ActiveBuild {
        let assigned = if node.is_fast_lane() || node.mode.is_single_core() {
            1
        } else {
            8
        };
        let footprint = if node.is_fast_lane() { 0 } else { assigned };
        ActiveBuild {
            drv_path: node.drv_path.clone(),
            pkg_key: node.pkg_key.clone(),
            mode: node.mode,
            mode_source: node.mode_source,
            accelerator: node.accelerator,
            quiet_host: node.quiet_host,
            is_mem_heavy: node.is_mem_heavy,
            is_lightweight: node.is_lightweight,
            force_solo: node.force_solo(),
            assigned_cores: assigned,
            effective_core_footprint: footprint,
            predicted_peak_bytes: node.build_kind.predict_mem_bytes(assigned),
            live_commit_bytes: 0,
            ram_commit_bytes: 0,
            est_wall_sec: node.est_wall_sec,
            slack_sec: 0.0,
            phase_profile: None,
            phase_started_elapsed_sec: 0.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 0.0,
            current_phase: None,
            in_safe_tail: false,
            attempt: node.next_attempt(),
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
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
                BuildKind::Standard,
                Some(20.0),
            ),
            make_spec(
                "libb",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(100.0),
            ),
            make_spec(
                "libc",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(50.0),
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(10.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[a.clone(), b.clone(), c.clone(), d.clone()],
            &metas,
            specs,
            Some(&d),
            30,
        )
        .unwrap();

        assert_eq!(dag.deps(&a), &[]);
        assert_eq!(dag.required_outputs(&a), &["dev", "out"]);
        assert_eq!(dag.required_outputs(&b), &["out"]);
        assert_eq!(dag.required_outputs(&c), &["bin"]);
        assert_eq!(dag.required_outputs(&d), &["*"]);

        // Critical path scores: D=10, B=110, C=60, A=20+max(110,60)=130.
        assert_eq!(dag.node(&d).unwrap().critical_path_sec(), 10.0);
        assert_eq!(dag.node(&d).unwrap().downstream_critical_path_sec(), 0.0);
        assert_eq!(dag.node(&b).unwrap().critical_path_sec(), 110.0);
        assert_eq!(dag.node(&b).unwrap().downstream_critical_path_sec(), 10.0);
        assert_eq!(dag.node(&c).unwrap().critical_path_sec(), 60.0);
        assert_eq!(dag.node(&c).unwrap().downstream_critical_path_sec(), 10.0);
        assert_eq!(dag.node(&a).unwrap().critical_path_sec(), 130.0);
        assert_eq!(dag.node(&a).unwrap().downstream_critical_path_sec(), 110.0);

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
                BuildKind::BigParallel,
                Some(600.0),
            ),
            make_spec(
                "rustc",
                ScheduleMode::Parallel,
                BuildKind::BigParallel,
                Some(900.0),
            ),
            make_spec(
                "firefox-unwrapped",
                ScheduleMode::Exclusive,
                BuildKind::ExclusivePgo,
                Some(1800.0),
            ),
            make_spec(
                "cuda",
                ScheduleMode::Parallel,
                BuildKind::BigParallel,
                Some(300.0),
            ),
            make_spec(
                "torch",
                ScheduleMode::Parallel,
                BuildKind::Cuda,
                Some(1200.0),
            ),
            make_spec("tarball", ScheduleMode::Fetch, BuildKind::Fetch, None),
            make_spec(
                "small",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(15.0),
            ),
            make_spec(
                "pgo-leaf",
                ScheduleMode::Exclusive,
                BuildKind::ExclusivePgo,
                Some(1800.0),
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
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
        let mut dag = BuildDag::new(&all, &metas, specs, Some(&top), 30).unwrap();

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

        // Ready parallel batch queue excludes Fetch and Exclusive nodes.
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
                BuildKind::BigParallel,
                Some(300.0),
            ),
            make_spec(
                "flaky-lib",
                ScheduleMode::Flaky,
                BuildKind::Standard,
                Some(120.0),
            ),
            make_spec(
                "serial-peer",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(45.0),
            ),
            make_spec(
                "serial-retry",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(60.0),
            ),
            make_spec("src-fetch", ScheduleMode::Fetch, BuildKind::Fetch, None),
            make_spec(
                "pgo-excl",
                ScheduleMode::Exclusive,
                BuildKind::ExclusivePgo,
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
            30,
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
        // non-solo Serial peers remain so batch allocation reserves 1 core for them.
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
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "mid",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "indep-a",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "indep-b",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "toplevel",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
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
            30,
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
            BuildKind::BigParallel,
            Some(600.0),
        )]);

        let mut dag =
            BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg), 30).unwrap();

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
        // Force-solo retry node is excluded from the concurrent ready parallel queue.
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
                BuildKind::Standard,
                Some(30.0),
            ),
            make_spec(
                "depends-on-bad",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(30.0),
            ),
            make_spec(
                "healthy-sibling",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(30.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[bad.clone(), downstream.clone(), sibling.clone()],
            &metas,
            specs,
            None,
            30,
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
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "cycle-b",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
        ]);

        let err = BuildDag::new(&[a.clone(), b.clone()], &metas, specs, None, 30).unwrap_err();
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
            BuildKind::Standard,
            Some(5.0),
        )]);
        assert!(matches!(
            BuildDag::new(&[self_drv], &self_metas, self_specs, None, 30),
            Err(DagError::CycleDetected { .. })
        ));
    }

    #[test]
    fn empty_dag_and_retry_promotion_lifecycle() {
        let empty = BuildDag::new(&[], &BTreeMap::new(), BTreeMap::new(), None, 30).unwrap();
        assert!(empty.is_empty());
        assert!(empty.is_complete());
        assert!(empty.stats().all_realized());

        let pkg = drv("flaky-pkg");
        let metas = BTreeMap::from([(pkg.clone(), make_meta("flaky-pkg", vec![]))]);
        let specs = BTreeMap::from([make_spec(
            "flaky-pkg",
            ScheduleMode::Flaky,
            BuildKind::Standard,
            Some(f64::NAN),
        )]);
        let mut dag =
            BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg), 30).unwrap();
        // NaN estimate falls back to Standard 1c initial timing (22.5 + 90.0 = 112.5s).
        assert_eq!(dag.node(&pkg).unwrap().est_wall_sec, 112.5);
        assert_eq!(dag.node(&pkg).unwrap().critical_path_sec(), 112.5);
        assert_eq!(dag.node(&pkg).unwrap().downstream_critical_path_sec(), 0.0);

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
            BuildKind::Standard,
            Some(30.0),
        )]);
        let mut dag =
            BuildDag::new(std::slice::from_ref(&pkg), &metas, specs, Some(&pkg), 30).unwrap();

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

    #[test]
    fn lightweight_fast_lane_partition_unstarted_compute_and_retry_demotion() {
        let fetch = drv("src-tarball");
        let lw_ready = drv("etc-hosts");
        let lw_pending = drv("unit-sshd");
        let comp_ready = drv("libfoo");
        let comp_pending = drv("app-bin");

        let metas = BTreeMap::from([
            (fetch.clone(), make_meta("src-tarball", vec![])),
            (lw_ready.clone(), make_meta("etc-hosts", vec![])),
            (
                lw_pending.clone(),
                make_meta("unit-sshd", vec![(lw_ready.clone(), vec!["out"])]),
            ),
            (comp_ready.clone(), make_meta("libfoo", vec![])),
            (
                comp_pending.clone(),
                make_meta(
                    "app-bin",
                    vec![
                        (comp_ready.clone(), vec!["out"]),
                        (lw_ready.clone(), vec!["out"]),
                    ],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec("src-tarball", ScheduleMode::Fetch, BuildKind::Fetch, None),
            make_spec(
                "etc-hosts",
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
                None,
            ),
            make_spec(
                "unit-sshd",
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
                None,
            ),
            make_spec(
                "libfoo",
                ScheduleMode::Parallel,
                BuildKind::ParallelTooling,
                Some(40.0),
            ),
            make_spec(
                "app-bin",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(100.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[
                fetch.clone(),
                lw_ready.clone(),
                lw_pending.clone(),
                comp_ready.clone(),
                comp_pending.clone(),
            ],
            &metas,
            specs,
            Some(&comp_pending),
            30,
        )
        .unwrap();

        // Downstream critical path subtracts self est_wall_sec cleanly.
        assert_eq!(dag.node(&comp_pending).unwrap().critical_path_sec(), 100.0);
        assert_eq!(
            dag.node(&comp_pending)
                .unwrap()
                .downstream_critical_path_sec(),
            0.0
        );
        assert_eq!(dag.node(&comp_ready).unwrap().critical_path_sec(), 140.0);
        assert_eq!(
            dag.node(&comp_ready)
                .unwrap()
                .downstream_critical_path_sec(),
            100.0
        );
        assert_eq!(dag.node(&lw_ready).unwrap().critical_path_sec(), 101.0);
        assert_eq!(
            dag.node(&lw_ready).unwrap().downstream_critical_path_sec(),
            100.0
        );

        // Ready queues partition disjointly into Fetch, Lightweight, and Compute.
        let ready_fetch: Vec<&DrvPath> = dag
            .ready_fetch_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        let ready_lw: Vec<&DrvPath> = dag
            .ready_lightweight_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        let ready_comp: Vec<&DrvPath> = dag
            .ready_compute_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(ready_fetch, vec![&fetch]);
        assert_eq!(ready_lw, vec![&lw_ready]);
        assert_eq!(ready_comp, vec![&comp_ready]);
        assert_eq!(
            ready_fetch.len() + ready_lw.len() + ready_comp.len(),
            dag.ready_candidates().len()
        );

        // unstarted_compute_nodes includes Ready + Pending compute nodes and excludes Fetch & Lightweight.
        let unstarted: Vec<&DrvPath> = dag
            .unstarted_compute_nodes()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(unstarted, vec![&comp_ready, &comp_pending]);

        // Starting a lightweight build counts toward active_lightweight_count, NOT active_compute_count.
        dag.mark_started(&lw_ready, active_for(dag.node(&lw_ready).unwrap()))
            .unwrap();
        assert_eq!(dag.active_lightweight_count(), 1);
        assert_eq!(dag.active_compute_count(), 0);
        assert_eq!(dag.active_fetch_count(), 0);

        // If a lightweight build fails and retries, it is auto-demoted out of the fast lane.
        dag.mark_retry_wait(&lw_ready, 1, false, 1.0, FailureClass::Unknown, None)
            .unwrap();
        dag.promote_retry_ready(&lw_ready).unwrap();
        assert!(!dag.node(&lw_ready).unwrap().is_lightweight);
        assert!(dag.ready_lightweight_candidates().is_empty());
        let comp_after_demote: Vec<&DrvPath> = dag
            .ready_compute_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(comp_after_demote, vec![&comp_ready, &lw_ready]);
    }

    #[test]
    fn wide_fanout_choke_point_outranks_shallow_chain_by_downstream_work() {
        // `choke` (35s) blocks 25 shallow Standard leaves (each 35s est, 112.5s 1-core work):
        //   down_cp = 35s, down_work = 25 * 112.5 = 2812.5s -> down_bound(30) = 93.75s -> prio = 128.75s.
        // `chain_head` (35s) -> `chain_mid` (35s) -> `chain_leaf` (35s):
        //   down_cp = 70s, down_work = 225s -> down_bound(30) = 70s -> prio = 105s.
        let choke = drv("choke-prereq");
        let chain_head = drv("chain-head");
        let chain_mid = drv("chain-mid");
        let chain_leaf = drv("chain-leaf");

        let mut all = vec![
            choke.clone(),
            chain_head.clone(),
            chain_mid.clone(),
            chain_leaf.clone(),
        ];
        let mut metas = BTreeMap::from([
            (choke.clone(), make_meta("choke-prereq", vec![])),
            (chain_head.clone(), make_meta("chain-head", vec![])),
            (
                chain_mid.clone(),
                make_meta("chain-mid", vec![(chain_head.clone(), vec!["out"])]),
            ),
            (
                chain_leaf.clone(),
                make_meta("chain-leaf", vec![(chain_mid.clone(), vec!["out"])]),
            ),
        ]);
        let mut specs = BTreeMap::from([
            make_spec(
                "choke-prereq",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            ),
            make_spec(
                "chain-head",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            ),
            make_spec(
                "chain-mid",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            ),
            make_spec(
                "chain-leaf",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            ),
        ]);

        for idx in 0..25 {
            let name = format!("fanout-{idx:02}");
            let d = drv(&name);
            all.push(d.clone());
            metas.insert(
                d.clone(),
                make_meta(&name, vec![(choke.clone(), vec!["out"])]),
            );
            let (k, s) = make_spec(
                &name,
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            );
            specs.insert(k, s);
        }

        let dag = BuildDag::new(&all, &metas, specs, None, 30).unwrap();
        assert_eq!(dag.green_budget(), 30);

        let choke_node = dag.node(&choke).unwrap();
        assert_eq!(choke_node.downstream_compute_count, 25);
        assert!((choke_node.downstream_compute_work_sec - 2812.5).abs() < 1e-6);
        assert!((choke_node.downstream_critical_path_sec() - 35.0).abs() < 1e-6);
        assert!((choke_node.downstream_lower_bound_sec(30) - 93.75).abs() < 1e-6);
        assert!((choke_node.priority_sec(30) - 128.75).abs() < 1e-6);

        let head_node = dag.node(&chain_head).unwrap();
        assert_eq!(head_node.downstream_compute_count, 2);
        assert!((head_node.downstream_compute_work_sec - 225.0).abs() < 1e-6);
        assert!((head_node.downstream_lower_bound_sec(30) - 70.0).abs() < 1e-6);
        assert!((head_node.priority_sec(30) - 105.0).abs() < 1e-6);

        let ready_compute: Vec<&DrvPath> = dag
            .ready_compute_candidates()
            .iter()
            .map(|n| &n.drv_path)
            .collect();
        assert_eq!(ready_compute, vec![&choke, &chain_head]);
    }

    #[test]
    fn diamond_dag_counts_shared_descendants_once_excludes_fast_lane_and_recomputes_after_prune() {
        // Diamond + lightweight bridge + prunable branch:
        //   root -> branch_a, branch_b, lw_bridge (Lightweight)
        //   branch_a + branch_b + broken_dep -> shared_join
        //   lw_bridge -> after_lw
        //   shared_join + after_lw -> final_top
        let root = drv("root");
        let branch_a = drv("branch-a");
        let branch_b = drv("branch-b");
        let lw_bridge = drv("lw-bridge");
        let broken_dep = drv("broken-dep");
        let shared_join = drv("shared-join");
        let after_lw = drv("after-lw");
        let final_top = drv("final-top");

        let metas = BTreeMap::from([
            (root.clone(), make_meta("root", vec![])),
            (broken_dep.clone(), make_meta("broken-dep", vec![])),
            (
                branch_a.clone(),
                make_meta("branch-a", vec![(root.clone(), vec!["out"])]),
            ),
            (
                branch_b.clone(),
                make_meta("branch-b", vec![(root.clone(), vec!["out"])]),
            ),
            (
                lw_bridge.clone(),
                make_meta("lw-bridge", vec![(root.clone(), vec!["out"])]),
            ),
            (
                shared_join.clone(),
                make_meta(
                    "shared-join",
                    vec![
                        (branch_a.clone(), vec!["out"]),
                        (branch_b.clone(), vec!["out"]),
                        (broken_dep.clone(), vec!["out"]),
                    ],
                ),
            ),
            (
                after_lw.clone(),
                make_meta("after-lw", vec![(lw_bridge.clone(), vec!["out"])]),
            ),
            (
                final_top.clone(),
                make_meta(
                    "final-top",
                    vec![
                        (shared_join.clone(), vec!["out"]),
                        (after_lw.clone(), vec!["out"]),
                    ],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "root",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(20.0),
            ),
            make_spec(
                "broken-dep",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "branch-a",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(30.0),
            ),
            make_spec(
                "branch-b",
                ScheduleMode::Parallel,
                BuildKind::ParallelTooling,
                Some(40.0),
            ),
            make_spec(
                "lw-bridge",
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
                None,
            ),
            make_spec(
                "shared-join",
                ScheduleMode::Parallel,
                BuildKind::BigParallel,
                Some(100.0),
            ),
            make_spec(
                "after-lw",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(25.0),
            ),
            make_spec(
                "final-top",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(15.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[
                root.clone(),
                broken_dep.clone(),
                branch_a.clone(),
                branch_b.clone(),
                lw_bridge.clone(),
                shared_join.clone(),
                after_lw.clone(),
                final_top.clone(),
            ],
            &metas,
            specs,
            Some(&final_top),
            30,
        )
        .unwrap();

        let std_w = BuildKind::Standard.initial_timing().wall_sec_at(1);
        let par_w = BuildKind::ParallelTooling.initial_timing().wall_sec_at(1);
        let big_w = BuildKind::BigParallel.initial_timing().wall_sec_at(1);
        let sc_w = BuildKind::SingleCore.initial_timing().wall_sec_at(1);

        // `root` reaches 5 unique compute descendants (`branch_a`, `branch_b`, `shared_join`,
        // `after_lw`, `final_top`), excluding `lw_bridge` and counting diamond joins once.
        let root_node = dag.node(&root).unwrap();
        assert_eq!(root_node.downstream_compute_count, 5);
        assert!(
            (root_node.downstream_compute_work_sec - (std_w + par_w + big_w + sc_w + sc_w)).abs()
                < 1e-6
        );
        // `branch_a` reaches `shared_join` + `final_top`.
        assert_eq!(dag.node(&branch_a).unwrap().downstream_compute_count, 2);
        assert!(
            (dag.node(&branch_a).unwrap().downstream_compute_work_sec - (big_w + sc_w)).abs()
                < 1e-6
        );

        // Permanently fail `broken_dep`, pruning `shared_join` and `final_top`.
        dag.mark_started(&broken_dep, active_for(dag.node(&broken_dep).unwrap()))
            .unwrap();
        let pruned = dag
            .mark_failed_permanent(&broken_dep, compile_failure())
            .unwrap();
        assert_eq!(pruned.len(), 2);

        // Downstream counts, work, and critical paths recompute excluding pruned nodes!
        let root_after = dag.node(&root).unwrap();
        assert_eq!(root_after.downstream_compute_count, 3);
        assert!((root_after.downstream_compute_work_sec - (std_w + par_w + sc_w)).abs() < 1e-6);
        assert_eq!(dag.node(&branch_a).unwrap().downstream_compute_count, 0);
        assert_eq!(
            dag.node(&branch_a).unwrap().downstream_compute_work_sec,
            0.0
        );
        assert_eq!(dag.node(&branch_a).unwrap().critical_path_sec(), 30.0);
    }

    #[test]
    fn refresh_pkg_timing_updates_unstarted_nodes_downstream_work_and_ready_order() {
        let leaf_med = drv("a-leaf-med");
        let stage_prereq = drv("z-stage-prereq");
        let stage_next = drv("z-stage-next");
        let top = drv("z-top");

        let metas = BTreeMap::from([
            (leaf_med.clone(), make_meta("a-leaf-med", vec![])),
            (stage_prereq.clone(), make_meta("z-stage-prereq", vec![])),
            (
                stage_next.clone(),
                make_meta("z-stage-next", vec![(stage_prereq.clone(), vec!["out"])]),
            ),
            (
                top.clone(),
                make_meta(
                    "z-top",
                    vec![
                        (leaf_med.clone(), vec!["out"]),
                        (stage_next.clone(), vec!["out"]),
                    ],
                ),
            ),
        ]);

        let specs = BTreeMap::from([
            (
                leaf_med.clone(),
                DagNodeSpec {
                    drv_path: leaf_med.clone(),
                    pkg_key: PkgKey::from("leaf-med"),
                    mode: ScheduleMode::Parallel,
                    mode_source: ModeSource::Default,
                    accelerator: Accelerator::None,
                    quiet_host: false,
                    build_kind: BuildKind::Standard,
                    is_lightweight: false,
                    manual_min_cores: None,
                    manual_max_cores: None,
                    timing: BuildTiming {
                        serial_sec: 10.0,
                        parallel_work_sec: 700.0, // ~110s at nominal 7c
                        max_useful_cores: None,
                    },
                    max_retries: 1,
                    is_mem_heavy: false,
                    matched_rule: None,
                    est_wall_sec: Some(110.0),
                    explicit_outputs: Vec::new(),
                },
            ),
            (
                stage_prereq.clone(),
                DagNodeSpec {
                    drv_path: stage_prereq.clone(),
                    pkg_key: PkgKey::from("prereq"),
                    mode: ScheduleMode::Parallel,
                    mode_source: ModeSource::Default,
                    accelerator: Accelerator::None,
                    quiet_host: false,
                    build_kind: BuildKind::Standard,
                    is_lightweight: false,
                    manual_min_cores: None,
                    manual_max_cores: None,
                    timing: BuildKind::Standard.initial_timing(),
                    max_retries: 1,
                    is_mem_heavy: false,
                    matched_rule: None,
                    est_wall_sec: Some(35.0),
                    explicit_outputs: Vec::new(),
                },
            ),
            (
                stage_next.clone(),
                DagNodeSpec {
                    drv_path: stage_next.clone(),
                    pkg_key: PkgKey::from("heavy-stage"),
                    mode: ScheduleMode::Parallel,
                    mode_source: ModeSource::Default,
                    accelerator: Accelerator::None,
                    quiet_host: false,
                    build_kind: BuildKind::Standard,
                    is_lightweight: false,
                    manual_min_cores: None,
                    manual_max_cores: None,
                    timing: BuildKind::Standard.initial_timing(),
                    max_retries: 1,
                    is_mem_heavy: false,
                    matched_rule: None,
                    est_wall_sec: Some(35.0),
                    explicit_outputs: Vec::new(),
                },
            ),
            (
                top.clone(),
                DagNodeSpec {
                    drv_path: top.clone(),
                    pkg_key: PkgKey::from("top"),
                    mode: ScheduleMode::Serial,
                    mode_source: ModeSource::Default,
                    accelerator: Accelerator::None,
                    quiet_host: false,
                    build_kind: BuildKind::SingleCore,
                    is_lightweight: false,
                    manual_min_cores: None,
                    manual_max_cores: None,
                    timing: BuildKind::SingleCore.initial_timing(),
                    max_retries: 1,
                    is_mem_heavy: false,
                    matched_rule: None,
                    est_wall_sec: Some(10.0),
                    explicit_outputs: Vec::new(),
                },
            ),
        ]);

        let mut dag = BuildDag::new(
            &[
                leaf_med.clone(),
                stage_prereq.clone(),
                stage_next.clone(),
                top.clone(),
            ],
            &metas,
            specs,
            Some(&top),
            30,
        )
        .unwrap();

        // Initially `leaf_med` (110s) outranks `stage_prereq` (35s + 35s).
        let ready_before: Vec<DrvPath> = dag
            .ready_compute_candidates()
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        assert_eq!(ready_before[0], leaf_med);

        // Mid-run profile reveals `heavy-stage` is actually a huge 15m build (`serial=60, par=12600`).
        let updated = dag.refresh_pkg_timing(
            &PkgKey::from("heavy-stage"),
            BuildTiming {
                serial_sec: 60.0,
                parallel_work_sec: 12_600.0,
                max_useful_cores: None,
            },
            32,
            32,
        );
        assert_eq!(updated, 1);

        // `stage_next` gets updated nominal est_wall (60 + 12600/7 = 1860s), and `stage_prereq`'s
        // downstream work & critical path jump above `leaf_med`, promoting it to index 0!
        assert!((dag.node(&stage_next).unwrap().est_wall_sec - 1860.0).abs() < 1e-6);
        assert!(dag.node(&stage_prereq).unwrap().downstream_compute_work_sec >= 12_660.0);
        let ready_after: Vec<DrvPath> = dag
            .ready_compute_candidates()
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        assert_eq!(ready_after[0], stage_prereq);

        // Unmatched pkg_key returns 0 cleanly.
        assert_eq!(
            dag.refresh_pkg_timing(
                &PkgKey::from("nonexistent"),
                BuildKind::Standard.initial_timing(),
                32,
                32,
            ),
            0
        );
    }

    #[test]
    fn dynamic_pool_priority_reorders_ready_and_unstarted_nodes_for_throttled_pool() {
        // `wide_prereq`: est=10s, blocks 10 Standard children (each est=35s, 1c work=112.5s):
        //   down_cp = 35s, down_work = 1125s
        //   - At 32c: down_bound = max(35, 1125/32 = 35.16) = 35.16 -> prio = 45.16s
        //   - At  8c: down_bound = max(35, 1125/8 = 140.625) = 140.625 -> prio = 150.625s
        // `serial_chain`: est=10s -> child est=80s:
        //   - At 32c: down_bound = max(80, 80/32) = 80 -> prio = 90s (ranks FIRST at 32c)
        //   - At  8c: down_bound = max(80, 80/8) = 80 -> prio = 90s (ranks SECOND at 8c!)
        let wide_prereq = drv("a-wide-prereq");
        let chain_prereq = drv("b-chain-prereq");
        let chain_child = drv("c-chain-child");
        let top = drv("z-top");

        let mut all = vec![
            wide_prereq.clone(),
            chain_prereq.clone(),
            chain_child.clone(),
            top.clone(),
        ];
        let mut metas = BTreeMap::from([
            (wide_prereq.clone(), make_meta("a-wide-prereq", vec![])),
            (chain_prereq.clone(), make_meta("b-chain-prereq", vec![])),
            (
                chain_child.clone(),
                make_meta("c-chain-child", vec![(chain_prereq.clone(), vec!["out"])]),
            ),
        ]);
        let mut specs = BTreeMap::from([
            make_spec(
                "a-wide-prereq",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            make_spec(
                "b-chain-prereq",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(10.0),
            ),
            (
                chain_child.clone(),
                DagNodeSpec {
                    drv_path: chain_child.clone(),
                    pkg_key: PkgKey::from("c-chain-child"),
                    mode: ScheduleMode::Serial,
                    mode_source: ModeSource::Default,
                    accelerator: Accelerator::None,
                    quiet_host: false,
                    build_kind: BuildKind::SingleCore,
                    is_lightweight: false,
                    manual_min_cores: None,
                    manual_max_cores: None,
                    timing: BuildTiming {
                        serial_sec: 80.0,
                        parallel_work_sec: 0.0,
                        max_useful_cores: Some(1),
                    },
                    max_retries: 1,
                    is_mem_heavy: false,
                    matched_rule: None,
                    est_wall_sec: Some(80.0),
                    explicit_outputs: Vec::new(),
                },
            ),
        ]);

        let mut top_deps = vec![(chain_child.clone(), vec!["out"])];
        for i in 0..10 {
            let name = format!("fan-{i:02}");
            let d = drv(&name);
            all.push(d.clone());
            metas.insert(
                d.clone(),
                make_meta(&name, vec![(wide_prereq.clone(), vec!["out"])]),
            );
            let (k, s) = make_spec(
                &name,
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(35.0),
            );
            specs.insert(k, s);
            top_deps.push((d, vec!["out"]));
        }
        metas.insert(top.clone(), make_meta("z-top", top_deps));
        let (tk, ts) = make_spec(
            "z-top",
            ScheduleMode::Serial,
            BuildKind::SingleCore,
            Some(5.0),
        );
        specs.insert(tk, ts);

        let dag = BuildDag::new(&all, &metas, specs, Some(&top), 32).unwrap();

        let green_ready: Vec<DrvPath> = dag
            .ready_compute_candidates()
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        assert_eq!(green_ready, vec![chain_prereq.clone(), wide_prereq.clone()]);
        assert_eq!(
            dag.ready_compute_candidates_for(32)
                .into_iter()
                .map(|n| n.drv_path.clone())
                .collect::<Vec<_>>(),
            green_ready
        );

        let yellow_ready: Vec<DrvPath> = dag
            .ready_compute_candidates_for(8)
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        assert_eq!(
            yellow_ready,
            vec![wide_prereq.clone(), chain_prereq.clone()]
        );

        let green_unstarted: Vec<DrvPath> = dag
            .unstarted_compute_nodes()
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        let yellow_unstarted: Vec<DrvPath> = dag
            .unstarted_compute_nodes_for(8)
            .into_iter()
            .map(|n| n.drv_path.clone())
            .collect();
        assert_eq!(green_unstarted[0], chain_prereq);
        assert_eq!(yellow_unstarted[0], wide_prereq);
    }

    #[test]
    fn refresh_pkg_policy_promotes_demotes_and_preserves_manual_and_retry_constraints() {
        let heavy_demote = drv("heavy-demote");
        let manual_pin = drv("manual-pin");
        let retried = drv("retried");
        let lw_demote = drv("lw-demote");

        let metas = BTreeMap::from([
            (heavy_demote.clone(), make_meta("heavy-demote", vec![])),
            (manual_pin.clone(), make_meta("manual-pin", vec![])),
            (retried.clone(), make_meta("retried", vec![])),
            (lw_demote.clone(), make_meta("lw-demote", vec![])),
        ]);
        let mut specs = BTreeMap::from([
            (
                heavy_demote.clone(),
                DagNodeSpec {
                    is_mem_heavy: true,
                    ..make_spec(
                        "heavy-demote",
                        ScheduleMode::Parallel,
                        BuildKind::BigParallel,
                        Some(40.0),
                    )
                    .1
                },
            ),
            (
                manual_pin.clone(),
                DagNodeSpec {
                    mode_source: ModeSource::Manual,
                    manual_max_cores: Some(6),
                    ..make_spec(
                        "manual-pin",
                        ScheduleMode::Parallel,
                        BuildKind::Standard,
                        Some(30.0),
                    )
                    .1
                },
            ),
            make_spec(
                "retried",
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
                Some(1.0),
            ),
            make_spec(
                "lw-demote",
                ScheduleMode::Parallel,
                BuildKind::Lightweight,
                Some(1.0),
            ),
        ]);
        let mut dag = BuildDag::new(
            &[
                heavy_demote.clone(),
                manual_pin.clone(),
                retried.clone(),
                lw_demote.clone(),
            ],
            &metas,
            std::mem::take(&mut specs),
            None,
            30,
        )
        .unwrap();

        // Simulate retry constraint on `retried` (which also demoted `is_lightweight`).
        dag.mark_started(&retried, active_for(dag.node(&retried).unwrap()))
            .unwrap();
        dag.mark_retry_wait(
            &retried,
            4,
            true,
            1.5,
            FailureClass::OomOrResource,
            Some("deadbeef".into()),
        )
        .unwrap();

        // 1. Demote `heavy-demote` from is_mem_heavy = true -> false.
        let updated = dag.refresh_pkg_policy(&PkgKey::from("heavy-demote"), 32, 32, |n| {
            Some(DagNodeSpec {
                is_mem_heavy: false,
                build_kind: BuildKind::Standard,
                timing: BuildTiming {
                    serial_sec: 5.0,
                    parallel_work_sec: 20.0,
                    max_useful_cores: None,
                },
                ..make_spec(
                    n.pkg_key.as_str(),
                    ScheduleMode::Parallel,
                    BuildKind::Standard,
                    Some(8.0),
                )
                .1
            })
        });
        assert_eq!(updated, 1);
        assert!(!dag.node(&heavy_demote).unwrap().is_mem_heavy);
        assert_eq!(
            dag.node(&heavy_demote).unwrap().build_kind,
            BuildKind::Standard
        );

        // 2. Manual pin strictly preserves ModeSource::Manual, mode, and manual_max_cores even if
        //    spec proposes Empirical Exclusive + quiet_host, while refreshing timing and is_mem_heavy.
        let updated_manual = dag.refresh_pkg_policy(&PkgKey::from("manual-pin"), 32, 32, |n| {
            Some(DagNodeSpec {
                mode: ScheduleMode::Exclusive,
                mode_source: ModeSource::Empirical,
                quiet_host: true,
                is_mem_heavy: true,
                manual_max_cores: None,
                timing: BuildTiming {
                    serial_sec: 12.0,
                    parallel_work_sec: 120.0,
                    max_useful_cores: None,
                },
                ..make_spec(
                    n.pkg_key.as_str(),
                    ScheduleMode::Exclusive,
                    BuildKind::ExclusivePgo,
                    Some(20.0),
                )
                .1
            })
        });
        assert_eq!(updated_manual, 1);
        let mnode = dag.node(&manual_pin).unwrap();
        assert_eq!(mnode.mode, ScheduleMode::Parallel);
        assert_eq!(mnode.mode_source, ModeSource::Manual);
        assert!(!mnode.quiet_host);
        assert_eq!(mnode.manual_max_cores, Some(6));
        assert!(mnode.is_mem_heavy);
        assert_eq!(mnode.timing.serial_sec, 12.0);

        // 3. RetryWait node keeps RetryConstraint and stays non-lightweight even if spec says Lightweight.
        let updated_retry = dag.refresh_pkg_policy(&PkgKey::from("retried"), 32, 32, |n| {
            Some(DagNodeSpec {
                is_mem_heavy: true,
                ..make_spec(
                    n.pkg_key.as_str(),
                    ScheduleMode::Parallel,
                    BuildKind::Lightweight,
                    Some(1.0),
                )
                .1
            })
        });
        assert_eq!(updated_retry, 1);
        let rnode = dag.node(&retried).unwrap();
        assert!(matches!(rnode.state, NodeState::RetryWait { .. }));
        assert_eq!(
            rnode
                .retry_constraint
                .as_ref()
                .map(|c| (c.cores, c.force_solo, c.mem_multiplier)),
            Some((4, true, 1.5))
        );
        assert!(!rnode.is_lightweight);
        assert!(rnode.is_mem_heavy);

        // 4. Lightweight node demoted to compute updates critical_path / compute membership.
        let updated_lw = dag.refresh_pkg_policy(&PkgKey::from("lw-demote"), 32, 32, |n| {
            Some(DagNodeSpec {
                is_lightweight: false,
                is_mem_heavy: true,
                ..make_spec(
                    n.pkg_key.as_str(),
                    ScheduleMode::Parallel,
                    BuildKind::Standard,
                    Some(40.0),
                )
                .1
            })
        });
        assert_eq!(updated_lw, 1);
        let lnode = dag.node(&lw_demote).unwrap();
        assert!(!lnode.is_lightweight);
        assert!(lnode.is_compute());
        assert!(lnode.is_mem_heavy);
    }

    #[test]
    fn update_active_slacks_assigns_zero_to_critical_bottleneck_and_positive_to_side_branch() {
        let crit_a = drv("crit-a");
        let crit_b = drv("crit-b");
        let side = drv("side");
        let top = drv("top");

        let metas = BTreeMap::from([
            (crit_a.clone(), make_meta("crit-a", vec![])),
            (side.clone(), make_meta("side", vec![])),
            (
                crit_b.clone(),
                make_meta("crit-b", vec![(crit_a.clone(), vec!["out"])]),
            ),
            (
                top.clone(),
                make_meta(
                    "top",
                    vec![(crit_b.clone(), vec!["out"]), (side.clone(), vec!["out"])],
                ),
            ),
        ]);
        let specs = BTreeMap::from([
            make_spec(
                "crit-a",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(30.0),
            ),
            make_spec(
                "crit-b",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(100.0),
            ),
            make_spec(
                "side",
                ScheduleMode::Parallel,
                BuildKind::Standard,
                Some(50.0),
            ),
            make_spec(
                "top",
                ScheduleMode::Serial,
                BuildKind::SingleCore,
                Some(10.0),
            ),
        ]);

        let mut dag = BuildDag::new(
            &[crit_a.clone(), crit_b.clone(), side.clone(), top.clone()],
            &metas,
            specs,
            Some(&top),
            30,
        )
        .unwrap();

        let mut act_crit = active_for(dag.node(&crit_a).unwrap());
        act_crit.elapsed_sec = 10.0; // rem = 20s, down_cp = 110s -> proj = 130s
        let mut act_side = active_for(dag.node(&side).unwrap());
        act_side.elapsed_sec = 10.0; // rem = 40s, down_cp = 10s -> proj = 50s

        dag.mark_started(&crit_a, act_crit).unwrap();
        dag.mark_started(&side, act_side).unwrap();

        dag.update_active_slacks();

        let NodeState::Running(crit_running) = &dag.node(&crit_a).unwrap().state else {
            panic!("expected crit_a Running");
        };
        let NodeState::Running(side_running) = &dag.node(&side).unwrap().state else {
            panic!("expected side Running");
        };
        assert_eq!(crit_running.slack_sec, 0.0);
        assert!((side_running.slack_sec - 80.0).abs() < 1e-9);
    }
}
