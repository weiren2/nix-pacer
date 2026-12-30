use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use crate::types::{BuildSample, DrvMeta, DrvPath};

pub mod advisor;
pub mod aggregator;
pub mod bundle;
pub mod cache_miss;
pub mod identity;
pub mod replay;
pub mod run_diff;
pub mod trace;

pub use advisor::{
    ReportRow, ReportSort, RuleSuggestion, StaleRuleWarning, SuggestFormat, SuggestResult,
    compute_suggestions, format_inspect, format_report, format_suggest,
};
pub use aggregator::{
    EWMA_ALPHA, MODE_CHANGE_COOLDOWN, ROLLING_WINDOW, admission_margin_factor, aggregate_profile,
    aggregate_profile_with_fallback, estimate_sample_timing, fit_theil_sen,
    is_strictly_serial_phase, predict_admit_mem_bytes, predict_mem_bytes, profile_confidence,
    sample_effective_peak_cores, sample_is_saturated, should_reprobe_parallelism,
};
pub use bundle::{
    ImportOptions, ImportStrategy, ImportSummary, PROFILE_BUNDLE_SCHEMA_VERSION, ProfileBundle,
    RebuildSummary, SeedSummary, SeededBundleRecord, SeededState, apply_policy_seed_profiles,
    compile_pkg_glob, export_profile_bundle, export_profile_bundle_for_target,
    format_import_summary, format_seed_summary, import_profile_bundle,
    load_policy_seed_profiles_in_memory, preview_policy_seed_profiles, preview_profile_import,
    rebuild_pkg_profiles, validate_bundle,
};
pub use cache_miss::{
    CacheMissReason, CacheMissReasonCount, CacheMissRoot, CacheMissSummary, CacheProbeSummary,
    attribute_cache_misses, format_cache_miss_summary_human, parse_path_info_hits,
    probe_leaf_cache_status,
};
pub use identity::{normalize_pkg_name, parse_drv_name, pkg_key};
pub use replay::{
    PressureTransition, ReplayFidelity, ReplayReport, ReplayScenario, RunDagSidecar,
    SampleReplayModel, SimulationInput, SimulationResult, build_replay_report, format_replay_human,
    format_replay_json, load_run_dag_sidecar, reconstruct_replay_scenario, simulate_dag,
};
pub use run_diff::{
    MetricAvgPeak, PkgDiffRow, RunDiffReport, RunSampleOutcomeTally, RunSummary, compute_run_diff,
    format_run_diff_human, format_run_diff_json, resolve_run_pair, summarize_run,
    summarize_run_samples,
};
pub use trace::{build_trace_json, format_trace_json};

/// Indexed reverse-dependency subgraph over a derivation build list (`dep -> dependents`),
/// supporting both reachability queries and diamond-safe leaf descendant counting.
pub(crate) struct ReverseBuildDag<'a> {
    pub nodes: Vec<&'a DrvPath>,
    pub in_degrees: Vec<usize>,
    dependents: Vec<Vec<usize>>,
    idx_of: HashMap<&'a DrvPath, usize>,
}

impl<'a> ReverseBuildDag<'a> {
    pub fn build(to_build: &'a [DrvPath], metas: &'a BTreeMap<DrvPath, DrvMeta>) -> Self {
        let build_set: BTreeSet<&'a DrvPath> = to_build.iter().collect();
        let nodes: Vec<&'a DrvPath> = build_set.into_iter().collect();
        let idx_of: HashMap<&'a DrvPath, usize> =
            nodes.iter().enumerate().map(|(i, &d)| (d, i)).collect();
        let n = nodes.len();
        let mut in_degrees = vec![0usize; n];
        let mut dependents = vec![Vec::new(); n];

        for (i, &drv) in nodes.iter().enumerate() {
            if let Some(meta) = metas.get(drv) {
                for dep in meta.input_drvs.keys() {
                    if let Some(&dep_idx) = idx_of.get(dep) {
                        dependents[dep_idx].push(i);
                        in_degrees[i] += 1;
                    }
                }
            }
        }

        Self {
            nodes,
            in_degrees,
            dependents,
            idx_of,
        }
    }

    /// Returns all derivations strictly downstream of `roots` (reachable via reverse edges,
    /// excluding the `roots` themselves).
    pub fn reachable_descendants<'b>(
        &self,
        roots: impl IntoIterator<Item = &'b DrvPath>,
    ) -> Vec<&'a DrvPath> {
        let n = self.nodes.len();
        let mut visited = vec![false; n];
        let mut queue = VecDeque::new();
        for root in roots {
            if let Some(&idx) = self.idx_of.get(root)
                && !visited[idx]
            {
                visited[idx] = true;
                queue.push_back(idx);
            }
        }

        let mut descendants = Vec::new();
        while let Some(curr) = queue.pop_front() {
            for &child in &self.dependents[curr] {
                if !visited[child] {
                    visited[child] = true;
                    descendants.push(self.nodes[child]);
                    queue.push_back(child);
                }
            }
        }
        descendants
    }

    /// Computes `(leaf_node_index, downstream_dependent_count)` for every leaf (`in_degree == 0`)
    /// using a topological bitset sweep so diamond dependencies are counted once per leaf.
    pub fn leaf_downstream_counts(&self) -> Vec<(usize, usize)> {
        let n = self.nodes.len();
        if n == 0 {
            return Vec::new();
        }
        let leaf_indices: Vec<usize> = (0..n).filter(|&i| self.in_degrees[i] == 0).collect();
        let leaf_count = leaf_indices.len();
        let words = leaf_count.div_ceil(64).max(1);

        let mut leaf_slot: Vec<Option<usize>> = vec![None; n];
        let mut reach_bits: Vec<Vec<u64>> = vec![vec![0u64; words]; n];
        for (slot, &node_idx) in leaf_indices.iter().enumerate() {
            leaf_slot[node_idx] = Some(slot);
            reach_bits[node_idx][slot / 64] |= 1u64 << (slot % 64);
        }

        let mut in_deg = self.in_degrees.clone();
        let mut queue: Vec<usize> = leaf_indices.clone();
        let mut cursor = 0usize;
        while cursor < queue.len() {
            let u = queue[cursor];
            cursor += 1;
            for &v in &self.dependents[u] {
                let (left, right) = if u < v {
                    let (a, b) = reach_bits.split_at_mut(v);
                    (&a[u], &mut b[0])
                } else {
                    let (a, b) = reach_bits.split_at_mut(u);
                    (&b[0], &mut a[v])
                };
                for (dst, &src) in right.iter_mut().zip(left.iter()) {
                    *dst |= src;
                }
                in_deg[v] -= 1;
                if in_deg[v] == 0 {
                    queue.push(v);
                }
            }
        }

        let mut counts = vec![0usize; leaf_count];
        for (node_idx, bits) in reach_bits.iter().enumerate() {
            if leaf_slot[node_idx].is_some() {
                continue;
            }
            for (word_idx, &word) in bits.iter().enumerate() {
                let mut w = word;
                let base = word_idx * 64;
                while w != 0 {
                    let tz = w.trailing_zeros() as usize;
                    let slot = base + tz;
                    if slot < leaf_count {
                        counts[slot] += 1;
                    }
                    w &= w - 1;
                }
            }
        }

        leaf_indices.into_iter().zip(counts).collect()
    }
}

/// Picks the single best representative sample per derivation path (preferring the latest
/// non-preempted succeeded attempt, then latest non-preempted attempt, then latest attempt).
pub(crate) fn representative_samples_by_drv(
    samples: &[BuildSample],
) -> BTreeMap<DrvPath, &BuildSample> {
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
