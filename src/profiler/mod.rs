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
    MetricAvgPeak, PkgDiffRow, RunDiffReport, RunSummary, compute_run_diff, format_run_diff_human,
    format_run_diff_json, resolve_run_pair, summarize_run,
};
pub use trace::{build_trace_json, format_trace_json};
