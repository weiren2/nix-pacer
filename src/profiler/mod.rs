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
    compile_pkg_glob, export_profile_bundle, export_profile_bundle_for_target,
    format_import_summary, import_profile_bundle, preview_profile_import, validate_bundle,
};
pub use identity::{normalize_pkg_name, parse_drv_name, pkg_key};
pub use trace::{build_trace_json, format_trace_json};
