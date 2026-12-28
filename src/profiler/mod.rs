pub mod advisor;
pub mod aggregator;
pub mod bundle;
pub mod identity;
pub mod trace;

pub use advisor::{
    ReportRow, ReportSort, RuleSuggestion, StaleRuleWarning, SuggestFormat, SuggestResult,
    compute_suggestions, format_inspect, format_report, format_suggest,
};
pub use aggregator::{
    EWMA_ALPHA, MODE_CHANGE_COOLDOWN, ROLLING_WINDOW, admission_margin_factor, aggregate_profile,
    fit_theil_sen, predict_admit_mem_bytes, predict_mem_bytes, profile_confidence,
};
pub use bundle::{
    ImportOptions, ImportStrategy, ImportSummary, PROFILE_BUNDLE_SCHEMA_VERSION, ProfileBundle,
    compile_pkg_glob, export_profile_bundle, export_profile_bundle_for_target,
    format_import_summary, import_profile_bundle, preview_profile_import, validate_bundle,
};
pub use identity::{normalize_pkg_name, parse_drv_name, pkg_key};
pub use trace::{build_trace_json, format_trace_json};
