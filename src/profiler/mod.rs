pub mod advisor;
pub mod aggregator;
pub mod identity;

pub use advisor::{
    ReportRow, ReportSort, RuleSuggestion, StaleRuleWarning, SuggestFormat, SuggestResult,
    compute_suggestions, format_inspect, format_report, format_suggest,
};
pub use aggregator::{
    EWMA_ALPHA, MODE_CHANGE_COOLDOWN, ROLLING_WINDOW, admission_margin_factor, aggregate_profile,
    fit_theil_sen, predict_admit_mem_bytes, predict_mem_bytes, profile_confidence,
};
pub use identity::{normalize_pkg_name, parse_drv_name, pkg_key};
