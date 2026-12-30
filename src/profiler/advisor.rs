use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::str::FromStr;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::config::matcher::{PolicyMatcher, is_empirical_applicable};
use crate::config::policy::{PolicyConfig, PolicyRule};
use crate::types::{
    Accelerator, BuildSample, BuildTiming, CoreSpec, DetectedFlags, EnumParseError, ModeSource,
    PkgKey, PkgProfile, ScheduleMode,
};
use crate::ui::{format_bytes, format_duration, truncate_chars};

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReportSort {
    #[default]
    Mem,
    Time,
    Oversub,
    Flaky,
    Efficiency,
}

impl ReportSort {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mem => "mem",
            Self::Time => "time",
            Self::Oversub => "oversub",
            Self::Flaky => "flaky",
            Self::Efficiency => "efficiency",
        }
    }
}

impl fmt::Display for ReportSort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ReportSort {
    type Err = EnumParseError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "mem" => Ok(Self::Mem),
            "time" => Ok(Self::Time),
            "oversub" => Ok(Self::Oversub),
            "flaky" => Ok(Self::Flaky),
            "efficiency" => Ok(Self::Efficiency),
            other => Err(EnumParseError {
                kind: "ReportSort",
                value: other.to_owned(),
            }),
        }
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SuggestFormat {
    #[default]
    Nix,
    Diff,
    Json,
}

impl SuggestFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nix => "nix",
            Self::Diff => "diff",
            Self::Json => "json",
        }
    }
}

impl fmt::Display for SuggestFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SuggestFormat {
    type Err = EnumParseError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "nix" => Ok(Self::Nix),
            "diff" => Ok(Self::Diff),
            "json" => Ok(Self::Json),
            other => Err(EnumParseError {
                kind: "SuggestFormat",
                value: other.to_owned(),
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReportRow {
    pub pkg_key: PkgKey,
    pub effective_mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub observed_mode: Option<ScheduleMode>,
    pub accelerator: Accelerator,
    pub sample_count: u32,
    pub serial_sec: f64,
    pub parallel_work_sec: f64,
    pub est_wall_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_useful_cores: Option<u16>,
    pub peak_commit_bytes: Option<u64>,
    pub p95_peak_swap_bytes: Option<u64>,
    pub base_mem_bytes: Option<u64>,
    pub mem_per_core_bytes: Option<u64>,
    pub is_calibrated: bool,
    pub max_tested_cores: Option<u16>,
    pub oversubscription_max: Option<f64>,
    pub is_oversubscriber: bool,
    pub flaky_rate: f64,
    pub oom_rate: f64,
    pub confidence: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuleSuggestion {
    pub pkg_key: PkgKey,
    pub mode: Option<ScheduleMode>,
    pub quiet_host: Option<bool>,
    pub min_cores: Option<CoreSpec>,
    pub max_cores: Option<CoreSpec>,
    pub max_retries: Option<u8>,
    pub confidence: f64,
    pub sample_count: u32,
    pub comment: String,
    pub is_oversubscriber: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StaleRuleWarning {
    pub rule_index: usize,
    pub rule_pattern: String,
    pub manual_mode: ScheduleMode,
    pub empirical_mode: ScheduleMode,
    pub pkg_key: PkgKey,
    pub confidence: f64,
    pub sample_count: u32,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SuggestResult {
    pub suggestions: Vec<RuleSuggestion>,
    pub stale_rules: Vec<StaleRuleWarning>,
}

pub fn format_report(
    profiles: &[PkgProfile],
    policy: &PolicyConfig,
    sort: ReportSort,
    top: usize,
    json: bool,
) -> Result<String> {
    let matcher = PolicyMatcher::new(policy).ok();

    let mut rows: Vec<ReportRow> = profiles
        .iter()
        .map(|p| {
            let (effective_mode, mode_source) =
                resolve_effective_mode(p, matcher.as_ref(), policy.auto_apply_profiles);
            let ref_cores = report_ref_cores(p);
            ReportRow {
                pkg_key: p.pkg_key.clone(),
                effective_mode,
                mode_source,
                observed_mode: p.observed_mode,
                accelerator: p.accelerator,
                sample_count: p.sample_count,
                serial_sec: p.serial_sec,
                parallel_work_sec: p.parallel_work_sec,
                est_wall_sec: p.est_wall_sec_at(ref_cores),
                peak_active_cores: p.peak_active_cores,
                max_useful_cores: p.max_useful_cores,
                peak_commit_bytes: p.peak_commit_bytes,
                p95_peak_swap_bytes: p.p95_peak_swap_bytes,
                base_mem_bytes: p.base_mem_bytes,
                mem_per_core_bytes: p.mem_per_core_bytes,
                is_calibrated: p.is_calibrated,
                max_tested_cores: p.max_tested_cores,
                oversubscription_max: p.oversubscription_max,
                is_oversubscriber: p.is_oversubscriber,
                flaky_rate: p.flaky_rate,
                oom_rate: p.oom_rate,
                confidence: p.confidence,
            }
        })
        .collect();

    rows.sort_by(|a, b| compare_rows(a, b, sort));
    if top > 0 && rows.len() > top {
        rows.truncate(top);
    }

    if json {
        return Ok(serde_json::to_string_pretty(&rows)?);
    }

    if rows.is_empty() {
        return Ok("No package profiles recorded yet.\n".to_owned());
    }

    let pkg_width = rows
        .iter()
        .map(|r| r.pkg_key.as_str().len())
        .max()
        .unwrap_or(7)
        .clamp(7, 36);

    let mut out = String::new();
    let _ = writeln!(
        out,
        "{:<pkg_width$}  {:<15}  {:>3}  {:>8}  {:>8}  {:>8}  {:>6}  {:>5}  {:>10}  {:>18}  {:>7}  {:>6}  {:>5}",
        "PKG_KEY",
        "MODE(SRC)",
        "N",
        "EST_WALL",
        "SERIAL",
        "PAR_WORK",
        "PEAK_C",
        "MAX_C",
        "P95_COMMIT",
        "BASE+PER_CORE",
        "OVERSUB",
        "FLAKY%",
        "OOM%",
    );

    for r in &rows {
        let mode_col = format!("{}({})", r.effective_mode, short_source(r.mode_source));
        let peak_col = r
            .peak_active_cores
            .map(|v| format!("{v:.1}c"))
            .unwrap_or_else(|| "-".into());
        let max_c_col = r
            .max_useful_cores
            .map(|c| format!("{c}c"))
            .unwrap_or_else(|| "-".into());
        let commit_col = r
            .peak_commit_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "-".into());
        let slope_col = match (r.is_calibrated, r.base_mem_bytes, r.mem_per_core_bytes) {
            (true, Some(base), Some(pc)) => {
                format!("{}+{}/c", format_bytes(base), format_bytes(pc))
            }
            _ => "-".into(),
        };
        let oversub_col = match (r.is_oversubscriber, r.oversubscription_max) {
            (true, Some(v)) => format!("{v:.1}x!"),
            (false, Some(v)) => format!("{v:.1}x"),
            _ => "-".into(),
        };
        let _ = writeln!(
            out,
            "{:<pkg_width$}  {:<15}  {:>3}  {:>8}  {:>8}  {:>8}  {:>6}  {:>5}  {:>10}  {:>18}  {:>7}  {:>5.0}%  {:>4.0}%",
            truncate_chars(r.pkg_key.as_str(), pkg_width),
            mode_col,
            r.sample_count,
            format_duration(r.est_wall_sec),
            format_duration(r.serial_sec),
            format_duration(r.parallel_work_sec),
            peak_col,
            max_c_col,
            commit_col,
            slope_col,
            oversub_col,
            r.flaky_rate * 100.0,
            r.oom_rate * 100.0,
        );
    }

    Ok(out)
}

pub fn format_inspect(
    profile: &PkgProfile,
    samples: &[BuildSample],
    policy: &PolicyConfig,
    show_history: bool,
) -> String {
    let matcher = PolicyMatcher::new(policy).ok();
    let manual = matcher
        .as_ref()
        .and_then(|m| match_profile_manual_rule(m, &profile.pkg_key));
    let (eff_mode, eff_src) =
        resolve_effective_mode(profile, matcher.as_ref(), policy.auto_apply_profiles);

    let mut out = String::new();
    let _ = writeln!(out, "Package Profile: {}", profile.pkg_key);
    let _ = writeln!(
        out,
        "  Effective mode  : {} ({}) | Observed: {} | PGO: {} | Accel: {}",
        eff_mode,
        eff_src,
        profile
            .observed_mode
            .map(|m| m.as_str().to_owned())
            .unwrap_or_else(|| "-".into()),
        profile.observed_pgo,
        profile.accelerator,
    );
    let _ = writeln!(
        out,
        "  Samples         : {} | Clean streak: {} | Confidence: {:.2}",
        profile.sample_count, profile.consecutive_clean_passes, profile.confidence,
    );
    if let Some((idx, rule)) = manual {
        let _ = writeln!(
            out,
            "  Manual rule #{idx} : {} -> {}",
            format_rule_match(rule),
            format_manual_rule_fields(rule),
        );
    }

    let _ = writeln!(out, "\nMemory Model:");
    let _ = writeln!(
        out,
        "  Peak commit     : {} | P95 swap: {}",
        profile
            .peak_commit_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "-".into()),
        profile
            .p95_peak_swap_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "-".into()),
    );
    if profile.is_calibrated
        && let (Some(base), Some(per_core)) = (profile.base_mem_bytes, profile.mem_per_core_bytes)
    {
        let _ = writeln!(
            out,
            "  Core fit        : calibrated ({} base + {}/core)",
            format_bytes(base),
            format_bytes(per_core),
        );
    } else {
        let ref_str = profile
            .single_point_ref_cores
            .map(|c| format!("ref={c}c"))
            .unwrap_or_else(|| "no ref".into());
        let _ = writeln!(
            out,
            "  Core fit        : uncalibrated (single-point fallback, {ref_str})"
        );
    }
    let _ = writeln!(
        out,
        "  OOM rate        : {:.0}% | Last OOM cores: {} | Last OOM host RAM: {}",
        profile.oom_rate * 100.0,
        profile
            .last_oom_cores
            .map(|c| c.to_string())
            .unwrap_or_else(|| "-".into()),
        profile
            .last_oom_host_mem_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "-".into()),
    );

    let timing = profile.timing();
    let ref_cores = report_ref_cores(profile);
    let _ = writeln!(out, "\nTiming & Parallelism:");
    let _ = writeln!(
        out,
        "  Serial time     : {} | Parallel work: {} | Est wall ({}c): {}",
        format_duration(profile.serial_sec),
        format_duration(profile.parallel_work_sec),
        ref_cores,
        format_duration(profile.est_wall_sec_at(ref_cores)),
    );
    let _ = writeln!(
        out,
        "  Peak active     : {} | Max useful cores: {} | 60%-eff cores: {}c",
        profile
            .peak_active_cores
            .map(|v| format!("{v:.2}c"))
            .unwrap_or_else(|| "-".into()),
        profile
            .max_useful_cores
            .map(|c| format!("{c}c"))
            .unwrap_or_else(|| "uncapped".into()),
        timing.cores_at_min_efficiency(0.60),
    );
    let _ = writeln!(
        out,
        "  Max tested cores: {} | Oversubscription max: {} (oversubscriber={}) | Flaky rate: {:.0}%",
        profile
            .max_tested_cores
            .map(|c| c.to_string())
            .unwrap_or_else(|| "-".into()),
        profile
            .oversubscription_max
            .map(|v| format!("{v:.2}x"))
            .unwrap_or_else(|| "-".into()),
        profile.is_oversubscriber,
        profile.flaky_rate * 100.0,
    );

    write_inspect_phases_and_flags(&mut out, profile, samples);

    if show_history && !samples.is_empty() {
        write_inspect_history(&mut out, samples);
    }

    out
}

fn write_inspect_phases_and_flags(out: &mut String, profile: &PkgProfile, samples: &[BuildSample]) {
    let mut phase_sums: BTreeMap<String, (f64, usize)> = BTreeMap::new();
    let mut flags_any = DetectedFlags::default();
    for s in samples {
        if let Ok(phases) = serde_json::from_str::<BTreeMap<String, f64>>(&s.phase_durations_json) {
            for (name, dur) in phases {
                let entry = phase_sums.entry(name).or_insert((0.0, 0));
                entry.0 += dur;
                entry.1 += 1;
            }
        }
        if let Ok(flags) = serde_json::from_str::<DetectedFlags>(&s.detected_flags_json) {
            flags_any.pgo |= flags.pgo;
            flags_any.cuda |= flags.cuda;
            flags_any.rocm |= flags.rocm;
            flags_any.lto |= flags.lto;
            flags_any.pytest_xdist |= flags.pytest_xdist;
            flags_any.parallel_make_race |= flags.parallel_make_race;
        }
    }

    if !phase_sums.is_empty() {
        let _ = writeln!(out, "\nAverage Phase Durations:");
        let mut phases: Vec<(String, f64)> = phase_sums
            .into_iter()
            .map(|(k, (sum, cnt))| (k, sum / cnt as f64))
            .collect();
        phases.sort_by(|a, b| b.1.total_cmp(&a.1));
        for (phase, avg) in phases {
            let _ = writeln!(out, "  {phase:<20}: {}", format_duration(avg));
        }
    }

    let mut active_flags = Vec::new();
    if flags_any.pgo || profile.observed_pgo {
        active_flags.push("pgo");
    }
    if flags_any.cuda || profile.accelerator == Accelerator::Cuda {
        active_flags.push("cuda");
    }
    if flags_any.rocm || profile.accelerator == Accelerator::Rocm {
        active_flags.push("rocm");
    }
    if flags_any.lto {
        active_flags.push("lto");
    }
    if flags_any.pytest_xdist {
        active_flags.push("pytest-xdist");
    }
    if flags_any.parallel_make_race {
        active_flags.push("parallel-make-race");
    }
    if !active_flags.is_empty() {
        let _ = writeln!(out, "\nDetected Flags: {}", active_flags.join(", "));
    }
}

fn write_inspect_history(out: &mut String, samples: &[BuildSample]) {
    let _ = writeln!(out, "\nRecent Samples:");
    let _ = writeln!(
        out,
        "  {:<12}  {:<10}  {:>5}  {:>6}  {:>8}  {:>10}  {:>8}  {:>5}  {:<9}  STATUS",
        "VERSION", "MODE", "CORES", "PEAK_C", "WALL", "PEAK_MEM", "SWAP", "PIDS", "SOURCE"
    );
    for s in samples {
        let status = if s.oom_killed {
            "OOM".to_owned()
        } else if s.preempted {
            "PREEMPTED".to_owned()
        } else if s.flaky_pass {
            "FLAKY_PASS".to_owned()
        } else if s.succeeded {
            "OK".to_owned()
        } else {
            s.failure_class
                .map_or_else(|| "FAIL".to_owned(), |c| c.as_str().to_ascii_uppercase())
        };
        let _ = writeln!(
            out,
            "  {:<12}  {:<10}  {:>5}  {:>6}  {:>8}  {:>10}  {:>8}  {:>5}  {:<9}  {}",
            truncate_chars(&s.version, 12),
            s.assigned_mode,
            s.assigned_cores,
            s.peak_active_cores
                .map(|v| format!("{v:.1}c"))
                .unwrap_or_else(|| "-".into()),
            format_duration(s.wall_sec),
            s.peak_total_mem_bytes
                .map(format_bytes)
                .unwrap_or_else(|| "-".into()),
            s.peak_swap_bytes
                .filter(|&v| v > 0)
                .map(format_bytes)
                .unwrap_or_else(|| "-".into()),
            s.peak_pids
                .map(|v| v.to_string())
                .unwrap_or_else(|| "-".into()),
            s.attribution_source.as_str(),
            status,
        );
    }
}

pub fn compute_suggestions(
    profiles: &[PkgProfile],
    policy: &PolicyConfig,
    min_confidence: f64,
) -> SuggestResult {
    let matcher = PolicyMatcher::new(policy).ok();
    let mut suggestions = Vec::new();
    let mut stale_rules = Vec::new();

    for prof in profiles {
        if prof.pkg_key.as_str().starts_with("fod:") {
            continue;
        }
        let emp_mode = prof.observed_mode.unwrap_or(ScheduleMode::Parallel);
        if emp_mode == ScheduleMode::Fetch {
            continue;
        }

        let matched_rule = matcher
            .as_ref()
            .and_then(|m| match_profile_manual_rule(m, &prof.pkg_key));

        if let Some((rule_index, rule)) = matched_rule
            && let Some(manual_mode) = rule.mode
            && manual_mode != emp_mode
            && prof.sample_count >= 3
            && prof.confidence >= min_confidence.max(0.70)
        {
            stale_rules.push(StaleRuleWarning {
                rule_index,
                rule_pattern: format_rule_match(rule),
                manual_mode,
                empirical_mode: emp_mode,
                pkg_key: prof.pkg_key.clone(),
                confidence: prof.confidence,
                sample_count: prof.sample_count,
                reason: format!(
                    "manual `{}` diverges from empirical `{}` ({})",
                    manual_mode,
                    emp_mode,
                    build_empirical_comment(prof)
                ),
            });
        }

        let rule_opt = matched_rule.map(|(_, r)| r);

        let mut mode_suggestion = if emp_mode != ScheduleMode::Parallel {
            let eligible = prof.confidence >= min_confidence
                || (emp_mode.is_safety_upgrade() && prof.sample_count >= 1);
            eligible.then_some(emp_mode)
        } else {
            None
        };

        let mut quiet_host = match mode_suggestion {
            Some(ScheduleMode::Exclusive) if prof.observed_pgo => Some(true),
            _ => None,
        };

        let mut max_cores = if mode_suggestion != Some(ScheduleMode::Serial) {
            suggested_portable_oom_max_cores(prof).or_else(|| {
                if emp_mode != ScheduleMode::Serial {
                    suggested_parallelism_max_cores(prof, min_confidence)
                } else {
                    None
                }
            })
        } else {
            None
        };

        let mut max_retries = if mode_suggestion == Some(ScheduleMode::Flaky)
            && prof.flaky_rate >= 0.50
            && policy.retry.default_max_retries < 3
        {
            Some(3)
        } else {
            None
        };

        // Suppress only fields already explicitly pinned by a matching manual rule so partial
        // resource-only rules (e.g. `maxCores = "50%"`) still surface empirical mode advice.
        if let Some(rule) = rule_opt {
            if rule.mode.is_some() {
                mode_suggestion = None;
                quiet_host = None;
            }
            if rule.quiet_host.is_some() {
                quiet_host = None;
            }
            if rule.max_cores.is_some() {
                max_cores = None;
            }
            if rule.max_retries.is_some() {
                max_retries = None;
            }
        }

        if mode_suggestion.is_none()
            && quiet_host.is_none()
            && max_cores.is_none()
            && max_retries.is_none()
        {
            continue;
        }

        suggestions.push(RuleSuggestion {
            pkg_key: prof.pkg_key.clone(),
            mode: mode_suggestion,
            quiet_host,
            min_cores: None,
            max_cores,
            max_retries,
            confidence: prof.confidence,
            sample_count: prof.sample_count,
            comment: build_empirical_comment(prof),
            is_oversubscriber: prof.is_oversubscriber,
        });
    }

    suggestions.sort_by(|a, b| a.pkg_key.cmp(&b.pkg_key));
    stale_rules.sort_by(|a, b| {
        a.rule_index
            .cmp(&b.rule_index)
            .then(a.pkg_key.cmp(&b.pkg_key))
    });

    SuggestResult {
        suggestions,
        stale_rules,
    }
}

pub fn format_suggest(result: &SuggestResult, format: SuggestFormat) -> Result<String> {
    match format {
        SuggestFormat::Json => Ok(serde_json::to_string_pretty(result)?),
        SuggestFormat::Nix => Ok(format_suggest_nix(result)),
        SuggestFormat::Diff => Ok(format_suggest_diff(result)),
    }
}

fn format_suggest_nix(result: &SuggestResult) -> String {
    if result.suggestions.is_empty() && result.stale_rules.is_empty() {
        return "# No new rule suggestions or stale manual rules detected.\n".to_owned();
    }

    let mut out = String::new();
    if !result.suggestions.is_empty() {
        let _ = writeln!(out, "programs.nix-pacer.rules = [");
        for s in &result.suggestions {
            let _ = writeln!(out, "  {} # {}", format_nix_rule_expr(s), s.comment);
        }
        let _ = writeln!(out, "];");
    }

    if !result.stale_rules.is_empty() {
        if !out.is_empty() {
            out.push('\n');
        }
        let _ = writeln!(out, "# Stale or divergent manual rules:");
        for w in &result.stale_rules {
            let _ = writeln!(
                out,
                "# WARNING rule #{} ({}, pkg={}): {}",
                w.rule_index, w.rule_pattern, w.pkg_key, w.reason
            );
        }
    }

    out
}

fn format_suggest_diff(result: &SuggestResult) -> String {
    if result.suggestions.is_empty() && result.stale_rules.is_empty() {
        return "No policy rule changes suggested.\n".to_owned();
    }

    let mut out = String::new();
    let _ = writeln!(out, "--- policy.rules (current)");
    let _ = writeln!(out, "+++ policy.rules (suggested)");
    for w in &result.stale_rules {
        let _ = writeln!(
            out,
            "- rule #{} {} mode = \"{}\"; # STALE: {}",
            w.rule_index, w.rule_pattern, w.manual_mode, w.reason
        );
    }
    for s in &result.suggestions {
        let _ = writeln!(out, "+ {} # {}", format_nix_rule_expr(s), s.comment);
    }
    out
}

fn format_nix_rule_expr(s: &RuleSuggestion) -> String {
    let mut fields = vec![format!(
        "match.pkgKey = \"{}\";",
        escape_nix_str(s.pkg_key.as_str())
    )];
    if let Some(mode) = s.mode {
        fields.push(format!("mode = \"{}\";", mode.as_str()));
    }
    if let Some(quiet_host) = s.quiet_host {
        fields.push(format!("quietHost = {quiet_host};"));
    }
    if let Some(min_cores) = s.min_cores {
        fields.push(format!("minCores = {};", format_nix_core_spec(min_cores)));
    }
    if let Some(max_cores) = s.max_cores {
        fields.push(format!("maxCores = {};", format_nix_core_spec(max_cores)));
    }
    if let Some(max_retries) = s.max_retries {
        fields.push(format!("maxRetries = {max_retries};"));
    }
    format!("{{ {} }}", fields.join(" "))
}

fn format_nix_core_spec(spec: CoreSpec) -> String {
    match spec {
        CoreSpec::Absolute(n) => n.to_string(),
        CoreSpec::Percent(pct) => format!("\"{pct}%\""),
    }
}

fn escape_nix_str(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace("${", "\\${")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
}

fn suggested_portable_oom_max_cores(prof: &PkgProfile) -> Option<CoreSpec> {
    const SUGGEST_MIN_OOM_RATE: f64 = 0.15;
    if prof.oom_rate < SUGGEST_MIN_OOM_RATE {
        return None;
    }
    let last_oom_cores = prof.last_oom_cores?;
    // Emit a host-portable percentage cap (`"25%"..="50%"`) rather than a machine-specific
    // absolute thread count so suggested declarative rules remain valid across hosts.
    let pct = match prof.max_tested_cores {
        Some(max_tested) if max_tested > last_oom_cores && max_tested > 0 => {
            let safe_cores = f64::from((last_oom_cores / 2).max(1));
            let raw_pct = (safe_cores / f64::from(max_tested)) * 100.0;
            let stepped = (raw_pct / 5.0).floor() * 5.0;
            stepped.clamp(25.0, 50.0)
        }
        _ => 50.0,
    };
    Some(CoreSpec::Percent(pct))
}

fn suggested_parallelism_max_cores(prof: &PkgProfile, min_confidence: f64) -> Option<CoreSpec> {
    if prof.is_oversubscriber
        || prof.sample_count < 3
        || prof.confidence < min_confidence.max(0.70)
        || prof.est_wall_sec_at(1) < 15.0
    {
        return None;
    }
    let cap = prof.max_useful_cores.filter(|&c| c >= 2)?;
    let max_tested = prof.max_tested_cores?;
    (cap < max_tested).then_some(CoreSpec::Absolute(cap))
}

fn build_empirical_comment(p: &PkgProfile) -> String {
    let mut parts = Vec::new();
    if let Some(peak) = p.peak_commit_bytes {
        parts.push(format!("P95 commit {}", format_bytes(peak)));
    }
    if p.is_calibrated
        && let Some(per_core) = p.mem_per_core_bytes
    {
        parts.push(format!("{}/core", format_bytes(per_core)));
    }
    if let Some(peak_c) = p.peak_active_cores
        && (p.max_useful_cores.is_some() || p.observed_mode == Some(ScheduleMode::Serial))
    {
        parts.push(format!("peak {peak_c:.1}c"));
    }
    if let Some(cap) = p.max_useful_cores {
        parts.push(format!("max_useful {cap}c"));
    }
    if p.observed_pgo {
        parts.push("pgo".into());
    }
    if p.is_oversubscriber {
        parts.push("oversub".into());
    }
    if p.flaky_rate > 0.0 {
        parts.push(format!("flaky {:.0}%", p.flaky_rate * 100.0));
    }
    if p.oom_rate > 0.0 {
        match (p.last_oom_cores, p.last_oom_host_mem_bytes) {
            (Some(cores), Some(ram)) if ram > 0 => parts.push(format!(
                "oom {:.0}% ({cores}c on {} host)",
                p.oom_rate * 100.0,
                format_bytes(ram)
            )),
            _ => parts.push(format!("oom {:.0}%", p.oom_rate * 100.0)),
        }
    }
    parts.push(format!("n={}", p.sample_count));
    parts.push(format!("conf={:.2}", p.confidence));
    parts.join(", ")
}

fn match_profile_manual_rule<'a>(
    matcher: &'a PolicyMatcher,
    pkg_key: &PkgKey,
) -> Option<(usize, &'a PolicyRule)> {
    let direct = matcher.match_manual_rule_by_key(pkg_key);

    let key = pkg_key
        .as_str()
        .strip_prefix("fod:")
        .unwrap_or(pkg_key.as_str());
    let base = key
        .strip_suffix("+cuda")
        .or_else(|| key.strip_suffix("+rocm"))
        .unwrap_or(key);

    let (bare_pname, synthetic_name) = if let Some(rest) = base.strip_prefix("python3-") {
        (rest, format!("python3.13-{rest}"))
    } else if let Some(rest) = base.strip_prefix("perl5-") {
        (rest, format!("perl5.40-{rest}"))
    } else if let Some(rest) = base.strip_prefix("lua5-") {
        (rest, format!("lua5.4-{rest}"))
    } else if let Some(rest) = base.strip_prefix("ruby-") {
        (rest, format!("ruby3.3-{rest}"))
    } else if let Some(rest) = base.strip_prefix("php-") {
        (rest, format!("php8.3-{rest}"))
    } else {
        (base, base.to_owned())
    };

    let fallback = matcher.match_manual_rule(pkg_key, bare_pname, &synthetic_name, None);
    match (direct, fallback) {
        (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn resolve_effective_mode(
    profile: &PkgProfile,
    matcher: Option<&PolicyMatcher>,
    auto_apply: bool,
) -> (ScheduleMode, ModeSource) {
    if let Some((_, rule)) = matcher.and_then(|m| match_profile_manual_rule(m, &profile.pkg_key))
        && let Some(mode) = rule.mode
    {
        return (mode, ModeSource::Manual);
    }
    if profile.pkg_key.as_str().starts_with("fod:") {
        return (ScheduleMode::Fetch, ModeSource::Heuristic);
    }
    if auto_apply {
        if let Some(mode) = profile.observed_mode
            && is_empirical_applicable(profile, mode)
        {
            return (mode, ModeSource::Empirical);
        }
        if profile.observed_pgo && profile.sample_count >= 1 {
            return (ScheduleMode::Exclusive, ModeSource::Empirical);
        }
    }
    (ScheduleMode::Parallel, ModeSource::Default)
}

fn format_rule_match(rule: &PolicyRule) -> String {
    if let Some(k) = &rule.match_spec.pkg_key {
        format!("pkgKey={k:?}")
    } else if let Some(p) = &rule.match_spec.pname {
        format!("pname={p:?}")
    } else if let Some(r) = &rule.match_spec.regex {
        format!("regex={r:?}")
    } else {
        "<empty>".into()
    }
}

fn format_manual_rule_fields(rule: &PolicyRule) -> String {
    let mut parts = Vec::new();
    if let Some(mode) = rule.mode {
        parts.push(format!("mode={mode}"));
    }
    if let Some(qh) = rule.quiet_host {
        parts.push(format!("quietHost={qh}"));
    }
    if let Some(min_c) = rule.min_cores {
        parts.push(format!("minCores={min_c}"));
    }
    if let Some(max_c) = rule.max_cores {
        parts.push(format!("maxCores={max_c}"));
    }
    if let Some(retries) = rule.max_retries {
        parts.push(format!("maxRetries={retries}"));
    }
    parts.join(" ")
}

fn short_source(src: ModeSource) -> &'static str {
    match src {
        ModeSource::Manual => "man",
        ModeSource::Empirical => "emp",
        ModeSource::Heuristic => "heu",
        ModeSource::Default => "def",
    }
}

fn report_ref_cores(profile: &PkgProfile) -> u16 {
    profile
        .max_tested_cores
        .or(profile.single_point_ref_cores)
        .unwrap_or(1)
        .max(1)
}

fn scaling_efficiency(row: &ReportRow) -> Option<f64> {
    let c = row.max_tested_cores.filter(|&c| c >= 2)?;
    let timing = BuildTiming {
        serial_sec: row.serial_sec,
        parallel_work_sec: row.parallel_work_sec,
        max_useful_cores: row.max_useful_cores,
    };
    let wall_1c = timing.wall_sec_at(1);
    let wall_c = timing.wall_sec_at(c);
    if !wall_1c.is_finite() || !wall_c.is_finite() || wall_c <= 0.0 {
        return None;
    }
    Some((wall_1c / (f64::from(c) * wall_c)).clamp(0.0, 1.0))
}

fn compare_rows(a: &ReportRow, b: &ReportRow, sort: ReportSort) -> Ordering {
    let primary = match sort {
        ReportSort::Mem => b
            .peak_commit_bytes
            .unwrap_or(0)
            .cmp(&a.peak_commit_bytes.unwrap_or(0)),
        ReportSort::Time => b.est_wall_sec.total_cmp(&a.est_wall_sec),
        ReportSort::Oversub => b.is_oversubscriber.cmp(&a.is_oversubscriber).then_with(|| {
            b.oversubscription_max
                .unwrap_or(0.0)
                .total_cmp(&a.oversubscription_max.unwrap_or(0.0))
        }),
        ReportSort::Flaky => b.flaky_rate.total_cmp(&a.flaky_rate),
        ReportSort::Efficiency => scaling_efficiency(a)
            .unwrap_or(f64::INFINITY)
            .total_cmp(&scaling_efficiency(b).unwrap_or(f64::INFINITY)),
    };
    primary.then_with(|| a.pkg_key.cmp(&b.pkg_key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::policy::RuleMatch;
    use crate::types::GIB;

    fn sample_profile(
        pkg_key: &str,
        observed_mode: ScheduleMode,
        peak_gib: u64,
        n: u32,
        conf: f64,
    ) -> PkgProfile {
        let is_serial = observed_mode == ScheduleMode::Serial;
        PkgProfile {
            pkg_key: PkgKey::from(pkg_key),
            sample_count: n,
            serial_sec: if is_serial { 120.0 } else { 60.0 },
            parallel_work_sec: if is_serial { 0.0 } else { 5760.0 },
            peak_active_cores: Some(if is_serial { 1.05 } else { 14.0 }),
            max_useful_cores: is_serial.then_some(1),
            peak_commit_bytes: Some(peak_gib * GIB),
            p95_peak_swap_bytes: Some(0),
            base_mem_bytes: Some(4 * GIB),
            mem_per_core_bytes: Some(3 * GIB),
            single_point_ref_cores: Some(16),
            is_calibrated: true,
            max_tested_cores: Some(16),
            oversubscription_max: Some(1.5),
            is_oversubscriber: false,
            observed_mode: Some(observed_mode),
            observed_pgo: observed_mode == ScheduleMode::Exclusive,
            accelerator: if pkg_key.ends_with("+cuda") {
                Accelerator::Cuda
            } else if pkg_key.ends_with("+rocm") {
                Accelerator::Rocm
            } else {
                Accelerator::None
            },
            flaky_rate: if observed_mode == ScheduleMode::Flaky {
                0.5
            } else {
                0.0
            },
            consecutive_clean_passes: n,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence: conf,
            builds_since_mode_change: 4,
            updated_at: 1_700_000_500,
        }
    }

    #[test]
    fn formats_report_table_and_json_with_mode_column() {
        let mut prof = sample_profile("small-lib", ScheduleMode::Parallel, 2, 4, 0.80);
        // Clamped at max_useful_cores = 8: 19.6 + 800.0 / 8 = 119.6s -> must carry to `2m00s`.
        prof.serial_sec = 19.6;
        prof.parallel_work_sec = 800.0;
        prof.peak_active_cores = Some(6.4);
        prof.max_useful_cores = Some(8);
        prof.max_tested_cores = Some(16);
        let profiles = vec![
            prof,
            sample_profile("firefox-unwrapped", ScheduleMode::Exclusive, 24, 4, 0.80),
        ];
        let policy = PolicyConfig::default();

        let table = format_report(&profiles, &policy, ReportSort::Mem, 10, false).unwrap();
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("MODE(SRC)"));
        assert!(lines[0].contains("EST_WALL"));
        assert!(lines[0].contains("SERIAL"));
        assert!(lines[0].contains("PAR_WORK"));
        assert!(lines[0].contains("PEAK_C"));
        assert!(lines[0].contains("MAX_C"));
        assert!(!lines[0].contains("BLD_PAR"));
        assert!(lines[1].contains("firefox-unwrapped"));
        assert!(lines[1].contains("exclusive(emp)"));
        assert!(lines[1].contains("24.0 GiB"));
        assert!(lines[1].contains("14.0c"));
        assert!(lines[2].contains("small-lib"));
        assert!(lines[2].contains("2m00s"));
        assert!(lines[2].contains("6.4c"));
        assert!(lines[2].contains("8c"));
        assert!(!lines[2].contains("1m60s"));

        let json = format_report(&profiles, &policy, ReportSort::Mem, 1, true).unwrap();
        let parsed: Vec<ReportRow> = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].pkg_key.as_str(), "firefox-unwrapped");
        assert_eq!(parsed[0].effective_mode, ScheduleMode::Exclusive);
        assert_eq!(parsed[0].serial_sec, 60.0);
        assert_eq!(parsed[0].parallel_work_sec, 5760.0);
        assert_eq!(parsed[0].peak_active_cores, Some(14.0));
        assert_eq!(parsed[0].max_useful_cores, None);

        // Efficiency sort puts lower-scaling package first.
        let by_eff = format_report(&profiles, &policy, ReportSort::Efficiency, 10, true).unwrap();
        let eff_rows: Vec<ReportRow> = serde_json::from_str(&by_eff).unwrap();
        assert_eq!(eff_rows[0].pkg_key.as_str(), "small-lib");
    }

    #[test]
    fn suggest_emits_exact_pkg_key_orthogonal_rules_and_no_legacy_class() {
        let policy = PolicyConfig {
            rules: vec![PolicyRule {
                match_spec: RuleMatch {
                    pkg_key: Some("stale-pkg".into()),
                    ..Default::default()
                },
                mode: Some(ScheduleMode::Flaky),
                ..Default::default()
            }],
            ..Default::default()
        };

        let mut torch_oom =
            sample_profile("python3-torch+cuda", ScheduleMode::Parallel, 24, 4, 0.80);
        torch_oom.oom_rate = 0.25;
        torch_oom.last_oom_cores = Some(16);

        let profiles = vec![
            torch_oom,
            sample_profile("stale-pkg", ScheduleMode::Parallel, 2, 5, 0.86),
            sample_profile("firefox-unwrapped", ScheduleMode::Exclusive, 28, 4, 0.80),
            sample_profile("serial-${weird}", ScheduleMode::Serial, 1, 4, 0.80),
            sample_profile("flaky-app", ScheduleMode::Flaky, 4, 2, 0.55),
        ];

        let res = compute_suggestions(&profiles, &policy, 0.50);
        assert_eq!(res.suggestions.len(), 4);
        assert_eq!(res.stale_rules.len(), 1);
        assert_eq!(res.stale_rules[0].pkg_key.as_str(), "stale-pkg");
        assert_eq!(res.stale_rules[0].manual_mode, ScheduleMode::Flaky);
        assert_eq!(res.stale_rules[0].empirical_mode, ScheduleMode::Parallel);

        let nix = format_suggest(&res, SuggestFormat::Nix).unwrap();
        assert!(nix.contains("programs.nix-pacer.rules = ["));
        assert!(!nix.contains("class ="));
        assert!(nix.contains(
            r#"{ match.pkgKey = "firefox-unwrapped"; mode = "exclusive"; quietHost = true; }"#
        ));
        assert!(nix.contains(r#"{ match.pkgKey = "python3-torch+cuda"; maxCores = "50%"; }"#));
        assert!(nix.contains(r#"{ match.pkgKey = "serial-\${weird}"; mode = "serial"; }"#));
        assert!(nix.contains(r#"{ match.pkgKey = "flaky-app"; mode = "flaky"; maxRetries = 3; }"#));
        assert!(nix.contains("WARNING rule #0"));

        // Every suggested rule must pass PolicyConfig validation and match its exact PkgKey.
        let roundtrip_policy = PolicyConfig {
            rules: res
                .suggestions
                .iter()
                .map(|s| PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some(s.pkg_key.as_str().to_owned()),
                        ..Default::default()
                    },
                    mode: s.mode,
                    quiet_host: s.quiet_host,
                    min_cores: s.min_cores,
                    max_cores: s.max_cores,
                    max_retries: s.max_retries,
                })
                .collect(),
            ..Default::default()
        };
        let matcher = PolicyMatcher::new(&roundtrip_policy).unwrap();
        assert!(
            matcher
                .match_manual_rule_by_key(&PkgKey::from("python3-torch+cuda"))
                .is_some()
        );
        assert!(
            matcher
                .match_manual_rule_by_key(&PkgKey::from("python3-torch"))
                .is_none()
        );

        let diff = format_suggest(&res, SuggestFormat::Diff).unwrap();
        assert!(diff.contains("- rule #0"));
        assert!(diff.contains("+ { match.pkgKey = \"firefox-unwrapped\""));

        let json = format_suggest(&res, SuggestFormat::Json).unwrap();
        let roundtrip: SuggestResult = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtrip, res);
    }

    #[test]
    fn partial_manual_rule_still_surfaces_empirical_mode_and_escapes_control_chars() {
        let policy = PolicyConfig {
            rules: vec![PolicyRule {
                match_spec: RuleMatch {
                    pkg_key: Some("python3-torch+cuda".into()),
                    ..Default::default()
                },
                max_cores: Some(CoreSpec::Percent(50.0)),
                ..Default::default()
            }],
            ..Default::default()
        };

        let mut flaky_torch =
            sample_profile("python3-torch+cuda", ScheduleMode::Flaky, 24, 3, 0.70);
        flaky_torch.oom_rate = 0.33;
        flaky_torch.last_oom_cores = Some(16);

        let res = compute_suggestions(&[flaky_torch], &policy, 0.50);
        assert_eq!(res.suggestions.len(), 1);
        let s = &res.suggestions[0];
        assert_eq!(s.mode, Some(ScheduleMode::Flaky));
        assert_eq!(s.max_cores, None); // Already pinned by manual maxCores rule.
        assert_eq!(s.max_retries, Some(3));

        assert_eq!(escape_nix_str("a\nb\rc\td\"${e}"), r#"a\nb\rc\td\"\${e}"#);

        let long_key = "linux-cachyos-latest-lto-x86_64-v3-modules-shrunk-extra-long";
        let long_prof = sample_profile(long_key, ScheduleMode::Parallel, 4, 4, 0.80);
        let table = format_report(
            &[long_prof],
            &PolicyConfig::default(),
            ReportSort::Mem,
            5,
            false,
        )
        .unwrap();
        let row = table.lines().nth(1).unwrap();
        let first_col = row.split_whitespace().next().unwrap();
        assert!(first_col.chars().count() <= 36);
        assert!(first_col.ends_with("..."));
    }

    #[test]
    fn inspect_includes_orthogonal_mode_model_and_accelerator() {
        let mut prof = sample_profile("python3-torch+rocm", ScheduleMode::Parallel, 24, 4, 0.80);
        prof.peak_active_cores = Some(13.5);
        prof.max_useful_cores = None;
        let policy = PolicyConfig::default();
        let text = format_inspect(&prof, &[], &policy, true);
        assert!(text.contains("Package Profile: python3-torch+rocm"));
        assert!(text.contains("Effective mode  : parallel"));
        assert!(text.contains("Accel: rocm"));
        assert!(text.contains("24.0 GiB"));
        assert!(text.contains("calibrated (4.0 GiB base + 3.0 GiB/core)"));
        assert!(text.contains("Serial time     : 1m00s | Parallel work: 1h36m00s"));
        assert!(text.contains("Peak active     : 13.50c | Max useful cores: uncapped"));
        assert!(text.contains("Detected Flags: rocm"));
    }

    #[test]
    fn suggest_gates_max_cores_on_oom_rate_and_parallelism_cap() {
        let policy = PolicyConfig::default();

        // Low OOM rate (10% < 15%) with uncapped parallelism: must NOT emit a maxCores suggestion.
        let mut rare_oom = sample_profile("rare-oom", ScheduleMode::Parallel, 12, 10, 0.98);
        rare_oom.oom_rate = 0.10;
        rare_oom.last_oom_cores = Some(16);
        let rare_res = compute_suggestions(&[rare_oom], &policy, 0.50);
        assert!(rare_res.suggestions.is_empty());

        // Chronic OOM at 16c on a 32c-tested package -> portable percentage cap (25%), not absolute.
        let mut chronic_oom = sample_profile("chronic-oom", ScheduleMode::Parallel, 24, 6, 0.91);
        chronic_oom.oom_rate = 0.25;
        chronic_oom.max_tested_cores = Some(32);
        chronic_oom.last_oom_cores = Some(16);
        chronic_oom.last_oom_host_mem_bytes = Some(64 * GIB);
        let chronic_res = compute_suggestions(&[chronic_oom], &policy, 0.50);
        assert_eq!(chronic_res.suggestions.len(), 1);
        assert_eq!(
            chronic_res.suggestions[0].max_cores,
            Some(CoreSpec::Percent(25.0))
        );
        assert!(
            chronic_res.suggestions[0]
                .comment
                .contains("16c on 64.0 GiB host")
        );

        // Non-saturated package with empirical max_useful_cores < max_tested_cores emits absolute cap.
        let mut mid_scale = sample_profile("mid-scale", ScheduleMode::Parallel, 4, 4, 0.80);
        mid_scale.peak_active_cores = Some(4.5);
        mid_scale.max_useful_cores = Some(6);
        mid_scale.max_tested_cores = Some(16);
        let mid_res = compute_suggestions(&[mid_scale], &policy, 0.50);
        assert_eq!(mid_res.suggestions.len(), 1);
        assert_eq!(mid_res.suggestions[0].mode, None);
        assert_eq!(
            mid_res.suggestions[0].max_cores,
            Some(CoreSpec::Absolute(6))
        );
        assert!(mid_res.suggestions[0].comment.contains("max_useful 6c"));
    }

    #[test]
    fn inspect_history_surfaces_attribution_source_and_failure_classes() {
        use crate::types::{
            AttributionSource, DrvPath, FailureClass, ModeSource, OomAttributionSource,
            PressureBand, TelemetryCompleteness,
        };

        let make_sample =
            |version: &str,
             source: AttributionSource,
             succeeded: bool,
             failure_class: Option<FailureClass>| BuildSample {
                sample_id: Some(1),
                run_id: Some(1),
                drv_path: DrvPath::from(format!(
                    "/nix/store/0123456789abcdef0123456789abcdef-pkg-{version}.drv"
                )),
                pkg_key: PkgKey::from("pkg"),
                pname: "pkg".into(),
                version: version.into(),
                assigned_mode: ScheduleMode::Parallel,
                mode_source: ModeSource::Default,
                assigned_cores: 8,
                concurrent_jobs_max: 2,
                wall_sec: 12.0,
                phase_durations_json: "{}".into(),
                phase_timeline_json: None,
                detected_flags_json: "{}".into(),
                cpu_user_sec: Some(20.0),
                cpu_sys_sec: Some(1.0),
                build_phase_cpu_sec: Some(18.0),
                peak_active_cores: Some(4.2),
                peak_total_mem_bytes: Some(2 * GIB),
                cgroup_memory_peak_bytes: Some(2 * GIB),
                peak_swap_bytes: Some(0),
                peak_pids: Some(12),
                io_read_bytes: None,
                io_write_bytes: None,
                attribution_source: source,
                telemetry_completeness: TelemetryCompleteness::Full,
                oom_killed: false,
                oom_attribution_source: OomAttributionSource::None,
                preempted: false,
                exit_code: i32::from(!succeeded),
                succeeded,
                failure_class,
                failed_phase: (!succeeded).then(|| "buildPhase".into()),
                log_path: None,
                retry_count: 0,
                flaky_pass: false,
                pressure_band_at_start: PressureBand::Green,
                host_mem_total_bytes: Some(64 * GIB),
                host_threads: Some(16),
                started_ms: 1_700_000_000_000,
                finished_ms: 1_700_000_012_000,
                finished_at: 1_700_000_012,
            };

        let prof = sample_profile("pkg", ScheduleMode::Parallel, 4, 4, 0.80);
        let samples = vec![
            make_sample(
                "1.0",
                AttributionSource::CgroupV2,
                false,
                Some(FailureClass::DiskFull),
            ),
            make_sample(
                "1.1",
                AttributionSource::ProcSolo,
                false,
                Some(FailureClass::StorePathMissing),
            ),
            make_sample(
                "1.2",
                AttributionSource::LogOnly,
                false,
                Some(FailureClass::DeterministicCompile),
            ),
            make_sample("1.3", AttributionSource::CgroupV2, true, None),
            make_sample("1.4", AttributionSource::LogOnly, false, None),
        ];

        let text = format_inspect(&prof, &samples, &PolicyConfig::default(), true);
        let history_lines: Vec<&str> = text
            .lines()
            .skip_while(|l| *l != "Recent Samples:")
            .skip(1)
            .collect();
        assert_eq!(history_lines.len(), 6);
        assert!(history_lines[0].contains("SOURCE") && history_lines[0].contains("STATUS"));
        assert!(history_lines[1].contains("cgroup_v2") && history_lines[1].ends_with("DISK_FULL"));
        assert!(
            history_lines[2].contains("proc_solo")
                && history_lines[2].ends_with("STORE_PATH_MISSING")
        );
        assert!(
            history_lines[3].contains("log_only")
                && history_lines[3].ends_with("DETERMINISTIC_COMPILE")
        );
        assert!(history_lines[4].contains("cgroup_v2") && history_lines[4].ends_with("OK"));
        assert!(history_lines[5].contains("log_only") && history_lines[5].ends_with("FAIL"));
    }
}
