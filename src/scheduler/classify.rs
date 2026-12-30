use std::borrow::Cow;
use std::sync::LazyLock;

use regex::{Regex, RegexSet};

use crate::config::matcher::{PolicyMatcher, ResolvedNodePolicy};
use crate::config::policy::ConfigError;
use crate::control::sizer::{NominalCoresInput, nominal_cores_for_node};
use crate::dag::graph::DagNodeSpec;
use crate::profiler::aggregator::predict_admit_mem_bytes;
use crate::types::{
    Accelerator, BuildKind, BuildOutcome, BuildTiming, DetectedFlags, DrvMeta, FailureClass,
    FailureReport, HostCapabilities, ModeSource, OomAttributionSource, PkgKey, PkgProfile,
    ScheduleMode,
};

#[derive(Clone, Debug, PartialEq)]
pub struct ClassifiedNode {
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub accelerator: Accelerator,
    pub quiet_host: bool,
    pub build_kind: BuildKind,
    pub is_lightweight: bool,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub timing: BuildTiming,
    pub est_wall_sec: f64,
    pub max_retries: u8,
    pub nominal_cores: u16,
    pub predicted_mem_bytes: u64,
    pub is_mem_heavy: bool,
    pub matched_rule_index: Option<usize>,
    pub matched_rule: Option<String>,
}

/// Resolves per-build timing parameters from an empirical `PkgProfile` (when `sample_count > 0`)
/// or falls back to `build_kind.initial_timing()`.
///
/// When `auto_apply_profiles` is `false` (`--no-auto-profile`), empirical `max_useful_cores`
/// capping is reset to `build_kind.initial_profile().max_useful_cores`.
pub fn resolve_node_timing(
    build_kind: BuildKind,
    profile: Option<&PkgProfile>,
    auto_apply_profiles: bool,
) -> BuildTiming {
    let initial = build_kind.initial_timing();
    if let Some(prof) = profile
        && prof.sample_count > 0
        && prof.est_wall_sec_at(1) > 0.0
    {
        let mut timing = prof.timing();
        if !auto_apply_profiles {
            timing.max_useful_cores = initial.max_useful_cores;
        }
        timing
    } else {
        initial
    }
}

/// Picks the nominal core count used to evaluate `est_wall_sec` and host-relative `is_mem_heavy`
/// before runtime batch core allocation.
pub fn nominal_cores_for_policy(
    policy: &ResolvedNodePolicy,
    timing: &BuildTiming,
    green_budget: u16,
    solo_budget: u16,
    host_threads: u16,
) -> u16 {
    nominal_cores_for_node(NominalCoresInput {
        mode: policy.mode,
        is_lightweight: policy.is_lightweight,
        manual_min_cores: policy.manual_min_cores,
        manual_max_cores: policy.manual_max_cores,
        timing,
        green_budget,
        solo_budget,
        host_threads,
    })
}

/// Resolves orthogonal node policy via `PolicyMatcher::resolve`, builds per-node timing, and
/// evaluates host-relative memory heaviness via `predict_admit_mem_bytes` +
/// `HostCapabilities::is_mem_heavy` so `nix-pacer plan` and live admission agree on `[heavy]` badges.
pub fn classify_node(
    matcher: &PolicyMatcher,
    pkg_key: &PkgKey,
    meta: &DrvMeta,
    profile: Option<&PkgProfile>,
    caps: &HostCapabilities,
) -> Result<ClassifiedNode, ConfigError> {
    let threads = caps.host_threads.max(1);
    let resolved = matcher.resolve(pkg_key, meta, profile, threads)?;
    let accelerator = resolved.accelerator.unwrap_or(Accelerator::None);
    let timing = resolve_node_timing(resolved.build_kind, profile, matcher.auto_apply_profiles());
    let green_budget = matcher.budgets().resolved_green_cores(threads);
    let solo_budget = matcher.budgets().resolved_solo_cores(threads);
    let nominal_cores =
        nominal_cores_for_policy(&resolved, &timing, green_budget, solo_budget, threads);
    let est_wall_sec = timing.wall_sec_at(nominal_cores);
    let predicted_mem_bytes = predict_admit_mem_bytes(profile, resolved.build_kind, nominal_cores);
    let is_mem_heavy = caps.is_mem_heavy(predicted_mem_bytes, profile);

    Ok(ClassifiedNode {
        mode: resolved.mode,
        mode_source: resolved.mode_source,
        accelerator,
        quiet_host: resolved.quiet_host,
        build_kind: resolved.build_kind,
        is_lightweight: resolved.is_lightweight,
        manual_min_cores: resolved.manual_min_cores,
        manual_max_cores: resolved.manual_max_cores,
        timing,
        est_wall_sec,
        max_retries: resolved.max_retries,
        nominal_cores,
        predicted_mem_bytes,
        is_mem_heavy,
        matched_rule_index: resolved.matched_rule_index,
        matched_rule: resolved.matched_rule,
    })
}

pub fn classify_to_dag_spec(
    matcher: &PolicyMatcher,
    pkg_key: PkgKey,
    meta: &DrvMeta,
    profile: Option<&PkgProfile>,
    caps: &HostCapabilities,
    explicit_outputs: Vec<String>,
) -> Result<DagNodeSpec, ConfigError> {
    let classified = classify_node(matcher, &pkg_key, meta, profile, caps)?;
    let est_wall_sec = (classified.est_wall_sec.is_finite() && classified.est_wall_sec > 0.0)
        .then_some(classified.est_wall_sec);

    Ok(DagNodeSpec {
        drv_path: meta.drv_path.clone(),
        pkg_key,
        mode: classified.mode,
        mode_source: classified.mode_source,
        accelerator: classified.accelerator,
        quiet_host: classified.quiet_host,
        build_kind: classified.build_kind,
        is_lightweight: classified.is_lightweight,
        manual_min_cores: classified.manual_min_cores,
        manual_max_cores: classified.manual_max_cores,
        timing: classified.timing,
        max_retries: classified.max_retries,
        is_mem_heavy: classified.is_mem_heavy,
        matched_rule: classified.matched_rule,
        est_wall_sec,
        explicit_outputs,
    })
}

const FNV1A_64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_64_PRIME: u64 = 0x0000_0100_0000_01b3;
const TAIL_HASH_LINES: usize = 25;
const ACTIVE_PHASE_MAX_LINES: usize = 120;
const FALLBACK_TAIL_LINES: usize = 80;
const EXCERPT_MAX_BYTES: usize = 512;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FailureInput<'a> {
    pub exit_code: i32,
    pub failed_phase: Option<&'a str>,
    pub log_tail: &'a [String],
    pub is_fod: bool,
    /// Exact per-derivation OOM confirmation (`nix-build@<hash>` `memory.events` or kernel `task_memcg`).
    pub oom_killed_by_kernel_or_cgroup: bool,
    /// Ambiguous slice-wide OOM delta observed when per-derivation cgroup attribution is unavailable.
    /// Never allowed to override a clear Tier 2 deterministic compile error.
    pub shared_cgroup_oom_detected: bool,
    pub oom_attribution_source: OomAttributionSource,
    pub detected_flags: DetectedFlags,
}

impl<'a> FailureInput<'a> {
    pub fn from_outcome(outcome: &'a BuildOutcome, is_fod: bool) -> Self {
        let exact_cgroup_or_kernel = (outcome.oom_killed
            && matches!(
                outcome.oom_attribution_source,
                OomAttributionSource::CgroupMemoryEvents | OomAttributionSource::KernelTaskMemcg
            ))
            || outcome
                .cgroup_summary
                .as_ref()
                .is_some_and(|c| c.oom_kill_count > 0);

        Self {
            exit_code: outcome.exit_code,
            failed_phase: outcome.last_phase.as_deref(),
            log_tail: &outcome.log_tail,
            is_fod,
            oom_killed_by_kernel_or_cgroup: exact_cgroup_or_kernel,
            shared_cgroup_oom_detected: false,
            oom_attribution_source: outcome.oom_attribution_source,
            detected_flags: outcome.detected_flags.clone(),
        }
    }
}

// Signature patterns shared verbatim between a classifier set and `EXCERPT_HINT_SET`, so the
// excerpt keeps highlighting the line that drove the classification.
const DISK_FULL_PATTERNS: &[&str] = &[
    r"(?i)No space left on device",
    r"\bENOSPC\b",
    r"(?i)write error:\s*No space",
];

const STORE_PATH_MISSING_PATTERNS: &[&str] = &[
    r"don't know how to build these paths:",
    r"(?i)failed to obtain derivation of\b",
    r"(?i)path '/nix/store/[^']+\.drv' is not valid",
    r"opening file '/nix/store/[^']+\.drv': No such file or directory",
];

const LINK_AND_PATCH_PATTERNS: &[&str] = &[
    r"undefined reference to",
    r"ld\.lld: error: undefined symbol:",
    r"error: linking with",
    r"multiple definition of",
    r"was not declared in this scope",
    r"(?i)hash mismatch in fixed-output derivation",
    r"Hunk #\d+ FAILED",
];

const OOM_ALLOCATION_PATTERNS: &[&str] = &[
    r"memory allocation of \d+ bytes failed",
    r"JavaScript heap out of memory",
    r"Reached heap limit Allocation failed",
    r"Cannot allocate memory",
];

const FOD_CURL_NETWORK_PATTERN: &str = r"curl:\s*\((6|7|18|28|35|52|56|92)\)";

static DISK_FULL_SET: LazyLock<RegexSet> =
    LazyLock::new(|| RegexSet::new(DISK_FULL_PATTERNS).expect("valid DiskFull regexes"));

static STORE_PATH_MISSING_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new(STORE_PATH_MISSING_PATTERNS).expect("valid StorePathMissing regexes")
});

static DETERMINISTIC_COMPILE_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    let compiler_patterns: &[&str] = &[
        r"unrecognized command-line option",
        r"fatal error: .*: No such file or directory",
        r"error\[E0\d+\]:",
        r"nvcc fatal",
        r"CMake Error at",
        r"meson\.build:.*ERROR:",
        r"command not found",
        r"internal compiler error:",
    ];
    RegexSet::new([compiler_patterns, LINK_AND_PATCH_PATTERNS].concat())
        .expect("valid DeterministicCompile regexes")
});

static OOM_LOG_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    let kill_patterns: &[&str] = &[
        r"Killed signal terminated program",
        r"internal compiler error:\s*Killed",
        r"failed due to signal 9 \(Killed\)",
        r"unable to execute command:\s*Killed",
        r"\(signal: 9, SIGKILL",
        r"failed:\s*signal:\s*9\b",
        r"fatal runtime error: out of memory",
        r"\bOutOfMemoryError\b",
        r"\bstd::bad_alloc\b",
        r"cc1(?:plus)?: out of memory",
        r"LLVM ERROR: out of memory",
        r"nvcc.*Killed",
        r"hipcc.*Killed",
        r"ld.*memory exhausted",
        r"terminated with signal 9",
    ];
    RegexSet::new([kill_patterns, OOM_ALLOCATION_PATTERNS].concat()).expect("valid OOM log regexes")
});

static CHECK_FLAKY_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"FAILED tests/",
        r"(?i)\bctest\b.*(?:failed|error|timeout|tests failed)",
        r"\d+%\s+tests passed,\s+[1-9]\d*\s+tests failed out of",
        r"The following tests FAILED:",
        r"test result:\s*FAILED\.",
        r"error:\s*test failed,\s*to rerun pass",
        r"BrokenPipeError",
        r"xvfb-run",
        r"profileserver\.py",
        r"pgo training items timed out",
    ])
    .expect("valid check-phase flaky regexes")
});

static EAGAIN_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([r"Resource temporarily unavailable", r"\bEAGAIN\b"])
        .expect("valid EAGAIN regexes")
});

static FOD_CURL_NETWORK_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(FOD_CURL_NETWORK_PATTERN).expect("valid curl regex"));

static MAKE_RACE_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"jobserver",
        r"(?i)text file busy",
        r"cannot open output file.*No such file",
    ])
    .expect("valid parallel make race regexes")
});

static EXCERPT_HINT_SET: LazyLock<RegexSet> = LazyLock::new(|| {
    let case_insensitive = [
        DISK_FULL_PATTERNS,
        STORE_PATH_MISSING_PATTERNS,
        OOM_ALLOCATION_PATTERNS,
    ]
    .concat()
    .into_iter()
    .map(|pattern| format!("(?i){pattern}"));
    let verbatim = LINK_AND_PATCH_PATTERNS
        .iter()
        .copied()
        .chain([
            FOD_CURL_NETWORK_PATTERN,
            r"(?i)\b(fatal error|internal compiler error|error\[E0\d+\]|CMake Error|nvcc fatal)\b",
            r"(?i)(out of memory|OutOfMemoryError|memory exhausted|Killed signal terminated|std::bad_alloc|failed due to signal 9)",
            r"(FAILED tests/|BrokenPipeError|pgo training items timed out)",
            r"(?i)(^|\s)(error|fatal):",
        ])
        .map(str::to_owned);
    RegexSet::new(case_insensitive.chain(verbatim)).expect("valid excerpt hint regexes")
});

static ANSI_CSI_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]").expect("valid ANSI CSI regex"));
static ANSI_OSC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)").expect("valid ANSI OSC regex")
});
static ISO_TIMESTAMP_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")
        .expect("valid ISO timestamp regex")
});
static DMESG_TIMESTAMP_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[\s*\d+\.\d+\s*\]").expect("valid dmesg timestamp regex"));
static CLOCK_TIMESTAMP_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{2}:\d{2}:\d{2}(?:\.\d+)?\b").expect("valid clock regex"));
static PID_LABEL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bpid[=:\s]+\d+\b").expect("valid pid label regex"));
static PID_BRACKET_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\[\d{2,7}\]").expect("valid pid bracket regex"));
static BUILD_PATH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"/build/[^\s:'",;)\]]+"#).expect("valid build path regex"));
static TMP_PATH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"/tmp/[^\s:'",;)\]]+"#).expect("valid tmp path regex"));
static HEX_ADDR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"0[xX][0-9a-fA-F]{4,}").expect("valid hex address regex"));

pub fn is_check_or_profiling_phase(phase: Option<&str>) -> bool {
    let Some(p) = phase else {
        return false;
    };
    matches!(
        p,
        "checkPhase" | "installCheckPhase" | "pytestCheckPhase" | "profilingPhase"
    ) || p.ends_with("CheckPhase")
}

/// Slices `log_tail` down to the active/final phase so harmless earlier `configurePhase` probes
/// cannot false-positive when a later phase fails.
pub fn active_phase_tail(log_tail: &[String]) -> &[String] {
    if let Some(pos) = log_tail
        .iter()
        .rposition(|line| line.trim_start().starts_with("Running phase:"))
    {
        let tail = &log_tail[pos + 1..];
        let start = tail.len().saturating_sub(ACTIVE_PHASE_MAX_LINES);
        &tail[start..]
    } else {
        let start = log_tail.len().saturating_sub(FALLBACK_TAIL_LINES);
        &log_tail[start..]
    }
}

pub fn detect_parallel_make_race(log_tail: &[String]) -> bool {
    active_phase_tail(log_tail)
        .iter()
        .any(|line| MAKE_RACE_SET.is_match(line))
}

pub fn has_oom_log_signature(log_tail: &[String]) -> bool {
    log_tail.iter().any(|line| OOM_LOG_SET.is_match(line))
}

fn matches_deterministic_compile(phase_tail: &[String]) -> bool {
    phase_tail.iter().any(|line| {
        // Guard against parallel-make output races and GCC OOM (`internal compiler error: Killed`)
        // being misclassified as 0-retry deterministic compile failures.
        if MAKE_RACE_SET.is_match(line) || OOM_LOG_SET.is_match(line) {
            return false;
        }
        DETERMINISTIC_COMPILE_SET.is_match(line)
    })
}

/// Evaluates the failure classifier strictly top-to-bottom:
/// 1a. `DiskFull`
/// 1b. `StorePathMissing` (pre-build Nix error before any derivation phase starts)
/// 2. `DeterministicCompile` (non-check active phase tail, no direct per-drv OOM/SIGKILL signal)
/// 3. `OomOrResource` (exact per-drv OOM, OOM log/exit 137, or shared-cgroup OOM fallback)
/// 4. `TransientFlaky` (check/profiling failures, EAGAIN, FOD curl network errors, parallel make races)
/// 5. `Unknown`
pub fn classify_failure(input: &FailureInput<'_>) -> FailureClass {
    if input.log_tail.iter().any(|l| DISK_FULL_SET.is_match(l)) {
        return FailureClass::DiskFull;
    }

    // Gate on `failed_phase.is_none()` so Nix commands invoked inside `checkPhase`/`buildPhase`
    // test suites cannot false-positive as a vanished host store derivation. Strip ANSI escapes
    // because Nix's `internal-json` `HintFmt` preserves color codes inside quoted store paths.
    if input.failed_phase.is_none()
        && input
            .log_tail
            .iter()
            .any(|l| STORE_PATH_MISSING_SET.is_match(&strip_ansi(l)))
    {
        return FailureClass::StorePathMissing;
    }

    let phase_tail = active_phase_tail(input.log_tail);
    let oom_from_log = has_oom_log_signature(input.log_tail);
    let has_direct_oom_signal =
        input.oom_killed_by_kernel_or_cgroup || oom_from_log || input.exit_code == 137;

    if !is_check_or_profiling_phase(input.failed_phase)
        && !has_direct_oom_signal
        && matches_deterministic_compile(phase_tail)
    {
        return FailureClass::DeterministicCompile;
    }

    if has_direct_oom_signal || input.shared_cgroup_oom_detected {
        return FailureClass::OomOrResource;
    }

    if is_check_or_profiling_phase(input.failed_phase)
        || phase_tail.iter().any(|l| CHECK_FLAKY_SET.is_match(l))
        || phase_tail.iter().any(|l| EAGAIN_SET.is_match(l))
        || (input.is_fod && phase_tail.iter().any(|l| FOD_CURL_NETWORK_RE.is_match(l)))
        || input.detected_flags.parallel_make_race
        || detect_parallel_make_race(phase_tail)
    {
        return FailureClass::TransientFlaky;
    }

    FailureClass::Unknown
}

pub fn classify_failure_report(input: &FailureInput<'_>) -> FailureReport {
    let class = classify_failure(input);
    let oom_source = if class == FailureClass::OomOrResource {
        if input.oom_attribution_source != OomAttributionSource::None {
            input.oom_attribution_source
        } else if has_oom_log_signature(input.log_tail) || input.exit_code == 137 {
            OomAttributionSource::LogSignature
        } else if input.oom_killed_by_kernel_or_cgroup || input.shared_cgroup_oom_detected {
            OomAttributionSource::CgroupMemoryEvents
        } else {
            OomAttributionSource::None
        }
    } else {
        OomAttributionSource::None
    };

    FailureReport {
        class,
        exit_code: input.exit_code,
        failed_phase: input.failed_phase.map(str::to_owned),
        tail_hash: (!input.log_tail.is_empty()).then(|| normalized_tail_hash(input.log_tail)),
        excerpt: extract_error_excerpt(input.log_tail),
        oom_source,
        log_path: None,
    }
}

fn strip_ansi(line: &str) -> Cow<'_, str> {
    if !line.contains('\x1b') {
        return Cow::Borrowed(line);
    }
    let without_osc = ANSI_OSC_RE.replace_all(line, "");
    Cow::Owned(ANSI_CSI_RE.replace_all(&without_osc, "").into_owned())
}

fn sanitize_excerpt_line(line: &str) -> String {
    let stripped = strip_ansi(line);
    let mut cleaned = String::with_capacity(stripped.len());
    for ch in stripped.chars() {
        if ch == '\t' {
            cleaned.push(' ');
        } else if !ch.is_control() {
            cleaned.push(ch);
        }
    }
    cleaned.trim().to_owned()
}

/// Extracts a concise sanitized diagnostic excerpt from the active phase tail for SQLite and UI.
pub fn extract_error_excerpt(log_tail: &[String]) -> String {
    let sanitized: Vec<String> = active_phase_tail(log_tail)
        .iter()
        .map(|s| sanitize_excerpt_line(s))
        .filter(|s| !s.is_empty())
        .collect();
    if sanitized.is_empty() {
        return String::new();
    }

    let selected: &[String] = if let Some(idx) = sanitized
        .iter()
        .rposition(|line| EXCERPT_HINT_SET.is_match(line))
    {
        let start = idx.saturating_sub(1);
        let end = (idx + 2).min(sanitized.len());
        &sanitized[start..end]
    } else {
        let start = sanitized.len().saturating_sub(3);
        &sanitized[start..]
    };

    let joined = selected.join("\n");
    truncate_utf8(&joined, EXCERPT_MAX_BYTES)
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes.saturating_sub(3);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

/// Normalizes volatile tokens (timestamps, PIDs, `/build/...` and `/tmp/...` paths, hex addresses)
/// across the last 25 log lines and computes a deterministic 64-bit FNV-1a hex digest.
pub fn normalized_tail_hash(log_tail: &[String]) -> String {
    let start = log_tail.len().saturating_sub(TAIL_HASH_LINES);
    let mut hash = FNV1A_64_OFFSET_BASIS;

    for raw in &log_tail[start..] {
        let norm = normalize_log_line(raw);
        for byte in norm.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(FNV1A_64_PRIME);
        }
        hash ^= u64::from(b'\n');
        hash = hash.wrapping_mul(FNV1A_64_PRIME);
    }

    format!("{hash:016x}")
}

fn normalize_log_line(line: &str) -> String {
    let s = ANSI_OSC_RE.replace_all(line, "");
    let s = ANSI_CSI_RE.replace_all(&s, "");
    let s = ISO_TIMESTAMP_RE.replace_all(&s, "<TS>");
    let s = DMESG_TIMESTAMP_RE.replace_all(&s, "[<TS>]");
    let s = CLOCK_TIMESTAMP_RE.replace_all(&s, "<TS>");
    let s = PID_LABEL_RE.replace_all(&s, "pid=<PID>");
    let s = PID_BRACKET_RE.replace_all(&s, "[<PID>]");
    let s = BUILD_PATH_RE.replace_all(&s, "<BUILD>");
    let s = TMP_PATH_RE.replace_all(&s, "<TMP>");
    let s = HEX_ADDR_RE.replace_all(&s, "<HEX>");
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn tier1_disk_full_overrides_all_phases() {
        let log = lines(&[
            "Compiling foo v0.1.0",
            "error: failed to write output: No space left on device (os error 28)",
        ]);
        let input = FailureInput {
            exit_code: 1,
            failed_phase: Some("buildPhase"),
            log_tail: &log,
            ..Default::default()
        };
        assert_eq!(classify_failure(&input), FailureClass::DiskFull);

        let enospc = lines(&["tar: write failed: ENOSPC"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 2,
                failed_phase: Some("checkPhase"),
                log_tail: &enospc,
                ..Default::default()
            }),
            FailureClass::DiskFull
        );

        let write_err = lines(&["ld: write error: No space left"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                log_tail: &write_err,
                ..Default::default()
            }),
            FailureClass::DiskFull
        );
    }

    #[test]
    fn tier1b_store_path_missing_matches_only_when_no_phase_started() {
        let cases = [
            "error: don't know how to build these paths:",
            "error: failed to obtain derivation of '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv'",
            "error: path '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv' is not valid",
            "error: opening file '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv': No such file or directory",
            "error: path '\x1b[35;1m/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv\x1b[0m' is not valid",
            "error: opening file '\x1b[35;1m/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-libreoffice-26.8.3.1-wrapped.drv\x1b[0m': No such file or directory",
        ];

        for msg in cases {
            let log = lines(&[msg]);
            let report = classify_failure_report(&FailureInput {
                exit_code: 1,
                failed_phase: None,
                log_tail: &log,
                ..Default::default()
            });
            assert_eq!(
                report.class,
                FailureClass::StorePathMissing,
                "expected StorePathMissing for pre-build msg={msg}"
            );
            let plain_msg = strip_ansi(msg);
            assert!(
                report.excerpt.contains(plain_msg.as_ref()),
                "expected excerpt to retain StorePathMissing diagnostic line: {:?}",
                report.excerpt
            );

            // Must NOT trigger inside `checkPhase` or `buildPhase` (e.g. Nix test suites).
            assert_eq!(
                classify_failure(&FailureInput {
                    exit_code: 1,
                    failed_phase: Some("checkPhase"),
                    log_tail: &log,
                    ..Default::default()
                }),
                FailureClass::TransientFlaky
            );
            assert_eq!(
                classify_failure(&FailureInput {
                    exit_code: 1,
                    failed_phase: Some("buildPhase"),
                    log_tail: &log,
                    ..Default::default()
                }),
                FailureClass::Unknown
            );
        }

        // DiskFull still takes precedence over StorePathMissing.
        let both = lines(&[
            "error: failed to obtain derivation of '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo.drv'",
            "No space left on device",
        ]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: None,
                log_tail: &both,
                ..Default::default()
            }),
            FailureClass::DiskFull
        );
    }

    #[test]
    fn tier2_deterministic_compile_errors_in_non_check_phases() {
        let cases = [
            (
                "configurePhase",
                "gcc: error: unrecognized command-line option '-fbad'",
            ),
            (
                "buildPhase",
                "src/foo.c:12:10: fatal error: missing.h: No such file or directory",
            ),
            (
                "buildPhase",
                "/usr/bin/ld: main.o: undefined reference to `foo_init'",
            ),
            ("buildPhase", "ld.lld: error: undefined symbol: foo::bar()"),
            (
                "buildPhase",
                "error: linking with `cc` failed: exit status: 1",
            ),
            ("buildPhase", "ld: multiple definition of `bar'"),
            ("buildPhase", "error[E0308]: mismatched types"),
            (
                "buildPhase",
                "nvcc fatal   : Unsupported gpu architecture 'compute_99'",
            ),
            (
                "configurePhase",
                "CMake Error at CMakeLists.txt:42 (find_package):",
            ),
            (
                "configurePhase",
                "meson.build:19:0: ERROR: Dependency \"gtk4\" not found",
            ),
            ("unpackPhase", "bash: line 1: autoreconf: command not found"),
            (
                "buildPhase",
                "foo.cpp:88:5: error: 'baz' was not declared in this scope",
            ),
            (
                "buildPhase",
                "foo.c:40:1: internal compiler error: in emit_move_insn",
            ),
            (
                "buildPhase",
                "error: hash mismatch in fixed-output derivation '/nix/store/aaa-src.drv':",
            ),
            (
                "patchPhase",
                "1 out of 2 hunks FAILED -- Hunk #2 FAILED at 88.",
            ),
        ];

        for (phase, msg) in cases {
            let log = lines(&[msg]);
            let class = classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some(phase),
                log_tail: &log,
                ..Default::default()
            });
            assert_eq!(
                class,
                FailureClass::DeterministicCompile,
                "expected DeterministicCompile for phase={phase}, msg={msg}"
            );
        }
    }

    #[test]
    fn configure_probe_noise_is_isolated_from_later_phase_failures() {
        let log = lines(&[
            "Running phase: configurePhase",
            "gcc: error: unrecognized command-line option '-Wno-maybe-uninitialized'",
            "conftest.c:1:10: fatal error: optional_extra.h: No such file or directory",
            "checking for ctest... /nix/store/xyz-cmake/bin/ctest",
            "bash: doxygen: command not found",
            "Running phase: buildPhase",
            "[ 42%] Building CXX object src/engine.o",
            "ninja: build stopped: subcommand failed.",
        ]);
        let class = classify_failure(&FailureInput {
            exit_code: 1,
            failed_phase: Some("buildPhase"),
            log_tail: &log,
            ..Default::default()
        });
        assert_eq!(class, FailureClass::Unknown);
    }

    #[test]
    fn shared_cgroup_oom_never_overrides_clear_tier2_compile_error() {
        let log = lines(&[
            "   Compiling nix-pacer v0.1.0",
            "error[E0425]: cannot find value `missing_ident` in this scope",
            "error: could not compile `nix-pacer`",
        ]);
        let input = FailureInput {
            exit_code: 101,
            failed_phase: Some("buildPhase"),
            log_tail: &log,
            oom_killed_by_kernel_or_cgroup: false,
            shared_cgroup_oom_detected: true,
            ..Default::default()
        };
        assert_eq!(classify_failure(&input), FailureClass::DeterministicCompile);

        let opaque_log = lines(&["make: *** [Makefile:42: all] Error 2"]);
        let opaque_input = FailureInput {
            exit_code: 2,
            failed_phase: Some("buildPhase"),
            log_tail: &opaque_log,
            oom_killed_by_kernel_or_cgroup: false,
            shared_cgroup_oom_detected: true,
            ..Default::default()
        };
        assert_eq!(classify_failure(&opaque_input), FailureClass::OomOrResource);
    }

    #[test]
    fn tier3_oom_and_sigkill_signatures_including_gcc_ice_killed_nix_clang_cargo_rust() {
        let log_cases = [
            "g++: fatal error: Killed signal terminated program cc1plus",
            "g++: internal compiler error: Killed (program cc1plus)",
            "error: builder for '/nix/store/abc-foo.drv' failed due to signal 9 (Killed)",
            "clang-19: error: unable to execute command: Killed",
            "error: could not compile `rustc_middle` (lib)\nCaused by:\n  process didn't exit successfully: `rustc ...` (signal: 9, SIGKILL: kill)",
            "memory allocation of 4294967296 bytes failed",
            "fatal runtime error: out of memory",
            "FATAL ERROR: Ineffective mark-compacts near heap limit Allocation failed - JavaScript heap out of memory",
            "FATAL ERROR: Reached heap limit Allocation failed - JavaScript heap out of memory",
            "Exception in thread \"main\" java.lang.OutOfMemoryError: Java heap space",
            "error: linking with `cc` failed: signal: 9 (SIGKILL)",
            "terminate called after throwing an instance of 'std::bad_alloc'",
            "cc1plus: out of memory allocating 65536 bytes",
            "LLVM ERROR: out of memory",
            "mmap failed: Cannot allocate memory",
            "nvcc warning: ... nvcc terminated: Killed",
            "hipcc: error: hipcc terminated: Killed",
            "ld: final link failed: memory exhausted",
        ];
        for msg in log_cases {
            let log = lines(&[msg]);
            assert_eq!(
                classify_failure(&FailureInput {
                    exit_code: 1,
                    failed_phase: Some("buildPhase"),
                    log_tail: &log,
                    ..Default::default()
                }),
                FailureClass::OomOrResource,
                "expected OomOrResource for msg={msg}"
            );
        }

        // Exact per-derivation kernel task_memcg OOM overrides cascading compile stderr.
        let cascading = lines(&["nvcc fatal : Compiler killed"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some("buildPhase"),
                log_tail: &cascading,
                oom_killed_by_kernel_or_cgroup: true,
                oom_attribution_source: OomAttributionSource::KernelTaskMemcg,
                ..Default::default()
            }),
            FailureClass::OomOrResource
        );

        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 137,
                failed_phase: Some("buildPhase"),
                log_tail: &[],
                ..Default::default()
            }),
            FailureClass::OomOrResource
        );
    }

    #[test]
    fn tier4_transient_flaky_check_fod_eagain_and_make_races() {
        let check_log = lines(&["FAILED tests/test_async.py::test_timeout - BrokenPipeError"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some("pytestCheckPhase"),
                log_tail: &check_log,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );

        let pgo_log = lines(&["xvfb-run: profileserver.py: pgo training items timed out"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some("profilingPhase"),
                log_tail: &pgo_log,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );

        // Mentioning `ctest` or `cargo test` in build output must NOT false-positive as flaky.
        let benign_build = lines(&[
            "Installing /nix/store/abc/bin/ctest",
            "note: run `cargo test` to verify docs",
            "exited with unexpected status 1",
        ]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some("buildPhase"),
                log_tail: &benign_build,
                ..Default::default()
            }),
            FailureClass::Unknown
        );

        // Actual ctest / cargo test failure lines match even when failed_phase is None.
        let ctest_fail = lines(&["98% tests passed, 2 tests failed out of 100"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 8,
                log_tail: &ctest_fail,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );
        let cargo_fail = lines(&["test result: FAILED. 12 passed; 1 failed; 0 ignored"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 101,
                log_tail: &cargo_fail,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );

        let eagain = lines(&["fork: retry: Resource temporarily unavailable"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 1,
                failed_phase: Some("buildPhase"),
                log_tail: &eagain,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );

        // Expanded transient FOD curl codes (6, 7, 18, 28, 35, 52, 56, 92).
        for code in [6, 7, 18, 28, 35, 52, 56, 92] {
            let curl_err = lines(&[&format!("curl: ({code}) transient transport error")]);
            assert_eq!(
                classify_failure(&FailureInput {
                    exit_code: code,
                    is_fod: true,
                    log_tail: &curl_err,
                    ..Default::default()
                }),
                FailureClass::TransientFlaky,
                "expected TransientFlaky for FOD curl code {code}"
            );
            assert_eq!(
                classify_failure(&FailureInput {
                    exit_code: code,
                    is_fod: false,
                    failed_phase: Some("buildPhase"),
                    log_tail: &curl_err,
                    ..Default::default()
                }),
                FailureClass::Unknown
            );
        }

        // Parallel make race must NOT be swallowed by Tier 2 missing-header regex.
        let make_race = lines(&[
            "gcc: fatal error: cannot open output file obj/foo.o: No such file or directory",
        ]);
        assert!(detect_parallel_make_race(&make_race));
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 2,
                failed_phase: Some("buildPhase"),
                log_tail: &make_race,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );

        let jobserver = lines(&["make[2]: warning: jobserver unavailable: using -j1"]);
        assert_eq!(
            classify_failure(&FailureInput {
                exit_code: 2,
                failed_phase: Some("buildPhase"),
                log_tail: &jobserver,
                ..Default::default()
            }),
            FailureClass::TransientFlaky
        );
    }

    #[test]
    fn tier5_unknown_fallback() {
        let log = lines(&["mystery script exited unexpectedly with status 42"]);
        let report = classify_failure_report(&FailureInput {
            exit_code: 42,
            failed_phase: Some("buildPhase"),
            log_tail: &log,
            ..Default::default()
        });
        assert_eq!(report.class, FailureClass::Unknown);
        assert!(report.tail_hash.is_some());
        assert!(report.excerpt.contains("mystery script"));
    }

    #[test]
    fn normalized_tail_hash_is_stable_across_volatile_tokens_and_distinguishes_errors() {
        let run1 = lines(&[
            "2026-12-25T10:01:02.123Z [12345] compiling /build/nix-build-foo.drv-0/src/a.c at 0x7fff1234abcd",
            "[  412.881012] worker pid=9821 failed writing /tmp/ccAb12Cd.o (addr 0xdeadbeef)",
            "10:01:03 unexpected failure in custom generator",
        ]);
        let run2 = lines(&[
            "2026-12-25T14:55:19.999Z [67890] compiling /build/nix-build-foo.drv-1/src/a.c at 0x55aa00001122",
            "[  901.004210] worker pid=44102 failed writing /tmp/ccXy98Zw.o (addr 0xcafebabe)",
            "14:55:20 unexpected failure in custom generator",
        ]);
        let different = lines(&[
            "2026-12-25T14:55:19.999Z [67890] compiling /build/nix-build-foo.drv-1/src/a.c at 0x55aa00001122",
            "14:55:20 completely different generator crash",
        ]);

        let h1 = normalized_tail_hash(&run1);
        let h2 = normalized_tail_hash(&run2);
        let h3 = normalized_tail_hash(&different);

        assert_eq!(h1.len(), 16);
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);

        let mut long_a: Vec<String> = (0..10).map(|i| format!("early noise A {i}")).collect();
        let mut long_b: Vec<String> = (0..10)
            .map(|i| format!("different prelude B {i}"))
            .collect();
        for i in 0..25 {
            let shared = format!("shared tail line {i}");
            long_a.push(shared.clone());
            long_b.push(shared);
        }
        assert_eq!(normalized_tail_hash(&long_a), normalized_tail_hash(&long_b));
    }

    #[test]
    fn extract_error_excerpt_strips_ansi_and_control_chars_and_truncates_safely() {
        let log = lines(&[
            "line 1",
            "\x1b[1;31merror[E0308]\x1b[0m: mismatched types\x07\r",
            "\x1b]0;title\x07\texpected u32, found String\x1b[2J",
            "trailing noise",
        ]);
        let excerpt = extract_error_excerpt(&log);
        assert!(excerpt.contains("error[E0308]: mismatched types"));
        assert!(excerpt.contains("expected u32, found String"));
        assert!(!excerpt.contains('\x1b'));
        assert!(!excerpt.contains('\x07'));
        assert!(!excerpt.contains('\r'));

        let huge = vec!["é".repeat(400)];
        let truncated = extract_error_excerpt(&huge);
        assert!(truncated.len() <= EXCERPT_MAX_BYTES);
        assert!(truncated.ends_with("..."));
    }

    fn test_meta(pname: &str) -> DrvMeta {
        use crate::types::DrvPath;
        use std::collections::BTreeMap;

        DrvMeta {
            drv_path: DrvPath::from(format!(
                "/nix/store/0123456789abcdef0123456789abcdef-{pname}-1.0.drv"
            )),
            name: format!("{pname}-1.0"),
            pname: pname.to_owned(),
            version: "1.0".to_owned(),
            system: "x86_64-linux".to_owned(),
            builder: "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-bash-5.2/bin/bash".to_owned(),
            builder_args: vec![
                "-e".to_owned(),
                "/nix/store/dddddddddddddddddddddddddddddddd-default-builder.sh".to_owned(),
            ],
            outputs: BTreeMap::new(),
            input_drvs: BTreeMap::new(),
            input_srcs: Vec::new(),
            env: BTreeMap::new(),
            is_fod: false,
            required_system_features: Vec::new(),
            accelerator: Accelerator::None,
            has_pgo_markers: false,
        }
    }

    fn test_caps(threads: u16, mem_gib: u64) -> HostCapabilities {
        use crate::types::GIB;

        HostCapabilities {
            host_threads: threads,
            mem_total_bytes: mem_gib * GIB,
            ..Default::default()
        }
    }

    fn test_profile(
        pkg_key: &str,
        observed_mode: Option<ScheduleMode>,
        sample_count: u32,
        confidence: f64,
        peak_commit_bytes: Option<u64>,
    ) -> PkgProfile {
        PkgProfile {
            pkg_key: PkgKey::from(pkg_key),
            sample_count,
            serial_sec: 24.0,
            parallel_work_sec: 96.0,
            peak_active_cores: None,
            max_useful_cores: None,
            peak_commit_bytes,
            p95_peak_swap_bytes: None,
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: None,
            is_calibrated: false,
            max_tested_cores: None,
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode,
            observed_pgo: observed_mode == Some(ScheduleMode::Exclusive),
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: sample_count,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence,
            builds_since_mode_change: 0,
            updated_at: 1_700_000_000,
        }
    }

    #[test]
    fn classify_node_covers_all_modes_pgo_quiet_host_and_accelerators() {
        use crate::config::policy::{PolicyConfig, PolicyRule, RuleMatch};
        use crate::types::CoreSpec;

        let cfg = PolicyConfig {
            rules: vec![
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("firefox-quiet-off".into()),
                        ..Default::default()
                    },
                    quiet_host: Some(false),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("chromium".into()),
                        ..Default::default()
                    },
                    mode: Some(ScheduleMode::Exclusive),
                    quiet_host: Some(false),
                    max_retries: Some(1),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("pinned-parallel".into()),
                        ..Default::default()
                    },
                    mode: Some(ScheduleMode::Parallel),
                    max_cores: Some(CoreSpec::Percent(50.0)),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let matcher = PolicyMatcher::new(&cfg).unwrap();
        let caps_128g = test_caps(32, 128);

        // Fetch (FOD auto-detection).
        let mut fod = test_meta("source-tarball");
        fod.is_fod = true;
        let fod_cls = classify_node(
            &matcher,
            &PkgKey::from("fod:source-tarball"),
            &fod,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(fod_cls.mode, ScheduleMode::Fetch);
        assert_eq!(fod_cls.mode_source, ModeSource::Heuristic);
        assert_eq!(fod_cls.build_kind, BuildKind::Fetch);
        assert!(!fod_cls.is_lightweight);
        assert_eq!(fod_cls.nominal_cores, 1);
        assert_eq!(fod_cls.est_wall_sec, 10.0);
        assert!(!fod_cls.quiet_host);
        assert!(!fod_cls.is_mem_heavy);

        // Serial (empirical n>=3, conf>=0.70).
        let serial_prof = test_profile("old-make", Some(ScheduleMode::Serial), 3, 0.70, None);
        let serial_cls = classify_node(
            &matcher,
            &PkgKey::from("old-make"),
            &test_meta("old-make"),
            Some(&serial_prof),
            &caps_128g,
        )
        .unwrap();
        assert_eq!(serial_cls.mode, ScheduleMode::Serial);
        assert_eq!(serial_cls.mode_source, ModeSource::Empirical);
        assert_eq!(serial_cls.build_kind, BuildKind::SingleCore);
        assert_eq!(serial_cls.nominal_cores, 1);
        assert_eq!(serial_cls.manual_min_cores, None);
        assert_eq!(serial_cls.manual_max_cores, None);

        // Parallel default + CUDA compiler & ROCm accelerators.
        let mut cuda_meta = test_meta("torch");
        cuda_meta.accelerator = Accelerator::Cuda;
        cuda_meta.input_drvs.insert(
            crate::types::DrvPath::from(
                "/nix/store/0123456789abcdef0123456789abcdef-cuda_nvcc-12.8.drv",
            ),
            vec!["out".into()],
        );
        let cuda_cls = classify_node(
            &matcher,
            &PkgKey::from("python3-torch+cuda"),
            &cuda_meta,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(cuda_cls.mode, ScheduleMode::Parallel);
        assert_eq!(cuda_cls.mode_source, ModeSource::Default);
        assert_eq!(cuda_cls.accelerator, Accelerator::Cuda);
        assert_eq!(cuda_cls.build_kind, BuildKind::Cuda);
        assert_eq!(cuda_cls.nominal_cores, 7);
        assert!(cuda_cls.is_mem_heavy);

        // CUDA runtime-only wrapper (no cuda_nvcc) keeps Accelerator::Cuda but uses Standard profile.
        let mut cuda_runtime_only = test_meta("onnxruntime-py");
        cuda_runtime_only.input_drvs.insert(
            crate::types::DrvPath::from(
                "/nix/store/11111111111111111111111111111111-cuda_cudart-12.8.drv",
            ),
            vec!["out".into()],
        );
        let runtime_cls = classify_node(
            &matcher,
            &PkgKey::from("python3-onnxruntime+cuda"),
            &cuda_runtime_only,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(runtime_cls.accelerator, Accelerator::Cuda);
        assert_eq!(runtime_cls.build_kind, BuildKind::Standard);
        assert!(!runtime_cls.is_mem_heavy);

        let mut rocm_meta = test_meta("llama-cpp");
        rocm_meta.accelerator = Accelerator::Rocm;
        let rocm_cls = classify_node(
            &matcher,
            &PkgKey::from("llama-cpp+rocm"),
            &rocm_meta,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(rocm_cls.mode, ScheduleMode::Parallel);
        assert_eq!(rocm_cls.accelerator, Accelerator::Rocm);
        assert_eq!(rocm_cls.build_kind, BuildKind::Rocm);
        assert!(rocm_cls.is_mem_heavy);

        // Flaky empirical safety upgrade applies at n == 1, even with low confidence.
        let flaky_prof = test_profile("racy-tests", Some(ScheduleMode::Flaky), 1, 0.33, None);
        let flaky_cls = classify_node(
            &matcher,
            &PkgKey::from("racy-tests"),
            &test_meta("racy-tests"),
            Some(&flaky_prof),
            &caps_128g,
        )
        .unwrap();
        assert_eq!(flaky_cls.mode, ScheduleMode::Flaky);
        assert_eq!(flaky_cls.mode_source, ModeSource::Empirical);
        assert_eq!(flaky_cls.manual_max_cores, None);

        // Manual override beats empirical safety upgrade.
        let pinned_flaky =
            test_profile("pinned-parallel", Some(ScheduleMode::Flaky), 5, 0.90, None);
        let pinned_cls = classify_node(
            &matcher,
            &PkgKey::from("pinned-parallel"),
            &test_meta("pinned-parallel"),
            Some(&pinned_flaky),
            &caps_128g,
        )
        .unwrap();
        assert_eq!(pinned_cls.mode, ScheduleMode::Parallel);
        assert_eq!(pinned_cls.mode_source, ModeSource::Manual);
        assert_eq!(pinned_cls.manual_max_cores, Some(16));
        assert_eq!(
            pinned_cls.matched_rule.as_deref(),
            Some("pkgKey:pinned-parallel")
        );

        // PGO default sets Exclusive + quiet_host = true.
        let mut pgo_meta = test_meta("firefox-unwrapped");
        pgo_meta.has_pgo_markers = true;
        let pgo_cls = classify_node(
            &matcher,
            &PkgKey::from("firefox-unwrapped"),
            &pgo_meta,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(pgo_cls.mode, ScheduleMode::Exclusive);
        assert_eq!(pgo_cls.mode_source, ModeSource::Heuristic);
        assert!(pgo_cls.quiet_host);
        assert_eq!(pgo_cls.build_kind, BuildKind::ExclusivePgo);
        assert!(pgo_cls.is_mem_heavy);

        // PGO opt-out of quiet_host preserves Exclusive mode without waiting on quietGate.
        let mut pgo_opt_out = test_meta("firefox-quiet-off");
        pgo_opt_out.has_pgo_markers = true;
        let opt_out_cls = classify_node(
            &matcher,
            &PkgKey::from("firefox-quiet-off"),
            &pgo_opt_out,
            None,
            &caps_128g,
        )
        .unwrap();
        assert_eq!(opt_out_cls.mode, ScheduleMode::Exclusive);
        assert!(!opt_out_cls.quiet_host);

        // Manual non-PGO Exclusive (`chromium`) defaults quiet_host = false and honors max_retries.
        let chrom_spec = classify_to_dag_spec(
            &matcher,
            PkgKey::from("chromium"),
            &test_meta("chromium"),
            None,
            &caps_128g,
            vec!["out".into()],
        )
        .unwrap();
        assert_eq!(chrom_spec.mode, ScheduleMode::Exclusive);
        assert_eq!(chrom_spec.mode_source, ModeSource::Manual);
        assert!(!chrom_spec.quiet_host);
        assert_eq!(chrom_spec.max_retries, 1);
        assert_eq!(chrom_spec.explicit_outputs, vec!["out"]);
        assert_eq!(chrom_spec.matched_rule.as_deref(), Some("pkgKey:chromium"));
    }

    #[test]
    fn timing_respects_auto_apply_profiles_and_nominal_core_clamping() {
        use crate::config::policy::PolicyConfig;

        let caps_32t = test_caps(32, 128);
        let mut prof = test_profile("capped-pkg", Some(ScheduleMode::Parallel), 4, 0.80, None);
        prof.serial_sec = 20.0;
        prof.parallel_work_sec = 80.0;
        prof.max_useful_cores = Some(3);

        // With auto_apply_profiles = true: empirical max_useful_cores = Some(3) applies.
        let auto_matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();
        let auto_cls = classify_node(
            &auto_matcher,
            &PkgKey::from("capped-pkg"),
            &test_meta("capped-pkg"),
            Some(&prof),
            &caps_32t,
        )
        .unwrap();
        assert_eq!(auto_cls.timing.max_useful_cores, Some(3));
        assert_eq!(auto_cls.nominal_cores, 3);
        assert!((auto_cls.est_wall_sec - (20.0 + 80.0 / 3.0)).abs() < 1e-9);

        // With auto_apply_profiles = false (--no-auto-profile): empirical max_useful_cores is
        // reset to build_kind.initial_profile().max_useful_cores (None for Standard).
        let no_auto_cfg = PolicyConfig {
            auto_apply_profiles: false,
            ..Default::default()
        };
        let no_auto_matcher = PolicyMatcher::new(&no_auto_cfg).unwrap();
        let no_auto_cls = classify_node(
            &no_auto_matcher,
            &PkgKey::from("capped-pkg"),
            &test_meta("capped-pkg"),
            Some(&prof),
            &caps_32t,
        )
        .unwrap();
        assert_eq!(no_auto_cls.timing.max_useful_cores, None);
        assert_eq!(no_auto_cls.nominal_cores, 7);
        assert!((no_auto_cls.est_wall_sec - (20.0 + 80.0 / 7.0)).abs() < 1e-9);

        // Lightweight derivation uses 1 nominal core and 1.0s cold est_wall_sec.
        let mut lw = test_meta("etc-hosts");
        lw.env.insert("preferLocalBuild".into(), "1".into());
        lw.env.insert("allowSubstitutes".into(), String::new());
        let lw_cls = classify_node(
            &auto_matcher,
            &PkgKey::from("etc-hosts"),
            &lw,
            None,
            &caps_32t,
        )
        .unwrap();
        assert_eq!(lw_cls.build_kind, BuildKind::Lightweight);
        assert!(lw_cls.is_lightweight);
        assert_eq!(lw_cls.nominal_cores, 1);
        assert_eq!(lw_cls.est_wall_sec, 1.0);
    }

    #[test]
    fn is_mem_heavy_scales_dynamically_across_8g_128g_and_256g_hosts() {
        use crate::config::policy::PolicyConfig;
        use crate::types::GIB;

        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();
        let host_8g = test_caps(4, 8); // heavy threshold = 2.0 GiB
        let host_128g = test_caps(32, 128); // heavy threshold = 16.0 GiB
        let host_256g = test_caps(32, 256); // heavy threshold = 32.0 GiB

        let meta = test_meta("llvm");
        let key = PkgKey::from("llvm");

        // Empirical 20 GiB RSS build: heavy on 8 GiB & 128 GiB, NOT heavy on 256 GiB.
        let mut prof_20g = test_profile(
            "llvm",
            Some(ScheduleMode::Parallel),
            4,
            0.80,
            Some(20 * GIB),
        );
        prof_20g.is_oversubscriber = true;
        assert!(
            classify_node(&matcher, &key, &meta, Some(&prof_20g), &host_8g)
                .unwrap()
                .is_mem_heavy
        );
        assert!(
            classify_node(&matcher, &key, &meta, Some(&prof_20g), &host_128g)
                .unwrap()
                .is_mem_heavy
        );
        assert!(
            !classify_node(&matcher, &key, &meta, Some(&prof_20g), &host_256g)
                .unwrap()
                .is_mem_heavy
        );

        // Empirical 3 GiB build: heavy on 8 GiB VM, NOT heavy on 128 GiB or 256 GiB.
        let mut prof_3g = test_profile(
            "mid-pkg",
            Some(ScheduleMode::Parallel),
            4,
            0.80,
            Some(3 * GIB),
        );
        prof_3g.is_oversubscriber = true;
        assert!(
            classify_node(
                &matcher,
                &PkgKey::from("mid-pkg"),
                &test_meta("mid-pkg"),
                Some(&prof_3g),
                &host_8g,
            )
            .unwrap()
            .is_mem_heavy
        );
        assert!(
            !classify_node(
                &matcher,
                &PkgKey::from("mid-pkg"),
                &test_meta("mid-pkg"),
                Some(&prof_3g),
                &host_128g,
            )
            .unwrap()
            .is_mem_heavy
        );
        assert!(
            !classify_node(
                &matcher,
                &PkgKey::from("mid-pkg"),
                &test_meta("mid-pkg"),
                Some(&prof_3g),
                &host_256g,
            )
            .unwrap()
            .is_mem_heavy
        );

        // Cold-start CUDA compiler build (`4 GiB + 2253 MiB/c`):
        //   8 GiB (4T, nominal 2c -> 8.4 GiB >= 2.0 GiB): heavy
        //   128 GiB (32T, nominal 7c -> 19.4 GiB >= 16.0 GiB): heavy
        //   256 GiB (32T, nominal 7c -> 19.4 GiB < 32.0 GiB): not heavy
        let mut cuda_meta = test_meta("torch");
        cuda_meta.accelerator = Accelerator::Cuda;
        cuda_meta.input_drvs.insert(
            crate::types::DrvPath::from(
                "/nix/store/0123456789abcdef0123456789abcdef-cuda_nvcc-12.8.drv",
            ),
            vec!["out".into()],
        );
        let cuda_key = PkgKey::from("python3-torch+cuda");
        assert!(
            classify_node(&matcher, &cuda_key, &cuda_meta, None, &host_8g)
                .unwrap()
                .is_mem_heavy
        );
        assert!(
            classify_node(&matcher, &cuda_key, &cuda_meta, None, &host_128g)
                .unwrap()
                .is_mem_heavy
        );
        assert!(
            !classify_node(&matcher, &cuda_key, &cuda_meta, None, &host_256g)
                .unwrap()
                .is_mem_heavy
        );

        // Historical OOM rate >= 0.15 forces `is_mem_heavy` even on 256 GiB.
        let mut oom_prof = test_profile(
            "spiky",
            Some(ScheduleMode::Parallel),
            4,
            0.80,
            Some(8 * GIB),
        );
        oom_prof.oom_rate = 0.25;
        assert!(
            classify_node(
                &matcher,
                &PkgKey::from("spiky"),
                &test_meta("spiky"),
                Some(&oom_prof),
                &host_256g,
            )
            .unwrap()
            .is_mem_heavy
        );

        // Borderline empirical package (14.5 GiB raw peak at 7c, n=4 -> 1.15x admission margin =
        // 16.675 GiB >= 16.0 GiB on 128 GiB host) uses `predict_admit_mem_bytes` directly so
        // `nix-pacer plan` and live admission agree on `is_mem_heavy`.
        let mut borderline = test_profile(
            "borderline",
            Some(ScheduleMode::Parallel),
            4,
            0.80,
            Some(14 * GIB + 512 * crate::types::MIB),
        );
        borderline.single_point_ref_cores = Some(7);
        let borderline_cls = classify_node(
            &matcher,
            &PkgKey::from("borderline"),
            &test_meta("borderline"),
            Some(&borderline),
            &host_128g,
        )
        .unwrap();
        assert_eq!(
            borderline_cls.predicted_mem_bytes,
            predict_admit_mem_bytes(
                Some(&borderline),
                borderline_cls.build_kind,
                borderline_cls.nominal_cores,
            )
        );
        assert!(borderline_cls.is_mem_heavy);

        // Exclusive PGO evaluates at `solo_budget` (64c on 64T/256G -> 102 GiB >= 32 GiB heavy
        // threshold; previously at min_par=10c it would predict 21 GiB and miss `[heavy]`!).
        let host_64t_256g = test_caps(64, 256);
        let mut pgo_meta = test_meta("firefox-unwrapped");
        pgo_meta.has_pgo_markers = true;
        let pgo_cls = classify_node(
            &matcher,
            &PkgKey::from("firefox-unwrapped"),
            &pgo_meta,
            None,
            &host_64t_256g,
        )
        .unwrap();
        assert_eq!(pgo_cls.nominal_cores, 64);
        assert!(pgo_cls.is_mem_heavy);

        // Flaky build caps nominal cores at `safe_retry_cap(host_threads)` (8c on 64T, < min_par=10c).
        let flaky_prof = test_profile(
            "flaky-pkg",
            Some(ScheduleMode::Flaky),
            4,
            0.85,
            Some(2 * GIB),
        );
        let flaky_cls = classify_node(
            &matcher,
            &PkgKey::from("flaky-pkg"),
            &test_meta("flaky-pkg"),
            Some(&flaky_prof),
            &host_64t_256g,
        )
        .unwrap();
        assert_eq!(flaky_cls.nominal_cores, 8);
    }
}
