use std::collections::{BTreeMap, HashMap};

use regex::RegexSet;

use crate::config::policy::{BudgetsConfig, ConfigError, PolicyConfig, PolicyRule};
use crate::types::{
    Accelerator, BuildKind, DrvMeta, DrvPath, MIB, ModeSource, PkgKey, PkgProfile, ScheduleMode,
};

pub const CUDA_COMPILER_MARKERS: [&str; 2] = ["cuda_nvcc", "cudatoolkit"];
pub const CUDA_INPUT_MARKERS: [&str; 4] = ["cuda_nvcc", "cudatoolkit", "cuda_cudart", "libcublas"];
pub const CUDA_ENV_KEYS: [&str; 3] = ["cudaCapabilities", "cudaPackages", "__cuda_version"];
pub const ROCM_COMPILER_MARKERS: [&str; 4] =
    ["hipcc", "rocm-comgr", "rocm-device-libs", "rocm-core"];
pub const ROCM_INPUT_MARKERS: [&str; 11] = [
    "rocm-core",
    "hipcc",
    "rocblas",
    "hipblas",
    "miopen",
    "rocm-comgr",
    "rocsparse",
    "rocsolver",
    "hipsparse",
    "rccl",
    "rocm-device-libs",
];
pub const ROCM_ENV_KEYS: [&str; 4] = ["rocmTargets", "ROCM_PATH", "rocmPackages", "HIP_PATH"];
pub const PGO_PHASE_LIST_KEYS: [&str; 5] = [
    "preConfigurePhases",
    "preBuildPhases",
    "buildPhases",
    "postBuildPhases",
    "phases",
];

const EXTRA_CUDA_ENV_KEYS: [&str; 4] = [
    "CUDA_PATH",
    "CUDA_HOME",
    "CUDA_TOOLKIT_ROOT_DIR",
    "TORCH_CUDA_ARCH_LIST",
];
const EXTRA_ROCM_ENV_KEYS: [&str; 2] = ["ROCM_HOME", "PYTORCH_ROCM_ARCH"];
const INPUT_ENV_KEYS: [&str; 9] = [
    "nativeBuildInputs",
    "buildInputs",
    "propagatedBuildInputs",
    "propagatedNativeBuildInputs",
    "depsBuildBuild",
    "depsBuildHost",
    "depsBuildTarget",
    "depsHostHost",
    "depsTargetTarget",
];
const NATIVE_INPUT_ENV_KEYS: [&str; 5] = [
    "nativeBuildInputs",
    "propagatedNativeBuildInputs",
    "depsBuildBuild",
    "depsBuildHost",
    "depsBuildTarget",
];
const CHECK_INPUT_ENV_KEYS: [&str; 2] = ["nativeCheckInputs", "checkInputs"];
// Restrict `profileserver.py` scanning to execution phases so `postPatch` substitutions
// in non-PGO browser builds never trigger false positives.
const PGO_SCRIPT_KEYS: [&str; 5] = [
    "preBuild",
    "buildPhase",
    "postBuild",
    "preConfigure",
    "postConfigure",
];
const PARALLEL_COMPRESSOR_MARKERS: [&str; 3] = ["zstd", "pigz", "mksquashfs"];
const LIGHTWEIGHT_DISQUALIFYING_TOOLS: [&str; 22] = [
    "gcc",
    "clang",
    "rustc",
    "cargo",
    "go",
    "zig",
    "cmake",
    "meson",
    "ninja",
    "ghc",
    "dune",
    "zstd",
    "squashfs",
    "mksquashfs",
    "squashfstools",
    "pigz",
    "esbuild",
    "swc",
    "javac",
    "dotnet",
    "cuda_nvcc",
    "hipcc",
];
const PARALLEL_BUILD_SYSTEM_HOOKS: [&str; 7] =
    ["cmake", "meson", "ninja", "cargo", "rustc", "go", "zig"];
const PARALLEL_TOOLING_MARKERS: [&str; 10] = [
    "cmake", "meson", "ninja", "cargo", "rustc", "go", "zig", "qmake", "ghc", "dune",
];
const PYTHON_PACKAGING_HOOKS: [&str; 7] = [
    "pypa-build-hook",
    "setuptools-build-hook",
    "flit",
    "hatch",
    "hatchling",
    "poetry-core",
    "pip-install-hook",
];
const PYTHON_NATIVE_PARALLEL_TOOLS: [&str; 14] = [
    "cmake",
    "meson",
    "ninja",
    "cargo",
    "rustc",
    "maturin",
    "scikit-build",
    "cython",
    "meson-python",
    "setuptools-rust",
    "cuda_nvcc",
    "cudatoolkit",
    "hipcc",
    "scons",
];
const LIGHTWEIGHT_DEMOTE_WALL_SEC: f64 = 5.0;
const LIGHTWEIGHT_DEMOTE_MEM_BYTES: u64 = 512 * MIB;
const LIGHTWEIGHT_DEMOTE_PEAK_CORES: f64 = 1.5;

/// Returns `true` when empirical telemetry proves a derivation is too slow, memory-hungry, or
/// multi-core to remain in the `is_lightweight` fast lane.
pub fn profile_disqualifies_lightweight(profile: Option<&PkgProfile>) -> bool {
    profile.is_some_and(|p| {
        p.sample_count >= 1
            && (p.est_wall_sec_at(1) >= LIGHTWEIGHT_DEMOTE_WALL_SEC
                || p.peak_commit_bytes
                    .is_some_and(|b| b >= LIGHTWEIGHT_DEMOTE_MEM_BYTES)
                || p.peak_active_cores
                    .is_some_and(|c| c >= LIGHTWEIGHT_DEMOTE_PEAK_CORES))
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedNodePolicy {
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub build_kind: BuildKind,
    pub is_lightweight: bool,
    pub manual_min_cores: Option<u16>,
    pub manual_max_cores: Option<u16>,
    pub quiet_host: bool,
    pub max_retries: u8,
    pub matched_rule_index: Option<usize>,
    pub matched_rule: Option<String>,
    pub accelerator: Option<Accelerator>,
}

#[derive(Debug)]
pub struct PolicyMatcher {
    rules: Vec<PolicyRule>,
    pkg_key_rules: HashMap<String, usize>,
    pname_rules: HashMap<String, usize>,
    regex_set: RegexSet,
    regex_rule_indices: Vec<usize>,
    auto_apply_profiles: bool,
    default_max_retries: u8,
    budgets: BudgetsConfig,
}

impl PolicyMatcher {
    pub fn new(policy: &PolicyConfig) -> Result<Self, ConfigError> {
        policy.validate()?;

        let mut pkg_key_rules = HashMap::new();
        let mut pname_rules = HashMap::new();
        let mut regex_patterns = Vec::new();
        let mut regex_rule_indices = Vec::new();

        for (idx, rule) in policy.rules.iter().enumerate() {
            if let Some(pkg_key) = &rule.match_spec.pkg_key {
                pkg_key_rules.entry(pkg_key.clone()).or_insert(idx);
            } else if let Some(pname) = &rule.match_spec.pname {
                pname_rules.entry(pname.clone()).or_insert(idx);
            } else if let Some(pattern) = &rule.match_spec.regex {
                regex_patterns.push(pattern.as_str());
                regex_rule_indices.push(idx);
            }
        }

        let regex_set = RegexSet::new(&regex_patterns).map_err(|source| {
            ConfigError::Validation(format!("failed to compile policy RegexSet: {source}"))
        })?;

        Ok(Self {
            rules: policy.rules.clone(),
            pkg_key_rules,
            pname_rules,
            regex_set,
            regex_rule_indices,
            auto_apply_profiles: policy.auto_apply_profiles,
            default_max_retries: policy.retry.default_max_retries,
            budgets: policy.budgets.clone(),
        })
    }

    /// Returns the first matching manual rule in exact declaration order across `match.pkgKey`,
    /// `match.pname`, and `match.regex`.
    ///
    /// `match.regex` tests `pname`, the version-stripped derivation name, and full `name` so
    /// interpreter-prefixed derivations (e.g. `pname = "torch"`, `name = "python3.13-torch-2.6.0"`)
    /// match regexes such as `^python3\.[0-9]+-torch$`.
    pub fn match_manual_rule(
        &self,
        pkg_key: &PkgKey,
        pname: &str,
        name: &str,
        version: Option<&str>,
    ) -> Option<(usize, &PolicyRule)> {
        let mut winning_idx = self.pkg_key_rules.get(pkg_key.as_str()).copied();

        if let Some(idx) = self.pname_rules.get(pname).copied() {
            winning_idx = Some(winning_idx.map_or(idx, |cur| cur.min(idx)));
        }

        let stripped_name = version
            .filter(|v| !v.is_empty())
            .and_then(|v| name.strip_suffix(v)?.strip_suffix('-'));

        for candidate in [Some(pname), stripped_name, (name != pname).then_some(name)]
            .into_iter()
            .flatten()
        {
            if let Some(idx) = self
                .regex_set
                .matches(candidate)
                .into_iter()
                .map(|match_pos| self.regex_rule_indices[match_pos])
                .min()
            {
                winning_idx = Some(winning_idx.map_or(idx, |cur| cur.min(idx)));
            }
        }

        winning_idx.map(|idx| (idx, &self.rules[idx]))
    }

    pub fn match_manual_rule_for_meta(
        &self,
        pkg_key: &PkgKey,
        meta: &DrvMeta,
    ) -> Option<(usize, &PolicyRule)> {
        self.match_manual_rule(pkg_key, &meta.pname, &meta.name, Some(&meta.version))
    }

    /// Matches a normalized `pkg_key` alone (used by profile advisors without a live `DrvMeta`).
    pub fn match_manual_rule_by_key(&self, pkg_key: &PkgKey) -> Option<(usize, &PolicyRule)> {
        let without_fod = pkg_key
            .as_str()
            .strip_prefix("fod:")
            .unwrap_or(pkg_key.as_str());
        let base = without_fod
            .strip_suffix("+cuda")
            .or_else(|| without_fod.strip_suffix("+rocm"))
            .unwrap_or(without_fod);
        self.match_manual_rule(pkg_key, base, base, None)
    }

    pub fn auto_apply_profiles(&self) -> bool {
        self.auto_apply_profiles
    }

    pub fn budgets(&self) -> &BudgetsConfig {
        &self.budgets
    }

    /// Resolves orthogonal scheduling mode, quiet-host gate, static `BuildKind`, fast-lane
    /// `is_lightweight` flag, manual core bounds, and retries via strict precedence
    /// (`Manual > Empirical > Heuristic > Default`), rejecting mixed-unit manual bound
    /// contradictions at runtime.
    pub fn resolve(
        &self,
        pkg_key: &PkgKey,
        meta: &DrvMeta,
        profile: Option<&PkgProfile>,
        host_threads: u16,
    ) -> Result<ResolvedNodePolicy, ConfigError> {
        let threads = host_threads.max(1);
        let matched = self.match_manual_rule_for_meta(pkg_key, meta);
        let matched_rule_index = matched.map(|(idx, _)| idx);
        let matched_rule_ref = matched.map(|(_, r)| r);
        let matched_rule = matched_rule_ref.map(format_rule_selector);

        let is_fetch_source = detect_fod(meta) || meta.builder.starts_with("builtin:fetch");
        let is_pgo = detect_pgo(meta) || profile.is_some_and(|p| p.observed_pgo);

        let (mode, mode_source) = if let Some(rule_mode) = matched_rule_ref.and_then(|r| r.mode) {
            (rule_mode, ModeSource::Manual)
        } else if is_fetch_source {
            (ScheduleMode::Fetch, ModeSource::Heuristic)
        } else if self.auto_apply_profiles
            && let Some(prof) = profile
            && let Some(obs_mode) = prof.observed_mode
            && is_empirical_applicable(prof, obs_mode)
        {
            (obs_mode, ModeSource::Empirical)
        } else if self.auto_apply_profiles
            && let Some(prof) = profile
            && prof.observed_pgo
            && prof.sample_count >= 1
        {
            (ScheduleMode::Exclusive, ModeSource::Empirical)
        } else if detect_pgo(meta) {
            (ScheduleMode::Exclusive, ModeSource::Heuristic)
        } else {
            (ScheduleMode::Parallel, ModeSource::Default)
        };

        let quiet_host = if mode == ScheduleMode::Exclusive {
            matched_rule_ref
                .and_then(|r| r.quiet_host)
                .unwrap_or(is_pgo)
        } else {
            false
        };

        let accel = {
            let drv_accel = detect_accelerator(meta);
            if drv_accel != Accelerator::None {
                drv_accel
            } else {
                profile.map_or(Accelerator::None, |p| p.accelerator)
            }
        };
        let accelerator = accel.is_gpu().then_some(accel);

        let build_kind = if is_pgo && mode != ScheduleMode::Fetch {
            BuildKind::ExclusivePgo
        } else {
            classify_build_kind(meta, mode, accelerator)
        };

        let manual_min_cores = matched_rule_ref
            .and_then(|r| r.min_cores)
            .map(|s| s.resolve(threads));
        let manual_max_cores = matched_rule_ref
            .and_then(|r| r.max_cores)
            .map(|s| s.resolve(threads));

        if let (Some(lo), Some(hi)) = (manual_min_cores, manual_max_cores)
            && lo > hi
        {
            return Err(ConfigError::Validation(format!(
                "rule #{} resolved minCores ({lo}) > maxCores ({hi}) on {threads}-thread host",
                matched_rule_index.unwrap_or(0)
            )));
        }

        let rule_demotes_lightweight = matched_rule_ref.is_some_and(|r| {
            r.mode.is_some()
                || manual_min_cores.is_some_and(|c| c > 1)
                || manual_max_cores.is_some_and(|c| c > 1)
                || r.quiet_host.is_some()
        });
        let is_lightweight = build_kind.is_lightweight()
            && mode == ScheduleMode::Parallel
            && !rule_demotes_lightweight
            && !profile_disqualifies_lightweight(profile);

        let max_retries = matched_rule_ref
            .and_then(|r| r.max_retries)
            .unwrap_or(self.default_max_retries);

        Ok(ResolvedNodePolicy {
            mode,
            mode_source,
            build_kind,
            is_lightweight,
            manual_min_cores,
            manual_max_cores,
            quiet_host,
            max_retries,
            matched_rule_index,
            matched_rule,
            accelerator,
        })
    }
}

fn format_rule_selector(rule: &PolicyRule) -> String {
    if let Some(pkg_key) = &rule.match_spec.pkg_key {
        format!("pkgKey:{pkg_key}")
    } else if let Some(pname) = &rule.match_spec.pname {
        format!("pname:{pname}")
    } else if let Some(regex) = &rule.match_spec.regex {
        format!("regex:{regex}")
    } else {
        "rule".to_owned()
    }
}

/// Statically classifies a Nix derivation into a `BuildKind` using generic `.drv` metadata
/// (`builder`, `builder_args`, `env`, `input_drvs`, `required_system_features`) so cold-start
/// memory, timing, core-cap, and lightweight fast-lane decisions are accurate before any
/// empirical profile exists.
pub fn classify_build_kind(
    meta: &DrvMeta,
    mode: ScheduleMode,
    accelerator: Option<Accelerator>,
) -> BuildKind {
    if mode == ScheduleMode::Fetch || detect_fod(meta) || meta.builder.starts_with("builtin:fetch")
    {
        return BuildKind::Fetch;
    }

    if detect_pgo(meta) {
        return BuildKind::ExclusivePgo;
    }

    if mode == ScheduleMode::Serial {
        return BuildKind::SingleCore;
    }

    // Pure Python wheel packaging (including `+cuda` / `+rocm` binary wheels) unpacks prebuilt
    // artifacts on one core and must never receive a heavy GPU compiler profile.
    if is_python_wheel(meta) {
        return BuildKind::SingleCore;
    }

    let effective_accel = accelerator.unwrap_or_else(|| detect_accelerator(meta));

    if detect_cuda_compiler(meta) {
        return BuildKind::Cuda;
    }

    if detect_rocm_compiler(meta)
        || (effective_accel == Accelerator::Rocm
            && !has_rocm_runtime_lib_without_compiler(meta)
            && !is_lightweight_derivation(meta)
            && !is_dont_build_single_core(meta))
    {
        return BuildKind::Rocm;
    }

    if detect_big_parallel(meta) {
        return BuildKind::BigParallel;
    }

    if is_lightweight_derivation(meta) {
        return BuildKind::Lightweight;
    }

    if is_dont_build_single_core(meta) || is_explicit_parallel_disabled(meta) {
        return BuildKind::SingleCore;
    }

    if is_low_parallel_python(meta) {
        return BuildKind::LowParallel;
    }

    if has_parallel_tooling(meta) {
        return BuildKind::ParallelTooling;
    }

    BuildKind::Standard
}

pub fn parse_required_system_features(env: &BTreeMap<String, String>) -> Vec<String> {
    env.get("requiredSystemFeatures")
        .map(|raw| raw.split_whitespace().map(str::to_owned).collect())
        .unwrap_or_default()
}

pub fn detect_fod_env(env: &BTreeMap<String, String>) -> bool {
    env.get("outputHash").is_some_and(|v| !v.trim().is_empty())
}

pub fn detect_fod(meta: &DrvMeta) -> bool {
    meta.is_fod || detect_fod_env(&meta.env)
}

fn is_truthy_env_flag(env: &BTreeMap<String, String>, key: &str) -> bool {
    env.get(key)
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn is_falsy_value(val: &str) -> bool {
    let trimmed = val.trim();
    trimmed.is_empty() || trimmed == "0" || trimmed.eq_ignore_ascii_case("false")
}

fn env_tokens_for_keys<'a>(
    env: &'a BTreeMap<String, String>,
    keys: &'a [&'a str],
) -> impl Iterator<Item = &'a str> {
    keys.iter()
        .filter_map(|key| env.get(*key))
        .flat_map(|val| val.split_whitespace())
}

fn env_input_tokens(env: &BTreeMap<String, String>) -> impl Iterator<Item = &str> {
    env_tokens_for_keys(env, &INPUT_ENV_KEYS)
}

fn store_entry_name(path: &str) -> &str {
    let entry = match path.strip_prefix("/nix/store/") {
        Some(rest) => rest.split('/').next().unwrap_or(rest),
        None => {
            let trimmed = path.trim_end_matches('/');
            trimmed.rsplit('/').next().unwrap_or(trimmed)
        }
    };
    let without_hash = match entry.split_once('-') {
        Some((hash, rest)) if hash.len() == 32 => rest,
        _ => entry,
    };
    without_hash.strip_suffix(".drv").unwrap_or(without_hash)
}

/// Case-insensitive ASCII token match preventing substring false positives (e.g. `"go"` matching
/// `"gobject"` or `"pango"`, or `"gcc"` matching `"libgcc"` / `"gccarch"`) while allowing
/// versioned tool suffixes such as `"gcc13"` or `"clang19"`.
fn has_ascii_token(haystack: &str, token: &str) -> bool {
    let h = haystack.as_bytes();
    let t = token.as_bytes();
    if t.is_empty() || t.len() > h.len() {
        return false;
    }
    let mut i = 0;
    while i + t.len() <= h.len() {
        if h[i..i + t.len()].eq_ignore_ascii_case(t) {
            let left_ok = i == 0 || !h[i - 1].is_ascii_alphanumeric();
            let right_ok = i + t.len() == h.len() || !h[i + t.len()].is_ascii_alphabetic();
            if left_ok && right_ok {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn entry_matches_any(entry: &str, markers: &[&str]) -> bool {
    markers.iter().any(|marker| has_ascii_token(entry, marker))
}

fn active_script_lines(script: &str) -> impl Iterator<Item = &str> {
    script
        .lines()
        .map(str::trim_start)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
}

fn text_mentions_cores_or_compressors(text: &str) -> bool {
    active_script_lines(text).any(|line| {
        line.contains("NIX_BUILD_CORES")
            || PARALLEL_COMPRESSOR_MARKERS
                .iter()
                .any(|marker| has_ascii_token(line, marker))
    })
}

fn env_scripts_mention_cores_or_compressors(env: &BTreeMap<String, String>, keys: &[&str]) -> bool {
    keys.iter()
        .filter_map(|key| env.get(*key))
        .map(String::as_str)
        .any(text_mentions_cores_or_compressors)
}

fn builder_args_mention_cores_or_compressors(meta: &DrvMeta) -> bool {
    meta.builder_args
        .iter()
        .map(String::as_str)
        .any(text_mentions_cores_or_compressors)
}

fn is_default_builder_path(s: &str) -> bool {
    let entry = store_entry_name(s);
    entry == "default-builder.sh"
        || s.ends_with("/default-builder.sh")
        || s.ends_with("-default-builder.sh")
}

fn uses_default_builder(meta: &DrvMeta) -> bool {
    is_default_builder_path(&meta.builder)
        || meta
            .builder_args
            .iter()
            .map(String::as_str)
            .any(is_default_builder_path)
}

fn any_input_matches(meta: &DrvMeta, markers: &[&str]) -> bool {
    meta.input_drvs
        .keys()
        .any(|drv| entry_matches_any(store_entry_name(drv.as_str()), markers))
        || env_input_tokens(&meta.env).any(|tok| entry_matches_any(store_entry_name(tok), markers))
}

fn native_or_drv_inputs_match(meta: &DrvMeta, markers: &[&str]) -> bool {
    meta.input_drvs
        .keys()
        .any(|drv| entry_matches_any(store_entry_name(drv.as_str()), markers))
        || env_tokens_for_keys(&meta.env, &NATIVE_INPUT_ENV_KEYS)
            .any(|tok| entry_matches_any(store_entry_name(tok), markers))
}

fn has_pytest_xdist(meta: &DrvMeta) -> bool {
    let markers = ["pytest-xdist"];
    if any_input_matches(meta, &markers)
        || env_tokens_for_keys(&meta.env, &CHECK_INPUT_ENV_KEYS)
            .any(|tok| entry_matches_any(store_entry_name(tok), &markers))
    {
        return true;
    }
    ["checkPhase", "pytestCheckPhase", "pytestFlagsArray"]
        .iter()
        .filter_map(|key| meta.env.get(*key))
        .any(|val| active_script_lines(val).any(|line| has_ascii_token(line, "pytest-xdist")))
}

fn is_python_wheel(meta: &DrvMeta) -> bool {
    meta.env
        .get("format")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("wheel"))
        || any_input_matches(meta, &["wheel-unpack-hook"])
}

fn is_dont_build_single_core(meta: &DrvMeta) -> bool {
    is_truthy_env_flag(&meta.env, "dontBuild")
        && meta
            .env
            .get("buildPhase")
            .is_none_or(|v| v.trim().is_empty())
        && !env_scripts_mention_cores_or_compressors(&meta.env, &["installPhase", "fixupPhase"])
        && !has_pytest_xdist(meta)
}

fn is_explicit_parallel_disabled(meta: &DrvMeta) -> bool {
    meta.env
        .get("enableParallelBuilding")
        .map(String::as_str)
        .is_some_and(is_falsy_value)
        && !native_or_drv_inputs_match(meta, &PARALLEL_BUILD_SYSTEM_HOOKS)
}

fn is_low_parallel_python(meta: &DrvMeta) -> bool {
    any_input_matches(meta, &PYTHON_PACKAGING_HOOKS)
        && !any_input_matches(meta, &PYTHON_NATIVE_PARALLEL_TOOLS)
        && !is_truthy_env_flag(&meta.env, "enableParallelBuilding")
        && !has_pytest_xdist(meta)
}

fn has_parallel_tooling(meta: &DrvMeta) -> bool {
    is_truthy_env_flag(&meta.env, "enableParallelBuilding")
        || native_or_drv_inputs_match(meta, &PARALLEL_TOOLING_MARKERS)
}

fn has_build_command(env: &BTreeMap<String, String>) -> bool {
    env.get("buildCommand")
        .is_some_and(|v| !v.trim().is_empty())
        || env
            .get("buildCommandPath")
            .is_some_and(|v| !v.trim().is_empty())
}

fn has_stdenv_no_cc(env: &BTreeMap<String, String>) -> bool {
    env.get("stdenv")
        .is_some_and(|v| v.contains("stdenv-no-cc"))
}

fn has_lightweight_disqualifying_tools_or_cores(meta: &DrvMeta) -> bool {
    if any_input_matches(meta, &LIGHTWEIGHT_DISQUALIFYING_TOOLS) {
        return true;
    }
    let script_keys = ["buildCommand", "buildPhase", "installPhase", "fixupPhase"];
    script_keys
        .iter()
        .filter_map(|key| meta.env.get(*key))
        .chain(meta.builder_args.iter())
        .any(|text| {
            active_script_lines(text).any(|line| {
                line.contains("NIX_BUILD_CORES")
                    || LIGHTWEIGHT_DISQUALIFYING_TOOLS
                        .iter()
                        .any(|tool| has_ascii_token(line, tool))
            })
        })
}

fn is_perl_buildenv_builder(meta: &DrvMeta) -> bool {
    let builder_base = meta.builder.rsplit('/').next().unwrap_or(&meta.builder);
    builder_base.eq_ignore_ascii_case("perl")
        && meta.builder_args.iter().any(|arg| {
            let entry = store_entry_name(arg);
            entry == "builder.pl" || arg.ends_with("/builder.pl") || arg.ends_with("-builder.pl")
        })
}

fn is_lightweight_derivation(meta: &DrvMeta) -> bool {
    // 1. Non-fetch Nix builtin builders (e.g. `builtin:buildenv`, `builtin:unpack-channel`).
    if meta.builder.starts_with("builtin:") && !meta.builder.starts_with("builtin:fetch") {
        return true;
    }

    // 2. Non-`default-builder.sh` custom script builders without `NIX_BUILD_CORES`, parallel
    //    compressors, or `enableParallelBuilding=1`. Nixpkgs `perl builder.pl` symlink trees
    //    (`buildEnv` / `system-path`) link tool packages without invoking compilers; all other
    //    custom builders are also disqualified when compilers/parallel build tools appear.
    if !meta.builder.is_empty()
        && !uses_default_builder(meta)
        && !is_truthy_env_flag(&meta.env, "enableParallelBuilding")
        && !builder_args_mention_cores_or_compressors(meta)
        && !env_scripts_mention_cores_or_compressors(
            &meta.env,
            &["buildCommand", "buildPhase", "installPhase"],
        )
        && (is_perl_buildenv_builder(meta) || !has_lightweight_disqualifying_tools_or_cores(meta))
    {
        return true;
    }

    // 3. Explicit local-only non-substitutable derivations (`preferLocalBuild=1` with
    //    `allowSubstitutes` explicitly falsy and no `NIX_BUILD_CORES` / parallel compressors).
    if detect_trivial_build_env(&meta.env) && !builder_args_mention_cores_or_compressors(meta) {
        return true;
    }

    // 4. `stdenv-no-cc` or `buildCommand`/`buildCommandPath` scripts without parallel compilers,
    //    build tools, compressors, or `NIX_BUILD_CORES`. Binary repackagers using `stdenvNoCC` +
    //    `dontBuild=1` without `buildCommand` stay in `SingleCore`.
    let script_or_nocc = has_build_command(&meta.env)
        || (has_stdenv_no_cc(&meta.env) && !is_dont_build_single_core(meta));
    script_or_nocc
        && !is_truthy_env_flag(&meta.env, "enableParallelBuilding")
        && !has_lightweight_disqualifying_tools_or_cores(meta)
}

fn is_cuda_compiler_path(path: &str) -> bool {
    let name = store_entry_name(path);
    CUDA_COMPILER_MARKERS
        .iter()
        .any(|marker| name.contains(marker))
}

fn is_cuda_path(path: &str) -> bool {
    let name = store_entry_name(path);
    CUDA_INPUT_MARKERS
        .iter()
        .any(|marker| name.contains(marker))
}

fn is_rocm_compiler_path(path: &str) -> bool {
    let name = store_entry_name(path);
    if name == "clr" || name.starts_with("clr-") {
        return true;
    }
    ROCM_COMPILER_MARKERS
        .iter()
        .any(|marker| name.contains(marker))
}

fn is_rocm_path(path: &str) -> bool {
    let name = store_entry_name(path);
    // Match ROCm's `clr` package by exact derivation prefix so `.NET coreclr` never false-matches.
    if name == "clr" || name.starts_with("clr-") {
        return true;
    }
    ROCM_INPUT_MARKERS
        .iter()
        .any(|marker| name.contains(marker))
}

fn has_rocm_build_env(env: &BTreeMap<String, String>) -> bool {
    ROCM_ENV_KEYS
        .iter()
        .chain(EXTRA_ROCM_ENV_KEYS.iter())
        .any(|key| env.get(*key).is_some_and(|v| !v.trim().is_empty()))
        || is_truthy_env_flag(env, "rocmSupport")
}

fn has_rocm_runtime_lib_without_compiler(meta: &DrvMeta) -> bool {
    detect_rocm_inputs_and_env(&meta.input_drvs, &meta.env)
        && !detect_rocm_compiler(meta)
        && !has_rocm_build_env(&meta.env)
}

pub fn detect_pgo_env(env: &BTreeMap<String, String>) -> bool {
    if env
        .get("profilingPhase")
        .is_some_and(|v| !v.trim().is_empty())
    {
        return true;
    }
    if is_truthy_env_flag(env, "enablePgo") {
        return true;
    }
    if PGO_PHASE_LIST_KEYS.iter().any(|key| {
        env.get(*key)
            .is_some_and(|val| val.split_whitespace().any(|tok| tok == "profilingPhase"))
    }) {
        return true;
    }
    PGO_SCRIPT_KEYS.iter().any(|key| {
        env.get(*key).is_some_and(|val| {
            val.lines().any(|line| {
                let trimmed = line.trim_start();
                !trimmed.starts_with('#') && trimmed.contains("profileserver.py")
            })
        })
    })
}

pub fn detect_pgo(meta: &DrvMeta) -> bool {
    meta.has_pgo_markers || detect_pgo_env(&meta.env)
}

/// Returns `true` only when a CUDA compiler (`cuda_nvcc` or `cudatoolkit`) is present in
/// `inputDrvs` or build input env variables. Runtime-only CUDA wrappers linking `cuda_cudart` or
/// `libcublas` without `nvcc` still receive `+cuda` package identity via `detect_accelerator`,
/// but are NOT assigned the heavy `BuildKind::Cuda` memory/wall profile.
pub fn detect_cuda_compiler_inputs_and_env(
    input_drvs: &BTreeMap<DrvPath, Vec<String>>,
    env: &BTreeMap<String, String>,
) -> bool {
    input_drvs
        .keys()
        .any(|drv| is_cuda_compiler_path(drv.as_str()))
        || env_input_tokens(env).any(is_cuda_compiler_path)
}

pub fn detect_cuda_compiler(meta: &DrvMeta) -> bool {
    detect_cuda_compiler_inputs_and_env(&meta.input_drvs, &meta.env)
}

/// Returns `true` when ROCm compiler/toolkit inputs (`hipcc`, `clr`, `rocm-comgr`,
/// `rocm-device-libs`, or `rocm-core`) are present in `inputDrvs` or build input env variables.
pub fn detect_rocm_compiler_inputs_and_env(
    input_drvs: &BTreeMap<DrvPath, Vec<String>>,
    env: &BTreeMap<String, String>,
) -> bool {
    input_drvs
        .keys()
        .any(|drv| is_rocm_compiler_path(drv.as_str()))
        || env_input_tokens(env).any(is_rocm_compiler_path)
}

pub fn detect_rocm_compiler(meta: &DrvMeta) -> bool {
    detect_rocm_compiler_inputs_and_env(&meta.input_drvs, &meta.env)
}

/// Detects lightweight local-only non-substitutable derivations (`preferLocalBuild=1` with
/// `allowSubstitutes` explicitly falsy — `""`, `"0"`, or `"false"`, never unset) and exempts
/// derivations invoking `NIX_BUILD_CORES` or parallel compressors (`zstd`, `pigz`, `mksquashfs`).
pub fn detect_trivial_build_env(env: &BTreeMap<String, String>) -> bool {
    if !is_truthy_env_flag(env, "preferLocalBuild") {
        return false;
    }
    if is_truthy_env_flag(env, "enableParallelBuilding") {
        return false;
    }
    let explicitly_disallowed = env
        .get("allowSubstitutes")
        .map(String::as_str)
        .is_some_and(is_falsy_value);
    if !explicitly_disallowed {
        return false;
    }
    !env_scripts_mention_cores_or_compressors(env, &["buildCommand", "buildPhase", "installPhase"])
}

pub fn detect_trivial_build(meta: &DrvMeta) -> bool {
    !detect_fod(meta)
        && !detect_pgo(meta)
        && !detect_big_parallel(meta)
        && !detect_cuda_compiler(meta)
        && !detect_rocm_compiler(meta)
        && !is_python_wheel(meta)
        && !builder_args_mention_cores_or_compressors(meta)
        && detect_trivial_build_env(&meta.env)
}

pub fn detect_cuda_inputs_and_env(
    input_drvs: &BTreeMap<DrvPath, Vec<String>>,
    env: &BTreeMap<String, String>,
) -> bool {
    if CUDA_ENV_KEYS
        .iter()
        .chain(EXTRA_CUDA_ENV_KEYS.iter())
        .any(|key| env.get(*key).is_some_and(|v| !v.trim().is_empty()))
        || is_truthy_env_flag(env, "cudaSupport")
    {
        return true;
    }
    input_drvs.keys().any(|drv| is_cuda_path(drv.as_str()))
        || env_input_tokens(env).any(is_cuda_path)
}

pub fn detect_rocm_inputs_and_env(
    input_drvs: &BTreeMap<DrvPath, Vec<String>>,
    env: &BTreeMap<String, String>,
) -> bool {
    if ROCM_ENV_KEYS
        .iter()
        .chain(EXTRA_ROCM_ENV_KEYS.iter())
        .any(|key| env.get(*key).is_some_and(|v| !v.trim().is_empty()))
        || is_truthy_env_flag(env, "rocmSupport")
    {
        return true;
    }
    input_drvs.keys().any(|drv| is_rocm_path(drv.as_str()))
        || env_input_tokens(env).any(is_rocm_path)
}

pub fn detect_accelerator_inputs_and_env(
    input_drvs: &BTreeMap<DrvPath, Vec<String>>,
    env: &BTreeMap<String, String>,
) -> Accelerator {
    if detect_cuda_inputs_and_env(input_drvs, env) {
        Accelerator::Cuda
    } else if detect_rocm_inputs_and_env(input_drvs, env) {
        Accelerator::Rocm
    } else {
        Accelerator::None
    }
}

pub fn detect_accelerator(meta: &DrvMeta) -> Accelerator {
    if meta.accelerator != Accelerator::None {
        return meta.accelerator;
    }
    detect_accelerator_inputs_and_env(&meta.input_drvs, &meta.env)
}

pub fn detect_big_parallel(meta: &DrvMeta) -> bool {
    if meta
        .required_system_features
        .iter()
        .any(|f| f == "big-parallel")
    {
        return true;
    }
    meta.env
        .get("requiredSystemFeatures")
        .is_some_and(|val| val.split_whitespace().any(|tok| tok == "big-parallel"))
}

/// Asymmetric confidence gate: safety upgrades (`Exclusive`, `Flaky`) apply at `n >= 1`,
/// whereas optimizations (`Serial`) and downgrades (`Parallel`) require `n >= 3 && conf >= 0.70`.
pub fn is_empirical_applicable(profile: &PkgProfile, mode: ScheduleMode) -> bool {
    match mode {
        ScheduleMode::Fetch => false,
        ScheduleMode::Exclusive | ScheduleMode::Flaky => profile.sample_count >= 1,
        ScheduleMode::Serial | ScheduleMode::Parallel => {
            profile.sample_count >= 3 && profile.confidence >= 0.70
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::config::policy::{PolicyRule, RuleMatch};
    use crate::types::{CoreSpec, DrvPath, PkgKey};

    fn base_meta(pname: &str) -> DrvMeta {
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

    fn base_profile(pkg_key: &str, mode: ScheduleMode, n: u32, confidence: f64) -> PkgProfile {
        PkgProfile {
            pkg_key: PkgKey::from(pkg_key),
            sample_count: n,
            serial_sec: 24.0,
            parallel_work_sec: 96.0,
            peak_active_cores: None,
            max_useful_cores: None,
            peak_commit_bytes: None,
            p95_peak_swap_bytes: None,
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: None,
            is_calibrated: false,
            max_tested_cores: None,
            oversubscription_max: None,
            is_oversubscriber: false,
            observed_mode: Some(mode),
            observed_pgo: mode == ScheduleMode::Exclusive,
            accelerator: Accelerator::None,
            flaky_rate: 0.0,
            consecutive_clean_passes: n,
            oom_rate: 0.0,
            last_oom_cores: None,
            last_oom_host_mem_bytes: None,
            confidence,
            builds_since_mode_change: 0,
            last_mode_change_at: None,
            updated_at: 1_700_000_000,
        }
    }

    #[test]
    fn manual_rules_preserve_declaration_order_across_pkg_key_pname_and_regex() {
        let cfg = PolicyConfig {
            rules: vec![
                PolicyRule {
                    match_spec: RuleMatch {
                        regex: Some("^linux-cachyos".into()),
                        ..Default::default()
                    },
                    max_cores: Some(CoreSpec::Absolute(24)),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("linux-cachyos-lts-lto".into()),
                        ..Default::default()
                    },
                    max_cores: Some(CoreSpec::Absolute(16)),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("python3-torch+cuda".into()),
                        ..Default::default()
                    },
                    max_cores: Some(CoreSpec::Percent(50.0)),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pname: Some("torch".into()),
                        ..Default::default()
                    },
                    max_cores: Some(CoreSpec::Absolute(8)),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let matcher = PolicyMatcher::new(&cfg).unwrap();

        let kernel = matcher
            .resolve(
                &PkgKey::from("linux-cachyos-lts-lto"),
                &base_meta("linux-cachyos-lts-lto"),
                None,
                32,
            )
            .unwrap();
        assert_eq!(kernel.matched_rule_index, Some(0));
        assert_eq!(kernel.matched_rule.as_deref(), Some("regex:^linux-cachyos"));
        assert_eq!(kernel.manual_min_cores, None);
        assert_eq!(kernel.manual_max_cores, Some(24));
        assert_eq!(kernel.mode, ScheduleMode::Parallel);
        assert_eq!(kernel.mode_source, ModeSource::Default);

        let mut torch_cuda = base_meta("torch");
        torch_cuda.accelerator = Accelerator::Cuda;
        torch_cuda.input_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        let cuda_res = matcher
            .resolve(&PkgKey::from("python3-torch+cuda"), &torch_cuda, None, 32)
            .unwrap();
        assert_eq!(cuda_res.matched_rule_index, Some(2));
        assert_eq!(
            cuda_res.matched_rule.as_deref(),
            Some("pkgKey:python3-torch+cuda")
        );
        assert_eq!(cuda_res.manual_max_cores, Some(16));
        assert_eq!(cuda_res.build_kind, BuildKind::Cuda);
        assert_eq!(cuda_res.accelerator, Some(Accelerator::Cuda));

        let torch_cpu = matcher
            .resolve(
                &PkgKey::from("python3-torch"),
                &base_meta("torch"),
                None,
                32,
            )
            .unwrap();
        assert_eq!(torch_cpu.matched_rule_index, Some(3));
        assert_eq!(torch_cpu.matched_rule.as_deref(), Some("pname:torch"));
        assert_eq!(torch_cpu.manual_max_cores, Some(8));
        assert_eq!(torch_cpu.build_kind, BuildKind::Standard);
        assert_eq!(torch_cpu.accelerator, None);
    }

    #[test]
    fn manual_rule_bounds_stay_explicit_and_reject_runtime_contradictions() {
        let cfg = PolicyConfig {
            rules: vec![
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("high-min".into()),
                        ..Default::default()
                    },
                    mode: Some(ScheduleMode::Flaky),
                    min_cores: Some(CoreSpec::Absolute(12)),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("bad-mixed".into()),
                        ..Default::default()
                    },
                    min_cores: Some(CoreSpec::Absolute(16)),
                    max_cores: Some(CoreSpec::Percent(25.0)),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let matcher = PolicyMatcher::new(&cfg).unwrap();

        let partial = matcher
            .resolve(&PkgKey::from("high-min"), &base_meta("high-min"), None, 32)
            .unwrap();
        assert_eq!(partial.manual_min_cores, Some(12));
        assert_eq!(partial.manual_max_cores, None);

        let err = matcher
            .resolve(
                &PkgKey::from("bad-mixed"),
                &base_meta("bad-mixed"),
                None,
                32,
            )
            .unwrap_err();
        assert!(matches!(err, ConfigError::Validation(_)));

        let ok_big = matcher
            .resolve(
                &PkgKey::from("bad-mixed"),
                &base_meta("bad-mixed"),
                None,
                64,
            )
            .unwrap();
        assert_eq!(ok_big.manual_min_cores, Some(16));
        assert_eq!(ok_big.manual_max_cores, Some(16));
    }

    #[test]
    fn precedence_quiet_host_and_empirical_confidence_gates() {
        let cfg = PolicyConfig {
            rules: vec![
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("chromium".into()),
                        ..Default::default()
                    },
                    mode: Some(ScheduleMode::Exclusive),
                    quiet_host: Some(false),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("firefox-unwrapped".into()),
                        ..Default::default()
                    },
                    quiet_host: Some(false),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let matcher = PolicyMatcher::new(&cfg).unwrap();

        let chrom = matcher
            .resolve(&PkgKey::from("chromium"), &base_meta("chromium"), None, 32)
            .unwrap();
        assert_eq!(chrom.mode, ScheduleMode::Exclusive);
        assert_eq!(chrom.mode_source, ModeSource::Manual);
        assert!(!chrom.quiet_host);
        assert_eq!(chrom.build_kind, BuildKind::Standard);
        assert_eq!(chrom.manual_max_cores, None);

        // Manual `exclusive` on a non-PGO CUDA derivation retains `BuildKind::Cuda` instead of
        // being overwritten with `BuildKind::ExclusivePgo`.
        let mut chrom_cuda = base_meta("chromium");
        chrom_cuda.input_drvs.insert(
            DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        let chrom_cuda_res = matcher
            .resolve(&PkgKey::from("chromium"), &chrom_cuda, None, 32)
            .unwrap();
        assert_eq!(chrom_cuda_res.mode, ScheduleMode::Exclusive);
        assert_eq!(chrom_cuda_res.build_kind, BuildKind::Cuda);

        let mut ff = base_meta("firefox-unwrapped");
        ff.has_pgo_markers = true;
        let ff_res = matcher
            .resolve(&PkgKey::from("firefox-unwrapped"), &ff, None, 32)
            .unwrap();
        assert_eq!(ff_res.mode, ScheduleMode::Exclusive);
        assert_eq!(ff_res.mode_source, ModeSource::Heuristic);
        assert!(!ff_res.quiet_host);
        assert_eq!(ff_res.build_kind, BuildKind::ExclusivePgo);

        let mut tb = base_meta("thunderbird-unwrapped");
        tb.has_pgo_markers = true;
        let tb_res = matcher
            .resolve(&PkgKey::from("thunderbird-unwrapped"), &tb, None, 32)
            .unwrap();
        assert_eq!(tb_res.mode, ScheduleMode::Exclusive);
        assert!(tb_res.quiet_host);

        let plain = base_meta("small-lib");
        let low_serial = base_profile("small-lib", ScheduleMode::Serial, 2, 0.55);
        let r1 = matcher
            .resolve(&PkgKey::from("small-lib"), &plain, Some(&low_serial), 32)
            .unwrap();
        assert_eq!(r1.mode, ScheduleMode::Parallel);
        assert_eq!(r1.mode_source, ModeSource::Default);
        assert_eq!(r1.build_kind, BuildKind::Standard);

        let high_serial = base_profile("small-lib", ScheduleMode::Serial, 3, 0.70);
        let r2 = matcher
            .resolve(&PkgKey::from("small-lib"), &plain, Some(&high_serial), 32)
            .unwrap();
        assert_eq!(r2.mode, ScheduleMode::Serial);
        assert_eq!(r2.mode_source, ModeSource::Empirical);
        assert_eq!(r2.build_kind, BuildKind::SingleCore);
        assert_eq!(r2.manual_min_cores, None);
        assert_eq!(r2.manual_max_cores, None);

        let flaky_one = base_profile("racy-pkg", ScheduleMode::Flaky, 1, 0.33);
        let r3 = matcher
            .resolve(
                &PkgKey::from("racy-pkg"),
                &base_meta("racy-pkg"),
                Some(&flaky_one),
                8,
            )
            .unwrap();
        assert_eq!(r3.mode, ScheduleMode::Flaky);
        assert_eq!(r3.mode_source, ModeSource::Empirical);
        assert_eq!(r3.manual_max_cores, None);
    }

    #[test]
    fn accelerator_detection_covers_cuda_rocm_and_avoids_coreclr_false_positive() {
        let mut cuda_drvs = BTreeMap::new();
        cuda_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&cuda_drvs, &BTreeMap::new()),
            Accelerator::Cuda
        );

        let mut rocm_drvs = BTreeMap::new();
        rocm_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-clr-6.3.2.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&rocm_drvs, &BTreeMap::new()),
            Accelerator::Rocm
        );

        let mut dotnet_drvs = BTreeMap::new();
        dotnet_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-dotnet-coreclr-9.0.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&dotnet_drvs, &BTreeMap::new()),
            Accelerator::None
        );

        let mut rocm_env = BTreeMap::new();
        rocm_env.insert("rocmTargets".into(), "gfx1100".into());
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &rocm_env),
            Accelerator::Rocm
        );
    }

    #[test]
    fn match_manual_rule_by_key_strips_fod_and_rocm_or_cuda_suffixes() {
        let cfg = PolicyConfig {
            rules: vec![PolicyRule {
                match_spec: RuleMatch {
                    pname: Some("foo".into()),
                    ..Default::default()
                },
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            }],
            ..Default::default()
        };
        let matcher = PolicyMatcher::new(&cfg).unwrap();

        assert_eq!(
            matcher
                .match_manual_rule_by_key(&PkgKey::from("fod:foo+rocm"))
                .map(|(i, _)| i),
            Some(0)
        );
        assert_eq!(
            matcher
                .match_manual_rule_by_key(&PkgKey::from("fod:foo+cuda"))
                .map(|(i, _)| i),
            Some(0)
        );
    }

    #[test]
    fn pgo_detection_covers_phase_lists_profileserver_and_ignores_patch_hooks() {
        let mut phase_list = BTreeMap::new();
        phase_list.insert(
            "preConfigurePhases".into(),
            "configurePhase buildPhase profilingPhase".into(),
        );
        assert!(detect_pgo_env(&phase_list));

        let mut build_script = BTreeMap::new();
        build_script.insert(
            "buildPhase".into(),
            "xvfb-run python3 build/pgo/profileserver.py".into(),
        );
        assert!(detect_pgo_env(&build_script));

        let mut patch_only = BTreeMap::new();
        patch_only.insert(
            "postPatch".into(),
            "substituteInPlace build/pgo/profileserver.py --replace foo bar".into(),
        );
        assert!(!detect_pgo_env(&patch_only));

        let mut commented_script = BTreeMap::new();
        commented_script.insert(
            "buildPhase".into(),
            "  # profileserver.py disabled\nmake -j$NIX_BUILD_CORES".into(),
        );
        assert!(!detect_pgo_env(&commented_script));

        let mut comment_then_run = BTreeMap::new();
        comment_then_run.insert(
            "buildPhase".into(),
            "# PGO training\nxvfb-run python3 build/pgo/profileserver.py".into(),
        );
        assert!(detect_pgo_env(&comment_then_run));
    }

    #[test]
    fn accelerator_detection_covers_env_input_paths_and_support_flags() {
        let mut cuda_inputs = BTreeMap::new();
        cuda_inputs.insert(
            "nativeBuildInputs".into(),
            "/nix/store/0123456789abcdef0123456789abcdef-cuda_nvcc-12.8.93".into(),
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &cuda_inputs),
            Accelerator::Cuda
        );

        let mut rocm_inputs = BTreeMap::new();
        rocm_inputs.insert(
            "buildInputs".into(),
            "/nix/store/0123456789abcdef0123456789abcdef-clr-6.3.2/lib".into(),
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &rocm_inputs),
            Accelerator::Rocm
        );

        let mut coreclr_inputs = BTreeMap::new();
        coreclr_inputs.insert(
            "buildInputs".into(),
            "/nix/store/0123456789abcdef0123456789abcdef-dotnet-coreclr-9.0".into(),
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &coreclr_inputs),
            Accelerator::None
        );

        let mut cuda_flag = BTreeMap::new();
        cuda_flag.insert("cudaSupport".into(), "1".into());
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &cuda_flag),
            Accelerator::Cuda
        );

        let mut disabled_flags = BTreeMap::new();
        disabled_flags.insert("cudaSupport".into(), String::new());
        disabled_flags.insert("rocmSupport".into(), "0".into());
        disabled_flags.insert("cudaCapabilities".into(), String::new());
        disabled_flags.insert("rocmTargets".into(), String::new());
        assert_eq!(
            detect_accelerator_inputs_and_env(&BTreeMap::new(), &disabled_flags),
            Accelerator::None
        );

        // Store hashes containing base32 substrings like `rccl` or `hipcc` must never false-match.
        let mut hash_collision_drvs = BTreeMap::new();
        hash_collision_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdrccl0123456789abcd-bash-5.2.drv"),
            vec!["out".into()],
        );
        let mut hash_collision_env = BTreeMap::new();
        hash_collision_env.insert(
            "buildInputs".into(),
            "/nix/store/0123456789abcdrccl0123456789abcd-bash-5.2 /nix/store/0123456789abhipcc0123456789abcde-glibc-2.40".into(),
        );
        assert_eq!(
            detect_accelerator_inputs_and_env(&hash_collision_drvs, &hash_collision_env),
            Accelerator::None
        );
    }

    #[test]
    fn cuda_build_kind_requires_compiler_while_runtime_wrapper_keeps_cuda_identity() {
        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();

        // Runtime-only CUDA wrapper (links cuda_cudart + libcublas, no cuda_nvcc/cudatoolkit).
        let mut wrapper = base_meta("onnxruntime");
        wrapper.input_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-cuda_cudart-12.8.drv"),
            vec!["out".into()],
        );
        wrapper.input_drvs.insert(
            DrvPath::from("/nix/store/11111111111111111111111111111111-libcublas-12.8.drv"),
            vec!["out".into()],
        );
        assert_eq!(detect_accelerator(&wrapper), Accelerator::Cuda);
        assert!(!detect_cuda_compiler(&wrapper));
        let wrapper_res = matcher
            .resolve(
                &PkgKey::from("python3-onnxruntime+cuda"),
                &wrapper,
                None,
                32,
            )
            .unwrap();
        assert_eq!(wrapper_res.build_kind, BuildKind::Standard);
        assert_eq!(wrapper_res.accelerator, Some(Accelerator::Cuda));

        // Actual CUDA compiler build (has cuda_nvcc in input_drvs) -> BuildKind::Cuda.
        let mut nvcc_build = wrapper.clone();
        nvcc_build.input_drvs.insert(
            DrvPath::from("/nix/store/22222222222222222222222222222222-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        assert!(detect_cuda_compiler(&nvcc_build));
        let nvcc_res = matcher
            .resolve(&PkgKey::from("onnxruntime+cuda"), &nvcc_build, None, 32)
            .unwrap();
        assert_eq!(nvcc_res.build_kind, BuildKind::Cuda);

        // Legacy monolithic cudatoolkit in input_drvs -> BuildKind::Cuda.
        let mut toolkit_build = base_meta("legacy-cuda");
        toolkit_build.input_drvs.insert(
            DrvPath::from("/nix/store/33333333333333333333333333333333-cudatoolkit-12.4.drv"),
            vec!["out".into()],
        );
        assert!(detect_cuda_compiler(&toolkit_build));
        let toolkit_res = matcher
            .resolve(&PkgKey::from("legacy-cuda+cuda"), &toolkit_build, None, 32)
            .unwrap();
        assert_eq!(toolkit_res.build_kind, BuildKind::Cuda);
    }

    #[test]
    fn prefer_local_build_requires_explicit_false_allow_substitutes_and_exempts_compressors() {
        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();

        // preferLocalBuild=1 + allowSubstitutes="" -> Lightweight.
        let mut unit = base_meta("unit-sshd.service");
        unit.env.insert("preferLocalBuild".into(), "1".into());
        unit.env.insert("allowSubstitutes".into(), String::new());
        assert!(detect_trivial_build(&unit));
        let res = matcher
            .resolve(&PkgKey::from("unit-sshd.service"), &unit, None, 32)
            .unwrap();
        assert_eq!(res.mode, ScheduleMode::Parallel);
        assert_eq!(res.build_kind, BuildKind::Lightweight);
        assert!(res.is_lightweight);

        // preferLocalBuild=1 + allowSubstitutes="0" or "false" -> Lightweight.
        let mut etc = base_meta("etc-nix-registry.json");
        etc.env.insert("preferLocalBuild".into(), "1".into());
        etc.env.insert("allowSubstitutes".into(), "0".into());
        assert!(detect_trivial_build(&etc));
        assert_eq!(
            classify_build_kind(&etc, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        let mut false_sub = base_meta("etc-hosts");
        false_sub.env.insert("preferLocalBuild".into(), "1".into());
        false_sub
            .env
            .insert("allowSubstitutes".into(), "false".into());
        assert!(detect_trivial_build(&false_sub));

        // preferLocalBuild=1 with allowSubstitutes UNSET -> NOT Lightweight (Nix defaults to true!).
        let mut unset = base_meta("local-build-default-sub");
        unset.env.insert("preferLocalBuild".into(), "1".into());
        assert!(!detect_trivial_build(&unset));
        let unset_res = matcher
            .resolve(&PkgKey::from("local-build-default-sub"), &unset, None, 32)
            .unwrap();
        assert_eq!(unset_res.build_kind, BuildKind::Standard);
        assert!(!unset_res.is_lightweight);

        // preferLocalBuild=1 with allowSubstitutes=1 -> NOT Lightweight.
        let mut substitutable = base_meta("real-pkg");
        substitutable
            .env
            .insert("preferLocalBuild".into(), "1".into());
        substitutable
            .env
            .insert("allowSubstitutes".into(), "1".into());
        assert!(!detect_trivial_build(&substitutable));
        let sub_res = matcher
            .resolve(&PkgKey::from("real-pkg"), &substitutable, None, 32)
            .unwrap();
        assert_eq!(sub_res.build_kind, BuildKind::Standard);
        assert!(!sub_res.is_lightweight);

        // Parallel compressor / NIX_BUILD_CORES exemption (e.g. initrd using zstd -T$NIX_BUILD_CORES).
        let mut initrd = base_meta("initrd-linux");
        initrd.env.insert("preferLocalBuild".into(), "1".into());
        initrd.env.insert("allowSubstitutes".into(), String::new());
        initrd.env.insert(
            "buildCommand".into(),
            "zstd -T$NIX_BUILD_CORES -19 initrd -o $out/initrd".into(),
        );
        assert!(!detect_trivial_build(&initrd));
        assert_eq!(
            classify_build_kind(&initrd, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        let mut squash = base_meta("iso-squashfs");
        squash.env.insert("preferLocalBuild".into(), "1".into());
        squash.env.insert("allowSubstitutes".into(), "0".into());
        squash.env.insert(
            "installPhase".into(),
            "mksquashfs root $out/image.squashfs".into(),
        );
        assert!(!detect_trivial_build(&squash));
        assert_eq!(
            classify_build_kind(&squash, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        let mut pigz_pkg = base_meta("tar-pigz");
        pigz_pkg.env.insert("preferLocalBuild".into(), "1".into());
        pigz_pkg.env.insert("allowSubstitutes".into(), "0".into());
        pigz_pkg
            .env
            .insert("buildPhase".into(), "pigz -p 8 archive.tar".into());
        assert!(!detect_trivial_build(&pigz_pkg));
        assert_eq!(
            classify_build_kind(&pigz_pkg, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );
    }

    #[test]
    fn lightweight_detects_builtins_custom_builders_stdenv_no_cc_and_build_command() {
        // Non-fetch builtin builder -> Lightweight; builtin:fetch* -> Fetch.
        let mut fetch_builtin = base_meta("src-download");
        fetch_builtin.builder = "builtin:fetchurl".into();
        fetch_builtin.builder_args.clear();
        assert_eq!(
            classify_build_kind(&fetch_builtin, ScheduleMode::Parallel, None),
            BuildKind::Fetch
        );

        let mut buildenv_builtin = base_meta("system-env");
        buildenv_builtin.builder = "builtin:buildenv".into();
        buildenv_builtin.builder_args.clear();
        assert_eq!(
            classify_build_kind(&buildenv_builtin, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        // Non-default-builder.sh (e.g. perl buildenv/builder.pl) -> Lightweight even with
        // compiler paths in input_drvs.
        let mut perl_env = base_meta("system-path");
        perl_env.builder = "/nix/store/11111111111111111111111111111111-perl-5.40/bin/perl".into();
        perl_env.builder_args =
            vec!["/nix/store/22222222222222222222222222222222-builder.pl".into()];
        perl_env.input_drvs.insert(
            DrvPath::from("/nix/store/33333333333333333333333333333333-gcc-wrapper-14.2.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&perl_env, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        // Custom builder invoking zstd -T$NIX_BUILD_CORES is exempted from Lightweight.
        let mut custom_zstd = base_meta("compressed-bundle");
        custom_zstd.builder =
            "/nix/store/11111111111111111111111111111111-bash-5.2/bin/bash".into();
        custom_zstd.builder_args = vec!["-c".into(), "zstd -T$NIX_BUILD_CORES -o $out src".into()];
        assert_eq!(
            classify_build_kind(&custom_zstd, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // Custom shell builder with compiler inputs (`gcc`) is disqualified from Lightweight.
        let mut custom_cc = base_meta("custom-cc-build");
        custom_cc.builder = "/nix/store/11111111111111111111111111111111-bash-5.2/bin/bash".into();
        custom_cc.builder_args = vec!["-e".into(), "/nix/store/abc-custom-builder.sh".into()];
        custom_cc.input_drvs.insert(
            DrvPath::from("/nix/store/33333333333333333333333333333333-gcc-14.2.0.drv"),
            vec!["out".into()],
        );
        assert_ne!(
            classify_build_kind(&custom_cc, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        // Empty builder string (synthetic/deserialized DrvMeta) must NOT trigger Lightweight.
        let mut empty_builder = base_meta("synthetic-pkg");
        empty_builder.builder.clear();
        empty_builder.builder_args.clear();
        assert_eq!(
            classify_build_kind(&empty_builder, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // stdenv-no-cc without parallel compilers/compressors -> Lightweight.
        let mut nocc = base_meta("nixos-config-file");
        nocc.env.insert(
            "stdenv".into(),
            "/nix/store/11111111111111111111111111111111-stdenv-no-cc".into(),
        );
        // Substring trap: `gobject-introspection` and `pango` must NOT false-match `"go"`.
        nocc.input_drvs.insert(
            DrvPath::from(
                "/nix/store/22222222222222222222222222222222-gobject-introspection-1.82.drv",
            ),
            vec!["out".into()],
        );
        nocc.input_drvs.insert(
            DrvPath::from("/nix/store/33333333333333333333333333333333-pango-1.54.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&nocc, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        // stdenv-no-cc WITH rustc or go or esbuild -> disqualified from Lightweight.
        let mut nocc_go = nocc.clone();
        nocc_go.input_drvs.insert(
            DrvPath::from("/nix/store/44444444444444444444444444444444-go-1.23.4.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&nocc_go, ScheduleMode::Parallel, None),
            BuildKind::ParallelTooling
        );

        // buildCommand / buildCommandPath without compilers -> Lightweight.
        let mut run_cmd = base_meta("apply-patch");
        run_cmd
            .env
            .insert("buildCommand".into(), "cp $src $out".into());
        assert_eq!(
            classify_build_kind(&run_cmd, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        let mut run_cmd_path = base_meta("generated-script");
        run_cmd_path.env.insert(
            "buildCommandPath".into(),
            "/build/.attr-buildCommand".into(),
        );
        assert_eq!(
            classify_build_kind(&run_cmd_path, ScheduleMode::Parallel, None),
            BuildKind::Lightweight
        );

        // stdenv-no-cc + dontBuild=1 binary repackager (no buildCommand, no preferLocalBuild) -> SingleCore.
        let mut repack = base_meta("desktop-app");
        repack.env.insert(
            "stdenv".into(),
            "/nix/store/11111111111111111111111111111111-stdenv-no-cc".into(),
        );
        repack.env.insert("dontBuild".into(), "1".into());
        assert_eq!(
            classify_build_kind(&repack, ScheduleMode::Parallel, None),
            BuildKind::SingleCore
        );
    }

    #[test]
    fn single_core_low_parallel_and_parallel_tooling_heuristics() {
        // dontBuild=1 -> SingleCore.
        let mut dont_build = base_meta("firmware-blobs");
        dont_build.env.insert("dontBuild".into(), "1".into());
        assert_eq!(
            classify_build_kind(&dont_build, ScheduleMode::Parallel, None),
            BuildKind::SingleCore
        );

        // dontBuild=1 with custom buildPhase -> NOT SingleCore.
        let mut custom_build = dont_build.clone();
        custom_build
            .env
            .insert("buildPhase".into(), "make -j$NIX_BUILD_CORES".into());
        assert_eq!(
            classify_build_kind(&custom_build, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // dontBuild=1 with zstd in installPhase -> NOT SingleCore.
        let mut zstd_install = dont_build.clone();
        zstd_install
            .env
            .insert("installPhase".into(), "zstd -T$NIX_BUILD_CORES blob".into());
        assert_eq!(
            classify_build_kind(&zstd_install, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // dontBuild=1 with pytest-xdist in nativeCheckInputs -> NOT SingleCore.
        let mut xdist_dont_build = dont_build.clone();
        xdist_dont_build.env.insert(
            "nativeCheckInputs".into(),
            "/nix/store/11111111111111111111111111111111-python3.12-pytest-xdist-3.6.1".into(),
        );
        assert_eq!(
            classify_build_kind(&xdist_dont_build, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // Python wheel packaging WITH `+cuda` runtime inputs -> SingleCore (NEVER Cuda!).
        let mut cuda_wheel = base_meta("onnxruntime");
        cuda_wheel.env.insert("format".into(), "wheel".into());
        cuda_wheel.input_drvs.insert(
            DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-cuda_cudart-12.8.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&cuda_wheel, ScheduleMode::Parallel, Some(Accelerator::Cuda)),
            BuildKind::SingleCore
        );

        // wheel-unpack-hook with `+cuda` -> SingleCore.
        let mut wheel_hook = base_meta("torch-wheel");
        wheel_hook.input_drvs.insert(
            DrvPath::from(
                "/nix/store/11111111111111111111111111111111-python3.12-wheel-unpack-hook.drv",
            ),
            vec!["out".into()],
        );
        wheel_hook.input_drvs.insert(
            DrvPath::from("/nix/store/22222222222222222222222222222222-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&wheel_hook, ScheduleMode::Parallel, Some(Accelerator::Cuda)),
            BuildKind::SingleCore
        );

        // Explicit enableParallelBuilding="" / "0" / "false" without parallel build-system hooks -> SingleCore.
        for falsy in ["", "0", "false"] {
            let mut epb_off = base_meta("legacy-make");
            epb_off
                .env
                .insert("enableParallelBuilding".into(), falsy.into());
            assert_eq!(
                classify_build_kind(&epb_off, ScheduleMode::Parallel, None),
                BuildKind::SingleCore
            );
        }

        // Explicit enableParallelBuilding="0" WITH cmake hook -> ParallelTooling (cmake ignores flag).
        let mut epb_off_cmake = base_meta("cmake-pkg");
        epb_off_cmake
            .env
            .insert("enableParallelBuilding".into(), "0".into());
        epb_off_cmake.env.insert(
            "nativeBuildInputs".into(),
            "/nix/store/11111111111111111111111111111111-cmake-3.31.5".into(),
        );
        assert_eq!(
            classify_build_kind(&epb_off_cmake, ScheduleMode::Parallel, None),
            BuildKind::ParallelTooling
        );

        // Pure Python packaging hooks (even with gcc-wrapper from full stdenv) -> LowParallel.
        let mut pure_py = base_meta("requests");
        pure_py.env.insert(
            "nativeBuildInputs".into(),
            "/nix/store/11111111111111111111111111111111-gcc-wrapper-14.2 /nix/store/22222222222222222222222222222222-python3.12-pypa-build-hook /nix/store/33333333333333333333333333333333-python3.12-hatchling-1.25.0".into(),
        );
        assert_eq!(
            classify_build_kind(&pure_py, ScheduleMode::Parallel, None),
            BuildKind::LowParallel
        );

        // Python package with cmake/ninja -> ParallelTooling (NOT LowParallel).
        let mut py_cmake = pure_py.clone();
        py_cmake.input_drvs.insert(
            DrvPath::from("/nix/store/44444444444444444444444444444444-ninja-1.12.1.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&py_cmake, ScheduleMode::Parallel, None),
            BuildKind::ParallelTooling
        );

        // Python package with cargo/setuptools-rust -> ParallelTooling.
        let mut py_rust = pure_py.clone();
        py_rust.input_drvs.insert(
            DrvPath::from("/nix/store/55555555555555555555555555555555-cargo-1.84.0.drv"),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&py_rust, ScheduleMode::Parallel, None),
            BuildKind::ParallelTooling
        );

        // Python package with cython -> Standard (NOT LowParallel).
        let mut py_cython = pure_py.clone();
        py_cython.input_drvs.insert(
            DrvPath::from(
                "/nix/store/66666666666666666666666666666666-python3.12-Cython-3.0.11.drv",
            ),
            vec!["out".into()],
        );
        assert_eq!(
            classify_build_kind(&py_cython, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // Python package with pytest-xdist -> Standard (NOT LowParallel).
        let mut py_xdist = pure_py.clone();
        py_xdist.env.insert(
            "nativeCheckInputs".into(),
            "/nix/store/77777777777777777777777777777777-python3.12-pytest-xdist-3.6.1".into(),
        );
        assert_eq!(
            classify_build_kind(&py_xdist, ScheduleMode::Parallel, None),
            BuildKind::Standard
        );

        // enableParallelBuilding=1 -> ParallelTooling.
        let mut epb_on = base_meta("autotools-lib");
        epb_on
            .env
            .insert("enableParallelBuilding".into(), "1".into());
        assert_eq!(
            classify_build_kind(&epb_on, ScheduleMode::Parallel, None),
            BuildKind::ParallelTooling
        );

        // big-parallel feature -> BigParallel.
        let mut big = base_meta("llvm");
        big.required_system_features.push("big-parallel".into());
        assert_eq!(
            classify_build_kind(&big, ScheduleMode::Parallel, None),
            BuildKind::BigParallel
        );
    }

    #[test]
    fn lightweight_auto_demotes_on_manual_rules_non_parallel_mode_and_heavy_profiles() {
        let mut unit = base_meta("unit-sshd.service");
        unit.env.insert("preferLocalBuild".into(), "1".into());
        unit.env.insert("allowSubstitutes".into(), String::new());

        let default_matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();

        // Clean fast profile stays lightweight.
        let mut fast_prof = base_profile("unit-sshd.service", ScheduleMode::Parallel, 3, 0.70);
        fast_prof.serial_sec = 0.4;
        fast_prof.parallel_work_sec = 0.0;
        fast_prof.peak_commit_bytes = Some(32 * MIB);
        fast_prof.peak_active_cores = Some(1.0);
        let fast_res = default_matcher
            .resolve(
                &PkgKey::from("unit-sshd.service"),
                &unit,
                Some(&fast_prof),
                32,
            )
            .unwrap();
        assert_eq!(fast_res.build_kind, BuildKind::Lightweight);
        assert!(fast_res.is_lightweight);

        // Profile with est_wall_sec_at(1) >= 5.0s demotes is_lightweight.
        let mut slow_prof = fast_prof.clone();
        slow_prof.serial_sec = 5.0;
        let slow_res = default_matcher
            .resolve(
                &PkgKey::from("unit-sshd.service"),
                &unit,
                Some(&slow_prof),
                32,
            )
            .unwrap();
        assert_eq!(slow_res.build_kind, BuildKind::Lightweight);
        assert!(!slow_res.is_lightweight);

        // Profile with peak_commit_bytes >= 512 MiB demotes is_lightweight.
        let mut mem_prof = fast_prof.clone();
        mem_prof.peak_commit_bytes = Some(512 * MIB);
        let mem_res = default_matcher
            .resolve(
                &PkgKey::from("unit-sshd.service"),
                &unit,
                Some(&mem_prof),
                32,
            )
            .unwrap();
        assert!(!mem_res.is_lightweight);

        // Profile with peak_active_cores >= 1.5 demotes is_lightweight.
        let mut par_prof = fast_prof.clone();
        par_prof.peak_active_cores = Some(1.5);
        let par_res = default_matcher
            .resolve(
                &PkgKey::from("unit-sshd.service"),
                &unit,
                Some(&par_prof),
                32,
            )
            .unwrap();
        assert!(!par_res.is_lightweight);

        // Empirical Flaky mode demotes is_lightweight (mode != Parallel).
        let mut flaky_prof = fast_prof.clone();
        flaky_prof.observed_mode = Some(ScheduleMode::Flaky);
        let flaky_res = default_matcher
            .resolve(
                &PkgKey::from("unit-sshd.service"),
                &unit,
                Some(&flaky_prof),
                32,
            )
            .unwrap();
        assert_eq!(flaky_res.mode, ScheduleMode::Flaky);
        assert!(!flaky_res.is_lightweight);

        // Manual rule setting max_cores > 1 demotes is_lightweight cleanly.
        let cfg = PolicyConfig {
            rules: vec![
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("unit-sshd.service".into()),
                        ..Default::default()
                    },
                    max_cores: Some(CoreSpec::Absolute(4)),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("unit-mode-pinned".into()),
                        ..Default::default()
                    },
                    mode: Some(ScheduleMode::Parallel),
                    ..Default::default()
                },
                PolicyRule {
                    match_spec: RuleMatch {
                        pkg_key: Some("unit-retries-only".into()),
                        ..Default::default()
                    },
                    max_retries: Some(3),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let custom_matcher = PolicyMatcher::new(&cfg).unwrap();
        let override_res = custom_matcher
            .resolve(&PkgKey::from("unit-sshd.service"), &unit, None, 32)
            .unwrap();
        assert_eq!(override_res.manual_max_cores, Some(4));
        assert!(!override_res.is_lightweight);

        let mode_pinned_res = custom_matcher
            .resolve(&PkgKey::from("unit-mode-pinned"), &unit, None, 32)
            .unwrap();
        assert!(!mode_pinned_res.is_lightweight);

        // A rule that only adjusts max_retries keeps is_lightweight intact.
        let retries_only_res = custom_matcher
            .resolve(&PkgKey::from("unit-retries-only"), &unit, None, 32)
            .unwrap();
        assert!(retries_only_res.is_lightweight);
        assert_eq!(retries_only_res.max_retries, 3);
    }
}
