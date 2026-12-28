use std::collections::{BTreeMap, HashMap};

use regex::RegexSet;

use crate::config::policy::{BudgetsConfig, ConfigError, PolicyConfig, PolicyRule};
use crate::types::{
    Accelerator, ColdPrior, DrvMeta, DrvPath, ModeSource, PkgKey, PkgProfile, ScheduleMode,
    safe_retry_cap,
};

pub const CUDA_COMPILER_MARKERS: [&str; 2] = ["cuda_nvcc", "cudatoolkit"];
pub const CUDA_INPUT_MARKERS: [&str; 4] = ["cuda_nvcc", "cudatoolkit", "cuda_cudart", "libcublas"];
pub const CUDA_ENV_KEYS: [&str; 3] = ["cudaCapabilities", "cudaPackages", "__cuda_version"];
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
// Restrict `profileserver.py` scanning to execution phases so `postPatch` substitutions
// in non-PGO browser builds never trigger false positives.
const PGO_SCRIPT_KEYS: [&str; 5] = [
    "preBuild",
    "buildPhase",
    "postBuild",
    "preConfigure",
    "postConfigure",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedNodePolicy {
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub quiet_host: bool,
    pub cold_prior: ColdPrior,
    pub min_cores: u16,
    pub max_cores: u16,
    pub max_retries: u8,
    pub matched_rule_index: Option<usize>,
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

    /// Resolves orthogonal scheduling mode, quiet-host gate, cold prior, core bounds, and retries
    /// via strict precedence (`Manual > Empirical > Heuristic > Default`), clamping omitted auto
    /// bounds into partial explicit overrides and rejecting mixed-unit contradictions at runtime.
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
        let matched_rule = matched.map(|(_, r)| r);

        let is_fod = detect_fod(meta);
        let is_pgo = detect_pgo(meta) || profile.is_some_and(|p| p.observed_pgo);

        let (mode, mode_source) = if let Some(rule_mode) = matched_rule.and_then(|r| r.mode) {
            (rule_mode, ModeSource::Manual)
        } else if is_fod {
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
            matched_rule.and_then(|r| r.quiet_host).unwrap_or(is_pgo)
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

        let has_cuda_compiler = detect_cuda_compiler(meta);
        let is_trivial = detect_trivial_build(meta);

        let cold_prior = match mode {
            ScheduleMode::Fetch => ColdPrior::Fetch,
            ScheduleMode::Serial => ColdPrior::Serial,
            ScheduleMode::Exclusive if is_pgo => ColdPrior::ExclusivePgo,
            ScheduleMode::Exclusive | ScheduleMode::Parallel | ScheduleMode::Flaky => {
                if mode == ScheduleMode::Parallel && is_trivial {
                    ColdPrior::Trivial
                } else if has_cuda_compiler {
                    ColdPrior::Cuda
                } else if accel == Accelerator::Rocm {
                    ColdPrior::Rocm
                } else if detect_big_parallel(meta) {
                    ColdPrior::BigParallel
                } else {
                    ColdPrior::Standard
                }
            }
        };

        let explicit_min = matched_rule
            .and_then(|r| r.min_cores)
            .map(|s| s.resolve(threads));
        let explicit_max = matched_rule
            .and_then(|r| r.max_cores)
            .map(|s| s.resolve(threads));

        if let (Some(lo), Some(hi)) = (explicit_min, explicit_max)
            && lo > hi
        {
            return Err(ConfigError::Validation(format!(
                "rule #{} resolved minCores ({lo}) > maxCores ({hi}) on {threads}-thread host",
                matched_rule_index.unwrap_or(0)
            )));
        }

        let green_budget = self.budgets.resolved_green_cores(threads);
        let solo_budget = self.budgets.resolved_solo_cores(threads);
        let max_budget = green_budget.max(solo_budget);

        let profile_proves_parallel = profile.is_some_and(|p| {
            p.sample_count >= 1
                && (p.build_parallelism_p50.is_some_and(|par| par >= 1.5)
                    || p.ewma_wall_sec >= 15.0)
        });

        let (min_cores, max_cores) = if mode.is_single_core() {
            (1, 1)
        } else {
            let (auto_min, auto_max) = match mode {
                ScheduleMode::Flaky => (1, safe_retry_cap(threads).min(max_budget).max(1)),
                ScheduleMode::Exclusive => (1, solo_budget),
                ScheduleMode::Parallel
                    if cold_prior == ColdPrior::Trivial && !profile_proves_parallel =>
                {
                    (1, 1)
                }
                ScheduleMode::Parallel => (1, max_budget),
                ScheduleMode::Fetch | ScheduleMode::Serial => (1, 1),
            };
            match (explicit_min, explicit_max) {
                (Some(lo), Some(hi)) => (lo, hi),
                (Some(lo), None) => (lo, auto_max.max(lo)),
                (None, Some(hi)) => (auto_min.min(hi), hi),
                (None, None) => (auto_min, auto_max),
            }
        };

        let max_retries = matched_rule
            .and_then(|r| r.max_retries)
            .unwrap_or(self.default_max_retries);

        Ok(ResolvedNodePolicy {
            mode,
            mode_source,
            quiet_host,
            cold_prior,
            min_cores,
            max_cores,
            max_retries,
            matched_rule_index,
        })
    }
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

fn env_input_tokens(env: &BTreeMap<String, String>) -> impl Iterator<Item = &str> {
    INPUT_ENV_KEYS
        .iter()
        .filter_map(|key| env.get(*key))
        .flat_map(|val| val.split_whitespace())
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
/// but are NOT assigned the heavy `ColdPrior::Cuda` memory/wall prior.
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

/// Detects lightweight local-only assembly derivations (`preferLocalBuild=1` with
/// `allowSubstitutes` disabled, empty, or unset) such as NixOS unit/config wrappers.
pub fn detect_trivial_build_env(env: &BTreeMap<String, String>) -> bool {
    if !is_truthy_env_flag(env, "preferLocalBuild") {
        return false;
    }
    match env.get("allowSubstitutes").map(|v| v.trim()) {
        None | Some("") | Some("0") => true,
        Some(v) if v.eq_ignore_ascii_case("false") => true,
        _ => false,
    }
}

pub fn detect_trivial_build(meta: &DrvMeta) -> bool {
    !detect_fod(meta)
        && !detect_pgo(meta)
        && !detect_big_parallel(meta)
        && !detect_cuda_compiler(meta)
        && detect_accelerator(meta) != Accelerator::Rocm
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
            ewma_wall_sec: 120.0,
            peak_commit_bytes: None,
            p95_peak_swap_bytes: None,
            base_mem_bytes: None,
            mem_per_core_bytes: None,
            single_point_ref_cores: None,
            is_calibrated: false,
            build_parallelism_p50: None,
            core_efficiency: None,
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
        assert_eq!(kernel.max_cores, 24);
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
        assert_eq!(cuda_res.max_cores, 16);
        assert_eq!(cuda_res.cold_prior, ColdPrior::Cuda);

        let torch_cpu = matcher
            .resolve(
                &PkgKey::from("python3-torch"),
                &base_meta("torch"),
                None,
                32,
            )
            .unwrap();
        assert_eq!(torch_cpu.matched_rule_index, Some(3));
        assert_eq!(torch_cpu.max_cores, 8);
        assert_eq!(torch_cpu.cold_prior, ColdPrior::Standard);
    }

    #[test]
    fn partial_rule_bounds_clamp_omitted_auto_bounds_and_reject_runtime_contradictions() {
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

        let clamped = matcher
            .resolve(&PkgKey::from("high-min"), &base_meta("high-min"), None, 32)
            .unwrap();
        assert_eq!(clamped.min_cores, 12);
        assert_eq!(clamped.max_cores, 12);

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
        assert_eq!(ok_big.min_cores, 16);
        assert_eq!(ok_big.max_cores, 16);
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
        assert_eq!(chrom.max_cores, 32);

        let mut ff = base_meta("firefox-unwrapped");
        ff.has_pgo_markers = true;
        let ff_res = matcher
            .resolve(&PkgKey::from("firefox-unwrapped"), &ff, None, 32)
            .unwrap();
        assert_eq!(ff_res.mode, ScheduleMode::Exclusive);
        assert_eq!(ff_res.mode_source, ModeSource::Heuristic);
        assert!(!ff_res.quiet_host);
        assert_eq!(ff_res.cold_prior, ColdPrior::ExclusivePgo);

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

        let high_serial = base_profile("small-lib", ScheduleMode::Serial, 3, 0.70);
        let r2 = matcher
            .resolve(&PkgKey::from("small-lib"), &plain, Some(&high_serial), 32)
            .unwrap();
        assert_eq!(r2.mode, ScheduleMode::Serial);
        assert_eq!(r2.mode_source, ModeSource::Empirical);
        assert_eq!(r2.min_cores, 1);
        assert_eq!(r2.max_cores, 1);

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
        assert_eq!(r3.max_cores, 2);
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
    fn cuda_cold_prior_requires_compiler_while_runtime_wrapper_keeps_cuda_identity() {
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
        assert_eq!(wrapper_res.cold_prior, ColdPrior::Standard);

        // Actual CUDA compiler build (has cuda_nvcc in input_drvs) -> ColdPrior::Cuda.
        let mut nvcc_build = wrapper.clone();
        nvcc_build.input_drvs.insert(
            DrvPath::from("/nix/store/22222222222222222222222222222222-cuda_nvcc-12.8.drv"),
            vec!["out".into()],
        );
        assert!(detect_cuda_compiler(&nvcc_build));
        let nvcc_res = matcher
            .resolve(&PkgKey::from("onnxruntime+cuda"), &nvcc_build, None, 32)
            .unwrap();
        assert_eq!(nvcc_res.cold_prior, ColdPrior::Cuda);

        // Legacy monolithic cudatoolkit in input_drvs -> ColdPrior::Cuda.
        let mut toolkit_build = base_meta("legacy-cuda");
        toolkit_build.input_drvs.insert(
            DrvPath::from("/nix/store/33333333333333333333333333333333-cudatoolkit-12.4.drv"),
            vec!["out".into()],
        );
        assert!(detect_cuda_compiler(&toolkit_build));
        let toolkit_res = matcher
            .resolve(&PkgKey::from("legacy-cuda+cuda"), &toolkit_build, None, 32)
            .unwrap();
        assert_eq!(toolkit_res.cold_prior, ColdPrior::Cuda);
    }

    #[test]
    fn trivial_cold_prior_detects_prefer_local_build_and_caps_to_one_core() {
        let matcher = PolicyMatcher::new(&PolicyConfig::default()).unwrap();

        // preferLocalBuild=1 + allowSubstitutes="" (Nix false coercion) -> Trivial, 1 core.
        let mut unit = base_meta("unit-sshd.service");
        unit.env.insert("preferLocalBuild".into(), "1".into());
        unit.env.insert("allowSubstitutes".into(), String::new());
        assert!(detect_trivial_build(&unit));
        let res = matcher
            .resolve(&PkgKey::from("unit-sshd.service"), &unit, None, 32)
            .unwrap();
        assert_eq!(res.mode, ScheduleMode::Parallel);
        assert_eq!(res.cold_prior, ColdPrior::Trivial);
        assert_eq!(res.min_cores, 1);
        assert_eq!(res.max_cores, 1);

        // preferLocalBuild=1 + allowSubstitutes="0" -> Trivial.
        let mut etc = base_meta("etc-nix-registry.json");
        etc.env.insert("preferLocalBuild".into(), "1".into());
        etc.env.insert("allowSubstitutes".into(), "0".into());
        assert!(detect_trivial_build(&etc));

        // preferLocalBuild=1 with allowSubstitutes unset -> Trivial.
        let mut unset = base_meta("hm-wrapper");
        unset.env.insert("preferLocalBuild".into(), "1".into());
        assert!(detect_trivial_build(&unset));

        // preferLocalBuild=1 with allowSubstitutes=1 -> NOT trivial (Standard prior).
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
        assert_eq!(sub_res.cold_prior, ColdPrior::Standard);
        assert_eq!(sub_res.max_cores, 32);

        // Manual maxCores rule overrides trivial 1-core cap cleanly.
        let cfg = PolicyConfig {
            rules: vec![PolicyRule {
                match_spec: RuleMatch {
                    pkg_key: Some("unit-sshd.service".into()),
                    ..Default::default()
                },
                max_cores: Some(CoreSpec::Absolute(4)),
                ..Default::default()
            }],
            ..Default::default()
        };
        let custom_matcher = PolicyMatcher::new(&cfg).unwrap();
        let override_res = custom_matcher
            .resolve(&PkgKey::from("unit-sshd.service"), &unit, None, 32)
            .unwrap();
        assert_eq!(override_res.max_cores, 4);
    }
}
