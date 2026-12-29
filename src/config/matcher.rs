use std::collections::HashMap;

use regex::RegexSet;

pub use crate::config::heuristics::{
    CUDA_COMPILER_MARKERS, CUDA_ENV_KEYS, CUDA_INPUT_MARKERS, PGO_PHASE_LIST_KEYS,
    ROCM_COMPILER_MARKERS, ROCM_ENV_KEYS, ROCM_INPUT_MARKERS, classify_build_kind,
    detect_accelerator, detect_accelerator_inputs_and_env, detect_big_parallel,
    detect_cuda_compiler, detect_cuda_compiler_inputs_and_env, detect_cuda_inputs_and_env,
    detect_fod, detect_fod_env, detect_pgo, detect_pgo_env, detect_rocm_compiler,
    detect_rocm_compiler_inputs_and_env, detect_rocm_inputs_and_env, detect_trivial_build,
    detect_trivial_build_env, parse_required_system_features, profile_disqualifies_lightweight,
};
use crate::config::policy::{BudgetsConfig, ConfigError, PolicyConfig, PolicyRule};
use crate::types::{Accelerator, BuildKind, DrvMeta, ModeSource, PkgKey, PkgProfile, ScheduleMode};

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

        let (mode, mode_source) =
            self.resolve_mode(matched_rule_ref, meta, profile, is_fetch_source);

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

        let (manual_min_cores, manual_max_cores) = resolve_manual_core_bounds(matched, threads)?;

        // Fast-lane builds bypass the compute sizer at 1 core, so manual scheduling overrides
        // (`mode`, `quietHost`, or core bounds > 1) must demote out of `is_lightweight`.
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

    fn resolve_mode(
        &self,
        matched_rule: Option<&PolicyRule>,
        meta: &DrvMeta,
        profile: Option<&PkgProfile>,
        is_fetch_source: bool,
    ) -> (ScheduleMode, ModeSource) {
        if let Some(rule_mode) = matched_rule.and_then(|r| r.mode) {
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
        }
    }
}

fn resolve_manual_core_bounds(
    matched_rule: Option<(usize, &PolicyRule)>,
    threads: u16,
) -> Result<(Option<u16>, Option<u16>), ConfigError> {
    let Some((rule_idx, rule)) = matched_rule else {
        return Ok((None, None));
    };
    let manual_min_cores = rule.min_cores.map(|s| s.resolve(threads));
    let manual_max_cores = rule.max_cores.map(|s| s.resolve(threads));
    if let (Some(lo), Some(hi)) = (manual_min_cores, manual_max_cores)
        && lo > hi
    {
        return Err(ConfigError::Validation(format!(
            "rule #{rule_idx} resolved minCores ({lo}) > maxCores ({hi}) on {threads}-thread host"
        )));
    }
    Ok((manual_min_cores, manual_max_cores))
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
    use crate::types::{CoreSpec, DrvPath, MIB, PkgKey};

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
