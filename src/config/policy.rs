use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::types::{CoreSpec, GIB, HostCapabilities, ScheduleMode};

pub const DEFAULT_POLICY_PATH: &str = "/etc/nix-pacer/policy.json";
pub const DEFAULT_QUIET_MAX_CPU_BUSY_RATIO: f64 = 0.15;
pub const DEFAULT_QUIET_MAX_CPU_PSI_SOME10: f64 = 5.0;
pub const DEFAULT_QUIET_MAX_WAIT_SECONDS: u64 = 180;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read policy file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse policy JSON from {path}: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("invalid policy configuration: {0}")]
    Validation(String),
    #[error("invalid regex in policy rule #{index} ({pattern:?}): {source}")]
    InvalidRegex {
        index: usize,
        pattern: String,
        #[source]
        source: regex::Error,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PolicyConfig {
    pub auto_apply_profiles: bool,
    pub budgets: BudgetsConfig,
    pub quiet_gate: QuietGateConfig,
    pub retry: RetryConfig,
    pub rules: Vec<PolicyRule>,
    #[serde(default)]
    pub seed_profiles: Vec<PathBuf>,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            auto_apply_profiles: true,
            budgets: BudgetsConfig::default(),
            quiet_gate: QuietGateConfig::default(),
            retry: RetryConfig::default(),
            rules: Vec::new(),
            seed_profiles: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BudgetsConfig {
    pub cores: Option<CoreSpec>,
    pub solo_cores: Option<CoreSpec>,
    pub yellow_core_budget: Option<CoreSpec>,
    pub max_concurrent_jobs: Option<u16>,
}

impl BudgetsConfig {
    /// Concurrent green core budget, reserving a small desktop/OS slice on larger hosts unless
    /// `cores` is explicitly configured.
    pub fn resolved_green_cores(&self, host_threads: u16) -> u16 {
        let threads = host_threads.max(1);
        if let Some(cores) = self.cores {
            return cores.resolve(threads);
        }
        if threads <= 4 {
            threads
        } else {
            let reserve = (threads / 16).clamp(1, 4);
            threads.saturating_sub(reserve).max(1)
        }
    }

    /// Solo/exclusive core budget: `100%` of host threads when both `cores` and `solo_cores` are
    /// omitted, capped by explicit `cores` when `solo_cores` is omitted, and independently
    /// overridden when `solo_cores` is explicit.
    pub fn resolved_solo_cores(&self, host_threads: u16) -> u16 {
        let threads = host_threads.max(1);
        if let Some(solo) = self.solo_cores {
            solo.resolve(threads)
        } else if let Some(cores) = self.cores {
            cores.resolve(threads)
        } else {
            threads
        }
    }

    /// Yellow pressure core budget, capped at `resolved_green_cores` and decoupled from the green
    /// reserve unless overridden by `yellow_core_budget`.
    pub fn resolved_yellow_cores(&self, host_threads: u16) -> u16 {
        let threads = host_threads.max(1);
        let green = self.resolved_green_cores(threads);
        if let Some(yellow) = self.yellow_core_budget {
            yellow.resolve(threads).clamp(1, green)
        } else {
            (threads / 2).max(1).min(green)
        }
    }

    /// Auto-scales concurrent jobs from threads, rounded GiB RAM, and static `nixbld` UIDs.
    pub fn resolved_max_jobs(&self, caps: &HostCapabilities) -> u16 {
        let base = if let Some(explicit) = self.max_concurrent_jobs {
            explicit.max(1)
        } else {
            let t = caps.host_threads.max(1);
            let cpu_cap = (t / 4).max(4);
            let mem_cap = ((caps.mem_total_bytes.saturating_add(2 * GIB)) / (4 * GIB))
                .max(2)
                .min(u64::from(u16::MAX)) as u16;
            t.min(cpu_cap).min(mem_cap).clamp(1, 32)
        };
        if let Some(uid_cap) = caps.effective_uid_cap() {
            base.min(uid_cap).max(1)
        } else {
            base
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct QuietGateConfig {
    pub max_cpu_busy_ratio: Option<f64>,
    pub max_cpu_psi_some10: Option<f64>,
    pub max_load_avg_1m: Option<f64>,
    pub max_wait_seconds: u64,
}

impl Default for QuietGateConfig {
    fn default() -> Self {
        Self {
            max_cpu_busy_ratio: None,
            max_cpu_psi_some10: None,
            max_load_avg_1m: None,
            max_wait_seconds: DEFAULT_QUIET_MAX_WAIT_SECONDS,
        }
    }
}

impl QuietGateConfig {
    pub fn resolved_max_cpu_busy_ratio(&self) -> f64 {
        self.max_cpu_busy_ratio
            .unwrap_or(DEFAULT_QUIET_MAX_CPU_BUSY_RATIO)
    }

    pub fn resolved_max_cpu_psi_some10(&self) -> f64 {
        self.max_cpu_psi_some10
            .unwrap_or(DEFAULT_QUIET_MAX_CPU_PSI_SOME10)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct RetryConfig {
    pub default_max_retries: u8,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            default_max_retries: 2,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct RuleMatch {
    pub pname: Option<String>,
    pub regex: Option<String>,
    pub pkg_key: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PolicyRule {
    #[serde(rename = "match")]
    pub match_spec: RuleMatch,
    pub mode: Option<ScheduleMode>,
    pub quiet_host: Option<bool>,
    pub min_cores: Option<CoreSpec>,
    pub max_cores: Option<CoreSpec>,
    pub max_retries: Option<u8>,
}

impl PolicyRule {
    pub fn has_effect(&self) -> bool {
        self.mode.is_some()
            || self.quiet_host.is_some()
            || self.min_cores.is_some()
            || self.max_cores.is_some()
            || self.max_retries.is_some()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PolicyOverrides {
    pub config_path: Option<PathBuf>,
    pub cores: Option<CoreSpec>,
    pub solo_cores: Option<CoreSpec>,
    pub max_jobs: Option<u16>,
    pub auto_apply_profiles: Option<bool>,
    pub max_retries: Option<u8>,
    pub quiet_max_cpu_busy_ratio: Option<f64>,
    pub quiet_max_cpu_psi_some10: Option<f64>,
    pub quiet_max_load_avg_1m: Option<f64>,
    pub quiet_max_wait_seconds: Option<u64>,
}

impl PolicyConfig {
    pub fn load(overrides: &PolicyOverrides) -> Result<Self, ConfigError> {
        match &overrides.config_path {
            Some(path) => Self::load_from_path_or_default(path, true, overrides),
            None => {
                Self::load_from_path_or_default(Path::new(DEFAULT_POLICY_PATH), false, overrides)
            }
        }
    }

    pub fn load_from_path_or_default(
        path: &Path,
        required: bool,
        overrides: &PolicyOverrides,
    ) -> Result<Self, ConfigError> {
        let mut config = match std::fs::read_to_string(path) {
            Ok(raw) => serde_json::from_str::<Self>(&raw).map_err(|source| ConfigError::Parse {
                path: path.to_path_buf(),
                source,
            })?,
            Err(err) if !required && err.kind() == ErrorKind::NotFound => Self::default(),
            Err(source) => {
                return Err(ConfigError::Io {
                    path: path.to_path_buf(),
                    source,
                });
            }
        };

        config.apply_overrides(overrides);
        config.validate()?;
        Ok(config)
    }

    pub fn from_json_str(raw: &str) -> Result<Self, ConfigError> {
        let config = serde_json::from_str::<Self>(raw).map_err(|source| ConfigError::Parse {
            path: PathBuf::from("<inline>"),
            source,
        })?;
        config.validate()?;
        Ok(config)
    }

    pub fn apply_overrides(&mut self, overrides: &PolicyOverrides) {
        if let Some(cores) = overrides.cores {
            self.budgets.cores = Some(cores);
        }
        if let Some(solo_cores) = overrides.solo_cores {
            self.budgets.solo_cores = Some(solo_cores);
        }
        if let Some(max_jobs) = overrides.max_jobs {
            self.budgets.max_concurrent_jobs = Some(max_jobs);
        }
        if let Some(auto_apply) = overrides.auto_apply_profiles {
            self.auto_apply_profiles = auto_apply;
        }
        if let Some(max_retries) = overrides.max_retries {
            self.retry.default_max_retries = max_retries;
        }
        match (
            overrides.quiet_max_cpu_busy_ratio,
            overrides.quiet_max_load_avg_1m,
        ) {
            (Some(ratio), None) => {
                self.quiet_gate.max_cpu_busy_ratio = Some(ratio);
                self.quiet_gate.max_load_avg_1m = None;
            }
            (None, Some(load)) => {
                self.quiet_gate.max_load_avg_1m = Some(load);
                self.quiet_gate.max_cpu_busy_ratio = None;
            }
            (Some(ratio), Some(load)) => {
                self.quiet_gate.max_cpu_busy_ratio = Some(ratio);
                self.quiet_gate.max_load_avg_1m = Some(load);
            }
            (None, None) => {}
        }
        if let Some(psi) = overrides.quiet_max_cpu_psi_some10 {
            self.quiet_gate.max_cpu_psi_some10 = Some(psi);
        }
        if let Some(max_wait) = overrides.quiet_max_wait_seconds {
            self.quiet_gate.max_wait_seconds = max_wait;
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_budgets()?;
        self.validate_quiet_gate()?;
        for (index, rule) in self.rules.iter().enumerate() {
            validate_rule(index, rule)?;
        }
        for (index, path) in self.seed_profiles.iter().enumerate() {
            if path.as_os_str().is_empty() || path.to_str().is_some_and(|s| s.trim().is_empty()) {
                return Err(ConfigError::Validation(format!(
                    "seedProfiles[{index}] must not be empty"
                )));
            }
        }
        Ok(())
    }

    fn validate_budgets(&self) -> Result<(), ConfigError> {
        if self.budgets.max_concurrent_jobs == Some(0) {
            return Err(ConfigError::Validation(
                "budgets.maxConcurrentJobs must be >= 1".into(),
            ));
        }
        for (field, spec) in [
            ("budgets.cores", self.budgets.cores),
            ("budgets.soloCores", self.budgets.solo_cores),
            ("budgets.yellowCoreBudget", self.budgets.yellow_core_budget),
        ] {
            if let Some(spec) = spec
                && !spec.is_valid()
            {
                return Err(ConfigError::Validation(format!(
                    "{field} has invalid core spec: {spec}"
                )));
            }
        }
        if let (Some(yellow), Some(cores)) = (self.budgets.yellow_core_budget, self.budgets.cores)
            && yellow.same_unit_gt(cores) == Some(true)
        {
            return Err(ConfigError::Validation(format!(
                "budgets.yellowCoreBudget ({yellow}) exceeds budgets.cores ({cores})"
            )));
        }
        Ok(())
    }

    fn validate_quiet_gate(&self) -> Result<(), ConfigError> {
        if self.quiet_gate.max_cpu_busy_ratio.is_some() && self.quiet_gate.max_load_avg_1m.is_some()
        {
            return Err(ConfigError::Validation(
                "quietGate.maxCpuBusyRatio and quietGate.maxLoadAvg1m are mutually exclusive"
                    .into(),
            ));
        }
        if let Some(ratio) = self.quiet_gate.max_cpu_busy_ratio
            && (!ratio.is_finite() || ratio <= 0.0 || ratio > 1.0)
        {
            return Err(ConfigError::Validation(
                "quietGate.maxCpuBusyRatio must be finite and within (0.0, 1.0]".into(),
            ));
        }
        if let Some(psi) = self.quiet_gate.max_cpu_psi_some10
            && (!psi.is_finite() || psi <= 0.0 || psi > 100.0)
        {
            return Err(ConfigError::Validation(
                "quietGate.maxCpuPsiSome10 must be finite and within (0.0, 100.0]".into(),
            ));
        }
        if let Some(load) = self.quiet_gate.max_load_avg_1m
            && (!load.is_finite() || load <= 0.0)
        {
            return Err(ConfigError::Validation(
                "quietGate.maxLoadAvg1m must be a finite positive number".into(),
            ));
        }
        Ok(())
    }

    /// Validates host-dependent mixed-unit bounds (e.g., `budgets.yellowCoreBudget` vs
    /// `budgets.cores`, and rule `minCores` vs `maxCores`).
    pub fn validate_for_host(&self, host_threads: u16) -> Result<(), ConfigError> {
        self.validate()?;
        let threads = host_threads.max(1);
        if let (Some(yellow), Some(cores)) = (self.budgets.yellow_core_budget, self.budgets.cores) {
            let y = yellow.resolve(threads);
            let c = cores.resolve(threads);
            if y > c {
                return Err(ConfigError::Validation(format!(
                    "budgets.yellowCoreBudget ({yellow} -> {y}) exceeds budgets.cores ({cores} -> {c}) on {threads}-thread host"
                )));
            }
        }
        for (index, rule) in self.rules.iter().enumerate() {
            if let (Some(min_c), Some(max_c)) = (rule.min_cores, rule.max_cores) {
                let lo = min_c.resolve(threads);
                let hi = max_c.resolve(threads);
                if lo > hi {
                    return Err(ConfigError::Validation(format!(
                        "rule #{index} resolved minCores ({lo}) > maxCores ({hi}) on {threads}-thread host"
                    )));
                }
            }
        }
        Ok(())
    }
}

fn validate_rule(index: usize, rule: &PolicyRule) -> Result<(), ConfigError> {
    let selector_count = usize::from(rule.match_spec.pname.is_some())
        + usize::from(rule.match_spec.regex.is_some())
        + usize::from(rule.match_spec.pkg_key.is_some());
    if selector_count != 1 {
        return Err(ConfigError::Validation(format!(
            "rule #{index} must specify exactly one of match.pname, match.regex, or match.pkgKey"
        )));
    }
    if let Some(pname) = &rule.match_spec.pname
        && pname.trim().is_empty()
    {
        return Err(ConfigError::Validation(format!(
            "rule #{index} match.pname must not be empty"
        )));
    }
    if let Some(pkg_key) = &rule.match_spec.pkg_key
        && pkg_key.trim().is_empty()
    {
        return Err(ConfigError::Validation(format!(
            "rule #{index} match.pkgKey must not be empty"
        )));
    }
    if let Some(pattern) = &rule.match_spec.regex {
        if pattern.trim().is_empty() {
            return Err(ConfigError::Validation(format!(
                "rule #{index} match.regex must not be empty"
            )));
        }
        Regex::new(pattern).map_err(|source| ConfigError::InvalidRegex {
            index,
            pattern: pattern.clone(),
            source,
        })?;
    }
    if !rule.has_effect() {
        return Err(ConfigError::Validation(format!(
            "rule #{index} must specify at least one of mode, quietHost, minCores, maxCores, or maxRetries"
        )));
    }
    if rule.quiet_host == Some(true) && rule.mode != Some(ScheduleMode::Exclusive) {
        return Err(ConfigError::Validation(format!(
            "rule #{index} sets quietHost = true without mode = \"exclusive\""
        )));
    }
    if let Some(min_c) = rule.min_cores
        && !min_c.is_valid()
    {
        return Err(ConfigError::Validation(format!(
            "rule #{index} has invalid minCores: {min_c}"
        )));
    }
    if let Some(max_c) = rule.max_cores
        && !max_c.is_valid()
    {
        return Err(ConfigError::Validation(format!(
            "rule #{index} has invalid maxCores: {max_c}"
        )));
    }
    if let (Some(min_c), Some(max_c)) = (rule.min_cores, rule.max_cores)
        && min_c.same_unit_gt(max_c) == Some(true)
    {
        return Err(ConfigError::Validation(format!(
            "rule #{index} minCores ({min_c}) > maxCores ({max_c})"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::types::DaemonConfig;

    fn caps(threads: u16, mem_bytes: u64, static_users: Option<u16>) -> HostCapabilities {
        HostCapabilities {
            host_threads: threads,
            mem_total_bytes: mem_bytes,
            daemon: DaemonConfig {
                build_users_group: static_users.map(|_| "nixbld".to_owned()),
                static_build_users: static_users,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn missing_default_policy_returns_auto_scaled_defaults() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("policy.json");

        let cfg =
            PolicyConfig::load_from_path_or_default(&missing, false, &PolicyOverrides::default())
                .unwrap();

        assert!(cfg.auto_apply_profiles);
        assert_eq!(cfg.budgets, BudgetsConfig::default());
        assert_eq!(cfg.budgets.resolved_green_cores(4), 4);
        assert_eq!(cfg.budgets.resolved_solo_cores(4), 4);
        assert_eq!(cfg.budgets.resolved_yellow_cores(4), 2);
        assert_eq!(cfg.budgets.resolved_green_cores(8), 7);
        assert_eq!(cfg.budgets.resolved_solo_cores(8), 8);
        assert_eq!(cfg.budgets.resolved_yellow_cores(8), 4);
        assert_eq!(cfg.budgets.resolved_green_cores(12), 11);
        assert_eq!(cfg.budgets.resolved_yellow_cores(12), 6);
        assert_eq!(cfg.budgets.resolved_green_cores(16), 15);
        assert_eq!(cfg.budgets.resolved_yellow_cores(16), 8);
        assert_eq!(cfg.budgets.resolved_green_cores(24), 23);
        assert_eq!(cfg.budgets.resolved_yellow_cores(24), 12);
        assert_eq!(cfg.budgets.resolved_green_cores(32), 30);
        assert_eq!(cfg.budgets.resolved_solo_cores(32), 32);
        assert_eq!(cfg.budgets.resolved_yellow_cores(32), 16);
        assert_eq!(cfg.budgets.resolved_green_cores(48), 45);
        assert_eq!(cfg.budgets.resolved_yellow_cores(48), 24);
        assert_eq!(cfg.budgets.resolved_green_cores(64), 60);
        assert_eq!(cfg.budgets.resolved_yellow_cores(64), 32);
        assert_eq!(cfg.budgets.resolved_green_cores(128), 124);
        assert_eq!(cfg.budgets.resolved_solo_cores(128), 128);
        assert_eq!(cfg.budgets.resolved_yellow_cores(128), 64);

        // Decoupled yellow budget still clamps to explicit `cores` when `cores < T / 2`.
        let tight = BudgetsConfig {
            cores: Some(CoreSpec::Absolute(8)),
            ..Default::default()
        };
        assert_eq!(tight.resolved_yellow_cores(32), 8);

        assert_eq!(cfg.quiet_gate.resolved_max_cpu_busy_ratio(), 0.15);
        assert_eq!(cfg.quiet_gate.resolved_max_cpu_psi_some10(), 5.0);
        assert_eq!(cfg.quiet_gate.max_load_avg_1m, None);
        assert_eq!(cfg.quiet_gate.max_wait_seconds, 180);
        assert_eq!(cfg.retry.default_max_retries, 2);
        assert!(cfg.rules.is_empty());
    }

    #[test]
    fn auto_max_jobs_matches_unified_rounded_gib_and_uid_cap_table() {
        let b = BudgetsConfig::default();
        let gib_f = |g: f64| (g * GIB as f64) as u64;

        assert_eq!(b.resolved_max_jobs(&caps(4, gib_f(7.6), Some(32))), 2);
        assert_eq!(b.resolved_max_jobs(&caps(8, gib_f(15.5), Some(32))), 4);
        assert_eq!(b.resolved_max_jobs(&caps(16, gib_f(15.5), Some(32))), 4);
        assert_eq!(b.resolved_max_jobs(&caps(32, gib_f(15.5), Some(32))), 4);
        assert_eq!(b.resolved_max_jobs(&caps(32, 128 * GIB, Some(32))), 8);
        assert_eq!(b.resolved_max_jobs(&caps(32, 256 * GIB, Some(32))), 8);
        assert_eq!(b.resolved_max_jobs(&caps(64, 256 * GIB, Some(32))), 16);
        assert_eq!(b.resolved_max_jobs(&caps(128, 512 * GIB, Some(32))), 32);
        assert_eq!(b.resolved_max_jobs(&caps(128, 512 * GIB, Some(12))), 12);

        let mut auto_uid_caps = caps(128, 512 * GIB, Some(8));
        auto_uid_caps.daemon.auto_allocate_uids = true;
        assert_eq!(b.resolved_max_jobs(&auto_uid_caps), 32);
    }

    #[test]
    fn solo_cores_precedence_respects_explicit_cores_and_solo_cores() {
        let mut b = BudgetsConfig::default();
        assert_eq!(b.resolved_solo_cores(32), 32);

        b.cores = Some(CoreSpec::Absolute(16));
        assert_eq!(b.resolved_green_cores(32), 16);
        assert_eq!(b.resolved_solo_cores(32), 16);

        b.solo_cores = Some(CoreSpec::Percent(100.0));
        assert_eq!(b.resolved_green_cores(32), 16);
        assert_eq!(b.resolved_solo_cores(32), 32);
    }

    #[test]
    fn missing_explicit_policy_returns_io_error() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("explicit.json");

        let err = PolicyConfig::load(&PolicyOverrides {
            config_path: Some(missing),
            ..Default::default()
        })
        .unwrap_err();
        assert!(matches!(err, ConfigError::Io { .. }));
    }

    #[test]
    fn parses_greenfield_json_and_applies_cli_overrides() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("policy.json");
        std::fs::write(
            &path,
            r#"{
              "autoApplyProfiles": true,
              "budgets": {
                "cores": "85%",
                "soloCores": "100%",
                "yellowCoreBudget": "50%",
                "maxConcurrentJobs": 8
              },
              "quietGate": {
                "maxCpuBusyRatio": 0.2,
                "maxCpuPsiSome10": 6.0,
                "maxWaitSeconds": 150
              },
              "retry": { "defaultMaxRetries": 2 },
              "rules": [
                { "match": { "pkgKey": "firefox-unwrapped" }, "mode": "exclusive", "quietHost": true },
                { "match": { "pkgKey": "python3-torch+cuda" }, "maxCores": "50%" },
                { "match": { "pname": "chromium" }, "mode": "exclusive", "quietHost": false, "minCores": 4, "maxCores": 24, "maxRetries": 1 }
              ]
            }"#,
        )
        .unwrap();

        let overrides = PolicyOverrides {
            config_path: Some(path),
            cores: Some(CoreSpec::Absolute(20)),
            solo_cores: Some(CoreSpec::Absolute(28)),
            max_jobs: Some(4),
            auto_apply_profiles: Some(false),
            max_retries: Some(3),
            quiet_max_load_avg_1m: Some(2.5),
            quiet_max_wait_seconds: Some(90),
            ..Default::default()
        };
        let cfg = PolicyConfig::load(&overrides).unwrap();

        assert!(!cfg.auto_apply_profiles);
        assert_eq!(cfg.budgets.cores, Some(CoreSpec::Absolute(20)));
        assert_eq!(cfg.budgets.solo_cores, Some(CoreSpec::Absolute(28)));
        assert_eq!(cfg.budgets.max_concurrent_jobs, Some(4));
        assert_eq!(cfg.retry.default_max_retries, 3);
        assert_eq!(cfg.quiet_gate.max_cpu_busy_ratio, None);
        assert_eq!(cfg.quiet_gate.max_load_avg_1m, Some(2.5));
        assert_eq!(cfg.quiet_gate.max_wait_seconds, 90);
        assert_eq!(cfg.rules.len(), 3);
        assert_eq!(cfg.rules[1].max_cores, Some(CoreSpec::Percent(50.0)));
    }

    #[test]
    fn rejects_unknown_json_fields_and_legacy_classes() {
        for raw in [
            r#"{"autoApplyProfile": true}"#,
            r#"{"classes": {"normal": {"maxCores": 8}}}"#,
            r#"{"pgoGuard": {"maxLoadAvg1m": 4.0}}"#,
            r#"{"budgets": {"core": 16}}"#,
            r#"{"quietGate": {"maxLoad": 4.0}}"#,
            r#"{"rules":[{"match":{"pname":"a","bogus":true},"mode":"parallel"}]}"#,
        ] {
            assert!(
                matches!(
                    PolicyConfig::from_json_str(raw),
                    Err(ConfigError::Parse { .. })
                ),
                "expected parse error for {raw}"
            );
        }
    }

    #[test]
    fn validation_rejects_xor_violations_empty_rules_quiet_host_and_bounds() {
        for raw in [
            r#"{"rules":[{"match":{},"mode":"exclusive"}]}"#,
            r#"{"rules":[{"match":{"pname":"a","pkgKey":"a"},"mode":"exclusive"}]}"#,
            r#"{"rules":[{"match":{"pname":"a","regex":"^a"},"mode":"exclusive"}]}"#,
            r#"{"rules":[{"match":{"pkgKey":"a"}}]}"#,
            r#"{"rules":[{"match":{"pkgKey":"a"},"mode":"parallel","quietHost":true}]}"#,
            r#"{"rules":[{"match":{"pkgKey":"a"},"quietHost":true}]}"#,
            r#"{"rules":[{"match":{"pkgKey":"a"},"minCores":16,"maxCores":8}]}"#,
            r#"{"rules":[{"match":{"pkgKey":"a"},"minCores":"75%","maxCores":"50%"}]}"#,
            r#"{"budgets":{"cores":16,"yellowCoreBudget":20}}"#,
            r#"{"budgets":{"cores":"50%","yellowCoreBudget":"75%"}}"#,
            r#"{"budgets":{"maxConcurrentJobs":0}}"#,
            r#"{"quietGate":{"maxCpuBusyRatio":0.15,"maxLoadAvg1m":4.0}}"#,
            r#"{"quietGate":{"maxCpuBusyRatio":1.5}}"#,
            r#"{"quietGate":{"maxCpuPsiSome10":0.0}}"#,
        ] {
            assert!(
                matches!(
                    PolicyConfig::from_json_str(raw),
                    Err(ConfigError::Validation(_))
                ),
                "expected validation error for {raw}"
            );
        }

        assert!(matches!(
            PolicyConfig::from_json_str(
                r#"{"rules":[{"match":{"regex":"[unclosed"},"mode":"exclusive"}]}"#
            ),
            Err(ConfigError::InvalidRegex { .. })
        ));

        let mixed = PolicyConfig::from_json_str(
            r#"{"rules":[{"match":{"pkgKey":"a"},"minCores":16,"maxCores":"25%"}]}"#,
        )
        .unwrap();
        assert!(mixed.validate_for_host(32).is_err());
        assert!(mixed.validate_for_host(64).is_ok());

        let mixed_budget =
            PolicyConfig::from_json_str(r#"{"budgets":{"cores":8,"yellowCoreBudget":"50%"}}"#)
                .unwrap();
        assert!(mixed_budget.validate_for_host(32).is_err());
        assert!(mixed_budget.validate_for_host(16).is_ok());
    }

    #[test]
    fn seed_profiles_deserializes_and_rejects_empty_paths() {
        let cfg = PolicyConfig::from_json_str(
            r#"{"seedProfiles":["/etc/nix-pacer/seed-1.json","/nix/store/abc-seed.json"]}"#,
        )
        .unwrap();
        assert_eq!(
            cfg.seed_profiles,
            vec![
                PathBuf::from("/etc/nix-pacer/seed-1.json"),
                PathBuf::from("/nix/store/abc-seed.json"),
            ]
        );

        for bad in [r#"{"seedProfiles":[""]}"#, r#"{"seedProfiles":["   "]}"#] {
            assert!(
                matches!(
                    PolicyConfig::from_json_str(bad),
                    Err(ConfigError::Validation(_))
                ),
                "expected validation error for {bad}"
            );
        }
    }
}
