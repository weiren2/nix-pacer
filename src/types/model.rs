use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use super::{GIB, MIB};

#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "kebab-case")]
pub enum ScheduleMode {
    Fetch,
    Serial,
    #[default]
    Parallel,
    Flaky,
    Exclusive,
}

string_enum!(ScheduleMode, "ScheduleMode" {
    Fetch => "fetch",
    Serial => "serial",
    Parallel => "parallel",
    Flaky => "flaky",
    Exclusive => "exclusive",
});

impl ScheduleMode {
    pub const ALL: [Self; 5] = [
        Self::Fetch,
        Self::Serial,
        Self::Parallel,
        Self::Flaky,
        Self::Exclusive,
    ];

    pub const fn is_exclusive(self) -> bool {
        matches!(self, Self::Exclusive)
    }

    pub const fn is_single_core(self) -> bool {
        matches!(self, Self::Fetch | Self::Serial)
    }

    pub const fn is_safety_upgrade(self) -> bool {
        matches!(self, Self::Exclusive | Self::Flaky)
    }
}

#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "kebab-case")]
pub enum Accelerator {
    #[default]
    None,
    Cuda,
    Rocm,
}

string_enum!(Accelerator, "Accelerator" {
    None => "none",
    Cuda => "cuda",
    Rocm => "rocm",
});

impl Accelerator {
    pub const ALL: [Self; 3] = [Self::None, Self::Cuda, Self::Rocm];

    pub const fn is_gpu(self) -> bool {
        !matches!(self, Self::None)
    }

    pub const fn pkg_key_suffix(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Cuda => Some("+cuda"),
            Self::Rocm => Some("+rocm"),
        }
    }
}

/// Phases strictly after compilation, linking, testing, and installation where outputs are only
/// patched, stripped, or archived. Explicitly excludes `installPhase`, which can run heavy
/// parallel compilation or documentation generation.
pub fn is_safe_tail_phase(phase: Option<&str>) -> bool {
    matches!(
        phase,
        Some("fixupPhase" | "distPhase" | "stripPhase" | "pythonOutputDistPhase")
    )
}

/// Phases that execute real compilation, testing, installation, or configuration work and
/// therefore exit a previously entered safe tail phase.
///
/// Intentionally excludes `pre*`/`post*` sub-hooks (such as `postPatchMkspecs` or `postFixup`)
/// and unrecognized packaging hooks so entering `fixupPhase` keeps `ActiveBuild::in_safe_tail`
/// active across benign post-fixup hooks while still restoring full core/memory accounting if a
/// derivation transitions into `installCheckPhase`, `pytestCheckPhase`, `buildPhase`, etc.
pub fn is_compute_reentry_phase(phase: Option<&str>) -> bool {
    let Some(name) = phase else {
        return false;
    };
    if is_safe_tail_phase(Some(name)) {
        return false;
    }
    let is_prefixed_hook = |prefix: &str| {
        name.strip_prefix(prefix)
            .and_then(|rest| rest.chars().next())
            .is_some_and(|c| c.is_ascii_uppercase())
    };
    if is_prefixed_hook("pre") || is_prefixed_hook("post") {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "build"
            | "compile"
            | "check"
            | "test"
            | "tests"
            | "install"
            | "installcheck"
            | "configure"
            | "unpack"
    ) || lower.ends_with("buildphase")
        || lower.ends_with("buildhook")
        || lower.ends_with("compilephase")
        || lower.ends_with("checkphase")
        || lower.ends_with("checkhook")
        || lower.ends_with("testphase")
        || lower.ends_with("testsphase")
        || lower.ends_with("testhook")
        || lower.ends_with("installphase")
        || lower.ends_with("installhook")
        || lower.ends_with("configurephase")
        || lower.ends_with("configurehook")
        || lower.ends_with("unpackphase")
        || lower.ends_with("profilingphase")
}

/// Two-parameter per-build wall-time model:
/// `T(c) = serial_sec + parallel_work_sec / min(c, max_useful_cores)`.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildTiming {
    pub serial_sec: f64,
    pub parallel_work_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_useful_cores: Option<u16>,
}

impl BuildTiming {
    fn effective_cores(&self, cores: u16) -> u16 {
        let c = cores.max(1);
        match self.max_useful_cores {
            Some(cap) => c.min(cap.max(1)),
            None => c,
        }
    }

    fn sanitized_serial(&self) -> f64 {
        if self.serial_sec.is_finite() && self.serial_sec > 0.0 {
            self.serial_sec
        } else {
            0.0
        }
    }

    fn sanitized_parallel(&self) -> f64 {
        if self.parallel_work_sec.is_finite() && self.parallel_work_sec > 0.0 {
            self.parallel_work_sec
        } else {
            0.0
        }
    }

    pub fn wall_sec_at(&self, cores: u16) -> f64 {
        let eff = self.effective_cores(cores);
        self.sanitized_serial() + self.sanitized_parallel() / f64::from(eff)
    }

    /// Wall-time reduction (seconds) gained by adding one core beyond `cores`.
    /// Returns `0.0` once `cores >= max_useful_cores`.
    pub fn marginal_time_saved(&self, cores: u16) -> f64 {
        let c = cores.max(1);
        if self.max_useful_cores.is_some_and(|cap| c >= cap.max(1)) {
            return 0.0;
        }
        (self.wall_sec_at(c) - self.wall_sec_at(c.saturating_add(1))).max(0.0)
    }

    /// Ratio of total 1-core work to serial work: `1 + parallel_work_sec / max(serial_sec, 1e-6)`.
    pub fn parallel_ratio(&self) -> f64 {
        let s = self.sanitized_serial().max(1e-6);
        1.0 + self.sanitized_parallel() / s
    }

    /// Largest core count at which core efficiency `T(1) / (c * T(c))` stays at or above `min_eff`:
    /// `floor((serial + parallel) / (min_eff * serial) - parallel / serial)`, clamped to
    /// `1..=max_useful_cores`.
    pub fn cores_at_min_efficiency(&self, min_eff: f64) -> u16 {
        let w = self.sanitized_parallel();
        if w <= 0.0 {
            return 1;
        }
        if !min_eff.is_finite() || min_eff <= 0.0 {
            return self.max_useful_cores.map_or(u16::MAX, |cap| cap.max(1));
        }
        if min_eff >= 1.0 {
            return 1;
        }
        let s = self.sanitized_serial().max(1e-6);
        let raw = ((s + w) / (min_eff * s) - w / s).floor();
        let c = if !raw.is_finite() || raw <= 1.0 {
            1
        } else if raw >= f64::from(u16::MAX) {
            u16::MAX
        } else {
            raw as u16
        };
        match self.max_useful_cores {
            Some(cap) => c.clamp(1, cap.max(1)),
            None => c.max(1),
        }
    }

    pub fn core_work_sec_at(&self, cores: u16) -> f64 {
        let c = cores.max(1);
        f64::from(c) * self.wall_sec_at(c)
    }
}

/// Static initial memory and timing profile used when a package has no empirical history yet.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitialProfile {
    pub base_mem_bytes: u64,
    pub mem_per_core_bytes: u64,
    pub serial_sec: f64,
    pub parallel_work_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_useful_cores: Option<u16>,
}

impl InitialProfile {
    pub const fn predict_mem_bytes(&self, cores: u16) -> u64 {
        self.base_mem_bytes
            .saturating_add(self.mem_per_core_bytes.saturating_mul(cores as u64))
    }

    pub const fn timing(&self) -> BuildTiming {
        BuildTiming {
            serial_sec: self.serial_sec,
            parallel_work_sec: self.parallel_work_sec,
            max_useful_cores: self.max_useful_cores,
        }
    }
}

/// Static derivation classification capturing initial memory, timing, scalability, and fast-lane
/// eligibility before empirical samples exist.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum BuildKind {
    Fetch,
    Lightweight,
    SingleCore,
    LowParallel,
    #[default]
    Standard,
    ParallelTooling,
    BigParallel,
    Cuda,
    Rocm,
    ExclusivePgo,
}

string_enum!(BuildKind, "BuildKind" {
    Fetch => "fetch",
    Lightweight => "lightweight",
    SingleCore => "single-core",
    LowParallel => "low-parallel",
    Standard => "standard",
    ParallelTooling => "parallel-tooling",
    BigParallel => "big-parallel",
    Cuda => "cuda",
    Rocm => "rocm",
    ExclusivePgo => "exclusive-pgo",
});

impl BuildKind {
    pub const ALL: [Self; 10] = [
        Self::Fetch,
        Self::Lightweight,
        Self::SingleCore,
        Self::LowParallel,
        Self::Standard,
        Self::ParallelTooling,
        Self::BigParallel,
        Self::Cuda,
        Self::Rocm,
        Self::ExclusivePgo,
    ];

    pub const fn initial_profile(self) -> InitialProfile {
        match self {
            Self::Fetch => InitialProfile {
                base_mem_bytes: 128 * MIB,
                mem_per_core_bytes: 0,
                serial_sec: 10.0,
                parallel_work_sec: 0.0,
                max_useful_cores: Some(1),
            },
            Self::Lightweight => InitialProfile {
                base_mem_bytes: 128 * MIB,
                mem_per_core_bytes: 0,
                serial_sec: 1.0,
                parallel_work_sec: 0.0,
                max_useful_cores: Some(1),
            },
            Self::SingleCore => InitialProfile {
                base_mem_bytes: 256 * MIB,
                mem_per_core_bytes: 256 * MIB,
                serial_sec: 30.0,
                parallel_work_sec: 0.0,
                max_useful_cores: Some(1),
            },
            Self::LowParallel => InitialProfile {
                base_mem_bytes: 256 * MIB,
                mem_per_core_bytes: 256 * MIB,
                serial_sec: 11.2,
                parallel_work_sec: 3.8,
                max_useful_cores: Some(2),
            },
            Self::Standard => InitialProfile {
                base_mem_bytes: 512 * MIB,
                mem_per_core_bytes: 600 * MIB,
                serial_sec: 22.5,
                parallel_work_sec: 90.0,
                max_useful_cores: None,
            },
            Self::ParallelTooling => InitialProfile {
                base_mem_bytes: 512 * MIB,
                mem_per_core_bytes: 600 * MIB,
                serial_sec: 16.4,
                parallel_work_sec: 114.5,
                max_useful_cores: None,
            },
            Self::BigParallel => InitialProfile {
                base_mem_bytes: GIB,
                mem_per_core_bytes: GIB,
                serial_sec: 60.8,
                parallel_work_sec: 953.2,
                max_useful_cores: None,
            },
            Self::Cuda => InitialProfile {
                base_mem_bytes: 4 * GIB,
                mem_per_core_bytes: 2253 * MIB,
                serial_sec: 405.6,
                parallel_work_sec: 6354.9,
                max_useful_cores: None,
            },
            Self::Rocm => InitialProfile {
                base_mem_bytes: 4 * GIB,
                mem_per_core_bytes: 3277 * MIB,
                serial_sec: 304.2,
                parallel_work_sec: 4766.2,
                max_useful_cores: None,
            },
            Self::ExclusivePgo => InitialProfile {
                base_mem_bytes: 6 * GIB,
                mem_per_core_bytes: 1536 * MIB,
                serial_sec: 608.5,
                parallel_work_sec: 9532.4,
                max_useful_cores: None,
            },
        }
    }

    pub const fn is_lightweight(self) -> bool {
        matches!(self, Self::Lightweight)
    }

    /// Default scalable work fraction used to normalize `log_only` or single-core samples.
    pub const fn default_parallel_fraction(self) -> f64 {
        match self {
            Self::Fetch | Self::Lightweight | Self::SingleCore => 0.0,
            Self::LowParallel => 0.25,
            Self::Standard => 0.80,
            Self::ParallelTooling => 0.875,
            Self::BigParallel | Self::Cuda | Self::Rocm | Self::ExclusivePgo => 0.94,
        }
    }

    pub const fn predict_mem_bytes(self, cores: u16) -> u64 {
        self.initial_profile().predict_mem_bytes(cores)
    }

    pub const fn initial_timing(self) -> BuildTiming {
        self.initial_profile().timing()
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeSource {
    Manual,
    Empirical,
    Heuristic,
    Default,
}

string_enum!(ModeSource, "ModeSource" {
    Manual => "manual",
    Empirical => "empirical",
    Heuristic => "heuristic",
    Default => "default",
});

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid CoreSpec {value:?}: {reason}")]
pub struct CoreSpecParseError {
    pub value: String,
    pub reason: &'static str,
}

/// Polymorphic core specification: either an absolute thread count (`1..=65535`) or a
/// host-relative percentage string (`"50%"`, `"87.5%"`, strictly in `(0, 100]`).
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum CoreSpec {
    Absolute(u16),
    Percent(f64),
}

impl CoreSpec {
    pub fn is_valid(self) -> bool {
        match self {
            Self::Absolute(n) => n >= 1,
            Self::Percent(pct) => pct.is_finite() && pct > 0.0 && pct <= 100.0,
        }
    }

    pub fn resolve(self, host_threads: u16) -> u16 {
        let threads = host_threads.max(1);
        match self {
            Self::Absolute(n) => n.max(1),
            Self::Percent(pct) => {
                let pct = if pct.is_finite() {
                    pct.clamp(0.0, 100.0)
                } else {
                    0.0
                };
                let scaled = ((f64::from(threads) * pct) / 100.0).round() as u32;
                scaled.clamp(1, u32::from(threads)) as u16
            }
        }
    }

    pub fn same_unit_gt(self, other: Self) -> Option<bool> {
        match (self, other) {
            (Self::Absolute(a), Self::Absolute(b)) => Some(a > b),
            (Self::Percent(a), Self::Percent(b)) => Some(a > b),
            _ => None,
        }
    }

    fn parse_percent_str(s: &str) -> std::result::Result<Self, CoreSpecParseError> {
        let Some(num) = s.strip_suffix('%') else {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "expected percentage ending in '%'",
            });
        };
        if !is_strict_unsigned_decimal(num) {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "percentage must be a positive decimal in (0, 100] followed by '%'",
            });
        }
        let Ok(pct) = num.parse::<f64>() else {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "invalid percentage number",
            });
        };
        if !pct.is_finite() || pct <= 0.0 || pct > 100.0 {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "percentage must be within (0, 100]",
            });
        }
        Ok(Self::Percent(pct))
    }
}

fn is_strict_unsigned_decimal(s: &str) -> bool {
    let (int_part, frac_part) = match s.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (s, None),
    };
    let int_ok = match int_part.as_bytes() {
        [] => false,
        [b'0'] => true,
        [first, rest @ ..] => (b'1'..=b'9').contains(first) && rest.iter().all(u8::is_ascii_digit),
    };
    let frac_ok = match frac_part {
        None => true,
        Some(f) => !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()),
    };
    int_ok && frac_ok
}

impl fmt::Display for CoreSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absolute(n) => write!(f, "{n}"),
            Self::Percent(pct) => write!(f, "{pct}%"),
        }
    }
}

impl FromStr for CoreSpec {
    type Err = CoreSpecParseError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        if s.ends_with('%') {
            return Self::parse_percent_str(s);
        }
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "expected integer in 1..=65535 or percentage string like \"50%\"",
            });
        }
        let n = s.parse::<u16>().map_err(|_| CoreSpecParseError {
            value: s.to_owned(),
            reason: "integer must be within 1..=65535",
        })?;
        if n == 0 {
            return Err(CoreSpecParseError {
                value: s.to_owned(),
                reason: "core count must be >= 1",
            });
        }
        Ok(Self::Absolute(n))
    }
}

impl Serialize for CoreSpec {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match *self {
            Self::Absolute(n) => serializer.serialize_u16(n),
            Self::Percent(pct) => serializer.serialize_str(&format!("{pct}%")),
        }
    }
}

impl<'de> Deserialize<'de> for CoreSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct CoreSpecVisitor;

        impl de::Visitor<'_> for CoreSpecVisitor {
            type Value = CoreSpec;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an integer in 1..=65535 or a percentage string like \"50%\"")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                if (1..=u64::from(u16::MAX)).contains(&v) {
                    Ok(CoreSpec::Absolute(v as u16))
                } else {
                    Err(E::invalid_value(de::Unexpected::Unsigned(v), &self))
                }
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                if (1..=i64::from(u16::MAX)).contains(&v) {
                    Ok(CoreSpec::Absolute(v as u16))
                } else {
                    Err(E::invalid_value(de::Unexpected::Signed(v), &self))
                }
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                CoreSpec::parse_percent_str(v).map_err(|err| E::custom(err.to_string()))
            }
        }

        deserializer.deserialize_any(CoreSpecVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{SwapKind, safe_retry_cap};

    #[test]
    fn core_spec_json_and_from_str_validation_and_resolution() {
        assert_eq!(
            serde_json::from_str::<CoreSpec>("16").unwrap(),
            CoreSpec::Absolute(16)
        );
        assert_eq!(
            serde_json::from_str::<CoreSpec>("\"50%\"").unwrap(),
            CoreSpec::Percent(50.0)
        );
        assert_eq!(
            serde_json::from_str::<CoreSpec>("\"87.5%\"").unwrap(),
            CoreSpec::Percent(87.5)
        );
        assert_eq!(
            serde_json::from_str::<CoreSpec>("\"0.5%\"").unwrap(),
            CoreSpec::Percent(0.5)
        );
        assert_eq!(
            serde_json::from_str::<CoreSpec>("\"100%\"").unwrap(),
            CoreSpec::Percent(100.0)
        );

        assert_eq!(
            serde_json::to_string(&CoreSpec::Absolute(24)).unwrap(),
            "24"
        );
        assert_eq!(
            serde_json::to_string(&CoreSpec::Percent(50.0)).unwrap(),
            "\"50%\""
        );

        for bad in [
            "0",
            "-1",
            "65536",
            "1.5",
            "\"0%\"",
            "\"0.0%\"",
            "\"100.1%\"",
            "\"-5%\"",
            "\"16\"",
            "\"05%\"",
            "\".5%\"",
            "\"50.%\"",
            "\"NaN%\"",
            "\"\"",
        ] {
            assert!(
                serde_json::from_str::<CoreSpec>(bad).is_err(),
                "expected {bad} to fail CoreSpec deserialization"
            );
        }

        assert_eq!(CoreSpec::from_str("8").unwrap(), CoreSpec::Absolute(8));
        assert_eq!(CoreSpec::from_str("50%").unwrap(), CoreSpec::Percent(50.0));
        assert!(CoreSpec::from_str("0").is_err());
        assert!(CoreSpec::from_str("0%").is_err());
        assert!(CoreSpec::from_str("101%").is_err());

        assert_eq!(CoreSpec::Absolute(12).resolve(32), 12);
        assert_eq!(CoreSpec::Percent(50.0).resolve(32), 16);
        assert_eq!(CoreSpec::Percent(87.5).resolve(32), 28);
        assert_eq!(CoreSpec::Percent(100.0).resolve(32), 32);
        assert_eq!(CoreSpec::Percent(1.0).resolve(4), 1);
        assert_eq!(CoreSpec::Percent(50.0).resolve(0), 1);
    }

    #[test]
    fn sql_enum_roundtrips_and_build_kinds() {
        for mode in ScheduleMode::ALL {
            assert_eq!(ScheduleMode::from_str(mode.as_str()).unwrap(), mode);
        }
        for accel in Accelerator::ALL {
            assert_eq!(Accelerator::from_str(accel.as_str()).unwrap(), accel);
        }
        for kind in BuildKind::ALL {
            assert_eq!(BuildKind::from_str(kind.as_str()).unwrap(), kind);
            let prof = kind.initial_profile();
            assert!(prof.base_mem_bytes > 0);
            assert!(prof.serial_sec > 0.0);
            assert!(prof.parallel_work_sec >= 0.0);
            assert!((0.0..=1.0).contains(&kind.default_parallel_fraction()));
        }
        for src in [
            ModeSource::Manual,
            ModeSource::Empirical,
            ModeSource::Heuristic,
            ModeSource::Default,
        ] {
            assert_eq!(ModeSource::from_str(src.as_str()).unwrap(), src);
        }
        for kind in [
            SwapKind::None,
            SwapKind::DiskOnly,
            SwapKind::ZramOnly,
            SwapKind::Hybrid,
        ] {
            assert_eq!(SwapKind::from_str(kind.as_str()).unwrap(), kind);
        }

        assert!(BuildKind::Lightweight.is_lightweight());
        assert!(!BuildKind::Fetch.is_lightweight());
        assert!(!BuildKind::SingleCore.is_lightweight());
        assert!(!BuildKind::Standard.is_lightweight());

        assert_eq!(
            BuildKind::Cuda.predict_mem_bytes(10),
            4 * GIB + 10 * 2253 * MIB
        );
        assert!((BuildKind::Cuda.initial_timing().wall_sec_at(8) - 1200.0).abs() < 0.1);
        assert_eq!(BuildKind::Lightweight.predict_mem_bytes(1), 128 * MIB);
        assert_eq!(BuildKind::Lightweight.predict_mem_bytes(16), 128 * MIB);
        assert_eq!(BuildKind::Lightweight.initial_profile().serial_sec, 1.0);
        assert_eq!(
            BuildKind::LowParallel.initial_profile().max_useful_cores,
            Some(2)
        );
        assert_eq!(BuildKind::Standard.default_parallel_fraction(), 0.80);
        assert_eq!(
            BuildKind::ParallelTooling.default_parallel_fraction(),
            0.875
        );
        assert_eq!(BuildKind::BigParallel.default_parallel_fraction(), 0.94);

        assert_eq!(safe_retry_cap(1), 1);
        assert_eq!(safe_retry_cap(4), 2);
        assert_eq!(safe_retry_cap(8), 2);
        assert_eq!(safe_retry_cap(16), 4);
        assert_eq!(safe_retry_cap(32), 8);
        assert_eq!(safe_retry_cap(128), 8);
    }

    #[test]
    fn build_timing_wall_marginal_efficiency_and_work() {
        let standard = BuildKind::Standard.initial_timing();
        assert!((standard.wall_sec_at(1) - 112.5).abs() < 1e-9);
        assert!((standard.wall_sec_at(4) - 45.0).abs() < 1e-9);
        assert!((standard.parallel_ratio() - 5.0).abs() < 1e-9);
        assert!((standard.marginal_time_saved(1) - 45.0).abs() < 1e-9);
        assert!((standard.marginal_time_saved(4) - (45.0 - 40.5)).abs() < 1e-9);
        assert_eq!(standard.cores_at_min_efficiency(0.60), 4);
        assert!((standard.core_work_sec_at(4) - 180.0).abs() < 1e-9);

        let capped = BuildTiming {
            serial_sec: 10.0,
            parallel_work_sec: 120.0,
            max_useful_cores: Some(4),
        };
        assert!((capped.wall_sec_at(4) - 40.0).abs() < 1e-9);
        assert!((capped.wall_sec_at(16) - 40.0).abs() < 1e-9);
        assert_eq!(capped.marginal_time_saved(4), 0.0);
        assert_eq!(capped.marginal_time_saved(8), 0.0);
        assert!(capped.marginal_time_saved(3) > 0.0);
        assert_eq!(capped.cores_at_min_efficiency(0.60), 4);

        let serial = BuildKind::SingleCore.initial_timing();
        assert_eq!(serial.wall_sec_at(1), 30.0);
        assert_eq!(serial.wall_sec_at(16), 30.0);
        assert_eq!(serial.marginal_time_saved(1), 0.0);
        assert_eq!(serial.parallel_ratio(), 1.0);
        assert_eq!(serial.cores_at_min_efficiency(0.60), 1);
        assert_eq!(serial.cores_at_min_efficiency(0.20), 1);
    }

    #[test]
    fn compute_reentry_phase_matches_compute_and_skips_post_fixup_hooks() {
        for reentry in [
            "buildPhase",
            "build",
            "compilePhase",
            "ninjaBuildPhase",
            "cargoBuildHook",
            "checkPhase",
            "installCheckPhase",
            "pytestCheckPhase",
            "mesonCheckPhase",
            "cargoCheckHook",
            "installPhase",
            "configurePhase",
            "cmakeConfigurePhase",
            "mesonConfigurePhase",
            "unpackPhase",
        ] {
            assert!(
                is_compute_reentry_phase(Some(reentry)),
                "expected compute reentry for {reentry}"
            );
        }
        for non_reentry in [
            "fixupPhase",
            "distPhase",
            "stripPhase",
            "pythonOutputDistPhase",
            "postPatchMkspecs",
            "postFixup",
            "preDist",
            "wrapQtAppsHook",
            "autoPatchelfHook",
        ] {
            assert!(
                !is_compute_reentry_phase(Some(non_reentry)),
                "expected non-reentry for {non_reentry}"
            );
        }
        assert!(!is_compute_reentry_phase(None));
    }
}
