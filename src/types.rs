use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * 1024 * 1024;
/// Minimum memory forecast held for an active build in a safe tail phase (`fixupPhase`,
/// `stripPhase`, `distPhase`, `pythonOutputDistPhase`) so admission headroom and active-wait
/// RAM recovery share a single source of truth.
pub const SAFE_TAIL_MIN_HELD_RAM_BYTES: u64 = 512 * MIB;

/// Current Unix wall-clock timestamp in whole seconds.
pub fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().min(i64::MAX as u64) as i64)
        .unwrap_or(0)
}

/// Current Unix wall-clock timestamp in milliseconds.
pub fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Host-scaled concurrency cap for flaky/retryable derivations: `clamp(T / 4, 2, 8)` bounded by `T`.
pub const fn safe_retry_cap(host_threads: u16) -> u16 {
    let t = if host_threads == 0 { 1 } else { host_threads };
    let quarter = t / 4;
    let clamped = if quarter < 2 {
        2
    } else if quarter > 8 {
        8
    } else {
        quarter
    };
    if clamped > t { t } else { clamped }
}

/// Dynamic memory-heaviness threshold: `max(min(2 GiB, 0.25 * M), 0.125 * M)`.
pub const fn heavy_mem_threshold_bytes(mem_total_bytes: u64) -> u64 {
    let quarter = mem_total_bytes / 4;
    let floor = if quarter < 2 * GIB { quarter } else { 2 * GIB };
    let eighth = mem_total_bytes / 8;
    if floor > eighth { floor } else { eighth }
}

macro_rules! string_newtype {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

macro_rules! string_enum {
    ($name:ident, $kind:literal { $($variant:ident => $str:literal),+ $(,)? }) => {
        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $str,)+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = EnumParseError;

            fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
                match s {
                    $($str => Ok(Self::$variant),)+
                    other => Err(EnumParseError {
                        kind: $kind,
                        value: other.to_owned(),
                    }),
                }
            }
        }
    };
}

string_newtype!(DrvPath);
string_newtype!(StorePath);
string_newtype!(PkgKey);

impl DrvPath {
    /// Extracts the 32-character Nix store hash prefix used in `nix-build@<hash>-<uid>` cgroups.
    pub fn hash_part(&self) -> Option<&str> {
        let base = self.0.rsplit('/').next()?;
        let (hash, _) = base.split_once('-')?;
        (hash.len() == 32).then_some(hash)
    }

    pub fn drv_name(&self) -> &str {
        let base = self.0.rsplit('/').next().unwrap_or(&self.0);
        let without_hash = match base.split_once('-') {
            Some((hash, rest)) if hash.len() == 32 => rest,
            _ => base,
        };
        without_hash.strip_suffix(".drv").unwrap_or(without_hash)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} value: {value:?}")]
pub struct EnumParseError {
    pub kind: &'static str,
    pub value: String,
}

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

    /// Predicted wall time in seconds when given `cores` threads.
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

    /// Total core-seconds occupied by this build when assigned `cores` threads.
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

    /// Resolves this spec against `host_threads`, always returning at least `1`.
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

    /// Compares two specs when both use the same unit; returns `None` for mixed units.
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

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SwapKind {
    #[default]
    None,
    DiskOnly,
    ZramOnly,
    Hybrid,
}

string_enum!(SwapKind, "SwapKind" {
    None => "none",
    DiskOnly => "disk_only",
    ZramOnly => "zram_only",
    Hybrid => "hybrid",
});

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwapInfo {
    pub disk_total_bytes: u64,
    pub disk_used_bytes: u64,
    pub zram_total_bytes: u64,
    pub zram_used_bytes: u64,
    pub zram_mem_used_bytes: u64,
    pub zswap_enabled: bool,
}

impl SwapInfo {
    pub const fn kind(&self) -> SwapKind {
        match (self.disk_total_bytes > 0, self.zram_total_bytes > 0) {
            (false, false) => SwapKind::None,
            (true, false) => SwapKind::DiskOnly,
            (false, true) => SwapKind::ZramOnly,
            (true, true) => SwapKind::Hybrid,
        }
    }

    pub const fn disk_free_bytes(&self) -> u64 {
        self.disk_total_bytes.saturating_sub(self.disk_used_bytes)
    }

    pub const fn zram_free_bytes(&self) -> u64 {
        self.zram_total_bytes.saturating_sub(self.zram_used_bytes)
    }

    pub fn disk_swap_used_ratio(&self) -> Option<f64> {
        if self.disk_total_bytes == 0 {
            None
        } else {
            Some((self.disk_used_bytes as f64 / self.disk_total_bytes as f64).clamp(0.0, 1.0))
        }
    }

    pub fn zram_used_ratio(&self) -> Option<f64> {
        if self.zram_total_bytes == 0 {
            None
        } else {
            Some((self.zram_used_bytes as f64 / self.zram_total_bytes as f64).clamp(0.0, 1.0))
        }
    }

    /// Off-RAM spill headroom for solo builds; strictly excludes in-RAM zram devices.
    pub fn solo_swap_headroom_bytes(&self) -> u64 {
        if self.disk_total_bytes == 0 {
            return 0;
        }
        let swap_floor = (self.disk_total_bytes as f64 * 0.15) as u64;
        self.disk_free_bytes().saturating_sub(swap_floor) / 2
    }

    /// Fraction of cgroup `memory.swap.current` residing in physical RAM via zram.
    /// Falls back to a 0.5 compression estimate when `mm_stat` is hidden by container sysfs.
    pub fn zram_ram_factor(&self) -> f64 {
        if self.zram_used_bytes == 0 {
            return 0.0;
        }
        let total_used = self.zram_used_bytes.saturating_add(self.disk_used_bytes);
        if total_used == 0 {
            return 0.0;
        }
        let effective_zram_mem = if self.zram_mem_used_bytes > 0 {
            self.zram_mem_used_bytes as f64
        } else {
            self.zram_used_bytes as f64 * 0.5
        };
        (effective_zram_mem / total_used as f64).clamp(0.0, 1.0)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonConfig {
    pub use_cgroups: Option<bool>,
    pub cgroups_experimental_enabled: Option<bool>,
    pub auto_allocate_uids: bool,
    pub build_users_group: Option<String>,
    pub static_build_users: Option<u16>,
    pub cores: u16,
    pub max_jobs: Option<u16>,
    pub has_remote_builders: bool,
}

impl DaemonConfig {
    /// Effective daemon cgroup support: requires `use-cgroups = true` and `cgroups` not disabled
    /// in `experimental-features`.
    pub const fn effective_use_cgroups(&self) -> Option<bool> {
        match (self.use_cgroups, self.cgroups_experimental_enabled) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), _) => Some(true),
            (None, _) => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostCapabilities {
    pub host_threads: u16,
    #[serde(default)]
    pub online_threads: u16,
    pub mem_total_bytes: u64,
    pub swap_kind: SwapKind,
    pub zfs_present: bool,
    pub psi_mem_io_available: bool,
    pub psi_cpu_available: bool,
    pub dedicated_build_slice: bool,
    pub cgroup_attribution_available: bool,
    pub daemon: DaemonConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_cpu_weight: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_slice_cpu_weight: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_nice: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_cpu_sched_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_io_weight: Option<u64>,
}

impl HostCapabilities {
    pub fn with_daemon(mut self, daemon: DaemonConfig) -> Self {
        self.daemon = daemon;
        self
    }

    /// Online host CPU thread count (unconstrained by build cpuset), falling back to
    /// `host_threads` when unset/0.
    pub const fn effective_online_threads(&self) -> u16 {
        if self.online_threads > 0 {
            self.online_threads
        } else if self.host_threads > 0 {
            self.host_threads
        } else {
            1
        }
    }

    /// Static `nix-daemon` build-user pool cap; `None` when UIDs are dynamically allocated or
    /// `build-users-group` is empty.
    pub fn effective_uid_cap(&self) -> Option<u16> {
        if self.daemon.auto_allocate_uids {
            return None;
        }
        if matches!(
            self.daemon.build_users_group.as_deref(),
            Some(group) if group.trim().is_empty()
        ) {
            return None;
        }
        self.daemon.static_build_users.filter(|&n| n >= 1)
    }

    pub const fn heavy_mem_threshold_bytes(&self) -> u64 {
        heavy_mem_threshold_bytes(self.mem_total_bytes)
    }

    pub fn is_mem_heavy(&self, predicted_bytes: u64, profile: Option<&PkgProfile>) -> bool {
        let threshold = self.heavy_mem_threshold_bytes();
        (threshold > 0 && predicted_bytes >= threshold)
            || profile.is_some_and(|p| p.oom_rate >= 0.15)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NixPassthroughArgs {
    pub eval_args: Vec<String>,
    pub build_args: Vec<String>,
}

impl NixPassthroughArgs {
    pub fn is_empty(&self) -> bool {
        self.eval_args.is_empty() && self.build_args.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrvMeta {
    pub drv_path: DrvPath,
    pub name: String,
    pub pname: String,
    pub version: String,
    pub system: String,
    #[serde(default)]
    pub builder: String,
    #[serde(default)]
    pub builder_args: Vec<String>,
    pub outputs: BTreeMap<String, StorePath>,
    /// Required output names per input derivation so builds realize exact `^out,dev` sets.
    pub input_drvs: BTreeMap<DrvPath, Vec<String>>,
    pub input_srcs: Vec<StorePath>,
    pub env: BTreeMap<String, String>,
    pub is_fod: bool,
    pub required_system_features: Vec<String>,
    pub accelerator: Accelerator,
    pub has_pgo_markers: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DryRunPlan {
    pub to_build: Vec<DrvPath>,
    pub to_fetch: Vec<StorePath>,
    pub required_outputs: BTreeMap<DrvPath, Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildRequest {
    pub drv_path: DrvPath,
    /// Exact required outputs for `drvPath^out,dev`; empty requests `^*`.
    pub outputs: Vec<String>,
    pub cores: u16,
    pub mode: ScheduleMode,
    pub attempt: u8,
    pub is_solo: bool,
    /// When set, `nix build` passes `--out-link <path>` instead of `--no-link` so realized
    /// outputs are atomically GC-rooted with zero post-build TOCTOU window.
    pub out_link: Option<PathBuf>,
    #[serde(default)]
    pub extra_args: NixPassthroughArgs,
}

/// Two-stage cancellation tokens: `graceful` initiates SIGTERM -> grace -> SIGKILL,
/// while `force` skips the grace period for an immediate SIGKILL (e.g. second Ctrl-C).
#[derive(Clone, Debug, Default)]
pub struct BuildCancel {
    pub graceful: CancellationToken,
    pub force: CancellationToken,
}

impl BuildCancel {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn child_token(&self) -> Self {
        Self {
            graceful: self.graceful.child_token(),
            force: self.force.child_token(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DetectedFlags {
    pub pgo: bool,
    pub cuda: bool,
    pub rocm: bool,
    pub lto: bool,
    pub pytest_xdist: bool,
    pub parallel_make_race: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CgroupSummary {
    pub cpu_user_sec: Option<f64>,
    pub cpu_sys_sec: Option<f64>,
    pub build_phase_cpu_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    pub peak_anon_commit_bytes: Option<u64>,
    pub peak_total_mem_bytes: Option<u64>,
    pub cgroup_memory_peak_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub peak_pids: Option<u32>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub oom_kill_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseSpan {
    pub phase: String,
    pub start_ms: i64,
    pub dur_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildOutcome {
    pub drv_path: DrvPath,
    pub exit_code: i32,
    pub succeeded: bool,
    pub preempted: bool,
    pub cancelled: bool,
    pub wall_sec: f64,
    pub phase_durations: BTreeMap<String, f64>,
    #[serde(default)]
    pub phase_timeline: Vec<PhaseSpan>,
    pub last_phase: Option<String>,
    pub detected_flags: DetectedFlags,
    pub log_tail: Vec<String>,
    pub realized_outputs: BTreeMap<String, StorePath>,
    pub cgroup_summary: Option<CgroupSummary>,
    pub attribution_source: AttributionSource,
    pub telemetry_completeness: TelemetryCompleteness,
    pub oom_killed: bool,
    pub oom_attribution_source: OomAttributionSource,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkerEvent {
    Started {
        drv_path: DrvPath,
        activity_id: Option<u64>,
    },
    PhaseChanged {
        drv_path: DrvPath,
        phase: String,
        elapsed_sec: f64,
    },
    Telemetry {
        drv_path: DrvPath,
        stats: CgroupStats,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemInfo {
    pub mem_total_bytes: u64,
    pub mem_available_bytes: u64,
    pub swap: SwapInfo,
}

impl MemInfo {
    /// OS headroom buffer: `clamp(0.05 * M, min(1.5 GiB, 0.10 * M), 8 GiB)`.
    pub const fn reserve_bytes(&self) -> u64 {
        let m = self.mem_total_bytes;
        let five_pct = m / 20;
        let ten_pct = m / 10;
        let floor = if ten_pct < 1536 * MIB {
            ten_pct
        } else {
            1536 * MIB
        };
        let ceil = 8 * GIB;
        if five_pct < floor {
            floor
        } else if five_pct > ceil {
            ceil
        } else {
            five_pct
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PsiMetric {
    pub some_avg10: f64,
    pub some_avg60: f64,
    pub some_avg300: f64,
    pub full_avg10: f64,
    pub full_avg60: f64,
    pub full_avg300: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZfsArc {
    pub size_bytes: u64,
    pub c_min_bytes: u64,
    pub c_max_bytes: u64,
    pub dnode_size_bytes: u64,
}

impl ZfsArc {
    /// ARC bytes above both the minimum floor and pinned dnode metadata.
    pub fn reclaimable_bytes(&self) -> u64 {
        self.size_bytes
            .saturating_sub(self.c_min_bytes.max(self.dnode_size_bytes))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SystemSnapshot {
    pub timestamp_unix: i64,
    pub mem: MemInfo,
    pub psi_memory: PsiMetric,
    pub psi_io: PsiMetric,
    /// Cgroup-scoped `io.pressure` on the Nix build cgroup (`nix-build.slice` or
    /// `nix-daemon.service`) when available, isolating build I/O from unrelated host workloads.
    #[serde(default)]
    pub build_io_psi: Option<PsiMetric>,
    pub psi_cpu: Option<PsiMetric>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_psi_cpu: Option<PsiMetric>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_psi_cpu: Option<PsiMetric>,
    pub host_cpu_busy_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_build_busy_cores: Option<f64>,
    pub zfs_arc: Option<ZfsArc>,
    pub loadavg_1m: f64,
    pub host_threads: u16,
    /// Fallback aggregate in-RAM commit from `nix-build.slice`/`nix-daemon.service` when per-drv cgroups are unavailable.
    pub nix_build_slice_ram_commit_bytes: Option<u64>,
    /// Cumulative `oom_kill` counter from `nix-build.slice`/`nix-daemon.service` `memory.events` for fallback OOM attribution.
    pub nix_build_slice_oom_kills: Option<u64>,
}

impl SystemSnapshot {
    pub fn reclaimable_arc_bytes(&self) -> u64 {
        self.zfs_arc.as_ref().map_or(0, ZfsArc::reclaimable_bytes)
    }

    /// OpenZFS ABD allocations are excluded from Linux `MemAvailable`, so adding discounted
    /// reclaimable ARC does not double-count.
    pub fn effective_ram_bytes(&self, arc_alpha: f64) -> u64 {
        let arc_credit = (self.reclaimable_arc_bytes() as f64 * arc_alpha.clamp(0.0, 1.0)) as u64;
        self.mem
            .mem_available_bytes
            .saturating_add(arc_credit)
            .saturating_sub(self.mem.reserve_bytes())
    }

    pub fn solo_swap_headroom_bytes(&self) -> u64 {
        self.mem.swap.solo_swap_headroom_bytes()
    }

    pub fn zram_ram_factor(&self) -> f64 {
        self.mem.swap.zram_ram_factor()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CgroupStats {
    pub anon_bytes: u64,
    pub shmem_bytes: u64,
    pub kernel_stack_bytes: u64,
    pub pagetables_bytes: u64,
    pub slab_unreclaimable_bytes: u64,
    pub zswap_bytes: u64,
    pub swap_current_bytes: u64,
    pub memory_current_bytes: u64,
    pub memory_peak_bytes: Option<u64>,
    pub swap_peak_bytes: Option<u64>,
    pub cpu_user_sec: f64,
    pub cpu_sys_sec: f64,
    pub io_read_bytes: u64,
    pub io_write_bytes: u64,
    pub pids_current: u32,
    pub pids_peak: Option<u32>,
    pub oom_kill_count: u64,
}

impl CgroupStats {
    pub const fn anon_commit_bytes(&self) -> u64 {
        self.anon_bytes
            .saturating_add(self.shmem_bytes)
            .saturating_add(self.kernel_stack_bytes)
            .saturating_add(self.pagetables_bytes)
            .saturating_add(self.slab_unreclaimable_bytes)
    }

    /// Canonical working set for profiling and peak prediction.
    /// Excludes reclaimable file cache and `zswap` (already counted uncompressed in `swap_current`).
    pub const fn live_commit_bytes(&self) -> u64 {
        self.anon_commit_bytes()
            .saturating_add(self.swap_current_bytes)
    }

    /// Physical RAM materialized by this cgroup for `Unmat_j(t)` conservation across all swap
    /// topologies (`anon_commit + zswap + swap_current * zram_ram_factor`).
    pub fn ram_commit_bytes_with_swap_factor(&self, zram_ram_factor: f64) -> u64 {
        let factor = if zram_ram_factor.is_finite() {
            zram_ram_factor.clamp(0.0, 1.0)
        } else {
            0.0
        };
        let zram_ram = (self.swap_current_bytes as f64 * factor).round() as u64;
        self.anon_commit_bytes()
            .saturating_add(self.zswap_bytes)
            .saturating_add(zram_ram)
    }

    /// Physical RAM materialized when `zram_ram_factor == 0.0` (disk-only or swapless).
    pub const fn ram_commit_bytes(&self) -> u64 {
        self.anon_commit_bytes().saturating_add(self.zswap_bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CgroupSample {
    pub stats: CgroupStats,
    pub source: AttributionSource,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CgroupTarget {
    pub drv_path: DrvPath,
    pub drv_hash: String,
    pub solo_mode: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttributionSource {
    CgroupV2,
    ProcSolo,
    LogOnly,
}

string_enum!(AttributionSource, "AttributionSource" {
    CgroupV2 => "cgroup_v2",
    ProcSolo => "proc_solo",
    LogOnly => "log_only",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryCompleteness {
    Full,
    WallOnly,
    LogOnly,
}

string_enum!(TelemetryCompleteness, "TelemetryCompleteness" {
    Full => "full",
    WallOnly => "wall_only",
    LogOnly => "log_only",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OomAttributionSource {
    #[default]
    None,
    CgroupMemoryEvents,
    KernelTaskMemcg,
    LogSignature,
}

string_enum!(OomAttributionSource, "OomAttributionSource" {
    None => "none",
    CgroupMemoryEvents => "cgroup_memory_events",
    KernelTaskMemcg => "kernel_task_memcg",
    LogSignature => "log_signature",
});

#[derive(
    Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum PressureBand {
    #[default]
    Green,
    Yellow,
    Red,
    Critical,
}

string_enum!(PressureBand, "PressureBand" {
    Green => "green",
    Yellow => "yellow",
    Red => "red",
    Critical => "critical",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum DrainTarget {
    #[default]
    None,
    Exclusive(DrvPath),
    ReservedGiant(DrvPath),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferReason {
    PressureRed,
    PressureCritical,
    MemHeadroomInsufficient,
    ArcRampPacing,
    YellowPacing,
    CoreBudgetFull,
    MaxJobsReached,
    FetchCapReached,
    UidPoolExhausted,
    HeavyCoScheduleBlocked,
    ExclusiveDraining,
    QuietHostBusy,
    ReservedGiantDraining,
    MemoryExhaustedHalt,
    WaitingForCores,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    DiskFull,
    DeterministicCompile,
    OomOrResource,
    TransientFlaky,
    Unknown,
}

string_enum!(FailureClass, "FailureClass" {
    DiskFull => "disk_full",
    DeterministicCompile => "deterministic_compile",
    OomOrResource => "oom_or_resource",
    TransientFlaky => "transient_flaky",
    Unknown => "unknown",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureReport {
    pub class: FailureClass,
    pub exit_code: i32,
    pub failed_phase: Option<String>,
    pub tail_hash: Option<String>,
    pub excerpt: String,
    pub oom_source: OomAttributionSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActiveBuild {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub accelerator: Accelerator,
    pub quiet_host: bool,
    pub force_solo: bool,
    pub is_mem_heavy: bool,
    #[serde(default)]
    pub is_lightweight: bool,
    pub assigned_cores: u16,
    pub effective_core_footprint: u16,
    pub predicted_peak_bytes: u64,
    pub live_commit_bytes: u64,
    pub ram_commit_bytes: u64,
    #[serde(default)]
    pub est_wall_sec: f64,
    pub started_unix: i64,
    pub elapsed_sec: f64,
    pub current_phase: Option<String>,
    #[serde(default)]
    pub in_safe_tail: bool,
    pub attempt: u8,
    pub concurrent_jobs_start: u16,
    pub concurrent_jobs_max: u16,
    pub pressure_band_at_start: PressureBand,
    pub mem_avail_at_start: u64,
    pub preempting: bool,
}

impl ActiveBuild {
    /// Returns `true` for fast-lane builds (`Fetch` or `is_lightweight`) that execute outside the
    /// compute core and job-slot budgets.
    pub const fn is_fast_lane(&self) -> bool {
        matches!(self.mode, ScheduleMode::Fetch) || self.is_lightweight
    }

    /// Updates `current_phase` and tracks sticky safe-tail state: entering `is_safe_tail_phase`
    /// latches `in_safe_tail = true`, custom post-fixup hooks (e.g. `postPatchMkspecs`) preserve
    /// it, and entering an explicit compute/check phase resets it to `false`.
    pub fn update_phase(&mut self, phase: Option<String>) {
        if phase.is_none() {
            self.in_safe_tail = false;
        } else if is_safe_tail_phase(phase.as_deref()) {
            self.in_safe_tail = true;
        } else if is_compute_reentry_phase(phase.as_deref()) {
            self.in_safe_tail = false;
        }
        self.current_phase = phase;
    }

    /// Returns `true` while the build is in a safe post-compile tail phase (including benign
    /// post-fixup hooks reached after entering `fixupPhase`).
    pub fn is_in_safe_tail(&self) -> bool {
        self.in_safe_tail || is_safe_tail_phase(self.current_phase.as_deref())
    }

    /// Dynamic core footprint charged against the active core budget.
    /// Drops to at most `1` during safe tail phases and restores full footprint if the build
    /// re-enters a compute/check phase (such as `installCheckPhase`).
    pub fn active_core_footprint(&self) -> u16 {
        if self.is_fast_lane() {
            0
        } else if self.is_in_safe_tail() {
            self.effective_core_footprint.min(1)
        } else {
            self.effective_core_footprint
        }
    }

    /// Conservative remaining wall-time estimate (seconds) based on `self.elapsed_sec` and
    /// `self.est_wall_sec`, used for batch makespan scoring and short-job backfill checks.
    pub fn estimate_remaining_sec(&self) -> f64 {
        if self.is_in_safe_tail() {
            return 5.0;
        }
        let elapsed = if self.elapsed_sec.is_finite() && self.elapsed_sec > 0.0 {
            self.elapsed_sec
        } else {
            0.0
        };
        let est = if self.est_wall_sec.is_finite() && self.est_wall_sec > 0.0 {
            self.est_wall_sec
        } else {
            0.0
        };
        let raw = if est > 0.0 && elapsed <= est {
            (est - elapsed).max(0.25 * est)
        } else {
            0.5 * elapsed
        };
        raw.max(1.0)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BuildMetrics {
    pub wall_sec: f64,
    pub peak_total_mem_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub assigned_cores: u16,
    pub attempts: u8,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NodeState {
    Pending {
        unmet_deps: usize,
    },
    Ready,
    Running(ActiveBuild),
    RetryWait {
        attempt: u8,
        next_cores: u16,
        force_solo: bool,
        prev_failure_class: FailureClass,
        prev_tail_hash: Option<String>,
    },
    Realized(BuildMetrics),
    FailedPermanent(FailureReport),
    Pruned {
        blocked_by: DrvPath,
    },
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivateAction {
    Plan,
    Build,
    Switch,
    Test,
    Boot,
}

string_enum!(ActivateAction, "ActivateAction" {
    Plan => "plan",
    Build => "build",
    Switch => "switch",
    Test => "test",
    Boot => "boot",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    Running,
    Succeeded,
    PartialFailed,
    Interrupted,
    AbortedDiskFull,
    Crashed,
}

string_enum!(RunOutcome, "RunOutcome" {
    Running => "running",
    Succeeded => "succeeded",
    PartialFailed => "partial_failed",
    Interrupted => "interrupted",
    AbortedDiskFull => "aborted_disk_full",
    Crashed => "crashed",
});

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrvStateStatus {
    Realized,
    FailedPermanent,
    Interrupted,
}

string_enum!(DrvStateStatus, "DrvStateStatus" {
    Realized => "realized",
    FailedPermanent => "failed_permanent",
    Interrupted => "interrupted",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: i64,
    pub flake_ref: String,
    pub target_host: Option<String>,
    pub action: ActivateAction,
    pub top_drv: DrvPath,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub outcome: RunOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrvStateRecord {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub status: DrvStateStatus,
    pub attempts: u32,
    pub last_failure_class: Option<FailureClass>,
    pub last_tail_hash: Option<String>,
    pub last_error_excerpt: Option<String>,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildSample {
    pub sample_id: Option<i64>,
    pub run_id: Option<i64>,
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub pname: String,
    pub version: String,
    pub assigned_mode: ScheduleMode,
    pub mode_source: ModeSource,
    pub assigned_cores: u16,
    pub concurrent_jobs_start: u16,
    pub concurrent_jobs_max: u16,
    pub wall_sec: f64,
    pub phase_durations_json: String,
    pub detected_flags_json: String,
    pub cpu_user_sec: Option<f64>,
    pub cpu_sys_sec: Option<f64>,
    pub build_phase_cpu_sec: Option<f64>,
    pub peak_anon_commit_bytes: Option<u64>,
    pub peak_total_mem_bytes: Option<u64>,
    pub cgroup_memory_peak_bytes: Option<u64>,
    pub peak_swap_bytes: Option<u64>,
    pub peak_pids: Option<u32>,
    pub io_read_bytes: Option<u64>,
    pub io_write_bytes: Option<u64>,
    pub attribution_source: AttributionSource,
    pub telemetry_completeness: TelemetryCompleteness,
    pub oom_killed: bool,
    pub oom_attribution_source: OomAttributionSource,
    pub preempted: bool,
    pub exit_code: i32,
    pub succeeded: bool,
    pub failure_class: Option<FailureClass>,
    pub failed_phase: Option<String>,
    pub retry_count: u8,
    pub flaky_pass: bool,
    pub pressure_band_at_start: PressureBand,
    pub mem_avail_at_start: Option<u64>,
    pub host_mem_total_bytes: Option<u64>,
    pub host_threads: Option<u16>,
    pub finished_at: i64,
    #[serde(default)]
    pub started_ms: Option<i64>,
    #[serde(default)]
    pub finished_ms: Option<i64>,
    #[serde(default)]
    pub phase_timeline_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PkgProfile {
    pub pkg_key: PkgKey,
    pub sample_count: u32,
    pub serial_sec: f64,
    pub parallel_work_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_active_cores: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_useful_cores: Option<u16>,
    pub peak_commit_bytes: Option<u64>,
    pub p95_peak_swap_bytes: Option<u64>,
    pub base_mem_bytes: Option<u64>,
    pub mem_per_core_bytes: Option<u64>,
    pub single_point_ref_cores: Option<u16>,
    pub is_calibrated: bool,
    pub max_tested_cores: Option<u16>,
    pub oversubscription_max: Option<f64>,
    pub is_oversubscriber: bool,
    pub observed_mode: Option<ScheduleMode>,
    pub observed_pgo: bool,
    pub accelerator: Accelerator,
    pub flaky_rate: f64,
    pub consecutive_clean_passes: u32,
    pub oom_rate: f64,
    pub last_oom_cores: Option<u16>,
    pub last_oom_host_mem_bytes: Option<u64>,
    pub confidence: f64,
    pub builds_since_mode_change: u32,
    pub last_mode_change_at: Option<i64>,
    pub updated_at: i64,
}

impl PkgProfile {
    pub const fn timing(&self) -> BuildTiming {
        BuildTiming {
            serial_sec: self.serial_sec,
            parallel_work_sec: self.parallel_work_sec,
            max_useful_cores: self.max_useful_cores,
        }
    }

    pub fn est_wall_sec_at(&self, cores: u16) -> f64 {
        self.timing().wall_sec_at(cores)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrustStatus {
    Trusted,
    Untrusted { user: String, detail: String },
    Unknown(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActiveBuildSummary {
    pub drv_path: DrvPath,
    pub pkg_key: PkgKey,
    pub mode: ScheduleMode,
    pub accelerator: Accelerator,
    pub is_mem_heavy: bool,
    pub cores: u16,
    pub phase: Option<String>,
    pub elapsed_sec: f64,
    pub live_commit_bytes: u64,
    pub predicted_peak_bytes: u64,
    pub attempt: u8,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UiSnapshot {
    pub total_nodes: usize,
    pub realized: usize,
    pub failed: usize,
    pub pruned: usize,
    pub ready: usize,
    pub pending: usize,
    pub pressure_band: PressureBand,
    pub drain_target: DrainTarget,
    pub effective_ram_bytes: u64,
    pub admit_budget_bytes: u64,
    pub mem_avail_bytes: u64,
    pub zfs_present: bool,
    pub arc_reclaimable_bytes: u64,
    pub disk_swap_used_ratio: Option<f64>,
    pub zram_used_ratio: Option<f64>,
    pub psi_mem_some10: f64,
    pub psi_mem_full10: f64,
    pub psi_io_full10: f64,
    pub cores_used: u16,
    pub core_budget: u16,
    pub active_builds: Vec<ActiveBuildSummary>,
    pub elapsed_sec: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum UiEvent {
    PlanReady {
        to_build: usize,
        to_fetch: usize,
    },
    BuildStarted {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        mode: ScheduleMode,
        mode_source: ModeSource,
        accelerator: Accelerator,
        quiet_host: bool,
        is_mem_heavy: bool,
        cores: u16,
        attempt: u8,
    },
    BuildPhase {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        phase: String,
    },
    BuildSucceeded {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        wall_sec: f64,
        peak_mem_bytes: Option<u64>,
    },
    BuildFailed {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        report: FailureReport,
        will_retry: bool,
        next_cores: Option<u16>,
    },
    BuildPreempted {
        drv_path: DrvPath,
        pkg_key: PkgKey,
        reason: String,
    },
    NodesPruned {
        failed_drv: DrvPath,
        count: usize,
    },
    PressureChanged {
        from: PressureBand,
        to: PressureBand,
    },
    DrainStateChanged {
        target: DrainTarget,
    },
    ProfileNotice {
        pkg_key: PkgKey,
        current_mode: ScheduleMode,
        observed_mode: ScheduleMode,
        confidence: f64,
    },
    Warning {
        message: String,
    },
    RunFinished {
        outcome: RunOutcome,
        realized: usize,
        failed: usize,
        pruned: usize,
        elapsed_sec: f64,
    },
}

#[async_trait]
pub trait SystemProbe: Send + Sync {
    async fn host_capabilities(&self) -> HostCapabilities;
    async fn sample_system(&self) -> Result<SystemSnapshot>;
    async fn sample_cgroup(&self, target: &CgroupTarget) -> Result<Option<CgroupSample>>;
    async fn check_kernel_oom(&self, drv_hash: &str, since_unix: i64) -> Result<bool>;
    fn cgroup_attribution_available(&self) -> bool;
    /// Evicts any cached cgroup directory for `drv_hash` once a build attempt ends so retries
    /// or subsequent runs always discover the new build cgroup cleanly.
    fn evict_drv_cgroup(&self, _drv_hash: &str) {}
}

#[async_trait]
pub trait NixBackend: Send + Sync {
    async fn check_trusted_user(&self) -> Result<TrustStatus>;
    async fn probe_daemon_config(&self, cancel: BuildCancel) -> Result<DaemonConfig>;
    async fn eval_toplevel(
        &self,
        flake_ref: &str,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DrvPath>;
    async fn dry_run_plan(
        &self,
        top_drv: &DrvPath,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<DryRunPlan>;
    async fn prefetch_substitutes(
        &self,
        paths: &[StorePath],
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<()>;
    async fn load_derivations(&self, drvs: &[DrvPath]) -> Result<BTreeMap<DrvPath, DrvMeta>>;
    async fn run_build(
        &self,
        req: BuildRequest,
        tx: mpsc::Sender<WorkerEvent>,
        cancel: BuildCancel,
    ) -> Result<BuildOutcome>;
    /// Resolves and pins the already-realized output store path of `top_drv` at `out_link`
    /// without building or substituting, handling both cache-hit closures and CA derivations.
    async fn resolve_out_path(
        &self,
        top_drv: &DrvPath,
        out_link: &Path,
        extra: &NixPassthroughArgs,
        cancel: BuildCancel,
    ) -> Result<StorePath>;
}

pub trait UiSink: Send {
    fn on_event(&mut self, event: &UiEvent);
    fn on_snapshot(&mut self, snapshot: &UiSnapshot);
    fn finish(&mut self);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunTelemetrySample {
    pub run_id: i64,
    pub timestamp_ms: i64,
    pub pressure_band: PressureBand,
    pub active_jobs: u16,
    pub cores_used: u16,
    pub core_budget: u16,
    pub mem_avail_bytes: u64,
    pub effective_ram_bytes: u64,
    pub admit_budget_bytes: u64,
    pub arc_size_bytes: Option<u64>,
    pub arc_reclaim_bytes: Option<u64>,
    pub disk_swap_used_bytes: u64,
    pub zram_used_bytes: u64,
    pub psi_mem_some10: f64,
    pub psi_mem_full10: f64,
    pub psi_io_full10: f64,
    pub cpu_busy_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_psi_cpu_some10: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_build_busy_cores: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drv_path_extracts_hash_and_name() {
        let drv = DrvPath::from(
            "/nix/store/0123456789abcdef0123456789abcdef-firefox-unwrapped-135.0.drv",
        );
        assert_eq!(drv.hash_part(), Some("0123456789abcdef0123456789abcdef"));
        assert_eq!(drv.drv_name(), "firefox-unwrapped-135.0");

        let malformed = DrvPath::from("/nix/store/short-foo.drv");
        assert_eq!(malformed.hash_part(), None);
        assert_eq!(malformed.drv_name(), "short-foo");
    }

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
    fn mem_reserve_and_heavy_threshold_scale_across_host_sizes() {
        let reserve = |gib: u64| {
            MemInfo {
                mem_total_bytes: gib * GIB,
                ..Default::default()
            }
            .reserve_bytes()
        };
        assert_eq!(reserve(4), 4 * GIB / 10);
        assert_eq!(reserve(8), 8 * GIB / 10);
        assert_eq!(reserve(16), 1536 * MIB);
        assert_eq!(reserve(64), 64 * GIB / 20);
        assert_eq!(reserve(128), 128 * GIB / 20);
        assert_eq!(reserve(256), 8 * GIB);
        assert_eq!(reserve(512), 8 * GIB);

        assert_eq!(heavy_mem_threshold_bytes(4 * GIB), GIB);
        assert_eq!(heavy_mem_threshold_bytes(8 * GIB), 2 * GIB);
        assert_eq!(heavy_mem_threshold_bytes(16 * GIB), 2 * GIB);
        assert_eq!(heavy_mem_threshold_bytes(128 * GIB), 128 * GIB / 8);
        assert_eq!(heavy_mem_threshold_bytes(256 * GIB), 256 * GIB / 8);
        assert_eq!(heavy_mem_threshold_bytes(512 * GIB), 64 * GIB);
    }

    #[test]
    fn swap_info_distinguishes_disk_zram_hybrid_and_swapless() {
        let none = SwapInfo::default();
        assert_eq!(none.kind(), SwapKind::None);
        assert_eq!(none.disk_swap_used_ratio(), None);
        assert_eq!(none.zram_used_ratio(), None);
        assert_eq!(none.solo_swap_headroom_bytes(), 0);
        assert_eq!(none.zram_ram_factor(), 0.0);

        let disk = SwapInfo {
            disk_total_bytes: 100 * GIB,
            disk_used_bytes: 25 * GIB,
            zswap_enabled: true,
            ..Default::default()
        };
        assert_eq!(disk.kind(), SwapKind::DiskOnly);
        assert_eq!(disk.disk_free_bytes(), 75 * GIB);
        assert!((disk.disk_swap_used_ratio().unwrap() - 0.25).abs() < 1e-9);
        assert_eq!(disk.zram_used_ratio(), None);
        assert_eq!(disk.solo_swap_headroom_bytes(), 30 * GIB);
        assert_eq!(disk.zram_ram_factor(), 0.0);

        let zram = SwapInfo {
            zram_total_bytes: 8 * GIB,
            zram_used_bytes: 4 * GIB,
            zram_mem_used_bytes: GIB,
            ..Default::default()
        };
        assert_eq!(zram.kind(), SwapKind::ZramOnly);
        assert_eq!(zram.disk_swap_used_ratio(), None);
        assert!((zram.zram_used_ratio().unwrap() - 0.5).abs() < 1e-9);
        assert_eq!(zram.solo_swap_headroom_bytes(), 0);
        assert!((zram.zram_ram_factor() - 0.25).abs() < 1e-9);

        let zram_hidden_mmstat = SwapInfo {
            zram_total_bytes: 8 * GIB,
            zram_used_bytes: 4 * GIB,
            zram_mem_used_bytes: 0,
            ..Default::default()
        };
        assert!((zram_hidden_mmstat.zram_ram_factor() - 0.5).abs() < 1e-9);

        let hybrid = SwapInfo {
            disk_total_bytes: 64 * GIB,
            disk_used_bytes: 4 * GIB,
            zram_total_bytes: 8 * GIB,
            zram_used_bytes: 4 * GIB,
            zram_mem_used_bytes: GIB,
            zswap_enabled: false,
        };
        assert_eq!(hybrid.kind(), SwapKind::Hybrid);
        assert!((hybrid.zram_ram_factor() - 0.125).abs() < 1e-9);
    }

    #[test]
    fn host_capabilities_uid_cap_respects_auto_allocate_and_empty_group() {
        let mut caps = HostCapabilities {
            host_threads: 32,
            mem_total_bytes: 128 * GIB,
            daemon: DaemonConfig {
                auto_allocate_uids: false,
                build_users_group: Some("nixbld".into()),
                static_build_users: Some(32),
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(caps.effective_uid_cap(), Some(32));

        caps.daemon.auto_allocate_uids = true;
        assert_eq!(caps.effective_uid_cap(), None);

        caps.daemon.auto_allocate_uids = false;
        caps.daemon.build_users_group = Some(String::new());
        assert_eq!(caps.effective_uid_cap(), None);

        let mut d = DaemonConfig::default();
        assert_eq!(d.effective_use_cgroups(), None);
        d.use_cgroups = Some(true);
        assert_eq!(d.effective_use_cgroups(), Some(true));
        d.cgroups_experimental_enabled = Some(false);
        assert_eq!(d.effective_use_cgroups(), Some(false));
        d.cgroups_experimental_enabled = Some(true);
        assert_eq!(d.effective_use_cgroups(), Some(true));
        d.use_cgroups = Some(false);
        assert_eq!(d.effective_use_cgroups(), Some(false));
        d.use_cgroups = None;
        d.cgroups_experimental_enabled = Some(false);
        assert_eq!(d.effective_use_cgroups(), Some(false));
    }

    #[test]
    fn cgroup_commit_formulas_separate_live_and_ram_usage() {
        let stats = CgroupStats {
            anon_bytes: 10 * GIB,
            shmem_bytes: GIB,
            kernel_stack_bytes: 16 * MIB,
            pagetables_bytes: 32 * MIB,
            slab_unreclaimable_bytes: 64 * MIB,
            zswap_bytes: 2 * GIB,
            swap_current_bytes: 8 * GIB,
            memory_current_bytes: 25 * GIB,
            ..Default::default()
        };

        let expected_anon = 11 * GIB + 112 * MIB;
        assert_eq!(stats.anon_commit_bytes(), expected_anon);
        assert_eq!(stats.live_commit_bytes(), expected_anon + 8 * GIB);
        assert_eq!(stats.ram_commit_bytes(), expected_anon + 2 * GIB);
        assert_eq!(
            stats.ram_commit_bytes_with_swap_factor(0.25),
            expected_anon + 4 * GIB
        );
    }

    #[test]
    fn system_snapshot_effective_ram_and_swap_headroom() {
        let snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 128 * GIB,
                mem_available_bytes: 20 * GIB,
                swap: SwapInfo {
                    disk_total_bytes: 100 * GIB,
                    disk_used_bytes: 25 * GIB,
                    ..Default::default()
                },
            },
            zfs_arc: Some(ZfsArc {
                size_bytes: 80 * GIB,
                c_min_bytes: 4 * GIB,
                c_max_bytes: 120 * GIB,
                dnode_size_bytes: 10 * GIB,
            }),
            ..Default::default()
        };

        assert_eq!(snap.reclaimable_arc_bytes(), 70 * GIB);
        let reserve = (128 * GIB) / 20;
        let expected_eff = 20 * GIB + ((70 * GIB) as f64 * 0.70) as u64 - reserve;
        assert_eq!(snap.effective_ram_bytes(0.70), expected_eff);
        assert_eq!(snap.solo_swap_headroom_bytes(), 30 * GIB);
        assert!((snap.mem.swap.disk_swap_used_ratio().unwrap() - 0.25).abs() < 1e-9);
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
    fn active_build_fast_lane_tail_footprint_and_remaining_estimate() {
        let mut build = ActiveBuild {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-pkg-1.0.drv"),
            pkg_key: PkgKey::from("pkg"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            force_solo: false,
            is_mem_heavy: false,
            is_lightweight: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: 4 * GIB,
            live_commit_bytes: 2 * GIB,
            ram_commit_bytes: 2 * GIB,
            est_wall_sec: 100.0,
            started_unix: 1_700_000_000,
            elapsed_sec: 40.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: 64 * GIB,
            preempting: false,
        };

        assert!(!build.is_fast_lane());
        assert!(!build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 8);
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Near end of estimate clamps to 0.25 * est; overrun uses 0.5 * elapsed.
        build.elapsed_sec = 90.0;
        assert!((build.estimate_remaining_sec() - 25.0).abs() < 1e-9);
        build.elapsed_sec = 120.0;
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Entering safe tail phase latches `in_safe_tail`, dropping footprint to 1 and remaining to 5s.
        build.update_phase(Some("fixupPhase".into()));
        assert!(is_safe_tail_phase(build.current_phase.as_deref()));
        assert!(build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 1);
        assert_eq!(build.estimate_remaining_sec(), 5.0);

        // Custom post-fixup hooks (e.g. `postPatchMkspecs`) preserve `in_safe_tail` without snapping back!
        build.update_phase(Some("postPatchMkspecs".into()));
        assert!(!is_compute_reentry_phase(build.current_phase.as_deref()));
        assert!(build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 1);
        assert_eq!(build.estimate_remaining_sec(), 5.0);

        // Transitioning into an explicit compute/check phase after fixupPhase restores full footprint.
        build.update_phase(Some("installCheckPhase".into()));
        assert!(is_compute_reentry_phase(build.current_phase.as_deref()));
        assert!(!build.is_in_safe_tail());
        assert_eq!(build.active_core_footprint(), 8);
        assert!((build.estimate_remaining_sec() - 60.0).abs() < 1e-9);

        // Re-entering another safe tail phase latches again; explicit compute phases reset cleanly.
        build.update_phase(Some("distPhase".into()));
        assert!(build.is_in_safe_tail());
        build.update_phase(Some("pytestCheckPhase".into()));
        assert!(!build.is_in_safe_tail());
        build.update_phase(Some("stripPhase".into()));
        assert!(build.is_in_safe_tail());
        build.update_phase(Some("cargoBuildHook".into()));
        assert!(!build.is_in_safe_tail());

        // Fast-lane builds (lightweight and Fetch) always report 0 core footprint.
        build.is_lightweight = true;
        assert!(build.is_fast_lane());
        assert_eq!(build.active_core_footprint(), 0);

        build.is_lightweight = false;
        build.mode = ScheduleMode::Fetch;
        assert!(build.is_fast_lane());
        assert_eq!(build.active_core_footprint(), 0);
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
