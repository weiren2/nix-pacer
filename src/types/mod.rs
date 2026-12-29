use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * 1024 * 1024;
/// Minimum memory forecast held for an active build in a safe tail phase (`fixupPhase`,
/// `stripPhase`, `distPhase`, `pythonOutputDistPhase`) so admission headroom and active-wait
/// RAM recovery share a single source of truth.
pub const SAFE_TAIL_MIN_HELD_RAM_BYTES: u64 = 512 * MIB;

pub fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().min(i64::MAX as u64) as i64)
        .unwrap_or(0)
}

pub fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Host-scaled concurrency cap used when retrying flaky or racy derivations.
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

/// Host-scaled peak memory threshold above which a build is guarded as memory-heavy.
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

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl std::str::FromStr for $name {
            type Err = crate::types::EnumParseError;

            fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
                match s {
                    $($str => Ok(Self::$variant),)+
                    other => Err(crate::types::EnumParseError {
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

pub mod build;
pub mod host;
pub mod model;
pub mod ports;

pub use build::*;
pub use host::*;
pub use model::*;
pub use ports::*;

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
}
