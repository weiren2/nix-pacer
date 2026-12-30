pub mod ansi;
pub mod json;
pub mod plain;

use std::fmt;
use std::io::IsTerminal;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::types::{
    Accelerator, ActiveBuildSummary, DeferReason, DrainTarget, EnumParseError, GIB, MIB,
    PressureBand, UiSink, UiSnapshot,
};

pub use ansi::AnsiUi;
pub use json::JsonUi;
pub use plain::PlainUi;

const KIB: u64 = 1024;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UiMode {
    #[default]
    Auto,
    Ansi,
    Plain,
    Json,
}

impl UiMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Ansi => "ansi",
            Self::Plain => "plain",
            Self::Json => "json",
        }
    }

    pub fn resolve(self, is_tty: bool) -> Self {
        match self {
            Self::Auto => {
                if is_tty && std::env::var("TERM").as_deref() != Ok("dumb") {
                    Self::Ansi
                } else {
                    Self::Plain
                }
            }
            other => other,
        }
    }
}

impl fmt::Display for UiMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for UiMode {
    type Err = EnumParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "ansi" => Ok(Self::Ansi),
            "plain" => Ok(Self::Plain),
            "json" => Ok(Self::Json),
            other => Err(EnumParseError {
                kind: "UiMode",
                value: other.to_owned(),
            }),
        }
    }
}

/// Constructs the appropriate `UiSink` for the requested mode.
/// `UiMode::Auto` selects `AnsiUi` when `stderr` is an interactive terminal (and `TERM != "dumb"`),
/// falling back cleanly to `PlainUi` for pipes, CI logs, and redirected streams.
pub fn create_ui(mode: UiMode) -> Box<dyn UiSink> {
    match mode.resolve(std::io::stderr().is_terminal()) {
        UiMode::Ansi => Box::new(AnsiUi::stderr()),
        UiMode::Plain | UiMode::Auto => Box::new(PlainUi::stderr()),
        UiMode::Json => Box::new(JsonUi::stdout()),
    }
}

pub fn pressure_badge(band: PressureBand) -> &'static str {
    match band {
        PressureBand::Green => "GREEN",
        PressureBand::Yellow => "YELLOW",
        PressureBand::Red => "RED",
        PressureBand::Critical => "CRIT",
    }
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes >= GIB {
        format!("{:.1} GiB", bytes as f64 / GIB as f64)
    } else if bytes >= MIB {
        format!("{:.0} MiB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.0} KiB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
}

pub fn format_duration(secs: f64) -> String {
    if !secs.is_finite() || secs <= 0.0 {
        return "0.0s".to_owned();
    }
    if secs < 60.0 {
        let tenths = (secs * 10.0).round() as u64;
        if tenths < 600 {
            return format!("{}.{}s", tenths / 10, tenths % 10);
        }
    }
    let total = secs.round().min(u64::MAX as f64) as u64;
    if total >= 3600 {
        let h = total / 3600;
        let m = (total % 3600) / 60;
        let s = total % 60;
        format!("{h}h{m:02}m{s:02}s")
    } else {
        let m = total / 60;
        let s = total % 60;
        format!("{m}m{s:02}s")
    }
}

pub fn format_drain_target(target: &DrainTarget) -> Option<String> {
    match target {
        DrainTarget::None => None,
        DrainTarget::Exclusive(drv) => Some(format!("Exclusive {}", drv.drv_name())),
        DrainTarget::ReservedGiant(drv) => Some(format!("Reserved {}", drv.drv_name())),
    }
}

/// Formats host-available memory, omitting ZFS ARC completely on non-ZFS hosts.
pub fn format_ram_status(snapshot: &UiSnapshot) -> String {
    let avail = format_bytes(snapshot.mem_avail_bytes);
    if snapshot.zfs_present {
        format!(
            "avail {avail} (+{} ARC)",
            format_bytes(snapshot.arc_reclaimable_bytes)
        )
    } else {
        format!("avail {avail}")
    }
}

/// Formats live swap utilization according to host swap topology (`disk`, `zram`, hybrid, or `None`).
pub fn format_swap_status(snapshot: &UiSnapshot) -> Option<String> {
    let disk = snapshot
        .disk_swap_used_ratio
        .filter(|r| r.is_finite())
        .map(|r| format!("swap {:.0}%", (r * 100.0).clamp(0.0, 100.0)));
    let zram = snapshot
        .zram_used_ratio
        .filter(|r| r.is_finite())
        .map(|r| format!("zram {:.0}%", (r * 100.0).clamp(0.0, 100.0)));

    match (disk, zram) {
        (Some(d), Some(z)) => Some(format!("{d} {z}")),
        (Some(d), None) => Some(d),
        (None, Some(z)) => Some(z),
        (None, None) => None,
    }
}

pub fn format_cpu_contention_status(snapshot: &UiSnapshot) -> Option<String> {
    if snapshot.cpu_contention_trim == 0 {
        return None;
    }
    let base = if snapshot.base_core_budget > 0 {
        snapshot.base_core_budget
    } else {
        snapshot
            .core_budget
            .saturating_add(snapshot.cpu_contention_trim)
    };
    let mut parts = vec![format!(
        "{}/{} (-{} cpu)",
        snapshot.core_budget, base, snapshot.cpu_contention_trim
    )];
    if let Some(busy) = snapshot.non_build_busy_cores.filter(|v| v.is_finite()) {
        parts.push(format!("non-build {busy:.1}c"));
    }
    if let Some(psi) = snapshot.user_psi_cpu_some10.filter(|v| v.is_finite()) {
        parts.push(format!("user PSI {psi:.1}%"));
    }
    match snapshot
        .system_psi_cpu_some10
        .filter(|v| v.is_finite() && *v >= 0.0)
    {
        Some(sys) if sys > 0.0 => parts.push(format!("sys PSI {sys:.1}%")),
        Some(_) => {}
        None => {
            if let Some(host) = snapshot
                .psi_cpu_some10
                .filter(|v| v.is_finite() && *v > 0.0)
            {
                parts.push(format!("cpu PSI {host:.1}%"));
            }
        }
    }
    Some(parts.join(", "))
}

/// Formats an active build's assigned cores alongside its live pool footprint when they differ
/// (`(Xc eff)` for oversubscribers, `(Xc tail)` in safe-tail, or `(0c fast)` for fast-lane).
pub fn format_active_build_cores(build: &ActiveBuildSummary) -> String {
    let cores = build.cores;
    match build.active_cores {
        None => format!("{cores}c"),
        Some(0) => format!("{cores}c (0c fast)"),
        Some(active) if active > cores => format!("{cores}c ({active}c eff)"),
        Some(active) if active < cores => format!("{cores}c ({active}c tail)"),
        Some(_) => format!("{cores}c"),
    }
}

pub fn format_remaining_eta(remaining_sec: Option<f64>) -> Option<String> {
    let secs = remaining_sec.filter(|s| s.is_finite() && *s >= 0.0)?;
    Some(format!("~{} left", format_duration(secs)))
}

pub const fn format_defer_reason(reason: DeferReason) -> &'static str {
    match reason {
        DeferReason::PressureRed => "memory/IO pressure RED",
        DeferReason::PressureCritical => "memory pressure CRITICAL",
        DeferReason::MemHeadroomInsufficient => "insufficient RAM headroom",
        DeferReason::ArcRampPacing => "ZFS ARC reclaim pacing",
        DeferReason::YellowPacing => "YELLOW launch pacing",
        DeferReason::CoreBudgetFull => "core budget full",
        DeferReason::MaxJobsReached => "max concurrent jobs reached",
        DeferReason::FetchCapReached => "fetch concurrency cap reached",
        DeferReason::UidPoolExhausted => "nixbld UID pool exhausted",
        DeferReason::HeavyCoScheduleBlocked => "heavy memory co-schedule blocked",
        DeferReason::ExclusiveDraining => "draining siblings for exclusive build",
        DeferReason::QuietHostBusy => "waiting for quiet host CPU",
        DeferReason::ReservedGiantDraining => "draining siblings for reserved giant build",
        DeferReason::MemoryExhaustedHalt => "memory and swap near exhaustion",
        DeferReason::WaitingForCores => "waiting for cores",
    }
}

/// Collects concise attribute badges (`heavy`, `cuda`, `rocm`, `quiet`) in deterministic order.
pub fn collect_build_badges(
    accelerator: Accelerator,
    quiet_host: bool,
    is_mem_heavy: bool,
) -> Vec<&'static str> {
    let mut badges = Vec::with_capacity(3);
    if is_mem_heavy {
        badges.push("heavy");
    }
    match accelerator {
        Accelerator::Cuda => badges.push("cuda"),
        Accelerator::Rocm => badges.push("rocm"),
        Accelerator::None => {}
    }
    if quiet_host {
        badges.push("quiet");
    }
    badges
}

/// Collects concise attribute badges (`lightweight`, `heavy`, `cuda`, `rocm`, `quiet`) for
/// `nix-pacer plan` rows in deterministic order.
pub fn collect_plan_badges(
    accelerator: Accelerator,
    quiet_host: bool,
    is_mem_heavy: bool,
    is_lightweight: bool,
) -> Vec<&'static str> {
    let mut badges = Vec::with_capacity(4);
    if is_lightweight {
        badges.push("lightweight");
    }
    badges.extend(collect_build_badges(accelerator, quiet_host, is_mem_heavy));
    badges
}

pub(crate) fn first_non_empty_line(text: &str) -> &str {
    text.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("")
}

pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let count = text.chars().count();
    if count <= max_chars {
        return text.to_owned();
    }
    if max_chars <= 3 {
        return text.chars().take(max_chars).collect();
    }
    let mut out: String = text.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DrvPath, PkgKey};

    #[test]
    fn ui_mode_roundtrips_and_factory_constructs() {
        for mode in [UiMode::Auto, UiMode::Ansi, UiMode::Plain, UiMode::Json] {
            assert_eq!(UiMode::from_str(mode.as_str()).unwrap(), mode);
        }
        assert!(UiMode::from_str("bogus").is_err());

        // Factory must construct cleanly in non-TTY test environments without panicking.
        let mut sink = create_ui(UiMode::Plain);
        sink.finish();
        let mut json_sink = create_ui(UiMode::Json);
        json_sink.finish();
    }

    #[test]
    fn formatting_helpers_handle_units_drain_targets_ram_swap_defer_and_badges() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512 * MIB), "512 MiB");
        assert_eq!(format_bytes(24 * GIB), "24.0 GiB");

        assert_eq!(format_duration(0.0), "0.0s");
        assert_eq!(format_duration(9.4), "9.4s");
        assert_eq!(format_duration(59.94), "59.9s");
        assert_eq!(format_duration(59.95), "1m00s");
        assert_eq!(format_duration(119.4), "1m59s");
        assert_eq!(format_duration(119.6), "2m00s");
        assert_eq!(format_duration(125.0), "2m05s");
        assert_eq!(format_duration(3599.6), "1h00m00s");
        assert_eq!(format_duration(3665.0), "1h01m05s");
        assert_eq!(format_duration(f64::NAN), "0.0s");
        assert_eq!(format_duration(-5.0), "0.0s");

        assert_eq!(truncate_chars("abcdef", 0), "");
        assert_eq!(truncate_chars("abcdef", 1), "a");
        assert_eq!(truncate_chars("abcdef", 2), "ab");
        assert_eq!(truncate_chars("abcdef", 3), "abc");
        assert_eq!(truncate_chars("abcdef", 4), "a...");
        assert_eq!(truncate_chars("ééééé", 2), "éé");
        assert_eq!(truncate_chars("ééééé", 4), "é...");

        let drv = DrvPath::from(
            "/nix/store/0123456789abcdef0123456789abcdef-firefox-unwrapped-135.0.drv",
        );
        assert_eq!(format_drain_target(&DrainTarget::None), None);
        assert_eq!(
            format_drain_target(&DrainTarget::Exclusive(drv.clone())).as_deref(),
            Some("Exclusive firefox-unwrapped-135.0")
        );
        assert_eq!(
            format_drain_target(&DrainTarget::ReservedGiant(drv)).as_deref(),
            Some("Reserved firefox-unwrapped-135.0")
        );

        // ZFS vs non-ZFS RAM formatting.
        let zfs_snap = UiSnapshot {
            mem_avail_bytes: 95 * GIB,
            zfs_present: true,
            arc_reclaimable_bytes: 32 * GIB,
            ..Default::default()
        };
        assert_eq!(
            format_ram_status(&zfs_snap),
            "avail 95.0 GiB (+32.0 GiB ARC)"
        );

        let non_zfs_snap = UiSnapshot {
            mem_avail_bytes: 180 * GIB,
            zfs_present: false,
            arc_reclaimable_bytes: 0,
            ..Default::default()
        };
        assert_eq!(format_ram_status(&non_zfs_snap), "avail 180.0 GiB");
        assert!(!format_ram_status(&non_zfs_snap).contains("ARC"));

        // Swap topology formatting: none, disk-only, zram-only, hybrid.
        assert_eq!(format_swap_status(&UiSnapshot::default()), None);
        assert_eq!(
            format_swap_status(&UiSnapshot {
                disk_swap_used_ratio: Some(0.12),
                ..Default::default()
            })
            .as_deref(),
            Some("swap 12%")
        );
        assert_eq!(
            format_swap_status(&UiSnapshot {
                zram_used_ratio: Some(0.45),
                ..Default::default()
            })
            .as_deref(),
            Some("zram 45%")
        );
        assert_eq!(
            format_swap_status(&UiSnapshot {
                disk_swap_used_ratio: Some(0.15),
                zram_used_ratio: Some(0.60),
                ..Default::default()
            })
            .as_deref(),
            Some("swap 15% zram 60%")
        );

        // All DeferReason variants render non-empty descriptions.
        for reason in [
            DeferReason::PressureRed,
            DeferReason::PressureCritical,
            DeferReason::MemHeadroomInsufficient,
            DeferReason::ArcRampPacing,
            DeferReason::YellowPacing,
            DeferReason::CoreBudgetFull,
            DeferReason::MaxJobsReached,
            DeferReason::FetchCapReached,
            DeferReason::UidPoolExhausted,
            DeferReason::HeavyCoScheduleBlocked,
            DeferReason::ExclusiveDraining,
            DeferReason::QuietHostBusy,
            DeferReason::ReservedGiantDraining,
            DeferReason::MemoryExhaustedHalt,
            DeferReason::WaitingForCores,
        ] {
            assert!(!format_defer_reason(reason).is_empty());
        }
        assert!(format_defer_reason(DeferReason::ExclusiveDraining).contains("exclusive"));
        assert!(format_defer_reason(DeferReason::QuietHostBusy).contains("quiet"));
        assert!(format_defer_reason(DeferReason::FetchCapReached).contains("fetch"));
        assert!(format_defer_reason(DeferReason::UidPoolExhausted).contains("UID"));
        assert_eq!(
            format_defer_reason(DeferReason::WaitingForCores),
            "waiting for cores"
        );

        assert_eq!(
            collect_build_badges(Accelerator::None, false, false),
            Vec::<&str>::new()
        );
        assert_eq!(
            collect_build_badges(Accelerator::Cuda, false, true),
            vec!["heavy", "cuda"]
        );
        assert_eq!(
            collect_build_badges(Accelerator::Rocm, true, true),
            vec!["heavy", "rocm", "quiet"]
        );
        assert_eq!(
            collect_plan_badges(Accelerator::None, false, false, true),
            vec!["lightweight"]
        );
        assert_eq!(
            collect_plan_badges(Accelerator::Cuda, false, true, false),
            vec!["heavy", "cuda"]
        );

        // UiMode::resolve handles explicit modes and Auto TTY fallback.
        assert_eq!(UiMode::Plain.resolve(true), UiMode::Plain);
        assert_eq!(UiMode::Ansi.resolve(false), UiMode::Ansi);
        assert_eq!(UiMode::Json.resolve(false), UiMode::Json);
        assert_eq!(UiMode::Auto.resolve(false), UiMode::Plain);

        // Contention trim formatting.
        assert_eq!(format_cpu_contention_status(&UiSnapshot::default()), None);
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 24,
                base_core_budget: 28,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(6.5),
                user_psi_cpu_some10: Some(18.2),
                ..Default::default()
            })
            .as_deref(),
            Some("24/28 (-4 cpu), non-build 6.5c, user PSI 18.2%")
        );
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 12,
                base_core_budget: 0,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(f64::NAN),
                user_psi_cpu_some10: None,
                ..Default::default()
            })
            .as_deref(),
            Some("12/16 (-4 cpu)")
        );
        // Isolated system.slice PSI appends `sys PSI` and suppresses host `cpu PSI`.
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 26,
                base_core_budget: 30,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(4.9),
                user_psi_cpu_some10: Some(0.0),
                system_psi_cpu_some10: Some(1.04),
                psi_cpu_some10: Some(1.41),
                ..Default::default()
            })
            .as_deref(),
            Some("26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, sys PSI 1.0%")
        );
        // Calm isolated system.slice PSI (`0.0`) suppresses both `sys PSI` and host `cpu PSI`.
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 26,
                base_core_budget: 30,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(4.9),
                user_psi_cpu_some10: Some(0.0),
                system_psi_cpu_some10: Some(0.0),
                psi_cpu_some10: Some(6.0),
                ..Default::default()
            })
            .as_deref(),
            Some("26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%")
        );
        // Without isolated system.slice PSI, positive host `psi_cpu_some10` surfaces as `cpu PSI`.
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 26,
                base_core_budget: 30,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(4.9),
                user_psi_cpu_some10: Some(0.0),
                system_psi_cpu_some10: None,
                psi_cpu_some10: Some(2.5),
                ..Default::default()
            })
            .as_deref(),
            Some("26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, cpu PSI 2.5%")
        );
        assert_eq!(
            format_cpu_contention_status(&UiSnapshot {
                core_budget: 26,
                base_core_budget: 30,
                cpu_contention_trim: 4,
                non_build_busy_cores: Some(4.9),
                user_psi_cpu_some10: Some(0.0),
                system_psi_cpu_some10: None,
                psi_cpu_some10: Some(0.0),
                ..Default::default()
            })
            .as_deref(),
            Some("26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%")
        );

        let mk_build = |cores: u16, active_cores: Option<u16>| ActiveBuildSummary {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-pkg-1.0.drv"),
            pkg_key: PkgKey::from("pkg"),
            mode: crate::types::ScheduleMode::Parallel,
            accelerator: Accelerator::None,
            is_mem_heavy: false,
            cores,
            active_cores,
            phase: Some("buildPhase".into()),
            elapsed_sec: 10.0,
            remaining_sec: None,
            live_commit_bytes: 128 * MIB,
            predicted_peak_bytes: 256 * MIB,
            attempt: 1,
        };
        assert_eq!(format_active_build_cores(&mk_build(16, None)), "16c");
        assert_eq!(format_active_build_cores(&mk_build(16, Some(16))), "16c");
        assert_eq!(
            format_active_build_cores(&mk_build(6, Some(25))),
            "6c (25c eff)"
        );
        assert_eq!(
            format_active_build_cores(&mk_build(24, Some(1))),
            "24c (1c tail)"
        );
        assert_eq!(format_active_build_cores(&mk_build(1, Some(1))), "1c");
        assert_eq!(
            format_active_build_cores(&mk_build(1, Some(0))),
            "1c (0c fast)"
        );

        // Remaining ETA formatting.
        assert_eq!(format_remaining_eta(None), None);
        assert_eq!(format_remaining_eta(Some(f64::NAN)), None);
        assert_eq!(format_remaining_eta(Some(-1.0)), None);
        assert_eq!(
            format_remaining_eta(Some(0.0)).as_deref(),
            Some("~0.0s left")
        );
        assert_eq!(
            format_remaining_eta(Some(252.0)).as_deref(),
            Some("~4m12s left")
        );
    }
}
