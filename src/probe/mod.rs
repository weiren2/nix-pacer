#[cfg(target_os = "linux")]
pub mod linux;
pub mod stub;

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};

use crate::types::{CgroupStats, MemInfo, PsiMetric, SwapInfo, SystemProbe, ZfsArc};

pub const REQUIRED_CGROUP_CONTROLLERS: [&str; 4] = ["cpu", "memory", "io", "pids"];
pub const CORE_CGROUP_CONTROLLERS: [&str; 2] = ["cpu", "memory"];
pub const CPU_BUSY_WINDOW_SEC: f64 = 5.0;
pub const CPU_BUSY_MIN_SPAN_SEC: f64 = 2.0;
const CPU_BUSY_MIN_PUSH_GAP_SEC: f64 = 0.05;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeDiagnostics {
    pub platform: String,
    pub cgroup_v2_mounted: bool,
    pub daemon_cgroup_root: Option<PathBuf>,
    pub cgroup_controllers: Vec<String>,
    pub cgroup_subtree_control: Vec<String>,
    pub subtree_has_all_controllers: bool,
    pub daemon_active_state: Option<String>,
    pub daemon_sub_state: Option<String>,
    pub daemon_socket_active_state: Option<String>,
    pub daemon_slice: Option<String>,
    pub daemon_delegate: bool,
    pub daemon_accounting_ok: bool,
    pub daemon_idle_socket_ready: bool,
    pub cgroup_delegation_ok: bool,
    pub dedicated_build_slice: bool,
    pub psi_memory_readable: bool,
    pub psi_io_readable: bool,
    pub psi_cpu_readable: bool,
    pub zfs_arcstats_readable: bool,
    pub journalctl_kernel_readable: bool,
    pub swap_info: SwapInfo,
    pub host_threads: u16,
    #[serde(default)]
    pub online_threads: u16,
    pub mem_total_bytes: u64,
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
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SystemdDaemonUnitInfo {
    pub active_state: Option<String>,
    pub sub_state: Option<String>,
    pub slice: Option<String>,
    pub control_group: Option<String>,
    pub delegate: bool,
    pub cpu_accounting: bool,
    pub memory_accounting: bool,
    pub io_accounting: bool,
    pub tasks_accounting: bool,
    pub cpu_weight: Option<u64>,
    pub nice: Option<i32>,
    pub cpu_sched_policy: Option<String>,
    pub io_weight: Option<u64>,
}

impl SystemdDaemonUnitInfo {
    pub fn all_accounting_enabled(&self) -> bool {
        self.cpu_accounting && self.memory_accounting && self.io_accounting && self.tasks_accounting
    }

    pub fn is_idle(&self) -> bool {
        self.active_state.as_deref() == Some("inactive")
            || self.sub_state.as_deref() == Some("dead")
    }

    pub fn has_dedicated_slice(&self) -> bool {
        self.slice
            .as_deref()
            .is_some_and(is_dedicated_nix_slice_name)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CgroupDelegationStatus {
    pub subtree_has_all_controllers: bool,
    pub daemon_idle_socket_ready: bool,
    pub cgroup_delegation_ok: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CgroupCpuStat {
    pub usage_usec: u64,
    pub user_usec: u64,
    pub system_usec: u64,
}

impl CgroupCpuStat {
    pub fn user_sec(&self) -> f64 {
        self.user_usec as f64 / 1_000_000.0
    }

    pub fn system_sec(&self) -> f64 {
        self.system_usec as f64 / 1_000_000.0
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CgroupIoStat {
    pub read_bytes: u64,
    pub write_bytes: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CgroupMemoryEvents {
    pub oom_kill: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcStatusSample {
    pub uid: u32,
    pub anon_bytes: u64,
    pub shmem_bytes: u64,
    pub vm_swap_bytes: u64,
    pub threads: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcStatCpuTicks {
    pub utime: u64,
    pub stime: u64,
    pub cutime: u64,
    pub cstime: u64,
}

/// Aggregate host CPU jiffies parsed from the leading `cpu ` line of `/proc/stat`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostCpuTicks {
    pub user: u64,
    pub nice: u64,
    pub system: u64,
    pub idle: u64,
    pub iowait: u64,
    pub irq: u64,
    pub softirq: u64,
    pub steal: u64,
}

impl HostCpuTicks {
    /// Computes busy ratio over `[prev, self]` using `saturating_sub` per counter so SMP
    /// `iowait`/`idle` regressions never underflow or produce NaN. Excludes `iowait` from
    /// busy time so D-state I/O (e.g. ZFS scrub) does not block quiet-host checks.
    pub fn busy_ratio_since(&self, prev: &Self) -> Option<f64> {
        let d_user = self.user.saturating_sub(prev.user);
        let d_nice = self.nice.saturating_sub(prev.nice);
        let d_system = self.system.saturating_sub(prev.system);
        let d_idle = self.idle.saturating_sub(prev.idle);
        let d_iowait = self.iowait.saturating_sub(prev.iowait);
        let d_irq = self.irq.saturating_sub(prev.irq);
        let d_softirq = self.softirq.saturating_sub(prev.softirq);
        let d_steal = self.steal.saturating_sub(prev.steal);

        let busy = d_user
            .saturating_add(d_nice)
            .saturating_add(d_system)
            .saturating_add(d_irq)
            .saturating_add(d_softirq)
            .saturating_add(d_steal);
        let total = busy.saturating_add(d_idle).saturating_add(d_iowait);
        if total == 0 {
            None
        } else {
            Some((busy as f64 / total as f64).clamp(0.0, 1.0))
        }
    }
}

/// Rolling 5-second `/proc/stat` CPU busy-ratio estimator. Returns `None` until at least
/// 2 samples spanning `>= 2s` have been observed.
#[derive(Clone, Debug, Default)]
pub struct CpuBusyWindow {
    samples: VecDeque<(f64, HostCpuTicks)>,
}

impl CpuBusyWindow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_and_compute(&mut self, now_sec: f64, ticks: HostCpuTicks) -> Option<f64> {
        if !now_sec.is_finite() {
            return None;
        }
        if let Some(&(last_t, _)) = self.samples.back() {
            if now_sec < last_t {
                self.samples.clear();
            } else if now_sec - last_t < CPU_BUSY_MIN_PUSH_GAP_SEC && self.samples.len() >= 2 {
                if let Some(back) = self.samples.back_mut() {
                    *back = (now_sec, ticks);
                }
            } else {
                self.samples.push_back((now_sec, ticks));
            }
        } else {
            self.samples.push_back((now_sec, ticks));
        }

        // Retain the newest anchor still >= 5s old (or drop very stale anchors once a >= 2s
        // anchor exists) so steady-state polls measure an exact ~5s window.
        while self.samples.len() >= 2 {
            let oldest_age = now_sec - self.samples[0].0;
            let next_age = now_sec - self.samples[1].0;
            if next_age >= CPU_BUSY_WINDOW_SEC
                || (oldest_age > 2.0 * CPU_BUSY_WINDOW_SEC && next_age >= CPU_BUSY_MIN_SPAN_SEC)
            {
                self.samples.pop_front();
            } else {
                break;
            }
        }

        if self.samples.len() < 2 {
            return None;
        }
        let &(anchor_t, anchor_ticks) = self.samples.front()?;
        let &(latest_t, latest_ticks) = self.samples.back()?;
        if latest_t - anchor_t < CPU_BUSY_MIN_SPAN_SEC {
            return None;
        }
        latest_ticks.busy_ratio_since(&anchor_ticks)
    }
}

/// Rolling 5-second cgroup `cpu.stat` (`usage_usec`) busy-core estimator, matching
/// `CpuBusyWindow`. Returns `None` until at least 2 monotonically non-decreasing samples
/// spanning `>= 2s` have been observed; counter resets clear the window cleanly.
#[derive(Clone, Debug, Default)]
pub struct CgroupCpuBusyWindow {
    samples: VecDeque<(f64, u64)>,
}

impl CgroupCpuBusyWindow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_and_compute(&mut self, now_sec: f64, usage_usec: u64) -> Option<f64> {
        if !now_sec.is_finite() {
            return None;
        }
        if let Some(&(last_t, last_usage)) = self.samples.back() {
            if now_sec < last_t || usage_usec < last_usage {
                self.samples.clear();
                self.samples.push_back((now_sec, usage_usec));
            } else if now_sec - last_t < CPU_BUSY_MIN_PUSH_GAP_SEC && self.samples.len() >= 2 {
                if let Some(back) = self.samples.back_mut() {
                    *back = (now_sec, usage_usec);
                }
            } else {
                self.samples.push_back((now_sec, usage_usec));
            }
        } else {
            self.samples.push_back((now_sec, usage_usec));
        }

        while self.samples.len() >= 2 {
            let oldest_age = now_sec - self.samples[0].0;
            let next_age = now_sec - self.samples[1].0;
            if next_age >= CPU_BUSY_WINDOW_SEC
                || (oldest_age > 2.0 * CPU_BUSY_WINDOW_SEC && next_age >= CPU_BUSY_MIN_SPAN_SEC)
            {
                self.samples.pop_front();
            } else {
                break;
            }
        }

        if self.samples.len() < 2 {
            return None;
        }
        let &(anchor_t, anchor_usage) = self.samples.front()?;
        let &(latest_t, latest_usage) = self.samples.back()?;
        let dt = latest_t - anchor_t;
        if dt < CPU_BUSY_MIN_SPAN_SEC {
            return None;
        }
        let delta_usec = latest_usage.saturating_sub(anchor_usage);
        Some(delta_usec as f64 / (1_000_000.0 * dt))
    }
}

/// Computes non-build host CPU busy cores:
/// `max(0.0, host_cpu_busy_ratio * online_threads - build_busy_cores)`.
pub fn compute_non_build_busy_cores(
    host_cpu_busy_ratio: f64,
    online_threads: u16,
    build_busy_cores: f64,
) -> Option<f64> {
    if !host_cpu_busy_ratio.is_finite() || !build_busy_cores.is_finite() {
        return None;
    }
    let host_busy_cores = host_cpu_busy_ratio.clamp(0.0, 1.0) * f64::from(online_threads.max(1));
    Some((host_busy_cores - build_busy_cores.max(0.0)).max(0.0))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwapDeviceEntry {
    pub filename: String,
    pub size_bytes: u64,
    pub used_bytes: u64,
    pub zram_device: Option<String>,
}

pub fn default_probe() -> Arc<dyn SystemProbe> {
    #[cfg(target_os = "linux")]
    {
        Arc::new(linux::LinuxProbe::new())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Arc::new(stub::StubProbe::new())
    }
}

pub fn probe_diagnostics() -> ProbeDiagnostics {
    #[cfg(target_os = "linux")]
    {
        linux::collect_diagnostics()
    }
    #[cfg(not(target_os = "linux"))]
    {
        stub::stub_diagnostics()
    }
}

/// Parses Linux cpulist strings (`"0-31"`, `"0-7,16-23"`, `"0,2,4"`, singletons) into an exact
/// effective thread count clamped to `[1, u16::MAX]`, merging overlapping ranges and rejecting
/// malformed or empty inputs.
pub fn parse_cpulist(raw: &str) -> Option<u16> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return None;
        }
        let (start, end) = match token.split_once('-') {
            Some((lo_s, hi_s)) => {
                if hi_s.contains('-') {
                    return None;
                }
                let lo = lo_s.trim().parse::<u32>().ok()?;
                let hi = hi_s.trim().parse::<u32>().ok()?;
                if lo > hi {
                    return None;
                }
                (lo, hi)
            }
            None => {
                let cpu = token.parse::<u32>().ok()?;
                (cpu, cpu)
            }
        };
        ranges.push((start, end));
    }

    ranges.sort_unstable();
    let mut merged: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut()
            && start <= last.1.saturating_add(1)
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }

    let mut total: u64 = 0;
    for (start, end) in merged {
        let span = u64::from(end) - u64::from(start) + 1;
        total = total.saturating_add(span);
    }

    if total == 0 {
        None
    } else {
        Some(total.min(u64::from(u16::MAX)) as u16)
    }
}

/// Extracts the cgroup v2 relative path from `/proc/self/cgroup` (`0::<path>`).
pub fn parse_proc_self_cgroup_v2_path(raw: &str) -> Option<String> {
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("0::") {
            let trimmed = rest.trim().trim_start_matches('/');
            return Some(trimmed.to_owned());
        }
    }
    None
}

/// Parses `/proc/meminfo`. Swap fields serve as a disk-swap fallback when `/proc/swaps` cannot
/// be queried; Linux callers should overwrite `mem.swap` with `parse_proc_swaps_with_zram`.
pub fn parse_meminfo(raw: &str) -> Result<MemInfo> {
    let mut mem_total = None;
    let mut mem_available = None;
    let mut swap_total = 0u64;
    let mut swap_free = 0u64;

    for line in raw.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        let Some(val_str) = parts.next() else {
            continue;
        };
        let Ok(value) = val_str.parse::<u64>() else {
            continue;
        };
        let mult = match parts.next() {
            Some("kB") | Some("KiB") => 1024u64,
            Some("mB") | Some("MiB") => 1024 * 1024,
            Some("gB") | Some("GiB") => 1024 * 1024 * 1024,
            _ => 1,
        };
        let bytes = value.saturating_mul(mult);

        match key.trim() {
            "MemTotal" => mem_total = Some(bytes),
            "MemAvailable" => mem_available = Some(bytes),
            "SwapTotal" => swap_total = bytes,
            "SwapFree" => swap_free = bytes,
            _ => {}
        }
    }

    let mem_total_bytes = mem_total.ok_or_else(|| anyhow!("missing MemTotal in /proc/meminfo"))?;
    let mem_available_bytes =
        mem_available.ok_or_else(|| anyhow!("missing MemAvailable in /proc/meminfo"))?;

    Ok(MemInfo {
        mem_total_bytes,
        mem_available_bytes,
        swap: SwapInfo {
            disk_total_bytes: swap_total,
            disk_used_bytes: swap_total.saturating_sub(swap_free),
            ..Default::default()
        },
    })
}

/// Parses `/proc/swaps` rows into typed entries, tagging `/dev/zram*` devices separately from
/// disk partitions, swapfiles, and device-mapper swap.
pub fn parse_proc_swaps(raw: &str) -> Vec<SwapDeviceEntry> {
    let mut entries = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("Filename") {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let (Some(filename), Some(_kind), Some(size_kb_s), Some(used_kb_s)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let (Ok(size_kb), Ok(used_kb)) = (size_kb_s.parse::<u64>(), used_kb_s.parse::<u64>())
        else {
            continue;
        };
        let zram_device = filename
            .strip_prefix("/dev/")
            .filter(|dev| {
                dev.strip_prefix("zram")
                    .is_some_and(|idx| !idx.is_empty() && idx.bytes().all(|b| b.is_ascii_digit()))
            })
            .map(str::to_owned);
        entries.push(SwapDeviceEntry {
            filename: filename.to_owned(),
            size_bytes: size_kb.saturating_mul(1024),
            used_bytes: used_kb.saturating_mul(1024),
            zram_device,
        });
    }
    entries
}

/// Parses field 2 (`mem_used_total`, 0-indexed) from `/sys/block/zram*/mm_stat`.
pub fn parse_zram_mm_stat_mem_used_total(raw: &str) -> Option<u64> {
    raw.split_whitespace().nth(2)?.parse::<u64>().ok()
}

/// Parses `/sys/module/zswap/parameters/enabled` (`Y`/`N`/`1`/`0`).
pub fn parse_zswap_enabled(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "y" | "1" | "true" | "yes"
    )
}

/// Combines `/proc/swaps` entries with per-device `/sys/block/zram*/mm_stat` reads and `zswap`
/// state into `SwapInfo`. Falls back conservatively to `used_bytes / 2` per zram device if its
/// `mm_stat` is unreadable.
pub fn parse_proc_swaps_with_zram<F>(
    swaps_raw: &str,
    mut read_zram_mem_used_total: F,
    zswap_enabled: bool,
) -> SwapInfo
where
    F: FnMut(&str) -> Option<u64>,
{
    let mut info = SwapInfo {
        zswap_enabled,
        ..Default::default()
    };

    for entry in parse_proc_swaps(swaps_raw) {
        if let Some(dev) = entry.zram_device.as_deref() {
            info.zram_total_bytes = info.zram_total_bytes.saturating_add(entry.size_bytes);
            info.zram_used_bytes = info.zram_used_bytes.saturating_add(entry.used_bytes);
            let mem_used = read_zram_mem_used_total(dev).unwrap_or(entry.used_bytes / 2);
            info.zram_mem_used_bytes = info.zram_mem_used_bytes.saturating_add(mem_used);
        } else {
            info.disk_total_bytes = info.disk_total_bytes.saturating_add(entry.size_bytes);
            info.disk_used_bytes = info.disk_used_bytes.saturating_add(entry.used_bytes);
        }
    }

    info
}

/// Parses the aggregate `cpu ` line from `/proc/stat`. Note that Linux folds `guest` and
/// `guest_nice` into `user` and `nice`, so only fields 0..=7 are summed.
pub fn parse_proc_stat_host_cpu(raw: &str) -> Option<HostCpuTicks> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() != Some("cpu") {
            continue;
        }
        let user = parts.next()?.parse::<u64>().ok()?;
        let nice = parts.next()?.parse::<u64>().ok()?;
        let system = parts.next()?.parse::<u64>().ok()?;
        let idle = parts.next()?.parse::<u64>().ok()?;
        let iowait = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let irq = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let softirq = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let steal = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        return Some(HostCpuTicks {
            user,
            nice,
            system,
            idle,
            iowait,
            irq,
            softirq,
            steal,
        });
    }
    None
}

/// Counts per-CPU lines (`cpu0`, `cpu1`, ...) in `/proc/stat` to determine online CPU count.
pub fn parse_proc_stat_online_cpus(raw: &str) -> Option<u16> {
    let count = raw
        .lines()
        .filter(|line| {
            line.split_whitespace()
                .next()
                .and_then(|tok| tok.strip_prefix("cpu"))
                .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        })
        .count();
    if count == 0 {
        None
    } else {
        Some(count.min(usize::from(u16::MAX)) as u16)
    }
}

/// Parses a cgroup v2 `cpu.weight` (or systemd `CPUWeight`/`IOWeight`) integer in `1..=10000`,
/// rejecting unset sentinels like `"[not set]"` or `u64::MAX`.
pub fn parse_cgroup_cpu_weight(raw: &str) -> Option<u64> {
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|w| (1..=10_000).contains(w))
}

/// Parses cgroup v2 `io.weight` (e.g. `"default 20"`) or a bare integer weight in `1..=10000`.
pub fn parse_cgroup_io_weight(raw: &str) -> Option<u64> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let Some(first) = parts.next() else {
            continue;
        };
        if first == "default"
            && let Some(val) = parts.next()
            && let Some(w) = parse_cgroup_cpu_weight(val)
        {
            return Some(w);
        }
        if let Some(w) = parse_cgroup_cpu_weight(first) {
            return Some(w);
        }
    }
    None
}

/// Normalizes systemd `CPUSchedulingPolicy` numeric Linux `SCHED_*` constants or string names
/// into canonical lowercase policy names (`"other"`, `"batch"`, `"idle"`, `"fifo"`, `"rr"`).
pub fn parse_systemd_cpu_sched_policy(val: &str) -> Option<String> {
    let trimmed = val.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("[not set]") {
        return None;
    }
    let normalized = match trimmed.to_ascii_lowercase().as_str() {
        "0" | "other" | "sched_other" => "other",
        "1" | "fifo" | "sched_fifo" => "fifo",
        "2" | "rr" | "sched_rr" => "rr",
        "3" | "batch" | "sched_batch" => "batch",
        "5" | "idle" | "sched_idle" => "idle",
        other => return Some(other.to_owned()),
    };
    Some(normalized.to_owned())
}

/// Parses `systemctl show` `Key=Value` output for `nix-daemon.service`.
pub fn parse_systemctl_show(raw: &str) -> SystemdDaemonUnitInfo {
    let mut info = SystemdDaemonUnitInfo::default();
    for line in raw.lines() {
        let Some((key, val_raw)) = line.split_once('=') else {
            continue;
        };
        let val = val_raw.trim();
        match key.trim() {
            "ActiveState" if !val.is_empty() => info.active_state = Some(val.to_owned()),
            "SubState" if !val.is_empty() => info.sub_state = Some(val.to_owned()),
            "Slice" if !val.is_empty() => info.slice = Some(val.to_owned()),
            "ControlGroup" if !val.is_empty() => info.control_group = Some(val.to_owned()),
            "Delegate" => info.delegate = parse_systemd_delegate(val),
            "CPUAccounting" => info.cpu_accounting = parse_systemd_bool(val),
            "MemoryAccounting" => info.memory_accounting = parse_systemd_bool(val),
            "IOAccounting" => info.io_accounting = parse_systemd_bool(val),
            "TasksAccounting" => info.tasks_accounting = parse_systemd_bool(val),
            "CPUWeight" => info.cpu_weight = parse_cgroup_cpu_weight(val),
            "Nice" => {
                info.nice = val.parse::<i32>().ok().filter(|n| (-20..=19).contains(n));
            }
            "CPUSchedulingPolicy" => {
                info.cpu_sched_policy = parse_systemd_cpu_sched_policy(val);
            }
            "IOWeight" => info.io_weight = parse_cgroup_cpu_weight(val),
            _ => {}
        }
    }
    info
}

fn parse_systemd_bool(val: &str) -> bool {
    matches!(val.to_ascii_lowercase().as_str(), "yes" | "true" | "1")
}

fn parse_systemd_delegate(val: &str) -> bool {
    if parse_systemd_bool(val) {
        return true;
    }
    if val.is_empty() || val.eq_ignore_ascii_case("no") || val.eq_ignore_ascii_case("false") {
        return false;
    }
    let controllers = parse_controller_list(val);
    has_all_required_controllers(&controllers)
}

/// Evaluates whether cgroup v2 delegation for `nix-daemon.service` is properly configured,
/// handling active daemons, pre-first-build delegated daemons, and idle socket-activated
/// daemons whose live cgroup directory does not exist until first build.
pub fn evaluate_cgroup_delegation(
    cgroup_v2_mounted: bool,
    daemon_cgroup_root_exists: bool,
    cgroup_controllers: &[String],
    cgroup_subtree_control: &[String],
    unit: Option<&SystemdDaemonUnitInfo>,
    socket_active_state: Option<&str>,
) -> CgroupDelegationStatus {
    let subtree_has_all_controllers = has_all_required_controllers(cgroup_subtree_control);
    let controllers_ok = has_all_required_controllers(cgroup_controllers);
    let socket_listening = matches!(socket_active_state, Some("active" | "listening"));

    let daemon_idle_socket_ready = cgroup_v2_mounted
        && !daemon_cgroup_root_exists
        && socket_listening
        && controllers_ok
        && unit.is_some_and(|u| u.is_idle() && u.delegate);

    let pre_first_build_ready = cgroup_v2_mounted
        && daemon_cgroup_root_exists
        && !subtree_has_all_controllers
        && controllers_ok
        && unit.is_some_and(|u| u.delegate);

    let cgroup_delegation_ok = cgroup_v2_mounted
        && (subtree_has_all_controllers || pre_first_build_ready || daemon_idle_socket_ready);

    CgroupDelegationStatus {
        subtree_has_all_controllers,
        daemon_idle_socket_ready,
        cgroup_delegation_ok,
    }
}

pub fn parse_psi(raw: &str) -> Result<PsiMetric> {
    let mut metric = PsiMetric::default();
    let mut found_any = false;

    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };
        if kind != "some" && kind != "full" {
            continue;
        }

        let mut avg10 = None;
        let mut avg60 = None;
        let mut avg300 = None;
        for token in parts {
            let Some((k, v)) = token.split_once('=') else {
                continue;
            };
            match k {
                "avg10" => {
                    avg10 = Some(
                        v.parse::<f64>()
                            .with_context(|| format!("invalid PSI {kind} avg10: {v:?}"))?,
                    );
                }
                "avg60" => {
                    avg60 = Some(
                        v.parse::<f64>()
                            .with_context(|| format!("invalid PSI {kind} avg60: {v:?}"))?,
                    );
                }
                "avg300" => {
                    avg300 = Some(
                        v.parse::<f64>()
                            .with_context(|| format!("invalid PSI {kind} avg300: {v:?}"))?,
                    );
                }
                _ => {}
            }
        }

        if let (Some(a10), Some(a60), Some(a300)) = (avg10, avg60, avg300) {
            if !a10.is_finite() || !a60.is_finite() || !a300.is_finite() {
                return Err(anyhow!("non-finite PSI value in line: {line:?}"));
            }
            match kind {
                "some" => {
                    metric.some_avg10 = a10;
                    metric.some_avg60 = a60;
                    metric.some_avg300 = a300;
                }
                "full" => {
                    metric.full_avg10 = a10;
                    metric.full_avg60 = a60;
                    metric.full_avg300 = a300;
                }
                _ => {}
            }
            found_any = true;
        }
    }

    if !found_any {
        return Err(anyhow!("no valid PSI lines found"));
    }
    Ok(metric)
}

pub fn parse_loadavg(raw: &str) -> Result<(f64, f64, f64)> {
    let mut parts = raw.split_whitespace();
    let l1: f64 = parts
        .next()
        .ok_or_else(|| anyhow!("missing 1m loadavg"))?
        .parse()
        .context("invalid 1m loadavg")?;
    let l5: f64 = parts
        .next()
        .ok_or_else(|| anyhow!("missing 5m loadavg"))?
        .parse()
        .context("invalid 5m loadavg")?;
    let l15: f64 = parts
        .next()
        .ok_or_else(|| anyhow!("missing 15m loadavg"))?
        .parse()
        .context("invalid 15m loadavg")?;

    if !l1.is_finite() || !l5.is_finite() || !l15.is_finite() {
        return Err(anyhow!("non-finite loadavg value"));
    }
    Ok((l1, l5, l15))
}

pub fn parse_arcstats(raw: &str) -> Result<ZfsArc> {
    let mut size = None;
    let mut c_min = None;
    let mut c_max = None;
    let mut dnode_size = None;

    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(name), Some(_kind), Some(val_str)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let Ok(val) = val_str.parse::<u64>() else {
            continue;
        };
        match name {
            "size" => size = Some(val),
            "c_min" => c_min = Some(val),
            "c_max" => c_max = Some(val),
            "dnode_size" => dnode_size = Some(val),
            _ => {}
        }
    }

    let size_bytes = size.ok_or_else(|| anyhow!("missing `size` in zfs arcstats"))?;
    let c_max_bytes = c_max.ok_or_else(|| anyhow!("missing `c_max` in zfs arcstats"))?;

    Ok(ZfsArc {
        size_bytes,
        c_min_bytes: c_min.unwrap_or(0),
        c_max_bytes,
        dnode_size_bytes: dnode_size.unwrap_or(0),
    })
}

/// Parses cgroup v2 `memory.stat` directly into `CgroupStats` memory accounting fields so
/// `anon_commit_bytes()` and `ram_commit_bytes_with_swap_factor()` stay single-sourced in `types.rs`.
pub fn parse_cgroup_memory_stat(raw: &str) -> CgroupStats {
    let mut stats = CgroupStats::default();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val_str)) = (parts.next(), parts.next()) else {
            continue;
        };
        let Ok(val) = val_str.parse::<u64>() else {
            continue;
        };
        match key {
            "anon" => stats.anon_bytes = val,
            "shmem" => stats.shmem_bytes = val,
            "kernel_stack" => stats.kernel_stack_bytes = val,
            "pagetables" => stats.pagetables_bytes = val,
            "slab_unreclaimable" => stats.slab_unreclaimable_bytes = val,
            "zswap" => stats.zswap_bytes = val,
            _ => {}
        }
    }
    stats
}

pub fn parse_cgroup_cpu_stat(raw: &str) -> CgroupCpuStat {
    let mut stat = CgroupCpuStat::default();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val_str)) = (parts.next(), parts.next()) else {
            continue;
        };
        let Ok(val) = val_str.parse::<u64>() else {
            continue;
        };
        match key {
            "usage_usec" => stat.usage_usec = val,
            "user_usec" => stat.user_usec = val,
            "system_usec" => stat.system_usec = val,
            _ => {}
        }
    }
    stat
}

/// Extracts `usage_usec` from cgroup v2 `cpu.stat`, returning `None` when absent or malformed.
pub fn parse_cgroup_cpu_usage_usec(raw: &str) -> Option<u64> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if let (Some("usage_usec"), Some(val_str)) = (parts.next(), parts.next()) {
            return val_str.parse::<u64>().ok();
        }
    }
    None
}

pub fn parse_cgroup_io_stat(raw: &str) -> CgroupIoStat {
    let mut stat = CgroupIoStat::default();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if parts.next().is_none() {
            continue;
        }
        for token in parts {
            let Some((key, val_str)) = token.split_once('=') else {
                continue;
            };
            let Ok(val) = val_str.parse::<u64>() else {
                continue;
            };
            match key {
                "rbytes" => stat.read_bytes = stat.read_bytes.saturating_add(val),
                "wbytes" => stat.write_bytes = stat.write_bytes.saturating_add(val),
                _ => {}
            }
        }
    }
    stat
}

pub fn parse_cgroup_memory_events(raw: &str) -> CgroupMemoryEvents {
    let mut events = CgroupMemoryEvents::default();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(key), Some(val_str)) = (parts.next(), parts.next()) else {
            continue;
        };
        if key == "oom_kill"
            && let Ok(val) = val_str.parse::<u64>()
        {
            events.oom_kill = val;
        }
    }
    events
}

pub fn parse_cgroup_u64(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

pub fn parse_cgroup_procs(raw: &str) -> Vec<u32> {
    let mut pids: Vec<u32> = raw
        .split_whitespace()
        .filter_map(|tok| tok.parse::<u32>().ok())
        .collect();
    pids.sort_unstable();
    pids.dedup();
    pids
}

pub fn parse_controller_list(raw: &str) -> Vec<String> {
    raw.split_whitespace().map(str::to_owned).collect()
}

pub fn has_all_required_controllers(controllers: &[String]) -> bool {
    REQUIRED_CGROUP_CONTROLLERS
        .iter()
        .all(|req| controllers.iter().any(|c| c == req))
}

/// Core controllers required for live per-derivation memory/CPU telemetry (`cpu` + `memory`).
/// `io` and `pids` are treated as optional at runtime (still checked by `pacer doctor`).
pub fn has_core_cgroup_controllers(controllers: &[String]) -> bool {
    CORE_CGROUP_CONTROLLERS
        .iter()
        .all(|req| controllers.iter().any(|c| c == req))
}

/// Expands a systemd slice unit name into its nested cgroup v2 relative path per `systemd.slice(5)`
/// (e.g. `"nix-build.slice"` -> `"nix.slice/nix-build.slice"`, `"-.slice"` -> `""`).
pub fn systemd_slice_cgroup_rel_path(slice_name: &str) -> Option<PathBuf> {
    let trimmed = slice_name.trim();
    if trimmed == "-.slice" {
        return Some(PathBuf::new());
    }
    let stem = trimmed.strip_suffix(".slice")?;
    if stem.is_empty() || stem.contains('/') {
        return None;
    }

    let parts: Vec<&str> = stem.split('-').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }

    let mut rel = PathBuf::new();
    let mut prefix = String::new();
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            prefix.push('-');
        }
        prefix.push_str(part);
        rel.push(format!("{prefix}.slice"));
    }
    Some(rel)
}

/// Resolves the top-level cgroup v2 slice directly under `cgroup_root` that competes against
/// sibling top-level slices like `user.slice` and `system.slice` for `cpu.weight` / `io.weight`.
///
/// Systemd expands `Slice = "nix-build.slice"` into `<cgroup_root>/nix.slice/nix-build.slice`.
/// Because cgroup v2 weights only arbitrate between immediate siblings under the same parent,
/// the effective weight competing against `user.slice` lives on `<cgroup_root>/nix.slice`
/// (or `<cgroup_root>/<flat>.slice` when the slice has no parent slice).
pub fn top_level_dedicated_slice(cgroup_root: &Path, slice_root: &Path) -> Option<PathBuf> {
    let rel = slice_root.strip_prefix(cgroup_root).ok()?;
    let std::path::Component::Normal(first) = rel.components().next()? else {
        return None;
    };
    let top = cgroup_root.join(first);
    is_dedicated_nix_slice(&top).then_some(top)
}

/// Resolves a dedicated Nix build slice directory under `cgroup_root` without falling back to
/// leftover on-disk `nix-build.slice` directories when `daemon_root` or `systemctl show`'s
/// `Slice=` already places `nix-daemon.service` elsewhere (such as `system.slice`).
pub fn resolve_nix_build_slice_in_root(
    cgroup_root: &Path,
    daemon_root: Option<&Path>,
    unit: Option<&SystemdDaemonUnitInfo>,
) -> Option<PathBuf> {
    if let Some(parent) = daemon_root
        .and_then(Path::parent)
        .filter(|p| is_dedicated_nix_slice(p))
    {
        return Some(parent.to_path_buf());
    }
    if let Some(slice_name) = unit
        .and_then(|u| u.slice.as_deref())
        .filter(|s| is_dedicated_nix_slice_name(s))
    {
        if let Some(rel) = systemd_slice_cgroup_rel_path(slice_name) {
            let nested = cgroup_root.join(rel);
            if nested.is_dir() {
                return Some(nested);
            }
        }
        let flat = cgroup_root.join(slice_name);
        if flat.is_dir() {
            return Some(flat);
        }
    }
    if daemon_root.is_none() && unit.and_then(|u| u.slice.as_deref()).is_none() {
        for rel in ["nix.slice/nix-build.slice", "nix-build.slice"] {
            let path = cgroup_root.join(rel);
            if path.is_dir() {
                return Some(path);
            }
        }
    }
    None
}

/// Reads effective `(cpu_weight, io_weight)` for the Nix daemon under `cgroup_root`.
/// When a dedicated `slice_root` is active, reads from its top-level slice under `cgroup_root`
/// first (e.g. `nix.slice` for `nix.slice/nix-build.slice`), because cgroup v2 weights only
/// arbitrate between immediate siblings of `user.slice`.
pub fn read_effective_daemon_weights(
    cgroup_root: &Path,
    slice_root: Option<&Path>,
    daemon_root: Option<&Path>,
    unit: Option<&SystemdDaemonUnitInfo>,
) -> (Option<u64>, Option<u64>) {
    let top_slice = slice_root.and_then(|s| top_level_dedicated_slice(cgroup_root, s));
    let cpu_weight = top_slice
        .as_deref()
        .and_then(read_cgroup_cpu_weight)
        .or_else(|| slice_root.and_then(read_cgroup_cpu_weight))
        .or_else(|| daemon_root.and_then(read_cgroup_cpu_weight))
        .or_else(|| unit.and_then(|u| u.cpu_weight));
    let io_weight = top_slice
        .as_deref()
        .and_then(read_cgroup_io_weight)
        .or_else(|| slice_root.and_then(read_cgroup_io_weight))
        .or_else(|| daemon_root.and_then(read_cgroup_io_weight))
        .or_else(|| unit.and_then(|u| u.io_weight));
    (cpu_weight, io_weight)
}

/// Walks `daemon_root` ancestors up to `cgroup_root` looking for `cpuset.cpus.effective` before
/// checking `slice_root` ancestors, standard `nix-build.slice` paths, caller `self_cg`, and root.
pub fn find_effective_cpuset_threads(
    cgroup_root: &Path,
    daemon_root: Option<&Path>,
    slice_root: Option<&Path>,
    self_cg: Option<&Path>,
) -> Option<u16> {
    fn push_ancestors(start: &Path, cgroup_root: &Path, candidates: &mut Vec<PathBuf>) {
        let mut cur = Some(start);
        while let Some(dir) = cur {
            if dir == cgroup_root {
                break;
            }
            if !candidates.iter().any(|p| p == dir) {
                candidates.push(dir.to_path_buf());
            }
            if !dir.starts_with(cgroup_root) {
                break;
            }
            cur = dir.parent();
        }
    }

    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Some(d) = daemon_root {
        push_ancestors(d, cgroup_root, &mut candidates);
    }
    if let Some(s) = slice_root {
        push_ancestors(s, cgroup_root, &mut candidates);
    }
    for fallback in [
        cgroup_root.join("nix.slice/nix-build.slice"),
        cgroup_root.join("nix-build.slice"),
    ] {
        if !candidates.iter().any(|p| p == &fallback) {
            candidates.push(fallback);
        }
    }
    if let Some(self_dir) = self_cg {
        push_ancestors(self_dir, cgroup_root, &mut candidates);
    }
    candidates.push(cgroup_root.to_path_buf());

    for dir in candidates {
        if let Ok(raw) = fs::read_to_string(dir.join("cpuset.cpus.effective"))
            && let Some(count) = parse_cpulist(&raw)
        {
            return Some(count.max(1));
        }
    }
    None
}

/// Collects deduplicated PIDs from `cgroup.procs` across `root` and descendant directories
/// up to `max_depth` (depth 2 matches `find_drv_cgroup_dir`).
pub fn collect_cgroup_tree_pids_depth(root: &Path, max_depth: usize) -> Vec<u32> {
    fn walk(dir: &Path, depth_remaining: usize, pids: &mut Vec<u32>) {
        if let Ok(raw) = fs::read_to_string(dir.join("cgroup.procs")) {
            pids.extend(parse_cgroup_procs(&raw));
        }
        if depth_remaining == 0 {
            return;
        }
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                if entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
                    walk(&entry.path(), depth_remaining - 1, pids);
                }
            }
        }
    }

    let mut pids = Vec::new();
    walk(root, max_depth, &mut pids);
    pids.sort_unstable();
    pids.dedup();
    pids
}

/// Parses `/proc/<pid>/status`, preferring `RssAnon + RssShmem` to avoid double-counting shared
/// binaries/file cache across forked compiler workers, falling back to `VmRSS` when absent.
pub fn parse_proc_status(raw: &str) -> Option<ProcStatusSample> {
    let mut uid = None;
    let mut rss_anon = None;
    let mut rss_shmem = None;
    let mut vm_rss_bytes = 0u64;
    let mut vm_swap_bytes = 0u64;
    let mut threads = 0u32;

    for line in raw.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        match key.trim() {
            "Uid" => {
                uid = parts.next().and_then(|v| v.parse::<u32>().ok());
            }
            "RssAnon" => {
                if let Some(kb) = parts.next().and_then(|v| v.parse::<u64>().ok()) {
                    rss_anon = Some(kb.saturating_mul(1024));
                }
            }
            "RssShmem" => {
                if let Some(kb) = parts.next().and_then(|v| v.parse::<u64>().ok()) {
                    rss_shmem = Some(kb.saturating_mul(1024));
                }
            }
            "VmRSS" => {
                if let Some(kb) = parts.next().and_then(|v| v.parse::<u64>().ok()) {
                    vm_rss_bytes = kb.saturating_mul(1024);
                }
            }
            "VmSwap" => {
                if let Some(kb) = parts.next().and_then(|v| v.parse::<u64>().ok()) {
                    vm_swap_bytes = kb.saturating_mul(1024);
                }
            }
            "Threads" => {
                if let Some(t) = parts.next().and_then(|v| v.parse::<u32>().ok()) {
                    threads = t;
                }
            }
            _ => {}
        }
    }

    let (anon_bytes, shmem_bytes) = if rss_anon.is_some() || rss_shmem.is_some() {
        (rss_anon.unwrap_or(0), rss_shmem.unwrap_or(0))
    } else {
        (vm_rss_bytes, 0)
    };

    Some(ProcStatusSample {
        uid: uid?,
        anon_bytes,
        shmem_bytes,
        vm_swap_bytes,
        threads,
    })
}

pub fn parse_proc_stat_cpu_ticks(raw: &str) -> Option<ProcStatCpuTicks> {
    // Field 2 (`comm`) may contain spaces and parentheses; anchor on the last `)`.
    let after_comm = raw.rsplit_once(')')?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    if fields.len() <= 14 {
        return None;
    }
    Some(ProcStatCpuTicks {
        utime: fields[11].parse().ok()?,
        stime: fields[12].parse().ok()?,
        cutime: fields[13].parse().ok()?,
        cstime: fields[14].parse().ok()?,
    })
}

pub fn parse_nixbld_uids(passwd_raw: &str) -> Vec<u32> {
    let mut uids = Vec::new();
    for line in passwd_raw.lines() {
        let mut cols = line.split(':');
        let (Some(user), Some(_), Some(uid_str)) = (cols.next(), cols.next(), cols.next()) else {
            continue;
        };
        if user.starts_with("nixbld")
            && let Ok(uid) = uid_str.parse::<u32>()
        {
            uids.push(uid);
        }
    }
    uids.sort_unstable();
    uids.dedup();
    uids
}

/// Checks whether a kernel journal line reports an OOM kill inside `nix-build@<drv_hash>`.
pub fn journal_line_matches_drv_oom(line: &str, drv_hash: &str) -> bool {
    if drv_hash.is_empty() {
        return false;
    }
    let needle = format!("nix-build@{drv_hash}");
    if !line.contains(&needle) {
        return false;
    }
    let lower = line.to_ascii_lowercase();
    lower.contains("task_memcg=")
        || lower.contains("oom-kill")
        || lower.contains("out of memory")
        || lower.contains("killed process")
}

/// Reads and parses `io.pressure` from a cgroup v2 directory if present and readable.
pub fn read_cgroup_io_psi(dir: &Path) -> Option<PsiMetric> {
    let raw = fs::read_to_string(dir.join("io.pressure")).ok()?;
    parse_psi(&raw).ok()
}

/// Reads and parses `cpu.pressure` from a cgroup v2 directory if present and readable.
pub fn read_cgroup_cpu_psi(dir: &Path) -> Option<PsiMetric> {
    let raw = fs::read_to_string(dir.join("cpu.pressure")).ok()?;
    parse_psi(&raw).ok()
}

/// Reads `usage_usec` from `<dir>/cpu.stat` if present and readable.
pub fn read_cgroup_cpu_usage_usec(dir: &Path) -> Option<u64> {
    let raw = fs::read_to_string(dir.join("cpu.stat")).ok()?;
    parse_cgroup_cpu_usage_usec(&raw)
}

/// Reads `cpu.weight` from a cgroup v2 directory if present and valid (`1..=10000`).
pub fn read_cgroup_cpu_weight(dir: &Path) -> Option<u64> {
    let raw = fs::read_to_string(dir.join("cpu.weight")).ok()?;
    parse_cgroup_cpu_weight(&raw)
}

/// Reads `io.weight` from a cgroup v2 directory if present and valid (`1..=10000`).
pub fn read_cgroup_io_weight(dir: &Path) -> Option<u64> {
    let raw = fs::read_to_string(dir.join("io.weight")).ok()?;
    parse_cgroup_io_weight(&raw)
}

/// Reads build-scoped cgroup `io.pressure`, preferring the dedicated Nix build slice
/// (`nix-build.slice/io.pressure`) and falling back to `nix-daemon.service/io.pressure`.
pub fn read_build_cgroup_io_psi(
    slice_root: Option<&Path>,
    daemon_root: Option<&Path>,
) -> Option<PsiMetric> {
    if let Some(slice_dir) = slice_root
        && let Some(metric) = read_cgroup_io_psi(slice_dir)
    {
        return Some(metric);
    }
    daemon_root.and_then(read_cgroup_io_psi)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CgroupPopulation {
    Populated,
    Unpopulated,
    Unknown,
}

/// Parses `populated <0|1>` from cgroup v2 `cgroup.events`.
pub fn parse_cgroup_events_populated(raw: &str) -> Option<bool> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if let (Some("populated"), Some(val)) = (parts.next(), parts.next()) {
            return match val {
                "1" => Some(true),
                "0" => Some(false),
                _ => None,
            };
        }
    }
    None
}

/// Inspects `cgroup.events` (`populated`) and falls back to `pids.current` to distinguish
/// live build cgroups from leftover empty `nix-build@*` directories in sysfs.
pub fn cgroup_dir_population(cg_dir: &Path) -> CgroupPopulation {
    if let Ok(raw) = fs::read_to_string(cg_dir.join("cgroup.events"))
        && let Some(populated) = parse_cgroup_events_populated(&raw)
    {
        return if populated {
            CgroupPopulation::Populated
        } else {
            CgroupPopulation::Unpopulated
        };
    }
    if let Ok(raw) = fs::read_to_string(cg_dir.join("pids.current"))
        && let Some(pids) = parse_cgroup_u64(&raw)
    {
        return if pids > 0 {
            CgroupPopulation::Populated
        } else {
            CgroupPopulation::Unpopulated
        };
    }
    CgroupPopulation::Unknown
}

/// Returns `true` when a previously cached build cgroup directory still holds active build
/// processes rather than a stale empty leftover directory.
pub fn is_cached_cgroup_live(cg_dir: &Path, stats: &CgroupStats) -> bool {
    match cgroup_dir_population(cg_dir) {
        CgroupPopulation::Populated => true,
        CgroupPopulation::Unpopulated => false,
        CgroupPopulation::Unknown => stats.pids_current > 0 || stats.live_commit_bytes() > 0,
    }
}

/// Scans `<daemon_cg>` (depth 1-2) and `<daemon_cg>/..` (depth 1) using `read_dir()` for
/// `nix-build@<drv_hash>-*` directories. Never uses `inotify` (unsupported on `kernfs`).
///
/// Prefers populated directories (`cgroup.events` `populated 1` or `pids.current > 0`) broken
/// by newest modification time, and ignores explicitly unpopulated leftover directories so
/// stale cgroups from interrupted runs never poison live telemetry or retries.
pub fn find_drv_cgroup_dir(daemon_cg: &Path, drv_hash: &str) -> Option<PathBuf> {
    if drv_hash.is_empty() {
        return None;
    }
    let prefix = format!("nix-build@{drv_hash}-");
    let mut matches = Vec::new();
    collect_dirs_for_prefix(daemon_cg, &prefix, 2, &mut matches);
    if let Some(parent) = daemon_cg.parent()
        && parent.file_name().and_then(|n| n.to_str()) != Some("system.slice")
    {
        collect_dirs_for_prefix(parent, &prefix, 1, &mut matches);
    }

    let mut populated_candidates: Vec<(Option<SystemTime>, PathBuf)> = Vec::new();
    let mut unknown_candidates: Vec<(Option<SystemTime>, PathBuf)> = Vec::new();

    for path in matches {
        let mtime = fs::metadata(&path).ok().and_then(|m| m.modified().ok());
        match cgroup_dir_population(&path) {
            CgroupPopulation::Populated => populated_candidates.push((mtime, path)),
            CgroupPopulation::Unknown => unknown_candidates.push((mtime, path)),
            CgroupPopulation::Unpopulated => {}
        }
    }

    let pick_newest = |candidates: Vec<(Option<SystemTime>, PathBuf)>| {
        candidates
            .into_iter()
            .max_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
            .map(|(_, path)| path)
    };

    if !populated_candidates.is_empty() {
        pick_newest(populated_candidates)
    } else {
        pick_newest(unknown_candidates)
    }
}

fn collect_dirs_for_prefix(dir: &Path, prefix: &str, depth: usize, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut subdirs = Vec::new();

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        let path = entry.path();
        let is_dir = entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false);
        if !is_dir {
            continue;
        }
        if name.starts_with(prefix) {
            out.push(path);
        } else if depth > 1 {
            subdirs.push(path);
        }
    }

    if depth > 1 {
        for sub in subdirs {
            collect_dirs_for_prefix(&sub, prefix, depth - 1, out);
        }
    }
}

/// Returns `true` for errors produced when Nix calls `destroyCgroup()` mid-read (`ENOENT`/`ENODEV`).
pub fn is_cgroup_teardown_error(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::NotFound {
        return true;
    }
    is_enodev(err)
}

/// Reads a single cgroup v2 directory into `CgroupStats`, returning `Ok(None)` cleanly if the
/// cgroup is torn down (`ENOENT`/`ENODEV`) during sampling.
pub fn read_cgroup_dir_stats(cg_dir: &Path) -> io::Result<Option<CgroupStats>> {
    let mem_stat_raw = match fs::read_to_string(cg_dir.join("memory.stat")) {
        Ok(s) => s,
        Err(err) if is_cgroup_teardown_error(&err) => return Ok(None),
        Err(err) => return Err(err),
    };
    let mut stats = parse_cgroup_memory_stat(&mem_stat_raw);

    stats.memory_current_bytes = match read_optional_cgroup_file(cg_dir, "memory.current")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw).unwrap_or(0),
        CgroupFileRead::Missing | CgroupFileRead::TornDown => return Ok(None),
    };
    stats.memory_peak_bytes = match read_optional_cgroup_file(cg_dir, "memory.peak")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw),
        CgroupFileRead::Missing => None,
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.swap_current_bytes = match read_optional_cgroup_file(cg_dir, "memory.swap.current")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw).unwrap_or(0),
        CgroupFileRead::Missing => 0,
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.swap_peak_bytes = match read_optional_cgroup_file(cg_dir, "memory.swap.peak")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw),
        CgroupFileRead::Missing => None,
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.oom_kill_count = match read_optional_cgroup_file(cg_dir, "memory.events")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_memory_events(&raw).oom_kill,
        CgroupFileRead::Missing => 0,
        CgroupFileRead::TornDown => return Ok(None),
    };
    let cpu_stat = match read_optional_cgroup_file(cg_dir, "cpu.stat")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_cpu_stat(&raw),
        CgroupFileRead::Missing => CgroupCpuStat::default(),
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.cpu_user_sec = cpu_stat.user_sec();
    stats.cpu_sys_sec = cpu_stat.system_sec();

    let io_stat = match read_optional_cgroup_file(cg_dir, "io.stat")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_io_stat(&raw),
        CgroupFileRead::Missing => CgroupIoStat::default(),
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.io_read_bytes = io_stat.read_bytes;
    stats.io_write_bytes = io_stat.write_bytes;

    stats.pids_current = match read_optional_cgroup_file(cg_dir, "pids.current")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw)
            .map(|v| v.min(u32::MAX as u64) as u32)
            .unwrap_or(0),
        CgroupFileRead::Missing => 0,
        CgroupFileRead::TornDown => return Ok(None),
    };
    stats.pids_peak = match read_optional_cgroup_file(cg_dir, "pids.peak")? {
        CgroupFileRead::Ok(raw) => parse_cgroup_u64(&raw).map(|v| v.min(u32::MAX as u64) as u32),
        CgroupFileRead::Missing => None,
        CgroupFileRead::TornDown => return Ok(None),
    };

    // Guard against teardown occurring after the final optional read.
    if !cg_dir.exists() {
        return Ok(None);
    }

    Ok(Some(stats))
}

enum CgroupFileRead {
    Ok(String),
    Missing,
    TornDown,
}

fn is_enodev(err: &io::Error) -> bool {
    #[cfg(unix)]
    {
        err.raw_os_error() == Some(libc::ENODEV)
    }
    #[cfg(not(unix))]
    {
        let _ = err;
        false
    }
}

/// On kernfs, `rmdir` makes subsequent `open()` calls return `ENOENT` and `read()` on already-open
/// FDs return `ENODEV`. Checking `!cg_dir.exists()` on `NotFound` distinguishes a genuinely absent
/// optional controller file from mid-read cgroup teardown so partial zeroed stats are never emitted.
fn read_optional_cgroup_file(cg_dir: &Path, filename: &str) -> io::Result<CgroupFileRead> {
    match fs::read_to_string(cg_dir.join(filename)) {
        Ok(s) => Ok(CgroupFileRead::Ok(s)),
        Err(err) if is_enodev(&err) => Ok(CgroupFileRead::TornDown),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cg_dir.exists() {
                Ok(CgroupFileRead::Missing)
            } else {
                Ok(CgroupFileRead::TornDown)
            }
        }
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Ok(CgroupFileRead::Missing),
        Err(err) => Err(err),
    }
}

/// Checks whether a systemd slice unit name is a dedicated non-system slice, never matching
/// `system.slice`, `user.slice`, or `-.slice`.
pub fn is_dedicated_nix_slice_name(name: &str) -> bool {
    let trimmed = name.trim();
    trimmed.ends_with(".slice") && !matches!(trimmed, "system.slice" | "user.slice" | "-.slice")
}

/// Resolves a dedicated non-system slice for fallback memory/OOM accounting, never returning
/// `/sys/fs/cgroup/system.slice` (which would count every unrelated systemd service on the host).
pub fn is_dedicated_nix_slice(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(is_dedicated_nix_slice_name)
}

pub fn host_thread_count() -> u16 {
    std::thread::available_parallelism()
        .map(|n| n.get().min(u16::MAX as usize) as u16)
        .unwrap_or(1)
        .max(1)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::types::{GIB, MIB, SwapKind};

    #[test]
    fn parses_cpulist_ranges_singletons_overlaps_and_rejects_malformed() {
        assert_eq!(parse_cpulist("0"), Some(1));
        assert_eq!(parse_cpulist("7\n"), Some(1));
        assert_eq!(parse_cpulist("0-31\n"), Some(32));
        assert_eq!(parse_cpulist("0-7,16-23"), Some(16));
        assert_eq!(parse_cpulist("0-3,8,12-15"), Some(9));
        assert_eq!(parse_cpulist("0,2,4,6"), Some(4));
        assert_eq!(parse_cpulist("4-7,0-5"), Some(8));
        assert_eq!(parse_cpulist("16-23, 0-7"), Some(16));

        for bad in [
            "", "   \n", "8-4", "0-", "-3", "0-1-2", "0,,2", "abc", "0-abc",
        ] {
            assert_eq!(parse_cpulist(bad), None, "expected None for {bad:?}");
        }

        assert_eq!(
            parse_proc_self_cgroup_v2_path("0::/user.slice/user-1000.slice/session-1.scope\n"),
            Some("user.slice/user-1000.slice/session-1.scope".to_owned())
        );
        assert_eq!(
            parse_proc_self_cgroup_v2_path("0::/\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_proc_self_cgroup_v2_path("1:name=systemd:/foo\n"),
            None
        );
    }

    #[test]
    fn expands_nested_systemd_slices_walks_daemon_ancestors_and_collects_depth2_pids() {
        assert_eq!(
            systemd_slice_cgroup_rel_path("-.slice"),
            Some(PathBuf::new())
        );
        assert_eq!(
            systemd_slice_cgroup_rel_path("system.slice"),
            Some(PathBuf::from("system.slice"))
        );
        assert_eq!(
            systemd_slice_cgroup_rel_path("nix-build.slice"),
            Some(PathBuf::from("nix.slice/nix-build.slice"))
        );
        assert_eq!(
            systemd_slice_cgroup_rel_path("a-b-c.slice"),
            Some(PathBuf::from("a.slice/a-b.slice/a-b-c.slice"))
        );
        assert_eq!(
            systemd_slice_cgroup_rel_path("nix\\x2dbuild.slice"),
            Some(PathBuf::from("nix\\x2dbuild.slice"))
        );
        for bad in [
            "",
            "foo.service",
            ".slice",
            "-a.slice",
            "a--b.slice",
            "a/b.slice",
        ] {
            assert_eq!(systemd_slice_cgroup_rel_path(bad), None);
        }

        // Ancestor walk finds parent slice `cpuset.cpus.effective` BEFORE caller `self_cg`.
        let dir = TempDir::new().unwrap();
        let cg_root = dir.path();
        let nix_slice = cg_root.join("nix.slice");
        let build_slice = nix_slice.join("nix-build.slice");
        let daemon = build_slice.join("nix-daemon.service");
        let self_cg = cg_root.join("user.slice/user-1000.slice");
        fs::create_dir_all(&daemon).unwrap();
        fs::create_dir_all(&self_cg).unwrap();
        fs::write(cg_root.join("cpuset.cpus.effective"), "0-31\n").unwrap();
        fs::write(nix_slice.join("cpuset.cpus.effective"), "0-15\n").unwrap();
        fs::write(self_cg.join("cpuset.cpus.effective"), "0-3\n").unwrap();

        assert_eq!(
            find_effective_cpuset_threads(
                cg_root,
                Some(&daemon),
                Some(&build_slice),
                Some(&self_cg)
            ),
            Some(16)
        );
        // When daemon & slice don't exist, falls back to self_cg before root.
        assert_eq!(
            find_effective_cpuset_threads(cg_root, None, None, Some(&self_cg)),
            Some(4)
        );

        // Depth-2 PID collection finds supervisor/nix-build@* children.
        let depth2 = daemon.join("supervisor/nix-build@aaaa-30001");
        fs::create_dir_all(&depth2).unwrap();
        fs::write(daemon.join("cgroup.procs"), "10\n").unwrap();
        fs::write(daemon.join("supervisor/cgroup.procs"), "20\n").unwrap();
        fs::write(depth2.join("cgroup.procs"), "30\n20\n").unwrap();
        assert_eq!(collect_cgroup_tree_pids_depth(&daemon, 2), vec![10, 20, 30]);
    }

    #[test]
    fn parses_swap_topologies_none_disk_multi_zram_and_hybrid() {
        let header_only = "Filename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n";
        let none = parse_proc_swaps_with_zram(header_only, |_| None, false);
        assert_eq!(none.kind(), SwapKind::None);
        assert_eq!(none.disk_swap_used_ratio(), None);
        assert_eq!(none.zram_used_ratio(), None);

        let multi_disk = "\
Filename                                Type            Size            Used            Priority
/dev/nvme0n1p3                          partition       67108864        16777216        -2
/dev/sda2                               partition       67108864        16777216        -3
";
        let disk = parse_proc_swaps_with_zram(multi_disk, |_| None, true);
        assert_eq!(disk.kind(), SwapKind::DiskOnly);
        assert_eq!(disk.disk_total_bytes, 128 * GIB);
        assert_eq!(disk.disk_used_bytes, 32 * GIB);
        assert_eq!(disk.zram_total_bytes, 0);
        assert!(disk.zswap_enabled);
        assert!((disk.disk_swap_used_ratio().unwrap() - 0.25).abs() < 1e-9);

        let zram_only_raw = "\
Filename                                Type            Size            Used            Priority
/dev/zram0                              partition       8388608         4194304         100
";
        let zram = parse_proc_swaps_with_zram(
            zram_only_raw,
            |dev| {
                assert_eq!(dev, "zram0");
                parse_zram_mm_stat_mem_used_total(
                    "4294967296 900000000 1073741824 0 1200000000 0 0",
                )
            },
            false,
        );
        assert_eq!(zram.kind(), SwapKind::ZramOnly);
        assert_eq!(zram.zram_total_bytes, 8 * GIB);
        assert_eq!(zram.zram_used_bytes, 4 * GIB);
        assert_eq!(zram.zram_mem_used_bytes, GIB);
        assert!((zram.zram_used_ratio().unwrap() - 0.5).abs() < 1e-9);
        assert!((zram.zram_ram_factor() - 0.25).abs() < 1e-9);
        assert_eq!(zram.solo_swap_headroom_bytes(), 0);

        // Conservative zram_used / 2 fallback when mm_stat is unreadable.
        let zram_fallback = parse_proc_swaps_with_zram(zram_only_raw, |_| None, false);
        assert_eq!(zram_fallback.kind(), SwapKind::ZramOnly);
        assert_eq!(zram_fallback.zram_mem_used_bytes, 2 * GIB);
        assert!((zram_fallback.zram_ram_factor() - 0.5).abs() < 1e-9);

        let hybrid_raw = "\
Filename                                Type            Size            Used            Priority
/dev/zram0                              partition       8388608         4194304         100
/dev/nvme0n1p3                          partition       67108864        4194304         -2
";
        let hybrid =
            parse_proc_swaps_with_zram(hybrid_raw, |_| Some(GIB), parse_zswap_enabled("Y\n"));
        assert_eq!(hybrid.kind(), SwapKind::Hybrid);
        assert_eq!(hybrid.disk_total_bytes, 64 * GIB);
        assert_eq!(hybrid.disk_used_bytes, 4 * GIB);
        assert_eq!(hybrid.zram_total_bytes, 8 * GIB);
        assert_eq!(hybrid.zram_used_bytes, 4 * GIB);
        assert_eq!(hybrid.zram_mem_used_bytes, GIB);
        assert!(hybrid.zswap_enabled);
        assert!((hybrid.zram_ram_factor() - 0.125).abs() < 1e-9);
        assert!(!parse_zswap_enabled("N\n"));
    }

    #[test]
    fn rolling_cpu_busy_window_enforces_min_span_5s_window_and_saturating_iowait() {
        let raw = "\
cpu  1000 100 500 8000 400 0 0 0 50 0
cpu0 500 50 250 4000 200 0 0 0 25 0
";
        let t0 = parse_proc_stat_host_cpu(raw).unwrap();
        assert_eq!(t0.user, 1000);
        assert_eq!(t0.iowait, 400);

        let mut win = CpuBusyWindow::new();
        assert_eq!(win.push_and_compute(0.0, t0), None);

        let t1 = HostCpuTicks {
            user: 1050,
            idle: 8050,
            ..t0
        };
        assert_eq!(win.push_and_compute(1.5, t1), None);

        // At t=2.0s: +100 busy, +300 idle -> 25% busy.
        let t2 = HostCpuTicks {
            user: 1100,
            idle: 8300,
            ..t0
        };
        let r2 = win.push_and_compute(2.0, t2).unwrap();
        assert!((r2 - 0.25).abs() < 1e-9);

        // Simulate SMP iowait regression (400 -> 395) + heavy ZFS iowait; must not panic/underflow.
        let t_reg = HostCpuTicks {
            user: 1100,
            idle: 8500,
            iowait: 395,
            ..t0
        };
        let r_reg = win.push_and_compute(4.0, t_reg).unwrap();
        assert!((r_reg - (100.0 / 600.0)).abs() < 1e-9);

        // Advance past 5s window so t0 is evicted and only recent quiet interval counts.
        let t5 = HostCpuTicks {
            user: 1200,
            idle: 9000,
            ..t0
        };
        assert!(win.push_and_compute(5.0, t5).is_some());

        let t7 = HostCpuTicks {
            user: 1200,
            idle: 10000,
            ..t5
        };
        let r7 = win.push_and_compute(7.5, t7).unwrap();
        assert!(r7 < 0.15, "expected evicted busy spike, got {r7}");
    }

    #[test]
    fn idle_socket_activated_daemon_and_pre_first_build_pass_delegation_check() {
        let idle_unit = parse_systemctl_show(
            "\
Slice=nix-build.slice
ControlGroup=
ActiveState=inactive
SubState=dead
Delegate=yes
CPUAccounting=yes
MemoryAccounting=yes
IOAccounting=yes
TasksAccounting=yes
",
        );
        assert!(idle_unit.is_idle());
        assert!(idle_unit.has_dedicated_slice());
        assert!(idle_unit.all_accounting_enabled());
        assert!(idle_unit.delegate);

        let all_ctrls: Vec<String> = REQUIRED_CGROUP_CONTROLLERS
            .iter()
            .map(|s| (*s).to_owned())
            .collect();

        let idle_status = evaluate_cgroup_delegation(
            true,
            false,
            &all_ctrls,
            &[],
            Some(&idle_unit),
            Some("active"),
        );
        assert!(idle_status.daemon_idle_socket_ready);
        assert!(idle_status.cgroup_delegation_ok);

        // Idle daemon with Delegate=no must NOT report OK even with dedicated slice + accounting,
        // because systemd can clear cgroup.subtree_control without delegation.
        let mut no_delegate = idle_unit.clone();
        no_delegate.delegate = false;
        let no_del_status = evaluate_cgroup_delegation(
            true,
            false,
            &all_ctrls,
            &[],
            Some(&no_delegate),
            Some("active"),
        );
        assert!(!no_del_status.daemon_idle_socket_ready);
        assert!(!no_del_status.cgroup_delegation_ok);

        assert!(has_core_cgroup_controllers(&[
            "cpu".to_owned(),
            "memory".to_owned()
        ]));
        assert!(!has_core_cgroup_controllers(&["cpu".to_owned()]));

        // Idle daemon with inactive socket must fail.
        let dead_socket = evaluate_cgroup_delegation(
            true,
            false,
            &all_ctrls,
            &[],
            Some(&idle_unit),
            Some("inactive"),
        );
        assert!(!dead_socket.daemon_idle_socket_ready);
        assert!(!dead_socket.cgroup_delegation_ok);

        // Active daemon pre-first-build: Delegate=yes and cgroup.controllers has all 4.
        let active_unit = parse_systemctl_show(
            "ActiveState=active\nSubState=running\nDelegate=cpu memory io pids\nSlice=nix-build.slice\n",
        );
        assert!(active_unit.delegate);
        let pre_build = evaluate_cgroup_delegation(
            true,
            true,
            &all_ctrls,
            &[],
            Some(&active_unit),
            Some("active"),
        );
        assert!(!pre_build.subtree_has_all_controllers);
        assert!(pre_build.cgroup_delegation_ok);
    }

    #[test]
    fn parses_proc_meminfo() {
        let raw = "\
MemTotal:       134217728 kB
MemFree:         12345678 kB
MemAvailable:    45678912 kB
Buffers:           100000 kB
SwapTotal:      134217728 kB
SwapFree:       100663296 kB
";
        let mem = parse_meminfo(raw).unwrap();
        assert_eq!(mem.mem_total_bytes, 134_217_728 * 1024);
        assert_eq!(mem.mem_available_bytes, 45_678_912 * 1024);
        assert_eq!(mem.swap.disk_total_bytes, 134_217_728 * 1024);
        assert_eq!(mem.swap.disk_free_bytes(), 100_663_296 * 1024);
        assert!((mem.swap.disk_swap_used_ratio().unwrap() - 0.25).abs() < 1e-6);
    }

    #[test]
    fn parses_meminfo_without_swap_and_rejects_missing_required() {
        let no_swap = "MemTotal: 16777216 kB\nMemAvailable: 8388608 kB\n";
        let mem = parse_meminfo(no_swap).unwrap();
        assert_eq!(mem.mem_total_bytes, 16 * GIB);
        assert_eq!(mem.swap.kind(), SwapKind::None);
        assert_eq!(mem.swap.disk_swap_used_ratio(), None);

        assert!(parse_meminfo("MemTotal: 1000 kB\n").is_err());
    }

    #[test]
    fn parses_psi_memory_io_and_some_only_cpu() {
        let raw = "\
some avg10=12.34 avg60=5.67 avg300=1.23 total=987654321
full avg10=3.21 avg60=0.98 avg300=0.12 total=123456
";
        let psi = parse_psi(raw).unwrap();
        assert!((psi.some_avg10 - 12.34).abs() < 1e-9);
        assert!((psi.some_avg60 - 5.67).abs() < 1e-9);
        assert!((psi.some_avg300 - 1.23).abs() < 1e-9);
        assert!((psi.full_avg10 - 3.21).abs() < 1e-9);
        assert!((psi.full_avg60 - 0.98).abs() < 1e-9);
        assert!((psi.full_avg300 - 0.12).abs() < 1e-9);

        // `/proc/pressure/cpu` commonly exposes only a `some` line without `full`.
        let cpu_psi = parse_psi("some avg10=4.25 avg60=2.10 avg300=0.95 total=12345678\n").unwrap();
        assert!((cpu_psi.some_avg10 - 4.25).abs() < 1e-9);
        assert!((cpu_psi.some_avg60 - 2.10).abs() < 1e-9);
        assert!((cpu_psi.some_avg300 - 0.95).abs() < 1e-9);
        assert_eq!(cpu_psi.full_avg10, 0.0);

        assert!(parse_psi("").is_err());
        assert!(parse_psi("some avg10=NaN avg60=0 avg300=0\n").is_err());
    }

    #[test]
    fn parses_loadavg() {
        let (l1, l5, l15) = parse_loadavg("3.42 4.10 2.85 3/942 44123\n").unwrap();
        assert!((l1 - 3.42).abs() < 1e-9);
        assert!((l5 - 4.10).abs() < 1e-9);
        assert!((l15 - 2.85).abs() < 1e-9);
        assert!(parse_loadavg("1.0 2.0").is_err());
    }

    #[test]
    fn parses_zfs_arcstats() {
        let raw = "\
5 1 0x01 114 29568 15994735096 150248723640154
name                            type data
hits                            4    12345678
c_min                           4    4294967296
c_max                           4    133895602176
size                            4    85899345920
dnode_size                      4    6442450944
";
        let arc = parse_arcstats(raw).unwrap();
        assert_eq!(arc.c_min_bytes, 4 * GIB);
        assert_eq!(arc.c_max_bytes, 133_895_602_176);
        assert_eq!(arc.size_bytes, 80 * GIB);
        assert_eq!(arc.dnode_size_bytes, 6 * GIB);
        assert_eq!(arc.reclaimable_bytes(), 74 * GIB);

        assert!(parse_arcstats("name type data\nhits 4 10\n").is_err());
    }

    #[test]
    fn parses_cgroup_stat_files() {
        let mem_stat = parse_cgroup_memory_stat(
            "\
anon 10737418240
file 21474836480
kernel 536870912
kernel_stack 16777216
pagetables 33554432
shmem 1073741824
slab_reclaimable 268435456
slab_unreclaimable 67108864
zswap 2147483648
",
        );
        assert_eq!(mem_stat.anon_bytes, 10 * GIB);
        assert_eq!(mem_stat.shmem_bytes, GIB);
        assert_eq!(mem_stat.kernel_stack_bytes, 16 * MIB);
        assert_eq!(mem_stat.pagetables_bytes, 32 * MIB);
        assert_eq!(mem_stat.slab_unreclaimable_bytes, 64 * MIB);
        assert_eq!(mem_stat.zswap_bytes, 2 * GIB);
        assert_eq!(mem_stat.anon_commit_bytes(), 11 * GIB + 112 * MIB);
        assert_eq!(mem_stat.ram_commit_bytes(), 13 * GIB + 112 * MIB);

        let cpu = parse_cgroup_cpu_stat(
            "\
usage_usec 12345678
user_usec 10500000
system_usec 1845678
nr_periods 100
",
        );
        assert_eq!(cpu.usage_usec, 12_345_678);
        assert!((cpu.user_sec() - 10.5).abs() < 1e-9);
        assert!((cpu.system_sec() - 1.845_678).abs() < 1e-9);

        let io = parse_cgroup_io_stat(
            "\
259:0 rbytes=1048576 wbytes=2097152 rios=10 wios=20 dbytes=0 dios=0
8:16 rbytes=524288 wbytes=1048576 rios=5 wios=8 dbytes=0 dios=0
",
        );
        assert_eq!(io.read_bytes, 1_572_864);
        assert_eq!(io.write_bytes, 3_145_728);

        let ev = parse_cgroup_memory_events(
            "\
low 0
high 0
max 2
oom 1
oom_kill 3
",
        );
        assert_eq!(ev.oom_kill, 3);
        assert_eq!(parse_cgroup_u64("4096\n"), Some(4096));
        assert_eq!(parse_cgroup_u64("max\n"), None);
        assert_eq!(
            parse_cgroup_procs("102\n45\n102\n999\n"),
            vec![45, 102, 999]
        );
    }

    #[test]
    fn parses_proc_solo_and_guards_empty_drv_hash() {
        let status_split = "\
Name:\tcc1plus
Uid:\t30001\t30001\t30001\t30001
VmRSS:\t2048000 kB
RssAnon:\t1500000 kB
RssFile:\t500000 kB
RssShmem:\t48000 kB
VmSwap:\t512000 kB
Threads:\t4
";
        let sample = parse_proc_status(status_split).unwrap();
        assert_eq!(sample.uid, 30001);
        assert_eq!(sample.anon_bytes, 1_500_000 * 1024);
        assert_eq!(sample.shmem_bytes, 48_000 * 1024);
        assert_eq!(sample.vm_swap_bytes, 512_000 * 1024);
        assert_eq!(sample.threads, 4);

        let status_fallback = "Uid:\t30001\nVmRSS:\t1024 kB\nThreads:\t2\n";
        let fb = parse_proc_status(status_fallback).unwrap();
        assert_eq!(fb.anon_bytes, 1024 * 1024);
        assert_eq!(fb.shmem_bytes, 0);

        let stat =
            "12345 (rustc (worker 1)) R 1 2 3 0 -1 4194304 10 20 0 0 1500 320 400 80 20 0 8 0 100";
        let ticks = parse_proc_stat_cpu_ticks(stat).unwrap();
        assert_eq!(ticks.utime, 1500);
        assert_eq!(ticks.stime, 320);
        assert_eq!(ticks.cutime, 400);
        assert_eq!(ticks.cstime, 80);

        let passwd = "root:x:0:0:root:/root:/bin/sh\nnixbld1:x:30001:30000:Nix:/var/empty:/sbin/nologin\nnixbld2:x:30002:30000:Nix:/var/empty:/sbin/nologin\n";
        assert_eq!(parse_nixbld_uids(passwd), vec![30001, 30002]);

        let hash = "0123456789abcdef0123456789abcdef";
        let oom_line = "Dec 25 12:00:00 build-host kernel: oom-kill:constraint=CONSTRAINT_NONE,task_memcg=/nix-build.slice/nix-daemon.service/nix-build@0123456789abcdef0123456789abcdef-30001,task=cc1plus,pid=999,uid=30001";
        assert!(journal_line_matches_drv_oom(oom_line, hash));
        assert!(!journal_line_matches_drv_oom(oom_line, ""));
        assert!(!journal_line_matches_drv_oom(
            "Dec 25 12:00:00 build-host kernel: oom-kill:task_memcg=/nix-build.slice/nix-daemon.service/nix-build@ffffffffffffffffffffffffffffffff-30001",
            hash
        ));
    }

    #[test]
    fn dedicated_slice_check_rejects_system_slice() {
        assert!(is_dedicated_nix_slice(Path::new(
            "/sys/fs/cgroup/nix-build.slice"
        )));
        assert!(!is_dedicated_nix_slice(Path::new(
            "/sys/fs/cgroup/system.slice"
        )));
        assert!(!is_dedicated_nix_slice(Path::new(
            "/sys/fs/cgroup/user.slice"
        )));
        assert!(!is_dedicated_nix_slice(Path::new(
            "/sys/fs/cgroup/nix-daemon.service"
        )));
    }

    #[test]
    fn scans_daemon_and_parent_cgroups_and_reads_stats() {
        let dir = TempDir::new().unwrap();
        let slice = dir.path().join("nix-build.slice");
        let daemon = slice.join("nix-daemon.service");
        let hash1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let hash2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let hash3 = "cccccccccccccccccccccccccccccccc";

        let cg1 = daemon.join(format!("nix-build@{hash1}-30001"));
        let cg2 = daemon
            .join("supervisor")
            .join(format!("nix-build@{hash2}-30002"));
        let cg3 = slice.join(format!("nix-build@{hash3}-30003"));
        fs::create_dir_all(&cg1).unwrap();
        fs::create_dir_all(&cg2).unwrap();
        fs::create_dir_all(&cg3).unwrap();

        assert_eq!(find_drv_cgroup_dir(&daemon, ""), None);
        assert_eq!(find_drv_cgroup_dir(&daemon, hash1), Some(cg1.clone()));
        assert_eq!(find_drv_cgroup_dir(&daemon, hash2), Some(cg2));
        assert_eq!(find_drv_cgroup_dir(&daemon, hash3), Some(cg3));
        assert_eq!(
            find_drv_cgroup_dir(&daemon, "dddddddddddddddddddddddddddddddd"),
            None
        );

        fs::write(
            cg1.join("memory.stat"),
            "anon 4294967296\nshmem 1048576\nzswap 536870912\nfile 8589934592\n",
        )
        .unwrap();
        fs::write(cg1.join("memory.current"), "12884901888\n").unwrap();
        fs::write(cg1.join("memory.peak"), "15032385536\n").unwrap();
        fs::write(cg1.join("memory.swap.current"), "1073741824\n").unwrap();
        fs::write(cg1.join("memory.swap.peak"), "2147483648\n").unwrap();
        fs::write(cg1.join("memory.events"), "oom_kill 1\n").unwrap();
        fs::write(
            cg1.join("cpu.stat"),
            "usage_usec 3000000\nuser_usec 2500000\nsystem_usec 500000\n",
        )
        .unwrap();
        fs::write(
            cg1.join("io.stat"),
            "259:0 rbytes=100 wbytes=200\n259:1 rbytes=300 wbytes=400\n",
        )
        .unwrap();
        fs::write(cg1.join("pids.current"), "12\n").unwrap();
        fs::write(cg1.join("pids.peak"), "48\n").unwrap();

        let stats = read_cgroup_dir_stats(&cg1).unwrap().unwrap();
        assert_eq!(stats.anon_bytes, 4 * GIB);
        assert_eq!(stats.shmem_bytes, MIB);
        assert_eq!(stats.zswap_bytes, 512 * MIB);
        assert_eq!(stats.swap_current_bytes, GIB);
        assert_eq!(stats.memory_peak_bytes, Some(14 * GIB));
        assert_eq!(stats.swap_peak_bytes, Some(2 * GIB));
        assert_eq!(stats.live_commit_bytes(), 5 * GIB + MIB);
        assert_eq!(stats.ram_commit_bytes(), 4 * GIB + 513 * MIB);
        assert_eq!(stats.io_read_bytes, 400);
        assert_eq!(stats.io_write_bytes, 600);
        assert_eq!(stats.pids_current, 12);
        assert_eq!(stats.pids_peak, Some(48));
        assert_eq!(stats.oom_kill_count, 1);

        assert_eq!(read_cgroup_dir_stats(&daemon.join("gone")).unwrap(), None);
    }

    #[test]
    fn find_drv_cgroup_dir_ignores_unpopulated_leftovers_and_prefers_populated_newest() {
        let dir = TempDir::new().unwrap();
        let daemon = dir.path().join("nix-build.slice/nix-daemon.service");
        let hash = "11111111111111111111111111111111";

        let stale = daemon.join(format!("nix-build@{hash}-30001"));
        fs::create_dir_all(&stale).unwrap();
        fs::write(stale.join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        fs::write(stale.join("pids.current"), "0\n").unwrap();

        // Only a leftover empty cgroup exists -> must return None to avoid stale telemetry.
        assert_eq!(cgroup_dir_population(&stale), CgroupPopulation::Unpopulated);
        assert_eq!(find_drv_cgroup_dir(&daemon, hash), None);

        // New populated cgroup under a different build UID -> selected over the stale one.
        let active = daemon.join(format!("nix-build@{hash}-30002"));
        fs::create_dir_all(&active).unwrap();
        fs::write(active.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();
        fs::write(active.join("pids.current"), "4\n").unwrap();

        assert_eq!(cgroup_dir_population(&active), CgroupPopulation::Populated);
        assert_eq!(find_drv_cgroup_dir(&daemon, hash), Some(active.clone()));
        assert!(!is_cached_cgroup_live(&stale, &CgroupStats::default()));
        assert!(is_cached_cgroup_live(&active, &CgroupStats::default()));

        // A stale cgroup whose only indicator is `pids.current = 0` is also ignored.
        let pids_only_hash = "22222222222222222222222222222222";
        let empty_pids = daemon.join(format!("nix-build@{pids_only_hash}-30003"));
        fs::create_dir_all(&empty_pids).unwrap();
        fs::write(empty_pids.join("pids.current"), "0\n").unwrap();
        assert_eq!(find_drv_cgroup_dir(&daemon, pids_only_hash), None);
    }

    #[test]
    fn reads_build_cgroup_io_psi_preferring_slice_with_daemon_fallback() {
        let dir = TempDir::new().unwrap();
        let slice = dir.path().join("nix-build.slice");
        let daemon = slice.join("nix-daemon.service");
        fs::create_dir_all(&daemon).unwrap();

        let daemon_io = "some avg10=5.00 avg60=2.00 avg300=1.00 total=100\nfull avg10=1.50 avg60=0.50 avg300=0.10 total=20\n";
        fs::write(daemon.join("io.pressure"), daemon_io).unwrap();

        // Without slice io.pressure, falls back to nix-daemon.service/io.pressure.
        let from_daemon = read_build_cgroup_io_psi(Some(&slice), Some(&daemon)).unwrap();
        assert!((from_daemon.full_avg10 - 1.50).abs() < 1e-9);

        // When slice io.pressure is present, prefers nix-build.slice/io.pressure.
        let slice_io = "some avg10=12.00 avg60=4.00 avg300=2.00 total=500\nfull avg10=8.25 avg60=3.00 avg300=1.00 total=80\n";
        fs::write(slice.join("io.pressure"), slice_io).unwrap();
        let from_slice = read_build_cgroup_io_psi(Some(&slice), Some(&daemon)).unwrap();
        assert!((from_slice.full_avg10 - 8.25).abs() < 1e-9);

        // Neither directory present -> None.
        assert_eq!(read_build_cgroup_io_psi(None, None), None);
    }

    #[test]
    fn parses_daemon_priority_properties_cgroup_weights_online_cpus_and_build_cpu_window() {
        let stat_raw = "\
cpu  1000 100 500 8000 400 0 0 0 50 0
cpu0 500 50 250 4000 200 0 0 0 25 0
cpu1 250 25 125 2000 100 0 0 0 12 0
cpu2 250 25 125 2000 100 0 0 0 13 0
intr 12345
";
        assert_eq!(parse_proc_stat_online_cpus(stat_raw), Some(3));
        assert_eq!(parse_proc_stat_online_cpus("cpu  1 2 3 4\n"), None);

        let unit = parse_systemctl_show(
            "\
ActiveState=active
SubState=running
Slice=nix-build.slice
Delegate=yes
CPUWeight=20
Nice=10
CPUSchedulingPolicy=3
IOWeight=25
",
        );
        assert_eq!(unit.cpu_weight, Some(20));
        assert_eq!(unit.nice, Some(10));
        assert_eq!(unit.cpu_sched_policy.as_deref(), Some("batch"));
        assert_eq!(unit.io_weight, Some(25));

        let unset_unit = parse_systemctl_show(
            "\
CPUWeight=18446744073709551615
Nice=0
CPUSchedulingPolicy=5
IOWeight=[not set]
",
        );
        assert_eq!(unset_unit.cpu_weight, None);
        assert_eq!(unset_unit.nice, Some(0));
        assert_eq!(unset_unit.cpu_sched_policy.as_deref(), Some("idle"));
        assert_eq!(unset_unit.io_weight, None);
        assert_eq!(
            parse_systemd_cpu_sched_policy("0").as_deref(),
            Some("other")
        );
        assert_eq!(
            parse_systemd_cpu_sched_policy("SCHED_BATCH").as_deref(),
            Some("batch")
        );
        assert_eq!(parse_systemd_cpu_sched_policy("[not set]"), None);
        assert_eq!(parse_cgroup_io_weight("default 20\n"), Some(20));
        assert_eq!(parse_cgroup_io_weight("100\n"), Some(100));
        assert_eq!(parse_cgroup_cpu_weight("0\n"), None);
        assert_eq!(parse_cgroup_cpu_weight("10001\n"), None);

        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("cpu.weight"), "20\n").unwrap();
        fs::write(dir.path().join("io.weight"), "default 30\n").unwrap();
        fs::write(
            dir.path().join("cpu.pressure"),
            "some avg10=2.50 avg60=1.20 avg300=0.40 total=1000\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("cpu.stat"),
            "usage_usec 5000000\nuser_usec 4000000\nsystem_usec 1000000\n",
        )
        .unwrap();
        assert_eq!(read_cgroup_cpu_weight(dir.path()), Some(20));
        assert_eq!(read_cgroup_io_weight(dir.path()), Some(30));
        assert!((read_cgroup_cpu_psi(dir.path()).unwrap().some_avg10 - 2.50).abs() < 1e-9);
        assert_eq!(read_cgroup_cpu_usage_usec(dir.path()), Some(5_000_000));

        // Rolling 5s cgroup CPU busy-core window and non-build core subtraction.
        let mut cg_win = CgroupCpuBusyWindow::new();
        assert_eq!(cg_win.push_and_compute(0.0, 10_000_000), None);
        assert_eq!(cg_win.push_and_compute(1.0, 20_000_000), None);
        // +24_000_000 usec over 2.0s => 12.0 build busy cores.
        let b2 = cg_win.push_and_compute(2.0, 34_000_000).unwrap();
        assert!((b2 - 12.0).abs() < 1e-9);
        // Host 50% busy on 32 online threads = 16.0 host cores -> 4.0 non-build cores.
        let non_build = compute_non_build_busy_cores(0.5, 32, b2).unwrap();
        assert!((non_build - 4.0).abs() < 1e-9);
        // Non-build clamps cleanly at 0.0 when jitter makes build_cores slightly exceed host_busy.
        assert_eq!(compute_non_build_busy_cores(0.25, 32, 9.0), Some(0.0));
        // Daemon restart counter regression clears window cleanly without underflow.
        assert_eq!(cg_win.push_and_compute(3.0, 1_000_000), None);
        let after_reset = cg_win.push_and_compute(5.5, 6_000_000).unwrap();
        assert!((after_reset - 2.0).abs() < 1e-9);
    }

    #[test]
    fn top_level_dedicated_slice_and_stale_slice_fallback_behave_accurately() {
        let dir = TempDir::new().unwrap();
        let cg_root = dir.path();

        // Nested systemd slice (`nix.slice/nix-build.slice`) maps to top-level `nix.slice`.
        let nested = cg_root.join("nix.slice/nix-build.slice");
        assert_eq!(
            top_level_dedicated_slice(cg_root, &nested),
            Some(cg_root.join("nix.slice"))
        );

        // Flat dedicated slice (`nixbuild.slice`) maps to itself.
        let flat = cg_root.join("nixbuild.slice");
        assert_eq!(
            top_level_dedicated_slice(cg_root, &flat),
            Some(flat.clone())
        );

        // Non-dedicated slices (`system.slice`, `user.slice`) and outside paths return `None`.
        assert_eq!(
            top_level_dedicated_slice(cg_root, &cg_root.join("system.slice/nix-daemon.service")),
            None
        );
        assert_eq!(
            top_level_dedicated_slice(cg_root, &cg_root.join("user.slice/user-1000.slice")),
            None
        );
        assert_eq!(top_level_dedicated_slice(cg_root, cg_root), None);
        assert_eq!(
            top_level_dedicated_slice(cg_root, Path::new("/elsewhere/nix.slice")),
            None
        );

        // Stale leftover `nix.slice/nix-build.slice` directory on disk MUST NOT mark a host
        // whose `nix-daemon.service` runs under `system.slice` as using a dedicated slice.
        let sys_daemon = cg_root.join("system.slice/nix-daemon.service");
        fs::create_dir_all(&sys_daemon).unwrap();
        fs::create_dir_all(&nested).unwrap();

        let sys_unit = parse_systemctl_show("Slice=system.slice\n");
        assert_eq!(
            resolve_nix_build_slice_in_root(cg_root, Some(&sys_daemon), Some(&sys_unit)),
            None
        );
        assert_eq!(
            resolve_nix_build_slice_in_root(cg_root, Some(&sys_daemon), None),
            None
        );
        assert_eq!(
            resolve_nix_build_slice_in_root(cg_root, None, Some(&sys_unit)),
            None
        );

        // Only when BOTH `daemon_root` and `unit.slice` are unavailable does the standard
        // directory fallback apply.
        assert_eq!(
            resolve_nix_build_slice_in_root(cg_root, None, None),
            Some(nested.clone())
        );

        // Dedicated `nix-daemon.service` inside `nix.slice/nix-build.slice` resolves cleanly.
        let nix_daemon = nested.join("nix-daemon.service");
        fs::create_dir_all(&nix_daemon).unwrap();
        assert_eq!(
            resolve_nix_build_slice_in_root(cg_root, Some(&nix_daemon), None),
            Some(nested.clone())
        );

        // Effective daemon weights read top-level `nix.slice` first (sibling of `user.slice`).
        let top_nix = cg_root.join("nix.slice");
        fs::write(top_nix.join("cpu.weight"), "20\n").unwrap();
        fs::write(top_nix.join("io.weight"), "default 20\n").unwrap();
        fs::write(nested.join("cpu.weight"), "100\n").unwrap();
        fs::write(nested.join("io.weight"), "default 100\n").unwrap();
        assert_eq!(
            read_effective_daemon_weights(cg_root, Some(&nested), Some(&nix_daemon), None),
            (Some(20), Some(20))
        );

        // Conversely, setting CPUWeight=20 only on `nix-build.slice` while `nix.slice` stays 100
        // reports 100 so `pacer doctor` does not falsely pass!
        fs::write(top_nix.join("cpu.weight"), "100\n").unwrap();
        fs::write(top_nix.join("io.weight"), "default 100\n").unwrap();
        fs::write(nested.join("cpu.weight"), "20\n").unwrap();
        fs::write(nested.join("io.weight"), "default 20\n").unwrap();
        assert_eq!(
            read_effective_daemon_weights(cg_root, Some(&nested), Some(&nix_daemon), None),
            (Some(100), Some(100))
        );
    }

    #[tokio::test]
    async fn default_probe_samples_system_and_host_capabilities() {
        let probe = default_probe();
        let caps = probe.host_capabilities().await;
        assert!(caps.host_threads >= 1);
        assert!(caps.mem_total_bytes > 0);

        let snap = probe.sample_system().await.unwrap();
        assert!(snap.mem.mem_total_bytes > 0);
        assert!(snap.host_threads >= 1);

        let diag = probe_diagnostics();
        assert_eq!(diag.platform, std::env::consts::OS);
        assert!(diag.host_threads >= 1);
    }
}
