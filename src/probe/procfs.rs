use anyhow::{Context, Result, anyhow};

use crate::types::{MemInfo, PsiMetric, SwapInfo, ZfsArc};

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwapDeviceEntry {
    pub filename: String,
    pub size_bytes: u64,
    pub used_bytes: u64,
    pub zram_device: Option<String>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{GIB, SwapKind};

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
    fn parses_proc_stat_online_cpus_and_proc_solo_parsers() {
        let stat_raw = "\
cpu  1000 100 500 8000 400 0 0 0 50 0
cpu0 500 50 250 4000 200 0 0 0 25 0
cpu1 250 25 125 2000 100 0 0 0 12 0
cpu2 250 25 125 2000 100 0 0 0 13 0
intr 12345
";
        assert_eq!(parse_proc_stat_online_cpus(stat_raw), Some(3));
        assert_eq!(parse_proc_stat_online_cpus("cpu  1 2 3 4\n"), None);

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
    }
}
