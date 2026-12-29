use serde::{Deserialize, Serialize};

use super::{DrvPath, GIB, MIB, PkgProfile, heavy_mem_threshold_bytes};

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemInfo {
    pub mem_total_bytes: u64,
    pub mem_available_bytes: u64,
    pub swap: SwapInfo,
}

impl MemInfo {
    /// OS memory headroom kept out of effective build RAM to preserve host responsiveness.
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
