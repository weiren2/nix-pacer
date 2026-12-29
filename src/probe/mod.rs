pub mod cgroup;
#[cfg(target_os = "linux")]
pub mod linux;
pub mod procfs;
pub mod stub;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::types::{SwapInfo, SystemProbe};

pub use cgroup::{
    CORE_CGROUP_CONTROLLERS, CgroupCpuStat, CgroupDelegationStatus, CgroupIoStat,
    CgroupMemoryEvents, CgroupPopulation, REQUIRED_CGROUP_CONTROLLERS, SystemdDaemonUnitInfo,
    cgroup_dir_population, collect_cgroup_tree_pids_depth, evaluate_cgroup_delegation,
    find_drv_cgroup_dir, find_effective_cpuset_threads, has_all_required_controllers,
    has_core_cgroup_controllers, is_cached_cgroup_live, is_cgroup_teardown_error,
    is_dedicated_nix_slice, is_dedicated_nix_slice_name, journal_line_matches_drv_oom,
    parse_cgroup_cpu_stat, parse_cgroup_cpu_usage_usec, parse_cgroup_cpu_weight,
    parse_cgroup_events_populated, parse_cgroup_io_stat, parse_cgroup_io_weight,
    parse_cgroup_memory_events, parse_cgroup_memory_stat, parse_cgroup_procs, parse_cgroup_u64,
    parse_controller_list, parse_systemctl_show, parse_systemd_cpu_sched_policy,
    read_build_cgroup_io_psi, read_cgroup_cpu_psi, read_cgroup_cpu_usage_usec,
    read_cgroup_cpu_weight, read_cgroup_dir_stats, read_cgroup_io_psi, read_cgroup_io_weight,
    read_effective_daemon_weights, resolve_nix_build_slice_in_root, systemd_slice_cgroup_rel_path,
    top_level_dedicated_slice,
};
pub use procfs::{
    HostCpuTicks, ProcStatCpuTicks, ProcStatusSample, SwapDeviceEntry, parse_arcstats,
    parse_cpulist, parse_loadavg, parse_meminfo, parse_nixbld_uids, parse_proc_self_cgroup_v2_path,
    parse_proc_stat_cpu_ticks, parse_proc_stat_host_cpu, parse_proc_stat_online_cpus,
    parse_proc_status, parse_proc_swaps, parse_proc_swaps_with_zram, parse_psi,
    parse_zram_mm_stat_mem_used_total, parse_zswap_enabled,
};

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

/// Shared rolling 5-second time-indexed sample buffer backing both `/proc/stat` and cgroup
/// `cpu.stat` estimators.
#[derive(Clone, Debug)]
struct RollingSampleWindow<T> {
    samples: VecDeque<(f64, T)>,
}

impl<T> Default for RollingSampleWindow<T> {
    fn default() -> Self {
        Self {
            samples: VecDeque::new(),
        }
    }
}

impl<T: Copy> RollingSampleWindow<T> {
    /// Pushes `(now_sec, sample)` and returns `(oldest_anchor, latest)` once the retained span
    /// reaches `>= CPU_BUSY_MIN_SPAN_SEC`.
    ///
    /// When `now_sec` regresses or `should_reset(prev, sample)` returns `true`, the window clears;
    /// `retain_on_reset` controls whether the triggering sample immediately seeds the new window.
    fn push_and_window(
        &mut self,
        now_sec: f64,
        sample: T,
        should_reset: impl FnOnce(T, T) -> bool,
        retain_on_reset: bool,
    ) -> Option<((f64, T), (f64, T))> {
        if !now_sec.is_finite() {
            return None;
        }
        if let Some(&(last_t, last_sample)) = self.samples.back() {
            if now_sec < last_t || should_reset(last_sample, sample) {
                self.samples.clear();
                if retain_on_reset {
                    self.samples.push_back((now_sec, sample));
                }
            } else if now_sec - last_t < CPU_BUSY_MIN_PUSH_GAP_SEC && self.samples.len() >= 2 {
                if let Some(back) = self.samples.back_mut() {
                    *back = (now_sec, sample);
                }
            } else {
                self.samples.push_back((now_sec, sample));
            }
        } else {
            self.samples.push_back((now_sec, sample));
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
        let anchor = *self.samples.front()?;
        let latest = *self.samples.back()?;
        if latest.0 - anchor.0 < CPU_BUSY_MIN_SPAN_SEC {
            return None;
        }
        Some((anchor, latest))
    }
}

/// Rolling 5-second `/proc/stat` CPU busy-ratio estimator. Returns `None` until at least
/// 2 samples spanning `>= 2s` have been observed.
#[derive(Clone, Debug, Default)]
pub struct CpuBusyWindow {
    window: RollingSampleWindow<HostCpuTicks>,
}

impl CpuBusyWindow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_and_compute(&mut self, now_sec: f64, ticks: HostCpuTicks) -> Option<f64> {
        let ((_, anchor_ticks), (_, latest_ticks)) =
            self.window
                .push_and_window(now_sec, ticks, |_, _| false, false)?;
        latest_ticks.busy_ratio_since(&anchor_ticks)
    }
}

/// Rolling 5-second cgroup `cpu.stat` (`usage_usec`) busy-core estimator, matching
/// `CpuBusyWindow`. Returns `None` until at least 2 monotonically non-decreasing samples
/// spanning `>= 2s` have been observed; counter resets clear the window cleanly.
#[derive(Clone, Debug, Default)]
pub struct CgroupCpuBusyWindow {
    window: RollingSampleWindow<u64>,
}

impl CgroupCpuBusyWindow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_and_compute(&mut self, now_sec: f64, usage_usec: u64) -> Option<f64> {
        let ((anchor_t, anchor_usage), (latest_t, latest_usage)) =
            self.window
                .push_and_window(now_sec, usage_usec, |prev, next| next < prev, true)?;
        let dt = latest_t - anchor_t;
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

pub fn host_thread_count() -> u16 {
    std::thread::available_parallelism()
        .map(|n| n.get().min(u16::MAX as usize) as u16)
        .unwrap_or(1)
        .max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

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

        // Clock regression clears the window without retaining the regressed timestamp.
        assert_eq!(win.push_and_compute(6.0, t7), None);
        assert_eq!(win.push_and_compute(8.5, t7), None);
    }

    #[test]
    fn rolling_cgroup_cpu_busy_window_and_non_build_core_subtraction() {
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
        // Daemon restart counter regression clears window and re-anchors cleanly without underflow.
        assert_eq!(cg_win.push_and_compute(3.0, 1_000_000), None);
        let after_reset = cg_win.push_and_compute(5.5, 6_000_000).unwrap();
        assert!((after_reset - 2.0).abs() < 1e-9);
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
