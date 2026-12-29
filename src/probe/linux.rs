use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::process::Command;

use crate::probe::{
    CgroupCpuBusyWindow, CpuBusyWindow, ProbeDiagnostics, SystemdDaemonUnitInfo,
    collect_cgroup_tree_pids_depth, compute_non_build_busy_cores, evaluate_cgroup_delegation,
    find_drv_cgroup_dir, find_effective_cpuset_threads, has_core_cgroup_controllers,
    host_thread_count, is_cached_cgroup_live, is_dedicated_nix_slice, journal_line_matches_drv_oom,
    parse_arcstats, parse_cgroup_memory_events, parse_cgroup_memory_stat, parse_cgroup_u64,
    parse_controller_list, parse_cpulist, parse_loadavg, parse_meminfo, parse_nixbld_uids,
    parse_proc_self_cgroup_v2_path, parse_proc_stat_cpu_ticks, parse_proc_stat_host_cpu,
    parse_proc_stat_online_cpus, parse_proc_status, parse_proc_swaps_with_zram, parse_psi,
    parse_systemctl_show, parse_zram_mm_stat_mem_used_total, parse_zswap_enabled,
    read_build_cgroup_io_psi, read_cgroup_cpu_psi, read_cgroup_cpu_usage_usec,
    read_cgroup_cpu_weight, read_cgroup_dir_stats, read_effective_daemon_weights,
    resolve_nix_build_slice_in_root,
};
use crate::types::{
    AttributionSource, CgroupSample, CgroupStats, CgroupTarget, DaemonConfig, HostCapabilities,
    SwapInfo, SystemProbe, SystemSnapshot, unix_now_secs,
};

const CGROUP_FS_ROOT: &str = "/sys/fs/cgroup";
const CGROUP_USER_SLICE: &str = "/sys/fs/cgroup/user.slice";
const CGROUP_SYSTEM_SLICE: &str = "/sys/fs/cgroup/system.slice";
const SYS_CPU_ONLINE: &str = "/sys/devices/system/cpu/online";
const PROC_MEMINFO: &str = "/proc/meminfo";
const PROC_SWAPS: &str = "/proc/swaps";
const PROC_STAT: &str = "/proc/stat";
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";
const PROC_PSI_MEMORY: &str = "/proc/pressure/memory";
const PROC_PSI_IO: &str = "/proc/pressure/io";
const PROC_PSI_CPU: &str = "/proc/pressure/cpu";
const PROC_LOADAVG: &str = "/proc/loadavg";
const PROC_ZFS_ARCSTATS: &str = "/proc/spl/kstat/zfs/arcstats";
const SYS_ZSWAP_ENABLED: &str = "/sys/module/zswap/parameters/enabled";
const CGROUP_COLD_RETRY_INTERVAL: Duration = Duration::from_millis(250);
const CGROUP_STEADY_FS_INTERVAL: Duration = Duration::from_secs(2);
const COLD_START_WINDOW: Duration = Duration::from_secs(15);
const SYSTEMCTL_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const SYSTEMCTL_MAX_BACKOFF: Duration = Duration::from_secs(60);
const MAX_CACHED_DRV_CGROUPS: usize = 64;

#[derive(Debug)]
struct LinuxProbeState {
    daemon_cgroup_root: Option<PathBuf>,
    slice_cgroup_root: Option<PathBuf>,
    effective_threads: u16,
    online_threads: u16,
    drv_cgroup_cache: HashMap<String, PathBuf>,
    cpu_busy_window: CpuBusyWindow,
    build_cpu_scope_root: Option<PathBuf>,
    build_cpu_window: CgroupCpuBusyWindow,
    origin: Instant,
    last_fs_refresh: Option<Instant>,
    last_systemctl_refresh: Option<Instant>,
    systemctl_backoff: Duration,
}

#[derive(Clone, Debug)]
pub struct LinuxProbe {
    state: Arc<Mutex<LinuxProbeState>>,
    cgroup_available: Arc<AtomicBool>,
    nixbld_uids: Arc<Vec<u32>>,
    clk_tck: f64,
}

impl Default for LinuxProbe {
    fn default() -> Self {
        Self::new()
    }
}

impl LinuxProbe {
    pub fn new() -> Self {
        let now = Instant::now();
        let (daemon_cgroup_root, slice_cgroup_root, cgroup_available, used_systemctl) =
            discover_cgroup_layout(true);
        let effective_threads = resolve_effective_build_threads(
            daemon_cgroup_root.as_deref(),
            slice_cgroup_root.as_deref(),
        );
        let online_threads = resolve_online_threads(effective_threads);
        let nixbld_uids = fs::read_to_string("/etc/passwd")
            .map(|raw| parse_nixbld_uids(&raw))
            .unwrap_or_default();

        // Seed both rolling CPU windows immediately so tick-0 polls after startup/eval
        // already have baseline `/proc/stat` and build cgroup `cpu.stat` anchors.
        let mut cpu_busy_window = CpuBusyWindow::new();
        if let Ok(raw) = fs::read_to_string(PROC_STAT)
            && let Some(ticks) = parse_proc_stat_host_cpu(&raw)
        {
            let _ = cpu_busy_window.push_and_compute(0.0, ticks);
        }
        let build_cpu_scope_root = slice_cgroup_root
            .clone()
            .or_else(|| daemon_cgroup_root.clone());
        let mut build_cpu_window = CgroupCpuBusyWindow::new();
        if let Some(usage_usec) = build_cpu_scope_root
            .as_deref()
            .and_then(read_cgroup_cpu_usage_usec)
        {
            let _ = build_cpu_window.push_and_compute(0.0, usage_usec);
        }

        // SAFETY: `sysconf(_SC_CLK_TCK)` is thread-safe and takes no pointers.
        let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let clk_tck = if ticks > 0 { ticks as f64 } else { 100.0 };

        Self {
            state: Arc::new(Mutex::new(LinuxProbeState {
                daemon_cgroup_root,
                slice_cgroup_root,
                effective_threads,
                online_threads,
                drv_cgroup_cache: HashMap::new(),
                cpu_busy_window,
                build_cpu_scope_root,
                build_cpu_window,
                origin: now,
                // Leave `last_fs_refresh = None` so cold-start socket-activated daemons pick up
                // cgroup activation immediately on the first poll with zero 5s blind window.
                last_fs_refresh: None,
                last_systemctl_refresh: used_systemctl.then_some(now),
                systemctl_backoff: SYSTEMCTL_INITIAL_BACKOFF,
            })),
            cgroup_available: Arc::new(AtomicBool::new(cgroup_available)),
            nixbld_uids: Arc::new(nixbld_uids),
            clk_tck,
        }
    }

    /// Re-checks `nix-daemon.service` cgroup root and `cgroup.subtree_control` when previously
    /// unavailable or removed (e.g. socket-activated late or restarted). Keeps filesystem checks
    /// fast on cold start (250ms, then 2s) and only spawns `systemctl show` with exponential
    /// backoff when `daemon_root` itself is missing from sysfs.
    fn refresh_cgroup_state_if_needed(&self) -> (Option<PathBuf>, Option<PathBuf>, bool, u16, u16) {
        let (
            cached_daemon,
            cached_slice,
            cached_avail,
            cached_threads,
            cached_online,
            fs_due,
            systemctl_due,
            root_live,
        ) = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let root_live = guard
                .daemon_cgroup_root
                .as_deref()
                .is_some_and(Path::is_dir);
            let avail = self.cgroup_available.load(Ordering::Relaxed);
            if root_live && avail {
                return (
                    guard.daemon_cgroup_root.clone(),
                    guard.slice_cgroup_root.clone(),
                    true,
                    guard.effective_threads,
                    guard.online_threads,
                );
            }
            let fs_interval = if guard.origin.elapsed() < COLD_START_WINDOW {
                CGROUP_COLD_RETRY_INTERVAL
            } else {
                CGROUP_STEADY_FS_INTERVAL
            };
            let fs_due = guard
                .last_fs_refresh
                .is_none_or(|t| t.elapsed() >= fs_interval);
            let systemctl_due = !root_live
                && guard
                    .last_systemctl_refresh
                    .is_none_or(|t| t.elapsed() >= guard.systemctl_backoff);
            (
                guard.daemon_cgroup_root.clone(),
                guard.slice_cgroup_root.clone(),
                avail,
                guard.effective_threads,
                guard.online_threads,
                fs_due,
                systemctl_due,
                root_live,
            )
        };

        if !fs_due {
            return (
                cached_daemon,
                cached_slice,
                cached_avail,
                cached_threads,
                cached_online,
            );
        }

        let (daemon, slice, avail, used_systemctl) = if root_live {
            let cgroup_v2 = Path::new(CGROUP_FS_ROOT)
                .join("cgroup.controllers")
                .exists();
            let avail = cgroup_v2
                && cached_daemon.as_deref().is_some_and(|root| {
                    let subtree = read_controllers(&root.join("cgroup.subtree_control"));
                    has_core_cgroup_controllers(&subtree)
                });
            let slice = cached_slice
                .filter(|p| p.is_dir())
                .or_else(|| resolve_nix_build_slice(cached_daemon.as_deref(), None));
            (cached_daemon, slice, avail, false)
        } else {
            discover_cgroup_layout(systemctl_due)
        };

        let threads = resolve_effective_build_threads(daemon.as_deref(), slice.as_deref());
        let online = resolve_online_threads(threads);
        self.cgroup_available.store(avail, Ordering::Relaxed);
        let now = Instant::now();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.daemon_cgroup_root != daemon {
            guard.drv_cgroup_cache.clear();
        }
        guard.daemon_cgroup_root = daemon.clone();
        guard.slice_cgroup_root = slice.clone();
        guard.effective_threads = threads;
        guard.online_threads = online;
        guard.last_fs_refresh = Some(now);
        if used_systemctl {
            guard.last_systemctl_refresh = Some(now);
            if daemon.is_some() {
                guard.systemctl_backoff = SYSTEMCTL_INITIAL_BACKOFF;
            } else {
                guard.systemctl_backoff = guard
                    .systemctl_backoff
                    .saturating_mul(2)
                    .min(SYSTEMCTL_MAX_BACKOFF);
            }
        }
        (daemon, slice, avail, threads, online)
    }

    fn host_capabilities_blocking(&self) -> HostCapabilities {
        let (daemon_root, slice_root, cgroup_avail, host_threads, online_threads) =
            self.refresh_cgroup_state_if_needed();
        let mem = fs::read_to_string(PROC_MEMINFO)
            .ok()
            .and_then(|raw| parse_meminfo(&raw).ok());
        let mem_total_bytes = mem.as_ref().map_or(0, |m| m.mem_total_bytes);
        let swap_info = read_swap_info(mem.as_ref().map(|m| m.swap));
        let zfs_present = fs::read_to_string(PROC_ZFS_ARCSTATS)
            .ok()
            .and_then(|raw| parse_arcstats(&raw).ok())
            .is_some();
        let psi_memory_ok = fs::read_to_string(PROC_PSI_MEMORY)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok())
            .is_some();
        let psi_io_ok = fs::read_to_string(PROC_PSI_IO)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok())
            .is_some();
        let psi_cpu_available = fs::read_to_string(PROC_PSI_CPU)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok())
            .is_some();

        let unit = query_nix_daemon_unit();
        let dedicated_build_slice = slice_root.as_deref().is_some_and(is_dedicated_nix_slice)
            || daemon_root
                .as_deref()
                .and_then(Path::parent)
                .is_some_and(is_dedicated_nix_slice)
            || unit
                .as_ref()
                .is_some_and(SystemdDaemonUnitInfo::has_dedicated_slice);
        let prio =
            read_daemon_priority_info(slice_root.as_deref(), daemon_root.as_deref(), unit.as_ref());

        HostCapabilities {
            host_threads,
            online_threads,
            mem_total_bytes,
            swap_kind: swap_info.kind(),
            zfs_present,
            psi_mem_io_available: psi_memory_ok && psi_io_ok,
            psi_cpu_available,
            dedicated_build_slice,
            cgroup_attribution_available: cgroup_avail,
            daemon: DaemonConfig::default(),
            daemon_cpu_weight: prio.daemon_cpu_weight,
            user_slice_cpu_weight: prio.user_slice_cpu_weight,
            daemon_nice: prio.daemon_nice,
            daemon_cpu_sched_policy: prio.daemon_cpu_sched_policy,
            daemon_io_weight: prio.daemon_io_weight,
        }
    }

    fn sample_system_blocking(&self) -> Result<SystemSnapshot> {
        let (daemon_root, slice_root, _, host_threads, online_threads) =
            self.refresh_cgroup_state_if_needed();
        let mem_raw =
            fs::read_to_string(PROC_MEMINFO).with_context(|| format!("reading {PROC_MEMINFO}"))?;
        let mut mem = parse_meminfo(&mem_raw)?;
        mem.swap = read_swap_info(Some(mem.swap));

        let psi_memory = fs::read_to_string(PROC_PSI_MEMORY)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok())
            .unwrap_or_default();
        let psi_io = fs::read_to_string(PROC_PSI_IO)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok())
            .unwrap_or_default();
        let psi_cpu = fs::read_to_string(PROC_PSI_CPU)
            .ok()
            .and_then(|raw| parse_psi(&raw).ok());

        let dedicated_build_slice = slice_root.as_deref().is_some_and(is_dedicated_nix_slice)
            || daemon_root
                .as_deref()
                .and_then(Path::parent)
                .is_some_and(is_dedicated_nix_slice);
        let user_psi_cpu = read_cgroup_cpu_psi(Path::new(CGROUP_USER_SLICE));
        // Only read `system.slice/cpu.pressure` when `nix-daemon` runs in a dedicated slice;
        // otherwise `nix-daemon.service` itself pollutes `system.slice`.
        let system_psi_cpu = dedicated_build_slice
            .then(|| read_cgroup_cpu_psi(Path::new(CGROUP_SYSTEM_SLICE)))
            .flatten();

        let scope_root = slice_root.as_deref().or(daemon_root.as_deref());
        let host_ticks = fs::read_to_string(PROC_STAT)
            .ok()
            .and_then(|raw| parse_proc_stat_host_cpu(&raw));
        let build_usage_usec = scope_root.and_then(read_cgroup_cpu_usage_usec);

        let (host_cpu_busy_ratio, non_build_busy_cores) = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let elapsed = guard.origin.elapsed().as_secs_f64();
            let host_ratio =
                host_ticks.and_then(|ticks| guard.cpu_busy_window.push_and_compute(elapsed, ticks));

            let scope_owned = scope_root.map(Path::to_path_buf);
            if guard.build_cpu_scope_root != scope_owned {
                guard.build_cpu_scope_root = scope_owned;
                guard.build_cpu_window = CgroupCpuBusyWindow::new();
            }
            let build_busy_cores = build_usage_usec
                .and_then(|usage| guard.build_cpu_window.push_and_compute(elapsed, usage));

            let non_build = match (host_ratio, build_busy_cores) {
                (Some(ratio), Some(build_cores)) => {
                    compute_non_build_busy_cores(ratio, online_threads, build_cores)
                }
                _ => None,
            };
            (host_ratio, non_build)
        };

        // Non-ZFS hosts simply omit `/proc/spl/kstat/zfs/arcstats`.
        let zfs_arc = fs::read_to_string(PROC_ZFS_ARCSTATS)
            .ok()
            .and_then(|raw| parse_arcstats(&raw).ok());

        let loadavg_1m = fs::read_to_string(PROC_LOADAVG)
            .ok()
            .and_then(|raw| parse_loadavg(&raw).ok())
            .map(|(l1, _, _)| l1)
            .unwrap_or(0.0);

        let timestamp_unix = unix_now_secs();

        let zram_factor = mem.swap.zram_ram_factor();
        let build_io_psi = read_build_cgroup_io_psi(slice_root.as_deref(), daemon_root.as_deref());
        let nix_build_slice_ram_commit_bytes =
            scope_root.and_then(|dir| read_cgroup_ram_commit(dir, zram_factor));
        let nix_build_slice_oom_kills = scope_root.and_then(read_cgroup_oom_kills);

        Ok(SystemSnapshot {
            timestamp_unix,
            mem,
            psi_memory,
            psi_io,
            build_io_psi,
            psi_cpu,
            user_psi_cpu,
            system_psi_cpu,
            host_cpu_busy_ratio,
            non_build_busy_cores,
            zfs_arc,
            loadavg_1m,
            host_threads,
            nix_build_slice_ram_commit_bytes,
            nix_build_slice_oom_kills,
        })
    }

    fn sample_cgroup_blocking(&self, target: &CgroupTarget) -> Result<Option<CgroupSample>> {
        let (daemon_root, _, cgroup_avail, _, _) = self.refresh_cgroup_state_if_needed();

        if cgroup_avail
            && !target.drv_hash.is_empty()
            && let Some(root) = daemon_root.as_deref()
        {
            let cached = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.drv_cgroup_cache.get(&target.drv_hash).cloned()
            };

            if let Some(cg_dir) = cached {
                match read_cgroup_dir_stats(&cg_dir)? {
                    Some(stats) if is_cached_cgroup_live(&cg_dir, &stats) => {
                        return Ok(Some(CgroupSample {
                            stats,
                            source: AttributionSource::CgroupV2,
                        }));
                    }
                    _ => {
                        // Cached cgroup was torn down or emptied (e.g. finished attempt or
                        // leftover dir before retry under another build UID); evict and re-scan.
                        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        guard.drv_cgroup_cache.remove(&target.drv_hash);
                    }
                }
            }

            if let Some(cg_dir) = find_drv_cgroup_dir(root, &target.drv_hash)
                && let Some(stats) = read_cgroup_dir_stats(&cg_dir)?
            {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.drv_cgroup_cache.len() >= MAX_CACHED_DRV_CGROUPS {
                    guard.drv_cgroup_cache.retain(|_, p| p.exists());
                }
                guard
                    .drv_cgroup_cache
                    .insert(target.drv_hash.clone(), cg_dir);
                return Ok(Some(CgroupSample {
                    stats,
                    source: AttributionSource::CgroupV2,
                }));
            }

            // Never fall back to `proc_solo` while per-derivation cgroups are available; during
            // the initial 50-200ms before Nix creates the build cgroup, returning `None` avoids
            // misattributing `proc_solo` samples.
            return Ok(None);
        }

        if !cgroup_avail && target.solo_mode {
            return Ok(self
                .sample_proc_solo(daemon_root.as_deref())
                .map(|stats| CgroupSample {
                    stats,
                    source: AttributionSource::ProcSolo,
                }));
        }

        Ok(None)
    }

    /// Fallback telemetry reader for solo builds when per-derivation cgroups are unavailable.
    /// Matches both static `nixbld*` UIDs and non-root PIDs inside `nix-daemon`'s cgroup
    /// (covering Nix 2.36 `auto-allocate-uids` sandboxes).
    fn sample_proc_solo(&self, daemon_root: Option<&Path>) -> Option<CgroupStats> {
        let daemon_pids = daemon_root
            .map(collect_cgroup_tree_pids)
            .unwrap_or_default();
        if self.nixbld_uids.is_empty() && daemon_pids.is_empty() {
            return None;
        }
        let entries = fs::read_dir("/proc").ok()?;

        let mut matched_any = false;
        let mut anon_bytes = 0u64;
        let mut shmem_bytes = 0u64;
        let mut swap_current_bytes = 0u64;
        let mut pids_current = 0u32;
        let mut user_ticks = 0u64;
        let mut sys_ticks = 0u64;

        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(pid_str) = name.to_str() else {
                continue;
            };
            let Ok(pid) = pid_str.parse::<u32>() else {
                continue;
            };
            let proc_dir = entry.path();
            let Ok(status_raw) = fs::read_to_string(proc_dir.join("status")) else {
                continue;
            };
            let Some(status) = parse_proc_status(&status_raw) else {
                continue;
            };
            let is_nixbld = self.nixbld_uids.binary_search(&status.uid).is_ok();
            let is_auto_uid_child = status.uid != 0 && daemon_pids.binary_search(&pid).is_ok();
            if !is_nixbld && !is_auto_uid_child {
                continue;
            }

            matched_any = true;
            anon_bytes = anon_bytes.saturating_add(status.anon_bytes);
            shmem_bytes = shmem_bytes.saturating_add(status.shmem_bytes);
            swap_current_bytes = swap_current_bytes.saturating_add(status.vm_swap_bytes);
            pids_current = pids_current.saturating_add(status.threads.max(1));

            if let Ok(stat_raw) = fs::read_to_string(proc_dir.join("stat"))
                && let Some(ticks) = parse_proc_stat_cpu_ticks(&stat_raw)
            {
                user_ticks = user_ticks
                    .saturating_add(ticks.utime)
                    .saturating_add(ticks.cutime);
                sys_ticks = sys_ticks
                    .saturating_add(ticks.stime)
                    .saturating_add(ticks.cstime);
            }
        }

        if !matched_any {
            return None;
        }

        let memory_current_bytes = anon_bytes.saturating_add(shmem_bytes);
        Some(CgroupStats {
            anon_bytes,
            shmem_bytes,
            swap_current_bytes,
            memory_current_bytes,
            cpu_user_sec: user_ticks as f64 / self.clk_tck,
            cpu_sys_sec: sys_ticks as f64 / self.clk_tck,
            pids_current,
            ..Default::default()
        })
    }
}

#[async_trait]
impl SystemProbe for LinuxProbe {
    async fn host_capabilities(&self) -> HostCapabilities {
        let probe = self.clone();
        tokio::task::spawn_blocking(move || probe.host_capabilities_blocking())
            .await
            .unwrap_or_else(|_| {
                let threads = host_thread_count();
                HostCapabilities {
                    host_threads: threads,
                    online_threads: threads,
                    ..Default::default()
                }
            })
    }

    async fn sample_system(&self) -> Result<SystemSnapshot> {
        let probe = self.clone();
        tokio::task::spawn_blocking(move || probe.sample_system_blocking())
            .await
            .context("system probe blocking task failed")?
    }

    async fn sample_cgroup(&self, target: &CgroupTarget) -> Result<Option<CgroupSample>> {
        let probe = self.clone();
        let target = target.clone();
        tokio::task::spawn_blocking(move || probe.sample_cgroup_blocking(&target))
            .await
            .context("cgroup probe blocking task failed")?
    }

    async fn check_kernel_oom(&self, drv_hash: &str, since_unix: i64) -> Result<bool> {
        if drv_hash.is_empty() {
            return Ok(false);
        }
        let since_arg = format!("@{since_unix}");
        let grep_arg = format!("nix-build@{drv_hash}");

        let output = match Command::new("journalctl")
            .args([
                "-k",
                "--since",
                &since_arg,
                "-g",
                &grep_arg,
                "--no-pager",
                "-q",
            ])
            .kill_on_drop(true)
            .output()
            .await
        {
            Ok(out) => out,
            Err(_) => return Ok(false),
        };

        if !output.status.success() {
            return Ok(false);
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        Ok(stdout
            .lines()
            .any(|line| journal_line_matches_drv_oom(line, drv_hash)))
    }

    fn cgroup_attribution_available(&self) -> bool {
        self.cgroup_available.load(Ordering::Relaxed)
    }

    fn evict_drv_cgroup(&self, drv_hash: &str) {
        if !drv_hash.is_empty() {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.drv_cgroup_cache.remove(drv_hash);
        }
    }
}

pub fn collect_diagnostics() -> ProbeDiagnostics {
    let mut warnings = Vec::new();
    let cgroup_v2_mounted = Path::new(CGROUP_FS_ROOT)
        .join("cgroup.controllers")
        .exists();
    if !cgroup_v2_mounted {
        warnings.push("cgroup v2 unified hierarchy not found at /sys/fs/cgroup".into());
    }

    let unit = query_nix_daemon_unit();
    let socket_active_state = query_nix_daemon_socket_state();
    let daemon_cgroup_root = resolve_nix_daemon_cgroup(unit.as_ref());
    let slice_cgroup_root = resolve_nix_build_slice(daemon_cgroup_root.as_deref(), unit.as_ref());

    let (cgroup_controllers, cgroup_subtree_control) = match &daemon_cgroup_root {
        Some(root) => (
            read_controllers(&root.join("cgroup.controllers")),
            read_controllers(&root.join("cgroup.subtree_control")),
        ),
        None => {
            // Fall back to the configured slice or unified root controllers when nix-daemon is
            // idle/socket-activated and has no live cgroup directory yet.
            let fallback_controllers = slice_cgroup_root
                .as_deref()
                .map(|p| read_controllers(&p.join("cgroup.controllers")))
                .filter(|c| !c.is_empty())
                .unwrap_or_else(|| {
                    read_controllers(&Path::new(CGROUP_FS_ROOT).join("cgroup.controllers"))
                });
            (fallback_controllers, Vec::new())
        }
    };

    let delegation = evaluate_cgroup_delegation(
        cgroup_v2_mounted,
        daemon_cgroup_root.is_some(),
        &cgroup_controllers,
        &cgroup_subtree_control,
        unit.as_ref(),
        socket_active_state.as_deref(),
    );

    if cgroup_v2_mounted && !delegation.cgroup_delegation_ok {
        if daemon_cgroup_root.is_none() {
            warnings.push(
                "could not resolve live nix-daemon.service cgroup and daemon is not an idle socket-activated unit with valid delegation/accounting"
                    .into(),
            );
        } else {
            warnings.push(format!(
                "nix-daemon cgroup.subtree_control missing required controllers (have: [{}]; need: cpu memory io pids)",
                cgroup_subtree_control.join(" ")
            ));
        }
    }

    let dedicated_build_slice = slice_cgroup_root
        .as_deref()
        .is_some_and(is_dedicated_nix_slice)
        || daemon_cgroup_root
            .as_deref()
            .and_then(Path::parent)
            .is_some_and(is_dedicated_nix_slice)
        || unit
            .as_ref()
            .is_some_and(SystemdDaemonUnitInfo::has_dedicated_slice);

    let psi_memory_readable = fs::read_to_string(PROC_PSI_MEMORY)
        .ok()
        .and_then(|raw| parse_psi(&raw).ok())
        .is_some();
    if !psi_memory_readable {
        warnings.push(format!(
            "cannot read {PROC_PSI_MEMORY} (PSI memory disabled?)"
        ));
    }

    let psi_io_readable = fs::read_to_string(PROC_PSI_IO)
        .ok()
        .and_then(|raw| parse_psi(&raw).ok())
        .is_some();
    if !psi_io_readable {
        warnings.push(format!("cannot read {PROC_PSI_IO} (PSI io disabled?)"));
    }

    let psi_cpu_readable = fs::read_to_string(PROC_PSI_CPU)
        .ok()
        .and_then(|raw| parse_psi(&raw).ok())
        .is_some();

    let zfs_arcstats_readable = fs::read_to_string(PROC_ZFS_ARCSTATS)
        .ok()
        .and_then(|raw| parse_arcstats(&raw).ok())
        .is_some();

    // Unprivileged users without journal access may see exit status 0 with empty stdout.
    let journalctl_kernel_readable = StdCommand::new("journalctl")
        .args(["-k", "-n", "1", "--no-pager", "-q"])
        .output()
        .map(|out| out.status.success() && !out.stdout.iter().all(u8::is_ascii_whitespace))
        .unwrap_or(false);
    if !journalctl_kernel_readable {
        warnings.push(
            "journalctl -k -n 1 failed or returned no kernel entries; OOM attribution will fall back to cgroup memory.events/log signatures"
                .into(),
        );
    }

    let mem = fs::read_to_string(PROC_MEMINFO)
        .ok()
        .and_then(|raw| parse_meminfo(&raw).ok());
    let mem_total_bytes = mem.as_ref().map_or(0, |m| m.mem_total_bytes);
    let swap_info = read_swap_info(mem.as_ref().map(|m| m.swap));
    let host_threads = resolve_effective_build_threads(
        daemon_cgroup_root.as_deref(),
        slice_cgroup_root.as_deref(),
    );
    let online_threads = resolve_online_threads(host_threads);
    let prio = read_daemon_priority_info(
        slice_cgroup_root.as_deref(),
        daemon_cgroup_root.as_deref(),
        unit.as_ref(),
    );

    ProbeDiagnostics {
        platform: std::env::consts::OS.to_owned(),
        cgroup_v2_mounted,
        daemon_cgroup_root,
        cgroup_controllers,
        cgroup_subtree_control,
        subtree_has_all_controllers: delegation.subtree_has_all_controllers,
        daemon_active_state: unit.as_ref().and_then(|u| u.active_state.clone()),
        daemon_sub_state: unit.as_ref().and_then(|u| u.sub_state.clone()),
        daemon_socket_active_state: socket_active_state,
        daemon_slice: unit.as_ref().and_then(|u| u.slice.clone()),
        daemon_delegate: unit.as_ref().is_some_and(|u| u.delegate),
        daemon_accounting_ok: unit
            .as_ref()
            .is_some_and(SystemdDaemonUnitInfo::all_accounting_enabled),
        daemon_idle_socket_ready: delegation.daemon_idle_socket_ready,
        cgroup_delegation_ok: delegation.cgroup_delegation_ok,
        dedicated_build_slice,
        psi_memory_readable,
        psi_io_readable,
        psi_cpu_readable,
        zfs_arcstats_readable,
        journalctl_kernel_readable,
        swap_info,
        host_threads,
        online_threads,
        mem_total_bytes,
        daemon_cpu_weight: prio.daemon_cpu_weight,
        user_slice_cpu_weight: prio.user_slice_cpu_weight,
        daemon_nice: prio.daemon_nice,
        daemon_cpu_sched_policy: prio.daemon_cpu_sched_policy,
        daemon_io_weight: prio.daemon_io_weight,
        warnings,
    }
}

fn discover_cgroup_layout(allow_systemctl: bool) -> (Option<PathBuf>, Option<PathBuf>, bool, bool) {
    let cgroup_v2 = Path::new(CGROUP_FS_ROOT)
        .join("cgroup.controllers")
        .exists();
    if let Some(daemon) = resolve_nix_daemon_cgroup_fs_only() {
        let slice = resolve_nix_build_slice(Some(&daemon), None);
        let avail = cgroup_v2 && {
            let subtree = read_controllers(&daemon.join("cgroup.subtree_control"));
            has_core_cgroup_controllers(&subtree)
        };
        return (Some(daemon), slice, avail, false);
    }

    let (unit, used_systemctl) = if allow_systemctl {
        (query_nix_daemon_unit(), true)
    } else {
        (None, false)
    };
    let daemon_cgroup_root = resolve_nix_daemon_cgroup(unit.as_ref());
    let slice_cgroup_root = resolve_nix_build_slice(daemon_cgroup_root.as_deref(), unit.as_ref());
    let cgroup_available = cgroup_v2
        && daemon_cgroup_root.as_deref().is_some_and(|root| {
            let subtree = read_controllers(&root.join("cgroup.subtree_control"));
            has_core_cgroup_controllers(&subtree)
        });
    (
        daemon_cgroup_root,
        slice_cgroup_root,
        cgroup_available,
        used_systemctl,
    )
}

fn resolve_nix_daemon_cgroup_fs_only() -> Option<PathBuf> {
    for candidate in [
        "/sys/fs/cgroup/nix.slice/nix-build.slice/nix-daemon.service",
        "/sys/fs/cgroup/nix-build.slice/nix-daemon.service",
        "/sys/fs/cgroup/system.slice/nix-daemon.service",
    ] {
        let path = PathBuf::from(candidate);
        if path.is_dir() {
            return Some(path);
        }
    }
    None
}

fn query_nix_daemon_unit() -> Option<SystemdDaemonUnitInfo> {
    let output = StdCommand::new("systemctl")
        .args([
            "show",
            "-p",
            "ActiveState,SubState,Slice,ControlGroup,Delegate,CPUAccounting,MemoryAccounting,IOAccounting,TasksAccounting,CPUWeight,Nice,CPUSchedulingPolicy,IOWeight",
            "nix-daemon.service",
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&output.stdout);
    Some(parse_systemctl_show(&raw))
}

#[derive(Default)]
struct DaemonPriorityInfo {
    daemon_cpu_weight: Option<u64>,
    user_slice_cpu_weight: Option<u64>,
    daemon_nice: Option<i32>,
    daemon_cpu_sched_policy: Option<String>,
    daemon_io_weight: Option<u64>,
}

fn read_daemon_priority_info(
    slice_root: Option<&Path>,
    daemon_root: Option<&Path>,
    unit: Option<&SystemdDaemonUnitInfo>,
) -> DaemonPriorityInfo {
    let (daemon_cpu_weight, daemon_io_weight) =
        read_effective_daemon_weights(Path::new(CGROUP_FS_ROOT), slice_root, daemon_root, unit);
    DaemonPriorityInfo {
        daemon_cpu_weight,
        user_slice_cpu_weight: read_cgroup_cpu_weight(Path::new(CGROUP_USER_SLICE)),
        daemon_nice: unit.and_then(|u| u.nice),
        daemon_cpu_sched_policy: unit.and_then(|u| u.cpu_sched_policy.clone()),
        daemon_io_weight,
    }
}

fn query_nix_daemon_socket_state() -> Option<String> {
    let output = StdCommand::new("systemctl")
        .args(["show", "-p", "ActiveState", "--value", "nix-daemon.socket"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let state = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!state.is_empty()).then_some(state)
}

fn resolve_nix_daemon_cgroup(unit: Option<&SystemdDaemonUnitInfo>) -> Option<PathBuf> {
    if let Some(rel) = unit.and_then(|u| u.control_group.as_deref()) {
        let path = Path::new(CGROUP_FS_ROOT).join(rel.trim_start_matches('/'));
        if path.is_dir() {
            return Some(path);
        }
    }
    resolve_nix_daemon_cgroup_fs_only()
}

fn resolve_nix_build_slice(
    daemon_root: Option<&Path>,
    unit: Option<&SystemdDaemonUnitInfo>,
) -> Option<PathBuf> {
    resolve_nix_build_slice_in_root(Path::new(CGROUP_FS_ROOT), daemon_root, unit)
}

/// Resolves effective build threads `T` from `cpuset.cpus.effective`, walking `nix-daemon.service`
/// ancestors up to `/sys/fs/cgroup` before falling back to caller `self` cgroup and
/// `std::thread::available_parallelism()` (`>= 1`).
fn resolve_effective_build_threads(daemon_root: Option<&Path>, slice_root: Option<&Path>) -> u16 {
    let self_cg = fs::read_to_string(PROC_SELF_CGROUP)
        .ok()
        .and_then(|raw| parse_proc_self_cgroup_v2_path(&raw))
        .map(|rel| {
            if rel.is_empty() {
                PathBuf::from(CGROUP_FS_ROOT)
            } else {
                Path::new(CGROUP_FS_ROOT).join(rel)
            }
        });

    find_effective_cpuset_threads(
        Path::new(CGROUP_FS_ROOT),
        daemon_root,
        slice_root,
        self_cg.as_deref(),
    )
    .unwrap_or_else(host_thread_count)
}

/// Resolves total online host CPUs (unconstrained by build cpuset) from
/// `/sys/devices/system/cpu/online`, falling back to `/proc/stat` `cpu<N>` count and
/// `effective_threads`.
fn resolve_online_threads(effective_threads: u16) -> u16 {
    if let Ok(raw) = fs::read_to_string(SYS_CPU_ONLINE)
        && let Some(count) = parse_cpulist(&raw)
    {
        return count.max(1);
    }
    if let Ok(raw) = fs::read_to_string(PROC_STAT)
        && let Some(count) = parse_proc_stat_online_cpus(&raw)
    {
        return count.max(1);
    }
    effective_threads.max(1)
}

fn read_swap_info(meminfo_fallback: Option<SwapInfo>) -> SwapInfo {
    let zswap_enabled = fs::read_to_string(SYS_ZSWAP_ENABLED)
        .map(|raw| parse_zswap_enabled(&raw))
        .unwrap_or(false);

    if let Ok(swaps_raw) = fs::read_to_string(PROC_SWAPS) {
        return parse_proc_swaps_with_zram(
            &swaps_raw,
            |dev| {
                let path = format!("/sys/block/{dev}/mm_stat");
                fs::read_to_string(path)
                    .ok()
                    .and_then(|raw| parse_zram_mm_stat_mem_used_total(&raw))
            },
            zswap_enabled,
        );
    }

    let mut fallback = meminfo_fallback.unwrap_or_default();
    fallback.zswap_enabled = zswap_enabled;
    fallback
}

fn read_cgroup_ram_commit(dir: &Path, zram_ram_factor: f64) -> Option<u64> {
    let raw = fs::read_to_string(dir.join("memory.stat")).ok()?;
    let mut stats = parse_cgroup_memory_stat(&raw);
    if let Ok(swap_raw) = fs::read_to_string(dir.join("memory.swap.current")) {
        stats.swap_current_bytes = parse_cgroup_u64(&swap_raw).unwrap_or(0);
    }
    Some(stats.ram_commit_bytes_with_swap_factor(zram_ram_factor))
}

fn read_cgroup_oom_kills(dir: &Path) -> Option<u64> {
    let raw = fs::read_to_string(dir.join("memory.events")).ok()?;
    Some(parse_cgroup_memory_events(&raw).oom_kill)
}

fn collect_cgroup_tree_pids(root: &Path) -> Vec<u32> {
    collect_cgroup_tree_pids_depth(root, 2)
}

fn read_controllers(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .map(|raw| parse_controller_list(&raw))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evict_drv_cgroup_removes_only_matching_hash() {
        let probe = LinuxProbe::new();
        {
            let mut guard = probe.state.lock().unwrap();
            guard.drv_cgroup_cache.insert(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                PathBuf::from("/sys/fs/cgroup/nix-build@aaa"),
            );
            guard.drv_cgroup_cache.insert(
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                PathBuf::from("/sys/fs/cgroup/nix-build@bbb"),
            );
        }

        probe.evict_drv_cgroup("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

        let guard = probe.state.lock().unwrap();
        assert!(
            !guard
                .drv_cgroup_cache
                .contains_key("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );
        assert!(
            guard
                .drv_cgroup_cache
                .contains_key("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
    }
}
