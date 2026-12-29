use anyhow::Result;
use async_trait::async_trait;

use crate::probe::{ProbeDiagnostics, host_thread_count};
use crate::types::{
    CgroupSample, CgroupTarget, DaemonConfig, GIB, HostCapabilities, MemInfo, PsiMetric, SwapInfo,
    SystemProbe, SystemSnapshot, unix_now_secs,
};

const FALLBACK_MEM_TOTAL_BYTES: u64 = 64 * GIB;

#[derive(Clone, Debug)]
pub struct StubProbe {
    snapshot: SystemSnapshot,
    capabilities: HostCapabilities,
}

impl Default for StubProbe {
    fn default() -> Self {
        Self::new()
    }
}

impl StubProbe {
    pub fn new() -> Self {
        let host_threads = host_thread_count();
        let mem_total_bytes = detect_non_linux_mem_total_bytes();
        let mem_available_bytes = (mem_total_bytes / 4).saturating_mul(3);
        let swap = SwapInfo {
            disk_total_bytes: 16 * GIB,
            disk_used_bytes: 0,
            ..Default::default()
        };

        let snapshot = SystemSnapshot {
            timestamp_unix: unix_now_secs(),
            mem: MemInfo {
                mem_total_bytes,
                mem_available_bytes,
                swap,
            },
            psi_memory: PsiMetric::default(),
            psi_io: PsiMetric::default(),
            build_io_psi: None,
            psi_cpu: None,
            user_psi_cpu: None,
            system_psi_cpu: None,
            host_cpu_busy_ratio: None,
            non_build_busy_cores: None,
            zfs_arc: None,
            loadavg_1m: 0.5,
            host_threads,
            nix_build_slice_ram_commit_bytes: None,
            nix_build_slice_oom_kills: None,
        };
        let capabilities = capabilities_from_snapshot(&snapshot);

        Self {
            snapshot,
            capabilities,
        }
    }

    pub fn with_snapshot(snapshot: SystemSnapshot) -> Self {
        let capabilities = capabilities_from_snapshot(&snapshot);
        Self {
            snapshot,
            capabilities,
        }
    }

    pub fn with_capabilities(snapshot: SystemSnapshot, capabilities: HostCapabilities) -> Self {
        Self {
            snapshot,
            capabilities,
        }
    }
}

#[async_trait]
impl SystemProbe for StubProbe {
    async fn host_capabilities(&self) -> HostCapabilities {
        self.capabilities.clone()
    }

    async fn sample_system(&self) -> Result<SystemSnapshot> {
        let mut snap = self.snapshot.clone();
        snap.timestamp_unix = unix_now_secs();
        Ok(snap)
    }

    async fn sample_cgroup(&self, _target: &CgroupTarget) -> Result<Option<CgroupSample>> {
        Ok(None)
    }

    async fn check_kernel_oom(&self, _drv_hash: &str, _since_unix: i64) -> Result<bool> {
        Ok(false)
    }

    fn cgroup_attribution_available(&self) -> bool {
        self.capabilities.cgroup_attribution_available
    }
}

pub fn stub_diagnostics() -> ProbeDiagnostics {
    ProbeDiagnostics {
        platform: std::env::consts::OS.to_owned(),
        cgroup_v2_mounted: false,
        daemon_cgroup_root: None,
        cgroup_controllers: Vec::new(),
        cgroup_subtree_control: Vec::new(),
        subtree_has_all_controllers: false,
        daemon_active_state: None,
        daemon_sub_state: None,
        daemon_socket_active_state: None,
        daemon_slice: None,
        daemon_delegate: false,
        daemon_accounting_ok: false,
        daemon_idle_socket_ready: false,
        cgroup_delegation_ok: false,
        dedicated_build_slice: false,
        psi_memory_readable: false,
        psi_io_readable: false,
        psi_cpu_readable: false,
        zfs_arcstats_readable: false,
        journalctl_kernel_readable: false,
        swap_info: SwapInfo::default(),
        host_threads: host_thread_count(),
        online_threads: host_thread_count(),
        mem_total_bytes: detect_non_linux_mem_total_bytes(),
        daemon_cpu_weight: None,
        user_slice_cpu_weight: None,
        daemon_nice: None,
        daemon_cpu_sched_policy: None,
        daemon_io_weight: None,
        warnings: vec![format!(
            "running on {}; Linux cgroup v2, PSI, ZFS ARC, and kernel OOM probes are disabled (using StubProbe)",
            std::env::consts::OS
        )],
    }
}

fn capabilities_from_snapshot(snapshot: &SystemSnapshot) -> HostCapabilities {
    let threads = snapshot.host_threads.max(1);
    HostCapabilities {
        host_threads: threads,
        online_threads: threads,
        mem_total_bytes: snapshot.mem.mem_total_bytes,
        swap_kind: snapshot.mem.swap.kind(),
        zfs_present: snapshot.zfs_arc.is_some(),
        psi_mem_io_available: false,
        psi_cpu_available: snapshot.psi_cpu.is_some(),
        dedicated_build_slice: false,
        cgroup_attribution_available: false,
        daemon: DaemonConfig::default(),
        daemon_cpu_weight: None,
        user_slice_cpu_weight: None,
        daemon_nice: None,
        daemon_cpu_sched_policy: None,
        daemon_io_weight: None,
    }
}

pub fn detect_non_linux_mem_total_bytes() -> u64 {
    #[cfg(target_os = "macos")]
    {
        let mut memsize: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        // SAFETY: `sysctlbyname` writes at most `len` bytes into `memsize` for `"hw.memsize"`.
        let rc = unsafe {
            libc::sysctlbyname(
                c"hw.memsize".as_ptr(),
                (&raw mut memsize).cast::<libc::c_void>(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && memsize > 0 {
            return memsize;
        }
    }
    FALLBACK_MEM_TOTAL_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DrvPath, SwapKind};

    #[tokio::test]
    async fn stub_probe_returns_sane_snapshot_capabilities_and_no_cgroup() {
        let probe = StubProbe::new();
        assert!(!probe.cgroup_attribution_available());

        let caps = probe.host_capabilities().await;
        assert!(caps.host_threads >= 1);
        assert_eq!(caps.online_threads, caps.host_threads);
        assert_eq!(caps.effective_online_threads(), caps.host_threads);
        assert!(caps.mem_total_bytes > 0);
        assert_eq!(caps.swap_kind, SwapKind::DiskOnly);
        assert!(!caps.psi_mem_io_available);
        assert!(!caps.psi_cpu_available);
        assert_eq!(caps.daemon_cpu_weight, None);
        assert_eq!(caps.user_slice_cpu_weight, None);
        assert_eq!(caps.daemon_nice, None);
        assert_eq!(caps.daemon_cpu_sched_policy, None);
        assert_eq!(caps.daemon_io_weight, None);

        let snap = probe.sample_system().await.unwrap();
        assert_eq!(snap.mem.mem_total_bytes, caps.mem_total_bytes);
        assert!(snap.mem.mem_available_bytes > 0);
        assert!(snap.zfs_arc.is_none());
        assert!(snap.psi_cpu.is_none());
        assert!(snap.user_psi_cpu.is_none());
        assert!(snap.system_psi_cpu.is_none());
        assert!(snap.host_cpu_busy_ratio.is_none());
        assert!(snap.non_build_busy_cores.is_none());
        assert!(snap.nix_build_slice_oom_kills.is_none());
        assert!(snap.host_threads >= 1);

        let custom_snap = SystemSnapshot {
            mem: MemInfo {
                mem_total_bytes: 32 * GIB,
                mem_available_bytes: 24 * GIB,
                swap: SwapInfo::default(),
            },
            host_threads: 16,
            ..Default::default()
        };
        let custom = StubProbe::with_snapshot(custom_snap);
        let custom_caps = custom.host_capabilities().await;
        assert_eq!(custom_caps.host_threads, 16);
        assert_eq!(custom_caps.mem_total_bytes, 32 * GIB);
        assert_eq!(custom_caps.swap_kind, SwapKind::None);

        let target = CgroupTarget {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-foo.drv"),
            drv_hash: "0123456789abcdef0123456789abcdef".into(),
            solo_mode: true,
        };
        assert_eq!(probe.sample_cgroup(&target).await.unwrap(), None);
        assert!(!probe.check_kernel_oom(&target.drv_hash, 0).await.unwrap());
    }
}
