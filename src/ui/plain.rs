use std::io::{self, Write};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::{DeferReason, DrainTarget, PressureBand, UiEvent, UiSink, UiSnapshot};
use crate::ui::{
    collect_build_badges, first_non_empty_line, format_bytes, format_cpu_contention_status,
    format_defer_reason, format_drain_target, format_duration, format_ram_status,
    format_swap_status, pressure_badge,
};

const HEARTBEAT_INTERVAL_SEC: f64 = 30.0;

#[derive(Clone, PartialEq, Eq)]
struct SnapshotMarker {
    realized: usize,
    failed: usize,
    pruned: usize,
    pressure_band: PressureBand,
    core_budget: u16,
    cpu_contention_trim: u16,
    defer_reason: Option<DeferReason>,
    drain_target: DrainTarget,
}

/// Timestamped plain-text logger for non-TTY pipes, CI logs, and redirected output.
pub struct PlainUi<W: Write + Send = io::Stderr> {
    writer: W,
    fixed_timestamp: Option<&'static str>,
    last_marker: Option<SnapshotMarker>,
    last_heartbeat_sec: f64,
}

impl PlainUi<io::Stderr> {
    pub fn stderr() -> Self {
        Self::with_writer(io::stderr())
    }
}

impl<W: Write + Send> PlainUi<W> {
    pub fn with_writer(writer: W) -> Self {
        Self {
            writer,
            fixed_timestamp: None,
            last_marker: None,
            last_heartbeat_sec: -HEARTBEAT_INTERVAL_SEC,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_fixed_timestamp(writer: W, timestamp: &'static str) -> Self {
        Self {
            writer,
            fixed_timestamp: Some(timestamp),
            last_marker: None,
            last_heartbeat_sec: -HEARTBEAT_INTERVAL_SEC,
        }
    }

    pub fn into_inner(self) -> W {
        self.writer
    }

    fn write_line(&mut self, msg: &str) {
        let ts = self
            .fixed_timestamp
            .map(str::to_owned)
            .unwrap_or_else(utc_hms_now);
        let _ = writeln!(self.writer, "[{ts}] {msg}");
        let _ = self.writer.flush();
    }
}

impl<W: Write + Send> UiSink for PlainUi<W> {
    fn on_event(&mut self, event: &UiEvent) {
        let msg = match event {
            UiEvent::PlanReady { to_build, to_fetch } => {
                format!("PLAN to_build={to_build} to_fetch={to_fetch}")
            }
            UiEvent::BuildStarted {
                pkg_key,
                mode,
                mode_source,
                accelerator,
                quiet_host,
                is_mem_heavy,
                cores,
                attempt,
                ..
            } => {
                let badges = collect_build_badges(*accelerator, *quiet_host, *is_mem_heavy);
                let tags = if badges.is_empty() {
                    String::new()
                } else {
                    format!(" tags={}", badges.join(","))
                };
                format!(
                    "START {pkg_key} mode={mode}({mode_source}){tags} cores={cores} attempt={attempt}"
                )
            }
            UiEvent::BuildPhase { pkg_key, phase, .. } => {
                format!("PHASE {pkg_key} phase={phase}")
            }
            UiEvent::BuildSucceeded {
                pkg_key,
                wall_sec,
                peak_mem_bytes,
                ..
            } => {
                let mem = peak_mem_bytes
                    .map(|b| format!(" peak_mem={}", format_bytes(b)))
                    .unwrap_or_default();
                format!("OK {pkg_key} wall={}{mem}", format_duration(*wall_sec))
            }
            UiEvent::BuildFailed {
                pkg_key,
                report,
                will_retry,
                next_cores,
                ..
            } => {
                let action = if *will_retry {
                    match next_cores {
                        Some(c) => format!("retry_cores={c}"),
                        None => "retry=true".to_owned(),
                    }
                } else {
                    "permanent".to_owned()
                };
                let log_part = report
                    .log_path
                    .as_ref()
                    .map(|p| format!(" log={}", p.display()))
                    .unwrap_or_default();
                let excerpt = first_non_empty_line(&report.excerpt);
                if excerpt.is_empty() {
                    format!(
                        "FAIL {pkg_key} class={} exit={} {action}{log_part}",
                        report.class, report.exit_code
                    )
                } else {
                    format!(
                        "FAIL {pkg_key} class={} exit={} {action}{log_part} | {excerpt}",
                        report.class, report.exit_code
                    )
                }
            }
            UiEvent::BuildPreempted {
                pkg_key, reason, ..
            } => format!("PREEMPT {pkg_key} reason={reason}"),
            UiEvent::NodesPruned { failed_drv, count } => {
                format!("PRUNED count={count} blocked_by={}", failed_drv.drv_name())
            }
            UiEvent::PressureChanged { from, to } => format!(
                "PRESSURE {} -> {}",
                pressure_badge(*from),
                pressure_badge(*to)
            ),
            UiEvent::DrainStateChanged { target } => match format_drain_target(target) {
                Some(label) => format!("DRAIN {label}"),
                None => "DRAIN cleared".to_owned(),
            },
            UiEvent::ProfileNotice {
                pkg_key,
                current_mode,
                observed_mode,
                confidence,
            } => format!(
                "PROFILE {pkg_key} current={current_mode} observed={observed_mode} conf={:.0}%",
                confidence * 100.0
            ),
            UiEvent::Warning { message } => format!("WARN {message}"),
            UiEvent::RunFinished {
                outcome,
                realized,
                failed,
                pruned,
                elapsed_sec,
            } => format!(
                "DONE outcome={outcome} realized={realized} failed={failed} pruned={pruned} elapsed={}",
                format_duration(*elapsed_sec)
            ),
        };
        self.write_line(&msg);
    }

    fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
        let marker = SnapshotMarker {
            realized: snapshot.realized,
            failed: snapshot.failed,
            pruned: snapshot.pruned,
            pressure_band: snapshot.pressure_band,
            core_budget: snapshot.core_budget,
            cpu_contention_trim: snapshot.cpu_contention_trim,
            defer_reason: snapshot.defer_reason,
            drain_target: snapshot.drain_target.clone(),
        };
        let state_changed = self.last_marker.as_ref() != Some(&marker);
        let heartbeat_due =
            (snapshot.elapsed_sec - self.last_heartbeat_sec) >= HEARTBEAT_INTERVAL_SEC;

        if !state_changed && !heartbeat_due {
            return;
        }
        self.last_marker = Some(marker);
        self.last_heartbeat_sec = snapshot.elapsed_sec;

        let ram_part = format_ram_status(snapshot);
        let swap_part = format_swap_status(snapshot)
            .map(|s| format!(" | {s}"))
            .unwrap_or_default();
        let contention_part = format_cpu_contention_status(snapshot)
            .map(|c| format!(" | contention={c}"))
            .unwrap_or_default();
        let defer_part = snapshot
            .defer_reason
            .map(|r| format!(" | defer={}", format_defer_reason(r)))
            .unwrap_or_default();
        let drain_part = format_drain_target(&snapshot.drain_target)
            .map(|d| format!(" | drain={d}"))
            .unwrap_or_default();

        let msg = format!(
            "STATUS [{}] RAM {ram_part}{swap_part} | Cores {}/{} | Done {}/{} (Failed {} Pruned {}) | Active {}{contention_part}{defer_part}{drain_part}",
            pressure_badge(snapshot.pressure_band),
            snapshot.cores_used,
            snapshot.core_budget,
            snapshot.realized,
            snapshot.total_nodes,
            snapshot.failed,
            snapshot.pruned,
            snapshot.active_builds.len(),
        );
        self.write_line(&msg);
    }

    fn finish(&mut self) {
        let _ = self.writer.flush();
    }
}

fn utc_hms_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
        % 86_400;
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Accelerator, DrvPath, GIB, ModeSource, PkgKey, RunOutcome, ScheduleMode};

    #[test]
    fn plain_ui_formats_timestamped_lines_without_ansi_and_throttles_duplicate_snapshots() {
        let mut ui = PlainUi::with_fixed_timestamp(Vec::new(), "12:34:56");
        ui.on_event(&UiEvent::PlanReady {
            to_build: 10,
            to_fetch: 5,
        });
        ui.on_event(&UiEvent::BuildStarted {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-rustc-1.85.drv"),
            pkg_key: PkgKey::from("rustc"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Empirical,
            accelerator: Accelerator::None,
            quiet_host: false,
            is_mem_heavy: true,
            cores: 16,
            attempt: 1,
        });

        let mut snap = UiSnapshot {
            total_nodes: 10,
            realized: 1,
            mem_avail_bytes: 180 * GIB,
            zfs_present: false,
            arc_reclaimable_bytes: 0,
            disk_swap_used_ratio: None,
            zram_used_ratio: None,
            cores_used: 16,
            core_budget: 28,
            pressure_band: PressureBand::Green,
            elapsed_sec: 10.0,
            ..Default::default()
        };
        ui.on_snapshot(&snap);
        // Same counts 5s later must be suppressed to avoid flooding CI logs.
        snap.elapsed_sec = 15.0;
        ui.on_snapshot(&snap);
        // 30s later triggers heartbeat with ZFS + swap topology.
        snap.elapsed_sec = 41.0;
        snap.zfs_present = true;
        snap.mem_avail_bytes = 95 * GIB;
        snap.arc_reclaimable_bytes = 32 * GIB;
        snap.disk_swap_used_ratio = Some(0.18);
        snap.zram_used_ratio = Some(0.42);
        ui.on_snapshot(&snap);

        ui.on_event(&UiEvent::RunFinished {
            outcome: RunOutcome::Succeeded,
            realized: 10,
            failed: 0,
            pruned: 0,
            elapsed_sec: 120.0,
        });
        ui.finish();

        let text = String::from_utf8(ui.into_inner()).unwrap();
        assert!(
            !text.contains('\x1b'),
            "plain UI must not emit ANSI escapes"
        );
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 5);
        assert_eq!(lines[0], "[12:34:56] PLAN to_build=10 to_fetch=5");
        assert!(
            lines[1].contains("START rustc mode=parallel(empirical) tags=heavy cores=16 attempt=1")
        );
        assert!(lines[2].contains("STATUS [GREEN] RAM avail 180.0 GiB | Cores 16/28"));
        assert!(!lines[2].contains("ARC"));
        assert!(!lines[2].contains("swap"));
        assert!(
            lines[3]
                .contains("STATUS [GREEN] RAM avail 95.0 GiB (+32.0 GiB ARC) | swap 18% zram 42%")
        );
        assert!(lines[4].contains("DONE outcome=succeeded realized=10"));

        let mut fail_ui = PlainUi::with_fixed_timestamp(Vec::new(), "12:34:57");
        fail_ui.on_event(&UiEvent::BuildFailed {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-broken-1.0.drv"),
            pkg_key: PkgKey::from("broken"),
            report: crate::types::FailureReport {
                class: crate::types::FailureClass::DeterministicCompile,
                exit_code: 2,
                failed_phase: Some("buildPhase".into()),
                tail_hash: None,
                excerpt: "missing symbol".into(),
                oom_source: crate::types::OomAttributionSource::None,
                log_path: Some(std::path::PathBuf::from("/tmp/run-3-broken-a1.log")),
            },
            will_retry: false,
            next_cores: None,
        });
        let fail_text = String::from_utf8(fail_ui.into_inner()).unwrap();
        assert!(fail_text.contains("log=/tmp/run-3-broken-a1.log"));
        assert!(fail_text.contains("| missing symbol"));

        let mut oversub_ui = PlainUi::with_fixed_timestamp(Vec::new(), "12:34:58");
        oversub_ui.on_snapshot(&UiSnapshot {
            total_nodes: 8,
            realized: 2,
            pressure_band: PressureBand::Yellow,
            mem_avail_bytes: 64 * GIB,
            cores_used: 30,
            core_budget: 16,
            elapsed_sec: 12.0,
            ..Default::default()
        });
        let oversub_text = String::from_utf8(oversub_ui.into_inner()).unwrap();
        assert!(oversub_text.contains("STATUS [YELLOW] RAM avail 64.0 GiB | Cores 30/16"));

        let mut enriched_ui = PlainUi::with_fixed_timestamp(Vec::new(), "12:34:59");
        let mut enriched_snap = UiSnapshot {
            total_nodes: 10,
            realized: 3,
            pressure_band: PressureBand::Green,
            mem_avail_bytes: 90 * GIB,
            cores_used: 16,
            core_budget: 24,
            base_core_budget: 28,
            cpu_contention_trim: 4,
            non_build_busy_cores: Some(5.2),
            user_psi_cpu_some10: Some(11.4),
            defer_reason: Some(DeferReason::WaitingForCores),
            elapsed_sec: 12.0,
            ..Default::default()
        };
        enriched_ui.on_snapshot(&enriched_snap);
        // Changing defer_reason must emit immediately even within heartbeat interval.
        enriched_snap.elapsed_sec = 14.0;
        enriched_snap.defer_reason = Some(DeferReason::QuietHostBusy);
        enriched_ui.on_snapshot(&enriched_snap);

        let enriched_text = String::from_utf8(enriched_ui.into_inner()).unwrap();
        let enriched_lines: Vec<&str> = enriched_text.lines().collect();
        assert_eq!(enriched_lines.len(), 2);
        assert!(
            enriched_lines[0].contains("contention=24/28 (-4 cpu), non-build 5.2c, user PSI 11.4%")
        );
        assert!(enriched_lines[0].contains("defer=waiting for cores"));
        assert!(enriched_lines[1].contains("defer=waiting for quiet host CPU"));

        // System PSI and host fallback PSI in PlainUi status lines, preserving marker throttling.
        let mut psi_ui = PlainUi::with_fixed_timestamp(Vec::new(), "12:35:00");
        let mut psi_snap = UiSnapshot {
            total_nodes: 10,
            realized: 3,
            pressure_band: PressureBand::Green,
            mem_avail_bytes: 90 * GIB,
            cores_used: 27,
            core_budget: 26,
            base_core_budget: 30,
            cpu_contention_trim: 4,
            non_build_busy_cores: Some(4.9),
            user_psi_cpu_some10: Some(0.0),
            system_psi_cpu_some10: Some(1.04),
            psi_cpu_some10: Some(1.41),
            elapsed_sec: 10.0,
            ..Default::default()
        };
        psi_ui.on_snapshot(&psi_snap);
        // Continuous PSI drift within 30s heartbeat must stay throttled.
        psi_snap.elapsed_sec = 15.0;
        psi_snap.system_psi_cpu_some10 = Some(1.25);
        psi_ui.on_snapshot(&psi_snap);
        // At 30s heartbeat with isolated system PSI absent, host cpu PSI appears.
        psi_snap.elapsed_sec = 41.0;
        psi_snap.system_psi_cpu_some10 = None;
        psi_snap.psi_cpu_some10 = Some(2.5);
        psi_ui.on_snapshot(&psi_snap);

        let psi_text = String::from_utf8(psi_ui.into_inner()).unwrap();
        let psi_lines: Vec<&str> = psi_text.lines().collect();
        assert_eq!(psi_lines.len(), 2);
        assert!(
            psi_lines[0]
                .contains("contention=26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, sys PSI 1.0%")
        );
        assert!(!psi_lines[0].contains("cpu PSI"));
        assert!(
            psi_lines[1]
                .contains("contention=26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, cpu PSI 2.5%")
        );
    }
}
