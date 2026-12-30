use std::io::{self, Write};

use crate::types::{DrainTarget, PressureBand, UiEvent, UiSink, UiSnapshot};
use crate::ui::{
    collect_build_badges, first_non_empty_line, format_active_build_cores, format_bytes,
    format_cpu_contention_status, format_defer_reason, format_drain_target, format_duration,
    format_ram_status, format_remaining_eta, format_swap_status, pressure_badge, truncate_chars,
};

const MAX_DISPLAYED_ACTIVE: usize = 8;
const DEFAULT_WIDTH: usize = 100;

/// Inline ANSI progress footer pinned below scrolling event lines (preserving Ghostty/tmux scrollback).
pub struct AnsiUi<W: Write + Send = io::Stderr> {
    writer: W,
    width: usize,
    dynamic_width: bool,
    footer_lines: usize,
    last_snapshot: Option<UiSnapshot>,
    finished: bool,
}

impl AnsiUi<io::Stderr> {
    pub fn stderr() -> Self {
        Self {
            writer: io::stderr(),
            width: detect_terminal_width().max(40),
            dynamic_width: true,
            footer_lines: 0,
            last_snapshot: None,
            finished: false,
        }
    }
}

impl<W: Write + Send> AnsiUi<W> {
    pub fn with_writer(writer: W, width: usize) -> Self {
        Self {
            writer,
            width: width.max(40),
            dynamic_width: false,
            footer_lines: 0,
            last_snapshot: None,
            finished: false,
        }
    }

    fn clear_footer(&mut self) {
        if self.footer_lines > 0 {
            let _ = write!(self.writer, "\r\x1b[{}A\x1b[J", self.footer_lines);
            self.footer_lines = 0;
        }
    }

    fn draw_footer(&mut self) {
        if self.dynamic_width {
            self.width = detect_terminal_width().max(40);
        }
        let Some(snapshot) = &self.last_snapshot else {
            return;
        };
        let lines = render_footer_lines(snapshot, self.width);
        // Hide cursor only across the atomic redraw so even SIGKILL between ticks leaves it visible.
        let _ = write!(self.writer, "\x1b[?25l");
        for line in &lines {
            let _ = writeln!(self.writer, "{line}\x1b[K");
        }
        let _ = write!(self.writer, "\x1b[?25h");
        let _ = self.writer.flush();
        self.footer_lines = lines.len();
    }
}

impl<W: Write + Send> UiSink for AnsiUi<W> {
    fn on_event(&mut self, event: &UiEvent) {
        if self.finished {
            return;
        }
        // Phase updates refresh the pinned footer in place to avoid flooding scrollback.
        if let UiEvent::BuildPhase {
            drv_path, phase, ..
        } = event
        {
            if let Some(snap) = &mut self.last_snapshot
                && let Some(active) = snap
                    .active_builds
                    .iter_mut()
                    .find(|b| &b.drv_path == drv_path)
            {
                active.phase = Some(phase.clone());
                self.clear_footer();
                self.draw_footer();
            }
            return;
        }

        self.clear_footer();
        if let Some(line) = format_event_line(event) {
            let _ = writeln!(self.writer, "{line}");
        }
        if matches!(event, UiEvent::RunFinished { .. }) {
            let _ = self.writer.flush();
        } else {
            self.draw_footer();
        }
    }

    fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
        if self.finished {
            return;
        }
        self.clear_footer();
        self.last_snapshot = Some(snapshot.clone());
        self.draw_footer();
    }

    fn finish(&mut self) {
        if !self.finished {
            self.clear_footer();
            let _ = write!(self.writer, "\x1b[0m\x1b[?25h");
            let _ = self.writer.flush();
            self.finished = true;
        }
    }
}

impl<W: Write + Send> Drop for AnsiUi<W> {
    fn drop(&mut self) {
        self.finish();
    }
}

fn band_color(band: PressureBand) -> &'static str {
    match band {
        PressureBand::Green => "\x1b[1;32m",
        PressureBand::Yellow => "\x1b[1;33m",
        PressureBand::Red => "\x1b[1;31m",
        PressureBand::Critical => "\x1b[1;41;97m",
    }
}

pub fn render_footer_lines(snapshot: &UiSnapshot, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let badge_text = format!("[{}]", pressure_badge(snapshot.pressure_band));
    let badge_colored = format!(
        "{}{}\x1b[0m",
        band_color(snapshot.pressure_band),
        badge_text
    );

    let failed_part = if snapshot.failed > 0 {
        format!(" (Failed {})", snapshot.failed)
    } else {
        String::new()
    };
    let pruned_part = if snapshot.pruned > 0 {
        format!(" (Pruned {})", snapshot.pruned)
    } else {
        String::new()
    };

    let ram_part = format_ram_status(snapshot);
    let swap_part = format_swap_status(snapshot)
        .map(|s| format!(" | {s}"))
        .unwrap_or_default();

    let status_rest = format!(
        " RAM {ram_part}{swap_part} | Cores {}/{} | Done {}/{}{}{} | {}",
        snapshot.cores_used,
        snapshot.core_budget,
        snapshot.realized,
        snapshot.total_nodes,
        failed_part,
        pruned_part,
        format_duration(snapshot.elapsed_sec),
    );
    let max_rest = width.saturating_sub(badge_text.len());
    lines.push(format!(
        "{badge_colored}{}",
        truncate_chars(&status_rest, max_rest)
    ));

    if let Some(drain) = format_drain_target(&snapshot.drain_target) {
        let plain = format!("  -> Drain: {drain}");
        lines.push(format!("\x1b[33m{}\x1b[0m", truncate_chars(&plain, width)));
    }

    if let Some(contention) = format_cpu_contention_status(snapshot) {
        let plain = format!("  -> CPU contention: {contention}");
        lines.push(format!("\x1b[33m{}\x1b[0m", truncate_chars(&plain, width)));
    }

    if let Some(reason) = snapshot.defer_reason {
        let plain = format!("  -> Defer: {}", format_defer_reason(reason));
        lines.push(format!("\x1b[33m{}\x1b[0m", truncate_chars(&plain, width)));
    }

    for build in snapshot.active_builds.iter().take(MAX_DISPLAYED_ACTIVE) {
        let phase = build.phase.as_deref().unwrap_or("starting");
        let retry_tag = if build.attempt > 1 {
            format!(" #{}", build.attempt)
        } else {
            String::new()
        };
        let badges = collect_build_badges(build.accelerator, false, build.is_mem_heavy);
        let label = if badges.is_empty() {
            build.mode.as_str().to_owned()
        } else {
            format!("{}, {}", build.mode, badges.join(", "))
        };
        let eta_part = format_remaining_eta(build.remaining_sec)
            .map(|eta| format!(" ({eta})"))
            .unwrap_or_default();
        let plain = format!(
            "  * {} [{}] {}{} | {} | {} | {}{eta_part}",
            build.pkg_key,
            label,
            format_active_build_cores(build),
            retry_tag,
            phase,
            format_bytes(build.live_commit_bytes),
            format_duration(build.elapsed_sec),
        );
        lines.push(truncate_chars(&plain, width));
    }

    if snapshot.active_builds.len() > MAX_DISPLAYED_ACTIVE {
        let extra = snapshot.active_builds.len() - MAX_DISPLAYED_ACTIVE;
        lines.push(format!("\x1b[2m  ... +{extra} more active\x1b[0m"));
    }

    lines
}

fn format_event_line(event: &UiEvent) -> Option<String> {
    let line = match event {
        UiEvent::PlanReady { to_build, to_fetch } => {
            format!("\x1b[1;36mPLAN\x1b[0m   {to_build} to build, {to_fetch} to fetch")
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
            let attempt_str = if *attempt > 1 {
                format!(" (attempt {attempt})")
            } else {
                String::new()
            };
            let badges = collect_build_badges(*accelerator, *quiet_host, *is_mem_heavy);
            let meta_tag = if badges.is_empty() {
                format!("{mode}/{mode_source}")
            } else {
                format!("{mode}/{mode_source}, {}", badges.join(", "))
            };
            format!("\x1b[34mSTART\x1b[0m  {pkg_key} [{meta_tag}] {cores}c{attempt_str}")
        }
        UiEvent::BuildPhase { .. } => return None,
        UiEvent::BuildSucceeded {
            pkg_key,
            wall_sec,
            peak_mem_bytes,
            ..
        } => {
            let mem = peak_mem_bytes
                .map(|b| format!(", peak {}", format_bytes(b)))
                .unwrap_or_default();
            format!(
                "\x1b[32mOK\x1b[0m     {pkg_key} ({}{mem})",
                format_duration(*wall_sec)
            )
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
                    Some(c) => format!("retrying solo @ {c}c"),
                    None => "retrying".to_owned(),
                }
            } else {
                "permanent".to_owned()
            };
            let color = if *will_retry {
                "\x1b[33m"
            } else {
                "\x1b[1;31m"
            };
            let excerpt = first_non_empty_line(&report.excerpt);
            let detail = if excerpt.is_empty() {
                String::new()
            } else {
                format!(": {excerpt}")
            };
            let log_line = report
                .log_path
                .as_ref()
                .map(|p| format!("\n       log: {}", p.display()))
                .unwrap_or_default();
            format!(
                "{color}FAIL\x1b[0m   {pkg_key} [{}] exit={} ({action}){detail}{log_line}",
                report.class, report.exit_code
            )
        }
        UiEvent::BuildPreempted {
            pkg_key, reason, ..
        } => format!("\x1b[33mPREEMPT\x1b[0m {pkg_key}: {reason}"),
        UiEvent::NodesPruned { failed_drv, count } => {
            format!(
                "\x1b[31mPRUNED\x1b[0m {count} dependent(s) blocked by {}",
                failed_drv.drv_name()
            )
        }
        UiEvent::PressureChanged { from, to } => format!(
            "{}PRESSURE\x1b[0m {} -> {}",
            band_color(*to),
            pressure_badge(*from),
            pressure_badge(*to)
        ),
        UiEvent::DrainStateChanged { target } => match target {
            DrainTarget::None => "\x1b[32mDRAIN\x1b[0m  cleared".to_owned(),
            _ => format!(
                "\x1b[33mDRAIN\x1b[0m  {}",
                format_drain_target(target).unwrap_or_default()
            ),
        },
        UiEvent::ProfileNotice {
            pkg_key,
            current_mode,
            observed_mode,
            confidence,
        } => format!(
            "\x1b[36mPROFILE\x1b[0m {pkg_key}: {current_mode} -> observed {observed_mode} (conf {:.0}%)",
            confidence * 100.0
        ),
        UiEvent::Warning { message } => format!("\x1b[33mWARN\x1b[0m   {message}"),
        UiEvent::RunFinished {
            outcome,
            realized,
            failed,
            pruned,
            elapsed_sec,
        } => format!(
            "\x1b[1mDONE\x1b[0m   outcome={outcome} realized={realized} failed={failed} pruned={pruned} elapsed={}",
            format_duration(*elapsed_sec)
        ),
    };
    Some(line)
}

fn detect_terminal_width() -> usize {
    #[cfg(unix)]
    {
        // SAFETY: `libc::winsize` is a plain C integer struct for which all-zeroes is valid.
        let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
        // SAFETY: `TIOCGWINSZ` writes a `libc::winsize` into `&mut ws`, which is valid and aligned.
        let rc = unsafe { libc::ioctl(libc::STDERR_FILENO, libc::TIOCGWINSZ, &mut ws) };
        if rc == 0 && ws.ws_col >= 40 {
            return usize::from(ws.ws_col);
        }
    }
    std::env::var("COLUMNS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&c| c >= 40)
        .unwrap_or(DEFAULT_WIDTH)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::types::{
        Accelerator, ActiveBuildSummary, DrvPath, FailureClass, FailureReport, GIB, ModeSource,
        OomAttributionSource, PkgKey, RunOutcome, ScheduleMode,
    };

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl SharedBuf {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn sample_snapshot() -> UiSnapshot {
        UiSnapshot {
            total_nodes: 20,
            realized: 5,
            failed: 1,
            pruned: 2,
            ready: 4,
            pending: 7,
            pressure_band: PressureBand::Yellow,
            drain_target: DrainTarget::Exclusive(DrvPath::from(
                "/nix/store/0123456789abcdef0123456789abcdef-firefox-unwrapped-135.0.drv",
            )),
            defer_reason: None,
            effective_ram_bytes: 48 * GIB,
            admit_budget_bytes: 32 * GIB,
            mem_avail_bytes: 95 * GIB,
            zfs_present: true,
            arc_reclaimable_bytes: 32 * GIB,
            disk_swap_used_ratio: Some(0.10),
            zram_used_ratio: None,
            psi_mem_some10: 12.0,
            psi_mem_full10: 1.5,
            psi_io_full10: 5.0,
            cores_used: 16,
            core_budget: 28,
            base_core_budget: 28,
            cpu_contention_trim: 0,
            non_build_busy_cores: None,
            user_psi_cpu_some10: None,
            system_psi_cpu_some10: None,
            psi_cpu_some10: None,
            active_builds: vec![ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/0123456789abcdef0123456789abcdef-python3-torch-2.6.drv",
                ),
                pkg_key: PkgKey::from("python3-torch+cuda"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::Cuda,
                is_mem_heavy: true,
                cores: 16,
                active_cores: Some(16),
                phase: Some("buildPhase".into()),
                elapsed_sec: 142.0,
                remaining_sec: None,
                live_commit_bytes: 18 * GIB,
                predicted_peak_bytes: 24 * GIB,
                attempt: 1,
            }],
            elapsed_sec: 210.0,
            timestamp_unix: 0,
        }
    }

    #[test]
    fn ansi_footer_renders_all_fields_and_clears_cleanly_on_drop() {
        let buf = SharedBuf::default();
        {
            let mut ui = AnsiUi::with_writer(buf.clone(), 160);
            ui.on_event(&UiEvent::PlanReady {
                to_build: 20,
                to_fetch: 50,
            });
            ui.on_snapshot(&sample_snapshot());
            ui.on_event(&UiEvent::BuildStarted {
                drv_path: DrvPath::from(
                    "/nix/store/0123456789abcdef0123456789abcdef-firefox-unwrapped-135.0.drv",
                ),
                pkg_key: PkgKey::from("firefox-unwrapped"),
                mode: ScheduleMode::Exclusive,
                mode_source: ModeSource::Heuristic,
                accelerator: Accelerator::None,
                quiet_host: true,
                is_mem_heavy: true,
                cores: 32,
                attempt: 1,
            });
            ui.on_event(&UiEvent::ProfileNotice {
                pkg_key: PkgKey::from("racy-lib"),
                current_mode: ScheduleMode::Parallel,
                observed_mode: ScheduleMode::Flaky,
                confidence: 0.72,
            });
            ui.on_event(&UiEvent::BuildFailed {
                drv_path: DrvPath::from(
                    "/nix/store/0123456789abcdef0123456789abcdef-broken-1.0.drv",
                ),
                pkg_key: PkgKey::from("broken"),
                report: FailureReport {
                    class: FailureClass::DeterministicCompile,
                    exit_code: 2,
                    failed_phase: Some("buildPhase".into()),
                    tail_hash: None,
                    excerpt: "undefined reference to foo".into(),
                    oom_source: OomAttributionSource::None,
                    log_path: Some(std::path::PathBuf::from("/tmp/run-1-broken-a1.log")),
                },
                will_retry: false,
                next_cores: None,
            });
            ui.on_event(&UiEvent::RunFinished {
                outcome: RunOutcome::PartialFailed,
                realized: 17,
                failed: 1,
                pruned: 2,
                elapsed_sec: 300.0,
            });
            // Drop invokes finish() automatically.
        }

        let out = buf.contents();
        assert!(out.contains("[YELLOW]"));
        assert!(out.contains("RAM avail 95.0 GiB (+32.0 GiB ARC) | swap 10%"));
        assert!(out.contains("Cores 16/28"));
        assert!(out.contains("Done 5/20 (Failed 1) (Pruned 2)"));
        assert!(out.contains("Drain: Exclusive firefox-unwrapped-135.0"));
        assert!(out.contains(
            "python3-torch+cuda [parallel, heavy, cuda] 16c | buildPhase | 18.0 GiB | 2m22s"
        ));
        assert!(out.contains("firefox-unwrapped [exclusive/heuristic, heavy, quiet] 32c"));
        assert!(out.contains("racy-lib: parallel -> observed flaky (conf 72%)"));
        assert!(out.contains("undefined reference to foo"));
        assert!(out.contains("log: /tmp/run-1-broken-a1.log"));
        // Must leave cursor visible and colors reset on finish/Drop.
        assert!(out.ends_with("\x1b[0m\x1b[?25h"));
    }

    #[test]
    fn ansi_on_event_preserves_atomic_snapshot_until_next_on_snapshot() {
        let buf = SharedBuf::default();
        let snap = sample_snapshot();
        let torch = snap.active_builds[0].drv_path.clone();
        let mut ui = AnsiUi::with_writer(buf.clone(), 160);
        ui.on_snapshot(&snap);
        ui.on_event(&UiEvent::BuildSucceeded {
            drv_path: torch.clone(),
            pkg_key: PkgKey::from("python3-torch+cuda"),
            wall_sec: 142.0,
            peak_mem_bytes: Some(18 * GIB),
        });
        // `on_event` must not partially mutate `active_builds` while `cores_used` / `realized`
        // remain from the prior snapshot; the next `on_snapshot` updates all fields atomically.
        let before_snap = ui.last_snapshot.as_ref().unwrap();
        assert_eq!(before_snap.active_builds.len(), 1);
        assert_eq!(before_snap.cores_used, 16);
        assert_eq!(before_snap.realized, 5);

        let mut next_snap = snap;
        next_snap.active_builds.clear();
        next_snap.cores_used = 0;
        next_snap.realized = 6;
        ui.on_snapshot(&next_snap);

        let after_snap = ui.last_snapshot.as_ref().unwrap();
        assert!(after_snap.active_builds.is_empty());
        assert_eq!(after_snap.cores_used, 0);
        assert_eq!(after_snap.realized, 6);
        ui.finish();
    }

    #[test]
    fn ansi_footer_adapts_to_non_zfs_zram_hybrid_and_swapless_topologies() {
        // Non-ZFS, swapless host: omit ARC and swap completely.
        let non_zfs_swapless = UiSnapshot {
            total_nodes: 10,
            realized: 3,
            pressure_band: PressureBand::Green,
            mem_avail_bytes: 180 * GIB,
            zfs_present: false,
            arc_reclaimable_bytes: 0,
            disk_swap_used_ratio: None,
            zram_used_ratio: None,
            cores_used: 28,
            core_budget: 28,
            elapsed_sec: 45.0,
            ..Default::default()
        };
        let lines = render_footer_lines(&non_zfs_swapless, 140);
        assert!(lines[0].contains("RAM avail 180.0 GiB | Cores 28/28"));
        assert!(!lines[0].contains("ARC"));
        assert!(!lines[0].contains("swap"));
        assert!(!lines[0].contains("zram"));

        // Zram-only host.
        let zram_only = UiSnapshot {
            zfs_present: false,
            mem_avail_bytes: 12 * GIB,
            zram_used_ratio: Some(0.35),
            ..non_zfs_swapless.clone()
        };
        let zram_lines = render_footer_lines(&zram_only, 140);
        assert!(zram_lines[0].contains("RAM avail 12.0 GiB | zram 35% | Cores"));
        assert!(!zram_lines[0].contains("swap "));
        assert!(!zram_lines[0].contains("ARC"));

        // Hybrid disk + zram host with ROCm active build badge.
        let hybrid = UiSnapshot {
            zfs_present: false,
            mem_avail_bytes: 16 * GIB,
            disk_swap_used_ratio: Some(0.12),
            zram_used_ratio: Some(0.48),
            active_builds: vec![ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/0123456789abcdef0123456789abcdef-llama-cpp-1.0.drv",
                ),
                pkg_key: PkgKey::from("llama-cpp+rocm"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::Rocm,
                is_mem_heavy: true,
                cores: 8,
                active_cores: Some(8),
                phase: Some("buildPhase".into()),
                elapsed_sec: 65.0,
                remaining_sec: None,
                live_commit_bytes: 10 * GIB,
                predicted_peak_bytes: 16 * GIB,
                attempt: 1,
            }],
            ..non_zfs_swapless
        };
        let hybrid_lines = render_footer_lines(&hybrid, 140);
        assert!(hybrid_lines[0].contains("RAM avail 16.0 GiB | swap 12% zram 48% | Cores"));
        assert!(hybrid_lines[1].contains("llama-cpp+rocm [parallel, heavy, rocm] 8c"));
    }

    #[test]
    fn ansi_width_truncation_prevents_wrapping() {
        let lines = render_footer_lines(&sample_snapshot(), 50);
        assert_eq!(lines.len(), 3);
        // Plain active build line has no escapes and must fit in 50 chars.
        assert!(lines[2].chars().count() <= 50);
    }

    #[test]
    fn ansi_build_phase_updates_footer_in_place_and_finish_is_idempotent() {
        let buf = SharedBuf::default();
        {
            let mut ui = AnsiUi::with_writer(buf.clone(), 140);
            let snap = sample_snapshot();
            let torch = snap.active_builds[0].drv_path.clone();
            ui.on_snapshot(&snap);
            ui.on_event(&UiEvent::BuildPhase {
                drv_path: torch,
                pkg_key: PkgKey::from("python3-torch+cuda"),
                phase: "installPhase".into(),
            });
            ui.finish();
            // Second finish (plus Drop) must be a no-op.
            ui.finish();
        }
        let out = buf.contents();
        assert!(out.contains("installPhase"));
        assert!(!out.contains("PHASE"));
        assert_eq!(out.matches("\x1b[0m\x1b[?25h").count(), 1);
    }

    #[test]
    fn ansi_stderr_enables_dynamic_width_while_writer_uses_fixed_width() {
        let stderr_ui = AnsiUi::stderr();
        assert!(stderr_ui.dynamic_width);
        let fixed_ui = AnsiUi::with_writer(SharedBuf::default(), 80);
        assert!(!fixed_ui.dynamic_width);
        assert_eq!(fixed_ui.width, 80);
    }

    #[test]
    fn ansi_footer_renders_oversubscribed_cores_cleanly() {
        let overlap_snap = UiSnapshot {
            total_nodes: 10,
            realized: 2,
            pressure_band: PressureBand::Green,
            mem_avail_bytes: 80 * GIB,
            cores_used: 36,
            core_budget: 30,
            elapsed_sec: 55.0,
            ..Default::default()
        };
        let overlap_lines = render_footer_lines(&overlap_snap, 140);
        assert!(overlap_lines[0].contains("Cores 36/30"));

        let yellow_snap = UiSnapshot {
            pressure_band: PressureBand::Yellow,
            cores_used: 32,
            core_budget: 16,
            ..overlap_snap
        };
        let yellow_lines = render_footer_lines(&yellow_snap, 140);
        assert!(yellow_lines[0].contains("[YELLOW]"));
        assert!(yellow_lines[0].contains("Cores 32/16"));
    }

    #[test]
    fn ansi_footer_renders_defer_reason_cpu_contention_and_remaining_eta() {
        let mut snap = sample_snapshot();
        snap.core_budget = 24;
        snap.base_core_budget = 28;
        snap.cpu_contention_trim = 4;
        snap.non_build_busy_cores = Some(6.5);
        snap.user_psi_cpu_some10 = Some(18.2);
        snap.defer_reason = Some(crate::types::DeferReason::QuietHostBusy);
        snap.active_builds[0].remaining_sec = Some(252.0);

        let lines = render_footer_lines(&snap, 160);
        assert_eq!(lines.len(), 5);
        assert!(lines[1].contains("Drain: Exclusive firefox-unwrapped-135.0"));
        assert!(
            lines[2].contains("CPU contention: 24/28 (-4 cpu), non-build 6.5c, user PSI 18.2%")
        );
        assert!(lines[3].contains("Defer: waiting for quiet host CPU"));
        assert!(lines[4].contains(
            "python3-torch+cuda [parallel, heavy, cuda] 16c | buildPhase | 18.0 GiB | 2m22s (~4m12s left)"
        ));

        let narrow = render_footer_lines(&snap, 55);
        assert_eq!(narrow.len(), 5);
        assert!(narrow[4].chars().count() <= 55);
    }

    #[test]
    fn ansi_footer_renders_effective_footprints_and_system_or_host_psi() {
        let mut snap = sample_snapshot();
        snap.drain_target = DrainTarget::None;
        snap.pressure_band = PressureBand::Green;
        snap.cores_used = 27;
        snap.core_budget = 26;
        snap.base_core_budget = 30;
        snap.cpu_contention_trim = 4;
        snap.non_build_busy_cores = Some(4.9);
        snap.user_psi_cpu_some10 = Some(0.0);
        snap.system_psi_cpu_some10 = Some(1.04);
        snap.psi_cpu_some10 = Some(1.41);
        snap.defer_reason = Some(crate::types::DeferReason::CoreBudgetFull);
        snap.active_builds = vec![
            ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/11111111111111111111111111111111-ffmpeg-headless-7.1.drv",
                ),
                pkg_key: PkgKey::from("ffmpeg-headless"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::None,
                is_mem_heavy: false,
                cores: 6,
                active_cores: Some(25),
                phase: Some("checkPhase".into()),
                elapsed_sec: 260.0,
                remaining_sec: Some(89.0),
                live_commit_bytes: 142 * crate::types::MIB,
                predicted_peak_bytes: GIB,
                attempt: 1,
            },
            ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/22222222222222222222222222222222-qtbase-6.8.drv",
                ),
                pkg_key: PkgKey::from("qtbase"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::None,
                is_mem_heavy: false,
                cores: 24,
                active_cores: Some(1),
                phase: Some("fixupPhase".into()),
                elapsed_sec: 120.0,
                remaining_sec: Some(5.0),
                live_commit_bytes: 2 * GIB,
                predicted_peak_bytes: 6 * GIB,
                attempt: 1,
            },
            ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/33333333333333333333333333333333-wrap-bin-1.0.drv",
                ),
                pkg_key: PkgKey::from("wrap-bin"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::None,
                is_mem_heavy: false,
                cores: 1,
                active_cores: Some(0),
                phase: Some("buildPhase".into()),
                elapsed_sec: 1.2,
                remaining_sec: None,
                live_commit_bytes: 32 * crate::types::MIB,
                predicted_peak_bytes: 128 * crate::types::MIB,
                attempt: 1,
            },
            ActiveBuildSummary {
                drv_path: DrvPath::from(
                    "/nix/store/44444444444444444444444444444444-legacy-pkg-1.0.drv",
                ),
                pkg_key: PkgKey::from("legacy-pkg"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::None,
                is_mem_heavy: false,
                cores: 4,
                active_cores: None,
                phase: Some("buildPhase".into()),
                elapsed_sec: 10.0,
                remaining_sec: None,
                live_commit_bytes: 64 * crate::types::MIB,
                predicted_peak_bytes: 256 * crate::types::MIB,
                attempt: 1,
            },
        ];

        let lines = render_footer_lines(&snap, 160);
        assert!(lines[0].contains("Cores 27/26"));
        assert!(lines[1].contains(
            "CPU contention: 26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, sys PSI 1.0%"
        ));
        assert!(!lines[1].contains("cpu PSI"));
        assert!(lines[2].contains("Defer: core budget full"));
        assert!(lines[3].contains("ffmpeg-headless [parallel] 6c (25c eff) | checkPhase"));
        assert!(lines[4].contains("qtbase [parallel] 24c (1c tail) | fixupPhase"));
        assert!(lines[5].contains("wrap-bin [parallel] 1c (0c fast) | buildPhase"));
        assert!(lines[6].contains("legacy-pkg [parallel] 4c | buildPhase"));

        // When system.slice PSI is unavailable, fallback shows host `cpu PSI`.
        snap.system_psi_cpu_some10 = None;
        let fallback_lines = render_footer_lines(&snap, 160);
        assert!(fallback_lines[1].contains(
            "CPU contention: 26/30 (-4 cpu), non-build 4.9c, user PSI 0.0%, cpu PSI 1.4%"
        ));
    }
}
