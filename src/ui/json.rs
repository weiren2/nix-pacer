use std::io::{self, Write};

use serde::Serialize;

use crate::types::{UiEvent, UiSink, UiSnapshot};

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum JsonRecord<'a> {
    Event { event: &'a UiEvent },
    Snapshot { snapshot: &'a UiSnapshot },
}

/// Newline-delimited JSON (NDJSON) machine event stream for `nix-pacer --ui json`.
pub struct JsonUi<W: Write + Send = io::Stdout> {
    writer: W,
}

impl JsonUi<io::Stdout> {
    pub fn stdout() -> Self {
        Self::with_writer(io::stdout())
    }
}

impl JsonUi<io::Stderr> {
    pub fn stderr() -> Self {
        Self::with_writer(io::stderr())
    }
}

impl<W: Write + Send> JsonUi<W> {
    pub fn with_writer(writer: W) -> Self {
        Self { writer }
    }

    pub fn into_inner(self) -> W {
        self.writer
    }

    fn emit(&mut self, record: &JsonRecord<'_>) {
        if let Ok(line) = serde_json::to_string(record) {
            let _ = writeln!(self.writer, "{line}");
            let _ = self.writer.flush();
        }
    }
}

impl<W: Write + Send> UiSink for JsonUi<W> {
    fn on_event(&mut self, event: &UiEvent) {
        self.emit(&JsonRecord::Event { event });
    }

    fn on_snapshot(&mut self, snapshot: &UiSnapshot) {
        self.emit(&JsonRecord::Snapshot { snapshot });
    }

    fn finish(&mut self) {
        let _ = self.writer.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        Accelerator, ActiveBuildSummary, DeferReason, DrvPath, GIB, ModeSource, PkgKey,
        PressureBand, RunOutcome, ScheduleMode,
    };

    #[test]
    fn json_ui_emits_valid_ndjson_lines() {
        let mut ui = JsonUi::with_writer(Vec::new());
        ui.on_event(&UiEvent::PlanReady {
            to_build: 12,
            to_fetch: 30,
        });
        ui.on_event(&UiEvent::BuildStarted {
            drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-llvm-19.drv"),
            pkg_key: PkgKey::from("llvm"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Manual,
            accelerator: Accelerator::None,
            quiet_host: false,
            is_mem_heavy: true,
            cores: 16,
            attempt: 1,
        });
        ui.on_snapshot(&UiSnapshot {
            total_nodes: 12,
            realized: 4,
            pressure_band: PressureBand::Green,
            zfs_present: false,
            disk_swap_used_ratio: None,
            zram_used_ratio: Some(0.25),
            cores_used: 16,
            core_budget: 28,
            ..Default::default()
        });
        ui.on_event(&UiEvent::RunFinished {
            outcome: RunOutcome::Succeeded,
            realized: 12,
            failed: 0,
            pruned: 0,
            elapsed_sec: 42.5,
        });
        ui.finish();

        let text = String::from_utf8(ui.into_inner()).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4);

        let parsed: Vec<serde_json::Value> = lines
            .iter()
            .map(|l| serde_json::from_str(l).expect("valid JSON line"))
            .collect();

        assert_eq!(parsed[0]["kind"], "event");
        assert_eq!(parsed[0]["event"]["PlanReady"]["to_build"], 12);
        assert_eq!(parsed[1]["kind"], "event");
        assert_eq!(parsed[1]["event"]["BuildStarted"]["pkg_key"], "llvm");
        assert_eq!(parsed[1]["event"]["BuildStarted"]["mode"], "parallel");
        assert_eq!(parsed[1]["event"]["BuildStarted"]["is_mem_heavy"], true);
        assert_eq!(parsed[2]["kind"], "snapshot");
        assert_eq!(parsed[2]["snapshot"]["realized"], 4);
        assert_eq!(parsed[2]["snapshot"]["pressure_band"], "green");
        assert_eq!(parsed[2]["snapshot"]["zfs_present"], false);
        assert_eq!(parsed[2]["snapshot"]["zram_used_ratio"], 0.25);
        assert!(parsed[2]["snapshot"].get("defer_reason").is_none());
        assert!(parsed[2]["snapshot"].get("system_psi_cpu_some10").is_none());
        assert!(parsed[2]["snapshot"].get("psi_cpu_some10").is_none());
        assert_eq!(parsed[3]["kind"], "event");
        assert_eq!(parsed[3]["event"]["RunFinished"]["outcome"], "succeeded");
    }

    #[test]
    fn json_ui_emits_enriched_snapshot_fields() {
        let mut ui = JsonUi::with_writer(Vec::new());
        ui.on_snapshot(&UiSnapshot {
            total_nodes: 8,
            realized: 3,
            pressure_band: PressureBand::Yellow,
            defer_reason: Some(DeferReason::HeavyCoScheduleBlocked),
            cores_used: 16,
            core_budget: 24,
            base_core_budget: 28,
            cpu_contention_trim: 4,
            non_build_busy_cores: Some(6.25),
            user_psi_cpu_some10: Some(14.5),
            system_psi_cpu_some10: Some(1.75),
            psi_cpu_some10: Some(3.25),
            timestamp_unix: 1_700_000_123,
            active_builds: vec![ActiveBuildSummary {
                drv_path: DrvPath::from("/nix/store/0123456789abcdef0123456789abcdef-llvm-19.drv"),
                pkg_key: PkgKey::from("llvm"),
                mode: ScheduleMode::Parallel,
                accelerator: Accelerator::None,
                is_mem_heavy: true,
                cores: 16,
                active_cores: Some(24),
                phase: Some("buildPhase".into()),
                elapsed_sec: 90.0,
                remaining_sec: Some(252.0),
                live_commit_bytes: 12 * GIB,
                predicted_peak_bytes: 16 * GIB,
                attempt: 1,
            }],
            ..Default::default()
        });
        ui.finish();

        let text = String::from_utf8(ui.into_inner()).unwrap();
        let line = text.lines().next().unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed["kind"], "snapshot");
        assert_eq!(
            parsed["snapshot"]["defer_reason"],
            "heavy_co_schedule_blocked"
        );
        assert_eq!(parsed["snapshot"]["core_budget"], 24);
        assert_eq!(parsed["snapshot"]["base_core_budget"], 28);
        assert_eq!(parsed["snapshot"]["cpu_contention_trim"], 4);
        assert_eq!(parsed["snapshot"]["non_build_busy_cores"], 6.25);
        assert_eq!(parsed["snapshot"]["user_psi_cpu_some10"], 14.5);
        assert_eq!(parsed["snapshot"]["system_psi_cpu_some10"], 1.75);
        assert_eq!(parsed["snapshot"]["psi_cpu_some10"], 3.25);
        assert_eq!(parsed["snapshot"]["timestamp_unix"], 1_700_000_123);
        assert_eq!(parsed["snapshot"]["active_builds"][0]["active_cores"], 24);
        assert_eq!(
            parsed["snapshot"]["active_builds"][0]["remaining_sec"],
            252.0
        );
    }
}
