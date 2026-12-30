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
        Accelerator, DrvPath, ModeSource, PkgKey, PressureBand, RunOutcome, ScheduleMode,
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
        assert_eq!(parsed[3]["kind"], "event");
        assert_eq!(parsed[3]["event"]["RunFinished"]["outcome"], "succeeded");
    }
}
