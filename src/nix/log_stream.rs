use std::collections::{BTreeMap, HashSet, VecDeque};
use std::time::Instant;

use serde_json::Value;

use crate::types::{DetectedFlags, DrvPath, PhaseSpan, WorkerEvent, unix_now_ms};

pub const ACT_BUILD: u64 = 105;
pub const RES_BUILD_LOG_LINE: u64 = 101;
pub const RES_SET_PHASE: u64 = 104;
pub const LOG_RING_MAX_BYTES: usize = 256 * 1024;

/// Bounded FIFO ring buffer keeping the newest log lines within `max_bytes` (accounting 1 byte
/// of newline/slot overhead per line so empty lines cannot grow the deque without bound).
#[derive(Clone, Debug)]
pub struct LogRingBuffer {
    max_bytes: usize,
    total_bytes: usize,
    lines: VecDeque<String>,
    truncated_lines: usize,
}

impl LogRingBuffer {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1),
            total_bytes: 0,
            lines: VecDeque::new(),
            truncated_lines: 0,
        }
    }

    pub fn push(&mut self, line: String) {
        let max_payload = self.max_bytes.saturating_sub(1);
        let line = if line.len() > max_payload {
            truncate_utf8_tail(&line, max_payload).to_owned()
        } else {
            line
        };

        let incoming = line.len() + 1;
        while self.total_bytes.saturating_add(incoming) > self.max_bytes {
            if let Some(evicted) = self.lines.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(evicted.len() + 1);
                self.truncated_lines += 1;
            } else {
                break;
            }
        }

        self.total_bytes += incoming;
        self.lines.push_back(line);
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    pub fn truncated_lines(&self) -> usize {
        self.truncated_lines
    }

    pub fn lines(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }

    pub fn into_lines(self) -> Vec<String> {
        self.lines.into_iter().collect()
    }
}

impl Default for LogRingBuffer {
    fn default() -> Self {
        Self::new(LOG_RING_MAX_BYTES)
    }
}

fn truncate_utf8_tail(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut start = s.len() - max_bytes;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    &s[start..]
}

#[derive(Clone, Debug, PartialEq)]
pub struct LogStreamSummary {
    pub activity_id: Option<u64>,
    pub phase_durations: BTreeMap<String, f64>,
    pub phase_timeline: Vec<PhaseSpan>,
    pub last_phase: Option<String>,
    pub detected_flags: DetectedFlags,
    pub log_tail: Vec<String>,
    pub truncated_lines: usize,
}

#[derive(Debug)]
struct ActivePhase {
    name: String,
    started_at: Instant,
    start_ms: i64,
}

/// Incremental parser for `nix build --log-format internal-json -v -L` stderr lines.
///
/// Keyed by `actBuild (105)` `activity_id` matching `expected_drv` so unexpected sibling or
/// dependency frames are never mixed into this derivation's phases, flags, or log tail.
#[derive(Debug)]
pub struct LogStreamParser {
    expected_drv: DrvPath,
    started_at: Instant,
    started_unix_ms: i64,
    target_activity_id: Option<u64>,
    foreign_activity_ids: HashSet<u64>,
    stopped: bool,
    current_phase: Option<ActivePhase>,
    phase_durations: BTreeMap<String, f64>,
    phase_timeline: Vec<PhaseSpan>,
    last_phase: Option<String>,
    detected_flags: DetectedFlags,
    ring: LogRingBuffer,
}

impl LogStreamParser {
    pub fn new(expected_drv: DrvPath, started_at: Instant) -> Self {
        Self::with_ring_capacity(expected_drv, started_at, LOG_RING_MAX_BYTES)
    }

    pub fn with_ring_capacity(
        expected_drv: DrvPath,
        started_at: Instant,
        max_ring_bytes: usize,
    ) -> Self {
        Self {
            expected_drv,
            started_at,
            started_unix_ms: unix_now_ms(),
            target_activity_id: None,
            foreign_activity_ids: HashSet::new(),
            stopped: false,
            current_phase: None,
            phase_durations: BTreeMap::new(),
            phase_timeline: Vec::new(),
            last_phase: None,
            detected_flags: DetectedFlags::default(),
            ring: LogRingBuffer::new(max_ring_bytes),
        }
    }

    /// Overrides the Unix epoch ms anchor corresponding to `started_at` (for deterministic tests
    /// or caller-synchronized build start timestamps).
    pub fn with_start_unix_ms(mut self, started_unix_ms: i64) -> Self {
        self.started_unix_ms = started_unix_ms;
        self
    }

    /// Returns the completed ordered phase spans recorded so far.
    pub fn phase_timeline(&self) -> &[PhaseSpan] {
        &self.phase_timeline
    }

    pub fn process_line(&mut self, line: &str) -> Option<WorkerEvent> {
        self.process_line_at(line, Instant::now())
    }

    pub fn process_line_at(&mut self, line: &str, now: Instant) -> Option<WorkerEvent> {
        if let Some(payload) = line.strip_prefix("@nix ")
            && let Ok(frame) = serde_json::from_str::<Value>(payload)
            && frame.is_object()
        {
            return self.handle_nix_frame(&frame, now);
        }

        // Plain or malformed stderr line from `nix` itself: preserve in ring buffer.
        self.ingest_plain_log_line(line, now)
    }

    pub fn finish(self) -> LogStreamSummary {
        self.finish_at(Instant::now())
    }

    pub fn finish_at(mut self, now: Instant) -> LogStreamSummary {
        self.close_current_phase(now);
        LogStreamSummary {
            activity_id: self.target_activity_id,
            phase_durations: self.phase_durations,
            phase_timeline: self.phase_timeline,
            last_phase: self.last_phase,
            detected_flags: self.detected_flags,
            truncated_lines: self.ring.truncated_lines(),
            log_tail: self.ring.into_lines(),
        }
    }

    fn handle_nix_frame(&mut self, frame: &Value, now: Instant) -> Option<WorkerEvent> {
        let action = frame.get("action").and_then(Value::as_str).unwrap_or("");
        let frame_type = frame.get("type").and_then(Value::as_u64);
        let id = frame.get("id").and_then(Value::as_u64);

        match action {
            "start" if frame_type == Some(ACT_BUILD) => {
                if let Some(act_id) = id {
                    if self.frame_matches_expected_drv(frame) {
                        self.target_activity_id = Some(act_id);
                        self.foreign_activity_ids.remove(&act_id);
                        return Some(WorkerEvent::Started {
                            drv_path: self.expected_drv.clone(),
                            activity_id: Some(act_id),
                        });
                    }
                    self.foreign_activity_ids.insert(act_id);
                }
                None
            }
            "stop" => {
                if id.is_some() && id == self.target_activity_id {
                    self.close_current_phase(now);
                    self.stopped = true;
                }
                None
            }
            "result" if frame_type == Some(RES_SET_PHASE) => {
                if self.stopped || !self.is_target_activity(id) {
                    return None;
                }
                let phase = first_string_field(frame)?;
                if phase.is_empty()
                    || self.current_phase.as_ref().map(|cur| cur.name.as_str()) == Some(phase)
                {
                    return None;
                }
                Some(self.transition_phase(phase, now))
            }
            "result" if frame_type == Some(RES_BUILD_LOG_LINE) => {
                if !self.is_target_activity(id) {
                    return None;
                }
                let log_line = first_string_field(frame)?;
                self.ingest_plain_log_line(log_line.trim_end_matches(['\r', '\n']), now)
            }
            "msg" => {
                let msg = frame.get("msg").and_then(Value::as_str)?;
                if self.target_activity_id.is_some() || self.stopped {
                    // Once bound to the target build activity (or after stop), Nix's own `msg`
                    // frames carry daemon/CLI diagnostics rather than builder stdout: preserve
                    // them in `log_tail` without mutating phase timeline or build flags.
                    self.ring.push(msg.to_owned());
                    None
                } else {
                    self.ingest_plain_log_line(msg, now)
                }
            }
            _ => None,
        }
    }

    fn is_target_activity(&self, id: Option<u64>) -> bool {
        match (self.target_activity_id, id) {
            (Some(target), Some(actual)) => target == actual,
            (Some(_), None) => false,
            (None, Some(actual)) => !self.foreign_activity_ids.contains(&actual),
            (None, None) => true,
        }
    }

    fn frame_matches_expected_drv(&self, frame: &Value) -> bool {
        let expected = self.expected_drv.as_str();
        if let Some(fields) = frame.get("fields").and_then(Value::as_array) {
            for field in fields {
                if let Some(s) = field.as_str()
                    && drv_matches_token(s, expected)
                {
                    return true;
                }
            }
        }
        frame
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|text| drv_mentioned_in_text(text, expected))
    }

    fn ingest_plain_log_line(&mut self, line: &str, now: Instant) -> Option<WorkerEvent> {
        let phase_event = if self.stopped {
            None
        } else {
            extract_running_phase(line)
                .filter(|phase| {
                    self.current_phase.as_ref().map(|cur| cur.name.as_str()) != Some(phase)
                })
                .map(|phase| self.transition_phase(phase, now))
        };

        if !self.stopped {
            scan_detected_flags(line, &mut self.detected_flags);
        }
        self.ring.push(line.to_owned());
        phase_event
    }

    fn transition_phase(&mut self, phase: &str, now: Instant) -> WorkerEvent {
        self.close_current_phase(now);
        let phase_owned = phase.to_owned();
        if phase == "profilingPhase" {
            self.detected_flags.pgo = true;
        }
        let elapsed = now.saturating_duration_since(self.started_at);
        let start_offset_ms = elapsed.as_millis().min(i64::MAX as u128) as i64;
        let start_ms = self.started_unix_ms.saturating_add(start_offset_ms);
        self.current_phase = Some(ActivePhase {
            name: phase_owned.clone(),
            started_at: now,
            start_ms,
        });
        self.last_phase = Some(phase_owned.clone());
        let elapsed_sec = elapsed.as_secs_f64();
        WorkerEvent::PhaseChanged {
            drv_path: self.expected_drv.clone(),
            phase: phase_owned,
            elapsed_sec,
        }
    }

    fn close_current_phase(&mut self, now: Instant) {
        if let Some(active) = self.current_phase.take() {
            let delta = now.saturating_duration_since(active.started_at);
            let dur_ms = delta.as_millis().min(u64::MAX as u128) as u64;
            *self
                .phase_durations
                .entry(active.name.clone())
                .or_insert(0.0) += delta.as_secs_f64();
            self.phase_timeline.push(PhaseSpan {
                phase: active.name,
                start_ms: active.start_ms,
                dur_ms,
            });
        }
    }
}

fn first_string_field(frame: &Value) -> Option<&str> {
    frame
        .get("fields")
        .and_then(Value::as_array)?
        .first()?
        .as_str()
}

fn drv_matches_token(candidate: &str, expected_drv: &str) -> bool {
    let Some(rest) = candidate.strip_prefix(expected_drv) else {
        return false;
    };
    rest.is_empty() || rest.starts_with('^') || rest.starts_with('!')
}

fn drv_mentioned_in_text(text: &str, expected_drv: &str) -> bool {
    let mut search = text;
    while let Some(idx) = search.find(expected_drv) {
        let after = &search[idx + expected_drv.len()..];
        let boundary_ok = match after.as_bytes().first() {
            None => true,
            Some(b) => matches!(b, b'\'' | b'"' | b'^' | b'!' | b' ' | b')' | b',' | b':'),
        };
        if boundary_ok {
            return true;
        }
        search = &search[idx + expected_drv.len()..];
    }
    false
}

fn extract_running_phase(line: &str) -> Option<&str> {
    let rest = line.trim().strip_prefix("Running phase:")?.trim();
    let phase = rest.split_whitespace().next()?;
    (!phase.is_empty()).then_some(phase)
}

fn scan_detected_flags(line: &str, flags: &mut DetectedFlags) {
    if !flags.lto && is_lto_line(line) {
        flags.lto = true;
    }

    if !flags.cuda && is_cuda_tool_invocation(line) {
        flags.cuda = true;
    }

    if !flags.rocm && is_rocm_build_marker(line) {
        flags.rocm = true;
    }

    if !flags.pytest_xdist
        && (line.contains("pytest-xdist")
            || line.contains("[gw0]")
            || line.contains("[gw1]")
            || (line.contains("pytest")
                && (line.contains(" -n ") || line.contains("-nauto") || line.contains("xdist"))))
    {
        flags.pytest_xdist = true;
    }

    if !flags.pgo
        && (line.contains("profileserver.py")
            || line.contains("-fprofile-generate")
            || line.contains("-fprofile-use")
            || line.contains("LLVM_PROFILE_FILE"))
    {
        flags.pgo = true;
    }

    if !flags.parallel_make_race
        && (line.contains("jobserver unavailable")
            || contains_ascii_ignore_case(line, "text file busy")
            || (line.contains("cannot open output file") && line.contains("No such file")))
    {
        flags.parallel_make_race = true;
    }
}

fn is_lto_line(line: &str) -> bool {
    if line.contains("lto-wrapper") || contains_ascii_ignore_case(line, "thinlto") {
        return true;
    }
    line.split_whitespace().any(|tok| {
        let t = tok.trim_matches(|c: char| matches!(c, '\'' | '"' | ',' | ';'));
        t == "-flto" || t.starts_with("-flto=") || t == "-Clto" || t.starts_with("-Clto=")
    })
}

/// Requires actual compiler/assembler invocation patterns so configure probes (`checking for nvcc... no`)
/// or test names never misclassify non-CUDA packages.
fn is_cuda_tool_invocation(line: &str) -> bool {
    if line.contains("-gencode arch=compute_")
        || line.contains("--generate-code=arch=compute_")
        || line.contains("Building CUDA object")
        || line.contains("Linking CUDA")
        || line.contains("ptxas info")
        || line.contains("ptxas warning")
        || line.contains("ptxas fatal")
        || line.contains("ptxas error")
    {
        return true;
    }

    let tokens: Vec<&str> = line.split_whitespace().collect();
    for (idx, raw) in tokens.iter().enumerate() {
        let tool = raw
            .trim_matches(|c: char| matches!(c, '\'' | '"' | ';' | '(' | ')'))
            .rsplit('/')
            .next()
            .unwrap_or("");
        let rest = &tokens[idx + 1..];

        if tool == "nvcc"
            && rest.iter().any(|arg| {
                matches!(
                    *arg,
                    "-c" | "-o" | "-ccbin" | "-Xcompiler" | "-Xptxas" | "--compile"
                ) || arg.starts_with("-arch=")
                    || arg.starts_with("-gencode")
                    || arg.starts_with("--gpu-architecture")
                    || arg.ends_with(".cu")
            })
        {
            return true;
        }

        if tool == "ptxas"
            && rest.iter().any(|arg| {
                *arg == "-o"
                    || arg.starts_with("-arch=")
                    || arg.starts_with("--gpu-name")
                    || arg.ends_with(".ptx")
            })
        {
            return true;
        }
    }

    false
}

/// Detects active ROCm/HIP build markers (`hipcc`, `-lrocblas`, `-lhipblas`, `-lamdhip64`,
/// `-lamd_comgr`, `--offload-arch=gfx`, `amdgpu-arch`, `clang -x hip`, and ROCm `/nix/store`
/// derivation names) while ignoring negative configure probes and unpacked source/doc subpaths.
fn is_rocm_build_marker(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    if lower.contains("-notfound")
        || lower.contains("not found")
        || (lower.starts_with("checking ") && (lower.ends_with("... no") || lower.ends_with(" no")))
        || lower.contains("rocm=off")
        || lower.contains("rocm=0")
        || lower.contains("rocm: off")
        || lower.contains("rocm_enabled=0")
        || lower.contains("--disable-rocm")
        || lower.contains("without rocm")
        || lower.contains("hip=off")
        || lower.contains("hip=0")
    {
        return false;
    }

    if lower.contains("--offload-arch=gfx")
        || lower.contains("--amdgpu-target=gfx")
        || lower.contains("--rocm-path")
        || lower.contains("--rocm-device-lib-path")
        || lower.contains("rocm_path=")
        || lower.contains("use_rocm=1")
        || lower.contains("use_rocm=on")
        || lower.contains("with_rocm=1")
        || lower.contains("with_rocm=on")
        || lower.contains("enable_rocm=1")
        || lower.contains("enable_rocm=on")
        || lower.contains("-lrocblas")
        || lower.contains("-lhipblas")
        || lower.contains("-lamdhip64")
        || lower.contains("-lamd_comgr")
        || lower.contains("librocblas")
        || lower.contains("libhipblas")
        || lower.contains("libamd_comgr")
    {
        return true;
    }

    let tokens: Vec<&str> = line.split_whitespace().collect();
    for (idx, raw) in tokens.iter().enumerate() {
        let cleaned = raw.trim_matches(|c: char| matches!(c, '\'' | '"' | ';' | '(' | ')' | ','));
        let cleaned_lower = cleaned.to_ascii_lowercase();
        let tool = cleaned_lower.rsplit('/').next().unwrap_or("");
        let rest = &tokens[idx + 1..];

        if tool == "hipcc"
            && (cleaned_lower.contains('/')
                || rest.iter().any(|arg| {
                    arg.starts_with('-')
                        || arg.ends_with(".hip")
                        || arg.ends_with(".cpp")
                        || arg.ends_with(".cc")
                        || arg.ends_with(".cu")
                        || arg.ends_with(".c")
                }))
        {
            return true;
        }

        if tool == "amdgpu-arch" {
            return true;
        }

        if (tool == "clang" || tool == "clang++")
            && rest
                .windows(2)
                .any(|w| w[0] == "-x" && w[1].eq_ignore_ascii_case("hip"))
        {
            return true;
        }

        if let Some(drv_name) = extract_nix_store_drv_name(&cleaned_lower)
            && is_rocm_store_drv_name(drv_name)
        {
            return true;
        }

        if cleaned_lower.starts_with("/opt/rocm/")
            || cleaned_lower
                .strip_prefix("-i")
                .or_else(|| cleaned_lower.strip_prefix("-l"))
                .is_some_and(|p| p.starts_with("/opt/rocm/"))
        {
            return true;
        }
    }

    false
}

/// Extracts `<drv-name>` from `(/nix/store/<32-char-hash>-<drv-name>)(/...)?` (including
/// compiler flag prefixes like `-I/nix/store/...`, `-L/nix/store/...`, or `--flag=/nix/store/...`)
/// so unpacked source/doc subpaths never trigger false matches.
fn extract_nix_store_drv_name(token_lower: &str) -> Option<&str> {
    let store_path = token_lower
        .strip_prefix("/nix/store/")
        .or_else(|| token_lower.strip_prefix("-i/nix/store/"))
        .or_else(|| token_lower.strip_prefix("-l/nix/store/"))
        .or_else(|| token_lower.split_once("=/nix/store/").map(|(_, rest)| rest))
        .or_else(|| token_lower.split_once(",/nix/store/").map(|(_, rest)| rest))?;
    let store_entry = store_path.split('/').next()?;
    let (hash, drv_name) = store_entry.split_once('-')?;
    (hash.len() == 32 && !drv_name.is_empty()).then_some(drv_name)
}

fn is_rocm_store_drv_name(drv_name: &str) -> bool {
    drv_name == "rocm"
        || drv_name.starts_with("rocm-")
        || drv_name == "rocblas"
        || drv_name.starts_with("rocblas-")
        || drv_name == "hipblas"
        || drv_name.starts_with("hipblas-")
        || drv_name == "hipcc"
        || drv_name.starts_with("hipcc-")
        || drv_name == "comgr"
        || drv_name.starts_with("comgr-")
        || drv_name == "amd-comgr"
        || drv_name.starts_with("amd-comgr-")
        || drv_name == "miopen"
        || drv_name.starts_with("miopen-")
        || drv_name == "clr"
        || drv_name.starts_with("clr-")
}

fn contains_ascii_ignore_case(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || n.len() > h.len() {
        return false;
    }
    h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn routes_by_activity_id_and_filters_sibling_frames() {
        let target_drv = DrvPath::from(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-firefox-unwrapped-135.0.drv",
        );
        let t0 = Instant::now();
        let mut parser = LogStreamParser::new(target_drv.clone(), t0);

        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"start","fields":["/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-dep-1.0.drv"],"id":10,"text":"building '/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-dep-1.0.drv'","type":105}"#,
                    t0 + Duration::from_secs(1),
                )
                .is_none()
        );
        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["configurePhase"],"id":10,"type":104}"#,
                    t0 + Duration::from_secs(2),
                )
                .is_none()
        );
        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["nvcc -c sibling.cu"],"id":10,"type":101}"#,
                    t0 + Duration::from_secs(2),
                )
                .is_none()
        );

        let started = parser.process_line_at(
            r#"@nix {"action":"start","fields":["/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-firefox-unwrapped-135.0.drv","",1,1],"id":42,"text":"building '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-firefox-unwrapped-135.0.drv'","type":105}"#,
            t0 + Duration::from_secs(3),
        );
        assert_eq!(
            started,
            Some(WorkerEvent::Started {
                drv_path: target_drv.clone(),
                activity_id: Some(42),
            })
        );

        let p1 = parser.process_line_at(
            r#"@nix {"action":"result","fields":["unpackPhase"],"id":42,"type":104}"#,
            t0 + Duration::from_secs(4),
        );
        assert_eq!(
            p1,
            Some(WorkerEvent::PhaseChanged {
                drv_path: target_drv.clone(),
                phase: "unpackPhase".into(),
                elapsed_sec: 4.0,
            })
        );

        let p2 = parser.process_line_at(
            r#"@nix {"action":"result","fields":["buildPhase"],"id":42,"type":104}"#,
            t0 + Duration::from_secs(9),
        );
        assert_eq!(
            p2,
            Some(WorkerEvent::PhaseChanged {
                drv_path: target_drv.clone(),
                phase: "buildPhase".into(),
                elapsed_sec: 9.0,
            })
        );

        // Duplicate "Running phase: buildPhase" log line emits no event and records the line in ring.
        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["Running phase: buildPhase"],"id":42,"type":101}"#,
                    t0 + Duration::from_secs(10),
                )
                .is_none()
        );

        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["clang++ -flto=thin -fuse-ld=lld libxul.so"],"id":42,"type":101}"#,
                    t0 + Duration::from_secs(12),
                )
                .is_none()
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["profilingPhase"],"id":42,"type":104}"#,
            t0 + Duration::from_secs(21),
        );
        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["checkPhase"],"id":10,"type":104}"#,
                    t0 + Duration::from_secs(22),
                )
                .is_none()
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"stop","id":42}"#,
            t0 + Duration::from_secs(30),
        );

        let summary = parser.finish_at(t0 + Duration::from_secs(31));
        assert_eq!(summary.activity_id, Some(42));
        assert_eq!(summary.last_phase.as_deref(), Some("profilingPhase"));
        assert!((summary.phase_durations["unpackPhase"] - 5.0).abs() < 1e-6);
        assert!((summary.phase_durations["buildPhase"] - 12.0).abs() < 1e-6);
        assert!((summary.phase_durations["profilingPhase"] - 9.0).abs() < 1e-6);
        assert!(summary.detected_flags.lto);
        assert!(summary.detected_flags.pgo);
        assert!(!summary.detected_flags.cuda);
        assert_eq!(summary.log_tail.len(), 2);
    }

    #[test]
    fn tightened_flag_heuristics_ignore_noisy_configure_and_bare_lld_lines() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-llvm.drv");
        let t0 = Instant::now();
        let mut parser = LogStreamParser::new(drv, t0);

        for noisy in [
            "checking for nvcc... no",
            "CMAKE_CUDA_COMPILER-NOTFOUND (nvcc)",
            "tests/test_ptxas_parser.py PASSED",
            "clang++ -fuse-ld=lld ld.lld -o clang main.o",
            "checking for hipcc... no",
            "checking for amdgpu-arch... not found",
            "CMAKE_HIP_COMPILER-NOTFOUND (hipcc)",
            "clang++ -DUSE_ROCM=OFF -DUSE_CUDA=OFF -c main.cpp",
            "tests/test_rocm_stub.py PASSED",
            "/nix/store/0123456789abcdef0123456789abcdef-llvm-src/cmake/rocm.cmake",
            "applying patches/rocm-fix.patch",
            "docs/rocm-guide.rst",
            "compiling src/rocblas_stub.cpp",
            "applying patches/comgr-workaround.patch",
            "/nix/store/0123456789abcdef0123456789abcdef-dotnet-coreclr-9.0/lib/libcoreclr.so",
        ] {
            assert!(parser.process_line_at(noisy, t0).is_none());
        }

        let summary = parser.finish_at(t0);
        assert!(!summary.detected_flags.cuda);
        assert!(!summary.detected_flags.rocm);
        assert!(!summary.detected_flags.lto);
    }

    #[test]
    fn detects_rocm_build_markers_without_affecting_cuda() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-torch-rocm.drv");
        let t0 = Instant::now();

        for marker_line in [
            "/nix/store/0123456789abcdef0123456789abcdef-clr-6.3.2/bin/hipcc --offload-arch=gfx1100 -c gemm.hip -o gemm.o",
            "hipcc -c kernel.cpp -o kernel.o",
            "ld.lld -lrocblas -o libgemm.so",
            "Linking CXX shared library libhipblas.so",
            "ld.lld -lamdhip64 -lamd_comgr -o libhip.so",
            "/nix/store/0123456789abcdef0123456789abcdef-rocm-llvm-6.3.2/bin/amdgpu-arch",
            "clang++ --rocm-path=/nix/store/0123456789abcdef0123456789abcdef-rocm-merged -x hip foo.cpp",
            "-I/nix/store/0123456789abcdef0123456789abcdef-rocm-comgr-6.3.2/include",
        ] {
            let mut parser = LogStreamParser::new(drv.clone(), t0);
            let _ = parser.process_line_at(marker_line, t0);
            let summary = parser.finish_at(t0);
            assert!(
                summary.detected_flags.rocm,
                "expected rocm=true for {marker_line:?}"
            );
            assert!(!summary.detected_flags.cuda);
        }
    }

    #[test]
    fn fallback_running_phase_and_non_json_stderr_tolerance() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-torch.drv");
        let t0 = Instant::now();
        let mut parser = LogStreamParser::new(drv, t0);

        assert!(
            parser
                .process_line_at("warning: dirty git tree", t0 + Duration::from_secs(1))
                .is_none()
        );
        assert!(
            parser
                .process_line_at("@nix {not valid json", t0 + Duration::from_secs(2))
                .is_none()
        );

        let phase_fallback =
            parser.process_line_at("Running phase: checkPhase", t0 + Duration::from_secs(3));
        assert!(matches!(
            phase_fallback,
            Some(WorkerEvent::PhaseChanged { ref phase, .. }) if phase == "checkPhase"
        ));

        let _ = parser.process_line_at(
            "/nix/store/aaa-cuda_nvcc/bin/nvcc -gencode arch=compute_86,code=sm_86 -c gemm.cu",
            t0 + Duration::from_secs(5),
        );
        let _ = parser.process_line_at("pytest -n auto [gw0]", t0 + Duration::from_secs(5));
        let _ = parser.process_line_at(
            r#"@nix {"action":"msg","level":0,"msg":"error: builder failed"}"#,
            t0 + Duration::from_secs(6),
        );

        let summary = parser.finish_at(t0 + Duration::from_secs(8));
        assert_eq!(summary.last_phase.as_deref(), Some("checkPhase"));
        assert!((summary.phase_durations["checkPhase"] - 5.0).abs() < 1e-6);
        assert!(summary.detected_flags.cuda);
        assert!(summary.detected_flags.pytest_xdist);
        assert!(
            summary
                .log_tail
                .iter()
                .any(|l| l == "warning: dirty git tree")
        );
        assert!(summary.log_tail.iter().any(|l| l == "@nix {not valid json"));
        assert!(
            summary
                .log_tail
                .iter()
                .any(|l| l == "error: builder failed")
        );
    }

    #[test]
    fn tracks_ordered_phase_timeline_cuda_cmake_markers_make_race_and_post_stop_guards() {
        let drv = DrvPath::from("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-onnxruntime.drv");
        let t0 = Instant::now();
        let epoch_ms = 1_750_000_000_000i64;
        let mut parser = LogStreamParser::new(drv.clone(), t0).with_start_unix_ms(epoch_ms);

        let _ = parser.process_line_at(
            r#"@nix {"action":"start","fields":["/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-onnxruntime.drv"],"id":7,"type":105}"#,
            t0 + Duration::from_millis(100),
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["unpackPhase"],"id":7,"type":104}"#,
            t0 + Duration::from_millis(200),
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["buildPhase"],"id":7,"type":104}"#,
            t0 + Duration::from_millis(1_200),
        );
        // CMake/Ninja non-verbose CUDA compilation & linking markers must set `cuda = true`.
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["[ 23%] Building CUDA object CMakeFiles/ort.dir/gemm.cu.o"],"id":7,"type":101}"#,
            t0 + Duration::from_millis(2_000),
        );
        // Generic deterministic Makefile `No rule to make target` must NOT set `parallel_make_race`.
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["make[2]: *** No rule to make target 'missing.c', needed by 'all'.  Stop."],"id":7,"type":101}"#,
            t0 + Duration::from_millis(2_500),
        );
        // Nix `msg` frame after target activity is bound must NOT flip flags or inject phases,
        // while still being preserved in `log_tail`.
        let _ = parser.process_line_at(
            r#"@nix {"action":"msg","level":0,"msg":"Running phase: bogusMsgPhase\nText file busy"}"#,
            t0 + Duration::from_millis(3_000),
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"result","fields":["fixupPhase"],"id":7,"type":104}"#,
            t0 + Duration::from_millis(4_200),
        );
        let _ = parser.process_line_at(
            r#"@nix {"action":"stop","id":7}"#,
            t0 + Duration::from_millis(5_000),
        );
        // Post-stop phase line must NOT open a bogus phase or corrupt timeline.
        assert!(
            parser
                .process_line_at(
                    "Running phase: postStopBogusPhase",
                    t0 + Duration::from_millis(5_500),
                )
                .is_none()
        );

        let summary = parser.finish_at(t0 + Duration::from_millis(6_000));
        assert!(summary.detected_flags.cuda);
        assert!(!summary.detected_flags.parallel_make_race);
        assert_eq!(summary.last_phase.as_deref(), Some("fixupPhase"));
        assert_eq!(
            summary.phase_timeline,
            vec![
                PhaseSpan {
                    phase: "unpackPhase".into(),
                    start_ms: epoch_ms + 200,
                    dur_ms: 1_000,
                },
                PhaseSpan {
                    phase: "buildPhase".into(),
                    start_ms: epoch_ms + 1_200,
                    dur_ms: 3_000,
                },
                PhaseSpan {
                    phase: "fixupPhase".into(),
                    start_ms: epoch_ms + 4_200,
                    dur_ms: 800,
                },
            ]
        );
        assert!(summary.log_tail.iter().any(|l| l.contains("bogusMsgPhase")));

        // Separate check for `Linking CUDA` and genuine `Text file busy` / `cannot open output file`.
        let mut link_parser = LogStreamParser::new(drv, t0);
        let _ = link_parser.process_line_at(
            "[ 99%] Linking CUDA shared library libfoo.so",
            t0 + Duration::from_secs(1),
        );
        let _ = link_parser.process_line_at(
            "gcc: fatal error: cannot open output file obj/foo.o: No such file or directory",
            t0 + Duration::from_secs(2),
        );
        let link_summary = link_parser.finish_at(t0 + Duration::from_secs(3));
        assert!(link_summary.detected_flags.cuda);
        assert!(link_summary.detected_flags.parallel_make_race);
    }

    #[test]
    fn res_set_phase_deduplicates_when_running_phase_log_line_arrives_first() {
        let drv = DrvPath::from("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-demo-1.0.drv");
        let t0 = Instant::now();
        let epoch_ms = 1_760_000_000_000i64;
        let mut parser = LogStreamParser::new(drv, t0).with_start_unix_ms(epoch_ms);

        let _ = parser.process_line_at(
            r#"@nix {"action":"start","fields":["/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-demo-1.0.drv"],"id":9,"type":105}"#,
            t0 + Duration::from_millis(10),
        );

        // Real Nix 2.36 stdenv emits `Running phase: buildPhase` on RES_BUILD_LOG_LINE first,
        // followed <1ms later by RES_SET_PHASE("buildPhase").
        let ev1 = parser.process_line_at(
            r#"@nix {"action":"result","fields":["Running phase: buildPhase"],"id":9,"type":101}"#,
            t0 + Duration::from_millis(100),
        );
        assert!(matches!(
            ev1,
            Some(WorkerEvent::PhaseChanged { ref phase, .. }) if phase == "buildPhase"
        ));

        let ev2 = parser.process_line_at(
            r#"@nix {"action":"result","fields":["buildPhase"],"id":9,"type":104}"#,
            t0 + Duration::from_millis(101),
        );
        assert!(
            ev2.is_none(),
            "RES_SET_PHASE matching current phase must not emit a duplicate event"
        );

        let ev3 = parser.process_line_at(
            r#"@nix {"action":"result","fields":["Running phase: fixupPhase"],"id":9,"type":101}"#,
            t0 + Duration::from_millis(1_100),
        );
        assert!(matches!(
            ev3,
            Some(WorkerEvent::PhaseChanged { ref phase, .. }) if phase == "fixupPhase"
        ));
        assert!(
            parser
                .process_line_at(
                    r#"@nix {"action":"result","fields":["fixupPhase"],"id":9,"type":104}"#,
                    t0 + Duration::from_millis(1_101),
                )
                .is_none()
        );

        let _ = parser.process_line_at(
            r#"@nix {"action":"stop","id":9}"#,
            t0 + Duration::from_millis(1_600),
        );
        let summary = parser.finish_at(t0 + Duration::from_millis(1_600));
        assert_eq!(
            summary.phase_timeline,
            vec![
                PhaseSpan {
                    phase: "buildPhase".into(),
                    start_ms: epoch_ms + 100,
                    dur_ms: 1_000,
                },
                PhaseSpan {
                    phase: "fixupPhase".into(),
                    start_ms: epoch_ms + 1_100,
                    dur_ms: 500,
                },
            ]
        );
    }

    #[test]
    fn ring_buffer_bounds_normal_giant_and_empty_lines_to_256kib() {
        let mut ring = LogRingBuffer::default();
        let line_payload = "x".repeat(1024);
        for i in 0..400 {
            ring.push(format!("{i:04}:{line_payload}"));
        }

        assert!(ring.total_bytes() <= LOG_RING_MAX_BYTES);
        assert!(ring.truncated_lines() > 100);
        let lines = ring.lines();
        assert!(lines.last().unwrap().starts_with("0399:"));
        assert!(!lines.first().unwrap().starts_with("0000:"));

        // Empty lines must also consume slot budget so millions of blank lines stay bounded.
        let mut empty_ring = LogRingBuffer::new(1024);
        for _ in 0..10_000 {
            empty_ring.push(String::new());
        }
        assert!(empty_ring.total_bytes() <= 1024);
        assert!(empty_ring.lines().len() <= 1024);
        assert!(empty_ring.truncated_lines() >= 8_976);

        // Single giant line > 256 KiB must truncate on a UTF-8 boundary.
        let giant = format!("{}é{}", "a".repeat(LOG_RING_MAX_BYTES), "TAIL");
        ring.push(giant);
        assert!(ring.total_bytes() <= LOG_RING_MAX_BYTES);
        let final_lines = ring.into_lines();
        assert_eq!(final_lines.len(), 1);
        assert!(final_lines[0].ends_with("TAIL"));
    }
}
