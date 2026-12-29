use std::future::Future;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::types::BuildCancel;

pub const DEFAULT_GRACE_PERIOD: Duration = Duration::from_secs(5);
pub const MAX_STDERR_LINE_BYTES: usize = 64 * 1024;

const STDERR_CHANNEL_CAPACITY: usize = 256;
const MAX_STDOUT_BYTES: usize = 16 * 1024 * 1024;
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
const PGID_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TerminationKind {
    Exited,
    GracefulCancel,
    ForceCancel,
}

#[derive(Debug)]
pub struct ChildRunResult {
    pub status: ExitStatus,
    pub exit_code: i32,
    pub stdout: String,
    pub termination: TerminationKind,
    pub escalated_to_sigkill: bool,
}

/// Sends `signal` to every process in Unix process group `pgid`.
/// Returns `Ok(true)` if delivered, `Ok(false)` if the process group no longer exists (`ESRCH`).
pub fn kill_process_group(pgid: u32, signal: libc::c_int) -> std::io::Result<bool> {
    let pgrp = libc::pid_t::try_from(pgid).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("pgid {pgid} out of pid_t range"),
        )
    })?;
    if pgrp <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to signal non-positive process group",
        ));
    }

    // SAFETY: `pgrp` was verified `> 0` above, targeting only that process group without
    // touching Rust memory.
    let rc = unsafe { libc::killpg(pgrp, signal) };
    if rc == 0 {
        Ok(true)
    } else {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            Ok(false)
        } else {
            Err(err)
        }
    }
}

pub fn exit_code_from_status(status: ExitStatus) -> i32 {
    status
        .code()
        .unwrap_or_else(|| status.signal().map_or(1, |sig| 128 + sig))
}

/// Ensures an aborted async future never leaks a spawned process group or its pipe reader tasks.
struct ProcessGroupGuard {
    pgid: Option<u32>,
    pipe_tasks: Vec<AbortHandle>,
}

impl ProcessGroupGuard {
    fn new(pgid: Option<u32>) -> Self {
        Self {
            pgid,
            pipe_tasks: Vec::new(),
        }
    }

    fn track_task(&mut self, handle: AbortHandle) {
        self.pipe_tasks.push(handle);
    }

    fn disarm_pgid(&mut self) {
        self.pgid = None;
    }

    fn disarm_tasks(&mut self) {
        self.pipe_tasks.clear();
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        for handle in self.pipe_tasks.drain(..) {
            handle.abort();
        }
        if let Some(pgid) = self.pgid {
            let _ = kill_process_group(pgid, libc::SIGKILL);
        }
    }
}

/// Spawns `cmd` in its own process group (`process_group(0)`), streams bounded stderr lines
/// through `on_stderr_line`, drains stdout safely without causing `SIGPIPE`, and tears down the
/// entire process group on cancellation (`SIGTERM` -> `grace_period` -> `SIGKILL` for `graceful`,
/// immediate `SIGKILL` for `force`).
pub async fn run_piped_command<F, Fut>(
    cmd: &mut Command,
    cancel: BuildCancel,
    grace_period: Duration,
    mut on_stderr_line: F,
) -> Result<ChildRunResult>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = ()>,
{
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(false);

    let mut child = cmd.spawn().context("failed to spawn supervised child")?;
    let pgid = child.id();
    let mut guard = ProcessGroupGuard::new(pgid);

    let stdout_pipe = child
        .stdout
        .take()
        .context("supervised child missing piped stdout")?;
    let stderr_pipe = child
        .stderr
        .take()
        .context("supervised child missing piped stderr")?;

    // Drain excess bytes beyond `MAX_STDOUT_BYTES` instead of closing the pipe early, which would
    // hit a chatty child with `SIGPIPE`.
    let mut stdout_task = tokio::spawn(async move {
        let mut pipe = stdout_pipe;
        let mut captured = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            match pipe.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let remaining = MAX_STDOUT_BYTES.saturating_sub(captured.len());
                    if remaining > 0 {
                        captured.extend_from_slice(&chunk[..n.min(remaining)]);
                    }
                }
            }
        }
        String::from_utf8_lossy(&captured).into_owned()
    });
    guard.track_task(stdout_task.abort_handle());

    let (stderr_tx, mut stderr_rx) = mpsc::channel::<String>(STDERR_CHANNEL_CAPACITY);
    let stderr_task = tokio::spawn(async move {
        stream_bounded_lines(stderr_pipe, MAX_STDERR_LINE_BYTES, stderr_tx).await;
    });
    guard.track_task(stderr_task.abort_handle());

    let mut stderr_open = true;
    let mut termination = TerminationKind::Exited;
    let mut escalated_to_sigkill = false;
    let mut grace_deadline: Option<Instant> = None;

    let wait_fut = child.wait();
    tokio::pin!(wait_fut);

    let status = loop {
        enum PhaseEvent {
            Exited(std::io::Result<ExitStatus>),
            Stderr(Option<String>),
            Graceful,
            Force,
        }

        let event = tokio::select! {
            biased;
            _ = cancel.force.cancelled() => PhaseEvent::Force,
            _ = cancel.graceful.cancelled() => PhaseEvent::Graceful,
            res = &mut wait_fut => PhaseEvent::Exited(res),
            maybe_line = stderr_rx.recv(), if stderr_open => PhaseEvent::Stderr(maybe_line),
        };

        match event {
            PhaseEvent::Exited(res) => break res.context("failed waiting for child process")?,
            PhaseEvent::Stderr(Some(line)) => {
                if !deliver_stderr_line(line, &cancel.force, &mut on_stderr_line).await {
                    termination = TerminationKind::ForceCancel;
                    escalated_to_sigkill = true;
                    if let Some(pgid) = pgid {
                        let _ = kill_process_group(pgid, libc::SIGKILL);
                    }
                    break wait_fut
                        .await
                        .context("failed waiting for force-killed child process")?;
                }
            }
            PhaseEvent::Stderr(None) => stderr_open = false,
            PhaseEvent::Force => {
                termination = TerminationKind::ForceCancel;
                escalated_to_sigkill = true;
                if let Some(pgid) = pgid {
                    let _ = kill_process_group(pgid, libc::SIGKILL);
                }
                break wait_fut
                    .await
                    .context("failed waiting for force-killed child process")?;
            }
            PhaseEvent::Graceful => {
                termination = TerminationKind::GracefulCancel;
                if let Some(pgid) = pgid {
                    let _ = kill_process_group(pgid, libc::SIGTERM);
                }
                let deadline = Instant::now() + grace_period;
                grace_deadline = Some(deadline);
                let (exit_status, escalated) = wait_grace_period(
                    pgid,
                    deadline,
                    &cancel,
                    &mut wait_fut,
                    &mut stderr_rx,
                    &mut stderr_open,
                    &mut on_stderr_line,
                )
                .await?;
                if cancel.force.is_cancelled() {
                    termination = TerminationKind::ForceCancel;
                }
                escalated_to_sigkill = escalated;
                break exit_status;
            }
        }
    };

    // On cancellation, ensure no grandchildren survive in the process group even if the direct
    // child exited quickly after SIGTERM while leaving background children running.
    if termination != TerminationKind::Exited
        && let Some(pgid) = pgid
        && kill_process_group(pgid, 0).unwrap_or(false)
    {
        if termination == TerminationKind::ForceCancel || escalated_to_sigkill {
            let _ = kill_process_group(pgid, libc::SIGKILL);
        } else {
            let remaining_deadline =
                grace_deadline.unwrap_or_else(|| Instant::now() + grace_period);
            while kill_process_group(pgid, 0).unwrap_or(false) {
                if cancel.force.is_cancelled() || Instant::now() >= remaining_deadline {
                    let _ = kill_process_group(pgid, libc::SIGKILL);
                    escalated_to_sigkill = true;
                    break;
                }
                tokio::time::sleep(PGID_POLL_INTERVAL).await;
            }
        }
    }

    // Child and process group are reaped; keep `pipe_tasks` armed until after pipe draining so
    // aborting this future during `PIPE_DRAIN_TIMEOUT` never leaks the reader tasks.
    guard.disarm_pgid();

    // Drain any buffered stderr lines emitted right before exit, skipped on force cancel so
    // double-SIGINT never stalls behind downstream consumer backpressure.
    if stderr_open && termination != TerminationKind::ForceCancel {
        let _ = tokio::time::timeout(PIPE_DRAIN_TIMEOUT, async {
            while let Some(line) = stderr_rx.recv().await {
                if !deliver_stderr_line(line, &cancel.force, &mut on_stderr_line).await {
                    break;
                }
            }
        })
        .await;
    }
    stderr_task.abort();

    let stdout = if termination == TerminationKind::ForceCancel {
        stdout_task.abort();
        String::new()
    } else {
        match tokio::time::timeout(PIPE_DRAIN_TIMEOUT, &mut stdout_task).await {
            Ok(Ok(text)) => text,
            _ => {
                stdout_task.abort();
                String::new()
            }
        }
    };

    guard.disarm_tasks();

    Ok(ChildRunResult {
        exit_code: exit_code_from_status(status),
        status,
        stdout,
        termination,
        escalated_to_sigkill,
    })
}

async fn deliver_stderr_line<F, Fut>(
    line: String,
    force: &CancellationToken,
    on_stderr_line: &mut F,
) -> bool
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = ()>,
{
    tokio::select! {
        biased;
        _ = force.cancelled() => false,
        _ = on_stderr_line(line) => true,
    }
}

/// Reads lines split on `\n` or `\r` (collapsing `\r\n`) while enforcing `max_line_bytes` so
/// carriage-return progress bars or megabyte single-line compiler dumps never exhaust RAM.
async fn stream_bounded_lines<R>(reader: R, max_line_bytes: usize, tx: mpsc::Sender<String>)
where
    R: tokio::io::AsyncRead + Unpin,
{
    let cap = max_line_bytes.max(1);
    let mut buf_reader = BufReader::new(reader);
    let mut line_buf = Vec::new();
    let mut skip_next_lf = false;

    loop {
        let available = match buf_reader.fill_buf().await {
            Ok([]) => break,
            Ok(slice) => slice,
            Err(_) => break,
        };

        let consumed;
        let mut flush = false;

        if skip_next_lf && available.first() == Some(&b'\n') {
            consumed = 1;
            skip_next_lf = false;
        } else {
            skip_next_lf = false;
            let room = cap.saturating_sub(line_buf.len());
            let scan_len = available.len().min(room);

            if let Some(delim_idx) = available[..scan_len]
                .iter()
                .position(|&b| b == b'\n' || b == b'\r')
            {
                line_buf.extend_from_slice(&available[..delim_idx]);
                if available[delim_idx] == b'\r' {
                    skip_next_lf = true;
                }
                consumed = delim_idx + 1;
                flush = true;
            } else {
                line_buf.extend_from_slice(&available[..scan_len]);
                consumed = scan_len;
                if line_buf.len() >= cap {
                    flush = true;
                }
            }
        }

        buf_reader.consume(consumed);

        if flush {
            let line = String::from_utf8_lossy(&line_buf).into_owned();
            line_buf.clear();
            if tx.send(line).await.is_err() {
                return;
            }
        }
    }

    if !line_buf.is_empty() {
        let line = String::from_utf8_lossy(&line_buf).into_owned();
        let _ = tx.send(line).await;
    }
}

async fn wait_grace_period<W, F, Fut>(
    pgid: Option<u32>,
    deadline: Instant,
    cancel: &BuildCancel,
    wait_fut: &mut std::pin::Pin<&mut W>,
    stderr_rx: &mut mpsc::Receiver<String>,
    stderr_open: &mut bool,
    on_stderr_line: &mut F,
) -> Result<(ExitStatus, bool)>
where
    W: Future<Output = std::io::Result<ExitStatus>>,
    F: FnMut(String) -> Fut,
    Fut: Future<Output = ()>,
{
    let grace_sleep = sleep_until(deadline);
    tokio::pin!(grace_sleep);

    loop {
        enum GraceEvent {
            Exited(std::io::Result<ExitStatus>),
            Stderr(Option<String>),
            Force,
            Timeout,
        }

        let event = tokio::select! {
            biased;
            _ = cancel.force.cancelled() => GraceEvent::Force,
            res = wait_fut.as_mut() => GraceEvent::Exited(res),
            _ = &mut grace_sleep => GraceEvent::Timeout,
            maybe_line = stderr_rx.recv(), if *stderr_open => GraceEvent::Stderr(maybe_line),
        };

        match event {
            GraceEvent::Exited(res) => {
                return Ok((res.context("failed waiting for child during grace")?, false));
            }
            GraceEvent::Stderr(Some(line)) => {
                if !deliver_stderr_line(line, &cancel.force, on_stderr_line).await {
                    if let Some(pgid) = pgid {
                        let _ = kill_process_group(pgid, libc::SIGKILL);
                    }
                    let status = wait_fut
                        .as_mut()
                        .await
                        .context("failed waiting for force-killed child during grace")?;
                    return Ok((status, true));
                }
            }
            GraceEvent::Stderr(None) => *stderr_open = false,
            GraceEvent::Force => {
                if let Some(pgid) = pgid {
                    let _ = kill_process_group(pgid, libc::SIGKILL);
                }
                let status = wait_fut
                    .as_mut()
                    .await
                    .context("failed waiting for force-killed child during grace")?;
                return Ok((status, true));
            }
            GraceEvent::Timeout => {
                if let Some(pgid) = pgid {
                    let _ = kill_process_group(pgid, libc::SIGKILL);
                }
                let status = wait_until_exit_draining(
                    wait_fut,
                    stderr_rx,
                    stderr_open,
                    &cancel.force,
                    on_stderr_line,
                )
                .await?;
                return Ok((status, true));
            }
        }
    }
}

async fn wait_until_exit_draining<W, F, Fut>(
    wait_fut: &mut std::pin::Pin<&mut W>,
    stderr_rx: &mut mpsc::Receiver<String>,
    stderr_open: &mut bool,
    force: &CancellationToken,
    on_stderr_line: &mut F,
) -> Result<ExitStatus>
where
    W: Future<Output = std::io::Result<ExitStatus>>,
    F: FnMut(String) -> Fut,
    Fut: Future<Output = ()>,
{
    loop {
        tokio::select! {
            biased;
            res = wait_fut.as_mut() => {
                return res.context("failed waiting for killed child process");
            }
            maybe_line = stderr_rx.recv(), if *stderr_open && !force.is_cancelled() => match maybe_line {
                Some(line) => {
                    let _ = deliver_stderr_line(line, force, on_stderr_line).await;
                }
                None => *stderr_open = false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn streams_stderr_and_captures_stdout() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf 'out-line\\n'; printf 'err-1\\r\\nerr-2\\rerr-3\\n' >&2; exit 0",
        ]);

        let mut lines = Vec::new();
        let res = run_piped_command(&mut cmd, BuildCancel::new(), DEFAULT_GRACE_PERIOD, |l| {
            lines.push(l);
            std::future::ready(())
        })
        .await
        .unwrap();

        assert_eq!(res.exit_code, 0);
        assert_eq!(res.termination, TerminationKind::Exited);
        assert!(!res.escalated_to_sigkill);
        assert_eq!(res.stdout, "out-line\n");
        assert_eq!(lines, vec!["err-1", "err-2", "err-3"]);
    }

    #[tokio::test]
    async fn caps_oversized_stderr_lines_without_unbounded_buffering() {
        let payload = format!("{}\n", "z".repeat(MAX_STDERR_LINE_BYTES * 2 + 17));
        let (tx, mut rx) = mpsc::channel(16);
        stream_bounded_lines(payload.as_bytes(), MAX_STDERR_LINE_BYTES, tx).await;

        let mut chunks = Vec::new();
        while let Some(line) = rx.recv().await {
            assert!(line.len() <= MAX_STDERR_LINE_BYTES);
            chunks.push(line);
        }
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), MAX_STDERR_LINE_BYTES);
        assert_eq!(chunks[1].len(), MAX_STDERR_LINE_BYTES);
        assert_eq!(chunks[2].len(), 17);
    }

    #[tokio::test]
    async fn graceful_cancel_escalates_to_sigkill_and_reaps_grandchild() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pid_file = tmp.path().join("grandchild.pid");

        let script = format!(
            "trap '' TERM; sleep 60 & echo $! > '{}'; printf 'ready\\n' >&2; wait",
            pid_file.display()
        );
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", &script]);

        let cancel = BuildCancel::new();
        let cancel_trigger = cancel.clone();

        let res = run_piped_command(&mut cmd, cancel, Duration::from_millis(150), move |line| {
            if line == "ready" {
                cancel_trigger.graceful.cancel();
            }
            std::future::ready(())
        })
        .await
        .unwrap();

        assert_eq!(res.termination, TerminationKind::GracefulCancel);
        assert!(res.escalated_to_sigkill);
        assert_eq!(res.exit_code, 128 + libc::SIGKILL);

        let gc_pid: i32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(gc_pid > 0);
        let mut alive = true;
        for _ in 0..20 {
            // SAFETY: `gc_pid` was verified `> 0` above; signal `0` only probes process existence
            // without delivering a signal or touching Rust memory.
            let rc = unsafe { libc::kill(gc_pid, 0) };
            if rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                alive = false;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(!alive, "grandchild pid {gc_pid} survived SIGKILL teardown");
    }

    #[tokio::test]
    async fn force_cancel_preempts_blocked_stderr_callback_immediately() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "trap '' TERM; printf 'armed\\n' >&2; sleep 60"]);

        let cancel = BuildCancel::new();
        let trigger = cancel.clone();
        let started = Instant::now();

        let res = run_piped_command(&mut cmd, cancel, Duration::from_secs(30), move |line| {
            let trigger = trigger.clone();
            async move {
                if line == "armed" {
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        trigger.force.cancel();
                    });
                    // Simulate a stalled downstream channel that would otherwise block cancellation.
                    std::future::pending::<()>().await;
                }
            }
        })
        .await
        .unwrap();

        assert_eq!(res.termination, TerminationKind::ForceCancel);
        assert!(res.escalated_to_sigkill);
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn kill_process_group_rejects_zero() {
        let err = kill_process_group(0, libc::SIGTERM).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}
