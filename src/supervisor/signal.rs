use anyhow::{Context, Result};
use tokio::signal::unix::{SignalKind as UnixSignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::types::BuildCancel;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SignalKind {
    SigInt,
    SigTerm,
}

impl SignalKind {
    pub const fn exit_code(self) -> i32 {
        match self {
            Self::SigInt => 130,
            Self::SigTerm => 143,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SignalAction {
    Graceful(SignalKind),
    Force(SignalKind),
}

/// Pure two-stage signal escalation state machine:
/// - First `SIGINT` or `SIGTERM` trips `cancel.graceful`.
/// - Any subsequent `SIGINT` trips `cancel.force` for immediate `SIGKILL` teardown.
#[derive(Debug)]
pub struct SignalCoordinator {
    cancel: BuildCancel,
    first_signal: Option<SignalKind>,
    forced: bool,
}

impl SignalCoordinator {
    pub fn new(cancel: BuildCancel) -> Self {
        Self {
            cancel,
            first_signal: None,
            forced: false,
        }
    }

    pub fn handle_signal(&mut self, sig: SignalKind) -> SignalAction {
        if self.first_signal.is_none() {
            self.first_signal = Some(sig);
            self.cancel.graceful.cancel();
            return SignalAction::Graceful(sig);
        }

        if sig == SignalKind::SigInt {
            self.forced = true;
            self.cancel.force.cancel();
            return SignalAction::Force(sig);
        }

        SignalAction::Graceful(sig)
    }

    pub fn first_signal(&self) -> Option<SignalKind> {
        self.first_signal
    }

    pub fn is_forced(&self) -> bool {
        self.forced
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.first_signal.map(SignalKind::exit_code)
    }
}

/// Active Unix `SIGINT`/`SIGTERM` listener driving a `BuildCancel` pair.
///
/// Tokio installs process-global signal hooks when `tokio::signal::unix::signal` is registered
/// and does not restore `SIG_DFL` when `Signal` handles are dropped. Callers should therefore
/// keep `SignalHandle` alive across the entire command lifecycle (including Phase 3 activation)
/// and observe `BuildCancel` rather than shutting it down early, which would silently swallow
/// subsequent `SIGINT`/`SIGTERM` deliveries.
pub struct SignalHandle {
    stop: CancellationToken,
    events_rx: watch::Receiver<Option<SignalAction>>,
    first_signal_rx: watch::Receiver<Option<SignalKind>>,
    task: JoinHandle<()>,
}

impl SignalHandle {
    pub fn subscribe(&self) -> watch::Receiver<Option<SignalAction>> {
        self.events_rx.clone()
    }

    pub fn last_action(&self) -> Option<SignalAction> {
        *self.events_rx.borrow()
    }

    pub fn first_signal(&self) -> Option<SignalKind> {
        *self.first_signal_rx.borrow()
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.first_signal().map(SignalKind::exit_code)
    }

    /// Stops the listener task. Call only when exiting the process or tearing down a test;
    /// dropping `SignalHandle` while long-running work remains will leave Tokio's global signal
    /// hook installed with no active reader.
    pub fn shutdown(self) {
        self.stop.cancel();
        self.task.abort();
    }
}

impl Drop for SignalHandle {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

/// Installs Unix `SIGINT`/`SIGTERM` handlers synchronously before returning so no signal can
/// race startup, then forwards all incoming signals into `cancel` until `SignalHandle` is dropped.
pub fn spawn_signal_listener(cancel: BuildCancel) -> Result<SignalHandle> {
    let mut sigint =
        signal(UnixSignalKind::interrupt()).context("failed to register SIGINT handler")?;
    let mut sigterm =
        signal(UnixSignalKind::terminate()).context("failed to register SIGTERM handler")?;

    let stop = CancellationToken::new();
    let task_stop = stop.clone();

    let (events_tx, events_rx) = watch::channel(None);
    let (first_tx, first_signal_rx) = watch::channel(None);

    let task = tokio::spawn(async move {
        let mut coordinator = SignalCoordinator::new(cancel);
        loop {
            let received = tokio::select! {
                _ = task_stop.cancelled() => break,
                res = sigint.recv() => match res {
                    Some(()) => SignalKind::SigInt,
                    None => break,
                },
                res = sigterm.recv() => match res {
                    Some(()) => SignalKind::SigTerm,
                    None => break,
                },
            };

            let had_first = coordinator.first_signal().is_some();
            let action = coordinator.handle_signal(received);
            if !had_first {
                let _ = first_tx.send(coordinator.first_signal());
            }
            let _ = events_tx.send(Some(action));
        }
    });

    Ok(SignalHandle {
        stop,
        events_rx,
        first_signal_rx,
        task,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_sigint_cancels_graceful_and_second_sigint_cancels_force() {
        let cancel = BuildCancel::new();
        let mut coord = SignalCoordinator::new(cancel.clone());

        assert!(!cancel.graceful.is_cancelled());
        assert!(!cancel.force.is_cancelled());
        assert_eq!(coord.exit_code(), None);

        assert_eq!(
            coord.handle_signal(SignalKind::SigInt),
            SignalAction::Graceful(SignalKind::SigInt)
        );
        assert!(cancel.graceful.is_cancelled());
        assert!(!cancel.force.is_cancelled());
        assert_eq!(coord.exit_code(), Some(130));
        assert!(!coord.is_forced());

        assert_eq!(
            coord.handle_signal(SignalKind::SigInt),
            SignalAction::Force(SignalKind::SigInt)
        );
        assert!(cancel.force.is_cancelled());
        assert!(coord.is_forced());
        assert_eq!(coord.exit_code(), Some(130));
    }

    #[test]
    fn sigterm_triggers_graceful_and_subsequent_sigint_escalates_to_force() {
        let cancel = BuildCancel::new();
        let mut coord = SignalCoordinator::new(cancel.clone());

        assert_eq!(
            coord.handle_signal(SignalKind::SigTerm),
            SignalAction::Graceful(SignalKind::SigTerm)
        );
        assert!(cancel.graceful.is_cancelled());
        assert!(!cancel.force.is_cancelled());
        assert_eq!(coord.exit_code(), Some(143));

        assert_eq!(
            coord.handle_signal(SignalKind::SigTerm),
            SignalAction::Graceful(SignalKind::SigTerm)
        );
        assert!(!cancel.force.is_cancelled());

        assert_eq!(
            coord.handle_signal(SignalKind::SigInt),
            SignalAction::Force(SignalKind::SigInt)
        );
        assert!(cancel.force.is_cancelled());
        assert_eq!(coord.exit_code(), Some(143));
    }

    #[tokio::test]
    async fn signal_listener_spawns_and_shuts_down_cleanly() {
        let cancel = BuildCancel::new();
        let handle = spawn_signal_listener(cancel.clone()).unwrap();
        assert_eq!(handle.last_action(), None);
        assert_eq!(handle.first_signal(), None);
        handle.shutdown();
        assert!(!cancel.graceful.is_cancelled());
    }
}
