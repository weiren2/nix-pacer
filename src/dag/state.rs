use crate::types::{ActiveBuild, BuildMetrics, DrvPath, FailureClass, FailureReport, NodeState};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransitionError {
    #[error("unknown derivation in DAG: {0}")]
    UnknownNode(DrvPath),
    #[error("invalid state transition for {drv_path}: cannot {action} from state {from_state}")]
    InvalidTransition {
        drv_path: DrvPath,
        from_state: &'static str,
        action: &'static str,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryWaitParams {
    pub attempt: u8,
    pub next_cores: u16,
    pub force_solo: bool,
    pub prev_failure_class: FailureClass,
    pub prev_tail_hash: Option<String>,
}

pub const fn state_name(state: &NodeState) -> &'static str {
    match state {
        NodeState::Pending { .. } => "pending",
        NodeState::Ready => "ready",
        NodeState::Running(_) => "running",
        NodeState::RetryWait { .. } => "retry_wait",
        NodeState::Realized(_) => "realized",
        NodeState::FailedPermanent(_) => "failed_permanent",
        NodeState::Pruned { .. } => "pruned",
    }
}

pub const fn is_terminal(state: &NodeState) -> bool {
    matches!(
        state,
        NodeState::Realized(_) | NodeState::FailedPermanent(_) | NodeState::Pruned { .. }
    )
}

pub fn initial_state(unmet_deps: usize) -> NodeState {
    if unmet_deps == 0 {
        NodeState::Ready
    } else {
        NodeState::Pending { unmet_deps }
    }
}

/// Decrements a `Pending` node's unmet dependency count and promotes it to `Ready` at zero.
/// Returns `Ok(true)` when promoted to `Ready`, `Ok(false)` when still `Pending`.
pub fn transition_dep_realized(
    drv_path: &DrvPath,
    state: &mut NodeState,
) -> Result<bool, TransitionError> {
    match state {
        NodeState::Pending { unmet_deps } if *unmet_deps > 1 => {
            *unmet_deps -= 1;
            Ok(false)
        }
        NodeState::Pending { unmet_deps } if *unmet_deps == 1 => {
            *state = NodeState::Ready;
            Ok(true)
        }
        other => Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(other),
            action: "decrement unmet dependency",
        }),
    }
}

pub fn transition_start(
    drv_path: &DrvPath,
    state: &mut NodeState,
    active: ActiveBuild,
) -> Result<(), TransitionError> {
    match state {
        NodeState::Ready => {
            *state = NodeState::Running(active);
            Ok(())
        }
        other => Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(other),
            action: "start build",
        }),
    }
}

pub fn transition_realize(
    drv_path: &DrvPath,
    state: &mut NodeState,
    metrics: BuildMetrics,
) -> Result<ActiveBuild, TransitionError> {
    if !matches!(state, NodeState::Running(_)) {
        return Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(state),
            action: "realize build",
        });
    }
    let prev = std::mem::replace(state, NodeState::Realized(metrics));
    match prev {
        NodeState::Running(active) => Ok(active),
        _ => unreachable!(),
    }
}

/// Preemption returns a running build to `Ready` without consuming a retry attempt.
pub fn transition_preempt(
    drv_path: &DrvPath,
    state: &mut NodeState,
) -> Result<ActiveBuild, TransitionError> {
    if !matches!(state, NodeState::Running(_)) {
        return Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(state),
            action: "preempt build",
        });
    }
    let prev = std::mem::replace(state, NodeState::Ready);
    match prev {
        NodeState::Running(active) => Ok(active),
        _ => unreachable!(),
    }
}

pub fn transition_retry_wait(
    drv_path: &DrvPath,
    state: &mut NodeState,
    params: RetryWaitParams,
) -> Result<ActiveBuild, TransitionError> {
    if !matches!(state, NodeState::Running(_)) {
        return Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(state),
            action: "schedule retry",
        });
    }
    let next = NodeState::RetryWait {
        attempt: params.attempt,
        next_cores: params.next_cores,
        force_solo: params.force_solo,
        prev_failure_class: params.prev_failure_class,
        prev_tail_hash: params.prev_tail_hash,
    };
    let prev = std::mem::replace(state, next);
    match prev {
        NodeState::Running(active) => Ok(active),
        _ => unreachable!(),
    }
}

pub fn transition_retry_to_ready(
    drv_path: &DrvPath,
    state: &mut NodeState,
) -> Result<RetryWaitParams, TransitionError> {
    if !matches!(state, NodeState::RetryWait { .. }) {
        return Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(state),
            action: "promote retry to ready",
        });
    }
    let prev = std::mem::replace(state, NodeState::Ready);
    match prev {
        NodeState::RetryWait {
            attempt,
            next_cores,
            force_solo,
            prev_failure_class,
            prev_tail_hash,
        } => Ok(RetryWaitParams {
            attempt,
            next_cores,
            force_solo,
            prev_failure_class,
            prev_tail_hash,
        }),
        _ => unreachable!(),
    }
}

pub fn transition_fail_permanent(
    drv_path: &DrvPath,
    state: &mut NodeState,
    report: FailureReport,
) -> Result<ActiveBuild, TransitionError> {
    if !matches!(state, NodeState::Running(_)) {
        return Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(state),
            action: "mark failed permanent",
        });
    }
    let prev = std::mem::replace(state, NodeState::FailedPermanent(report));
    match prev {
        NodeState::Running(active) => Ok(active),
        _ => unreachable!(),
    }
}

/// Legal initialization transition when seeding a known `FAILED_PERMANENT` derivation from SQLite.
pub fn transition_seed_failed_permanent(
    drv_path: &DrvPath,
    state: &mut NodeState,
    report: FailureReport,
) -> Result<(), TransitionError> {
    match state {
        NodeState::Pending { .. } | NodeState::Ready => {
            *state = NodeState::FailedPermanent(report);
            Ok(())
        }
        other => Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(other),
            action: "seed failed permanent",
        }),
    }
}

/// Prunes an unstarted/waiting downstream node due to an upstream permanent failure.
/// Returns `Ok(true)` if newly pruned, `Ok(false)` if already `Pruned` or `FailedPermanent`.
pub fn transition_prune(
    drv_path: &DrvPath,
    state: &mut NodeState,
    blocked_by: DrvPath,
) -> Result<bool, TransitionError> {
    match state {
        NodeState::Pending { .. } | NodeState::Ready | NodeState::RetryWait { .. } => {
            *state = NodeState::Pruned { blocked_by };
            Ok(true)
        }
        NodeState::Pruned { .. } | NodeState::FailedPermanent(_) => Ok(false),
        other => Err(TransitionError::InvalidTransition {
            drv_path: drv_path.clone(),
            from_state: state_name(other),
            action: "prune downstream dependent",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        Accelerator, ModeSource, OomAttributionSource, PkgKey, PressureBand, ScheduleMode,
    };

    fn sample_drv(name: &str) -> DrvPath {
        DrvPath::from(format!(
            "/nix/store/0123456789abcdef0123456789abcdef-{name}.drv"
        ))
    }

    fn sample_active(drv: &DrvPath) -> ActiveBuild {
        ActiveBuild {
            drv_path: drv.clone(),
            pkg_key: PkgKey::from("pkg"),
            mode: ScheduleMode::Parallel,
            mode_source: ModeSource::Default,
            accelerator: Accelerator::None,
            quiet_host: false,
            is_mem_heavy: false,
            is_lightweight: false,
            force_solo: false,
            assigned_cores: 8,
            effective_core_footprint: 8,
            predicted_peak_bytes: 1024,
            live_commit_bytes: 512,
            ram_commit_bytes: 512,
            est_wall_sec: 10.0,
            started_unix: 100,
            elapsed_sec: 1.0,
            current_phase: Some("buildPhase".into()),
            in_safe_tail: false,
            attempt: 1,
            concurrent_jobs_start: 1,
            concurrent_jobs_max: 1,
            pressure_band_at_start: PressureBand::Green,
            mem_avail_at_start: 64 * 1024,
            preempting: false,
        }
    }

    fn sample_failure() -> FailureReport {
        FailureReport {
            class: FailureClass::DeterministicCompile,
            exit_code: 2,
            failed_phase: Some("buildPhase".into()),
            tail_hash: Some("deadbeef00000001".into()),
            excerpt: "undefined reference to foo".into(),
            oom_source: OomAttributionSource::None,
            log_path: None,
        }
    }

    #[test]
    fn exhaustive_legal_transitions_and_illegal_guards() {
        let drv = sample_drv("foo-1.0");
        let mut state = initial_state(2);
        assert_eq!(state, NodeState::Pending { unmet_deps: 2 });

        // Cannot start from Pending.
        assert!(transition_start(&drv, &mut state, sample_active(&drv)).is_err());

        // Pending(2) -> Pending(1) -> Ready.
        assert!(!transition_dep_realized(&drv, &mut state).unwrap());
        assert_eq!(state, NodeState::Pending { unmet_deps: 1 });
        assert!(transition_dep_realized(&drv, &mut state).unwrap());
        assert_eq!(state, NodeState::Ready);

        // Ready -> Running -> Ready (preempt).
        transition_start(&drv, &mut state, sample_active(&drv)).unwrap();
        assert!(matches!(state, NodeState::Running(_)));
        let active = transition_preempt(&drv, &mut state).unwrap();
        assert_eq!(active.attempt, 1);
        assert_eq!(state, NodeState::Ready);

        // Ready -> Running -> RetryWait -> Ready -> Running -> Realized.
        transition_start(&drv, &mut state, sample_active(&drv)).unwrap();
        transition_retry_wait(
            &drv,
            &mut state,
            RetryWaitParams {
                attempt: 2,
                next_cores: 4,
                force_solo: true,
                prev_failure_class: FailureClass::OomOrResource,
                prev_tail_hash: None,
            },
        )
        .unwrap();
        assert!(matches!(
            state,
            NodeState::RetryWait {
                attempt: 2,
                next_cores: 4,
                force_solo: true,
                ..
            }
        ));

        // Cannot start directly from RetryWait without promoting to Ready.
        assert!(transition_start(&drv, &mut state, sample_active(&drv)).is_err());
        let params = transition_retry_to_ready(&drv, &mut state).unwrap();
        assert_eq!(params.next_cores, 4);
        assert_eq!(state, NodeState::Ready);

        transition_start(&drv, &mut state, sample_active(&drv)).unwrap();
        transition_realize(&drv, &mut state, BuildMetrics::default()).unwrap();
        assert!(is_terminal(&state));
        assert!(transition_prune(&drv, &mut state, sample_drv("other")).is_err());
    }

    #[test]
    fn fail_permanent_and_prune_guards() {
        let drv = sample_drv("bar-1.0");
        let mut state = initial_state(0);
        // Runtime fail_permanent requires Running, not Ready.
        assert!(transition_fail_permanent(&drv, &mut state, sample_failure()).is_err());
        transition_start(&drv, &mut state, sample_active(&drv)).unwrap();
        transition_fail_permanent(&drv, &mut state, sample_failure()).unwrap();
        assert!(is_terminal(&state));

        let dep = sample_drv("baz-1.0");
        let mut dep_state = initial_state(1);
        assert!(transition_prune(&dep, &mut dep_state, drv.clone()).unwrap());
        // Re-pruning an already pruned node is a harmless no-op.
        assert!(!transition_prune(&dep, &mut dep_state, sample_drv("other")).unwrap());
        assert_eq!(dep_state, NodeState::Pruned { blocked_by: drv });
    }
}
