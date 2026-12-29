use crate::types::{FailureClass, ScheduleMode, safe_retry_cap};

/// Escalates the admission memory multiplier across OOM retries (`1.25`, `1.5`, `1.75`, `2.0`).
pub fn oom_retry_mem_multiplier(next_attempt: u8) -> f64 {
    let retry_idx = next_attempt.saturating_sub(1).min(4);
    1.0 + 0.25 * f64::from(retry_idx)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryDecisionInput<'a> {
    pub failure_class: FailureClass,
    pub mode: ScheduleMode,
    pub host_threads: u16,
    /// 1-based attempt number that just failed (1 = initial attempt, 2 = first retry, ...).
    pub failed_attempt: u8,
    /// Maximum retries allowed after attempt 1 (e.g. 2 allows attempts 1, 2, 3).
    pub max_retries: u8,
    pub prev_cores: u16,
    pub concurrent_jobs: u16,
    pub parallel_make_race: bool,
    pub tail_hash: Option<&'a str>,
    /// Prior normalized tail hash from either an earlier attempt in this run or a persisted
    /// SQLite `drv_state.last_tail_hash` (e.g. when re-running under `--retry-failed`).
    pub prev_tail_hash: Option<&'a str>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RetryDecision {
    AbortAll {
        reason: &'static str,
    },
    FailPermanent {
        reason: &'static str,
    },
    Retry {
        next_attempt: u8,
        next_cores: u16,
        force_solo: bool,
        mem_multiplier: f64,
        reason: &'static str,
    },
}

/// Pure bounded retry & core-downgrade policy across all 5 failure tiers and host thread scales.
pub fn decide_retry(input: &RetryDecisionInput<'_>) -> RetryDecision {
    let failed_attempt = input.failed_attempt.max(1);
    let prev_cores = input.prev_cores.max(1);
    let retries_used = failed_attempt.saturating_sub(1);
    let cap = safe_retry_cap(input.host_threads);

    match input.failure_class {
        FailureClass::DiskFull => RetryDecision::AbortAll {
            reason: "disk full (ENOSPC); halting all scheduling",
        },
        FailureClass::StorePathMissing => RetryDecision::AbortAll {
            reason: "derivation or store path vanished mid-run (likely garbage collected); halting scheduling",
        },
        FailureClass::DeterministicCompile => RetryDecision::FailPermanent {
            reason: "deterministic compile/packaging error (0 retries)",
        },
        FailureClass::OomOrResource => {
            if retries_used >= input.max_retries {
                return RetryDecision::FailPermanent {
                    reason: "OOM/resource retry budget exhausted",
                };
            }
            let next_attempt = failed_attempt.saturating_add(1);
            let next_cores = if input.mode.is_single_core() {
                1
            } else {
                (prev_cores / 2).max(1)
            };
            RetryDecision::Retry {
                next_attempt,
                next_cores,
                force_solo: true,
                mem_multiplier: oom_retry_mem_multiplier(next_attempt),
                reason: "OOM/resource retry solo with halved cores",
            }
        }
        FailureClass::TransientFlaky => {
            decide_transient_retry(input, failed_attempt, prev_cores, retries_used, cap)
        }
        FailureClass::Unknown => {
            decide_unknown_retry(input, failed_attempt, prev_cores, retries_used, cap)
        }
    }
}

fn decide_transient_retry(
    input: &RetryDecisionInput<'_>,
    failed_attempt: u8,
    prev_cores: u16,
    retries_used: u8,
    cap: u16,
) -> RetryDecision {
    if retries_used >= input.max_retries {
        return RetryDecision::FailPermanent {
            reason: "transient/flaky retry budget exhausted",
        };
    }
    let next_attempt = failed_attempt.saturating_add(1);
    if input.mode == ScheduleMode::Fetch {
        return RetryDecision::Retry {
            next_attempt,
            next_cores: 1,
            force_solo: false,
            mem_multiplier: 1.0,
            reason: "fetch transient network retry at 1 core",
        };
    }
    if input.mode == ScheduleMode::Serial {
        return RetryDecision::Retry {
            next_attempt,
            next_cores: 1,
            force_solo: true,
            mem_multiplier: 1.0,
            reason: "serial transient/flaky retry solo at 1 core",
        };
    }
    let final_attempt = input.max_retries.saturating_add(1);
    let (next_cores, reason) = if input.parallel_make_race {
        (1, "parallel make race retry solo at 1 core")
    } else if next_attempt == 2 {
        (
            prev_cores.min(cap),
            "transient/flaky retry solo within safe retry cap",
        )
    } else if next_attempt >= final_attempt {
        (1, "transient/flaky final retry solo at 1 core")
    } else {
        (
            (prev_cores / 2).max(1).min(cap),
            "transient/flaky retry solo with reduced cores",
        )
    };
    RetryDecision::Retry {
        next_attempt,
        next_cores,
        force_solo: true,
        mem_multiplier: 1.0,
        reason,
    }
}

fn decide_unknown_retry(
    input: &RetryDecisionInput<'_>,
    failed_attempt: u8,
    prev_cores: u16,
    retries_used: u8,
    cap: u16,
) -> RetryDecision {
    // Stop immediately if a previous run or prior attempt produced the exact same
    // normalized failure tail, even before spending the single unknown retry.
    if let (Some(curr), Some(prev)) = (input.tail_hash, input.prev_tail_hash)
        && curr == prev
    {
        return RetryDecision::FailPermanent {
            reason: "unknown failure repeated with identical normalized tail hash",
        };
    }
    let allowed_retries = input.max_retries.min(1);
    if retries_used >= allowed_retries {
        return RetryDecision::FailPermanent {
            reason: "unknown failure retry budget exhausted",
        };
    }
    let was_concurrent = input.concurrent_jobs > 1 || prev_cores > cap;
    if !was_concurrent {
        return RetryDecision::FailPermanent {
            reason: "unknown failure already ran solo within safe retry cap",
        };
    }
    let next_cores = if input.mode.is_single_core() {
        1
    } else {
        prev_cores.min(cap)
    };
    RetryDecision::Retry {
        next_attempt: failed_attempt.saturating_add(1),
        next_cores,
        force_solo: true,
        mem_multiplier: 1.0,
        reason: "unknown concurrent failure single solo retry",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_input(failure_class: FailureClass) -> RetryDecisionInput<'static> {
        RetryDecisionInput {
            failure_class,
            mode: ScheduleMode::Parallel,
            host_threads: 32,
            failed_attempt: 1,
            max_retries: 2,
            prev_cores: 16,
            concurrent_jobs: 4,
            parallel_make_race: false,
            tail_hash: Some("aaaaaaaaaaaaaaaa"),
            prev_tail_hash: None,
        }
    }

    #[test]
    fn disk_full_always_aborts_all() {
        let mut input = base_input(FailureClass::DiskFull);
        input.max_retries = 0;
        assert!(matches!(
            decide_retry(&input),
            RetryDecision::AbortAll { .. }
        ));
    }

    #[test]
    fn store_path_missing_always_aborts_all_without_retry() {
        for mode in ScheduleMode::ALL {
            let mut input = base_input(FailureClass::StorePathMissing);
            input.mode = mode;
            assert_eq!(
                decide_retry(&input),
                RetryDecision::AbortAll {
                    reason: "derivation or store path vanished mid-run (likely garbage collected); halting scheduling",
                }
            );
        }
    }

    #[test]
    fn deterministic_compile_never_retries() {
        for mode in ScheduleMode::ALL {
            let mut input = base_input(FailureClass::DeterministicCompile);
            input.mode = mode;
            assert!(matches!(
                decide_retry(&input),
                RetryDecision::FailPermanent { .. }
            ));
        }
    }

    #[test]
    fn oom_escalation_halves_cores_escalates_mem_multiplier_and_respects_max_retries() {
        let r1 = decide_retry(&base_input(FailureClass::OomOrResource));
        assert_eq!(
            r1,
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                mem_multiplier: 1.25,
                reason: "OOM/resource retry solo with halved cores",
            }
        );

        let mut i2 = base_input(FailureClass::OomOrResource);
        i2.failed_attempt = 2;
        i2.prev_cores = 8;
        let r2 = decide_retry(&i2);
        assert_eq!(
            r2,
            RetryDecision::Retry {
                next_attempt: 3,
                next_cores: 4,
                force_solo: true,
                mem_multiplier: 1.5,
                reason: "OOM/resource retry solo with halved cores",
            }
        );

        let mut i3 = base_input(FailureClass::OomOrResource);
        i3.failed_attempt = 3;
        i3.prev_cores = 4;
        assert!(matches!(
            decide_retry(&i3),
            RetryDecision::FailPermanent { .. }
        ));

        // Per-node max_retries override = 3 allows a third retry with further escalated multiplier.
        i3.max_retries = 3;
        assert_eq!(
            decide_retry(&i3),
            RetryDecision::Retry {
                next_attempt: 4,
                next_cores: 2,
                force_solo: true,
                mem_multiplier: 1.75,
                reason: "OOM/resource retry solo with halved cores",
            }
        );

        // Halving floors cleanly at 1 core (`max(1, prev_cores / 2)`).
        for (prev, expected) in [(3, 1), (2, 1), (1, 1)] {
            let mut input = base_input(FailureClass::OomOrResource);
            input.prev_cores = prev;
            assert!(matches!(
                decide_retry(&input),
                RetryDecision::Retry {
                    next_cores,
                    force_solo: true,
                    mem_multiplier,
                    ..
                } if next_cores == expected && mem_multiplier == 1.25
            ));
        }
    }

    #[test]
    fn transient_flaky_scales_across_small_4t_medium_32t_and_large_128t_hosts() {
        // Small 4T host: safe_retry_cap(4) = 2.
        let mut small = base_input(FailureClass::TransientFlaky);
        small.host_threads = 4;
        small.prev_cores = 4;
        assert_eq!(
            decide_retry(&small),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 2,
                force_solo: true,
                mem_multiplier: 1.0,
                reason: "transient/flaky retry solo within safe retry cap",
            }
        );
        small.failed_attempt = 2;
        small.prev_cores = 2;
        assert_eq!(
            decide_retry(&small),
            RetryDecision::Retry {
                next_attempt: 3,
                next_cores: 1,
                force_solo: true,
                mem_multiplier: 1.0,
                reason: "transient/flaky final retry solo at 1 core",
            }
        );

        // Medium 32T host: safe_retry_cap(32) = 8.
        let r1 = decide_retry(&base_input(FailureClass::TransientFlaky));
        assert!(matches!(
            r1,
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                mem_multiplier,
                ..
            } if mem_multiplier == 1.0
        ));

        // Large 128T host: safe_retry_cap(128) = 8 (never explodes retry concurrency).
        let mut large = base_input(FailureClass::TransientFlaky);
        large.host_threads = 128;
        large.prev_cores = 64;
        assert!(matches!(
            decide_retry(&large),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                ..
            }
        ));

        // When prev_cores is already below cap, never raise cores on retry.
        let mut narrow = base_input(FailureClass::TransientFlaky);
        narrow.host_threads = 32;
        narrow.prev_cores = 4;
        assert!(matches!(
            decide_retry(&narrow),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 4,
                force_solo: true,
                ..
            }
        ));

        // Parallel make race drops directly to 1 core solo on attempt 2.
        let mut race = base_input(FailureClass::TransientFlaky);
        race.parallel_make_race = true;
        assert!(matches!(
            decide_retry(&race),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 1,
                force_solo: true,
                ..
            }
        ));

        // Fetch transient network error retries at 1 core without draining compute siblings.
        let mut fetch = base_input(FailureClass::TransientFlaky);
        fetch.mode = ScheduleMode::Fetch;
        fetch.prev_cores = 1;
        assert_eq!(
            decide_retry(&fetch),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 1,
                force_solo: false,
                mem_multiplier: 1.0,
                reason: "fetch transient network retry at 1 core",
            }
        );
    }

    #[test]
    fn unknown_in_run_and_cross_run_tail_hash_dedup_and_host_scaled_solo_check() {
        // Attempt 1 on 32T (concurrent, no prior hash): allow 1 solo retry at min(8, prev_cores).
        let r1 = decide_retry(&base_input(FailureClass::Unknown));
        assert!(matches!(
            r1,
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                mem_multiplier,
                ..
            } if mem_multiplier == 1.0
        ));

        // Attempt 2 (solo @ 8 cores, different tail hash): retry budget exhausted -> FailPermanent.
        let attempt2_diff = RetryDecisionInput {
            failure_class: FailureClass::Unknown,
            mode: ScheduleMode::Parallel,
            host_threads: 32,
            failed_attempt: 2,
            max_retries: 2,
            prev_cores: 8,
            concurrent_jobs: 1,
            parallel_make_race: false,
            tail_hash: Some("bbbbbbbbbbbbbbbb"),
            prev_tail_hash: Some("aaaaaaaaaaaaaaaa"),
        };
        assert_eq!(
            decide_retry(&attempt2_diff),
            RetryDecision::FailPermanent {
                reason: "unknown failure retry budget exhausted",
            }
        );

        // Attempt 2 with identical tail hash reports identical-tail dedup directly.
        let attempt2_same = RetryDecisionInput {
            tail_hash: Some("aaaaaaaaaaaaaaaa"),
            ..attempt2_diff
        };
        assert_eq!(
            decide_retry(&attempt2_same),
            RetryDecision::FailPermanent {
                reason: "unknown failure repeated with identical normalized tail hash",
            }
        );

        // Cross-run `--retry-failed` attempt 1 seeded with identical SQLite `last_tail_hash`.
        let cross_run_same = RetryDecisionInput {
            prev_tail_hash: Some("aaaaaaaaaaaaaaaa"),
            ..base_input(FailureClass::Unknown)
        };
        assert_eq!(
            decide_retry(&cross_run_same),
            RetryDecision::FailPermanent {
                reason: "unknown failure repeated with identical normalized tail hash",
            }
        );

        // Cross-run `--retry-failed` with a different failure tail still gets 1 solo retry.
        let cross_run_diff = RetryDecisionInput {
            prev_tail_hash: Some("bbbbbbbbbbbbbbbb"),
            ..base_input(FailureClass::Unknown)
        };
        assert!(matches!(
            decide_retry(&cross_run_diff),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                ..
            }
        ));

        // 4T host (`safe_retry_cap = 2`): solo @ 2c stops immediately; solo @ 4c gets 1 retry @ 2c.
        let solo_4t_2c = RetryDecisionInput {
            host_threads: 4,
            concurrent_jobs: 1,
            prev_cores: 2,
            ..base_input(FailureClass::Unknown)
        };
        assert_eq!(
            decide_retry(&solo_4t_2c),
            RetryDecision::FailPermanent {
                reason: "unknown failure already ran solo within safe retry cap",
            }
        );

        let solo_4t_4c = RetryDecisionInput {
            host_threads: 4,
            concurrent_jobs: 1,
            prev_cores: 4,
            ..base_input(FailureClass::Unknown)
        };
        assert!(matches!(
            decide_retry(&solo_4t_4c),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 2,
                force_solo: true,
                ..
            }
        ));

        // 128T host (`safe_retry_cap = 8`): solo @ 64c gets 1 retry capped at 8c.
        let solo_128t_wide = RetryDecisionInput {
            host_threads: 128,
            concurrent_jobs: 1,
            prev_cores: 64,
            ..base_input(FailureClass::Unknown)
        };
        assert!(matches!(
            decide_retry(&solo_128t_wide),
            RetryDecision::Retry {
                next_attempt: 2,
                next_cores: 8,
                force_solo: true,
                ..
            }
        ));
    }
}
