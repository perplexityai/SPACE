use std::sync::atomic::{AtomicU32, Ordering};

use futures_util::future::join_all;
use tokio::sync::Mutex;
use tracing::Level;

use super::*;

/// An in-memory switch with the store's locking contract: one
/// read-decide-write at a time, each write bumping the generation.
struct FakeSwitch {
    policy: Mutex<FakePolicy>,
    /// How many of the next calls fail before reading the switch.
    failing_reads: AtomicU32,
    /// How many of the next pause writes fail.
    failing_writes: AtomicU32,
    reads: AtomicU32,
}

#[derive(Clone, Debug, Default)]
struct FakePolicy {
    generation: u64,
    enabled: bool,
    reason: Option<String>,
    actor_was_set: bool,
    pauses: u32,
}

#[derive(Debug)]
struct WriteFailed;

impl fmt::Display for WriteFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("write failed")
    }
}

impl FakeSwitch {
    fn enabled_at(generation: u64) -> Self {
        Self {
            policy: Mutex::new(FakePolicy {
                generation,
                enabled: true,
                ..FakePolicy::default()
            }),
            failing_reads: AtomicU32::new(0),
            failing_writes: AtomicU32::new(0),
            reads: AtomicU32::new(0),
        }
    }

    async fn snapshot(&self) -> FakePolicy {
        self.policy.lock().await.clone()
    }

    /// An operator write that sets the flag to `enabled`: a re-enable, or an
    /// unrelated policy change that leaves it as it was. Either way it bumps
    /// the generation, which is all the store records about it.
    async fn operator_write(&self, enabled: bool) -> u64 {
        let mut policy = self.policy.lock().await;
        policy.enabled = enabled;
        policy.generation += 1;
        policy.generation
    }
}

impl UpgradeSwitch for FakeSwitch {
    type Error = WriteFailed;

    async fn disable_if<F>(&self, decide: F) -> Result<SwitchWrite, WriteFailed>
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send,
    {
        if take_one(&self.failing_reads) {
            return Err(WriteFailed);
        }
        let mut policy = self.policy.lock().await;
        self.reads.fetch_add(1, Ordering::Relaxed);
        // Hold the lock across a yield, so concurrent reports interleave
        // where a real row lock would make them wait.
        tokio::task::yield_now().await;
        let state = UpgradeSwitchState {
            generation: policy.generation,
            enabled: policy.enabled,
        };
        let Some(change) = decide(state) else {
            return Ok(SwitchWrite::Unchanged(state));
        };
        if take_one(&self.failing_writes) {
            return Err(WriteFailed);
        }
        policy.enabled = false;
        policy.generation += 1;
        policy.reason = Some(change.reason.as_str().to_owned());
        policy.actor_was_set = change.actor.is_some();
        policy.pauses += 1;
        Ok(SwitchWrite::Disabled {
            previous_generation: state.generation,
            generation: policy.generation,
        })
    }
}

/// Count one failure off `budget`, if any are left.
fn take_one(budget: &AtomicU32) -> bool {
    budget
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}

const RETRY: PauseRetry = PauseRetry {
    attempts: NonZeroU32::new(3).expect("non-zero"),
    backoff: Duration::ZERO,
};

fn upgrade_failure(sandbox_id: SandboxId, admitted_generation: u64) -> RestoreFailure<'static> {
    RestoreFailure {
        sandbox_id,
        activation_attempt_id: None,
        kind: RestoreKind::Upgrade {
            admitted_generation,
        },
        detail: "guest agent never became ready",
    }
}

async fn report<S: UpgradeSwitch>(switch: &S, failure: RestoreFailure<'_>) -> PauseOutcome
where
    S::Error: fmt::Debug,
{
    pause_restore_upgrades_on_failure(switch, &failure, RETRY)
        .await
        .expect("report succeeds")
}

/// Report an upgrade `failure` and return the alert it emits.
async fn alert_for<S: UpgradeSwitch>(switch: &S, failure: RestoreFailure<'_>) -> AutoDisableAlert {
    let result = pause_restore_upgrades_on_failure(switch, &failure, RETRY).await;
    AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts")
}

#[test]
fn alert_outcomes_have_their_level_and_admin_cli_guidance() {
    for (outcome, name, level, guidance) in [
        (
            AlertOutcome::Paused,
            "paused",
            Level::WARN,
            "Upgrade on restore is now off for this cluster. Ordinary restores are unaffected. \
             Investigate the failure, then re-enable: \
             `space-admin-cli runtime restore-upgrade status`, then \
             `space-admin-cli runtime restore-upgrade enable --reason <why> --if-generation \
             <generation>`.",
        ),
        (
            AlertOutcome::AlreadyPaused,
            "already_paused",
            Level::WARN,
            "Upgrade on restore was already off for this cluster. Ordinary restores are \
             unaffected. Investigate the failure before re-enabling: \
             `space-admin-cli runtime restore-upgrade status`, then \
             `space-admin-cli runtime restore-upgrade enable --reason <why> --if-generation \
             <generation>`.",
        ),
        (
            AlertOutcome::DisableFailed,
            "disable_failed",
            Level::ERROR,
            "Upgrade on restore may still be on for this cluster, and the next upgrade failure \
             tries again. Ordinary restores are unaffected. To stop upgrades now: \
             `space-admin-cli runtime restore-upgrade status`, then \
             `space-admin-cli runtime restore-upgrade pause --reason <why> --if-generation \
             <generation>`.",
        ),
    ] {
        assert_eq!(outcome.as_str(), name);
        assert_eq!(outcome.level(), level, "{name}");
        assert_eq!(outcome.guidance(), guidance, "{name}");
    }
}

#[tokio::test]
async fn first_upgrade_failure_pauses_records_why_and_alerts() {
    let switch = FakeSwitch::enabled_at(7);
    let sandbox_id = SandboxId::new();
    let activation_attempt_id = SandboxActivationAttemptId::new();
    let failure = RestoreFailure {
        activation_attempt_id: Some(activation_attempt_id),
        ..upgrade_failure(sandbox_id, 7)
    };

    let alert = alert_for(&switch, failure).await;

    assert_eq!(
        alert,
        AutoDisableAlert {
            outcome: AlertOutcome::Paused,
            sandbox_id,
            activation_attempt_id: Some(activation_attempt_id),
            failure_reason: "guest agent never became ready".to_owned(),
            admitted_generation: 7,
            generation: Some(8),
            policy_changed_since_admission: Some(false),
            attempts: None,
            error: None,
        }
    );
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    assert_eq!(policy.generation, 8);
    assert!(!policy.actor_was_set, "the breaker isn't a user");
    let reason = policy.reason.expect("pause records a reason");
    assert!(reason.contains(&sandbox_id.to_string()), "{reason}");
    assert!(reason.contains("generation 7,"), "{reason}");
    assert!(!reason.contains("policy changed"), "{reason}");
    assert!(
        reason.contains("guest agent never became ready"),
        "{reason}"
    );
}

#[tokio::test]
async fn ordinary_restore_failure_never_reads_the_switch() {
    let switch = FakeSwitch::enabled_at(7);
    let failure = RestoreFailure {
        kind: RestoreKind::Ordinary,
        ..upgrade_failure(SandboxId::new(), 7)
    };

    let result = pause_restore_upgrades_on_failure(&switch, &failure, RETRY).await;

    assert!(
        matches!(result, Ok(PauseOutcome::NotAnUpgrade)),
        "{result:?}"
    );
    assert_eq!(AutoDisableAlert::for_report(&failure, &result), None);
    assert_eq!(switch.reads.load(Ordering::Relaxed), 0);
    let policy = switch.snapshot().await;
    assert!(policy.enabled);
    assert_eq!(policy.generation, 7);
}

#[tokio::test]
async fn unrelated_policy_write_after_admission_still_pauses() {
    let switch = FakeSwitch::enabled_at(7);
    let unrelated = switch.operator_write(true).await;

    let outcome = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(
        outcome,
        PauseOutcome::Paused {
            admitted_generation: 7,
            generation: unrelated + 1,
            policy_changed_since_admission: true,
        }
    );
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    let reason = policy.reason.expect("pause records a reason");
    assert!(reason.contains("the policy changed after that"), "{reason}");
}

#[tokio::test]
async fn late_report_after_an_operator_re_enable_pauses_again_at_a_new_generation() {
    let switch = FakeSwitch::enabled_at(7);
    let first = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;
    let re_enabled = switch.operator_write(true).await;

    // A restore admitted before the first pause reports its failure late. The
    // re-enable looks like any other write, so the breaker can't tell the
    // report is stale and fails safe. Each pause alerts with its own
    // generation, so the second disable isn't mistaken for the first.
    let late = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!([first.outcome, late.outcome], [AlertOutcome::Paused; 2]);
    assert_eq!(
        [first.generation, late.generation],
        [Some(8), Some(re_enabled + 1)]
    );
    assert_eq!(late.policy_changed_since_admission, Some(true));
    let policy = switch.snapshot().await;
    assert!(!policy.enabled);
    assert_eq!(policy.pauses, 2);
}

#[tokio::test]
async fn duplicate_report_after_the_pause_writes_nothing() {
    let switch = FakeSwitch::enabled_at(7);
    let failure = upgrade_failure(SandboxId::new(), 7);

    report(&switch, failure).await;
    let again = report(&switch, failure).await;

    assert_eq!(again, PauseOutcome::AlreadyPaused { generation: 8 });
    let policy = switch.snapshot().await;
    assert_eq!((policy.pauses, policy.generation), (1, 8));
}

#[tokio::test]
async fn failure_after_an_operator_pause_writes_nothing() {
    let switch = FakeSwitch::enabled_at(7);
    let paused_at = switch.operator_write(false).await;

    let alert = alert_for(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert_eq!(alert.outcome, AlertOutcome::AlreadyPaused);
    assert_eq!(alert.generation, Some(paused_at));
    assert_eq!(alert.policy_changed_since_admission, Some(true));
    assert_eq!(switch.snapshot().await.pauses, 0);
}

#[tokio::test]
async fn concurrent_failures_pause_exactly_once() {
    let switch = FakeSwitch::enabled_at(7);
    let failures: Vec<_> = (0..8)
        .map(|_| upgrade_failure(SandboxId::new(), 7))
        .collect();

    let outcomes = join_all(failures.into_iter().map(|f| report(&switch, f))).await;

    let paused = outcomes
        .iter()
        .filter(|o| matches!(o, PauseOutcome::Paused { .. }))
        .count();
    assert_eq!(paused, 1, "{outcomes:?}");
    assert!(
        outcomes.iter().all(|o| matches!(
            o,
            PauseOutcome::Paused { generation: 8, .. }
                | PauseOutcome::AlreadyPaused { generation: 8 }
        )),
        "{outcomes:?}"
    );
    let policy = switch.snapshot().await;
    assert_eq!(
        (policy.pauses, policy.generation, policy.enabled),
        (1, 8, false)
    );
}

#[tokio::test]
async fn failed_writes_are_retried_until_the_pause_lands() {
    let switch = FakeSwitch::enabled_at(7);
    switch.failing_writes.store(2, Ordering::Relaxed);

    let outcome = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;

    assert!(
        matches!(outcome, PauseOutcome::Paused { generation: 8, .. }),
        "{outcome:?}"
    );
    assert_eq!(
        switch.reads.load(Ordering::Relaxed),
        3,
        "each attempt rereads under the lock"
    );
    let policy = switch.snapshot().await;
    assert_eq!(
        (policy.pauses, policy.generation, policy.enabled),
        (1, 8, false)
    );
}

#[tokio::test]
async fn exhausted_retries_are_returned_and_the_next_failure_pauses() {
    let switch = FakeSwitch::enabled_at(7);
    switch
        .failing_writes
        .store(RETRY.attempts.get(), Ordering::Relaxed);

    let failure = upgrade_failure(SandboxId::new(), 7);

    let result = pause_restore_upgrades_on_failure(&switch, &failure, RETRY).await;

    let alert = AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts");
    let err = result.expect_err("every attempt fails");
    assert!(
        matches!(err, PauseError::Switch { attempts, source: WriteFailed, .. } if attempts == RETRY.attempts),
        "{err}"
    );
    assert_eq!(alert.outcome, AlertOutcome::DisableFailed);
    assert_eq!(alert.generation, Some(7), "the last generation read");
    assert_eq!(alert.attempts, Some(RETRY.attempts.get()));
    assert_eq!(alert.error.as_deref(), Some("write failed"));
    assert_eq!(switch.reads.load(Ordering::Relaxed), RETRY.attempts.get());
    let policy = switch.snapshot().await;
    assert!(policy.enabled, "upgrades stay as they were");
    assert_eq!((policy.pauses, policy.generation), (0, 7));

    // The next confirmed upgrade failure, from another sandbox, tries again.
    let next = report(&switch, upgrade_failure(SandboxId::new(), 7)).await;
    assert_eq!(
        next,
        PauseOutcome::Paused {
            admitted_generation: 7,
            generation: 8,
            policy_changed_since_admission: false,
        }
    );
}

#[tokio::test]
async fn a_single_attempt_isnt_retried() {
    let switch = FakeSwitch::enabled_at(7);
    switch.failing_reads.store(1, Ordering::Relaxed);
    let once = PauseRetry {
        attempts: NonZeroU32::MIN,
        ..RETRY
    };
    let failure = upgrade_failure(SandboxId::new(), 7);

    let result = pause_restore_upgrades_on_failure(&switch, &failure, once).await;

    let alert = AutoDisableAlert::for_report(&failure, &result).expect("an upgrade failure alerts");
    result.expect_err("every attempt fails");
    assert_eq!(switch.reads.load(Ordering::Relaxed), 0);
    assert_eq!(alert.outcome, AlertOutcome::DisableFailed);
    assert_eq!(
        (alert.generation, alert.policy_changed_since_admission),
        (None, None),
        "no attempt read the switch"
    );
}

#[test]
fn pause_reason_fits_the_schema_for_any_detail() {
    let detail = format!(
        "bad\0byte {}",
        "x".repeat(PolicyChangeReason::MAX_CHARS * 2)
    );

    for changed in [false, true] {
        let reason = pause_reason(SandboxId::new(), 7, changed, &detail);

        let reason = reason.as_str();
        assert_eq!(reason.chars().count(), PolicyChangeReason::MAX_CHARS);
        assert!(!reason.contains('\0'));
        assert!(reason.starts_with("restore upgrades paused: sandbox "));
        assert_eq!(reason.contains("the policy changed after that"), changed);
    }
    let failure_reason = bounded(&detail, FAILURE_REASON_MAX_CHARS);
    assert_eq!(failure_reason.chars().count(), FAILURE_REASON_MAX_CHARS);
    assert!(!failure_reason.contains('\0'));
}

/// The report future can run in a spawned task or an axum handler.
#[expect(dead_code, reason = "compile-time check only")]
fn report_future_is_send(switch: &FakeSwitch, failure: &RestoreFailure<'_>) {
    fn assert_send<T: Send>(_: T) {}
    assert_send(pause_restore_upgrades_on_failure(switch, failure, RETRY));
}
