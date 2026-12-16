//! The restore-upgrade circuit breaker: a confirmed failure of a restore that
//! upgraded a suspended sandbox onto a newer runtime environment turns this
//! cluster's upgrade-on-restore permission off, so no further restore is
//! admitted as an upgrade until an operator turns it back on. It disables
//! upgrade on restore only; ordinary restores are never affected.
//!
//! It trips on any confirmed upgrade failure while upgrades are on, whatever
//! policy generation the restore was admitted at. The policy row's generation
//! counts every policy write and doesn't say which field a write changed, so
//! an operator's re-enable can't be told apart from an unrelated write. When
//! the policy changed after the admission, the breaker still pauses and says
//! so. The cost is that a late report from a restore admitted before a
//! re-enable pauses again, and the operator re-enables again.
//!
//! The pause is best effort. Each report retries a failed write a bounded
//! number of times; if every attempt fails, upgrades may still be on, so
//! further upgrade restores can be admitted, and the next confirmed upgrade
//! failure tries again. What happens to the failed sandbox doesn't depend on
//! whether the pause landed.
//!
//! Every upgrade failure report emits one [`AUTO_DISABLE_EVENT`] event on
//! [`AUTO_DISABLE_TARGET`] for operator alerting, at warn when upgrades are
//! off (`outcome` `paused` or `already_paused`) and at error when the write
//! failed (`disable_failed`). Its fields are the monitor contract:
//! `outcome`, `sandbox_id`, `activation_attempt_id` (empty when unknown),
//! `failure_reason` (at most [`FAILURE_REASON_MAX_CHARS`] characters),
//! `admitted_generation`, `generation`, `policy_changed_since_admission`,
//! `attempts` (empty unless `disable_failed`),
//! `error` (empty unless `disable_failed`) and `guidance`, the operator's
//! next step. `generation` is the policy generation after the pause, or the
//! one upgrades were already off at; every pause bumps it, so each disable,
//! a second one after an operator re-enable included, carries a distinct
//! value. For `disable_failed` it's the last generation an attempt read, and
//! it and `policy_changed_since_admission` are empty when no attempt got as
//! far as reading the switch. `policy_changed_since_admission` is always
//! `true` for `already_paused`, since upgrades were on at admission and
//! turning them off bumped the generation. `already_paused` can also be this
//! report's own pause, when an attempt's write committed but reported an
//! error and the retry found upgrades off.
//!
//! The event is emitted when the report finishes, so a caller that drops the
//! future mid-report gets no event and may leave upgrades on. Callers drive
//! it to completion, for example in a detached task; the future is `Send`
//! for that.
//!
//! Nothing calls it yet. The store-backed [`UpgradeSwitch`] and the admission
//! gate that records the generation a restore was admitted at land together
//! with that wiring.

use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::time::Duration;

use pplx_space_runtime_environment_policy_store::{PolicyChange, PolicyChangeReason};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};

/// The tracing target of the breaker's alert event.
pub(crate) const AUTO_DISABLE_TARGET: &str = "space.ops.restore_upgrade";
/// The `event` field of the breaker's alert event.
pub(crate) const AUTO_DISABLE_EVENT: &str = "restore_upgrade_auto_disable";
/// The longest `failure_reason` the alert event carries.
pub(crate) const FAILURE_REASON_MAX_CHARS: usize = 512;

/// The admin CLI command that shows the upgrade switch.
pub(crate) const STATUS_COMMAND: &str = "space-admin-cli runtime restore-upgrade status";
/// The admin CLI command that turns upgrades back on.
pub(crate) const ENABLE_COMMAND: &str =
    "space-admin-cli runtime restore-upgrade enable --reason <why> --if-generation <generation>";
/// The admin CLI command that turns upgrades off by hand.
pub(crate) const PAUSE_COMMAND: &str =
    "space-admin-cli runtime restore-upgrade pause --reason <why> --if-generation <generation>";

/// Which path a failed restore took.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreKind {
    /// A restore onto the sandbox's own runtime environment. Its failure
    /// never pauses upgrades.
    Ordinary,
    /// A restore admitted onto a newer runtime environment while upgrades
    /// were enabled at policy generation `admitted_generation`, read in the
    /// same snapshot as the enabled flag.
    Upgrade { admitted_generation: u64 },
}

/// A confirmed restore failure, as the restore path reports it. Retries the
/// restore path itself absorbs aren't failures here.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RestoreFailure<'a> {
    pub(crate) sandbox_id: SandboxId,
    /// The activation attempt that failed, when the restore path has one.
    pub(crate) activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub(crate) kind: RestoreKind,
    /// What failed, for the audit reason and the alert. Truncated to fit.
    pub(crate) detail: &'a str,
}

/// The cluster's upgrade switch as read under the policy row lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UpgradeSwitchState {
    pub(crate) generation: u64,
    pub(crate) enabled: bool,
}

/// What [`UpgradeSwitch::disable_if`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SwitchWrite {
    /// The decision declined; nothing was written.
    Unchanged(UpgradeSwitchState),
    /// Upgrades were on at `previous_generation` and are now off at
    /// `generation`.
    Disabled {
        previous_generation: u64,
        generation: u64,
    },
}

/// The cluster's upgrade-on-restore permission, behind one atomic
/// read-decide-write.
pub(crate) trait UpgradeSwitch: Sync {
    type Error: fmt::Display + Send;

    /// Lock the policy row, read the switch and pass it to `decide`. When
    /// `decide` returns a change, turn upgrades off with it before the lock is
    /// released; otherwise write nothing. An error means the write may not
    /// have committed: the next call reads the row again under the lock.
    fn disable_if<F>(
        &self,
        decide: F,
    ) -> impl Future<Output = Result<SwitchWrite, Self::Error>> + Send
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send;
}

/// How often to try the pause write before giving up on this report.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PauseRetry {
    pub(crate) attempts: NonZeroU32,
    /// The wait between attempts.
    pub(crate) backoff: Duration,
}

/// What a reported failure did to the switch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PauseOutcome {
    /// An ordinary restore failed; the switch wasn't read.
    NotAnUpgrade,
    /// This report turned upgrades off. `policy_changed_since_admission`
    /// says the policy was written after this restore was admitted, which may
    /// have been an operator re-enabling upgrades after an earlier pause.
    Paused {
        admitted_generation: u64,
        generation: u64,
        policy_changed_since_admission: bool,
    },
    /// Upgrades were already off: a duplicate report, a concurrent failure
    /// that paused first, or an operator pause.
    AlreadyPaused { generation: u64 },
}

/// No attempt confirmed the pause. Upgrades may still be on, or the last
/// write may have committed without saying so; a status read shows which,
/// and the next upgrade failure tries again either way.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PauseError<E> {
    /// `last_generation` is the generation the last attempt read, if any
    /// attempt got that far.
    #[error("couldn't pause restore upgrades after {attempts} attempts: {source}")]
    Switch {
        attempts: NonZeroU32,
        last_generation: Option<u64>,
        source: E,
    },
}

/// Report a confirmed restore failure to the circuit breaker. Any upgrade
/// failure turns upgrades off if they're on; an ordinary failure leaves the
/// switch alone. A failed write is retried as `retry` says. When every attempt
/// fails, the error is returned with upgrades possibly still on, and the next
/// upgrade failure tries again. Every upgrade failure emits its
/// [`AutoDisableAlert`], whatever the outcome.
pub(crate) async fn pause_restore_upgrades_on_failure<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
    retry: PauseRetry,
) -> Result<PauseOutcome, PauseError<S::Error>> {
    let result = pause(switch, failure, retry).await;
    if let Some(alert) = AutoDisableAlert::for_report(failure, &result) {
        alert.emit();
    }
    result
}

async fn pause<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
    retry: PauseRetry,
) -> Result<PauseOutcome, PauseError<S::Error>> {
    let RestoreKind::Upgrade {
        admitted_generation,
    } = failure.kind
    else {
        return Ok(PauseOutcome::NotAnUpgrade);
    };
    let change = |policy_changed| PolicyChange {
        actor: None,
        reason: pause_reason(
            failure.sandbox_id,
            admitted_generation,
            policy_changed,
            failure.detail,
        ),
    };
    let unchanged = change(false);
    let changed = change(true);
    // The generation the last attempt read, if any got that far.
    let observed = Mutex::new(None);
    let mut attempt = 1;
    let write = loop {
        let result = switch
            .disable_if(|state| {
                *observed.lock().unwrap_or_else(|e| e.into_inner()) = Some(state.generation);
                state.enabled.then(|| {
                    if state.generation == admitted_generation {
                        unchanged.clone()
                    } else {
                        changed.clone()
                    }
                })
            })
            .await;
        match result {
            Ok(write) => break write,
            Err(err) if attempt < retry.attempts.get() => {
                tracing::warn!(
                    sandbox_id = %failure.sandbox_id,
                    admitted_generation,
                    attempt,
                    error = %err,
                    "pausing upgrade on restore failed; retrying"
                );
                tokio::time::sleep(retry.backoff).await;
                attempt += 1;
            }
            Err(source) => {
                return Err(PauseError::Switch {
                    attempts: retry.attempts,
                    last_generation: *observed.lock().unwrap_or_else(|e| e.into_inner()),
                    source,
                });
            }
        }
    };
    Ok(match write {
        SwitchWrite::Disabled {
            previous_generation,
            generation,
        } => PauseOutcome::Paused {
            admitted_generation,
            generation,
            policy_changed_since_admission: previous_generation != admitted_generation,
        },
        SwitchWrite::Unchanged(state) => PauseOutcome::AlreadyPaused {
            generation: state.generation,
        },
    })
}

/// The `outcome` field of the alert event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AlertOutcome {
    Paused,
    AlreadyPaused,
    DisableFailed,
}

impl AlertOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Paused => "paused",
            Self::AlreadyPaused => "already_paused",
            Self::DisableFailed => "disable_failed",
        }
    }

    /// Warn when upgrades are off, error when they may still be on.
    pub(crate) fn level(self) -> tracing::Level {
        match self {
            Self::Paused | Self::AlreadyPaused => tracing::Level::WARN,
            Self::DisableFailed => tracing::Level::ERROR,
        }
    }

    /// The operator's next step, naming the admin CLI commands.
    pub(crate) fn guidance(self) -> String {
        let (situation, next, command) = match self {
            Self::Paused => (
                "Upgrade on restore is now off for this cluster.",
                "Investigate the failure, then re-enable:",
                ENABLE_COMMAND,
            ),
            Self::AlreadyPaused => (
                "Upgrade on restore was already off for this cluster.",
                "Investigate the failure before re-enabling:",
                ENABLE_COMMAND,
            ),
            Self::DisableFailed => (
                "Upgrade on restore may still be on for this cluster, and the next upgrade \
                 failure tries again.",
                "To stop upgrades now:",
                PAUSE_COMMAND,
            ),
        };
        format!(
            "{situation} Ordinary restores are unaffected. {next} `{STATUS_COMMAND}`, then \
             `{command}`."
        )
    }
}

/// What the breaker tells operators about one upgrade failure report; the
/// module documentation lists the event fields it becomes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AutoDisableAlert {
    pub(crate) outcome: AlertOutcome,
    pub(crate) sandbox_id: SandboxId,
    pub(crate) activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub(crate) failure_reason: String,
    pub(crate) admitted_generation: u64,
    /// After the pause, the one upgrades were already off at, or the last one
    /// a failed attempt read.
    pub(crate) generation: Option<u64>,
    pub(crate) policy_changed_since_admission: Option<bool>,
    /// Pause attempts made, for `disable_failed`.
    pub(crate) attempts: Option<u32>,
    pub(crate) error: Option<String>,
}

impl AutoDisableAlert {
    /// The alert for a report's result, or `None` for an ordinary failure.
    pub(crate) fn for_report<E: fmt::Display>(
        failure: &RestoreFailure<'_>,
        result: &Result<PauseOutcome, PauseError<E>>,
    ) -> Option<Self> {
        let RestoreKind::Upgrade {
            admitted_generation,
        } = failure.kind
        else {
            return None;
        };
        let changed = |generation: u64| generation != admitted_generation;
        let (outcome, generation, policy_changed, attempts, error) = match result {
            Ok(PauseOutcome::NotAnUpgrade) => return None,
            Ok(PauseOutcome::Paused {
                generation,
                policy_changed_since_admission,
                ..
            }) => (
                AlertOutcome::Paused,
                Some(*generation),
                Some(*policy_changed_since_admission),
                None,
                None,
            ),
            Ok(PauseOutcome::AlreadyPaused { generation }) => (
                AlertOutcome::AlreadyPaused,
                Some(*generation),
                Some(changed(*generation)),
                None,
                None,
            ),
            Err(PauseError::Switch {
                attempts,
                last_generation,
                source,
            }) => (
                AlertOutcome::DisableFailed,
                *last_generation,
                last_generation.map(changed),
                Some(attempts.get()),
                Some(source.to_string()),
            ),
        };
        Some(Self {
            outcome,
            sandbox_id: failure.sandbox_id,
            activation_attempt_id: failure.activation_attempt_id,
            failure_reason: bounded(failure.detail, FAILURE_REASON_MAX_CHARS),
            admitted_generation,
            generation,
            policy_changed_since_admission: policy_changed,
            attempts,
            error,
        })
    }

    /// Emit the alert event at its outcome's level.
    fn emit(&self) {
        let fields = |value: Option<String>| value.unwrap_or_default();
        let activation_attempt_id = fields(self.activation_attempt_id.map(|id| id.to_string()));
        let generation = fields(self.generation.map(|g| g.to_string()));
        let policy_changed = fields(self.policy_changed_since_admission.map(|c| c.to_string()));
        let attempts = fields(self.attempts.map(|a| a.to_string()));
        let error = self.error.as_deref().unwrap_or_default();
        let guidance = self.outcome.guidance();
        macro_rules! alert {
            ($level:ident) => {
                tracing::$level!(
                    target: AUTO_DISABLE_TARGET,
                    event = AUTO_DISABLE_EVENT,
                    outcome = self.outcome.as_str(),
                    sandbox_id = %self.sandbox_id,
                    activation_attempt_id,
                    failure_reason = self.failure_reason,
                    admitted_generation = self.admitted_generation,
                    generation,
                    policy_changed_since_admission = policy_changed,
                    attempts,
                    error,
                    guidance,
                    "an upgrade restore failed; automatic disable of upgrade on restore: {}",
                    self.outcome.as_str()
                )
            };
        }
        if self.outcome.level() == tracing::Level::ERROR {
            alert!(error);
        } else {
            alert!(warn);
        }
    }
}

/// `text` with NULs replaced, cut to `max` characters.
fn bounded(text: &str, max: usize) -> String {
    text.chars()
        .map(|c| {
            if c == '\0' {
                char::REPLACEMENT_CHARACTER
            } else {
                c
            }
        })
        .take(max)
        .collect()
}

/// The audit reason a pause records: the sandbox, the admission generation,
/// whether the policy changed since, and the failure, cut to the schema's
/// bound. The failure detail goes last, so truncation only ever shortens it.
fn pause_reason(
    sandbox_id: SandboxId,
    admitted_generation: u64,
    policy_changed_since_admission: bool,
    detail: &str,
) -> PolicyChangeReason {
    let changed = if policy_changed_since_admission {
        " (the policy changed after that, possibly an operator re-enable; paused anyway \
         because the change can't be told apart)"
    } else {
        ""
    };
    let reason = format!(
        "restore upgrades paused: sandbox {sandbox_id}'s upgrade restore, admitted at policy \
         generation {admitted_generation}{changed}, failed: {detail}"
    );
    PolicyChangeReason::new(bounded(&reason, PolicyChangeReason::MAX_CHARS))
        .expect("the reason is non-empty, NUL-free and bounded to MAX_CHARS")
}

#[cfg(test)]
mod tests;
