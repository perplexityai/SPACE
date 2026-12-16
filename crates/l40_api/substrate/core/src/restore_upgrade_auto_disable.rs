//! The restore-upgrade circuit breaker: a confirmed failure of a restore that
//! upgraded a suspended sandbox onto a newer runtime environment turns this
//! cluster's upgrade-on-restore permission off, so no further restore is
//! admitted as an upgrade until an operator turns it back on.
//!
//! Turning it off doesn't touch restores that need no upgrade. It does strand
//! every sandbox whose only way back is an upgrade: a restore plans a cold
//! boot upgrade only for a sandbox suspended on a blocked runtime environment
//! ([`crate::runtime_upgrade`]), so those sandboxes can't restore until the
//! operator re-enables upgrades.
//!
//! It trips on any confirmed upgrade failure while upgrades are on, whatever
//! policy generation the restore was admitted at. The policy row's generation
//! counts every policy write and doesn't say which field a write changed, so
//! an operator's re-enable can't be told apart from an unrelated write. When
//! the policy changed after the admission, the breaker still disables and
//! says so. The cost is that a late report from a restore admitted before a
//! re-enable disables again, and the operator re-enables again.
//!
//! The disable is best effort. Each report tries the write up to
//! [`DisableRetry::attempts`] times, waiting [`DisableRetry::backoff`]
//! between attempts, and every attempt reads the switch again under the
//! policy row lock. A write that committed but reported an error is found on
//! the next attempt as upgrades already off. If every attempt fails, upgrades
//! may still be on, so further upgrade restores can be admitted, and the next
//! confirmed upgrade failure tries again. What happens to the failed sandbox
//! doesn't depend on whether the disable landed.
//!
//! Every upgrade failure report emits one [`AUTO_DISABLE_EVENT`] event on
//! [`AUTO_DISABLE_TARGET`] for operator alerting, at warn when upgrades are
//! off (`outcome` `disabled` or `already_disabled`) and at error when they
//! may still be on (`disable_failed`). Its fields are the monitor contract.
//! These are always present:
//!
//! - `outcome`, `sandbox_id`, `guidance` (the operator's next step) and
//!   `failure_reason` (at most [`FAILURE_REASON_MAX_CHARS`] characters), as
//!   strings.
//! - `admitted_generation`, as a number.
//!
//! These are present only when known, and absent otherwise:
//!
//! - `activation_attempt_id`, a string, when the restore path has one.
//! - `generation`, a number: the policy generation after the disable, or the
//!   one upgrades were already off at. Every disable bumps it, so each
//!   disable, a second one after an operator re-enable included, carries a
//!   distinct value. For `disable_failed` it's the last generation an
//!   attempt read, and it's absent when no attempt read the switch.
//! - `policy_changed_since_admission`, a boolean, present whenever
//!   `generation` is. It's always `true` for `already_disabled`, since
//!   upgrades were on at admission and turning them off bumped the
//!   generation.
//! - `attempts` (a number) and `error` (a string), only for
//!   `disable_failed`.
//!
//! `already_disabled` can also be this report's own disable, when an
//! attempt's write committed but reported an error and the retry found
//! upgrades off.
//!
//! The event is emitted when the report finishes. A caller that drops the
//! future mid-report gets no event, with upgrades left on if no write had
//! committed, or off if one had. Callers drive it to completion, for example
//! in a detached task; the future is `Send` for that.
//!
//! The disable's audit reason lives on the policy row, so the next policy
//! write, a re-enable included, replaces it. The alert event is the lasting
//! record of each automatic disable.
//!
//! Nothing calls it yet. The store-backed [`UpgradeSwitch`] and the restore
//! path that reports failures with the generation they were admitted at land
//! together with that wiring.

use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::time::Duration;

use pplx_space_runtime_environment_policy_store::{PolicyChange, PolicyChangeReason};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};

/// The tracing target of the breaker's alert event.
pub const AUTO_DISABLE_TARGET: &str = "space.ops.restore_upgrade";
/// The `event` field of the breaker's alert event.
pub const AUTO_DISABLE_EVENT: &str = "restore_upgrade_auto_disable";
/// The longest `failure_reason` the alert event carries.
pub const FAILURE_REASON_MAX_CHARS: usize = 512;

/// Which path a failed restore took.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreKind {
    /// A restore onto the sandbox's own runtime environment. Its failure
    /// never disables upgrades.
    Ordinary,
    /// A restore admitted onto a newer runtime environment while upgrades
    /// were enabled at policy generation `admitted_generation`, read in the
    /// same snapshot as the enabled flag.
    Upgrade { admitted_generation: u64 },
}

/// A confirmed restore failure, as the restore path reports it. Retries the
/// restore path itself absorbs aren't failures here.
#[derive(Clone, Copy, Debug)]
pub struct RestoreFailure<'a> {
    pub sandbox_id: SandboxId,
    /// The activation attempt that failed, when the restore path has one.
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub kind: RestoreKind,
    /// What failed, for the audit reason and the alert. Truncated to fit.
    pub detail: &'a str,
}

/// The cluster's upgrade switch as read under the policy row lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UpgradeSwitchState {
    pub generation: u64,
    pub enabled: bool,
}

/// What [`UpgradeSwitch::disable_if`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SwitchWrite {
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
pub trait UpgradeSwitch: Sync {
    type Error: fmt::Display + Send;

    /// Lock the policy row, read the switch and pass it to `decide`. When
    /// `decide` returns a change, turn upgrades off with it before the lock is
    /// released; otherwise write nothing. An error means the write may not
    /// have committed: the next call reads the row again under the lock.
    ///
    /// The write is a policy write like an operator's, so an implementation
    /// owes what one does:
    ///
    /// - Write through the policy store's typed setter in the transaction
    ///   that holds the row lock. That bumps the policy generation every
    ///   policy reader shares, so a disable fails a concurrent operator
    ///   write's generation precondition, which then has to read again, and
    ///   restarts any open campaign pass that fingerprints the generation.
    /// - Enqueue the policy reconcile an operator's policy write enqueues, in
    ///   the same transaction.
    /// - Invalidate the runtime policy cache
    ///   ([`crate::runtime_upgrade::RuntimePolicyCache::invalidate`]) after
    ///   the commit, and after a failed commit too, so admission stops
    ///   reading upgrades as on before the cache's TTL runs out.
    fn disable_if<F>(
        &self,
        decide: F,
    ) -> impl Future<Output = Result<SwitchWrite, Self::Error>> + Send
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send;
}

/// How often to try the disable write before giving up on this report.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DisableRetry {
    pub attempts: NonZeroU32,
    /// The wait between attempts.
    pub backoff: Duration,
}

/// What a reported failure did to the switch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisableOutcome {
    /// An ordinary restore failed; the switch wasn't read.
    NotAnUpgrade,
    /// This report turned upgrades off. `policy_changed_since_admission`
    /// says the policy was written after this restore was admitted, which may
    /// have been an operator re-enabling upgrades after an earlier disable.
    Disabled {
        admitted_generation: u64,
        generation: u64,
        policy_changed_since_admission: bool,
    },
    /// Upgrades were already off: a duplicate report, a concurrent failure
    /// that disabled first, an operator's disable, or this report's own
    /// write that committed but reported an error.
    AlreadyDisabled { generation: u64 },
}

/// No attempt confirmed the disable. Upgrades may still be on, or the last
/// write may have committed without saying so; a status read shows which,
/// and the next upgrade failure tries again either way.
#[derive(Debug, thiserror::Error)]
pub enum DisableError<E> {
    /// Every attempt failed. `last_generation` is the generation the last
    /// attempt to read the switch saw, if any did.
    #[error("couldn't disable upgrade on restore after {attempts} attempts: {source}")]
    Switch {
        attempts: NonZeroU32,
        last_generation: Option<u64>,
        source: E,
    },
    /// The switch reported writing nothing while upgrades were on, which
    /// breaks [`UpgradeSwitch::disable_if`]'s contract. Not retried: the
    /// same switch would answer the same way.
    #[error(
        "the upgrade switch wrote nothing while upgrade on restore was on at generation \
         {generation}"
    )]
    StillEnabled {
        attempts: NonZeroU32,
        generation: u64,
    },
}

/// Report a confirmed restore failure to the circuit breaker. Any upgrade
/// failure turns upgrades off if they're on; an ordinary failure leaves the
/// switch alone. A failed write is retried as `retry` says. When no attempt
/// succeeds, the error is returned with upgrades possibly still on, and the
/// next upgrade failure tries again. Every upgrade failure emits its
/// [`AutoDisableAlert`], whatever the outcome.
pub async fn disable_restore_upgrades_on_failure<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
    retry: DisableRetry,
) -> Result<DisableOutcome, DisableError<S::Error>> {
    let result = disable(switch, failure, retry).await;
    if let Some(alert) = AutoDisableAlert::for_report(failure, &result) {
        alert.emit();
    }
    result
}

async fn disable<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
    retry: DisableRetry,
) -> Result<DisableOutcome, DisableError<S::Error>> {
    let RestoreKind::Upgrade {
        admitted_generation,
    } = failure.kind
    else {
        return Ok(DisableOutcome::NotAnUpgrade);
    };
    let change = |policy_changed| PolicyChange {
        // The store records only users as actors; the reason names the
        // breaker.
        actor: None,
        reason: disable_reason(
            failure.sandbox_id,
            admitted_generation,
            policy_changed,
            failure.detail,
        ),
    };
    let unchanged = change(false);
    let changed = change(true);
    // The generation the last attempt to read the switch saw, if any did.
    let observed = Mutex::new(None);
    let mut attempt = NonZeroU32::MIN;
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
            Err(err) if attempt < retry.attempts => {
                tracing::warn!(
                    sandbox_id = %failure.sandbox_id,
                    admitted_generation,
                    attempt = attempt.get(),
                    error = %err,
                    "disabling upgrade on restore failed; retrying"
                );
                tokio::time::sleep(retry.backoff).await;
                attempt = attempt.saturating_add(1);
            }
            Err(source) => {
                return Err(DisableError::Switch {
                    attempts: attempt,
                    last_generation: *observed.lock().unwrap_or_else(|e| e.into_inner()),
                    source,
                });
            }
        }
    };
    match write {
        SwitchWrite::Disabled {
            previous_generation,
            generation,
        } => Ok(DisableOutcome::Disabled {
            admitted_generation,
            generation,
            policy_changed_since_admission: previous_generation != admitted_generation,
        }),
        SwitchWrite::Unchanged(state) if state.enabled => Err(DisableError::StillEnabled {
            attempts: attempt,
            generation: state.generation,
        }),
        SwitchWrite::Unchanged(state) => Ok(DisableOutcome::AlreadyDisabled {
            generation: state.generation,
        }),
    }
}

/// The `outcome` field of the alert event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AlertOutcome {
    Disabled,
    AlreadyDisabled,
    DisableFailed,
}

impl AlertOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::AlreadyDisabled => "already_disabled",
            Self::DisableFailed => "disable_failed",
        }
    }

    /// Warn when upgrades are off, error when they may still be on.
    pub fn level(self) -> tracing::Level {
        match self {
            Self::Disabled | Self::AlreadyDisabled => tracing::Level::WARN,
            Self::DisableFailed => tracing::Level::ERROR,
        }
    }

    /// The operator's next step.
    pub fn guidance(self) -> &'static str {
        match self {
            Self::Disabled => {
                "Upgrade on restore is now off for this cluster. Restores that need no upgrade \
                 are unaffected, but sandboxes suspended on a blocked runtime environment can't \
                 restore until it's re-enabled. Investigate the failure before re-enabling."
            }
            Self::AlreadyDisabled => {
                "Upgrade on restore was already off for this cluster. Restores that need no \
                 upgrade are unaffected, but sandboxes suspended on a blocked runtime \
                 environment can't restore until it's re-enabled. Investigate the failure \
                 before re-enabling."
            }
            Self::DisableFailed => {
                "Upgrade on restore may still be on for this cluster, and the next upgrade \
                 failure tries again. Turn it off by hand to stop further upgrade restores; \
                 sandboxes suspended on a blocked runtime environment then can't restore until \
                 it's re-enabled."
            }
        }
    }
}

/// What the breaker tells operators about one upgrade failure report; the
/// module documentation lists the event fields it becomes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AutoDisableAlert {
    pub outcome: AlertOutcome,
    pub sandbox_id: SandboxId,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub failure_reason: String,
    pub admitted_generation: u64,
    /// After the disable, the one upgrades were already off at, or the last
    /// one a failed attempt read.
    pub generation: Option<u64>,
    pub policy_changed_since_admission: Option<bool>,
    /// Disable attempts made, for `disable_failed`.
    pub attempts: Option<u32>,
    pub error: Option<String>,
}

impl AutoDisableAlert {
    /// The alert for a report's result, or `None` for an ordinary failure.
    pub fn for_report<E: fmt::Display>(
        failure: &RestoreFailure<'_>,
        result: &Result<DisableOutcome, DisableError<E>>,
    ) -> Option<Self> {
        let RestoreKind::Upgrade {
            admitted_generation,
        } = failure.kind
        else {
            return None;
        };
        let changed = |generation: u64| generation != admitted_generation;
        let (outcome, generation, attempts) = match result {
            Ok(DisableOutcome::NotAnUpgrade) => return None,
            Ok(DisableOutcome::Disabled { generation, .. }) => {
                (AlertOutcome::Disabled, Some(*generation), None)
            }
            Ok(DisableOutcome::AlreadyDisabled { generation }) => {
                (AlertOutcome::AlreadyDisabled, Some(*generation), None)
            }
            Err(DisableError::Switch {
                attempts,
                last_generation,
                ..
            }) => (
                AlertOutcome::DisableFailed,
                *last_generation,
                Some(*attempts),
            ),
            Err(DisableError::StillEnabled {
                attempts,
                generation,
            }) => (
                AlertOutcome::DisableFailed,
                Some(*generation),
                Some(*attempts),
            ),
        };
        let policy_changed = match result {
            Ok(DisableOutcome::Disabled {
                policy_changed_since_admission,
                ..
            }) => Some(*policy_changed_since_admission),
            _ => generation.map(changed),
        };
        Some(Self {
            outcome,
            sandbox_id: failure.sandbox_id,
            activation_attempt_id: failure.activation_attempt_id,
            failure_reason: bounded(failure.detail, FAILURE_REASON_MAX_CHARS),
            admitted_generation,
            generation,
            policy_changed_since_admission: policy_changed,
            attempts: attempts.map(NonZeroU32::get),
            error: result.as_ref().err().map(ToString::to_string),
        })
    }

    /// Emit the alert event at its outcome's level. Unknown fields are left
    /// out rather than recorded empty.
    fn emit(&self) {
        macro_rules! alert {
            ($level:ident) => {
                tracing::$level!(
                    target: AUTO_DISABLE_TARGET,
                    event = AUTO_DISABLE_EVENT,
                    outcome = self.outcome.as_str(),
                    sandbox_id = %self.sandbox_id,
                    activation_attempt_id = self.activation_attempt_id.map(tracing::field::display),
                    failure_reason = self.failure_reason.as_str(),
                    admitted_generation = self.admitted_generation,
                    generation = self.generation,
                    policy_changed_since_admission = self.policy_changed_since_admission,
                    attempts = self.attempts,
                    error = self.error.as_deref(),
                    guidance = self.outcome.guidance(),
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

/// The audit reason a disable records: the sandbox, the admission
/// generation, whether the policy changed since, and the failure, cut to the
/// schema's bound. The failure detail goes last, so truncation only ever
/// shortens it.
fn disable_reason(
    sandbox_id: SandboxId,
    admitted_generation: u64,
    policy_changed_since_admission: bool,
    detail: &str,
) -> PolicyChangeReason {
    let changed = if policy_changed_since_admission {
        " (the policy changed after that, possibly an operator re-enable; disabled anyway \
         because the change can't be told apart)"
    } else {
        ""
    };
    let reason = format!(
        "restore upgrades disabled automatically: sandbox {sandbox_id}'s upgrade restore, \
         admitted at policy generation {admitted_generation}{changed}, failed: {detail}"
    );
    PolicyChangeReason::new(bounded(&reason, PolicyChangeReason::MAX_CHARS))
        .expect("the reason is non-empty, NUL-free and bounded to MAX_CHARS")
}

#[cfg(test)]
mod tests;
