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
//! The disable is best effort: each confirmed upgrade failure makes one
//! [`UpgradeSwitch::disable_if`] call, and nothing is retried. A call that
//! fails before it writes leaves upgrades as they were. A write that reports
//! an error may or may not have committed, so it's reported as unconfirmed,
//! never as still on. Either way, if upgrades are still on, the next
//! confirmed upgrade failure tries again. What happens to the failed sandbox
//! doesn't depend on whether the disable landed.
//!
//! Every upgrade failure report emits two [`AUTO_DISABLE_EVENT`] events on
//! [`AUTO_DISABLE_TARGET`] for operator alerting, sharing one `report_id`:
//! `disabling` before the switch is called, then one outcome event. An
//! ordinary failure emits none. The `outcome` values and levels are:
//!
//! - `disabling` (warn): a confirmed upgrade restore failure; the disable is
//!   starting, so operators hear of it even if the outcome event never comes.
//! - `disabled` (warn): this report turned upgrades off.
//! - `already_disabled` (warn): upgrades were already off.
//! - `disable_failed` (error): this report wrote nothing, and upgrades may
//!   still be on.
//! - `disable_unconfirmed` (error): the write reported an error, so upgrades
//!   may be off or still on.
//!
//! The fields are the monitor contract. These are always present:
//!
//! - `report_id`, `outcome`, `sandbox_id`, `guidance` (the operator's next
//!   step) and `failure_reason` (at most [`FAILURE_REASON_MAX_CHARS`]
//!   characters), as strings.
//! - `admitted_generation`, as a number.
//!
//! These are present only when known, and absent otherwise:
//!
//! - `activation_attempt_id`, a string, when the restore path has one.
//! - `generation`, a number, on outcome events whose call read the switch:
//!   the policy generation after the disable, or the one it read. Every
//!   disable bumps it, so each disable, a second one after an operator
//!   re-enable included, carries a distinct value.
//! - `policy_changed_since_admission`, a boolean, present whenever
//!   `generation` is. It's always `true` for `already_disabled`, since
//!   upgrades were on at admission and turning them off bumped the
//!   generation.
//! - `error`, a string, only for `disable_failed` and `disable_unconfirmed`.
//!
//! Delivery is best effort, with no guarantee. A process that stops after
//! `disabling` and before the outcome event leaves the outcome unknown, and
//! one that stops earlier, or a caller that drops the future, may emit
//! nothing, whether or not a write committed. Callers drive the report to
//! completion, for example in a detached task; the future is `Send` for
//! that. The policy row is durable state an operator can inspect: a disable
//! leaves it off, with a bumped generation and the breaker's reason, until
//! the next policy write, a re-enable included, replaces the reason.
//!
//! Nothing calls it yet. The store-backed [`UpgradeSwitch`] and the restore
//! path that reports failures with the generation they were admitted at land
//! together with that wiring.

use std::fmt;
use std::future::Future;
use std::sync::Mutex;

use pplx_space_runtime_environment_policy_store::{PolicyChange, PolicyChangeReason};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use uuid::Uuid;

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
    /// released; otherwise write nothing. An error after `decide` returned a
    /// change leaves it unknown whether the write committed.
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
    /// that disabled first, or an operator's disable.
    AlreadyDisabled { generation: u64 },
}

/// The disable didn't land, or wasn't confirmed to.
#[derive(Debug, thiserror::Error)]
pub enum DisableError<E> {
    /// The call failed before it wrote anything. `generation` is the one it
    /// read, if it got that far.
    #[error("couldn't disable upgrade on restore: {source}")]
    NotWritten { generation: Option<u64>, source: E },
    /// The switch reported writing nothing while upgrades were on, which
    /// breaks [`UpgradeSwitch::disable_if`]'s contract.
    #[error(
        "the upgrade switch wrote nothing while upgrade on restore was on at generation \
         {generation}"
    )]
    StillEnabled { generation: u64 },
    /// The write, decided on upgrades being on at `generation`, reported an
    /// error. It may or may not have committed.
    #[error(
        "disabling upgrade on restore at generation {generation} reported an error and may or \
         may not have committed: {source}"
    )]
    Unconfirmed { generation: u64, source: E },
}

/// Report a confirmed restore failure to the circuit breaker. Any upgrade
/// failure turns upgrades off if they're on, with one call to `switch` and no
/// retry; an ordinary failure leaves the switch alone. Every upgrade failure
/// emits its `disabling` alert before the call and its outcome alert after.
pub async fn disable_restore_upgrades_on_failure<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
) -> Result<DisableOutcome, DisableError<S::Error>> {
    let RestoreKind::Upgrade {
        admitted_generation,
    } = failure.kind
    else {
        return Ok(DisableOutcome::NotAnUpgrade);
    };
    let report_id = Uuid::now_v7();
    AutoDisableAlert::disabling(report_id, failure, admitted_generation).emit();
    let result = disable(switch, failure, admitted_generation).await;
    if let Some(alert) = AutoDisableAlert::for_report(report_id, failure, &result) {
        alert.emit();
    }
    result
}

async fn disable<S: UpgradeSwitch>(
    switch: &S,
    failure: &RestoreFailure<'_>,
    admitted_generation: u64,
) -> Result<DisableOutcome, DisableError<S::Error>> {
    let reason = |policy_changed| {
        disable_reason(
            failure.sandbox_id,
            admitted_generation,
            policy_changed,
            failure.detail,
        )
    };
    // The switch as the call read it, if it got that far.
    let observed = Mutex::new(None);
    let result = switch
        .disable_if(|state| {
            *observed.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
            state.enabled.then(|| PolicyChange {
                // The store records only users as actors; the reason names
                // the breaker.
                actor: None,
                reason: reason(state.generation != admitted_generation),
            })
        })
        .await;
    let read = *observed.lock().unwrap_or_else(|e| e.into_inner());
    let write = match (result, read) {
        (Ok(write), _) => write,
        // Only an enabled read leads to a write.
        (Err(source), Some(state)) if state.enabled => {
            return Err(DisableError::Unconfirmed {
                generation: state.generation,
                source,
            });
        }
        (Err(source), read) => {
            return Err(DisableError::NotWritten {
                generation: read.map(|state| state.generation),
                source,
            });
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
    Disabling,
    Disabled,
    AlreadyDisabled,
    DisableFailed,
    DisableUnconfirmed,
}

impl AlertOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabling => "disabling",
            Self::Disabled => "disabled",
            Self::AlreadyDisabled => "already_disabled",
            Self::DisableFailed => "disable_failed",
            Self::DisableUnconfirmed => "disable_unconfirmed",
        }
    }

    /// Warn when upgrades are off or the disable is starting, error when
    /// they may still be on.
    pub fn level(self) -> tracing::Level {
        match self {
            Self::Disabling | Self::Disabled | Self::AlreadyDisabled => tracing::Level::WARN,
            Self::DisableFailed | Self::DisableUnconfirmed => tracing::Level::ERROR,
        }
    }

    /// The operator's next step.
    pub fn guidance(self) -> &'static str {
        match self {
            Self::Disabling => {
                "An upgrade restore failed, so upgrade on restore is being turned off for this \
                 cluster. An event with the same report_id gives the outcome; if none follows, \
                 check whether upgrade on restore is off."
            }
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
            Self::DisableUnconfirmed => {
                "Turning upgrade on restore off reported an error, so it may be off or still on \
                 for this cluster. Check its state, and if it's still on, turn it off by hand to \
                 stop further upgrade restores; sandboxes suspended on a blocked runtime \
                 environment then can't restore until it's re-enabled."
            }
        }
    }
}

/// What the breaker tells operators about one upgrade failure report; the
/// module documentation lists the event fields it becomes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AutoDisableAlert {
    /// Shared by a report's `disabling` and outcome events.
    pub report_id: Uuid,
    pub outcome: AlertOutcome,
    pub sandbox_id: SandboxId,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub failure_reason: String,
    pub admitted_generation: u64,
    /// After the disable, or the one the call read.
    pub generation: Option<u64>,
    pub policy_changed_since_admission: Option<bool>,
    pub error: Option<String>,
}

impl AutoDisableAlert {
    /// The `disabling` alert an upgrade failure emits before the switch is
    /// called.
    pub fn disabling(
        report_id: Uuid,
        failure: &RestoreFailure<'_>,
        admitted_generation: u64,
    ) -> Self {
        Self {
            report_id,
            outcome: AlertOutcome::Disabling,
            sandbox_id: failure.sandbox_id,
            activation_attempt_id: failure.activation_attempt_id,
            failure_reason: bounded(failure.detail, FAILURE_REASON_MAX_CHARS),
            admitted_generation,
            generation: None,
            policy_changed_since_admission: None,
            error: None,
        }
    }

    /// The outcome alert for a report's result, or `None` for an ordinary
    /// failure.
    pub fn for_report<E: fmt::Display>(
        report_id: Uuid,
        failure: &RestoreFailure<'_>,
        result: &Result<DisableOutcome, DisableError<E>>,
    ) -> Option<Self> {
        let RestoreKind::Upgrade {
            admitted_generation,
        } = failure.kind
        else {
            return None;
        };
        let (outcome, generation) = match result {
            Ok(DisableOutcome::NotAnUpgrade) => return None,
            Ok(DisableOutcome::Disabled { generation, .. }) => {
                (AlertOutcome::Disabled, Some(*generation))
            }
            Ok(DisableOutcome::AlreadyDisabled { generation }) => {
                (AlertOutcome::AlreadyDisabled, Some(*generation))
            }
            Err(DisableError::NotWritten { generation, .. }) => {
                (AlertOutcome::DisableFailed, *generation)
            }
            Err(DisableError::StillEnabled { generation }) => {
                (AlertOutcome::DisableFailed, Some(*generation))
            }
            Err(DisableError::Unconfirmed { generation, .. }) => {
                (AlertOutcome::DisableUnconfirmed, Some(*generation))
            }
        };
        let policy_changed = match result {
            Ok(DisableOutcome::Disabled {
                policy_changed_since_admission,
                ..
            }) => Some(*policy_changed_since_admission),
            _ => generation.map(|generation| generation != admitted_generation),
        };
        Some(Self {
            outcome,
            generation,
            policy_changed_since_admission: policy_changed,
            error: result.as_ref().err().map(ToString::to_string),
            ..Self::disabling(report_id, failure, admitted_generation)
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
                    report_id = %self.report_id,
                    outcome = self.outcome.as_str(),
                    sandbox_id = %self.sandbox_id,
                    activation_attempt_id = self.activation_attempt_id.map(tracing::field::display),
                    failure_reason = self.failure_reason.as_str(),
                    admitted_generation = self.admitted_generation,
                    generation = self.generation,
                    policy_changed_since_admission = self.policy_changed_since_admission,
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
