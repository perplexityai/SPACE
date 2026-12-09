//! Verification rounds against the binding's accepted assignment. A new round
//! takes a fresh observation; callers of one round share it, and once it is
//! final it is replayed as is. The last few rounds live in this process's
//! memory only; an older or out-of-order one is refused as stale, never
//! answered from current state. A round counts only while it is swept or once
//! it is observed, so one that ended without an observation leaves no later
//! issued round stale.

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, Shared};
use tokio::sync::oneshot;

use super::{BoundSlots, FirewallSync};
use crate::proto::{
    FirewallRulesCensus, FirewallRulesCensusGap, FirewallRulesCensusGapKind,
    FirewallRulesObservation, FirewallRulesSlotEvidence, FirewallRulesSlotOutcome,
    FirewallRulesSlotReason,
};
use crate::slot_pool::firewall_rules::observe::{
    Apply, CensusGap, Failure, Refusal, SWEEP, SlotEvidence, SlotOutcome, Unknown,
};
use crate::slot_pool::{FirewallObservation, NetworkPool, NotRunnable, SlotTarget};

/// Rounds kept for replay.
const RETAINED: usize = 8;

/// One round's answer.
#[derive(Debug)]
pub(crate) struct Observed {
    pub round: u64,
    pub answer: Result<FirewallObservation, Refusal>,
}

impl Observed {
    /// The answer in the Report's terms under `manager_epoch`, or why there is
    /// none. Sandbox IDs and namespace identities stay local.
    pub(crate) fn evidence(&self, manager_epoch: u64) -> Result<FirewallRulesObservation, String> {
        let observation = self.answer.as_ref().map_err(ToString::to_string)?;
        let census = match observation.census.complete() {
            true => FirewallRulesCensus::Complete,
            false => FirewallRulesCensus::Incomplete,
        };
        Ok(FirewallRulesObservation {
            node_id: observation.node_id.to_string(),
            round: Some(self.round),
            assignment_generation: Some(observation.generation),
            revision_id: observation.revision_id.to_string(),
            manager_epoch: Some(manager_epoch),
            census: census.into(),
            census_gaps: observation.census.gaps.iter().map(gap).collect(),
            slots: observation.slots.iter().map(slot).collect(),
            // Namespaces no slot names play no part in the census.
            extra_namespaces: Some(0),
            install_refused: String::new(),
        })
    }
}

fn gap(gap: &CensusGap) -> FirewallRulesCensusGap {
    use FirewallRulesCensusGapKind as Kind;
    let (kind, slot_id) = match *gap {
        CensusGap::InventoryFailed => (Kind::InventoryFailed, None),
        CensusGap::Missing { slot_id } => (Kind::Missing, Some(slot_id)),
        CensusGap::Unread { slot_id } => (Kind::Unread, Some(slot_id)),
    };
    FirewallRulesCensusGap {
        kind: kind.into(),
        slot_id,
    }
}

fn slot(slot: &SlotEvidence) -> FirewallRulesSlotEvidence {
    use FirewallRulesSlotOutcome as Outcome;
    use FirewallRulesSlotReason as Reason;
    let mut error = String::new();
    let (outcome, reason) = match &slot.outcome {
        SlotOutcome::Verified => (Outcome::Verified, Reason::Unspecified),
        SlotOutcome::Applying => (Outcome::Applying, Reason::Unspecified),
        SlotOutcome::Failed(Failure::RulesMismatch) => (Outcome::Failed, Reason::RulesMismatch),
        SlotOutcome::Failed(Failure::InstallRefused { error: refused }) => {
            error.clone_from(refused);
            (Outcome::Failed, Reason::InstallRefused)
        }
        SlotOutcome::Unknown(unknown) => (
            Outcome::Unknown,
            match unknown {
                Unknown::Ineligible => Reason::Ineligible,
                Unknown::NamespaceMissing => Reason::NamespaceMissing,
                Unknown::NamespaceUnreadable => Reason::NamespaceUnreadable,
                Unknown::TableUnreadable => Reason::TableUnreadable,
                Unknown::Unconfirmed => Reason::Unconfirmed,
            },
        ),
    };
    FirewallRulesSlotEvidence {
        slot_id: Some(slot.slot_id),
        slot_generation: Some(slot.target.slot_generation),
        outcome: outcome.into(),
        reason: reason.into(),
        error,
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum RoundRefused {
    #[error("the round is no longer retained, or older than the newest")]
    Stale,
    #[error("the round was asked for generation {generation}")]
    Conflict { generation: u64 },
}

#[derive(Default)]
pub(super) struct Rounds {
    /// The newest round whose observation was taken.
    observed: Option<u64>,
    /// Admitted rounds whose sweeps haven't ended, evicted ones included.
    sweeping: BTreeSet<u64>,
    retained: VecDeque<Round>,
}

impl Rounds {
    /// A round up to this one is stale unless retained.
    fn newest(&self) -> Option<u64> {
        self.observed.max(self.sweeping.last().copied())
    }
}

/// A sweep's hold on its round, released however the sweep ends.
struct Sweeping<'a> {
    rounds: &'a Mutex<Rounds>,
    round: u64,
    observed: bool,
}

impl Drop for Sweeping<'_> {
    fn drop(&mut self) {
        let mut rounds = lock(self.rounds);
        if self.observed {
            rounds.observed = rounds.observed.max(Some(self.round));
        }
        rounds.sweeping.remove(&self.round);
    }
}

struct Round {
    round: u64,
    generation: u64,
    observed: Answer,
}

/// Resolves once the round's observation is final; a clone shares it.
pub(crate) type Answer = Shared<BoxFuture<'static, Arc<Observed>>>;

impl FirewallSync {
    /// `round`'s observation of `generation`, taken once for this process.
    /// Admitted before it is awaited.
    pub(crate) fn observe(
        self: &Arc<Self>,
        pool: &Arc<NetworkPool>,
        generation: u64,
        round: u64,
    ) -> Result<Answer, RoundRefused> {
        let (send, observed) = {
            let mut rounds = lock(&self.rounds);
            match rounds.retained.iter().find(|kept| kept.round == round) {
                Some(kept) if kept.generation != generation => {
                    return Err(RoundRefused::Conflict {
                        generation: kept.generation,
                    });
                }
                Some(kept) => return Ok(kept.observed.clone()),
                None if rounds.newest().is_some_and(|newest| round <= newest) => {
                    return Err(RoundRefused::Stale);
                }
                None => {}
            }
            let (send, receive) = oneshot::channel();
            let observed = answer(round, receive);
            rounds.sweeping.insert(round);
            rounds.retained.push_back(Round {
                round,
                generation,
                observed: observed.clone(),
            });
            if rounds.retained.len() > RETAINED {
                rounds.retained.pop_front();
            }
            (send, observed)
        };
        self.sweep(pool, generation, round, send);
        Ok(observed)
    }

    /// A tracked task, so a cancelled caller can't strand the round; sweeps
    /// run one at a time, after the generation's pass, and one whose round was
    /// evicted while it waited never runs, since nobody can join it once its
    /// entry is gone.
    fn sweep(
        self: &Arc<Self>,
        pool: &Arc<NetworkPool>,
        generation: u64,
        round: u64,
        send: oneshot::Sender<Arc<Observed>>,
    ) {
        let (sync, reader) = (self.clone(), pool.clone());
        pool.task_tracker.spawn(async move {
            let mut sweeping = Sweeping {
                rounds: &sync.rounds,
                round,
                observed: false,
            };
            // Else a slot the pass is about to reach reads applying, or a mismatch
            // it just retried does each round.
            sync.settle(generation).await;
            let _serial = sync.sweeps.lock().await;
            if !lock(&sync.rounds)
                .retained
                .iter()
                .any(|kept| kept.round == round)
            {
                return;
            }
            let (host, nft) = (sync.fixture.host.clone(), sync.fixture.nft.clone());
            let pending = sync.clone();
            let applying = move |slot_id: u32, target: &SlotTarget| {
                pending.applying(generation, slot_id, target)
            };
            // The record names the node.
            let answer = match sync.assignments.current() {
                Ok(Some(accepted)) => {
                    reader
                        .observe_firewall_rules_with(
                            &sync.assignments,
                            (accepted.node_id, generation),
                            host,
                            nft,
                            applying,
                            SWEEP,
                        )
                        .await
                }
                Ok(None) => Err(Refusal::Assignment(NotRunnable::NoAssignment)),
                Err(unavailable) => Err(Refusal::Assignment(unavailable.into())),
            };
            summarize(round, &answer);
            // Released before the answer, so its callers see the watermark it leaves.
            sweeping.observed = answer.is_ok();
            drop(sweeping);
            if send.send(Arc::new(Observed { round, answer })).is_err() {
                tracing::debug!(round, "firewall observation round was evicted while it ran");
            }
        });
    }

    /// Pending when the live binding has this generation armed and its pass
    /// still to run on `target`, else the slot's remembered failed install of
    /// it. One borrow, so an install that just ended is seen as one or the other.
    pub(super) fn applying(
        &self,
        generation: u64,
        slot_id: u32,
        target: &SlotTarget,
    ) -> Option<Apply> {
        if self.ended.is_cancelled() {
            return None;
        }
        let wanted = self.wanted.borrow();
        let wanted = wanted.as_ref().filter(|w| w.generation == generation)?;
        let pending = match &wanted.pass {
            // Not listed yet: an `All` pass takes every eligible slot.
            None => match self.fixture.slots {
                #[cfg(test)]
                BoundSlots::One(bound) => bound == slot_id,
                BoundSlots::All => true,
            },
            Some(Ok(items)) => items.iter().any(|item| {
                item.slot_id == slot_id
                    && item.dispatch.is_none()
                    && item
                        .expected
                        .as_ref()
                        .is_none_or(|listed| listed.same_occupant(target))
            }),
            Some(Err(_)) => false,
        };
        if pending {
            return Some(Apply::Pending);
        }
        let refused = wanted.refused.get(&slot_id);
        refused.and_then(|(_, error)| error.clone().map(Apply::Refused))
    }
}

/// How many gaps a round's line names.
const GAPS_LOGGED: usize = 8;

/// One line per round: how many gaps of each kind and slots of each outcome
/// its census left, so a round that can't prove shows why without the slots.
fn summarize(round: u64, answer: &Result<FirewallObservation, Refusal>) {
    let observation = match answer {
        Ok(observation) => observation,
        Err(refusal) => {
            tracing::info!(round, %refusal, "firewall census refused");
            return;
        }
    };
    let gaps = |kind: fn(&CensusGap) -> bool| {
        observation
            .census
            .gaps
            .iter()
            .filter(|gap| kind(gap))
            .count()
    };
    let slots = |outcome: &dyn Fn(&SlotOutcome) -> bool| {
        (observation.slots.iter())
            .filter(|slot| outcome(&slot.outcome))
            .count()
    };
    let unknown = |reason| slots(&|outcome| *outcome == SlotOutcome::Unknown(reason));
    // The first few, so a census that didn't converge names where.
    let first_gaps: Vec<_> = (observation.census.gaps.iter().take(GAPS_LOGGED))
        .map(|gap| match gap {
            CensusGap::InventoryFailed => "inventory_failed".to_owned(),
            CensusGap::Missing { slot_id } => format!("{slot_id}:missing"),
            CensusGap::Unread { slot_id } => format!("{slot_id}:unread"),
        })
        .collect();
    tracing::info!(
        round,
        generation = observation.generation,
        complete = observation.census.complete(),
        reread = observation.reread,
        passes = observation.passes,
        stop = ?observation.stop,
        provisional = observation.provisional,
        first_gaps = first_gaps.join(","),
        inventory_failed = gaps(|gap| matches!(gap, CensusGap::InventoryFailed)),
        missing = gaps(|gap| matches!(gap, CensusGap::Missing { .. })),
        unread = gaps(|gap| matches!(gap, CensusGap::Unread { .. })),
        verified = slots(&|outcome| matches!(outcome, SlotOutcome::Verified)),
        applying = slots(&|outcome| matches!(outcome, SlotOutcome::Applying)),
        failed = slots(&|outcome| matches!(outcome, SlotOutcome::Failed(_))),
        ineligible = unknown(Unknown::Ineligible),
        namespace_missing = unknown(Unknown::NamespaceMissing),
        namespace_unreadable = unknown(Unknown::NamespaceUnreadable),
        table_unreadable = unknown(Unknown::TableUnreadable),
        unconfirmed = unknown(Unknown::Unconfirmed),
        "firewall census taken"
    );
}

/// Resolves to what the round's sweep sends, or `Unfinished` once it can't.
fn answer(round: u64, receive: oneshot::Receiver<Arc<Observed>>) -> Answer {
    let observed = async move {
        receive.await.unwrap_or_else(|_| {
            tracing::debug!(round, "firewall observation round did not finish");
            let answer = Err(Refusal::Unfinished);
            Arc::new(Observed { round, answer })
        })
    };
    observed.boxed().shared()
}

fn lock(rounds: &Mutex<Rounds>) -> std::sync::MutexGuard<'_, Rounds> {
    // Nothing panics while holding it.
    rounds
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
