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
    FirewallRulesObservation, FirewallRulesOrphans, FirewallRulesSlotEvidence,
    FirewallRulesSlotOutcome, FirewallRulesSlotReason,
};
use crate::service::orphan_inventory::{OrphanCount, OrphanInventory};
use crate::slot_pool::firewall_rules::observe::{
    CensusGap, Failure, Refusal, SWEEP_BUDGET, SlotEvidence, SlotOutcome, Unknown,
};
use crate::slot_pool::{FirewallObservation, NetworkPool, SlotTarget};

/// Rounds kept for replay.
const RETAINED: usize = 8;

/// One round's answer.
#[derive(Debug)]
pub(crate) struct Observed {
    pub round: u64,
    pub answer: Result<FirewallObservation, Refusal>,
    /// The orphan count when the observation was taken, so a replay carries
    /// the same one.
    pub orphans: Option<OrphanCount>,
}

impl Observed {
    /// The answer in the Report's terms under `manager_epoch`, or why there is
    /// none. Host paths and sandbox IDs stay local.
    pub(crate) fn evidence(&self, manager_epoch: u64) -> Result<FirewallRulesObservation, String> {
        let observation = self.answer.as_ref().map_err(ToString::to_string)?;
        let census = match observation.census.complete() {
            true => FirewallRulesCensus::Complete,
            false => FirewallRulesCensus::Incomplete,
        };
        let (census_gaps, extra_namespaces) = gaps(&observation.census.gaps);
        Ok(FirewallRulesObservation {
            node_id: observation.node_id.to_string(),
            round: Some(self.round),
            assignment_generation: Some(observation.generation),
            revision_id: observation.revision_id.to_string(),
            manager_epoch: Some(manager_epoch),
            census: census.into(),
            census_gaps,
            slots: observation.slots.iter().map(slot).collect(),
            extra_namespaces: Some(extra_namespaces),
            orphans: self.orphans.map(|orphans| FirewallRulesOrphans {
                count: Some(orphans.count),
                scan_started_at_unix_ms: Some(orphans.scan_started_at_unix_ms),
            }),
        })
    }
}

/// The Report's gaps, and its count of extra namespaces: each listed extra,
/// plus each one a truncation left out.
fn gaps(gaps: &[CensusGap]) -> (Vec<FirewallRulesCensusGap>, u64) {
    use FirewallRulesCensusGapKind as Kind;
    let (mut listed, mut extra) = (Vec::new(), 0);
    for gap in gaps {
        let (kind, slot_id) = match *gap {
            CensusGap::InventoryFailed => (Kind::InventoryFailed, None),
            CensusGap::Unowned => (Kind::Unowned, None),
            CensusGap::ListingFailed => (Kind::ListingFailed, None),
            CensusGap::Missing { slot_id } => (Kind::Missing, Some(slot_id)),
            CensusGap::Unread { slot_id } => (Kind::Unread, Some(slot_id)),
            CensusGap::Extra { .. } => {
                extra += 1;
                continue;
            }
            CensusGap::Truncated { omitted } => {
                extra += omitted;
                continue;
            }
        };
        listed.push(FirewallRulesCensusGap {
            kind: kind.into(),
            slot_id,
        });
    }
    (listed, extra)
}

fn slot(slot: &SlotEvidence) -> FirewallRulesSlotEvidence {
    use FirewallRulesSlotOutcome as Outcome;
    use FirewallRulesSlotReason as Reason;
    let (outcome, reason) = match slot.outcome {
        SlotOutcome::Verified => (Outcome::Verified, Reason::Unspecified),
        SlotOutcome::Applying => (Outcome::Applying, Reason::Unspecified),
        SlotOutcome::Failed(Failure::RulesMismatch) => (Outcome::Failed, Reason::RulesMismatch),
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
        orphans: &OrphanInventory,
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
        self.sweep(pool, orphans.clone(), generation, round, send);
        Ok(observed)
    }

    /// A tracked task, so a cancelled caller can't strand the round; sweeps
    /// run one at a time, after the generation's pass, and one whose round was
    /// evicted while it waited never runs, since nobody can join it once its
    /// entry is gone.
    fn sweep(
        self: &Arc<Self>,
        pool: &Arc<NetworkPool>,
        orphans: OrphanInventory,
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
            let request = (sync.fixture.node_id, generation);
            let answer = reader
                .observe_firewall_rules_with(
                    &sync.assignments,
                    request,
                    host,
                    nft,
                    applying,
                    SWEEP_BUDGET,
                )
                .await;
            // Released before the answer, so its callers see the watermark it leaves.
            sweeping.observed = answer.is_ok();
            drop(sweeping);
            let orphans = orphans.last_count();
            let observed = Observed {
                round,
                answer,
                orphans,
            };
            if send.send(Arc::new(observed)).is_err() {
                tracing::debug!(round, "firewall observation round was evicted while it ran");
            }
        });
    }

    /// The live binding has this generation armed and its pass still to run
    /// on `target`.
    pub(super) fn applying(&self, generation: u64, slot_id: u32, target: &SlotTarget) -> bool {
        if self.ended.is_cancelled() {
            return false;
        }
        let wanted = self.wanted.borrow();
        let Some(wanted) = wanted.as_ref().filter(|w| w.generation == generation) else {
            return false;
        };
        match &wanted.pass {
            // Not listed yet: an `All` pass takes every eligible slot.
            None => match self.fixture.slots {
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
        }
    }
}

/// Resolves to what the round's sweep sends, or `Unfinished` once it can't.
fn answer(round: u64, receive: oneshot::Receiver<Arc<Observed>>) -> Answer {
    let observed = async move {
        receive.await.unwrap_or_else(|_| {
            tracing::debug!(round, "firewall observation round did not finish");
            let answer = Err(Refusal::Unfinished);
            Arc::new(Observed {
                round,
                answer,
                orphans: None,
            })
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
