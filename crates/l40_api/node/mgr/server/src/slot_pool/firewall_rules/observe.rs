//! Reads what every slot's sandbox namespace enforces now against the accepted
//! assignment, writing nothing to nft. The census covers the slots the pool
//! knows: the host's netns directory also holds namespaces node-manager
//! doesn't own, such as CNI's, so an entry no slot names plays no part.
//! A sweep starts no read past [`SWEEP_BUDGET`], and one read can take two nft
//! probes, so it ends within about 70 s of its start; a slot left then is
//! unread.
//! Each reading is revalidated after the last one while its namespace is still
//! pinned, since a released namespace's inode is soon reused. A busy pool
//! changes some slot during almost every pass, so each slot that changed, or
//! that no reading reached at its final lifecycle, is read again and the final
//! checks taken again, up to [`REREAD_PASSES`] times within the same budget;
//! every other reading is revalidated each time. A sweep so holds one
//! descriptor per eligible slot, its latest reading's, until its final checks,
//! at most
//! [`crate::net::MAX_IPV4_NETWORK_SLOTS`] (16,383) at once, counted against
//! the open-file limit node-manager shares with its other work, which nothing
//! here raises. A pin refused for lack of descriptors leaves its slot unread;
//! a slot pinned at the limit can still fail to run nft, and reads
//! `TableUnreadable`.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pplx_space_accounts::NodeId;
use pplx_space_firewall_rules_model::FirewallRuleRevision;
use uuid::Uuid;

use super::{
    Live, NamespaceIdentity, NotRunnable, SlotHost, SlotTarget, eligible, identity, pin, runnable,
    same_lifecycle, unchanged,
};
use crate::firewall::assignment::FirewallAssignments;
use crate::firewall::rules::verify::{Verification, verify_with};
use crate::firewall::rules::{Nft, nft};
use crate::slot_pool::{NetworkPool, SlotRecord};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FirewallObservation {
    pub node_id: NodeId,
    pub generation: u64,
    pub revision_id: Uuid,
    pub census: Census,
    /// One per first-inventory record, in slot order, then one for each slot
    /// gap whose slot that inventory missed.
    pub slots: Vec<SlotEvidence>,
    /// Reads after the first pass's final checks; diagnostic only.
    pub reread: usize,
    /// Final checks taken again after the first; diagnostic only.
    pub passes: usize,
    /// Why the sweep stopped rereading; diagnostic only.
    pub stop: Stop,
    /// Slots left unconfirmed by a reread's mismatch, which churn alone
    /// doesn't leave; diagnostic only.
    pub provisional: usize,
}

/// Why a sweep stopped rereading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// Nothing was left that a reread could close.
    Converged,
    /// Its last pass still left slots to reread.
    Passes,
    /// It started no more reads.
    Deadline,
}

/// How long a sweep keeps starting reads: a healthy pool of the default 300 slots
/// takes a few seconds, and a sweep, even one queued behind another, ends well
/// within five minutes.
const SWEEP_BUDGET: Duration = Duration::from_secs(60);

/// How many times a sweep rereads the slots that changed and checks again. A
/// pass rereads only what changed during the one before: the expected changes
/// during one read times the slots read. At about 2.5 slot changes a second
/// and 0.11 s a read, each pass rereads about 0.28 of the one before, so a
/// sweep of 300 slots needs about five passes, and eight leave a margin. At
/// one change or more during each read the passes never shrink, and this
/// bound, not the budget, ends them.
const REREAD_PASSES: usize = 8;

/// How long a sweep starts reads, and how many passes it rereads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Sweep {
    pub budget: Duration,
    pub passes: usize,
}

pub(crate) const SWEEP: Sweep = Sweep {
    budget: SWEEP_BUDGET,
    passes: REREAD_PASSES,
};

/// Complete when every eligible record was read at its final lifecycle, its
/// namespace pinned and still the one its entry names. If the final inventory
/// fails, that is the only gap; otherwise each eligible record has at most
/// one, by slot. A `Missing` gap's slot reads `NamespaceMissing`, and an
/// `Unread` one's `Unconfirmed` or `NamespaceUnreadable`. A slot the final
/// inventory finds ineligible has no gap, and reads `Ineligible` there unless
/// a reading of it still stands. That is safe only while such a slot runs no
/// guest: a slot is Dirty only after its runtime stopped, a Leasing one has
/// none launched, and one is Quarantined in setup, before its launch, or in a
/// reset, after its runtime stopped. A change to `eligible` or to that order
/// must keep this true.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Census {
    pub gaps: Vec<CensusGap>,
}

impl Census {
    pub fn complete(&self) -> bool {
        self.gaps.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CensusGap {
    InventoryFailed,
    /// An eligible slot has no namespace.
    Missing {
        slot_id: u32,
    },
    /// No reading of an eligible slot stands, though its namespace isn't
    /// known to be missing: none was taken at its final lifecycle, its
    /// namespace couldn't be pinned, or it changed after the read.
    Unread {
        slot_id: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotEvidence {
    pub slot_id: u32,
    /// The namespace is set once it was pinned.
    pub target: SlotTarget,
    pub outcome: SlotOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlotOutcome {
    Verified,
    /// Mismatched while apply work for this target and generation was pending.
    Applying,
    Failed(Failure),
    Unknown(Unknown),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    RulesMismatch,
    /// An install of this generation failed on the slot and none has verified
    /// there since, with nft's error.
    InstallRefused {
        error: String,
    },
}

/// What the slot apply knows of a target that its table can't show.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Apply {
    /// Apply work for this target and generation is still to run.
    Pending,
    /// An install of this generation failed on the slot with this error, and
    /// none has verified there since.
    Refused(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unknown {
    /// Not a slot the apply takes, such as a transitional one.
    Ineligible,
    NamespaceMissing,
    NamespaceUnreadable,
    TableUnreadable,
    /// No reading stands: read but not shown unchanged at the end, or not
    /// read before the sweep's deadline.
    Unconfirmed,
}

/// Why no observation describes the requested generation.
#[derive(Clone, Debug, thiserror::Error)]
pub enum Refusal {
    #[error(transparent)]
    Assignment(#[from] NotRunnable),
    #[error("node-manager is shutting down")]
    ShuttingDown,
    /// The job panicked, or never ran.
    #[error("the observation job did not finish")]
    Unfinished,
}

/// An eligible slot the sweep reached, with its namespace pinned if it could be.
struct Reached {
    index: usize,
    record: SlotRecord,
    path: PathBuf,
    pinned: Option<(File, NamespaceIdentity)>,
    /// A reread's mismatch, which never stands.
    provisional: bool,
}

impl NetworkPool {
    /// Observes `generation` if it is still the accepted assignment for `node_id`.
    /// On a live host no slot is `Applying` or refused.
    pub async fn observe_firewall_rules(
        self: &Arc<Self>,
        assignments: &Arc<FirewallAssignments>,
        node_id: NodeId,
        generation: u64,
    ) -> Result<FirewallObservation, Refusal> {
        let (host, nft) = (Arc::new(Live), Arc::new(nft));
        let request = (node_id, generation);
        let not_applying = |_: u32, _: &SlotTarget| None;
        self.observe_firewall_rules_with(assignments, request, host, nft, not_applying, SWEEP)
            .await
    }

    /// `applying` says what the slot apply knows of a target; `sweep` is how
    /// long the sweep keeps starting reads and how often it rereads.
    pub(crate) async fn observe_firewall_rules_with(
        self: &Arc<Self>,
        assignments: &Arc<FirewallAssignments>,
        request: (NodeId, u64),
        host: Arc<dyn SlotHost>,
        nft: Arc<Nft<'static>>,
        applying: impl Fn(u32, &SlotTarget) -> Option<Apply> + Send + 'static,
        sweep: Sweep,
    ) -> Result<FirewallObservation, Refusal> {
        let (pool, assignments) = (self.clone(), assignments.clone());
        let job = move || {
            let deadline = Instant::now() + sweep.budget;
            let reader = Reader {
                host: &*host,
                nft: &*nft,
                applying: &applying,
                deadline,
            };
            observe_blocking(&pool, &assignments, request, &reader, sweep.passes)
        };
        // Nothing is written, so a panic is only a missing answer.
        match self.task_tracker.spawn_blocking(job).await {
            Ok(answer) => answer,
            Err(error) => {
                tracing::debug!(%error, "firewall observation job did not finish");
                Err(Refusal::Unfinished)
            }
        }
    }
}

/// What reading a slot takes, and when the sweep stops starting reads.
struct Reader<'a> {
    host: &'a dyn SlotHost,
    nft: &'a Nft<'a>,
    applying: &'a dyn Fn(u32, &SlotTarget) -> Option<Apply>,
    deadline: Instant,
}

impl Reader<'_> {
    /// An eligible record's evidence, and its reading unless the deadline
    /// passed first; `index` is where the evidence goes.
    ///
    /// A reread's mismatch is provisional: rereads follow changes, so they
    /// often find a slot leased since its last pass and before its launch's
    /// install, with no table yet or an older one, that the install then
    /// fixes at the same lifecycle. It reads unconfirmed and never stands,
    /// so it is reread and never proves; a slot that keeps older rules is
    /// called failed by the next round's first pass.
    fn reach(
        &self,
        revision: &FirewallRuleRevision,
        index: usize,
        record: SlotRecord,
        rereading: bool,
    ) -> (SlotEvidence, Option<Reached>) {
        let slot_id = record.info.slot;
        let mut target = SlotTarget::of(&record.info);
        if Instant::now() >= self.deadline {
            // Left unreached, so the census calls it unread.
            let outcome = SlotOutcome::Unknown(Unknown::Unconfirmed);
            return (
                SlotEvidence {
                    slot_id,
                    target,
                    outcome,
                },
                None,
            );
        }
        let path = self.host.namespace_path(&record.info);
        let applied = || (self.applying)(slot_id, &target);
        let (mut outcome, pinned) = read(revision, &path, self.nft, applied);
        let provisional = rereading && outcome == SlotOutcome::Failed(Failure::RulesMismatch);
        if provisional {
            outcome = SlotOutcome::Unknown(Unknown::Unconfirmed);
        }
        target.namespace = pinned.as_ref().map(|(_, namespace)| *namespace);
        let reached = Reached {
            index,
            record,
            path,
            pinned,
            provisional,
        };
        let evidence = SlotEvidence {
            slot_id,
            target,
            outcome,
        };
        (evidence, Some(reached))
    }
}

fn observe_blocking(
    pool: &NetworkPool,
    assignments: &FirewallAssignments,
    (node_id, generation): (NodeId, u64),
    reader: &Reader<'_>,
    passes: usize,
) -> Result<FirewallObservation, Refusal> {
    let desired = runnable(assignments.current(), node_id, generation)?;
    // An unread inventory reads nothing; the final one reports the gap.
    let records = pool.all_records().unwrap_or_default();
    let (mut slots, mut reached) = (Vec::with_capacity(records.len()), Vec::new());
    for record in records {
        // One job reads every slot, so shutdown and the deadline are checked
        // between them.
        if pool.shutdown_token.is_cancelled() {
            return Err(Refusal::ShuttingDown);
        }
        if !eligible(record.state, record.health, &record.info.sandbox_id) {
            slots.push(SlotEvidence {
                slot_id: record.info.slot,
                target: SlotTarget::of(&record.info),
                outcome: SlotOutcome::Unknown(Unknown::Ineligible),
            });
            continue;
        }
        let (evidence, read) = reader.reach(&desired.revision, slots.len(), record, false);
        slots.push(evidence);
        reached.extend(read);
    }
    reader.host.observed();
    let (mut census, mut changed) = finalize(pool, &mut reached, &mut slots);
    let (mut reread, mut passed) = (0, 0);
    let stop = loop {
        if changed.is_empty() {
            break Stop::Converged;
        }
        if Instant::now() >= reader.deadline {
            break Stop::Deadline;
        }
        if passed == passes {
            break Stop::Passes;
        }
        passed += 1;
        // Their earlier readings don't stand, so their pins are released first.
        let rereading: HashSet<_> = changed.iter().map(|record| record.info.slot).collect();
        reached.retain(|slot| !rereading.contains(&slot.record.info.slot));
        // Finalizing gave each of their slots an entry.
        let entries: HashMap<_, _> = (slots.iter().enumerate())
            .map(|(index, slot)| (slot.slot_id, index))
            .collect();
        for record in changed {
            if pool.shutdown_token.is_cancelled() {
                return Err(Refusal::ShuttingDown);
            }
            let Some(&index) = entries.get(&record.info.slot) else {
                continue;
            };
            let (evidence, read) = reader.reach(&desired.revision, index, record, true);
            if let Some(slot) = slots.get_mut(index) {
                *slot = evidence;
            }
            reread += usize::from(read.is_some());
            reached.extend(read);
        }
        reader.host.observed();
        (census, changed) = finalize(pool, &mut reached, &mut slots);
    };
    let unconfirmed = SlotOutcome::Unknown(Unknown::Unconfirmed);
    let provisional = (reached.iter())
        .filter(|slot| {
            slot.provisional && slots.get(slot.index).map(|e| &e.outcome) == Some(&unconfirmed)
        })
        .count();
    // Last, so readings of a superseded generation are never returned.
    runnable(assignments.current(), node_id, generation)?;
    Ok(FirewallObservation {
        node_id,
        generation,
        revision_id: desired.revision_id,
        census,
        slots,
        reread,
        passes: passed,
        stop,
        provisional,
    })
}

/// One slot's outcome through the read-only verifier, and the pin to keep.
fn read(
    revision: &FirewallRuleRevision,
    path: &Path,
    nft: &Nft<'_>,
    applied: impl Fn() -> Option<Apply>,
) -> (SlotOutcome, Option<(File, NamespaceIdentity)>) {
    let (netns, namespace) = match pin(path) {
        Ok(pinned) => pinned,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return (SlotOutcome::Unknown(Unknown::NamespaceMissing), None);
        }
        Err(error) => {
            tracing::debug!(path = %path.display(), %error, "cannot pin a namespace to observe");
            return (SlotOutcome::Unknown(Unknown::NamespaceUnreadable), None);
        }
    };
    let readback = verify_with(revision, &netns, nft);
    // Asked after the read, so work that finished during it isn't pending.
    let outcome = match (&readback, applied()) {
        // Only a failure whose readback didn't match is remembered, so a match
        // now is a later install's.
        (Verification::Match, _) => SlotOutcome::Verified,
        (_, Some(Apply::Refused(error))) => SlotOutcome::Failed(Failure::InstallRefused { error }),
        (Verification::Inconclusive(_), _) => SlotOutcome::Unknown(Unknown::TableUnreadable),
        (Verification::Mismatch(_), Some(Apply::Pending)) => SlotOutcome::Applying,
        (Verification::Mismatch(_), None) => SlotOutcome::Failed(Failure::RulesMismatch),
    };
    if readback != Verification::Match {
        tracing::debug!(path = %path.display(), ?readback, "observed firewall table differs");
    }
    (outcome, Some((netns, namespace)))
}

/// Judges the census on a final inventory, and leaves a reading only if its
/// slot and namespace are still the ones read; with the record there of each
/// slot gap a reread could close. Releases each reading no later check uses.
fn finalize(
    pool: &NetworkPool,
    reached: &mut Vec<Reached>,
    slots: &mut Vec<SlotEvidence>,
) -> (Census, Vec<SlotRecord>) {
    let now = pool.all_records().ok();
    let by_slot: HashMap<_, _> = now
        .iter()
        .flatten()
        .map(|record| (record.info.slot, record))
        .collect();
    // Each reading still at its slot's lifecycle, whether it stands, whether
    // its entry has since gone, and whether a reread could find it standing:
    // only a pinned reading's namespace is known to have changed.
    let mut readings = HashMap::with_capacity(reached.len());
    // Kept while it still stands, or still says how its eligible slot reads.
    let mut kept = Vec::with_capacity(reached.len());
    for slot in reached.iter() {
        let slot_id = slot.record.info.slot;
        let same_record = by_slot
            .get(&slot_id)
            .is_some_and(|now| same_lifecycle(now, &slot.record));
        // An unpinned namespace has no identity to compare, but can still be gone.
        let entry = match &slot.pinned {
            Some((_, namespace)) => unchanged(&slot.path, *namespace),
            None => Err(identity(std::fs::metadata(&slot.path))),
        };
        let stands = same_record && entry.is_ok() && !slot.provisional;
        // Unlinked since the read: missing, not merely unconfirmed.
        let gone = matches!(&entry, Err(Err(error)) if error.kind() == io::ErrorKind::NotFound);
        // A namespace that couldn't be pinned at this lifecycle is a fault a
        // reread would most likely repeat, so only a pinned reading is reread.
        let changed = slot.pinned.is_some() && !stands;
        if changed && let Some(evidence) = slots.get_mut(slot.index) {
            evidence.outcome = SlotOutcome::Unknown(Unknown::Unconfirmed);
        }
        if same_record {
            readings.insert(slot_id, (slot.index, stands, gone, changed));
        }
        let eligible_now = by_slot
            .get(&slot_id)
            .is_some_and(|now| eligible(now.state, now.health, &now.info.sandbox_id));
        kept.push(same_record && (stands || eligible_now));
    }
    // An unread inventory says nothing of any reading.
    if now.is_some() {
        let mut kept = kept.into_iter();
        reached.retain(|_| kept.next().unwrap_or(true));
    }
    let Some(now) = now else {
        let gaps = vec![CensusGap::InventoryFailed];
        return (Census { gaps }, Vec::new());
    };
    let (mut gaps, mut reread) = (Vec::new(), Vec::new());
    let mut entries: HashMap<_, _> = slots
        .iter()
        .enumerate()
        .map(|(i, s)| (s.slot_id, i))
        .collect();
    for record in now {
        let slot_id = record.info.slot;
        let reading = readings.get(&slot_id).copied();
        if !eligible(record.state, record.health, &record.info.sandbox_id) {
            // No gap, as for a slot that was never eligible: say so at the
            // final lifecycle, rather than leave a reading that didn't stand.
            // Safe only while an ineligible slot runs no guest; see `Census`.
            let stands = reading.is_some_and(|(_, stands, _, _)| stands);
            if !stands && let Some(slot) = entries.get(&slot_id).and_then(|&i| slots.get_mut(i)) {
                *slot = SlotEvidence {
                    slot_id,
                    target: SlotTarget::of(&record.info),
                    outcome: SlotOutcome::Unknown(Unknown::Ineligible),
                };
            }
            continue;
        }
        // Not read at its final lifecycle, so read it.
        let Some((index, stands, gone, changed)) = reading else {
            gaps.push(CensusGap::Unread { slot_id });
            account(slots, &mut entries, &record, Unknown::Unconfirmed);
            reread.push(record);
            continue;
        };
        let outcome = slots.get(index).map(|slot| &slot.outcome);
        if gone || outcome == Some(&SlotOutcome::Unknown(Unknown::NamespaceMissing)) {
            gaps.push(CensusGap::Missing { slot_id });
            account(slots, &mut entries, &record, Unknown::NamespaceMissing);
        } else if !stands {
            gaps.push(CensusGap::Unread { slot_id });
            account(slots, &mut entries, &record, Unknown::Unconfirmed);
        }
        if changed {
            reread.push(record);
        }
    }
    (Census { gaps }, reread)
}

/// Makes `record`'s slot say why its gap is unknown, at its final lifecycle.
/// An unreadable namespace at that lifecycle already says why it is unread.
fn account(
    slots: &mut Vec<SlotEvidence>,
    entries: &mut HashMap<u32, usize>,
    record: &SlotRecord,
    why: Unknown,
) {
    let (outcome, target) = (SlotOutcome::Unknown(why), SlotTarget::of(&record.info));
    let unreadable = SlotOutcome::Unknown(Unknown::NamespaceUnreadable);
    let slot_id = record.info.slot;
    match entries
        .get(&slot_id)
        .and_then(|&index| slots.get_mut(index))
    {
        Some(slot) if slot.target.same_occupant(&target) => {
            if why != Unknown::Unconfirmed || slot.outcome != unreadable {
                slot.outcome = outcome;
            }
        }
        Some(slot) => {
            *slot = SlotEvidence {
                slot_id,
                target,
                outcome,
            }
        }
        None => {
            entries.insert(slot_id, slots.len());
            slots.push(SlotEvidence {
                slot_id,
                target,
                outcome,
            });
        }
    }
}
