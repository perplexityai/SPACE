//! Reads what every slot's sandbox namespace enforces now against the accepted
//! assignment, writing nothing to nft. The census covers the slots the pool
//! knows: the host's netns directory also holds namespaces node-manager
//! doesn't own, such as CNI's, so an entry no slot names plays no part.
//! A sweep starts no read past [`SWEEP_BUDGET`], and one read can take two nft
//! probes, so it ends within about 70 s of its start; a slot left then is
//! unread.
//! Each reading is revalidated after the last one while its namespace is still
//! pinned, since a released namespace's inode is soon reused. A sweep so holds
//! one descriptor per eligible slot until its final checks, at most
//! [`crate::net::MAX_IPV4_NETWORK_SLOTS`] (16,383) at once, counted against
//! the open-file limit node-manager shares with its other work, which nothing
//! here raises. A pin refused for lack of descriptors leaves its slot unread;
//! a slot pinned at the limit can still fail to run nft, and reads
//! `TableUnreadable`.

use std::collections::HashMap;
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
use crate::slot_pool::{NetworkPool, SlotRecord, SlotState};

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
}

/// How long a sweep keeps starting reads: a healthy pool of the default 300 slots
/// takes a few seconds, and a sweep, even one queued behind another, ends well
/// within five minutes.
pub(crate) const SWEEP_BUDGET: Duration = Duration::from_secs(60);

/// Complete when every eligible record was read at its final lifecycle, its
/// namespace pinned and still the one its entry names. If the final inventory
/// fails, that is the only gap; otherwise each eligible record has at most
/// one, by slot. A `Missing` gap's slot reads `NamespaceMissing`, and an
/// `Unread` one's `Unconfirmed` or `NamespaceUnreadable`.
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
    /// Not a slot the apply takes, such as a transitional one, or an idle one
    /// with no table and no install pending or refused there.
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
        self.observe_firewall_rules_with(
            assignments,
            request,
            host,
            nft,
            not_applying,
            SWEEP_BUDGET,
        )
        .await
    }

    /// `applying` says what the slot apply knows of a target; `budget` is how
    /// long the sweep keeps starting reads.
    pub(crate) async fn observe_firewall_rules_with(
        self: &Arc<Self>,
        assignments: &Arc<FirewallAssignments>,
        request: (NodeId, u64),
        host: Arc<dyn SlotHost>,
        nft: Arc<Nft<'static>>,
        applying: impl Fn(u32, &SlotTarget) -> Option<Apply> + Send + 'static,
        budget: Duration,
    ) -> Result<FirewallObservation, Refusal> {
        let (pool, assignments) = (self.clone(), assignments.clone());
        let job = move || {
            let deadline = Instant::now() + budget;
            observe_blocking(
                &pool,
                &assignments,
                request,
                &*host,
                &*nft,
                &applying,
                deadline,
            )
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

fn observe_blocking(
    pool: &NetworkPool,
    assignments: &FirewallAssignments,
    (node_id, generation): (NodeId, u64),
    host: &dyn SlotHost,
    nft: &Nft<'_>,
    applying: &dyn Fn(u32, &SlotTarget) -> Option<Apply>,
    deadline: Instant,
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
        let slot_id = record.info.slot;
        let mut target = SlotTarget::of(&record.info);
        let outcome = if !eligible(record.state, record.health, &record.info.sandbox_id) {
            SlotOutcome::Unknown(Unknown::Ineligible)
        } else if Instant::now() >= deadline {
            // Left unreached, so the census calls it unread.
            SlotOutcome::Unknown(Unknown::Unconfirmed)
        } else {
            let path = host.namespace_path(&record.info);
            // Eligible, so a ready slot is healthy and holds no sandbox.
            let idle = record.state == SlotState::Ready;
            let applied = || applying(slot_id, &target);
            let (outcome, pinned) = read(&desired.revision, &path, nft, idle, applied);
            target.namespace = pinned.as_ref().map(|(_, namespace)| *namespace);
            reached.push(Reached {
                index: slots.len(),
                record,
                path,
                pinned,
            });
            outcome
        };
        slots.push(SlotEvidence {
            slot_id,
            target,
            outcome,
        });
    }
    host.observed();
    let census = finalize(pool, &reached, &mut slots);
    // Last, so readings of a superseded generation are never returned.
    runnable(assignments.current(), node_id, generation)?;
    Ok(FirewallObservation {
        node_id,
        generation,
        revision_id: desired.revision_id,
        census,
        slots,
    })
}

/// One slot's outcome through the read-only verifier, and the pin to keep.
fn read(
    revision: &FirewallRuleRevision,
    path: &Path,
    nft: &Nft<'_>,
    idle: bool,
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
        // Blank on purpose after a reset; its launch installs and checks.
        (Verification::Absent, None) if idle => SlotOutcome::Unknown(Unknown::Ineligible),
        (Verification::Mismatch(_) | Verification::Absent, Some(Apply::Pending)) => {
            SlotOutcome::Applying
        }
        (Verification::Mismatch(_) | Verification::Absent, None) => {
            SlotOutcome::Failed(Failure::RulesMismatch)
        }
    };
    if readback != Verification::Match {
        tracing::debug!(path = %path.display(), ?readback, "observed firewall table differs");
    }
    (outcome, Some((netns, namespace)))
}

/// Judges the census on a final inventory, and leaves a reading only if its
/// slot and namespace are still the ones read.
fn finalize(pool: &NetworkPool, reached: &[Reached], slots: &mut Vec<SlotEvidence>) -> Census {
    let now = pool.all_records().ok();
    let by_slot: HashMap<_, _> = now
        .iter()
        .flatten()
        .map(|record| (record.info.slot, record))
        .collect();
    // Each reading still at its slot's lifecycle, whether it stands, and whether
    // its entry has since gone.
    let mut readings = HashMap::with_capacity(reached.len());
    for slot in reached {
        let slot_id = slot.record.info.slot;
        let same_record = by_slot
            .get(&slot_id)
            .is_some_and(|now| same_lifecycle(now, &slot.record));
        // An unpinned namespace has no identity to compare, but can still be gone.
        let entry = match &slot.pinned {
            Some((_, namespace)) => unchanged(&slot.path, *namespace),
            None => Err(identity(std::fs::metadata(&slot.path))),
        };
        let stands = same_record && entry.is_ok();
        // Unlinked since the read: missing, not merely unconfirmed.
        let gone = matches!(&entry, Err(Err(error)) if error.kind() == io::ErrorKind::NotFound);
        if slot.pinned.is_some()
            && !stands
            && let Some(evidence) = slots.get_mut(slot.index)
        {
            evidence.outcome = SlotOutcome::Unknown(Unknown::Unconfirmed);
        }
        if same_record {
            readings.insert(slot_id, (slot.index, stands, gone));
        }
    }
    let Some(now) = now else {
        return Census {
            gaps: vec![CensusGap::InventoryFailed],
        };
    };
    let mut gaps = Vec::new();
    let mut entries: HashMap<_, _> = slots
        .iter()
        .enumerate()
        .map(|(i, s)| (s.slot_id, i))
        .collect();
    for record in &now {
        if !eligible(record.state, record.health, &record.info.sandbox_id) {
            continue;
        }
        let slot_id = record.info.slot;
        let Some(&(index, stands, gone)) = readings.get(&slot_id) else {
            gaps.push(CensusGap::Unread { slot_id });
            account(slots, &mut entries, record, Unknown::Unconfirmed);
            continue;
        };
        let outcome = slots.get(index).map(|slot| &slot.outcome);
        if gone || outcome == Some(&SlotOutcome::Unknown(Unknown::NamespaceMissing)) {
            gaps.push(CensusGap::Missing { slot_id });
            account(slots, &mut entries, record, Unknown::NamespaceMissing);
        } else if !stands {
            gaps.push(CensusGap::Unread { slot_id });
            account(slots, &mut entries, record, Unknown::Unconfirmed);
        }
    }
    Census { gaps }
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
