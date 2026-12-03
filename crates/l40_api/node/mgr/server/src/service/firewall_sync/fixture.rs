//! The binding of `SyncFirewallRules` to the node its first accepted
//! assignment names, its assignment record and every eligible slot, or in
//! tests one slot. One tracked worker runs the latest accepted generation's
//! pass; deliveries of a generation during its pass join it, one after it
//! settles starts it again, and a newer generation supersedes older work. Each
//! run lists its slots afresh and never redirects work to another occupant,
//! and reads each slot before writing it, so a redelivery reapplies only to
//! slots without a conclusive match. Per-slot results live in memory only; no
//! node-wide receipt, so a restart over a readable record runs its pass again.
//! A question about the accepted generation is answered from its round's one
//! observation (`rounds`), after any assignment in the same request and its
//! pass; a question about another is not.
//!
//! The record binds the node: without one, the first accepted assignment
//! binds the delivery's node ID, durably before it is acknowledged, and an
//! assignment for any other node is refused after that. A record that can't
//! be read leaves the store unavailable, refusing deliveries and launches
//! until a delivery rereads it.
//!
//! An uncertain result, such as an inconclusive readback, a job that ended
//! without a result or a store that can't confirm it, is only its slot's: the
//! pass goes on, and the slot stays unproved until a redelivery reaches it. A
//! store that stays unhealthy leaves every slot unproved.
//!
//! A node-wide binding also gates each runtime launch (`start`). A start waits
//! for the pass to settle, then applies the accepted assignment to its own slot
//! and launches only on a conclusive match there. A refused, dropped or failed
//! start affects nothing else.
//!
//! A slot claimed or revalidated after its pass listed it, as a create, reset
//! or rebuild does, doesn't count in a census until the worker's catch-up, or a
//! start, applies to it. The catch-up runs when the pool releases a slot and
//! the pass has settled, on idle slots only; a start waits out a catch-up on
//! its slot, which a pooled lease can take while it runs.

use std::collections::HashMap;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use tokio::sync::{RwLock, watch};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use uuid::Uuid;

use super::super::NodeManagerService;
use crate::firewall::assignment::{
    AcceptError, Acceptance, FirewallAssignments, IncomingAssignment,
};
use crate::firewall::rules::Nft;
use crate::firewall::rules::verify::Verification;
use crate::net::SlotInfo;
use crate::proto::{
    FirewallAssignmentAcceptance, FirewallRulesAssignment, FirewallRulesQuestion,
    FirewallSlotDispatch, FirewallSlotDispatchOutcome as Outcome, SyncFirewallRulesRequest,
    SyncFirewallRulesResponse,
};
use crate::slot_pool::firewall_rules::{SlotHost, runnable};
use crate::slot_pool::{
    NamespaceIdentity, NetworkPool, NotRun, SlotFirewallReport, SlotFirewallRequest, SlotTarget,
};

mod rounds;
#[cfg(test)]
mod tests;

/// What the binding trusts instead of the wire.
pub(crate) struct FirewallSyncFixture {
    pub slots: BoundSlots,
    pub assignment_path: PathBuf,
    /// `NetworkPool::apply_firewall_rules_with`'s namespace and nft seams.
    pub host: Arc<dyn SlotHost>,
    pub nft: Arc<Nft<'static>>,
    /// How long a `One` delivery waits for its dispatch, a round's census
    /// for its generation's pass, and a gated `All` start for an acceptance
    /// and the pass, together.
    pub wait: Duration,
    /// The epoch the round opener stamped.
    pub manager_epoch: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum BoundSlots {
    #[cfg(test)]
    One(u32),
    /// Every slot the slot apply would take when a run of the pass lists. A
    /// ready slot rebuilt in place keeps its generation, so it is still the target.
    All,
}

/// What a generation's pass has left to run.
enum Left {
    /// Not listed yet, or the inventory failed.
    Unlisted,
    /// Each slot without a result: its index, ID and listed target.
    Slots(Vec<(usize, u32, Option<SlotTarget>)>),
    /// A newer generation replaced it.
    Superseded,
}

pub(crate) struct FirewallSync {
    fixture: FirewallSyncFixture,
    assignments: Arc<FirewallAssignments>,
    wanted: watch::Sender<Option<Wanted>>,
    /// Cancelled once the worker ends.
    ended: CancellationToken,
    /// Recent verification rounds, for replay.
    rounds: std::sync::Mutex<rounds::Rounds>,
    /// Held by each round's sweep, so sweeps read one at a time.
    sweeps: tokio::sync::Mutex<()>,
    /// A gated start reads and an acceptance writes, so none lands between a
    /// start's readback and its launch's outcome.
    order: Arc<RwLock<()>>,
    /// Each slot's latest generation and ready seq a catch-up or start applied.
    reached: std::sync::Mutex<HashMap<u32, (u64, u64)>>,
    /// The slot a catch-up is applying to, set before it looks the slot up.
    catching_up: watch::Sender<Option<u32>>,
}

/// The latest generation armed, and how far its pass got.
struct Wanted {
    node_id: NodeId,
    generation: u64,
    claimed: bool,
    /// Unset until listed; `Err` if the pool's inventory could not be read.
    pass: Option<Result<Vec<Item>, String>>,
}

struct Item {
    slot_id: u32,
    expected: Option<SlotTarget>,
    /// The slot's ready seq when listed.
    seq: u64,
    /// Unset until this run of the pass reaches the slot.
    dispatch: Option<FirewallSlotDispatch>,
}

/// Which slots a census counts, as of one moment: any unchanged since
/// startup, and any whose current ready seq the pass listed or a catch-up or
/// start reached.
pub(super) struct Counted {
    generation: u64,
    /// Unset counts every slot, as before the pass lists or once the binding ends.
    listed: Option<HashMap<u32, u64>>,
    reached: HashMap<u32, (u64, u64)>,
}

impl Counted {
    pub(super) fn counts(&self, slot_id: u32, seq: u64) -> bool {
        let Some(listed) = &self.listed else {
            return true;
        };
        seq == 0
            || listed.get(&slot_id) == Some(&seq)
            || self.reached.get(&slot_id) == Some(&(self.generation, seq))
    }
}

impl Wanted {
    /// Every slot has a result, or the inventory failed.
    fn settled(&self) -> bool {
        match &self.pass {
            Some(Ok(items)) => items.iter().all(|item| item.dispatch.is_some()),
            Some(Err(_)) => true,
            None => false,
        }
    }
}

impl NodeManagerService {
    /// Opens the binding's one assignment store and starts its worker. Call
    /// it only while holding the service mutex; tests hold none, and the
    /// store's path is theirs alone.
    pub(crate) fn with_firewall_sync(mut self, fixture: FirewallSyncFixture) -> Self {
        let path = &fixture.assignment_path;
        let assignments = FirewallAssignments::open(path).unwrap_or_else(|error| {
            tracing::error!(
                path = %path.display(),
                %error,
                "firewall assignment record unreadable; refusing deliveries and launches"
            );
            FirewallAssignments::unavailable(path)
        });
        let assignments = Arc::new(assignments);
        let sync = Arc::new(FirewallSync {
            fixture,
            assignments,
            wanted: watch::Sender::new(None),
            ended: CancellationToken::new(),
            rounds: std::sync::Mutex::default(),
            sweeps: tokio::sync::Mutex::new(()),
            order: Arc::default(),
            reached: std::sync::Mutex::default(),
            catching_up: watch::Sender::new(None),
        });
        sync.arm_recorded();
        self.device_op_tasks
            .spawn(sync.clone().work(self.pool.clone()));
        self.firewall_sync = Some(sync);
        self
    }
}

impl FirewallSync {
    pub(super) async fn deliver(
        self: Arc<Self>,
        service: &NodeManagerService,
        request: SyncFirewallRulesRequest,
    ) -> Result<SyncFirewallRulesResponse, Status> {
        // A delivery that races the worker's end can still commit and arm, then replies
        // NOT_RUN "the binding ended" for one slot or no dispatch for all; nothing reaches
        // nft.
        if self.ended.is_cancelled() {
            return Err(Status::failed_precondition(
                "the firewall rule sync binding ended",
            ));
        }
        let node_id = NodeId::from_uuid(canonical_uuid("node_id", &request.node_id)?);
        // Decoded and checked before anything is written.
        let question = request.question.map(question).transpose()?;
        if question.is_some() && self.bound().is_some_and(|bound| bound != node_id) {
            return Err(Status::failed_precondition(
                "the question names another node",
            ));
        }
        let mut reply = match request.assignment {
            Some(assignment) => self.accept(service, node_id, assignment).await?,
            None if question.is_some() => SyncFirewallRulesResponse::default(),
            None => {
                return Err(Status::invalid_argument(
                    "an assignment or a question is required",
                ));
            }
        };
        let Some((round, generation)) = question else {
            return Ok(reply);
        };
        // Before the round is reserved, so only the accepted generation can claim it.
        let answer = match reply.accepted_generation {
            // A newer acceptance can land while a `One` reply waits for its dispatch.
            Some(accepted) if accepted != generation => Err(format!(
                "the question is about generation {generation}, not the delivered {accepted}"
            )),
            _ => match runnable(self.assignments.current(), node_id, generation) {
                Err(not_runnable) => Err(not_runnable.to_string()),
                // No server-side bound: the sweep's budget or the round's eviction ends it,
                // and a dropped call leaves the round to finish in the cache.
                Ok(_) => match self.observe(&service.pool, generation, round) {
                    Ok(answer) => answer.await.evidence(self.fixture.manager_epoch),
                    Err(refused) => Err(refused.to_string()),
                },
            },
        };
        match answer {
            Ok(observation) => reply.observation = Some(observation),
            Err(unanswered) => reply.unanswered = unanswered,
        }
        Ok(reply)
    }

    /// Durably accepts `assignment` and arms its pass.
    async fn accept(
        self: &Arc<Self>,
        service: &NodeManagerService,
        node_id: NodeId,
        assignment: FirewallRulesAssignment,
    ) -> Result<SyncFirewallRulesResponse, Status> {
        let revision_id = canonical_uuid("revision_id", &assignment.revision_id)?;
        let generation = assignment.generation;
        let sync = self.clone();
        let order = self.order.clone().write_owned().await;
        let acceptance = service
            .off_runtime("accept firewall assignment", move || {
                let _order = order;
                // After a write it couldn't prove durable, until reread.
                if sync.assignments.current().is_err() {
                    sync.assignments.reopen().map_err(|error| {
                        Status::internal(format!("reopen the firewall assignment store: {error}"))
                    })?;
                    // Starts apply the record now, so existing slots must not
                    // wait for a delivery that may yet be refused.
                    sync.arm_recorded();
                }
                let incoming = IncomingAssignment {
                    node_id,
                    generation,
                    revision_id,
                    document: &assignment.revision,
                };
                let acceptance = sync
                    .assignments
                    .accept(node_id, incoming)
                    .map_err(accept_status)?;
                // In the same job, so a cancelled caller can't strand a durable acceptance.
                sync.wanted
                    .send_if_modified(|wanted| arm(wanted, node_id, generation));
                Ok(acceptance)
            })
            .await?;
        let acceptance = match acceptance {
            Acceptance::Committed => FirewallAssignmentAcceptance::Committed,
            Acceptance::Replayed => FirewallAssignmentAcceptance::Replayed,
        };
        Ok(SyncFirewallRulesResponse {
            accepted_generation: Some(generation),
            acceptance: acceptance.into(),
            // A reply describes one slot at most, never the node.
            dispatch: match self.fixture.slots {
                #[cfg(test)]
                BoundSlots::One(_) => Some(self.settled(generation).await),
                BoundSlots::All => None,
            },
            ..SyncFirewallRulesResponse::default()
        })
    }

    /// Under a node-wide binding, runs `launch` only after the accepted
    /// assignment is applied to the lease's slot and read back in the
    /// namespace the launcher opens; every refusal comes before dispatch.
    pub(in crate::service) async fn start<T>(
        &self,
        pool: &Arc<NetworkPool>,
        lease: &SlotInfo,
        namespace: &Path,
        launch: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        #[cfg(test)]
        if !matches!(self.fixture.slots, BoundSlots::All) {
            return launch.await;
        }
        let refused = |why: String| Status::failed_precondition(format!("firewall check: {why}"));
        let deadline = tokio::time::Instant::now() + self.fixture.wait;
        let Ok(_order) = tokio::time::timeout_at(deadline, self.order.read()).await else {
            return Err(refused("an acceptance is still running".into()));
        };
        if self.ended.is_cancelled() {
            return Err(refused("the binding ended".into()));
        }
        // After startup only a delivery arms a pass, so once this one settles
        // the worker's pass stays off the slot until `_order` drops.
        let mut wanted = self.wanted.subscribe();
        let idle = wanted.wait_for(|wanted| {
            wanted
                .as_ref()
                .is_none_or(|wanted| wanted.claimed && wanted.settled())
        });
        tokio::select! {
            idle = tokio::time::timeout_at(deadline, idle) => {
                if idle.is_err() {
                    return Err(refused("the node-wide pass is still running".into()));
                }
            }
            () = self.ended.cancelled() => return Err(refused("the binding ended".into())),
        }
        // A catch-up that looks the slot up after its lease refuses it unowned,
        // and one that looked earlier is marked by then.
        let mut catching_up = self.catching_up.subscribe();
        let free = catching_up.wait_for(|slot| *slot != Some(lease.slot));
        if tokio::time::timeout_at(deadline, free).await.is_err() {
            return Err(refused("a catch-up still holds the slot".into()));
        }
        let accepted = match self.assignments.current() {
            Ok(Some(accepted)) => accepted,
            Ok(None) => return Err(refused("no accepted assignment".into())),
            Err(error) => return Err(refused(error.to_string())),
        };
        let request = SlotFirewallRequest {
            node_id: accepted.node_id,
            generation: accepted.generation,
            slot_id: lease.slot,
            expected: Some(SlotTarget {
                slot_generation: lease.generation,
                sandbox_id: Some(lease.sandbox_id.clone()),
                namespace: None,
            }),
            skip_matching: false,
        };
        // Before the apply, so the seq it records is never newer than what it applied to.
        let seq = pool.ready_seq(lease.slot);
        let (host, nft) = (self.fixture.host.clone(), self.fixture.nft.clone());
        // A dropped start detaches its nft job, which keeps the slot until it
        // ends, so a pass meanwhile reads it busy.
        let report = pool
            .apply_firewall_rules_with(&self.assignments, request, host, nft)
            .await;
        // Any attempt counts, so a census judges a mismatch it left.
        if let Ok(SlotFirewallReport::Attempted(_)) = &report {
            self.reach(accepted.generation, lease.slot, seq);
        }
        let attempt = match report {
            Ok(SlotFirewallReport::Attempted(attempt)) if attempt.verified() => attempt,
            report => {
                tracing::warn!(
                    generation = accepted.generation,
                    slot_id = lease.slot,
                    sandbox_id = %lease.sandbox_id,
                    ?report,
                    "launch refused: no conclusive firewall match on its slot"
                );
                return Err(refused("no conclusive match on the launch's slot".into()));
            }
        };
        // The launcher opens the namespace by this path.
        let entry = tokio::fs::metadata(namespace)
            .await
            .map(|entry| NamespaceIdentity {
                device: entry.dev(),
                inode: entry.ino(),
            });
        if entry.ok() != Some(attempt.namespace) {
            return Err(refused("the launch names another namespace".into()));
        }
        // Under `_order`, so the match is still the accepted assignment's. A
        // guest whose launch fails or is dropped keeps its lease, so the next
        // generation's pass reaches it like any other.
        launch.await
    }

    /// Until no pass of `generation` is left to run, the worker ends, or the
    /// wait ends.
    pub(super) async fn settle(&self, generation: u64) {
        let mut wanted = self.wanted.subscribe();
        let settled = wanted.wait_for(|wanted| {
            wanted
                .as_ref()
                .is_none_or(|wanted| wanted.generation != generation || wanted.settled())
        });
        tokio::select! {
            _ = tokio::time::timeout(self.fixture.wait, settled) => {}
            () = self.ended.cancelled() => {}
        }
    }

    /// The one slot's dispatch for `generation` once settled, or as of the end
    /// of the wait.
    #[cfg(test)]
    async fn settled(&self, generation: u64) -> FirewallSlotDispatch {
        self.settle(generation).await;
        let reply = |outcome: Outcome, detail: &str| FirewallSlotDispatch {
            outcome: outcome.into(),
            detail: detail.into(),
        };
        match self.wanted.borrow().as_ref() {
            Some(wanted) if wanted.generation > generation => reply(Outcome::Superseded, ""),
            Some(Wanted {
                pass: Some(Ok(items)),
                ..
            }) if let Some(done) = items.first().and_then(|item| item.dispatch.as_ref()) => {
                done.clone()
            }
            // The worker ended before claiming it.
            _ if self.ended.is_cancelled() => reply(Outcome::NotRun, "the binding ended"),
            _ => reply(Outcome::Pending, ""),
        }
    }

    async fn work(self: Arc<Self>, pool: Arc<NetworkPool>) {
        let _ended = self.ended.clone().drop_guard();
        let mut changed = self.wanted.subscribe();
        loop {
            let Some((node_id, generation)) = self.claim() else {
                tokio::select! {
                    biased;
                    () = pool.shutdown_token.cancelled() => return,
                    // The sender lives in `self`, so this never fails.
                    _ = changed.changed() => continue,
                    () = pool.slots_changed.notified() => {
                        self.catch_up(&pool).await;
                        continue;
                    }
                }
            };
            let work = match self.left(generation) {
                Left::Slots(work) => work,
                Left::Superseded => continue,
                Left::Unlisted => {
                    let pass = self.list(&pool).await;
                    if let Err(error) = &pass {
                        tracing::warn!(generation, %error, "firewall slot inventory failed");
                    }
                    self.update(generation, |wanted| wanted.pass = Some(pass));
                    match self.left(generation) {
                        Left::Slots(work) => work,
                        Left::Unlisted | Left::Superseded => continue,
                    }
                }
            };
            // Once superseded, the slot apply refuses the rest before nft, and their
            // results are dropped.
            for (index, slot_id, expected) in work {
                let request = SlotFirewallRequest {
                    node_id,
                    generation,
                    slot_id,
                    expected,
                    skip_matching: true,
                };
                let (host, nft) = (self.fixture.host.clone(), self.fixture.nft.clone());
                let report = pool
                    .apply_firewall_rules_with(&self.assignments, request, host, nft)
                    .await;
                let done = dispatch(&report);
                tracing::info!(
                    generation,
                    slot_id,
                    outcome = ?done.outcome(),
                    detail = done.detail,
                    "firewall slot dispatch finished"
                );
                self.update(generation, |wanted| {
                    if let Some(Ok(items)) = &mut wanted.pass
                        && let Some(item) = items.get_mut(index)
                    {
                        item.dispatch = Some(done);
                    }
                });
            }
        }
    }

    /// The run's slots: the bound one at whatever occupies it when reached, or
    /// every eligible one at the incarnation read.
    async fn list(&self, pool: &Arc<NetworkPool>) -> Result<Vec<Item>, String> {
        let (found, seqs): (Vec<(u32, Option<SlotTarget>)>, _) = match self.fixture.slots {
            #[cfg(test)]
            BoundSlots::One(slot_id) => (vec![(slot_id, None)], pool.ready_seqs()),
            BoundSlots::All => {
                let (found, seqs) = targets(pool).await?;
                let found = found
                    .into_iter()
                    .map(|(slot_id, found)| (slot_id, Some(found)));
                (found.collect(), seqs)
            }
        };
        let item = |(slot_id, expected)| Item {
            slot_id,
            expected,
            seq: seqs.get(&slot_id).copied().unwrap_or(0),
            dispatch: None,
        };
        Ok(found.into_iter().map(item).collect())
    }

    /// Applies the accepted assignment to each idle slot the census doesn't
    /// count yet, one at a time, stopping for a delivery's pass or shutdown.
    async fn catch_up(&self, pool: &Arc<NetworkPool>) {
        let Some((node_id, generation)) = self.idle() else {
            return;
        };
        let (found, seqs) = match targets(pool).await {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(generation, %error, "firewall slot inventory failed");
                return;
            }
        };
        let counted = self.counted(generation);
        for (slot_id, target) in found {
            let seq = seqs.get(&slot_id).copied().unwrap_or(0);
            if target.sandbox_id.is_some() || counted.counts(slot_id, seq) {
                continue;
            }
            if pool.shutdown_token.is_cancelled() || self.idle() != Some((node_id, generation)) {
                return;
            }
            let request = SlotFirewallRequest {
                node_id,
                generation,
                slot_id,
                expected: Some(target),
                skip_matching: true,
            };
            let (host, nft) = (self.fixture.host.clone(), self.fixture.nft.clone());
            self.catching_up.send_replace(Some(slot_id));
            let report = pool
                .apply_firewall_rules_with(&self.assignments, request, host, nft)
                .await;
            self.catching_up.send_replace(None);
            // Busy or changed reaches nothing: the next release, or the lease's
            // start, does. A missing namespace counts, so a census reports it.
            if matches!(
                report,
                Ok(SlotFirewallReport::Attempted(_)
                    | SlotFirewallReport::NotRun(NotRun::Namespace(_)))
            ) {
                self.reach(generation, slot_id, seq);
            }
            let done = dispatch(&report);
            tracing::info!(
                generation,
                slot_id,
                outcome = ?done.outcome(),
                detail = done.detail,
                "firewall slot catch-up finished"
            );
        }
    }

    /// The armed generation and its node, once its pass has settled.
    fn idle(&self) -> Option<(NodeId, u64)> {
        let wanted = self.wanted.borrow();
        let wanted = wanted.as_ref().filter(|w| w.claimed && w.settled())?;
        Some((wanted.node_id, wanted.generation))
    }

    /// Records that `generation` was applied to the slot at `seq`. An older
    /// record replacing a newer one only leaves the slot uncounted for longer.
    fn reach(&self, generation: u64, slot_id: u32, seq: u64) {
        let mut reached = self
            .reached
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reached.insert(slot_id, (generation, seq));
    }

    pub(super) fn counted(&self, generation: u64) -> Counted {
        let listed = match self.wanted.borrow().as_ref() {
            _ if self.ended.is_cancelled() => None,
            Some(Wanted {
                generation: armed,
                pass: Some(Ok(items)),
                ..
            }) if *armed == generation => {
                Some(items.iter().map(|item| (item.slot_id, item.seq)).collect())
            }
            _ => None,
        };
        let reached = self
            .reached
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        Counted {
            generation,
            listed,
            reached,
        }
    }

    fn left(&self, generation: u64) -> Left {
        match self.wanted.borrow().as_ref() {
            Some(wanted) if wanted.generation == generation => {
                let Some(Ok(items)) = &wanted.pass else {
                    return Left::Unlisted;
                };
                let left = items
                    .iter()
                    .enumerate()
                    .filter(|(_, item)| item.dispatch.is_none());
                Left::Slots(
                    left.map(|(index, item)| (index, item.slot_id, item.expected.clone()))
                        .collect(),
                )
            }
            _ => Left::Superseded,
        }
    }

    /// Arms the record's pass, if it can be read.
    fn arm_recorded(&self) {
        if let Ok(Some(recorded)) = self.assignments.current() {
            self.wanted
                .send_if_modified(|wanted| arm(wanted, recorded.node_id, recorded.generation));
        }
    }

    /// The node the record binds, if it can be read.
    fn bound(&self) -> Option<NodeId> {
        let accepted = self.assignments.current().ok().flatten()?;
        Some(accepted.node_id)
    }

    fn update(&self, generation: u64, edit: impl FnOnce(&mut Wanted)) {
        self.wanted.send_if_modified(|wanted| match wanted {
            Some(wanted) if wanted.generation == generation => {
                edit(wanted);
                true
            }
            _ => false,
        });
    }

    /// Marks the pending generation claimed and returns it with its node.
    fn claim(&self) -> Option<(NodeId, u64)> {
        let mut claimed = None;
        self.wanted.send_if_modified(|wanted| match wanted {
            Some(wanted) if !wanted.claimed => {
                wanted.claimed = true;
                claimed = Some((wanted.node_id, wanted.generation));
                true
            }
            _ => false,
        });
        claimed
    }
}

/// Arms `generation` unless a newer one is armed. A delivery during a pass
/// joins it; one after the pass settles lists again.
fn arm(wanted: &mut Option<Wanted>, node_id: NodeId, generation: u64) -> bool {
    match wanted {
        Some(armed) if armed.generation > generation => false,
        Some(armed) if armed.generation == generation => {
            let again = armed.claimed && armed.settled();
            if again {
                armed.claimed = false;
                armed.pass = None;
            }
            again
        }
        _ => {
            *wanted = Some(Wanted {
                node_id,
                generation,
                claimed: false,
                pass: None,
            });
            true
        }
    }
}

/// Every slot an apply would take now, and the ready seqs read after them.
async fn targets(
    pool: &Arc<NetworkPool>,
) -> Result<(Vec<(u32, SlotTarget)>, HashMap<u32, u64>), String> {
    let reader = pool.clone();
    // Off the runtime, as pool.db's lock blocks.
    let found = pool
        .task_tracker
        .spawn_blocking(move || {
            let found = reader.firewall_targets()?;
            Ok::<_, crate::slot_pool::SlotStoreError>((found, reader.ready_seqs()))
        })
        .await;
    match found {
        Ok(Ok(found)) => Ok(found),
        Ok(Err(error)) => Err(error.to_string()),
        Err(error) => Err(error.to_string()),
    }
}

/// The reply for `report`.
fn dispatch(report: &Result<SlotFirewallReport, JoinError>) -> FirewallSlotDispatch {
    let (outcome, detail) = match report {
        Err(error) => (Outcome::Unknown, error.to_string()),
        Ok(SlotFirewallReport::NotRun(not_run)) => (Outcome::NotRun, not_run.to_string()),
        Ok(SlotFirewallReport::Attempted(attempt)) => match (&attempt.readback, &attempt.current) {
            (Verification::Inconclusive(why), _) => (Outcome::Inconclusive, why.clone()),
            (_, Err(stale)) => (Outcome::Stale, format!("{stale:?}")),
            (Verification::Match, Ok(())) => (Outcome::Matched, String::new()),
            (Verification::Mismatch(why), Ok(())) => (Outcome::Mismatched, why.clone()),
        },
    };
    FirewallSlotDispatch {
        outcome: outcome.into(),
        detail,
    }
}

/// The question's round and generation, both required.
fn question(question: FirewallRulesQuestion) -> Result<(u64, u64), Status> {
    match (question.round, question.assignment_generation) {
        // Rounds are stored as `BIGINT`, so a larger one was never issued, and
        // admitting it would leave every later round stale.
        (Some(round), Some(_)) if i64::try_from(round).is_err() => Err(Status::invalid_argument(
            "a question's round is larger than any stored round",
        )),
        (Some(round), Some(generation)) => Ok((round, generation)),
        _ => Err(Status::invalid_argument(
            "a question needs its round and assignment generation",
        )),
    }
}

/// Only the hyphenated lowercase form, so an ID has one spelling.
fn canonical_uuid(field: &str, value: &str) -> Result<Uuid, Status> {
    Uuid::try_parse(value)
        .ok()
        .filter(|id| id.to_string() == value)
        .ok_or_else(|| Status::invalid_argument(format!("{field} must be a canonical UUID")))
}

fn accept_status(error: AcceptError) -> Status {
    let message = error.to_string();
    match error {
        AcceptError::InvalidRevision(_) | AcceptError::TooLarge => {
            Status::invalid_argument(message)
        }
        AcceptError::WrongNode { .. }
        | AcceptError::BoundToOtherNode { .. }
        | AcceptError::Conflict { .. } => Status::failed_precondition(message),
        AcceptError::Stale { .. } => Status::aborted(message),
        AcceptError::Write(_) => Status::unavailable(message),
        AcceptError::Unsynced(_) | AcceptError::Unavailable(_) => Status::internal(message),
    }
}
