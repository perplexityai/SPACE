//! The binding of `SyncFirewallRules` to the node its first accepted
//! assignment names, its assignment record and every eligible slot, or in
//! tests one slot. One tracked worker runs the latest accepted generation's
//! pass; deliveries of a generation during its pass join it, one after it
//! settles starts it again, and a newer generation supersedes older work. Each
//! run lists its slots afresh and never redirects work to another occupant,
//! and reads each slot before writing it, so a redelivery reapplies only to
//! slots without a conclusive match. Per-slot results live in memory only; no
//! node-wide receipt, so a restart over a readable record runs its pass again.
//! Each slot's failed install of the accepted generation, from a pass or a
//! start, is in memory only too: a census reports the slot refused until an
//! install there verifies, and a newer generation forgets it. After a restart
//! the pass installs again and records a repeated failure anew.
//! A question about the accepted generation is answered from its round's one
//! observation (`rounds`), after any assignment in the same request and its
//! pass; a question about another is not.
//!
//! A generation the record could take is first installed and read back in a
//! namespace no sandbox uses (`firewall::rules::trial`), outside the order,
//! so launches go on. One that doesn't hold is never written: a refusal is
//! answered, and so is a question about it, with nft's error and no census;
//! a trial that couldn't tell is an error.
//!
//! While the record's fallback is on disk, as after its acceptance, each run
//! of its pass also decides it before settling, so starts wait for that. A
//! slot that verifies keeps it. Once nft refuses the install on two slots, or
//! on the only one listed, and none verifies, a node-wide binding takes the
//! record back to the generation before it, or to none, which launches
//! unchecked; the slots kept their old tables. Anything else leaves it
//! undecided, and launches checked against it, until a redelivery or
//! restart. A generation refused so, or by its trial, is remembered on disk
//! until a pass keeps it or a newer one, and answers a question about it as
//! the trial's refusal does; a redelivery tries it again. A revert that can't
//! be written is reread once, then leaves the record, which launches are
//! checked against as before.
//!
//! The record binds the node: without one, the first accepted assignment
//! binds the delivery's node ID, durably before it is acknowledged, and an
//! assignment for any other node is refused after that. A record that can't
//! be read leaves the store unavailable, refusing deliveries and launches
//! until a delivery rereads it. A reread replaces any armed pass with a fresh
//! one of the record, or none without one, and keeps the slots' refusals when
//! the record is still the armed node and generation.
//!
//! An uncertain result, such as an inconclusive readback, a job that ended
//! without a result or a store that can't confirm it, is only its slot's: the
//! pass goes on, and the slot stays unproved until a redelivery reaches it. A
//! store that stays unhealthy leaves every slot unproved.
//!
//! A node-wide binding also gates each runtime launch (`start`). A start waits
//! for the pass to settle, then applies the accepted assignment to its own slot
//! and launches only on a conclusive match there. Before the first acceptance
//! it launches unchecked, still under the order, so that acceptance waits for
//! the launch and its pass then reaches the slot. A refused, dropped or failed
//! start changes no other start's result, and each refusal is logged and
//! counted by its reason. Nothing signals a slot created after its pass listed.
//!
//! A start waits at most `wait` (30 s in production) in all for an acceptance
//! and the pass. Its own apply has no deadline: the install runs under nft's
//! 120 s budget and the readback under up to two 5 s ones, so a start can take
//! about 160 s before its launch, plus untimed slot-store and scheduling waits.
//! That is longer than node-manager's 120 s request limit, which the launch's
//! earlier preparation also spends, and a caller's shorter deadline wins. A
//! request that hits its limit first fails with `DEADLINE_EXCEEDED`, but the
//! launch runs on as owned work: it still launches only on a conclusive match,
//! after its caller has given up, and its refusal is still counted.
//!
//! Not covered:
//! - An acceptance queued behind a slow start holds back every later start
//!   until its delivery's deadline (node-ctl's 10 s, or up to 100 s with a
//!   question), since the order queues readers behind a waiting writer. A
//!   start still behind it after its wait is refused with "an acceptance is
//!   still running". Held-back launches keep their lifecycle permits, so
//!   launches beyond the lifecycle queue are rejected by lifecycle admission,
//!   and a timed-out launch keeps its permit until it ends.
//! - The gate proves the slot as the VM process starts. A restore then loads
//!   its snapshot and resumes, and a standalone boot boots, after the order is
//!   released, so an assignment accepted in between reaches that guest only
//!   through the pass, as for any running guest. The slot counts as proved for
//!   it only once a check reads it there.
//! - Only that launch is gated. A resume un-pauses a guest that passed the
//!   gate on a slot that stays leased, so every pass still reaches it and no
//!   reset clears it. Sidecars aren't guest traffic: the rules match only
//!   packets from the guest's tap.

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
    AcceptError, Acceptance, FirewallAssignments, IncomingAssignment, Reverted,
};
use crate::firewall::rules::Nft;
use crate::firewall::rules::install::InstallOutcome;
use crate::firewall::rules::trial::{Trial, trial_with};
use crate::firewall::rules::verify::Verification;
use crate::metrics::node_manager::{self, FirewallFallback, LaunchRefusal};
use crate::net::SlotInfo;
use crate::proto::{
    FirewallAssignmentAcceptance, FirewallRulesAssignment, FirewallRulesObservation,
    FirewallRulesQuestion, FirewallSlotDispatch, FirewallSlotDispatchOutcome as Outcome,
    SyncFirewallRulesRequest, SyncFirewallRulesResponse,
};
use crate::slot_pool::firewall_rules::{SlotHost, runnable};
use crate::slot_pool::{
    NamespaceIdentity, NetworkPool, SlotFirewallReport, SlotFirewallRequest, SlotTarget,
};

mod rounds;
#[cfg(test)]
mod tests;

/// How often the binding reports whether it refuses its assignment.
const REPORT_EVERY: Duration = Duration::from_secs(15);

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
}

/// The latest generation armed, and how far its pass got.
struct Wanted {
    node_id: NodeId,
    generation: u64,
    claimed: bool,
    /// Unset until listed; `Err` if the pool's inventory could not be read.
    pass: Option<Result<Vec<Item>, String>>,
    /// Each slot where an install of this generation failed and none has
    /// verified since, with nft's error.
    refused: HashMap<u32, String>,
    /// Its record has a fallback this run of the pass has yet to decide on.
    deciding: bool,
}

struct Item {
    slot_id: u32,
    expected: Option<SlotTarget>,
    /// Unset until this run of the pass reaches the slot.
    dispatch: Option<FirewallSlotDispatch>,
}

impl Wanted {
    /// Decided, and every slot has a result or the inventory failed.
    fn settled(&self) -> bool {
        if self.deciding {
            return false;
        }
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
        });
        sync.arm_recorded();
        self.device_op_tasks
            .spawn(sync.clone().work(self.pool.clone()));
        self.device_op_tasks
            .spawn(sync.clone().report(self.pool.clone()));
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
        let delivered = request.assignment.as_ref();
        let delivered = delivered.map(|it| (it.generation, it.revision_id.clone()));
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
        let refused = delivered.filter(|_| !reply.install_refused.is_empty());
        // Before the round is reserved, so only the accepted generation can claim it.
        let answer = match (reply.accepted_generation, refused) {
            // A newer acceptance can land while a `One` reply waits for its dispatch.
            (Some(accepted), _) if accepted != generation => Err(format!(
                "the question is about generation {generation}, not the delivered {accepted}"
            )),
            (_, Some((refused, _))) if refused != generation => Err(format!(
                "the question is about generation {generation}, not the refused {refused}"
            )),
            (_, Some((_, revision_id))) => {
                let error = reply.install_refused.clone();
                Ok(self.refused((node_id, round, generation), revision_id, error))
            }
            _ => {
                let observed = match runnable(self.assignments.current(), node_id, generation) {
                    Err(not_runnable) => Err(not_runnable.to_string()),
                    // No server-side bound: the sweep's budget or the round's eviction ends it,
                    // and a dropped call leaves the round to finish in the cache.
                    Ok(_) => match self.observe(&service.pool, generation, round) {
                        Ok(answer) => answer.await.evidence(self.fixture.manager_epoch),
                        Err(refused) => Err(refused.to_string()),
                    },
                };
                // Read after the sweep, which waits for its pass to decide.
                match self.assignments.refusal() {
                    Some(refusal)
                        if (refusal.node_id, refusal.generation) == (node_id, generation) =>
                    {
                        let (revision_id, error) =
                            (refusal.revision_id.to_string(), refusal.error.clone());
                        Ok(self.refused((node_id, round, generation), revision_id, error))
                    }
                    _ => observed,
                }
            }
        };
        match answer {
            Ok(observation) => reply.observation = Some(observation),
            Err(unanswered) => reply.unanswered = unanswered,
        }
        Ok(reply)
    }

    /// The answer for a refused generation. No census: nothing about the
    /// slots answers for a refused ruleset.
    fn refused(
        &self,
        (node_id, round, generation): (NodeId, u64, u64),
        revision_id: String,
        install_refused: String,
    ) -> FirewallRulesObservation {
        FirewallRulesObservation {
            node_id: node_id.to_string(),
            round: Some(round),
            assignment_generation: Some(generation),
            revision_id,
            manager_epoch: Some(self.fixture.manager_epoch),
            extra_namespaces: Some(0),
            install_refused,
            ..FirewallRulesObservation::default()
        }
    }

    /// Durably accepts `assignment` and arms its pass, unless this node
    /// can't hold its ruleset.
    async fn accept(
        self: &Arc<Self>,
        service: &NodeManagerService,
        node_id: NodeId,
        assignment: FirewallRulesAssignment,
    ) -> Result<SyncFirewallRulesResponse, Status> {
        let revision_id = canonical_uuid("revision_id", &assignment.revision_id)?;
        let generation = assignment.generation;
        let incoming = (node_id, generation, revision_id);
        if let Some(install_refused) = self.trial(service, incoming, &assignment.revision).await? {
            return Ok(SyncFirewallRulesResponse {
                install_refused,
                ..SyncFirewallRulesResponse::default()
            });
        }
        let sync = self.clone();
        let order = self.order.clone().write_owned().await;
        let acceptance = service
            .off_runtime("accept firewall assignment", move || {
                let _order = order;
                sync.reread()?;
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
                sync.fixture.host.accepted();
                // In the same job, so a cancelled caller can't strand a durable acceptance,
                // and only while it's the record, which a revert may have taken back.
                let deciding = sync.deciding(generation);
                sync.wanted.send_if_modified(|wanted| {
                    sync.recorded(generation) && arm(wanted, node_id, generation, deciding)
                });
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

    /// Tries a generation `accept` could commit in a namespace no sandbox
    /// uses, before the order is taken, so launches go on meanwhile. `Some` is
    /// nft's refusal, even if a concurrent delivery accepted it meanwhile: the
    /// refusal is only charged, and the next round replays it.
    async fn trial(
        self: &Arc<Self>,
        service: &NodeManagerService,
        (node_id, generation, revision_id): (NodeId, u64, Uuid),
        document: &str,
    ) -> Result<Option<String>, Status> {
        // Reread first, so a generation that doesn't hold still leaves the
        // record's launches going.
        if self.assignments.current().is_err() {
            let (sync, order) = (self.clone(), self.order.clone().write_owned().await);
            let reread = move || {
                let _order = order;
                sync.reread()
            };
            service
                .off_runtime("reread firewall assignment", reread)
                .await?;
        }
        // `accept` answers a replay, an older generation or another node without nft.
        let saved = self.assignments.current().ok().flatten();
        let decided =
            saved.is_some_and(|saved| saved.generation >= generation || saved.node_id != node_id);
        if decided {
            return Ok(None);
        }
        // `accept` refuses it.
        let Ok(revision) = pplx_space_firewall_rules_protocol::decode_revision(document) else {
            return Ok(None);
        };
        let (host, nft) = (self.fixture.host.clone(), self.fixture.nft.clone());
        let trial = service
            .off_runtime("try firewall assignment", move || {
                Ok(match host.scratch_namespace() {
                    Ok(netns) => trial_with(&revision, &netns, &*nft),
                    Err(error) => Trial::Untested(format!("no namespace to try it in: {error}")),
                })
            })
            .await?;
        crate::metrics::node_manager::firewall_assignment_trial(&trial);
        match trial {
            Trial::Holds => Ok(None),
            Trial::Refused(error) => {
                tracing::warn!(generation, %revision_id, error, "firewall assignment refused");
                let refusal = crate::firewall::assignment::Refusal {
                    node_id,
                    generation,
                    revision_id,
                    error: error.clone(),
                };
                let sync = self.clone();
                let remember = move || Ok(sync.assignments.refuse(refusal));
                let remembered = service
                    .off_runtime("remember a refused firewall assignment", remember)
                    .await;
                if let Err(error) = remembered.and_then(|it| it.map_err(accept_status)) {
                    tracing::warn!(generation, %error, "firewall assignment refusal not saved");
                }
                Ok(Some(error))
            }
            Trial::Untested(why) => {
                tracing::warn!(generation, %revision_id, why, "firewall assignment not tried");
                Err(Status::unavailable(format!(
                    "the firewall ruleset could not be tried on this node: {why}"
                )))
            }
        }
    }

    /// Under a node-wide binding, runs `launch` only after the accepted
    /// assignment is applied to the lease's slot and read back in the
    /// namespace the launcher opens, or unchecked with none accepted; every
    /// refusal comes before dispatch.
    pub(in crate::service) async fn start<T>(
        self: &Arc<Self>,
        pool: &Arc<NetworkPool>,
        lease: &SlotInfo,
        namespace: &Path,
        launch: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        #[cfg(test)]
        if !matches!(self.fixture.slots, BoundSlots::All) {
            return launch.await;
        }
        use LaunchRefusal::*;
        // Every refusal, logged and counted once. Called while `_order` is
        // held, so the generation is the one checked, except for an acceptance
        // refusal, which logs whatever is accepted then.
        let refuse = |reason: LaunchRefusal, why: &str, detail: Option<String>| {
            let accepted = self.assignments.current().ok().flatten();
            tracing::warn!(
                generation = accepted.map(|accepted| accepted.generation),
                slot_id = lease.slot,
                sandbox_id = %lease.sandbox_id,
                %reason,
                why,
                detail,
                "launch refused by the firewall check"
            );
            node_manager::firewall_launch_refused(reason);
            Status::failed_precondition(format!("firewall check: {why}"))
        };
        let refused = |reason, why| refuse(reason, why, None);
        let deadline = tokio::time::Instant::now() + self.fixture.wait;
        let Ok(_order) = tokio::time::timeout_at(deadline, self.order.read()).await else {
            return Err(refused(AcceptanceRunning, "an acceptance is still running"));
        };
        if self.ended.is_cancelled() {
            return Err(refused(BindingEnded, "the binding ended"));
        }
        // After startup only a delivery arms a pass, so once this one settles
        // the worker stays off the slot until `_order` drops.
        let mut wanted = self.wanted.subscribe();
        let idle = wanted.wait_for(|wanted| {
            wanted
                .as_ref()
                .is_none_or(|wanted| wanted.claimed && wanted.settled())
        });
        tokio::select! {
            idle = tokio::time::timeout_at(deadline, idle) => {
                if idle.is_err() {
                    return Err(refused(PassRunning, "the node-wide pass is still running"));
                }
            }
            () = self.ended.cancelled() => {
                return Err(refused(BindingEnded, "the binding ended"));
            }
        }
        let accepted = match self.assignments.current() {
            Ok(Some(accepted)) => accepted,
            // Still under `_order`, so the first acceptance waits for this launch.
            Ok(None) => return launch.await,
            Err(error) => return Err(refused(StoreUnavailable, &error.to_string())),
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
        let (sync, applying) = (self.clone(), pool.clone());
        let (generation, slot_id) = (accepted.generation, lease.slot);
        // In a tracked task around the nft job, so a dropped start's result is
        // still remembered, though after `_order` drops. That job keeps the
        // slot until it ends, so a pass meanwhile reads it busy.
        let report = pool
            .task_tracker
            .spawn(async move {
                let (host, nft) = (sync.fixture.host.clone(), sync.fixture.nft.clone());
                let report = applying
                    .apply_firewall_rules_with(&sync.assignments, request, host, nft)
                    .await;
                sync.wanted.send_if_modified(|wanted| match wanted {
                    Some(wanted) if wanted.generation == generation => {
                        remember(&mut wanted.refused, slot_id, &report)
                    }
                    _ => false,
                });
                report
            })
            .await
            .and_then(|report| report);
        let attempt = match report {
            Ok(SlotFirewallReport::Attempted(attempt)) if attempt.verified() => attempt,
            report => {
                let why = "no conclusive match on the launch's slot";
                return Err(refuse(Unverified, why, Some(format!("{report:?}"))));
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
            return Err(refused(
                OtherNamespace,
                "the launch names another namespace",
            ));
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
                        // The inventory failed: nothing to decide on.
                        Left::Unlisted => Vec::new(),
                        Left::Superseded => continue,
                    }
                }
            };
            let mut tally = Tally::default();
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
                tally.count(&report);
                let done = dispatch(&report);
                tracing::info!(
                    generation,
                    slot_id,
                    outcome = ?done.outcome(),
                    detail = done.detail,
                    "firewall slot dispatch finished"
                );
                // With the dispatch, so a census sees it pending or remembered.
                self.update(generation, |wanted| {
                    remember(&mut wanted.refused, slot_id, &report);
                    if let Some(Ok(items)) = &mut wanted.pass
                        && let Some(item) = items.get_mut(index)
                    {
                        item.dispatch = Some(done);
                    }
                });
            }
            self.decide(&pool, generation, tally).await;
        }
    }

    /// Ends a deciding run of `generation`'s pass by keeping, reverting or
    /// leaving it undecided, then lets it settle. A worker shutting down
    /// decides nothing, leaving the fallback for the restart.
    async fn decide(self: &Arc<Self>, pool: &Arc<NetworkPool>, generation: u64, tally: Tally) {
        let listed = match self.wanted.borrow().as_ref() {
            Some(wanted)
                if wanted.generation == generation && wanted.claimed && wanted.deciding =>
            {
                match &wanted.pass {
                    Some(Ok(items)) => items.len(),
                    _ => 0,
                }
            }
            _ => return,
        };
        // Only a node-wide binding gates launches.
        let node_wide = matches!(self.fixture.slots, BoundSlots::All);
        let verdict = match tally.verdict(listed) {
            _ if pool.shutdown_token.is_cancelled() => Verdict::Undecided,
            Verdict::Revert(_) if !node_wide => Verdict::Undecided,
            verdict => verdict,
        };
        let (assignments, host) = (self.assignments.clone(), self.fixture.host.clone());
        let decided = pool.task_tracker.spawn_blocking(move || {
            let reverted = match verdict {
                Verdict::Keep => {
                    assignments.keep(generation);
                    None
                }
                Verdict::Revert(error) => Some(revert(&assignments, generation, error)),
                Verdict::Undecided => None,
            };
            host.decided();
            reverted
        });
        let reverted = match decided.await {
            Ok(reverted) => reverted,
            Err(error) => Some(Err(error.to_string())),
        };
        match reverted {
            Some(Ok(Reverted::To(previous))) => {
                let to = previous.as_ref().map(|previous| previous.generation);
                tracing::warn!(
                    generation,
                    to,
                    "firewall assignment's first install refused; record taken back"
                );
                node_manager::firewall_install_fallback(FirewallFallback::Reverted);
                // The record as of now, which a redelivery may have committed again,
                // unless a newer generation was armed meanwhile.
                self.wanted.send_if_modified(|wanted| match wanted {
                    Some(armed) if armed.generation == generation => {
                        *wanted = None;
                        if let Ok(Some(now)) = self.assignments.current() {
                            let deciding = self.deciding(now.generation);
                            arm(wanted, now.node_id, now.generation, deciding);
                        }
                        true
                    }
                    _ => false,
                });
                return;
            }
            Some(Err(error)) => {
                tracing::error!(
                    generation,
                    error,
                    "firewall assignment's first install refused, but the record could not be taken back"
                );
                node_manager::firewall_install_fallback(FirewallFallback::Failed);
            }
            Some(Ok(Reverted::Moved)) | None => {}
        }
        self.update(generation, |wanted| wanted.deciding = false);
    }

    /// Whether a run of `generation`'s pass has its fallback to decide on.
    fn deciding(&self, generation: u64) -> bool {
        let fallback = self.assignments.fallback();
        fallback.is_some_and(|fallback| fallback.generation == generation)
    }

    /// Whether the record is at `generation`.
    fn recorded(&self, generation: u64) -> bool {
        let current = self.assignments.current().ok().flatten();
        current.is_some_and(|current| current.generation == generation)
    }

    /// Reports every [`REPORT_EVERY`] whether a delivered generation is
    /// refused, until the worker ends or node-manager shuts down.
    async fn report(self: Arc<Self>, pool: Arc<NetworkPool>) {
        let mut every = tokio::time::interval(REPORT_EVERY);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = pool.shutdown_token.cancelled() => return,
                () = self.ended.cancelled() => return,
                _ = every.tick() => {}
            }
            self.report_refused();
        }
    }

    fn report_refused(&self) {
        node_manager::firewall_assignment_refused(self.assignments.refusal().is_some());
    }

    /// The run's slots: the bound one at whatever occupies it when reached, or
    /// every eligible one at the incarnation read.
    async fn list(&self, pool: &Arc<NetworkPool>) -> Result<Vec<Item>, String> {
        let found: Vec<(u32, Option<SlotTarget>)> = match self.fixture.slots {
            #[cfg(test)]
            BoundSlots::One(slot_id) => vec![(slot_id, None)],
            BoundSlots::All => {
                let reader = pool.clone();
                // Off the runtime, as pool.db's lock blocks.
                let found = pool
                    .task_tracker
                    .spawn_blocking(move || reader.firewall_targets())
                    .await;
                match found {
                    Ok(Ok(found)) => found
                        .into_iter()
                        .map(|(slot_id, found)| (slot_id, Some(found)))
                        .collect(),
                    Ok(Err(error)) => return Err(error.to_string()),
                    Err(error) => return Err(error.to_string()),
                }
            }
        };
        let item = |(slot_id, expected)| Item {
            slot_id,
            expected,
            dispatch: None,
        };
        Ok(found.into_iter().map(item).collect())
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

    /// Rereads the record after a write it couldn't prove durable; under the
    /// order and off the runtime.
    fn reread(&self) -> Result<(), Status> {
        if self.assignments.current().is_err() {
            self.assignments.reopen().map_err(|error| {
                Status::internal(format!("reopen the firewall assignment store: {error}"))
            })?;
            // Starts apply the record now, so existing slots must not wait
            // for a delivery that may yet be refused.
            self.arm_recorded();
        }
        Ok(())
    }

    /// Replaces any armed pass with a fresh one of the record, if it can be
    /// read: a reread record may not be the one armed. The fresh pass keeps
    /// the armed one's refusals when the record names its node and generation.
    fn arm_recorded(&self) {
        if let Ok(recorded) = self.assignments.current() {
            self.wanted.send_modify(|wanted| {
                let armed = wanted.take();
                if let Some(recorded) = recorded {
                    let deciding = self.deciding(recorded.generation);
                    arm(wanted, recorded.node_id, recorded.generation, deciding);
                }
                if let (Some(fresh), Some(armed)) = (wanted.as_mut(), armed)
                    && (fresh.node_id, fresh.generation) == (armed.node_id, armed.generation)
                {
                    fresh.refused = armed.refused;
                }
            });
        }
    }

    /// The node the record binds, if it can be read.
    fn bound(&self) -> Option<NodeId> {
        let accepted = self.assignments.current().ok().flatten()?;
        Some(accepted.node_id)
    }

    fn update(&self, generation: u64, edit: impl FnOnce(&mut Wanted)) {
        self.wanted.send_if_modified(|wanted| match wanted {
            // Unclaimed, it is a fresh pass armed after this run claimed its own.
            Some(wanted) if wanted.generation == generation && wanted.claimed => {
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

/// Arms `generation` unless a newer one is armed, `deciding` if its record
/// has a fallback. A delivery during a pass joins it; one after the pass
/// settles lists again.
fn arm(wanted: &mut Option<Wanted>, node_id: NodeId, generation: u64, deciding: bool) -> bool {
    match wanted {
        Some(armed) if armed.generation > generation => false,
        Some(armed) if armed.generation == generation => {
            let again = armed.claimed && armed.settled();
            if again {
                armed.claimed = false;
                armed.pass = None;
                armed.deciding = deciding;
            }
            again
        }
        _ => {
            *wanted = Some(Wanted {
                node_id,
                generation,
                claimed: false,
                pass: None,
                refused: HashMap::new(),
                deciding,
            });
            true
        }
    }
}

/// A run of a pass's slots that decide its generation.
#[derive(Default)]
struct Tally {
    verified: bool,
    /// Slots still current whose install nft refused and that read back
    /// without it, with the first error.
    refused: usize,
    error: Option<String>,
}

enum Verdict {
    Keep,
    Revert(String),
    Undecided,
}

impl Tally {
    /// Anything but a verified slot or nft's own refusal is no evidence.
    fn count(&mut self, report: &Result<SlotFirewallReport, JoinError>) {
        let Ok(SlotFirewallReport::Attempted(attempt)) = report else {
            return;
        };
        if attempt.verified() {
            self.verified = true;
        } else if let (Some(InstallOutcome::Rejected { .. }), Verification::Mismatch(_), Ok(())) =
            (&attempt.submitted, &attempt.readback, &attempt.current)
        {
            self.refused += 1;
            let error = attempt.refused().filter(|error| !error.is_empty());
            let error = error.unwrap_or_else(|| "nft exited 1 without an error".to_owned());
            self.error.get_or_insert(error);
        }
    }

    /// So one flaky slot among `listed` never reverts a node.
    fn verdict(self, listed: usize) -> Verdict {
        match self {
            Tally { verified: true, .. } => Verdict::Keep,
            Tally {
                refused,
                error: Some(error),
                ..
            } if refused >= 2 || listed == 1 => Verdict::Revert(error),
            _ => Verdict::Undecided,
        }
    }
}

/// Takes `generation` back, rereading the record once if that fails, in case
/// the write landed anyway.
fn revert(
    assignments: &FirewallAssignments,
    generation: u64,
    error: String,
) -> Result<Reverted, String> {
    let failed = match assignments.revert(generation, error) {
        Ok(reverted) => return Ok(reverted),
        Err(failed) => failed.to_string(),
    };
    if let Err(reread) = assignments.reopen() {
        return Err(format!("{failed}; reread: {reread}"));
    }
    match assignments.current() {
        Ok(current) if current.as_ref().is_none_or(|c| c.generation != generation) => {
            Ok(Reverted::To(current))
        }
        _ => Err(failed),
    }
}

/// Forgets `slot_id`'s failed install once one verifies there, and remembers
/// one that `report` shows failed; whether either changed anything.
fn remember(
    refused: &mut HashMap<u32, String>,
    slot_id: u32,
    report: &Result<SlotFirewallReport, JoinError>,
) -> bool {
    let Ok(SlotFirewallReport::Attempted(attempt)) = report else {
        return false;
    };
    if attempt.verified() {
        refused.remove(&slot_id).is_some()
    } else if let Some(error) = attempt.refused() {
        refused.insert(slot_id, error.clone()) != Some(error)
    } else {
        false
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
