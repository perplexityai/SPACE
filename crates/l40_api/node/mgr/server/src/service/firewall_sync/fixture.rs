//! The binding of `SyncFirewallRules` to the node its first accepted
//! assignment names, its assignment record and every eligible slot, or in
//! tests one slot. One tracked worker runs the latest accepted generation's
//! pass; deliveries of a generation during its pass join it, one after it
//! settles starts it again, and a newer generation supersedes older work. Each
//! run lists its slots afresh and never redirects work to another occupant,
//! and reads each slot before writing it, so a redelivery reapplies only to
//! slots without a conclusive match. Per-slot results live in memory only; no
//! node-wide receipt, so a restart over a readable record runs its pass again.
//! Each slot's failed install of the accepted generation, from a pass, a start
//! or a slot made ready, is in memory only too: a census reports the slot
//! refused until an install there verifies, and a newer generation forgets it.
//! After a restart, revalidation and the pass install again and record a
//! repeated failure anew.
//! A question about the accepted generation is answered from its round's one
//! observation (`rounds`), after any assignment in the same request and its
//! pass; a question about another is not.
//!
//! A generation the record could take is first installed and read back in a
//! namespace no sandbox uses (`firewall::rules::trial`), outside the order,
//! so launches go on. One that doesn't hold is never written: a refusal is
//! answered, and so is a question about it, with nft's error and no census;
//! a trial that couldn't tell is an error.
//! Under a node-wide binding it is then proved the same way on one idle Ready
//! slot (`prove`), under the order so no start reads that slot meanwhile.
//! Gaps: with no idle slot it is accepted on the trial alone, only one slot
//! is proved, and before the first acceptance a launch on a proved slot runs
//! unchecked on what the proof left there, accepted or not.
//!
//! The record binds the node: without one, the first accepted assignment
//! binds the delivery's node ID, durably before it is acknowledged, and an
//! assignment for any other node is refused after that. A record that can't
//! be read leaves the store unavailable, refusing deliveries and launches
//! until a delivery rereads it. A reread replaces any armed pass with a fresh
//! one of the record, or none without one, and keeps the slots' refusals when
//! the record is still the armed node and generation.
//!
//! A replay of the accepted assignment, as decoded, is answered under the
//! store's writer without the order, so it neither waits for a start nor
//! holds one back, and still arms its pass as above. Every other delivery
//! takes the order as before: the first acceptance, a new generation, an
//! older one, another revision, another node's, one that doesn't decode, and
//! any while the store is unavailable.
//!
//! An uncertain result, such as an inconclusive readback, a job that ended
//! without a result or a store that can't confirm it, is only its slot's: the
//! pass goes on, and the slot stays unproved until a redelivery reaches it. A
//! store that stays unhealthy leaves every slot unproved.
//!
//! A node-wide binding also installs the accepted assignment in each pool slot
//! a create, pooled reset or revalidation makes ready, before it goes Ready, so
//! a slot made after its pass listed isn't blank. A create or reset whose
//! generation is superseded meanwhile installs again, and a revalidation is
//! retried; a failed install is remembered, as a pass's is, and one whose job
//! panics goes Ready unverified.
//!
//! It also gates each runtime launch (`start`). A start applies the accepted
//! assignment to its own slot and launches only on a conclusive match there.
//! It doesn't wait for the rest of the pass: it claims its slot from the pass
//! (`Handoff`), waiting only while the pass is applying that slot, and the
//! pass leaves a slot a start holds until the end of its run, then applies it
//! once the start's job ends, so neither finds the other holding the slot.
//! Before the first acceptance it launches unchecked, still under the order,
//! so that acceptance waits for the launch and its pass then reaches the slot.
//! A refused, dropped or failed start changes no other start's result, and
//! each refusal is logged and counted by its reason.
//!
//! A start waits at most `wait` (30 s in production) in all for an acceptance
//! and the pass's apply of its slot. Its own apply has no deadline: it reads
//! the slot first, under up to two 5 s nft budgets, so a slot that already
//! matches costs only that readback; otherwise the install runs under nft's
//! 120 s budget and another readback, so a start can take about 170 s before
//! its launch, plus untimed slot-store and scheduling waits.
//! That is longer than node-manager's 120 s request limit, which the launch's
//! earlier preparation also spends, and a caller's shorter deadline wins. A
//! request that hits its limit first fails with `DEADLINE_EXCEEDED`, but the
//! launch runs on as owned work: it still launches only on a conclusive match,
//! after its caller has given up, and its refusal is still counted.
//!
//! Not covered:
//! - The handoff keeps a start and the pass apart, not a start and other slot
//!   work: a start whose slot other work still holds, such as a revalidation
//!   that raced its lease, reads it busy and is refused, as before. So is one
//!   whose slot an apply of the pass still holds after shutdown dropped it.
//! - Any delivery but a replay, refused ones included, queued behind a slow
//!   start holds back every later start until its delivery's deadline
//!   (node-ctl's 10 s, or up to 100 s with a question), since the order
//!   queues readers behind a waiting writer. A start still behind it after
//!   its wait is refused with "an acceptance is still running". Held-back
//!   launches keep their lifecycle permits, so launches beyond the lifecycle
//!   queue are rejected by lifecycle admission, and a timed-out launch keeps
//!   its permit until it ends.
//! - The gate proves the slot as the VM process starts. A restore then loads
//!   its snapshot and resumes, and a standalone boot boots, after the order is
//!   released, so an assignment accepted in between reaches that guest only
//!   through the pass, as for any running guest. The slot counts as proved for
//!   it only once a check reads it there.
//! - Only that launch is gated. A resume un-pauses a guest that passed the
//!   gate on a slot that stays leased, so every pass still reaches it and no
//!   reset clears it. Sidecars aren't guest traffic: the rules match only
//!   packets from the guest's tap.

use std::collections::{HashMap, HashSet};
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
use crate::firewall::rules::trial::{Trial, trial_with};
use crate::firewall::rules::verify::Verification;
use crate::metrics::node_manager::{self, LaunchRefusal};
use crate::net::SlotInfo;
use crate::proto::{
    FirewallAssignmentAcceptance, FirewallRulesAssignment, FirewallRulesObservation,
    FirewallRulesQuestion, FirewallSlotDispatch, FirewallSlotDispatchOutcome as Outcome,
    SyncFirewallRulesRequest, SyncFirewallRulesResponse,
};
use crate::slot_pool::firewall_rules::{ReadyRules, SlotHost, runnable};
use crate::slot_pool::{
    NamespaceIdentity, NetworkPool, SlotFirewallAttempt, SlotFirewallReport, SlotFirewallRequest,
    SlotTarget,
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
    /// A gated start reads and every delivery but a replay writes, so no
    /// acceptance lands between a start's readback and its launch's outcome.
    order: Arc<RwLock<()>>,
    /// Which slot the pass and which slots starts are applying.
    handoff: watch::Sender<Handoff>,
}

/// Slot ownership never waits (`NotRun::Busy`), so the pass and a start mark a
/// slot here, each only if the other hasn't, before they take it.
#[derive(Default)]
struct Handoff {
    /// The slot the pass is applying.
    pass: Option<u32>,
    /// The slots whose starts' jobs haven't ended.
    starts: HashSet<u32>,
}

/// A start's mark, held until its job ends, even if the start is dropped.
struct StartClaim {
    handoff: watch::Sender<Handoff>,
    slot_id: u32,
}

impl Drop for StartClaim {
    fn drop(&mut self) {
        self.handoff.send_modify(|handoff| {
            handoff.starts.remove(&self.slot_id);
        });
    }
}

/// The pass's mark, released once its apply returns.
struct PassHold<'a>(&'a watch::Sender<Handoff>);

impl Drop for PassHold<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|handoff| handoff.pass = None);
    }
}

/// The latest generation armed, and how far its pass got.
struct Wanted {
    node_id: NodeId,
    generation: u64,
    claimed: bool,
    /// Unset until listed; `Err` if the pool's inventory could not be read.
    pass: Option<Result<Vec<Item>, String>>,
    /// Each slot's latest install at this generation by sequence, with nft's
    /// error if it failed.
    refused: HashMap<u32, (u64, Option<String>)>,
}

struct Item {
    slot_id: u32,
    expected: Option<SlotTarget>,
    /// Unset until this run of the pass reaches the slot.
    dispatch: Option<FirewallSlotDispatch>,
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
            handoff: watch::Sender::default(),
        });
        // Before the record's pass is armed, so a slot that goes Ready after
        // that pass lists has had the record installed.
        if matches!(sync.fixture.slots, BoundSlots::All) {
            let reporter = sync.clone();
            let rules = ReadyRules {
                assignments: sync.assignments.clone(),
                host: sync.fixture.host.clone(),
                nft: sync.fixture.nft.clone(),
                attempted: Box::new(move |attempt| reporter.remember_attempt(attempt)),
            };
            let first = self.pool.ready_rules.set(rules).is_ok();
            debug_assert!(first, "one node-wide binding per pool");
        }
        self.pool.decide_firewall_sync();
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
            // No census: nothing about the slots answers for a refused ruleset.
            (_, Some((_, revision_id))) => Ok(FirewallRulesObservation {
                node_id: node_id.to_string(),
                round: Some(round),
                assignment_generation: Some(generation),
                revision_id,
                manager_epoch: Some(self.fixture.manager_epoch),
                extra_namespaces: Some(0),
                install_refused: reply.install_refused.clone(),
                ..FirewallRulesObservation::default()
            }),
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
        let assignment = Arc::new(assignment);
        // A replay takes no order. Its arm is in the same job, so a cancelled
        // caller can't skip the rerun it asks for.
        let (sync, delivered) = (self.clone(), assignment.clone());
        let replayed = service
            .off_runtime("answer firewall replay", move || {
                let incoming = IncomingAssignment {
                    node_id,
                    generation,
                    revision_id,
                    document: &delivered.revision,
                };
                let replayed = sync.assignments.replays(node_id, incoming);
                if replayed {
                    sync.wanted
                        .send_if_modified(|wanted| arm(wanted, node_id, generation));
                }
                Ok(replayed)
            })
            .await?;
        if replayed {
            return Ok(self.accepted(generation, Acceptance::Replayed).await);
        }
        let incoming = (node_id, generation, revision_id);
        if let Some(install_refused) = self.trial(service, incoming, &assignment.revision).await? {
            return Ok(SyncFirewallRulesResponse {
                install_refused,
                ..SyncFirewallRulesResponse::default()
            });
        }
        let (sync, pool) = (self.clone(), service.pool.clone());
        let order = self.order.clone().write_owned().await;
        let acceptance = service
            .off_runtime("accept firewall assignment", move || {
                let _order = order;
                sync.reread()?;
                if let Some(install_refused) =
                    sync.prove(&pool, node_id, generation, &assignment)?
                {
                    return Ok(Err(install_refused));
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
                Ok(Ok(acceptance))
            })
            .await?;
        match acceptance {
            Ok(acceptance) => Ok(self.accepted(generation, acceptance).await),
            Err(install_refused) => Ok(SyncFirewallRulesResponse {
                install_refused,
                ..SyncFirewallRulesResponse::default()
            }),
        }
    }

    /// The reply to a delivery of `generation` that `acceptance` answered.
    async fn accepted(&self, generation: u64, acceptance: Acceptance) -> SyncFirewallRulesResponse {
        let acceptance = match acceptance {
            Acceptance::Committed => FirewallAssignmentAcceptance::Committed,
            Acceptance::Replayed => FirewallAssignmentAcceptance::Replayed,
        };
        SyncFirewallRulesResponse {
            accepted_generation: Some(generation),
            acceptance: acceptance.into(),
            // A reply describes one slot at most, never the node.
            dispatch: match self.fixture.slots {
                #[cfg(test)]
                BoundSlots::One(_) => Some(self.settled(generation).await),
                BoundSlots::All => None,
            },
            ..SyncFirewallRulesResponse::default()
        }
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

    /// Proves a generation the record could take on one idle Ready slot, under
    /// the order and off the runtime, so no start reads the slot meanwhile;
    /// `Some` is nft's refusal there. Without an idle Ready slot, or a slot
    /// store to list them, it goes unproved, on the trial alone.
    fn prove(
        &self,
        pool: &Arc<NetworkPool>,
        node_id: NodeId,
        generation: u64,
        assignment: &FirewallRulesAssignment,
    ) -> Result<Option<String>, Status> {
        if !matches!(self.fixture.slots, BoundSlots::All) {
            return Ok(None);
        }
        // `accept` answers these without nft, as `trial` does.
        let decided = match self.assignments.current() {
            Ok(saved) => saved
                .is_some_and(|saved| saved.generation >= generation || saved.node_id != node_id),
            Err(_) => true,
        };
        let revision = pplx_space_firewall_rules_protocol::decode_revision(&assignment.revision);
        let (false, Ok(revision)) = (decided, revision) else {
            return Ok(None);
        };
        let (host, nft) = (&*self.fixture.host, &*self.fixture.nft);
        // A store that can't list slots can't lease one either.
        let Ok(Some(proof)) = pool.prove_on_idle_slot(&revision, host, nft) else {
            return Ok(None);
        };
        crate::metrics::node_manager::firewall_assignment_trial(&proof);
        let revision_id = &assignment.revision_id;
        match proof {
            Trial::Holds => Ok(None),
            Trial::Refused(error) => {
                tracing::warn!(generation, %revision_id, error, "firewall assignment refused on a slot");
                Ok(Some(error))
            }
            Trial::Untested(why) => {
                tracing::warn!(generation, %revision_id, why, "firewall assignment not proved on a slot");
                Err(Status::unavailable(format!(
                    "the firewall ruleset could not be proved on a slot: {why}"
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
        let accepted = match self.assignments.current() {
            Ok(Some(accepted)) => accepted,
            // Still under `_order`, so the first acceptance waits for this launch.
            Ok(None) => return launch.await,
            Err(error) => return Err(refused(StoreUnavailable, &error.to_string())),
        };
        // Under `_order` no newer pass arms, so a pass that reaches the slot
        // after this start's job applies the generation it verified.
        let claim = tokio::select! {
            claim = tokio::time::timeout_at(deadline, self.claim_slot(lease.slot)) => match claim {
                Ok(claim) => claim,
                Err(_) => {
                    let why = "the node-wide pass is still applying the launch's slot";
                    return Err(refused(PassRunning, why));
                }
            },
            () = self.ended.cancelled() => {
                return Err(refused(BindingEnded, "the binding ended"));
            }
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
            skip_matching: true,
        };
        let (sync, applying) = (self.clone(), pool.clone());
        // In a tracked task around the nft job, so a dropped start's result is
        // still remembered, though after `_order` drops, and its claim lasts
        // as long as the job's hold on the slot.
        let report = pool
            .task_tracker
            .spawn(async move {
                let _claim = claim;
                let (host, nft) = (sync.fixture.host.clone(), sync.fixture.nft.clone());
                let report = applying
                    .apply_firewall_rules_with(&sync.assignments, request, host, nft)
                    .await;
                if let Ok(SlotFirewallReport::Attempted(attempt)) = &report {
                    sync.remember_attempt(attempt);
                }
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
                        Left::Unlisted | Left::Superseded => continue,
                    }
                }
            };
            // Once superseded, the slot apply refuses the rest before nft, and their
            // results are dropped.
            let mut deferred = Vec::new();
            for (index, slot_id, expected) in work {
                let Some(hold) = self.hold(slot_id) else {
                    tracing::debug!(
                        generation,
                        slot_id,
                        "firewall slot deferred behind a launch"
                    );
                    deferred.push((index, slot_id, expected));
                    continue;
                };
                self.dispatch_slot(
                    &pool,
                    (node_id, generation),
                    (index, slot_id, expected),
                    hold,
                )
                .await;
            }
            for (index, slot_id, expected) in deferred {
                let Some(hold) = self.hold_when_free(&pool, generation, slot_id).await else {
                    break;
                };
                tracing::debug!(generation, slot_id, "firewall slot resumed after a launch");
                self.dispatch_slot(
                    &pool,
                    (node_id, generation),
                    (index, slot_id, expected),
                    hold,
                )
                .await;
            }
        }
    }

    /// Applies one listed slot under the pass's mark, which drops once the
    /// apply's job, and so its hold on the slot, has ended.
    async fn dispatch_slot(
        &self,
        pool: &Arc<NetworkPool>,
        (node_id, generation): (NodeId, u64),
        (index, slot_id, expected): (usize, u32, Option<SlotTarget>),
        hold: PassHold<'_>,
    ) {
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
        drop(hold);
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
            if let Ok(SlotFirewallReport::Attempted(attempt)) = &report {
                remember(&mut wanted.refused, attempt);
            }
            if let Some(Ok(items)) = &mut wanted.pass
                && let Some(item) = items.get_mut(index)
            {
                item.dispatch = Some(done);
            }
        });
    }

    /// Marks `slot_id` as the pass's, unless a start holds it.
    fn hold(&self, slot_id: u32) -> Option<PassHold<'_>> {
        let mut held = false;
        self.handoff.send_if_modified(|handoff| {
            held = !handoff.starts.contains(&slot_id);
            if held {
                handoff.pass = Some(slot_id);
            }
            held
        });
        // Built only once held: a dropped hold frees the slot and notifies.
        if held {
            Some(PassHold(&self.handoff))
        } else {
            None
        }
    }

    /// [`Self::hold`] once no start holds `slot_id`, unless this run of
    /// `generation` is superseded or node-manager shuts down first.
    async fn hold_when_free(
        &self,
        pool: &NetworkPool,
        generation: u64,
        slot_id: u32,
    ) -> Option<PassHold<'_>> {
        let (mut handoff, mut wanted) = (self.handoff.subscribe(), self.wanted.subscribe());
        loop {
            // Each read in its own borrow, never one lock inside the other.
            handoff.borrow_and_update();
            let ours = wanted
                .borrow_and_update()
                .as_ref()
                .is_some_and(|wanted| wanted.generation == generation && wanted.claimed);
            if !ours {
                return None;
            }
            if let Some(hold) = self.hold(slot_id) {
                return Some(hold);
            }
            // Both senders live in `self`, so neither change fails.
            tokio::select! {
                _ = handoff.changed() => {}
                _ = wanted.changed() => {}
                () = pool.shutdown_token.cancelled() => return None,
            }
        }
    }

    /// Marks `slot_id` as a start's once neither the pass nor another start
    /// holds it.
    async fn claim_slot(&self, slot_id: u32) -> StartClaim {
        let mut handoff = self.handoff.subscribe();
        loop {
            handoff.borrow_and_update();
            let mut claimed = false;
            self.handoff.send_if_modified(|handoff| {
                claimed = handoff.pass != Some(slot_id) && handoff.starts.insert(slot_id);
                claimed
            });
            if claimed {
                return StartClaim {
                    handoff: self.handoff.clone(),
                    slot_id,
                };
            }
            // The sender lives in `self`, so this never fails.
            let _ = handoff.changed().await;
        }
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
                    arm(wanted, recorded.node_id, recorded.generation);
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

    /// Records `attempt` in its generation's refusal memory, if that is armed.
    fn remember_attempt(&self, attempt: &SlotFirewallAttempt) {
        self.wanted.send_if_modified(|wanted| match wanted {
            Some(wanted) if wanted.generation == attempt.assignment_generation => {
                remember(&mut wanted.refused, attempt)
            }
            _ => false,
        });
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
                refused: HashMap::new(),
            });
            true
        }
    }
}

/// Forgets the attempt's slot's failed install once one verifies there, and
/// remembers one that failed; whether either changed anything. A read that
/// found it matching, or an attempt that started before the remembered one
/// but reports after it, changes nothing.
fn remember(
    refused: &mut HashMap<u32, (u64, Option<String>)>,
    attempt: &SlotFirewallAttempt,
) -> bool {
    let slot_id = attempt.slot_id;
    if refused
        .get(&slot_id)
        .is_some_and(|(sequence, _)| *sequence > attempt.sequence)
    {
        return false;
    }
    let error = attempt.refused();
    if error.is_none() && (!attempt.verified() || attempt.submitted.is_none()) {
        return false;
    }
    // A verified install keeps its sequence, so an older refusal reported
    // later changes nothing.
    let before = refused.insert(slot_id, (attempt.sequence, error.clone()));
    before.and_then(|(_, before)| before) != error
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
