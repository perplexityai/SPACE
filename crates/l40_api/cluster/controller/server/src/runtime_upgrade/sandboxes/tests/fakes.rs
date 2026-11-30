//! Fake sandbox upgrade dispatcher and memory-retirement source for reconciler
//! tests.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_runtime_upgrade_campaign_store::{CampaignId, CampaignPhase, ItemPhase};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;

use super::*;

mod helpers;
mod recovery;
mod stop;

pub(super) use helpers::{
    FakeMemoryRetirement, active_k8s_stopped_execution as active_k8s_stopped_execution_for_test,
    await_claimed_start,
};
use helpers::{
    has_active_item_lease, pause_and_hang_past_deadline, publish_target_observed_execution,
    settle_started_on_target, start_claim_refusal, stopped_upgrade_refusal,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Call {
    Stop(Uuid),
    Upgrade(Uuid),
    Start(Uuid),
}

pub(super) type StartEpisodeKey = (CampaignId, Uuid, Option<jiff::Timestamp>);

#[derive(Clone)]
pub(super) struct AmbiguousRollbackAttempt {
    pub(super) attempt_id: Uuid,
    pub(super) rolled_back_at: jiff::Timestamp,
    pub(super) rollback_xid: String,
}

#[derive(Default)]
pub(super) struct FakeState {
    pub(super) calls: Vec<Call>,
    /// The source each upgrade was guarded on and the target it was asked
    /// for, in call order.
    pub(super) upgrades: Vec<(EnvironmentReference, EnvironmentReference)>,
    /// The source each stop was guarded on and the target it was for, in
    /// call order.
    pub(super) stops: Vec<(EnvironmentReference, EnvironmentReference)>,
    /// What a stop returns per sandbox; `Stopped` otherwise.
    pub(super) stop_script: HashMap<Uuid, GuardedStop>,
    /// Pre-commit errors a stop returns per sandbox, in order, before touching
    /// Postgres or recording `stopped_at`.
    pub(super) stop_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Post-commit errors a stop returns per sandbox after committing the
    /// guarded stop in Postgres and recording `stopped_at` on the item.
    pub(super) post_commit_stop_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Virtual-clock advance a stop performs before hanging indefinitely after
    /// committing the guarded stop and `stopped_at`, deterministically tripping
    /// `item_deadline` without wall-clock races.
    pub(super) post_commit_stop_deadline_advances: HashMap<Uuid, Duration>,
    /// Virtual-clock advance a stop performs after the node admits the campaign
    /// stop and before the post-RPC Postgres commit runs, tripping `item_deadline`.
    pub(super) admitted_stop_pre_commit_deadline_advances: HashMap<Uuid, Duration>,
    /// Virtual-clock advance a stop performs after recording initiation and
    /// before the node admits the campaign stop, tripping `item_deadline`.
    pub(super) unadmitted_stop_pre_commit_deadline_advances: HashMap<Uuid, Duration>,
    /// Pre-admission node errors returned after initiation is recorded, without
    /// admitting the campaign stop on the node (`is_stop_not_admitted`).
    pub(super) pre_admission_stop_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Post-admission, pre-commit errors returned after initiation is recorded
    /// and the node admits the campaign stop, before settling `'stopped'`.
    pub(super) admitted_stop_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Sandboxes whose node stop RPC races `converge_published_stopped` on `NodeId`
    /// before `stop`'s post-RPC Postgres commit runs.
    pub(super) converge_stopped_during_in_flight_stop: HashMap<Uuid, NodeId>,
    /// Campaign-item stop episodes admitted on the node (`(campaign_id, sandbox_id)`
    /// mapped to `InitiatedStop::dispatched_at`), cleared when that episode is
    /// cleared or superseded by `start`.
    pub(super) node_admitted_campaign_stops: HashMap<(CampaignId, Uuid), jiff::Timestamp>,
    /// One-shot hooks run right after `stop` commits `stopped` and `stopped_at`
    /// in Postgres, before returning `GuardedStop::Stopped`.
    pub(super) on_stop_commit: HashMap<Uuid, Box<dyn FnOnce() + Send>>,
    /// Sandboxes where a concurrent wake moves the row to `starting` right
    /// after `stop` commits `stopped_at` and before `stop` returns.
    pub(super) post_stop_commit_starting: HashSet<Uuid>,
    /// Sandboxes where a lingering prior-attempt `stop` settles `stopped` (with
    /// `stopped_at`) right before the current `stop` claims the row, causing
    /// the current `stop` to return `GuardedStop::Declined`.
    pub(super) lingering_stops_on_stop_call: HashSet<Uuid>,
    /// Sandboxes where a lingering prior-attempt `stop` enters `stopping` right
    /// before the current `stop` claims the row, causing the current `stop` to
    /// return `GuardedStop::Declined`.
    pub(super) lingering_stopping_on_stop_call: HashSet<Uuid>,
    /// Sandboxes whose runtime is already stopped on the node when an unstarted
    /// `stop` dials the node RPC (for example, after guest poweroff ahead of
    /// node-status reconcile), causing `stop` to decline without adopting it.
    pub(super) already_stopped_on_node: HashSet<Uuid>,
    /// Stop-and-start progress recorded per `(campaign_id, sandbox_id)` when
    /// `stop` or `start` settles in Postgres for a campaign item.
    pub(super) item_stopped_at: HashMap<(CampaignId, Uuid), RecordedStop>,
    /// Errors `stopped_at` returns per sandbox, in order.
    pub(super) stopped_at_read_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Sandboxes deleted right after `stopped_at` is read, exercising deletion
    /// between `inspect_subject`'s initial and post-`stopped_at` reads.
    pub(super) delete_on_stopped_at_read: HashSet<Uuid>,
    /// Sandboxes whose campaign-item lease expires and redrives right after
    /// `stopped_at` is read, exercising lease loss mid-`inspect_subject`.
    pub(super) redrive_lease_on_stopped_at_read: HashSet<Uuid>,
    /// Errors `clear_stopped_at` returns per sandbox, in order.
    pub(super) clear_stopped_at_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// The source each start was guarded on, in call order.
    pub(super) start_sources: Vec<EnvironmentReference>,
    /// The target each start was asked for, in call order.
    pub(super) start_targets: Vec<EnvironmentReference>,
    /// The `(sandbox, stop_fence, target)` fence each start received, in call order.
    pub(super) start_fences: Vec<(Uuid, StopFence, EnvironmentReference)>,
    /// Sandboxes that a user starts and stops again right before `start` claims
    /// the stopped row, exercising `stopped_at` fencing inside `start`.
    pub(super) user_restarts_before_start: HashSet<Uuid>,
    /// The `sandboxes.lifecycle_changed_at` recorded when
    /// `user_restarts_before_start` settles the user's stop.
    pub(super) user_restarted_stopped_at: HashMap<Uuid, time::OffsetDateTime>,
    /// Sandboxes where a user queues a `:stop` operation right before `start`
    /// claims the stopped row, without advancing `sandboxes.lifecycle_changed_at`.
    pub(super) external_stop_before_start: HashSet<Uuid>,
    /// Sandboxes where a user completes a `:kill` operation while `stop` is in
    /// flight (`initiated_at <= completed_at < stopped_at`), before the node
    /// reports `sandboxes.lifecycle = 'stopped'`.
    pub(super) external_kill_during_in_flight_stop: HashSet<Uuid>,
    /// Sandboxes whose `sandboxes.lifecycle_changed_at` advances to a new
    /// running episode while `stop` is in flight before post-RPC settlement.
    pub(super) in_flight_stop_episode_replacements: HashSet<Uuid>,
    /// Sandboxes whose active Kubernetes execution is replaced with a new pod
    /// generation/UID while `stop` is in flight before post-RPC settlement.
    pub(super) replace_k8s_pod_during_in_flight_stop: HashMap<Uuid, StoppedK8sExecution>,
    /// Sandboxes whose active Kubernetes execution `pod_uid` changes in place at
    /// unchanged `generation` and `lifecycle_changed_at` while `stop` is in flight.
    pub(super) update_active_k8s_pod_uid_during_in_flight_stop:
        HashMap<Uuid, pplx_space_k8s_ids::PodUid>,
    /// Sandboxes that move onto `target` while `RecordedStop::Initiated` remains
    /// set right before `stop` declines.
    pub(super) move_to_target_after_initiated_stop: HashSet<Uuid>,
    /// Sandboxes where a lingering prior `start` transitions the row to
    /// `starting` right before `start` claims the fenced `stopped` row.
    pub(super) lingering_starting_before_start: HashSet<Uuid>,
    /// Sandboxes where a lingering prior `start` settles the row on `started`
    /// under `target` right before `start` claims the fenced `stopped` row.
    pub(super) lingering_started_on_target_before_start: HashSet<Uuid>,
    /// Pre-claim results a start returns per sandbox, in order; `Started` once exhausted.
    pub(super) start_script: HashMap<Uuid, VecDeque<Result<TargetStart, DispatchError>>>,
    /// Pre-dispatch errors a start returns per sandbox after claiming
    /// `'stopped' -> 'starting'` + `StartingOnTarget`, rolling `'starting'` back
    /// to `'stopped'` (`RETURNING lifecycle_changed_at`) and restoring
    /// `RecordedStop::Stopped` with the refreshed `stopped_at`.
    pub(super) pre_dispatch_start_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Post-claim errors a start returns per sandbox after claiming
    /// `'stopped' -> 'starting'` in Postgres and recording `StartingOnTarget`.
    pub(super) post_claim_start_errors: HashMap<Uuid, VecDeque<DispatchError>>,
    /// Claim-time policy/retirement shifts injected inside `FakeDispatcher::stop`
    /// and `FakeDispatcher::start` after the driver's pre-dispatch checks pass.
    pub(super) allow_source_before_stop: HashSet<Uuid>,
    pub(super) set_default_before_stop: HashMap<Uuid, EnvironmentReference>,
    pub(super) set_default_before_stop_admission: HashMap<Uuid, EnvironmentReference>,
    pub(super) unretire_source_before_stop: HashSet<Uuid>,
    pub(super) allow_source_before_start: HashSet<Uuid>,
    pub(super) unretire_source_before_start: HashSet<Uuid>,
    /// Virtual-clock advance a start performs before hanging indefinitely right
    /// after claiming `'stopped' -> 'starting'` and recording `StartingOnTarget`,
    /// before dispatching the node start RPC (simulating controller exit or
    /// cancellation before node dispatch).
    pub(super) undispatched_start_deadline_advances: HashMap<Uuid, Duration>,
    /// Virtual-clock advance a start performs before hanging indefinitely after
    /// claiming `'stopped' -> 'starting'`, recording `StartingOnTarget`, and
    /// dispatching the node start RPC, deterministically tripping `item_deadline`
    /// without wall-clock races.
    pub(super) post_claim_start_deadline_advances: HashMap<Uuid, Duration>,
    /// Campaign-item start episodes dispatched to the node (`(campaign_id, sandbox_id)`
    /// mapped to `StartingClaim`), cleared when that episode settles or is
    /// cleared.
    pub(super) node_dispatched_campaign_starts: HashMap<(CampaignId, Uuid), StartingClaim>,
    /// Start episodes admitted by the node (`(campaign_id, sandbox_id, starting_at)`),
    /// retained as an append-only audit log for test assertions.
    pub(super) node_admitted_start_episodes: Vec<(CampaignId, Uuid, Option<jiff::Timestamp>)>,
    /// Start episodes rolled back via `recover_undispatched_start` (or pre-dispatch
    /// rollback), mapped to the attempt token that installed the fence (`Uuid::nil()`
    /// once committed), so a late start arriving after rollback begins is rejected at
    /// node admission.
    pub(super) rolled_back_start_episodes: HashMap<StartEpisodeKey, Uuid>,
    /// Start episodes whose `recover_undispatched_start` was cancelled after
    /// `tx.commit()` started, mapped to `AmbiguousRollbackAttempt` and resolved
    /// against persisted Postgres state under row lock before retaining or
    /// removing the fence.
    pub(super) ambiguous_rollback_start_episodes:
        HashMap<StartEpisodeKey, AmbiguousRollbackAttempt>,
    /// Optional two-way handshake (`(entered_tx, commit_outcome_rx)`) pausing
    /// `recover_undispatched_start` inside `InFlightCommit` while a detached
    /// driver holds the open Postgres transaction (`FOR UPDATE` on `sandboxes`)
    /// until `commit_outcome_rx` chooses commit (`true`) or rollback (`false`).
    pub(super) during_recover_undispatched_commit: HashMap<
        Uuid,
        (
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<bool>,
        ),
    >,
    /// Backend PID (`pg_backend_pid()`) of an active commit-boundary rollback
    /// transaction per sandbox, paired with `ambiguous_resolver_backend_pids`
    /// so tests can assert via `pg_blocking_pids` that the resolver session is
    /// blocked on the rollback session's row lock.
    pub(super) in_flight_rollback_backend_pids: HashMap<Uuid, i32>,
    pub(super) ambiguous_resolver_backend_pids: HashMap<Uuid, i32>,
    /// Optional two-way handshake (`(claimed_tx, release_rx)`) pausing `start`
    /// right after claiming `'stopped' -> 'starting'` and before node admission.
    pub(super) pre_admission_start_barriers: HashMap<
        Uuid,
        (
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        ),
    >,
    /// The result for every start without a script.
    pub(super) start_default: Option<Result<TargetStart, DispatchError>>,
    /// Upgrades or starts in progress, by node, and the most seen at once.
    pub(super) in_flight: HashMap<Option<NodeId>, u64>,
    pub(super) max_in_flight: u64,
    pub(super) max_on_node: u64,
    /// Results to return per sandbox, in order; `Upgraded` once exhausted.
    pub(super) script: HashMap<Uuid, VecDeque<Result<StoppedUpgrade, DispatchError>>>,
    /// The result for every sandbox without a script.
    pub(super) default: Option<Result<StoppedUpgrade, DispatchError>>,
    /// Optional barrier (`(entered_tx, release_rx)`) pausing
    /// `recover_undispatched_start` after installing the rollback fence and
    /// updating the uncommitted transaction, right before `tx.commit()`.
    pub(super) before_recover_undispatched_commit: HashMap<
        Uuid,
        (
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        ),
    >,
}

/// Records every call and answers from a script. Each upgrade or start yields
/// once so the items leased in one tick overlap without wall-clock sleeps.
#[derive(Clone, Default)]
pub(super) struct FakeDispatcher {
    state: Arc<Mutex<FakeState>>,
    nodes: Arc<HashMap<Uuid, NodeId>>,
    /// When set, `GuardedStop::Stopped` writes `stopped` to `sandboxes` and
    /// `TargetStart::Started` writes `started` on `target` to Postgres.
    persist_pool: Option<PgPool>,
    /// Optional memory-retirement source checked at `stop` and `start` claim time.
    memory_retirement: Option<FakeMemoryRetirement>,
}

impl FakeDispatcher {
    pub(super) fn with_nodes(nodes: HashMap<Uuid, NodeId>) -> Self {
        Self {
            nodes: Arc::new(nodes),
            ..Self::default()
        }
    }

    pub(super) fn persisting(mut self, pool: PgPool) -> Self {
        self.persist_pool = Some(pool);
        self
    }

    pub(super) fn with_memory_retirement(
        mut self,
        memory_retirement: FakeMemoryRetirement,
    ) -> Self {
        self.memory_retirement = Some(memory_retirement);
        self
    }

    pub(super) fn state(&self) -> std::sync::MutexGuard<'_, FakeState> {
        self.state.lock().unwrap()
    }

    pub(super) fn answer_all(&self, result: Result<StoppedUpgrade, DispatchError>) {
        self.state().default = Some(result);
    }

    pub(super) fn script(
        &self,
        sandbox: Uuid,
        results: Vec<Result<StoppedUpgrade, DispatchError>>,
    ) {
        self.state().script.insert(sandbox, results.into());
    }

    pub(super) fn script_start(
        &self,
        sandbox: Uuid,
        results: Vec<Result<TargetStart, DispatchError>>,
    ) {
        self.state().start_script.insert(sandbox, results.into());
    }

    pub(super) fn script_pre_dispatch_start_error(&self, sandbox: Uuid, error: DispatchError) {
        self.state()
            .pre_dispatch_start_errors
            .entry(sandbox)
            .or_default()
            .push_back(error);
    }

    pub(super) fn script_post_claim_start_error(&self, sandbox: Uuid, error: DispatchError) {
        self.state()
            .post_claim_start_errors
            .entry(sandbox)
            .or_default()
            .push_back(error);
    }

    pub(super) fn recorded_stopped_at(
        &self,
        campaign_id: CampaignId,
        sandbox: Uuid,
    ) -> Option<jiff::Timestamp> {
        self.state()
            .item_stopped_at
            .get(&(campaign_id, sandbox))
            .and_then(|recorded| recorded.as_fence().map(|fence| fence.stopped_at))
    }

    pub(super) fn recorded_stop(
        &self,
        campaign_id: CampaignId,
        sandbox: Uuid,
    ) -> Option<RecordedStop> {
        self.state()
            .item_stopped_at
            .get(&(campaign_id, sandbox))
            .cloned()
    }

    pub(super) fn on_stop_commit(&self, sandbox: Uuid, hook: impl FnOnce() + Send + 'static) {
        self.state().on_stop_commit.insert(sandbox, Box::new(hook));
    }

    pub(super) fn calls(&self) -> Vec<Call> {
        self.state().calls.clone()
    }

    /// The sandboxes upgrades were asked for, sorted, repeats included.
    pub(super) fn upgraded(&self) -> Vec<Uuid> {
        let mut upgraded: Vec<Uuid> = self
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                Call::Upgrade(sandbox) => Some(sandbox),
                Call::Stop(_) | Call::Start(_) => None,
            })
            .collect();
        upgraded.sort();
        upgraded
    }

    /// The sandboxes starts were asked for, sorted, repeats included.
    pub(super) fn started(&self) -> Vec<Uuid> {
        let mut started: Vec<Uuid> = self
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                Call::Start(sandbox) => Some(sandbox),
                Call::Stop(_) | Call::Upgrade(_) => None,
            })
            .collect();
        started.sort();
        started
    }

    pub(super) fn peaks(&self) -> (u64, u64) {
        let state = self.state();
        (state.max_in_flight, state.max_on_node)
    }

    pub(super) fn pause_start_before_admission(
        &self,
        sandbox: Uuid,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (claimed_tx, claimed_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        self.state()
            .pre_admission_start_barriers
            .insert(sandbox, (claimed_tx, release_rx));
        (claimed_rx, release_tx)
    }

    pub(super) fn pause_recover_undispatched_before_commit(
        &self,
        sandbox: Uuid,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        self.state()
            .before_recover_undispatched_commit
            .insert(sandbox, (entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    pub(super) fn node_admitted_starts(
        &self,
        campaign_id: CampaignId,
        sandbox: Uuid,
    ) -> Vec<Option<jiff::Timestamp>> {
        self.state()
            .node_admitted_start_episodes
            .iter()
            .filter_map(|(cid, sbx, starting_at)| {
                (*cid == campaign_id && *sbx == sandbox).then_some(*starting_at)
            })
            .collect()
    }

    fn enter_in_flight(&self, sandbox: Uuid, call: Call) -> InFlightGuard<'_> {
        let node = self.nodes.get(&sandbox).copied();
        let mut state = self.state();
        state.calls.push(call);
        *state.in_flight.entry(node).or_default() += 1;
        let total = state.in_flight.values().sum();
        state.max_in_flight = state.max_in_flight.max(total);
        if node.is_some() {
            let on_node = state.in_flight[&node];
            state.max_on_node = state.max_on_node.max(on_node);
        }
        InFlightGuard {
            state: &self.state,
            node,
        }
    }
}

struct InFlightGuard<'a> {
    state: &'a Mutex<FakeState>,
    node: Option<NodeId>,
}

impl InFlightGuard<'_> {
    const fn node(&self) -> Option<NodeId> {
        self.node
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *state.in_flight.entry(self.node).or_default() -= 1;
    }
}

impl SandboxUpgradeDispatcher for FakeDispatcher {
    async fn upgrade_stopped(
        &self,
        item: &LeasedItem,
        sandbox_id: SandboxId,
        source: EnvironmentReference,
        target: EnvironmentReference,
    ) -> Result<StoppedUpgrade, DispatchError> {
        let sandbox = sandbox_id.as_uuid();
        self.state().upgrades.push((source, target));
        let in_flight = self.enter_in_flight(sandbox, Call::Upgrade(sandbox));
        tokio::task::yield_now().await;
        drop(in_flight);
        let explicit_outcome = {
            let mut state = self.state();
            let scripted = state.script.get_mut(&sandbox).and_then(VecDeque::pop_front);
            scripted.or_else(|| state.default.clone())
        };
        if let Some(pool) = &self.persist_pool {
            if matches!(
                explicit_outcome,
                None | Some(Ok(
                    StoppedUpgrade::Upgraded | StoppedUpgrade::AlreadyOnTarget
                ))
            ) {
                let inputs = Inputs::read(pool)
                    .await
                    .expect("reading policy and catalog before fake stopped upgrade");
                let Some(subject) = store::subject_sandbox(pool, sandbox)
                    .await
                    .expect("reading subject sandbox before fake stopped upgrade")
                else {
                    return Ok(StoppedUpgrade::NotMoved(
                        "the sandbox was deleted".to_owned(),
                    ));
                };
                if subject.lifecycle != SandboxLifecycle::Stopped.as_str() {
                    return Ok(StoppedUpgrade::NotMoved(
                        "the sandbox is no longer stopped".to_owned(),
                    ));
                }
                if let Some(refusal) = stopped_upgrade_refusal(&inputs, &subject, source, target) {
                    return Ok(refusal);
                }
                if matches!(explicit_outcome, Some(Ok(StoppedUpgrade::AlreadyOnTarget))) {
                    if !has_active_item_lease(pool, item).await {
                        return Ok(StoppedUpgrade::Held(
                            "the campaign item lease is no longer active".to_owned(),
                        ));
                    }
                    return Ok(StoppedUpgrade::NotMoved(
                        "the sandbox is not stopped on the campaign's target".to_owned(),
                    ));
                }
            }
            if !has_active_item_lease(pool, item).await {
                return Ok(StoppedUpgrade::Held(
                    "the campaign item lease is no longer active".to_owned(),
                ));
            }
        }
        let outcome = explicit_outcome.unwrap_or(Ok(StoppedUpgrade::Upgraded));
        if matches!(outcome, Ok(StoppedUpgrade::Upgraded))
            && let Some(pool) = &self.persist_pool
        {
            let pool_db = pplx_space_postgres_pool::Db::from(pool.clone());
            let mut tx = pool_db
                .begin()
                .await
                .expect("opening fake stopped upgrade transaction");
            let locked_inputs = Inputs::read_locked_for_completion(&mut tx)
                .await
                .expect("locking policy and catalog inside fake stopped upgrade write");
            let _locked_sandbox: Option<i32> = sqlx::query_scalar(sql!(
                "SELECT 1 FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE"
            ))
            .bind(sandbox)
            .fetch_optional(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
            .await
            .expect("locking sandbox row inside fake stopped upgrade write");
            let _locked_projection: Option<i32> = sqlx::query_scalar(sql!(
                "SELECT 1 FROM sandbox_observed_states WHERE sandbox_id = $1 FOR UPDATE"
            ))
            .bind(sandbox)
            .fetch_optional(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
            .await
            .expect("locking sandbox projection row inside fake stopped upgrade write");
            let Some(subject) = store::subject_sandbox(&mut tx, sandbox)
                .await
                .expect("re-reading subject sandbox inside fake stopped upgrade write")
            else {
                return Ok(StoppedUpgrade::NotMoved(
                    "the sandbox was deleted".to_owned(),
                ));
            };
            if subject.lifecycle != SandboxLifecycle::Stopped.as_str() {
                return Ok(StoppedUpgrade::NotMoved(
                    "the sandbox is no longer stopped".to_owned(),
                ));
            }
            if let Some(refusal) = stopped_upgrade_refusal(&locked_inputs, &subject, source, target)
            {
                return Ok(refusal);
            }
            let leasing = [
                pplx_space_runtime_upgrade_campaign_store::CampaignPhase::Canary.as_str(),
                pplx_space_runtime_upgrade_campaign_store::CampaignPhase::Rolling.as_str(),
            ];
            let updated = sqlx::query(sql!(
                "UPDATE sandbox_observed_states
                 SET execution_metadata = $2,
                     runtime_version = NULL,
                     state_format_version = NULL
                 WHERE sandbox_id = $1
                   AND EXISTS (
                       SELECT 1
                       FROM runtime_upgrade_items AS i
                       JOIN runtime_upgrade_campaigns AS c ON c.id = i.campaign_id
                       WHERE i.campaign_id = $3
                         AND i.subject_kind = $4
                         AND i.subject_id = $1
                         AND i.phase = $5
                         AND i.lease_token = $6
                         AND i.lease_expires_at > clock_timestamp()
                         AND c.phase = ANY($7)
                   )"
            ))
            .bind(sandbox)
            .bind(serde_json::json!({ "environment": target.to_string() }))
            .bind(item.campaign_id)
            .bind(item.subject_kind.as_str())
            .bind(pplx_space_runtime_upgrade_campaign_store::ItemPhase::InFlight.as_str())
            .bind(item.lease_token)
            .bind(&leasing[..])
            .execute(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
            .await
            .expect("persisting fake stopped upgrade target");
            if updated.rows_affected() == 0 {
                if !has_active_item_lease(
                    pplx_space_postgres_pool::Executor::into_sqlx(&mut tx),
                    item,
                )
                .await
                {
                    return Ok(StoppedUpgrade::Held(
                        "the campaign item lease is no longer active".to_owned(),
                    ));
                }
                return Ok(StoppedUpgrade::NotMoved(
                    "the stopped sandbox has no published node projection".to_owned(),
                ));
            }
            tx.commit()
                .await
                .expect("committing fake stopped upgrade target");
        }
        outcome
    }

    async fn stop(
        &self,
        item: &LeasedItem,
        record_stop: bool,
        sandbox_id: SandboxId,
        source: EnvironmentReference,
        target: EnvironmentReference,
    ) -> Result<GuardedStop, DispatchError> {
        self.dispatch_stop(item, record_stop, sandbox_id, source, target)
            .await
    }

    async fn start(
        &self,
        item: &LeasedItem,
        sandbox_id: SandboxId,
        stop: StopFence,
        source: EnvironmentReference,
        target: EnvironmentReference,
    ) -> Result<TargetStart, DispatchError> {
        let sandbox = sandbox_id.as_uuid();
        {
            let mut state = self.state();
            state.start_sources.push(source);
            state.start_targets.push(target);
            state.start_fences.push((sandbox, stop.clone(), target));
        }
        let in_flight = self.enter_in_flight(sandbox, Call::Start(sandbox));
        let node = in_flight.node();
        tokio::task::yield_now().await;
        drop(in_flight);
        let (
            explicit_outcome,
            user_restarted,
            external_stopped,
            lingering_starting,
            lingering_started_on_target,
            allow_before_start,
            unretire_before_start,
        ) = {
            let mut state = self.state();
            let user_restarted = state.user_restarts_before_start.remove(&sandbox);
            let external_stopped = state.external_stop_before_start.remove(&sandbox);
            let lingering_starting = state.lingering_starting_before_start.remove(&sandbox);
            let lingering_started_on_target = state
                .lingering_started_on_target_before_start
                .remove(&sandbox);
            let allow_before_start = state.allow_source_before_start.remove(&sandbox);
            let unretire_before_start = state.unretire_source_before_start.remove(&sandbox);
            let scripted = state
                .start_script
                .get_mut(&sandbox)
                .and_then(VecDeque::pop_front);
            (
                scripted.or_else(|| state.start_default.clone()),
                user_restarted,
                external_stopped,
                lingering_starting,
                lingering_started_on_target,
                allow_before_start,
                unretire_before_start,
            )
        };
        if unretire_before_start && let Some(retirement) = &self.memory_retirement {
            retirement.unretire(source);
        }
        if allow_before_start && let Some(pool) = &self.persist_pool {
            let mut tx = pool
                .begin()
                .await
                .expect("opening transaction for simulated pre-start source allow");
            pplx_space_runtime_environment_policy_store::set_environment_state(
                &mut *tx,
                source,
                RuntimeEnvironmentState::Allowed,
                &change(),
            )
            .await
            .expect("allowing source before fake start");
            tx.commit()
                .await
                .expect("committing simulated pre-start source allow");
        }
        if external_stopped && let Some(pool) = &self.persist_pool {
            use pplx_space_public_api::{
                OperationKind, OperationState, OperationTargetType, PublicSandboxId,
            };
            let target_id = PublicSandboxId::from(SandboxId::from_uuid(sandbox)).to_string();
            sqlx::query(sql!(
                "INSERT INTO public_operations (
                     operation_id, org_id, actor_user_id, kind, target_type, target_id,
                     state, requested_at
                 )
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
            ))
            .bind(Uuid::now_v7())
            .bind(SEED_ORG_ID)
            .bind(SEED_USER_ID)
            .bind(OperationKind::StopSandbox.as_str())
            .bind(OperationTargetType::Sandbox.as_str())
            .bind(target_id)
            .bind(OperationState::Queued.as_str())
            .bind(to_offset_date_time(stop.stopped_at))
            .execute(pool)
            .await
            .expect("inserting simulated queued external stop before start claim");
        }
        if lingering_starting && let Some(pool) = &self.persist_pool {
            sqlx::query(sql!(
                "UPDATE sandboxes
                 SET lifecycle_changed_at = lifecycle_changed_at - INTERVAL '1 second'
                 WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await
            .expect("aging stopped timestamp before simulated lingering starting");
            set_lifecycle(pool, sandbox, SandboxLifecycle::Starting.as_str())
                .await
                .expect("simulating lingering starting before start claim");
        }
        if lingering_started_on_target && let Some(pool) = &self.persist_pool {
            let mut tx = pool
                .begin()
                .await
                .expect("beginning simulated lingering start settlement");
            let matches_fence = self
                .state()
                .item_stopped_at
                .get(&(item.campaign_id, sandbox))
                .and_then(RecordedStop::as_fence)
                == Some(&stop);
            assert!(
                matches_fence,
                "simulated lingering target start requires matching stop fence for sandbox {sandbox}"
            );
            sqlx::query(sql!(
                "UPDATE sandboxes
                 SET lifecycle = $2,
                     current_local_artifact_id = CASE
                         WHEN current_local_artifact_kind = 'disk' THEN NULL
                         ELSE current_local_artifact_id
                     END,
                     current_local_artifact_kind = CASE
                         WHEN current_local_artifact_kind = 'disk' THEN NULL
                         ELSE current_local_artifact_kind
                     END,
                     current_local_artifact_origin = CASE
                         WHEN current_local_artifact_kind = 'disk' THEN NULL
                         ELSE current_local_artifact_origin
                     END
                 WHERE id = $1"
            ))
            .bind(sandbox)
            .bind(SandboxLifecycle::Started.as_str())
            .execute(&mut *tx)
            .await
            .expect("simulating lingering started on target before start claim");
            let marked = store::mark_starting_on_target(
                &mut *tx,
                item.campaign_id,
                item.subject_kind,
                sandbox,
            )
            .await
            .expect("marking simulated lingering start on target");
            assert!(
                marked,
                "simulated lingering target start expected active campaign item for sandbox {sandbox}"
            );
            let settled_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
                "UPDATE sandboxes
                 SET lifecycle_changed_at = GREATEST(
                     lifecycle_changed_at,
                     $2 + INTERVAL '1 microsecond'
                 )
                 WHERE id = $1
                 RETURNING lifecycle_changed_at"
            ))
            .bind(sandbox)
            .bind(to_offset_date_time(stop.settled_stopped_at))
            .fetch_one(&mut *tx)
            .await
            .expect("ensuring simulated lingering target start orders strictly after stop");
            publish_target_observed_execution(
                &mut tx,
                sandbox,
                target,
                self.nodes.get(&sandbox).copied(),
            )
            .await
            .expect("binding simulated lingering start to target in same transaction");
            tx.commit()
                .await
                .expect("committing simulated lingering target start");
            let mut simulated_claim = StartingClaim::from_stop(stop.clone());
            simulated_claim.starting_at = Some(to_jiff(settled_at));
            self.record_item_starting_on_target_sync(
                item.campaign_id,
                sandbox,
                simulated_claim.clone(),
            );
            self.state()
                .node_dispatched_campaign_starts
                .insert((item.campaign_id, sandbox), simulated_claim);
        }
        if user_restarted && let Some(pool) = &self.persist_pool {
            // Simulate a user starting and stopping the sandbox between the
            // driver's read/stop and `start`'s guarded row claim; backdating
            // before the user's stop ensures `sandboxes_touch_lifecycle_changed_at`
            // stamps a strictly newer `lifecycle_changed_at` without sleeping.
            sqlx::query(sql!(
                "UPDATE sandboxes
                 SET lifecycle_changed_at = lifecycle_changed_at - INTERVAL '1 second'
                 WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await
            .expect("aging stopped timestamp before simulated user restart");
            set_lifecycle(pool, sandbox, SandboxLifecycle::Started.as_str())
                .await
                .expect("simulating user start before start claim");
            set_lifecycle(pool, sandbox, SandboxLifecycle::Stopped.as_str())
                .await
                .expect("simulating user stop before start claim");
            let user_stopped = store::subject_sandbox(pool, sandbox)
                .await
                .expect("reading simulated user stop")
                .expect("simulated user-stopped sandbox exists");
            self.state()
                .user_restarted_stopped_at
                .insert(sandbox, user_stopped.lifecycle_changed_at);
        }
        let mut outcome = explicit_outcome.unwrap_or(Ok(TargetStart::Started));
        let should_claim = matches!(
            outcome,
            Ok(TargetStart::Started | TargetStart::AlreadyOnTarget)
        );
        if should_claim {
            let mut already_on_target = false;
            let mut pre_claim_placement: Option<(String, Option<NodeId>)> = None;
            let claim = if let Some(pool) = &self.persist_pool {
                let pool_db = pplx_space_postgres_pool::Db::from(pool.clone());
                let mut tx = pool_db
                    .begin()
                    .await
                    .expect("opening fake start claim transaction");
                // Canonical lock order across every multi-table dispatcher
                // and completion transaction: `runtime_upgrade_campaigns` ->
                // `runtime_environment_policy` -> `runtime_environments` ->
                // `sandboxes` -> `sandbox_observed_states` ->
                // `runtime_upgrade_items`.
                if !store::share_lock_leasing_force_restarts(&mut tx, item.campaign_id)
                    .await
                    .expect("share-locking leasing force_restarts campaign before fake start")
                {
                    return Ok(TargetStart::HeldStopped(
                        "the campaign item lease is no longer active".to_owned(),
                    ));
                }
                let inputs = Inputs::read_locked_for_completion(&mut tx)
                    .await
                    .expect("locking policy and catalog before fake start");
                pre_claim_placement = sqlx::query_as(sql!(
                    "SELECT placement, active_node_id FROM sandboxes WHERE id = $1 FOR UPDATE"
                ))
                .bind(sandbox)
                .fetch_optional(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
                .await
                .expect("locking sandbox row before fake start");
                sqlx::query(sql!(
                    "SELECT 1 FROM sandbox_observed_states WHERE sandbox_id = $1 FOR UPDATE"
                ))
                .bind(sandbox)
                .execute(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
                .await
                .expect("locking sandbox projection row before fake start");
                let item_phase: Option<String> = sqlx::query_scalar(sql!(
                    "SELECT phase
                     FROM runtime_upgrade_items
                     WHERE campaign_id = $1
                       AND subject_kind = $2
                       AND subject_id = $3
                     FOR UPDATE"
                ))
                .bind(item.campaign_id)
                .bind(item.subject_kind.as_str())
                .bind(sandbox)
                .fetch_optional(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
                .await
                .expect("locking campaign item row inside fake start claim transaction");
                if !has_active_item_lease(
                    pplx_space_postgres_pool::Executor::into_sqlx(&mut tx),
                    item,
                )
                .await
                    || matches!(item_phase.as_deref(), None | Some("done" | "skipped"))
                {
                    return Ok(TargetStart::HeldStopped(
                        "the campaign item lease is no longer active".to_owned(),
                    ));
                }
                match store::external_stop_since(
                    &mut tx,
                    sandbox,
                    to_offset_date_time(stop.initiated_at),
                    to_offset_date_time(stop.dispatched_at),
                )
                .await
                .expect("checking external stop operations before fake start")
                {
                    store::ExternalOperation::Succeeded => {
                        return Ok(TargetStart::NotOnTarget(
                            super::super::force_restarts::EXTERNAL_STOP_SUPERSEDED.to_owned(),
                        ));
                    }
                    store::ExternalOperation::InFlight => {
                        return Ok(TargetStart::HeldStopped(
                            super::super::force_restarts::EXTERNAL_OPERATION_IN_FLIGHT.to_owned(),
                        ));
                    }
                    store::ExternalOperation::None => {}
                }
                let Some(subject) = store::subject_sandbox(&mut tx, sandbox)
                    .await
                    .expect("reading subject sandbox before fake start")
                else {
                    return Ok(TargetStart::NotOnTarget(
                        "the sandbox was deleted".to_owned(),
                    ));
                };
                let subject_changed_at = to_jiff(subject.lifecycle_changed_at);
                let since = to_offset_date_time(stop.stopped_at);
                let settled_since = to_offset_date_time(stop.settled_stopped_at);
                let exec_owned = if let Some(exec) = &stop.k8s_stopped_execution {
                    match store::stopped_execution_ownership(
                        &mut tx,
                        sandbox,
                        since,
                        settled_since,
                        exec.generation,
                        &exec.pod_uid,
                    )
                    .await
                    .expect("checking stopped execution ownership before fake start")
                    {
                        store::StoppedExecutionOwnership::Owned => true,
                        store::StoppedExecutionOwnership::InFlight => {
                            return Ok(TargetStart::HeldStopped(
                                super::super::force_restarts::EXTERNAL_OPERATION_IN_FLIGHT
                                    .to_owned(),
                            ));
                        }
                        store::StoppedExecutionOwnership::Superseded => false,
                    }
                } else {
                    subject_changed_at == stop.settled_stopped_at && !subject.pinned_stop_disk
                };
                let stop_owned =
                    if subject.lifecycle == SandboxLifecycle::Stopped.as_str() && exec_owned {
                        match store::external_activation_since(&mut tx, sandbox, since)
                            .await
                            .expect("checking external activations before fake start")
                        {
                            store::ExternalOperation::None => true,
                            store::ExternalOperation::InFlight => {
                                return Ok(TargetStart::HeldStopped(
                                    super::super::force_restarts::EXTERNAL_OPERATION_IN_FLIGHT
                                        .to_owned(),
                                ));
                            }
                            store::ExternalOperation::Succeeded => false,
                        }
                    } else {
                        false
                    };
                if !stop_owned {
                    return Ok(TargetStart::NotOnTarget(
                        "the sandbox changed lifecycle since this campaign stopped it".to_owned(),
                    ));
                }
                if let Some(refusal) = start_claim_refusal(
                    &inputs,
                    &subject,
                    source,
                    target,
                    self.memory_is_retired(source),
                ) {
                    return Ok(refusal);
                }
                let attributed = subject
                    .effective_execution()
                    .and_then(|exec| inputs.attributed(exec));
                already_on_target = attributed == Some(target);
                let claimed_starting_at: Option<time::OffsetDateTime> = sqlx::query_scalar(sql!(
                    "UPDATE sandboxes
                     SET lifecycle = $3,
                         placement = 'on_node',
                         active_node_id = COALESCE($5, active_node_id)
                     WHERE id = $1
                       AND lifecycle = $2
                       AND lifecycle_changed_at = $4
                     RETURNING lifecycle_changed_at"
                ))
                .bind(sandbox)
                .bind(SandboxLifecycle::Stopped.as_str())
                .bind(SandboxLifecycle::Starting.as_str())
                .bind(subject.lifecycle_changed_at)
                .bind(node)
                .fetch_optional(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
                .await
                .expect("claiming fake start lifecycle");
                let Some(claimed_starting_at) = claimed_starting_at else {
                    return Ok(TargetStart::NotOnTarget(
                        "the sandbox changed lifecycle since this campaign stopped it".to_owned(),
                    ));
                };
                if !store::mark_leased_starting_on_target(&mut tx, item)
                    .await
                    .expect("marking fake leased item starting on target")
                {
                    let _ = tx.rollback().await;
                    return Ok(TargetStart::HeldStopped(
                        "the campaign item lease is no longer active".to_owned(),
                    ));
                }
                let (prev_placement, prev_active_node_id) = match &pre_claim_placement {
                    Some((placement, active_node)) => {
                        (Some(placement.clone()), active_node.map(NodeId::as_uuid))
                    }
                    None => (None, None),
                };
                let claim = StartingClaim {
                    stop: stop.clone(),
                    starting_at: Some(to_jiff(claimed_starting_at)),
                    prev_placement,
                    prev_active_node_id,
                };
                tx.commit()
                    .await
                    .expect("committing fake start claim transaction");
                {
                    let mut state = self.state();
                    state
                        .node_admitted_campaign_stops
                        .remove(&(item.campaign_id, sandbox));
                    state
                        .node_dispatched_campaign_starts
                        .remove(&(item.campaign_id, sandbox));
                }
                self.record_item_starting_on_target_sync(item.campaign_id, sandbox, claim.clone());
                claim
            } else {
                let claim = StartingClaim::from_stop(stop.clone());
                self.record_item_starting_on_target_sync(item.campaign_id, sandbox, claim.clone());
                claim
            };
            let pre_admission_start_barrier =
                self.state().pre_admission_start_barriers.remove(&sandbox);
            if let Some((claimed_tx, release_rx)) = pre_admission_start_barrier {
                let _ = claimed_tx.send(());
                let _ = release_rx.await;
            }
            self.resolve_ambiguous_rollback_fence((item.campaign_id, sandbox, claim.starting_at))
                .await;
            let (undispatched_start_deadline_advance, pre_dispatch_error) = {
                let mut state = self.state();
                if state.rolled_back_start_episodes.contains_key(&(
                    item.campaign_id,
                    sandbox,
                    claim.starting_at,
                )) || state.item_stopped_at.get(&(item.campaign_id, sandbox))
                    != Some(&RecordedStop::StartingOnTarget(claim.clone()))
                {
                    return Ok(TargetStart::NotOnTarget(
                        "the claimed starting episode was rolled back before node admission"
                            .to_owned(),
                    ));
                }
                let advance = state.undispatched_start_deadline_advances.remove(&sandbox);
                let error = if advance.is_none() {
                    state
                        .pre_dispatch_start_errors
                        .get_mut(&sandbox)
                        .and_then(VecDeque::pop_front)
                } else {
                    None
                };
                (advance, error)
            };
            if let Some(advance) = undispatched_start_deadline_advance {
                pause_and_hang_past_deadline(advance).await;
            }
            if let Some(error) = pre_dispatch_error {
                if let Some(pool) = &self.persist_pool {
                    let mut tx = pool
                        .begin()
                        .await
                        .expect("opening transaction to roll back fake undispatched start");
                    let _locked_sandbox: Option<i32> = sqlx::query_scalar(sql!(
                        "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"
                    ))
                    .bind(sandbox)
                    .fetch_optional(&mut *tx)
                    .await
                    .expect("locking sandbox row during pre-dispatch start rollback");
                    let item_phase: Option<String> = sqlx::query_scalar(sql!(
                        "SELECT phase
                         FROM runtime_upgrade_items
                         WHERE campaign_id = $1
                           AND subject_kind = $2
                           AND subject_id = $3
                         FOR UPDATE"
                    ))
                    .bind(item.campaign_id)
                    .bind(item.subject_kind.as_str())
                    .bind(sandbox)
                    .fetch_optional(&mut *tx)
                    .await
                    .expect("locking campaign item row during pre-dispatch start rollback");
                    if has_active_item_lease(&mut *tx, item).await
                        && !matches!(item_phase.as_deref(), None | Some("done" | "skipped"))
                    {
                        let leasing = [
                            CampaignPhase::Canary.as_str(),
                            CampaignPhase::Rolling.as_str(),
                        ];
                        let (prev_placement, prev_active_node_id) =
                            pre_claim_placement.unwrap_or_else(|| ("on_node".to_owned(), node));
                        let starting_at = claim.starting_at.map(to_offset_date_time);
                        let rolled_back: Option<time::OffsetDateTime> = sqlx::query_scalar(sql!(
                            "UPDATE sandboxes
                             SET lifecycle = $2,
                                 placement = $4,
                                 active_node_id = $5
                             WHERE id = $1
                               AND lifecycle = $3
                               AND ($6::timestamptz IS NULL OR lifecycle_changed_at = $6)
                               AND EXISTS (
                                   SELECT 1
                                   FROM runtime_upgrade_items AS i
                                   JOIN runtime_upgrade_campaigns AS c ON c.id = i.campaign_id
                                   WHERE i.campaign_id = $7
                                     AND i.subject_kind = $8
                                     AND i.subject_id = $1
                                     AND i.phase = $9
                                     AND i.lease_token = $10
                                     AND i.lease_expires_at > clock_timestamp()
                                     AND c.phase = ANY($11)
                               )
                             RETURNING lifecycle_changed_at"
                        ))
                        .bind(sandbox)
                        .bind(SandboxLifecycle::Stopped.as_str())
                        .bind(SandboxLifecycle::Starting.as_str())
                        .bind(prev_placement)
                        .bind(prev_active_node_id)
                        .bind(starting_at)
                        .bind(item.campaign_id)
                        .bind(item.subject_kind.as_str())
                        .bind(ItemPhase::InFlight.as_str())
                        .bind(item.lease_token)
                        .bind(&leasing[..])
                        .fetch_optional(&mut *tx)
                        .await
                        .expect("rolling back fake undispatched start to stopped");
                        if let Some(rolled_back) = rolled_back {
                            store::clear_leased_starting_on_target(&mut *tx, item)
                                .await
                                .expect(
                                    "clearing starting_on_target during pre-dispatch start rollback",
                                );
                            tx.commit()
                                .await
                                .expect("committing fake undispatched start rollback");
                            self.revert_item_starting_to_stopped_sync(
                                item.campaign_id,
                                sandbox,
                                &claim,
                                to_jiff(rolled_back),
                            );
                        }
                    }
                }
                return Err(error);
            }
            self.resolve_ambiguous_rollback_fence((item.campaign_id, sandbox, claim.starting_at))
                .await;
            let (post_claim_deadline_advance, post_claim_error) = {
                let mut state = self.state();
                if state.rolled_back_start_episodes.contains_key(&(
                    item.campaign_id,
                    sandbox,
                    claim.starting_at,
                )) || state.item_stopped_at.get(&(item.campaign_id, sandbox))
                    != Some(&RecordedStop::StartingOnTarget(claim.clone()))
                {
                    return Ok(TargetStart::NotOnTarget(
                        "the claimed starting episode was rolled back before node admission"
                            .to_owned(),
                    ));
                }
                state
                    .node_dispatched_campaign_starts
                    .insert((item.campaign_id, sandbox), claim.clone());
                state.node_admitted_start_episodes.push((
                    item.campaign_id,
                    sandbox,
                    claim.starting_at,
                ));
                let advance = state.post_claim_start_deadline_advances.remove(&sandbox);
                let error = if advance.is_none() {
                    state
                        .post_claim_start_errors
                        .get_mut(&sandbox)
                        .and_then(VecDeque::pop_front)
                } else {
                    None
                };
                (advance, error)
            };
            if let Some(advance) = post_claim_deadline_advance {
                pause_and_hang_past_deadline(advance).await;
            }
            if let Some(error) = post_claim_error {
                return Err(error);
            }
            if let Some(pool) = &self.persist_pool {
                let settled =
                    settle_started_on_target(pool, sandbox, claim.starting_at, target, node)
                        .await
                        .expect("settling fake start lifecycle and target metadata");
                if !settled {
                    let mut state = self.state();
                    if state
                        .node_dispatched_campaign_starts
                        .get(&(item.campaign_id, sandbox))
                        == Some(&claim)
                    {
                        state
                            .node_dispatched_campaign_starts
                            .remove(&(item.campaign_id, sandbox));
                    }
                    return Ok(TargetStart::NotOnTarget(
                        "the sandbox left the claimed starting episode before start settled"
                            .to_owned(),
                    ));
                }
                outcome = Ok(if already_on_target {
                    TargetStart::AlreadyOnTarget
                } else {
                    TargetStart::Started
                });
            }
            self.record_item_started_on_target(item.campaign_id, item.subject_kind, sandbox, stop)
                .await;
        }
        outcome
    }

    async fn recover_undispatched_start(
        &self,
        item: &LeasedItem,
        sandbox_id: SandboxId,
        claim: StartingClaim,
    ) -> Result<StartingRecovery, DispatchError> {
        self.dispatch_recover_undispatched_start(item, sandbox_id, claim)
            .await
    }

    async fn item_stop(&self, item: &LeasedItem) -> Result<Option<RecordedStop>, DispatchError> {
        self.dispatch_item_stop(item).await
    }

    async fn clear_stopped_at(
        &self,
        item: &LeasedItem,
        expected: RecordedStop,
    ) -> Result<(), DispatchError> {
        self.dispatch_clear_stopped_at(item, expected).await
    }
}
