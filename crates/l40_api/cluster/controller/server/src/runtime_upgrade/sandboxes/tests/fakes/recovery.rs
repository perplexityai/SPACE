//! Undispatched-start rollback recovery, cancellation-safe provisional episode
//! fencing, and recorded-stop inspection/clearing helpers for `FakeDispatcher`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use pplx_space_runtime_upgrade_campaign_store::{CampaignId, CampaignPhase, ItemPhase, LeasedItem};
use pplx_space_sql_locator::sql;

use super::super::*;
use super::helpers::has_active_item_lease;
use super::{AmbiguousRollbackAttempt, FakeDispatcher, FakeState, StartEpisodeKey};

type EpisodeFence = StartEpisodeKey;

struct ResolverPidGuard {
    state: Arc<Mutex<FakeState>>,
    sandbox: Uuid,
    pid: i32,
}

impl Drop for ResolverPidGuard {
    fn drop(&mut self) {
        let mut state = self.state.lock().expect("fake dispatcher mutex poisoned");
        if state.ambiguous_resolver_backend_pids.get(&self.sandbox) == Some(&self.pid) {
            state.ambiguous_resolver_backend_pids.remove(&self.sandbox);
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum RollbackCommitState {
    /// `tx.commit()` has not started yet: dropping the guard (explicit rollback
    /// or task cancellation) removes the provisional fence immediately if its
    /// `attempt_id` still owns `rolled_back_start_episodes`.
    NotSent,
    /// `tx.commit()` was polled and cancelled mid-flight: keep the provisional
    /// fence in `rolled_back_start_episodes` and record
    /// `(attempt_id, rolled_back_at, rollback_xid)` in
    /// `ambiguous_rollback_start_episodes` so the next reader waits on the
    /// sandbox row lock and resolves from PostgreSQL's `pg_xact_status`
    /// whether the rollback transaction committed before removing or retaining
    /// the fence.
    InFlightCommit {
        rolled_back_at: jiff::Timestamp,
        rollback_xid: String,
    },
    /// `tx.commit()` succeeded: retain the fence permanently.
    Committed,
}

struct ProvisionalRollbackFence {
    state: Arc<Mutex<FakeState>>,
    episode_fence: EpisodeFence,
    attempt_id: Uuid,
    commit_state: RollbackCommitState,
}

impl ProvisionalRollbackFence {
    fn new(state: &Arc<Mutex<FakeState>>, episode_fence: EpisodeFence, attempt_id: Uuid) -> Self {
        Self {
            state: Arc::clone(state),
            episode_fence,
            attempt_id,
            commit_state: RollbackCommitState::NotSent,
        }
    }

    fn mark_commit_in_flight(&mut self, rolled_back_at: jiff::Timestamp, rollback_xid: String) {
        self.commit_state = RollbackCommitState::InFlightCommit {
            rolled_back_at,
            rollback_xid,
        };
    }

    fn mark_aborted(&mut self) {
        self.commit_state = RollbackCommitState::NotSent;
    }

    fn mark_committed(&mut self) {
        self.commit_state = RollbackCommitState::Committed;
        let mut state = self.state.lock().expect("fake dispatcher mutex poisoned");
        if state.rolled_back_start_episodes.get(&self.episode_fence) == Some(&self.attempt_id) {
            state
                .rolled_back_start_episodes
                .insert(self.episode_fence, Uuid::nil());
        }
        if state
            .ambiguous_rollback_start_episodes
            .get(&self.episode_fence)
            .map(|entry| entry.attempt_id)
            == Some(self.attempt_id)
        {
            state
                .ambiguous_rollback_start_episodes
                .remove(&self.episode_fence);
        }
    }
}

impl Drop for ProvisionalRollbackFence {
    fn drop(&mut self) {
        match &self.commit_state {
            RollbackCommitState::NotSent => {
                let mut state = self.state.lock().expect("fake dispatcher mutex poisoned");
                if state.rolled_back_start_episodes.get(&self.episode_fence)
                    == Some(&self.attempt_id)
                {
                    state.rolled_back_start_episodes.remove(&self.episode_fence);
                }
                if state
                    .ambiguous_rollback_start_episodes
                    .get(&self.episode_fence)
                    .map(|entry| entry.attempt_id)
                    == Some(self.attempt_id)
                {
                    state
                        .ambiguous_rollback_start_episodes
                        .remove(&self.episode_fence);
                }
            }
            RollbackCommitState::InFlightCommit {
                rolled_back_at,
                rollback_xid,
            } => {
                let mut state = self.state.lock().expect("fake dispatcher mutex poisoned");
                if state.rolled_back_start_episodes.get(&self.episode_fence)
                    == Some(&self.attempt_id)
                {
                    state.ambiguous_rollback_start_episodes.insert(
                        self.episode_fence,
                        AmbiguousRollbackAttempt {
                            attempt_id: self.attempt_id,
                            rolled_back_at: *rolled_back_at,
                            rollback_xid: rollback_xid.clone(),
                        },
                    );
                }
            }
            RollbackCommitState::Committed => {}
        }
    }
}

impl FakeDispatcher {
    pub(in crate::runtime_upgrade::sandboxes::tests) fn pause_recover_undispatched_during_commit(
        &self,
        sandbox: Uuid,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<bool>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        self.state()
            .during_recover_undispatched_commit
            .insert(sandbox, (entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    pub(in crate::runtime_upgrade::sandboxes::tests) async fn wait_until_resolver_blocked_by_rollback<
        T,
    >(
        &self,
        pool: &PgPool,
        sandbox: Uuid,
        resumed_start_task: &tokio::task::JoinHandle<T>,
    ) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            assert!(
                !resumed_start_task.is_finished(),
                "resumed start finished before its ambiguous-fence resolver blocked on the rollback session's row lock"
            );
            let pids = {
                let state = self.state();
                state
                    .ambiguous_resolver_backend_pids
                    .get(&sandbox)
                    .copied()
                    .zip(state.in_flight_rollback_backend_pids.get(&sandbox).copied())
            };
            if let Some((resolver_pid, rollback_pid)) = pids {
                let blocked: bool =
                    sqlx::query_scalar(sql!("SELECT $2 = ANY(pg_blocking_pids($1))"))
                        .bind(resolver_pid)
                        .bind(rollback_pid)
                        .fetch_one(pool)
                        .await
                        .expect("querying pg_blocking_pids for ambiguous rollback resolver");
                if blocked {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for PostgreSQL to report resolver session blocked by rollback session for sandbox {sandbox}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    pub(in crate::runtime_upgrade::sandboxes::tests) fn is_rolled_back_start_episode(
        &self,
        campaign_id: CampaignId,
        sandbox: Uuid,
        starting_at: Option<jiff::Timestamp>,
    ) -> bool {
        self.state()
            .rolled_back_start_episodes
            .contains_key(&(campaign_id, sandbox, starting_at))
    }

    pub(in crate::runtime_upgrade::sandboxes::tests) async fn cancel_recovery_during_commit(
        &self,
        item: &LeasedItem,
        sandbox: Uuid,
        claim: StartingClaim,
    ) -> tokio::sync::oneshot::Sender<bool> {
        let (entered_rx, commit_outcome_tx) =
            self.pause_recover_undispatched_during_commit(sandbox);
        let dispatcher = self.clone();
        let leased = item.clone();
        let starting_at = claim.starting_at;
        let mut task = tokio::spawn(async move {
            dispatcher
                .recover_undispatched_start(&leased, SandboxId::from_uuid(sandbox), claim)
                .await
        });
        super::helpers::await_claimed_start(
            &mut task,
            entered_rx,
            "recover_undispatched_start cancelled during commit barrier",
        )
        .await;
        task.abort();
        let _ = task.await;
        assert!(
            self.is_rolled_back_start_episode(item.campaign_id, sandbox, starting_at),
            "cancelling recover_undispatched_start at the commit boundary must retain the fence until resolved under row lock"
        );
        commit_outcome_tx
    }

    pub(super) async fn resolve_ambiguous_rollback_fence(&self, episode_fence: EpisodeFence) {
        let Some(AmbiguousRollbackAttempt {
            attempt_id: observed_attempt_id,
            rolled_back_at: expected_rolled_back_at,
            rollback_xid,
        }) = self
            .state()
            .ambiguous_rollback_start_episodes
            .get(&episode_fence)
            .cloned()
        else {
            return;
        };
        let Some(pool) = &self.persist_pool else {
            let mut state = self.state();
            if state
                .ambiguous_rollback_start_episodes
                .get(&episode_fence)
                .map(|entry| entry.attempt_id)
                == Some(observed_attempt_id)
            {
                state
                    .ambiguous_rollback_start_episodes
                    .remove(&episode_fence);
                if state.rolled_back_start_episodes.get(&episode_fence)
                    == Some(&observed_attempt_id)
                {
                    state.rolled_back_start_episodes.remove(&episode_fence);
                }
            }
            return;
        };
        let (campaign_id, sandbox, starting_at) = episode_fence;
        let mut tx = pool
            .begin()
            .await
            .expect("opening transaction to resolve ambiguous undispatched start rollback");
        let resolver_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *tx)
            .await
            .expect("reading resolver backend pid");
        self.state()
            .ambiguous_resolver_backend_pids
            .insert(sandbox, resolver_pid);
        let _resolver_pid_guard = ResolverPidGuard {
            state: Arc::clone(&self.state),
            sandbox,
            pid: resolver_pid,
        };
        let row: Option<(String, time::OffsetDateTime)> = sqlx::query_as(sql!(
            "SELECT lifecycle, lifecycle_changed_at
             FROM sandboxes
             WHERE id = $1
             FOR UPDATE"
        ))
        .bind(sandbox)
        .fetch_optional(&mut *tx)
        .await
        .expect("locking and reading sandbox state for ambiguous rollback resolution");
        let xact_status: Option<String> =
            sqlx::query_scalar(sql!("SELECT pg_xact_status($1::text::xid8)"))
                .bind(rollback_xid.as_str())
                .fetch_one(&mut *tx)
                .await
                .expect("reading rollback transaction commit status");
        let rollback_committed = xact_status.as_deref() == Some("committed");
        let still_owns_starting_episode = row.as_ref().is_some_and(|(lifecycle, changed_at)| {
            lifecycle == SandboxLifecycle::Starting.as_str()
                && starting_at.is_none_or(|ts| *changed_at == to_offset_date_time(ts))
        });
        let exact_rollback_owns_stopped = row.as_ref().is_some_and(|(lifecycle, changed_at)| {
            lifecycle == SandboxLifecycle::Stopped.as_str()
                && to_jiff(*changed_at) == expected_rolled_back_at
        });
        {
            let mut state = self.state();
            if state.ambiguous_resolver_backend_pids.get(&sandbox) == Some(&resolver_pid) {
                state.ambiguous_resolver_backend_pids.remove(&sandbox);
            }
            if state
                .ambiguous_rollback_start_episodes
                .get(&episode_fence)
                .map(|entry| entry.attempt_id)
                == Some(observed_attempt_id)
            {
                state
                    .ambiguous_rollback_start_episodes
                    .remove(&episode_fence);
                if rollback_committed {
                    if state.rolled_back_start_episodes.get(&episode_fence)
                        == Some(&observed_attempt_id)
                    {
                        state
                            .rolled_back_start_episodes
                            .insert(episode_fence, Uuid::nil());
                    }
                    if exact_rollback_owns_stopped
                        && let Some(RecordedStop::StartingOnTarget(claim)) =
                            state.item_stopped_at.get(&(campaign_id, sandbox)).cloned()
                        && claim.starting_at == starting_at
                    {
                        state.item_stopped_at.insert(
                            (campaign_id, sandbox),
                            RecordedStop::Stopped(StopFence {
                                initiated_at: claim.stop.initiated_at,
                                dispatched_at: claim.stop.dispatched_at,
                                stopped_at: claim.stop.stopped_at,
                                settled_stopped_at: expected_rolled_back_at,
                                k8s_stopped_execution: claim.stop.k8s_stopped_execution,
                            }),
                        );
                    }
                } else if still_owns_starting_episode {
                    if state.rolled_back_start_episodes.get(&episode_fence)
                        == Some(&observed_attempt_id)
                    {
                        state.rolled_back_start_episodes.remove(&episode_fence);
                    }
                } else if state.rolled_back_start_episodes.get(&episode_fence)
                    == Some(&observed_attempt_id)
                {
                    state
                        .rolled_back_start_episodes
                        .insert(episode_fence, Uuid::nil());
                }
            }
        }
        drop(tx);
    }

    pub(super) async fn dispatch_recover_undispatched_start(
        &self,
        item: &LeasedItem,
        sandbox_id: SandboxId,
        claim: StartingClaim,
    ) -> Result<StartingRecovery, DispatchError> {
        let sandbox = sandbox_id.as_uuid();
        let key = (item.campaign_id, sandbox);
        let episode_fence = (item.campaign_id, sandbox, claim.starting_at);
        self.resolve_ambiguous_rollback_fence(episode_fence).await;
        if self.state().node_dispatched_campaign_starts.get(&key) == Some(&claim) {
            return Ok(StartingRecovery::StillStarting);
        }
        let Some(pool) = &self.persist_pool else {
            return Ok(StartingRecovery::StillStarting);
        };
        let mut tx = pool
            .begin()
            .await
            .expect("opening transaction for undispatched fake start recovery");
        let locked_sandbox: Option<(String, time::OffsetDateTime)> = sqlx::query_as(sql!(
            "SELECT lifecycle, lifecycle_changed_at
             FROM sandboxes
             WHERE id = $1
             FOR UPDATE"
        ))
        .bind(sandbox)
        .fetch_optional(&mut *tx)
        .await
        .expect("locking sandbox row during undispatched start recovery");
        let phase: Option<String> = sqlx::query_scalar(sql!(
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
        .expect("locking campaign item row during undispatched start recovery");
        if !has_active_item_lease(&mut *tx, item).await
            || matches!(phase.as_deref(), None | Some("done" | "skipped"))
        {
            return Ok(StartingRecovery::StillStarting);
        }
        let still_owns_starting_episode =
            locked_sandbox
                .as_ref()
                .is_some_and(|(lifecycle, changed_at)| {
                    lifecycle == SandboxLifecycle::Starting.as_str()
                        && claim
                            .starting_at
                            .is_none_or(|ts| *changed_at == to_offset_date_time(ts))
                });
        if !still_owns_starting_episode {
            // Another writer (such as an earlier recovery whose in-flight
            // COMMIT completed while we waited on `FOR UPDATE`) already moved
            // the row off this `'starting'` episode: preserve any existing
            // rollback fence and ambiguity record untouched for the resolver.
            return Ok(StartingRecovery::Settled);
        }
        let attempt_id = Uuid::now_v7();
        let mut fence_guard = {
            let mut state = self.state();
            if state.node_dispatched_campaign_starts.get(&key) == Some(&claim) {
                return Ok(StartingRecovery::StillStarting);
            }
            if state.rolled_back_start_episodes.get(&episode_fence) == Some(&Uuid::nil())
                || state.item_stopped_at.get(&key)
                    != Some(&RecordedStop::StartingOnTarget(claim.clone()))
            {
                return Ok(StartingRecovery::Settled);
            }
            state
                .rolled_back_start_episodes
                .insert(episode_fence, attempt_id);
            state
                .ambiguous_rollback_start_episodes
                .remove(&episode_fence);
            ProvisionalRollbackFence::new(&self.state, episode_fence, attempt_id)
        };
        let leasing = [
            CampaignPhase::Canary.as_str(),
            CampaignPhase::Rolling.as_str(),
        ];
        let starting_at = claim.starting_at.map(to_offset_date_time);
        let rolled_back: Option<time::OffsetDateTime> = sqlx::query_scalar(sql!(
            "UPDATE sandboxes
             SET lifecycle = $2,
                 placement = COALESCE($4, placement),
                 active_node_id = CASE
                     WHEN $5 THEN $6
                     ELSE active_node_id
                 END
             WHERE id = $1
               AND lifecycle = $3
               AND ($7::timestamptz IS NULL OR lifecycle_changed_at = $7)
               AND EXISTS (
                   SELECT 1
                   FROM runtime_upgrade_items AS i
                   JOIN runtime_upgrade_campaigns AS c ON c.id = i.campaign_id
                   WHERE i.campaign_id = $8
                     AND i.subject_kind = $9
                     AND i.subject_id = $1
                     AND i.phase = $10
                     AND i.lease_token = $11
                     AND i.lease_expires_at > clock_timestamp()
                     AND c.phase = ANY($12)
               )
             RETURNING lifecycle_changed_at"
        ))
        .bind(sandbox)
        .bind(SandboxLifecycle::Stopped.as_str())
        .bind(SandboxLifecycle::Starting.as_str())
        .bind(claim.prev_placement.as_deref())
        .bind(claim.prev_placement.is_some())
        .bind(claim.prev_active_node_id)
        .bind(starting_at)
        .bind(item.campaign_id)
        .bind(item.subject_kind.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .bind(item.lease_token)
        .bind(&leasing[..])
        .fetch_optional(&mut *tx)
        .await
        .expect("rolling back undispatched starting sandbox to stopped");
        let Some(rolled_back) = rolled_back else {
            let active = has_active_item_lease(&mut *tx, item).await;
            drop(fence_guard);
            if !active {
                return Ok(StartingRecovery::StillStarting);
            }
            return Ok(StartingRecovery::Settled);
        };
        let rollback_xid: String = sqlx::query_scalar(sql!("SELECT pg_current_xact_id()::text"))
            .fetch_one(&mut *tx)
            .await
            .expect("reading rollback transaction xid8");
        if item.attempts <= crate::runtime_upgrade::MAX_ATTEMPTS {
            let _ = store::clear_leased_starting_on_target(&mut *tx, item)
                .await
                .expect("clearing starting_on_target during undispatched fake start recovery");
        }
        let settled_stopped_at = to_jiff(rolled_back);
        let restored = StopFence {
            initiated_at: claim.stop.initiated_at,
            dispatched_at: claim.stop.dispatched_at,
            stopped_at: claim.stop.stopped_at,
            settled_stopped_at,
            k8s_stopped_execution: claim.stop.k8s_stopped_execution.clone(),
        };
        let pre_commit_barrier = self
            .state()
            .before_recover_undispatched_commit
            .remove(&sandbox);
        if let Some((entered_tx, release_rx)) = pre_commit_barrier {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
            if !has_active_item_lease(&mut *tx, item).await {
                tx.rollback()
                    .await
                    .expect("rolling back expired undispatched start recovery");
                drop(fence_guard);
                return Ok(StartingRecovery::StillStarting);
            }
        }
        // Only the sub-millisecond `clock_timestamp()`-to-`COMMIT` WAL-append
        // window remains once the `UPDATE` (or post-barrier re-check) validates
        // `lease_expires_at > clock_timestamp()` under `FOR UPDATE` on the item row,
        // matching production single-statement lease-guarded transitions.
        fence_guard.mark_commit_in_flight(settled_stopped_at, rollback_xid);
        let during_commit_barrier = self
            .state()
            .during_recover_undispatched_commit
            .remove(&sandbox);
        if let Some((entered_tx, commit_outcome_rx)) = during_commit_barrier {
            let rollback_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                .fetch_one(&mut *tx)
                .await
                .expect("reading rollback backend pid");
            self.state()
                .in_flight_rollback_backend_pids
                .insert(sandbox, rollback_pid);
            let pid_state = Arc::clone(&self.state);
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let outcome = match commit_outcome_rx.await {
                    Ok(true) => {
                        tx.commit()
                            .await
                            .expect("committing in-flight undispatched fake start recovery");
                        true
                    }
                    Ok(false) | Err(_) => {
                        tx.rollback()
                            .await
                            .expect("rolling back cancelled in-flight undispatched start recovery");
                        false
                    }
                };
                {
                    let mut state = pid_state.lock().expect("fake dispatcher mutex poisoned");
                    if state.in_flight_rollback_backend_pids.get(&sandbox) == Some(&rollback_pid) {
                        state.in_flight_rollback_backend_pids.remove(&sandbox);
                    }
                }
                let _ = done_tx.send(outcome);
            });
            let _ = entered_tx.send(());
            if done_rx.await != Ok(true) {
                fence_guard.mark_aborted();
                return Ok(StartingRecovery::StillStarting);
            }
        } else {
            tx.commit()
                .await
                .expect("committing undispatched fake start recovery");
        }
        fence_guard.mark_committed();
        {
            let mut state = self.state();
            if state.item_stopped_at.get(&key) == Some(&RecordedStop::StartingOnTarget(claim)) {
                state
                    .item_stopped_at
                    .insert(key, RecordedStop::Stopped(restored.clone()));
            }
        }
        Ok(StartingRecovery::RestoredStopped(restored))
    }

    pub(super) async fn dispatch_item_stop(
        &self,
        item: &LeasedItem,
    ) -> Result<Option<RecordedStop>, DispatchError> {
        let sandbox = item.subject_id;
        {
            let mut state = self.state();
            if let Some(error) = state
                .stopped_at_read_errors
                .get_mut(&sandbox)
                .and_then(VecDeque::pop_front)
            {
                return Err(error);
            }
        }
        let (recorded, delete_after_read, redrive_after_read) = loop {
            let (recorded, pending_ambiguous_fence, hooks) = {
                let mut state = self.state();
                let recorded = state
                    .item_stopped_at
                    .get(&(item.campaign_id, sandbox))
                    .cloned();
                let pending_ambiguous_fence = match &recorded {
                    Some(RecordedStop::StartingOnTarget(claim)) => {
                        let fence = (item.campaign_id, sandbox, claim.starting_at);
                        state
                            .ambiguous_rollback_start_episodes
                            .contains_key(&fence)
                            .then_some(fence)
                    }
                    _ => None,
                };
                let hooks = if pending_ambiguous_fence.is_none() {
                    (
                        state.delete_on_stopped_at_read.remove(&sandbox),
                        state.redrive_lease_on_stopped_at_read.remove(&sandbox),
                    )
                } else {
                    (false, false)
                };
                (recorded, pending_ambiguous_fence, hooks)
            };
            let Some(episode_fence) = pending_ambiguous_fence else {
                break (recorded, hooks.0, hooks.1);
            };
            self.resolve_ambiguous_rollback_fence(episode_fence).await;
        };
        if delete_after_read && let Some(pool) = &self.persist_pool {
            sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
                .bind(sandbox)
                .execute(pool)
                .await
                .expect("deleting sandbox after fake stopped_at read");
        }
        if redrive_after_read && let Some(pool) = &self.persist_pool {
            sqlx::query(sql!(
                "UPDATE runtime_upgrade_items
                 SET lease_expires_at = NOW() - INTERVAL '1 second'
                 WHERE campaign_id = $1 AND subject_id = $2"
            ))
            .bind(item.campaign_id)
            .bind(sandbox)
            .execute(pool)
            .await
            .expect("expiring lease after fake stopped_at read");
            store::redrive_expired(pool, item.campaign_id, 5)
                .await
                .expect("redriving expired lease after fake stopped_at read");
        }
        Ok(recorded)
    }

    pub(super) async fn dispatch_clear_stopped_at(
        &self,
        item: &LeasedItem,
        expected: RecordedStop,
    ) -> Result<(), DispatchError> {
        {
            let mut state = self.state();
            if let Some(error) = state
                .clear_stopped_at_errors
                .get_mut(&item.subject_id)
                .and_then(VecDeque::pop_front)
            {
                return Err(error);
            }
        }
        let key = (item.campaign_id, item.subject_id);
        if let Some(pool) = &self.persist_pool {
            let mut tx = pool
                .begin()
                .await
                .expect("opening transaction before clearing fake stopped_at");
            let _locked_phase: Option<String> = sqlx::query_scalar(sql!(
                "SELECT phase
                 FROM runtime_upgrade_items
                 WHERE campaign_id = $1
                   AND subject_kind = $2
                   AND subject_id = $3
                 FOR UPDATE"
            ))
            .bind(item.campaign_id)
            .bind(item.subject_kind.as_str())
            .bind(item.subject_id)
            .fetch_optional(&mut *tx)
            .await
            .expect("locking campaign item row before clearing fake stopped_at");
            if !has_active_item_lease(&mut *tx, item).await {
                return Ok(());
            }
            let Some(continuing) = store::continuing_run(&mut *tx, item)
                .await
                .expect("checking active lease and continuation before clearing fake stopped_at")
            else {
                return Ok(());
            };
            let should_clear = {
                let state = self.state();
                match state.item_stopped_at.get(&key) {
                    Some(
                        current @ (RecordedStop::Initiated(_)
                        | RecordedStop::Stopped(_)
                        | RecordedStop::StartingOnTarget(_)),
                    ) => current == &expected,
                    Some(current @ RecordedStop::StartedOnTarget(_)) => {
                        !continuing && current == &expected
                    }
                    None => false,
                }
            };
            if should_clear {
                tx.commit()
                    .await
                    .expect("committing cleared fake stopped_at");
                let mut state = self.state();
                let still_matches = match state.item_stopped_at.get(&key) {
                    Some(
                        current @ (RecordedStop::Initiated(_)
                        | RecordedStop::Stopped(_)
                        | RecordedStop::StartingOnTarget(_)),
                    ) => current == &expected,
                    Some(current @ RecordedStop::StartedOnTarget(_)) => {
                        !continuing && current == &expected
                    }
                    None => false,
                };
                if still_matches {
                    state.item_stopped_at.remove(&key);
                    state.node_admitted_campaign_stops.remove(&key);
                    state.node_dispatched_campaign_starts.remove(&key);
                }
            }
            return Ok(());
        }
        let mut state = self.state();
        let should_clear = match state.item_stopped_at.get(&key) {
            Some(
                current @ (RecordedStop::Initiated(_)
                | RecordedStop::Stopped(_)
                | RecordedStop::StartingOnTarget(_)),
            ) => current == &expected,
            Some(current @ RecordedStop::StartedOnTarget(_)) => current == &expected,
            None => false,
        };
        if should_clear {
            state.item_stopped_at.remove(&key);
            state.node_admitted_campaign_stops.remove(&key);
            state.node_dispatched_campaign_starts.remove(&key);
        }
        Ok(())
    }
}
