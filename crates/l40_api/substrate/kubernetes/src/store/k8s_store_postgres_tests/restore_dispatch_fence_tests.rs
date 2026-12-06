//! Postgres behaviors for the restore dispatch fence: when a re-drive may
//! take over a user restore whose owner never sent its Wake, and when the
//! restore lease and execution-age guards still hold it.
//!
//! A sibling module rather than more lines in the parent, which is already very
//! large. Driven from `k8s_store_postgres_behaviors` against the parent's
//! fixture.

use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_test_fixtures::{aged, corrupt};

use super::*;
use crate::store::RestoreDispatch;

fn fenced(fixture: &PostgresStore) -> K8sStore {
    fixture
        .store
        .clone()
        .with_restore_dispatch_fence(super::super::super::RestoreDispatchFence::Enabled)
}

/// Claim a suspended sandbox's restore and its execution, as the owner's
/// `ensure_pod_exists` does, stopping short of the Wake.
async fn owner_claims_restore_and_execution(
    store: &K8sStore,
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Uuid> {
    insert_sandbox(pool, sandbox_id, "suspended").await?;
    let token = user_fresh_restore_token(store.begin_restore_lifecycle(sandbox_id, false).await?);
    store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(token),
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await?;
    Ok(token)
}

/// Run out the fence on the active execution. A fence the dispatch already
/// cleared is left alone.
async fn expire_fence(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    match aged::restore_dispatch_fence_lapsed(pool, sandbox_id).await {
        Err(error) if error.kind() != DbErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

async fn expire_restore_lease(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    aged::restore_lease_lapsed(pool, sandbox_id).await?;
    Ok(())
}

/// A re-drive that writes no fence takes the restore over once the owner's
/// fence, restore lease and execution-age window have all lapsed, and the
/// execution's pod then reports its UID and IP, a write that touches no
/// fence and restarts the execution-age window. The owner's expired fence
/// stays on the execution under `owner_token`, which the row no longer
/// carries; this fails if it doesn't. Returns the re-drive's restore lease
/// token.
async fn unfenced_redrive_takes_over(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    owner_token: Uuid,
) -> TestResult<Uuid> {
    let pool = &fixture.pool;
    expire_fence(pool, sandbox_id).await?;
    expire_restore_lease(pool, sandbox_id).await?;
    aged::active_execution_idle_past_ownership_ttl(pool, sandbox_id).await?;
    let token = user_redrive_restore_token(
        fixture
            .store
            .begin_restore_lifecycle(sandbox_id, false)
            .await?,
    );
    let generation = active_generation(pool, sandbox_id).await?;
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some("unfenced-redrive-pod-uid"),
        Some("10.80.0.21"),
    )
    .await?
    {
        return Err("the re-drive's pod metadata wrote no execution".into());
    }
    if !pplx_space_sandbox_store::restore_dispatch_fence::holds_fence(
        pool,
        sandbox_id,
        generation,
        owner_token,
    )
    .await?
    {
        return Err("the re-drive left no owner's fence on the execution".into());
    }
    Ok(token)
}

/// The owner's dispatch check, for the execution generation now active.
async fn confirm_dispatch(
    store: &K8sStore,
    pool: &PgPool,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
) -> TestResult<RestoreDispatch> {
    let generation = active_generation(pool, sandbox_id).await?;
    Ok(store
        .confirm_user_restore_dispatch(sandbox_id, Some(generation), restore_lease_token)
        .await?)
}

fn assert_in_flight(result: Result<RestoreClaim, SubstrateError>, why: &str) {
    match result {
        Err(SubstrateError::RestoreInFlight { .. }) => {}
        other => panic!("{why}: expected RestoreInFlight, got {other:?}"),
    }
}

/// An owner that dies after claiming its execution and before sending its
/// Wake stops renewing its fence. Once the fence expires a re-drive takes the
/// restore over, though the restore lease and the execution's last write are
/// both seconds old; the takeover expires the dead owner's activation attempt
/// so the re-drive takes its own. The dead owner, were it only slow, can no
/// longer send its Wake.
pub(super) async fn a_dead_owners_unsent_restore_is_taken_over_once_its_fence_expires(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    assert_in_flight(
        store.begin_restore_lifecycle(sandbox_id, false).await,
        "a live owner's fence must keep the restore in flight",
    );
    assert!(matches!(
        store
            .claim_markerless_restoring_restore_lease(sandbox_id)
            .await,
        Err(SubstrateError::RestoreInFlight { .. })
    ));

    // Act.
    expire_fence(&fixture.pool, sandbox_id).await?;
    let takeover = store.begin_restore_lifecycle(sandbox_id, false).await?;

    // Assert.
    let redrive_token = user_redrive_restore_token(takeover);
    assert_ne!(redrive_token, owner_token);
    // The clock is read first, so an attempt that has expired by it expired
    // by the execution read too.
    let now: OffsetDateTime = sqlx::query_scalar(sql!("SELECT NOW()"))
        .fetch_one(&fixture.pool)
        .await?;
    let active = stored_active_execution(&fixture.pool, sandbox_id).await?;
    let fence_token =
        stored_restore_dispatch_fence_token(&fixture.pool, sandbox_id, active.generation)
            .await?
            .ok_or("the active execution is gone")?;
    let attempt_expired = active
        .activation_attempt_expires_at
        .map(|expires_at| expires_at <= now);
    assert_eq!(
        fence_token, None,
        "the takeover clears the dead owner's fence"
    );
    assert_eq!(
        attempt_expired,
        Some(true),
        "the takeover expires the dead owner's activation attempt"
    );
    assert!(
        !confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token)
            .await?
            .may_send(),
        "the owner the takeover replaced must not send its Wake"
    );
    assert!(
        confirm_dispatch(&store, &fixture.pool, sandbox_id, redrive_token)
            .await?
            .may_send()
    );
    Ok(())
}

/// The re-driven Wake path claims through the markerless lease claim, which
/// takes an expired fence over the same way.
pub(super) async fn the_markerless_lease_claim_takes_over_an_expired_fence(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    expire_fence(&fixture.pool, sandbox_id).await?;

    // Act.
    let takeover = store
        .claim_markerless_restoring_restore_lease(sandbox_id)
        .await?
        .expect("an expired fence is taken over");

    // Assert.
    assert_ne!(user_redrive_restore_token(takeover), owner_token);
    Ok(())
}

/// Once the owner confirms its dispatch, its Wake may be running on the node:
/// the fence is gone, and the restore keeps the full execution-age window
/// from the dispatch, even after the restore lease expires and however long
/// the owner took to get there.
pub(super) async fn a_dispatched_restore_keeps_its_ownership_window(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    aged::active_execution_idle_290_seconds(&fixture.pool, sandbox_id).await?;
    assert!(
        confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token)
            .await?
            .may_send()
    );

    // Act.
    expire_fence(&fixture.pool, sandbox_id).await?;
    expire_restore_lease(&fixture.pool, sandbox_id).await?;
    let result = store.begin_restore_lifecycle(sandbox_id, false).await;

    // Assert.
    match result {
        Err(SubstrateError::RestoreInFlight {
            lease_remaining: Some(remaining),
            ..
        }) => assert!(remaining > Duration::from_secs(150)),
        other => panic!("a dispatched restore must stay in flight, got {other:?}"),
    }
    Ok(())
}

/// What a re-drive with the fence on finds on a restore it may not take over.
#[derive(Debug, Clone, Copy)]
enum Unfenced {
    /// The owner ran with the fence off, or predates it: no fence.
    OwnerWithoutFence,
    /// The fence names a token the row no longer carries, as after a
    /// takeover by a re-drive that writes no fence.
    FenceOfAnotherToken,
}

/// A restore without a fence bound to its current token keeps the restore
/// lease and execution-age guards, so mixed versions and mixed switch
/// settings never take over a restore that may have sent its Wake.
pub(super) async fn a_restore_without_its_owners_fence_keeps_its_ownership_window(
    fixture: &PostgresStore,
) -> TestResult {
    for shape in [Unfenced::OwnerWithoutFence, Unfenced::FenceOfAnotherToken] {
        // Arrange.
        let sandbox_id = SandboxId::new();
        match shape {
            Unfenced::OwnerWithoutFence => {
                owner_claims_restore_and_execution(&fixture.store, &fixture.pool, sandbox_id)
                    .await?;
            }
            Unfenced::FenceOfAnotherToken => {
                let owner_token =
                    owner_claims_restore_and_execution(&fenced(fixture), &fixture.pool, sandbox_id)
                        .await?;
                unfenced_redrive_takes_over(fixture, sandbox_id, owner_token).await?;
            }
        }
        expire_restore_lease(&fixture.pool, sandbox_id).await?;

        // Act.
        let result = fenced(fixture)
            .begin_restore_lifecycle(sandbox_id, false)
            .await;

        // Assert.
        assert_in_flight(result, &format!("{shape:?}"));
    }
    Ok(())
}

/// A re-drive with the switch off ignores fences, so it keeps today's guards
/// whatever the owner wrote.
pub(super) async fn a_re_drive_with_the_switch_off_takes_no_fence_over(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let sandbox_id = SandboxId::new();
    owner_claims_restore_and_execution(&fenced(fixture), &fixture.pool, sandbox_id).await?;
    expire_fence(&fixture.pool, sandbox_id).await?;

    // Act.
    let result = fixture
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await;

    // Assert.
    assert_in_flight(result, "the switch is off for this re-drive");
    Ok(())
}

async fn active_fence_expiry(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<OffsetDateTime> {
    let expiry = sqlx::query_scalar::<_, Option<OffsetDateTime>>(sql!(
        "SELECT restore_dispatch_fence_expires_at
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
            AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?
    .ok_or("active execution must carry a fence expiry")?;
    Ok(expiry)
}

/// A live owner's renewal moves its fence's expiry forward, so a re-drive
/// keeps out while the owner renews. A fence that has expired is not renewed:
/// a re-drive may already have taken the restore over, so the owner's next
/// tick is refused and the takeover goes ahead.
pub(super) async fn a_renewed_fence_keeps_a_live_owners_restore(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    let renew = |ttl_secs: i64| {
        pplx_space_sandbox_store::restore_dispatch_fence::renew_unsent_user_restore_fence(
            &fixture.pool,
            sandbox_id,
            owner_token,
            ttl_secs,
        )
    };
    assert!(renew(5).await?, "shortening a live fence must succeed");
    let before_expiry = active_fence_expiry(&fixture.pool, sandbox_id).await?;

    // Act.
    let renewed_live = renew(30).await?;
    let after_expiry = active_fence_expiry(&fixture.pool, sandbox_id).await?;
    let kept = store.begin_restore_lifecycle(sandbox_id, false).await;
    expire_fence(&fixture.pool, sandbox_id).await?;
    let renewed_expired = renew(30).await?;

    // Assert.
    assert!(renewed_live, "a live owner renews its unexpired fence");
    assert!(
        after_expiry > before_expiry,
        "renewal must extend the fence expiry"
    );
    assert_in_flight(kept, "a renewed fence keeps the restore in flight");
    assert!(!renewed_expired, "an expired fence is not renewed");
    let takeover = store.begin_restore_lifecycle(sandbox_id, false).await?;
    assert_ne!(user_redrive_restore_token(takeover), owner_token);
    Ok(())
}

/// An owner whose fence expired but who confirms its Wake before any re-drive
/// comes clears the fence under the row lock, so the re-drive that comes next
/// finds nothing to take over and keeps the full window for that Wake.
pub(super) async fn a_confirmed_dispatch_leaves_nothing_to_take_over(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange: the owner's fence has expired, but the owner is alive and gets
    // to its Wake first.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    expire_fence(&fixture.pool, sandbox_id).await?;
    expire_restore_lease(&fixture.pool, sandbox_id).await?;

    // Act.
    let dispatched = confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token)
        .await?
        .may_send();
    let takeover = store.begin_restore_lifecycle(sandbox_id, false).await;

    // Assert.
    assert!(dispatched);
    assert_in_flight(takeover, "the owner's Wake may be running");
    Ok(())
}

/// The owner's rollback of its fresh claim to `suspended`, retirement off,
/// which leaves the claimed execution active.
async fn owner_rolls_back_before_its_wake(
    store: &K8sStore,
    sandbox_id: SandboxId,
    owner_token: Uuid,
) -> TestResult {
    let reverted = store
        .revert_restore_claim_to_suspended(
            sandbox_id,
            Some(owner_token),
            None,
            pplx_space_substrate::AbandonedRestoreRetirement::Disabled,
        )
        .await?;
    assert!(
        matches!(reverted, RestoreClaimRevert::ExecutionLeftActive),
        "the rollback must leave the execution active, got {reverted:?}"
    );
    Ok(())
}

async fn active_generation(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<i64> {
    let active = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .filter(|execution| execution.active)
        .map(|execution| execution.generation)
        .collect::<Vec<_>>();
    match active.as_slice() {
        [generation] => Ok(*generation),
        other => Err(format!("expected one active execution, got {other:?}").into()),
    }
}

/// An owner that fails before its Wake and rolls its fresh claim back to
/// `suspended` leaves its execution active, which used to hold every re-drive
/// for the execution-age window. Its rollback releases the fence it still
/// held, so the next user claim takes the row over at once, adopts the same
/// execution rather than minting a generation beside its pod, and the owner
/// it replaced can no longer send a Wake.
pub(super) async fn an_owners_rollback_before_its_wake_lets_the_next_claim_take_over(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    let generation = active_generation(&fixture.pool, sandbox_id).await?;
    owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;

    // Act.
    let takeover = store.begin_restore_lifecycle(sandbox_id, false).await?;

    // Assert.
    let redrive_token = user_fresh_restore_token(takeover);
    assert_ne!(redrive_token, owner_token);
    let claim = store
        .ensure_active_execution_claim_for_lifecycle(
            sandbox_id,
            SandboxLifecycle::Restoring,
            Some(redrive_token),
            Some((
                SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Started,
            )),
            None,
            None,
        )
        .await?;
    assert!(
        !claim.created && claim.row.generation == generation,
        "the re-drive adopts the rolled-back execution, generation {generation}, \
         not a new one (got generation {}, created {})",
        claim.row.generation,
        claim.created
    );
    assert!(
        !confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token)
            .await?
            .may_send(),
        "the owner the takeover replaced must not send its Wake"
    );
    assert!(
        confirm_dispatch(&store, &fixture.pool, sandbox_id, redrive_token)
            .await?
            .may_send()
    );
    Ok(())
}

/// A re-drive that took a rolled-back restore over can still be refused
/// before its own execution claim, as by its deferred admission charge, and
/// roll back in turn. The fence it took over is its own, so its rollback
/// releases it and the next claim takes the row over the same way.
pub(super) async fn a_re_drive_refused_after_its_takeover_leaves_the_row_to_the_next(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;
    let refused_token =
        user_fresh_restore_token(store.begin_restore_lifecycle(sandbox_id, false).await?);
    owner_rolls_back_before_its_wake(&store, sandbox_id, refused_token).await?;

    // Act.
    let takeover = store.begin_restore_lifecycle(sandbox_id, false).await?;

    // Assert.
    let next_token = user_fresh_restore_token(takeover);
    assert_ne!(next_token, refused_token);
    assert!(
        !confirm_dispatch(&store, &fixture.pool, sandbox_id, refused_token)
            .await?
            .may_send()
    );
    Ok(())
}

/// A rolled-back restore a re-drive may not take over.
#[derive(Debug, Clone, Copy)]
enum RolledBack {
    /// The fence lapsed, a re-drive that writes no fence claimed the row and
    /// its pod reported its UID and IP, and then the row went back to
    /// `suspended`: the stale fence predates the row's last lifecycle change.
    FenceOvertakenByAnotherClaim,
    /// The fence on the rolled-back execution has not expired, as one written
    /// after the rollback's release.
    FenceStillInForce,
    /// A writer that keeps the row `suspended` holds a live restore lease:
    /// a memory drop's seal.
    SealedByALiveLease,
    /// A drain marked the row for evacuation.
    MarkedForEvacuation,
}

/// A `suspended` row with an active execution keeps the user claim's guards
/// unless the fence on that execution is the latest word on the row: it
/// expired, it was in force when the row last changed lifecycle, and nothing
/// else holds or has marked the row.
pub(super) async fn a_rolled_back_restore_keeps_its_window_unless_its_fence_is_the_latest_word(
    fixture: &PostgresStore,
) -> TestResult {
    for shape in [
        RolledBack::FenceOvertakenByAnotherClaim,
        RolledBack::FenceStillInForce,
        RolledBack::SealedByALiveLease,
        RolledBack::MarkedForEvacuation,
    ] {
        // Arrange.
        let store = fenced(fixture);
        let sandbox_id = SandboxId::new();
        let owner_token =
            owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
        match shape {
            RolledBack::FenceOvertakenByAnotherClaim => {
                let unfenced_token =
                    unfenced_redrive_takes_over(fixture, sandbox_id, owner_token).await?;
                // The re-drive rolls its claim back to `suspended`, which
                // moves `lifecycle_changed_at` past the expired fence.
                let mut revert = fixture.pool.begin().await?;
                if !pplx_space_sandbox_store::restore_lease::lock_restore_claim(
                    &mut *revert,
                    sandbox_id,
                    Some(unfenced_token),
                )
                .await?
                {
                    return Err("the re-drive's rollback found its claim gone".into());
                }
                pplx_space_sandbox_store::restore_lease::revert_restore_claim_lifecycle(
                    &mut *revert,
                    sandbox_id,
                )
                .await?;
                revert.commit().await?;
            }
            RolledBack::FenceStillInForce => {
                owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;
                assert!(
                    !pplx_space_sandbox_store::restore_dispatch_fence::renew_unsent_user_restore_fence(
                        &fixture.pool,
                        sandbox_id,
                        owner_token,
                        30,
                    )
                    .await?,
                    "the rollback's release is not undone by a late renewal"
                );
                let mut tx = fixture.pool.begin().await?;
                assert!(
                    pplx_space_sandbox_store::restore_dispatch_fence::fence_unsent_user_restore(
                        &mut *tx,
                        sandbox_id,
                        owner_token,
                        30,
                    )
                    .await?
                );
                tx.commit().await?;
            }
            RolledBack::SealedByALiveLease => {
                owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;
                corrupt::suspended_row_sealed_beside_its_active_execution(
                    &fixture.pool,
                    sandbox_id,
                    Uuid::now_v7(),
                )
                .await?;
            }
            RolledBack::MarkedForEvacuation => {
                owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;
                corrupt::evacuation_marker_on_a_rolled_back_user_restore(&fixture.pool, sandbox_id)
                    .await?;
            }
        }

        // Act.
        let result = store.begin_restore_lifecycle(sandbox_id, false).await;

        // Assert: a suspended row the execution-age guard holds reports
        // `Conflict`; one a memory drop holds sealed reports the drop in
        // progress, which is retryable.
        match (shape, result) {
            (
                RolledBack::SealedByALiveLease,
                Err(SubstrateError::Timeout {
                    message,
                    phase: None,
                }),
            ) if message == super::super::restore_lease::memory_drop_in_progress().to_string() => {}
            (RolledBack::SealedByALiveLease, other) => {
                panic!("{shape:?}: expected the memory drop in progress, got {other:?}")
            }
            (_, Err(SubstrateError::Conflict { .. })) => {}
            (_, other) => panic!("{shape:?}: expected the guards' Conflict, got {other:?}"),
        }
        let lifecycle = pplx_space_sandbox_store::get(&fixture.pool, sandbox_id)
            .await?
            .ok_or("the refused sandbox row exists")?
            .lifecycle;
        let generation = active_generation(&fixture.pool, sandbox_id).await?;
        let fenced = pplx_space_sandbox_store::restore_dispatch_fence::holds_fence(
            &fixture.pool,
            sandbox_id,
            generation,
            owner_token,
        )
        .await?;
        assert_eq!(
            (lifecycle.as_str(), fenced),
            ("suspended", true),
            "{shape:?}: the refused claim changes nothing"
        );
    }
    Ok(())
}

/// The restore pod on `node_id` reports its UID and IP, which makes its
/// execution routable, and its node, which places the row there: what the
/// owner records before it dials the pod.
async fn restore_pod_runs_on(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
    let generation = active_generation(pool, sandbox_id).await?;
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some("in-place-restore-pod-uid"),
        Some("10.80.0.31"),
    )
    .await?
    {
        return Err("the restore pod's metadata wrote no execution".into());
    }
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx, sandbox_id, node_id)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// The node publishes the restored runtime `started`, as the runtime the
/// restore pod's own start activated, and the control plane converges the row
/// to `started`, which clears its restore lease token. Fails if it doesn't.
async fn node_publishes_started(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let converged = pplx_space_sandbox_store::ingest::converge_published_restoring_to_started(
        pool,
        node_id,
        serde_json::json!([{
            "sandbox_id": sandbox_id,
            "published_lifecycle": "started",
            "transition_receipt_kind": null,
        }]),
    )
    .await?;
    if converged != [sandbox_id] {
        return Err(format!("the node's report converged {converged:?}").into());
    }
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the converged sandbox row exists")?;
    if row.lifecycle != "started" || row.restore_lease_token.is_some() {
        return Err(format!(
            "the convergence left {} with token {:?}",
            row.lifecycle, row.restore_lease_token
        )
        .into());
    }
    Ok(())
}

/// The restore pod's start activates the runtime before the owner's Wake,
/// and the node's report moves the row out of `restoring`, which clears the
/// owner's token, before the owner comes to send it. Nothing took the restore
/// over, so the owner still sends its Wake to the runtime its pod activated,
/// and clears its fence.
pub(super) async fn a_restore_activated_in_place_before_its_wake_still_sends_it(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    restore_pod_runs_on(&fixture.pool, sandbox_id, node_id).await?;
    node_publishes_started(&fixture.pool, sandbox_id, node_id).await?;
    let generation = active_generation(&fixture.pool, sandbox_id).await?;

    // Act: a Wake for another generation first, while the fence is still on.
    let other_generation = store
        .confirm_user_restore_dispatch(sandbox_id, Some(generation + 1), owner_token)
        .await?;
    let fence_after_other_generation =
        stored_restore_dispatch_fence_token(&fixture.pool, sandbox_id, generation).await?;
    let dispatch = store
        .confirm_user_restore_dispatch(sandbox_id, Some(generation), owner_token)
        .await?;

    // Assert.
    assert_eq!(
        other_generation,
        RestoreDispatch::TakenOver,
        "an in-place activation counts only for the execution the Wake is for"
    );
    assert_eq!(
        fence_after_other_generation,
        Some(Some(owner_token)),
        "a refused off-generation dispatch leaves the owner's fence intact"
    );
    assert_eq!(dispatch, RestoreDispatch::ActivatedInPlace);
    assert_eq!(
        stored_restore_dispatch_fence_token(&fixture.pool, sandbox_id, generation).await?,
        Some(None),
        "the dispatch clears the owner's fence"
    );
    Ok(())
}

/// A sandbox paused after its restore pod activated in place is refused to
/// the stale restore owner: sending the owner's `started` Wake would resume
/// the paused VM while leaving the row `paused`.
pub(super) async fn a_restore_paused_after_activating_in_place_is_refused(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    restore_pod_runs_on(&fixture.pool, sandbox_id, node_id).await?;
    node_publishes_started(&fixture.pool, sandbox_id, node_id).await?;
    let paused = pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        &fixture.pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Pause,
    )
    .await?;
    assert!(paused, "pausing a started sandbox must stamp paused");

    // Act.
    let dispatch = confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token).await?;

    // Assert.
    assert_eq!(dispatch, RestoreDispatch::TakenOver);
    Ok(())
}

/// A fence that expires after the dispatch transaction opened (for example,
/// while waiting on the sandbox row lock) is refused by `activated_in_place`
/// rather than accepted against transaction-start `NOW()`.
pub(super) async fn a_fence_expired_after_tx_start_is_refused_in_place(
    fixture: &PostgresStore,
) -> TestResult {
    // Arrange.
    let store = fenced(fixture);
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let owner_token = owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
    let generation = active_generation(&fixture.pool, sandbox_id).await?;
    restore_pod_runs_on(&fixture.pool, sandbox_id, node_id).await?;
    node_publishes_started(&fixture.pool, sandbox_id, node_id).await?;

    // Open a transaction so its NOW() freezes before the fence expiry, then
    // set the expiry just past NOW() on another connection and wait past it.
    let mut tx = fixture.pool.begin().await?;
    let tx_now = sqlx::query_scalar::<_, OffsetDateTime>(sql!("SELECT NOW()"))
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_expires_at = $2 + INTERVAL '50 milliseconds'
          WHERE sandbox_id = $1
            AND active"
    ))
    .bind(sandbox_id)
    .bind(tx_now)
    .execute(&fixture.pool)
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Act.
    let accepted = pplx_space_sandbox_store::restore_dispatch_fence::activated_in_place(
        &mut *tx,
        sandbox_id,
        generation,
        owner_token,
    )
    .await?;
    tx.rollback().await?;

    // Assert.
    assert!(
        !accepted,
        "a fence expired after transaction start must not be accepted in place"
    );
    Ok(())
}

/// How a re-drive took over the owner's restore before its own runtime
/// activated and the node's report moved the row to `started`.
#[derive(Debug, Clone, Copy)]
enum TakenOverThenActivated {
    /// The owner's fence expired and a fenced re-drive took the row over,
    /// clearing the fence.
    FenceExpired,
    /// The owner rolled its claim back and a re-drive took the row over,
    /// binding the fence to its own token.
    RolledBack,
    /// A re-drive that writes no fence took the row over once the owner's
    /// fence, lease and execution-age window had lapsed, leaving the owner's
    /// expired fence on the execution.
    WithoutAFence,
}

/// A restore a re-drive took over stays refused to its old owner after the
/// re-drive's runtime activates and the row leaves `restoring`: the owner's
/// Wake must not reach the re-drive's runtime, whichever way the takeover
/// went.
pub(super) async fn a_taken_over_restore_stays_refused_once_its_re_drive_activates(
    fixture: &PostgresStore,
) -> TestResult {
    for shape in [
        TakenOverThenActivated::FenceExpired,
        TakenOverThenActivated::RolledBack,
        TakenOverThenActivated::WithoutAFence,
    ] {
        // Arrange.
        let store = fenced(fixture);
        let sandbox_id = SandboxId::new();
        let node_id = NodeId::new();
        let owner_token =
            owner_claims_restore_and_execution(&store, &fixture.pool, sandbox_id).await?;
        match shape {
            TakenOverThenActivated::FenceExpired => {
                expire_fence(&fixture.pool, sandbox_id).await?;
                user_redrive_restore_token(store.begin_restore_lifecycle(sandbox_id, false).await?);
            }
            TakenOverThenActivated::RolledBack => {
                owner_rolls_back_before_its_wake(&store, sandbox_id, owner_token).await?;
                user_fresh_restore_token(store.begin_restore_lifecycle(sandbox_id, false).await?);
            }
            TakenOverThenActivated::WithoutAFence => {
                unfenced_redrive_takes_over(fixture, sandbox_id, owner_token).await?;
            }
        }
        restore_pod_runs_on(&fixture.pool, sandbox_id, node_id).await?;
        node_publishes_started(&fixture.pool, sandbox_id, node_id).await?;

        // Act: the old owner, resumed after a stall, ticks its renewal and
        // comes to send its Wake.
        let renewed =
            pplx_space_sandbox_store::restore_dispatch_fence::renew_unsent_user_restore_fence(
                &fixture.pool,
                sandbox_id,
                owner_token,
                30,
            )
            .await?;
        let dispatch = confirm_dispatch(&store, &fixture.pool, sandbox_id, owner_token).await?;

        // Assert.
        assert!(!renewed, "{shape:?}: the old owner's fence is not renewed");
        assert_eq!(dispatch, RestoreDispatch::TakenOver, "{shape:?}");
    }
    Ok(())
}
