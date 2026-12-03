//! Postgres behaviors for the evacuation restore claim on a `stopped` row
//! (`K8sStore::begin_evacuation_restore_lifecycle`).
//!
//! A sibling module for the same reason as `stopped_restore_selector_tests`:
//! the parent is already very large. These take `&PostgresStore` and run from
//! `k8s_store_postgres_behaviors`.

use pplx_space_accounts::NodeId;
use pplx_space_durations::PositiveDuration;
use pplx_space_node_model::{NodeDrainMode, SubstrateKind};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::LocalArtifactId;

use super::node_registration_tests::insert_node_row;
use super::*;

/// A `stopped` row a forced drain of its node has claimed for a stopped
/// evacuation, its disk artifact backed up and pinned, as the drain leaves
/// it: still on the node until its teardown releases the placement
/// (`released`).
async fn insert_stopped_evacuation(
    fixture: &PostgresStore,
    released: bool,
) -> TestResult<SandboxId> {
    let pool = &fixture.pool;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(pool, sandbox_id, "stopped").await?;
    insert_node_row(
        pool,
        node_id,
        "10.0.0.85",
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    let draining = update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(NodeDrainMode::Forced),
        },
    )
    .await?;
    if !draining {
        return Err("the drain wrote no node row".into());
    }
    let mut placement = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *placement, sandbox_id, node_id)
        .await?;
    placement.commit().await?;
    let claimed = pplx_space_sandbox_store::drain::claim_stopped_evacuation(
        pool, sandbox_id, node_id, true, None,
    )
    .await?;
    if !claimed.holds() {
        return Err(format!("the drain's claim refused the row: {claimed:?}").into());
    }
    // The node publishes the stopped rootfs as a disk artifact: its backup
    // registers the snapshot, the drain pins the artifact, and the upload
    // finishes.
    let artifact_id = LocalArtifactId::new();
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let mut backup = pool.begin().await?;
    let (_, registered) = pplx_space_snapshot_store::insert(
        &mut *backup,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Disk,
            pplx_space_snapshot_model::SnapshotState::Creating,
            pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(
                "s3://space-test/stopped-evacuation-claim?region=us-east-1",
            )?,
        )
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(artifact_id),
            pplx_space_snapshot_model::ArtifactKind::Disk,
            pplx_space_snapshot_model::ArtifactOrigin::Stop,
            None,
        )?),
    )
    .await?;
    backup.commit().await?;
    if registered != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the disk backup was already registered".into());
    }
    if !pplx_space_sandbox_store::drain::record_stopped_evacuation_artifact(
        pool,
        sandbox_id,
        node_id,
        artifact_id,
    )
    .await?
    {
        return Err("the drain's artifact pin refused the row".into());
    }
    pplx_space_snapshot_store::upload::finalize_attempt(
        pool,
        snapshot_id,
        pplx_space_snapshot_model::SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the disk backup finalizes")?;
    if released
        && !fixture
            .store
            .release_stopped_evacuation_placement(sandbox_id, node_id)
            .await?
    {
        return Err("the teardown's release refused the row".into());
    }
    Ok(sandbox_id)
}

/// The columns a stopped evacuation's claim and its rollback can touch.
#[derive(Debug, PartialEq, Eq)]
struct StoppedClaimRow {
    lifecycle: String,
    evacuation_restore_target: Option<String>,
    restore_lease_token: Option<Uuid>,
    restore_attempt_count: i32,
    backoff_scheduled: bool,
}

async fn claim_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<StoppedClaimRow> {
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the claimed sandbox row exists")?;
    // No by-id read verb returns the count: `node_holds::list` reports it
    // only for rows that hold a node, and a zero as absent. The drain's
    // retry backoff and the evacuation-restore ordering read it in their own
    // statements.
    let restore_attempt_count: i32 = sqlx::query_scalar(sql!(
        "SELECT restore_attempt_count FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    Ok(StoppedClaimRow {
        lifecycle: row.lifecycle,
        evacuation_restore_target: row.evacuation_restore_target,
        restore_lease_token: row.restore_lease_token,
        restore_attempt_count,
        backoff_scheduled: row.next_restore_attempt_at.is_some(),
    })
}

/// The evacuation claim takes exactly one `stopped` shape — the stopped
/// evacuation its teardown has released — and every near miss keeps its row
/// untouched and gets the error that sends the drain down the right branch.
///
/// The claimed row is the presence control: every refusal below sits beside a
/// row the same statement does take, so a refusal can't pass because the
/// claim takes no `stopped` row at all.
pub(super) async fn evacuation_claim_takes_only_a_released_stopped_evacuation(
    fixture: &PostgresStore,
) -> TestResult {
    let pool = &fixture.pool;
    let released = insert_stopped_evacuation(fixture, true).await?;
    let markerless = SandboxId::new();
    insert_sandbox(pool, markerless, "stopped").await?;
    let still_on_node = insert_stopped_evacuation(fixture, false).await?;
    let user_target = insert_stopped_evacuation(fixture, true).await?;
    let stale_target = insert_stopped_evacuation(fixture, true).await?;

    let claim = fixture
        .store
        .begin_evacuation_restore_lifecycle(released, SandboxLifecycle::Stopped)
        .await?;
    assert_eq!(claim, RestoreClaim::FreshFromStopped);
    let row = claim_row(pool, released).await?;
    assert_eq!(row.lifecycle, "restoring");
    assert_eq!(
        row.evacuation_restore_target.as_deref(),
        Some("stopped"),
        "the marker has to survive the claim: the crash-recovery re-claim is \
         gated on it"
    );
    assert_eq!(
        row.restore_lease_token, None,
        "an evacuation claim must not mint a user restore lease"
    );

    // A user who started and stopped the sandbox again has it back; the
    // drain must defer, not fail.
    let err = fixture
        .store
        .begin_evacuation_restore_lifecycle(markerless, SandboxLifecycle::Stopped)
        .await
        .expect_err("a markerless stopped row is user-owned");
    assert!(
        matches!(err, SubstrateError::EvacuationClaimLost { .. }),
        "got {err:?}"
    );

    // Not torn down yet: placing it would give it two homes. Also a deferral,
    // since the drain retries it once the teardown releases the node.
    let err = fixture
        .store
        .begin_evacuation_restore_lifecycle(still_on_node, SandboxLifecycle::Stopped)
        .await
        .expect_err("a stopped evacuation still on its node is not claimable");
    assert!(
        matches!(err, SubstrateError::EvacuationClaimLost { .. }),
        "got {err:?}"
    );

    // A caller whose target predates the stopped evacuation (here `Started`)
    // must not take the stopped arm: it would restore the row toward that stale
    // target, and a failure would leave it `restoring`, since that claim is
    // never rolled back.
    let err = fixture
        .store
        .begin_evacuation_restore_lifecycle(stale_target, SandboxLifecycle::Started)
        .await
        .expect_err("only a stopped target may claim a stopped evacuation");
    assert!(
        matches!(err, SubstrateError::EvacuationClaimLost { .. }),
        "got {err:?}"
    );

    // The user claim never takes a `stopped` row, marked or not.
    let err = fixture
        .store
        .begin_restore_lifecycle(user_target, false)
        .await
        .expect_err("the user restore claim does not serve stopped rows");
    assert!(
        matches!(err, SubstrateError::Conflict { .. }),
        "got {err:?}"
    );

    for (sandbox_id, expected_marker) in [
        (markerless, None),
        (still_on_node, Some("stopped")),
        (user_target, Some("stopped")),
        (stale_target, Some("stopped")),
    ] {
        let row = claim_row(pool, sandbox_id).await?;
        assert_eq!(
            row.lifecycle, "stopped",
            "a refused claim must not move {sandbox_id}"
        );
        assert_eq!(row.evacuation_restore_target.as_deref(), expected_marker);
        assert_eq!(row.restore_lease_token, None);
    }

    // Crash recovery: a controller that died after the claim re-drives the
    // same row, which is now a marked `restoring` one.
    let claim = fixture
        .store
        .begin_evacuation_restore_lifecycle(released, SandboxLifecycle::Stopped)
        .await?;
    assert_evacuation_redrive_restore_claim(claim);
    Ok(())
}

/// Why a fresh stopped claim is never rolled back. The rollback predicate
/// refuses it on the same clean, undispatched failure that rolls a suspended
/// claim back, and the alternative it avoids is pinned directly: moving the
/// row back to `stopped` fires `sandboxes_clear_evacuation_restore_target`,
/// which drops the marker and the restore backoff, leaving a sandbox that is on
/// no node with no marker for the drain to find it by.
pub(super) async fn a_fresh_stopped_claim_is_not_rolled_back_on_a_clean_failure(
    fixture: &PostgresStore,
) -> TestResult {
    use super::super::super::execution::restore_failure_should_revert_to_suspended;
    use super::super::super::pod_ops::WakeDispatchStatus;

    let pool = &fixture.pool;
    let clean_err = SubstrateError::Conflict {
        message: "wake failed before live work landed".to_string(),
    };
    let sandbox_id = insert_stopped_evacuation(fixture, true).await?;
    // Three failed restore attempts, the last of whose backoff has run out.
    let backoff = PositiveDuration::new(Duration::from_secs(30)).ok_or("a positive backoff")?;
    for _ in 0..3 {
        pplx_space_sandbox_store::drain::schedule_restore_retry(pool, sandbox_id, backoff, backoff)
            .await?
            .ok_or("the retry backoff wrote the marked row")?;
    }
    sqlx::query(sql!(
        "UPDATE sandboxes SET next_restore_attempt_at = NOW() - INTERVAL '1 second' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;

    let claim = fixture
        .store
        .begin_evacuation_restore_lifecycle(sandbox_id, SandboxLifecycle::Stopped)
        .await?;
    assert_eq!(claim, RestoreClaim::FreshFromStopped);
    assert!(
        !restore_failure_should_revert_to_suspended(
            Some(claim),
            Some(&clean_err),
            WakeDispatchStatus::NotDispatched,
        ),
        "a stopped evacuation never had a snapshot to return to"
    );
    assert!(
        restore_failure_should_revert_to_suspended(
            Some(RestoreClaim::FreshFromSuspended {
                restore_lease_token: None
            }),
            Some(&clean_err),
            WakeDispatchStatus::NotDispatched,
        ),
        "the same failure rolls a fresh suspended claim back"
    );
    assert_eq!(
        claim_row(pool, sandbox_id).await?,
        StoppedClaimRow {
            lifecycle: "restoring".to_string(),
            evacuation_restore_target: Some("stopped".to_string()),
            restore_lease_token: None,
            restore_attempt_count: 3,
            backoff_scheduled: true,
        },
        "the claim keeps the drain's retry bookkeeping, and with no token there \
         is no lease for the failure path to release"
    );

    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
    )
    .await?
    {
        return Err("the stop stamp must move the claimed row".into());
    }
    assert_eq!(
        claim_row(pool, sandbox_id).await?,
        StoppedClaimRow {
            lifecycle: "stopped".to_string(),
            evacuation_restore_target: None,
            restore_lease_token: None,
            restore_attempt_count: 0,
            backoff_scheduled: false,
        },
        "returning to `stopped` leaves the trigger's exempt set and erases the evacuation"
    );
    Ok(())
}
