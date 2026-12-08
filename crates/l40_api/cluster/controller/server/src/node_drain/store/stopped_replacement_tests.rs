//! Postgres-backed coverage for the two guards around re-placing an evacuated
//! `stopped` sandbox: the evacuation listing never offers an encrypted stopped
//! resident, whose disk can't be re-placed, and the restore sweep opens a
//! re-placement only where `SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS` is on.
//!
//! The re-placement itself, run end to end through the Kubernetes substrate,
//! is `lifecycle_writer_tests::restore_finalize`'s
//! `a_released_stopped_evacuation_is_re_placed_stopped`.

use super::stopped_evacuation_tests::{
    TestResult, forced_draining_node, insert_sandbox, insert_sandbox_with, marker_of,
    register_backup, set_current_artifact,
};
use super::*;

/// A sink over `pool` with every drain flag on and residency read from the
/// lifecycle alone, so no case depends on census rows it didn't seed. None of
/// these cases reaches a substrate call.
fn sink(pool: PgPool) -> SubstrateSink {
    let mut sink = SubstrateSink::with_suspend_execution(pool, |_| async move {
        unreachable!("these cases never suspend");
    });
    sink.residency_evidence = ResidencyEvidence::LifecycleOnly;
    sink
}

/// Claim `sandbox_id`, a stopped resident of force-draining `node`, for a
/// stopped evacuation, as the drain does before it publishes the disk.
async fn mark(pool: &PgPool, sandbox_id: SandboxId, node: NodeId) -> TestResult {
    if !claim_stopped_evacuation(pool, sandbox_id, node, true, None)
        .await?
        .holds()
    {
        return Err(format!("sandbox {sandbox_id}: the stopped evacuation claim refused").into());
    }
    Ok(())
}

async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?
        .lifecycle)
}

/// **An encrypted stopped resident is never evacuated, and it holds its node.**
///
/// sandbox-manager can't materialize an encrypted capture as a stopped
/// sandbox, so evacuating one would release the node holding the only usable
/// copy and leave the sandbox on no node with nothing able to place it.
///
/// One fixture carries every population the exclusion has to tell apart, so a
/// filter that dropped too much or too little fails here: encrypted stopped
/// rows, fresh and already marked, are withheld; the same two shapes in
/// plaintext, and an encrypted *started* resident (suspend evacuation handles
/// encryption), are still offered.
#[tokio::test(flavor = "current_thread")]
async fn an_encrypted_stopped_resident_is_not_offered_and_holds_its_node() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = sink(pool.clone());
    let node = forced_draining_node(pool).await?;

    let plaintext_fresh = insert_sandbox(pool, Some(node), "stopped").await?;
    let plaintext_in_flight = insert_sandbox(pool, Some(node), "stopped").await?;
    mark(pool, plaintext_in_flight, node).await?;
    let _encrypted_fresh = insert_sandbox_with(pool, Some(node), "stopped", true).await?;
    let encrypted_in_flight = insert_sandbox_with(pool, Some(node), "stopped", true).await?;
    mark(pool, encrypted_in_flight, node).await?;
    let encrypted_started = insert_sandbox_with(pool, Some(node), "started", true).await?;

    let mut listed: Vec<SandboxId> = NodeDrainSink::list_evacuatable_sandboxes_on_node(&sink, node)
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    listed.sort();
    let mut want = vec![plaintext_fresh, plaintext_in_flight, encrypted_started];
    want.sort();
    assert_eq!(
        listed, want,
        "encrypted stopped residents, fresh or marked, must be withheld; everything else stays \
         offered"
    );

    // Held: a node whose only resident is an encrypted stopped sandbox doesn't
    // complete its drain, while an empty node beside it does.
    let held = forced_draining_node(pool).await?;
    insert_sandbox_with(pool, Some(held), "stopped", true).await?;
    let empty = forced_draining_node(pool).await?;
    assert!(
        !NodeDrainSink::set_drain_phase(&sink, held, PHASE_DRAINING, PHASE_DRAINED, None).await?,
        "an unevacuated encrypted stopped resident must hold its node in draining"
    );
    assert!(
        NodeDrainSink::set_drain_phase(&sink, empty, PHASE_DRAINING, PHASE_DRAINED, None).await?,
        "the same write on an empty node must complete, or the refusal above proves nothing"
    );
    Ok(())
}

/// A stopped evacuation claimed, published durable, and released off its
/// node by the teardown: `stopped`, marked `stopped`, on no node.
async fn released_stopped_evacuation(pool: &PgPool) -> TestResult<SandboxId> {
    let node = forced_draining_node(pool).await?;
    let released = insert_sandbox(pool, Some(node), "stopped").await?;
    mark(pool, released, node).await?;
    let pin = LocalArtifactId::new();
    set_current_artifact(pool, released, pin, ArtifactKind::Disk).await?;
    register_backup(pool, released, pin, ArtifactKind::Disk, "disk", "ready").await?;
    if !pplx_space_sandbox_store::pod_tracking::release_published_stopped_evacuation(
        &mut *pool.acquire().await?,
        released,
        node,
    )
    .await?
    {
        return Err("the teardown's release must unplace the durable row".into());
    }
    Ok(released)
}

/// **With re-placement off, the sweep opens no stopped re-placement.**
///
/// A released stopped evacuation is refused as a restore failure, so it backs
/// off and escalates by id, and nothing about the row changes. A re-placement
/// already claimed when the flag goes off still proceeds: see
/// `restore_finalize`'s `with_re_placement_off_a_claimed_re_placement_still_proceeds`.
/// The same released shape is re-placed with the flag on in
/// `a_released_stopped_evacuation_is_re_placed_stopped`.
#[tokio::test(flavor = "current_thread")]
async fn with_re_placement_off_a_released_stopped_evacuation_is_refused() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let mut sink = sink(pool.clone());
    sink.replace_stopped_evacuations = false;
    let timeout = PositiveDuration::new(Duration::from_secs(5)).expect("non-zero");

    let released = released_stopped_evacuation(pool).await?;
    let Err(error) = sink
        .restore_evacuated_sandbox(released, SandboxLifecycle::Stopped, timeout, None)
        .await
    else {
        panic!("an unopened re-placement must be refused with the flag off");
    };
    assert!(
        matches!(&error, EvacuateError::Restore(message)
            if message.contains("SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS")),
        "the refusal must be a restore failure naming the flag, got {error:?}"
    );
    assert_eq!(lifecycle_of(pool, released).await?, "stopped");
    assert_eq!(marker_of(pool, released).await?.as_deref(), Some("stopped"));
    Ok(())
}

/// **A stopped re-placement whose sandbox is deleted after the sweep listed
/// it defers.**
///
/// The owner's delete removes the row between the restore sweep's listing
/// and the re-placement: the eligibility re-check finds no row, and the
/// attempt is a deferral the next sweep drops, not a restore failure. The
/// stopped target reads the disk artifact's readiness, a separate statement
/// from the full-snapshot one the suspended targets read.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_re_placement_whose_sandbox_was_deleted_defers() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sink = sink(pool.clone());
    let timeout = PositiveDuration::new(Duration::from_secs(5)).expect("non-zero");

    let deleted = released_stopped_evacuation(pool).await?;
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::delete::delete_with_dependents(&mut *tx, deleted).await?;
    tx.commit().await?;

    let outcome = sink
        .restore_evacuated_sandbox(deleted, SandboxLifecycle::Stopped, timeout, None)
        .await?;
    assert!(
        matches!(outcome, RestoreOutcome::Deferred),
        "a re-placement of a deleted sandbox must defer"
    );
    Ok(())
}
