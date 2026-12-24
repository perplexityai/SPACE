//! A drain doesn't move a sandbox that has a bound volume.
//!
//! The bytes of a volume stay on the node that holds them, and a sandbox with
//! a volume runs only on that node. So, on a forced drain, the evacuation
//! list leaves the sandbox out, both evacuation claims refuse it, the suspend
//! path stops before it asks the node for anything, and the drain gate counts
//! the sandbox against the node, also when it is `suspended` and names no
//! node. Each case runs beside the same row with no volume, or with its
//! volume released, which the drain treats as before.
//!
//! The volume rows are written directly, as a reserved mount leaves them: a
//! `volumes` row that names the sandbox and the node, and its
//! `volume_device_slots` row.

use std::num::NonZeroUsize;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_store::drain::StoppedEvacuationClaim;
use pplx_space_sandbox_store::node_holds;

use super::tests::seed;
use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const LIMIT: NonZeroUsize = NonZeroUsize::new(100).expect("non-zero");

async fn forced_draining_node(pool: &PgPool, address: &str) -> TestResult<NodeId> {
    seed::draining_worker(pool, address, PHASE_DRAINING, Some(NodeDrainMode::Forced)).await
}

/// Binds a new volume to `sandbox`, with its bytes on `node`.
async fn bind_volume(pool: &PgPool, sandbox: SandboxId, node: NodeId) -> TestResult {
    sqlx::query(sql!(
        "WITH volume AS (
             INSERT INTO volumes (
                 id, org_id, user_id, limit_mib, bind_state, bound_sandbox_id, node_id
             ) VALUES (gen_random_uuid(), $1, $2, 1, 'attached', $3, $4)
             RETURNING id, bound_sandbox_id
         )
         INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
         SELECT bound_sandbox_id, 0, id FROM volume"
    ))
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(sandbox)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
}

/// Releases every volume bound to `sandbox`.
async fn release_volumes(pool: &PgPool, sandbox: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "DELETE FROM volume_device_slots WHERE sandbox_id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL
          WHERE bound_sandbox_id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    Ok(())
}

async fn listed(pool: &PgPool, node: NodeId) -> TestResult<Vec<SandboxId>> {
    let mut ids: Vec<SandboxId> =
        list_evacuatable_sandbox_rows(pool, node, ResidencyEvidence::LifecycleOnly, true)
            .await?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
    ids.sort();
    Ok(ids)
}

/// `(lifecycle, evacuation_restore_target)` of the row.
async fn row_of(pool: &PgPool, sandbox: SandboxId) -> TestResult<(String, Option<String>)> {
    let row = sandbox_store::get(pool, sandbox)
        .await?
        .ok_or("the sandbox row must exist")?;
    Ok((row.lifecycle, row.evacuation_restore_target))
}

/// The evacuation list of a forced drain, with stopped evacuation on, leaves
/// out a `started`, a `paused` and a `stopped` resident that has a volume, and
/// lists the same residents with none. A released volume puts its sandbox back
/// on the list.
#[tokio::test(flavor = "current_thread")]
async fn the_evacuation_list_leaves_out_a_resident_with_a_volume() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = forced_draining_node(pool, "10.0.0.61").await?;
    let mut free = Vec::new();
    let mut bound = Vec::new();
    for lifecycle in [
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Stopped,
    ] {
        free.push(seed::on_node_in(pool, node, lifecycle).await?);
        let with_volume = seed::on_node_in(pool, node, lifecycle).await?;
        bind_volume(pool, with_volume, node).await?;
        bound.push(with_volume);
    }
    free.sort();
    assert_eq!(listed(pool, node).await?, free);

    for sandbox in &bound {
        release_volumes(pool, *sandbox).await?;
    }
    let mut all = [free, bound].concat();
    all.sort();
    assert_eq!(listed(pool, node).await?, all);
    Ok(())
}

/// Both claims refuse a resident with a volume and write nothing, and the
/// suspend path ends at the refused claim, before it asks the node to
/// suspend. With the volume released the same rows are claimed, and the
/// suspend path reaches the node.
#[tokio::test(flavor = "current_thread")]
async fn the_evacuation_claims_refuse_a_resident_with_a_volume() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = forced_draining_node(pool, "10.0.0.62").await?;
    let started = seed::started_on(pool, node).await?;
    let stopped = seed::on_node_in(pool, node, SandboxLifecycle::Stopped).await?;
    bind_volume(pool, started, node).await?;
    bind_volume(pool, stopped, node).await?;

    let sink = SubstrateSink::with_suspend_execution(pool.clone(), |_| async move {
        Err(SubstrateError::Failed {
            message: "reached the node".to_owned(),
        })
    });
    let outcome = sink
        .evacuate_sandbox(started, node, SandboxLifecycle::Started)
        .await;
    assert!(
        matches!(&outcome, Err(err) if !err.to_string().contains("reached the node")),
        "the suspend path must end at the claim: {outcome:?}"
    );
    assert!(!claim_evacuation_suspend(pool, started, node, SandboxLifecycle::Started).await?);
    assert_eq!(row_of(pool, started).await?, ("started".to_owned(), None));
    assert_eq!(
        claim_stopped_evacuation(pool, stopped, node, true, None).await?,
        StoppedEvacuationClaim::Refused
    );
    assert_eq!(row_of(pool, stopped).await?, ("stopped".to_owned(), None));

    release_volumes(pool, started).await?;
    release_volumes(pool, stopped).await?;
    let outcome = sink
        .evacuate_sandbox(started, node, SandboxLifecycle::Started)
        .await;
    assert!(
        matches!(&outcome, Err(err) if err.to_string().contains("reached the node")),
        "with no volume the suspend path must reach the node: {outcome:?}"
    );
    assert_eq!(
        claim_stopped_evacuation(pool, stopped, node, true, None).await?,
        StoppedEvacuationClaim::Claimed
    );
    Ok(())
}

/// A claim made before the bind is not resumed after it: the marked
/// `suspending` row and the marked `stopped` row are each refused while the
/// volume is bound, and resumed once it is released.
#[tokio::test(flavor = "current_thread")]
async fn a_claim_made_before_the_bind_is_not_resumed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = forced_draining_node(pool, "10.0.0.63").await?;
    let started = seed::started_on(pool, node).await?;
    let stopped = seed::on_node_in(pool, node, SandboxLifecycle::Stopped).await?;
    assert!(claim_evacuation_suspend(pool, started, node, SandboxLifecycle::Started).await?);
    assert_eq!(
        claim_stopped_evacuation(pool, stopped, node, true, None).await?,
        StoppedEvacuationClaim::Claimed
    );
    bind_volume(pool, started, node).await?;
    bind_volume(pool, stopped, node).await?;

    assert!(!claim_evacuation_suspend(pool, started, node, SandboxLifecycle::Started).await?);
    assert_eq!(
        claim_stopped_evacuation(pool, stopped, node, true, None).await?,
        StoppedEvacuationClaim::Refused
    );

    release_volumes(pool, started).await?;
    release_volumes(pool, stopped).await?;
    assert!(claim_evacuation_suspend(pool, started, node, SandboxLifecycle::Started).await?);
    assert_eq!(
        claim_stopped_evacuation(pool, stopped, node, true, None).await?,
        StoppedEvacuationClaim::Resumed
    );
    Ok(())
}

/// The drain gate counts a `suspended` sandbox that names another node
/// against the node that holds its volume, and the admin holds read tags
/// exactly that row as a drain blocker, by its volume. With the volume
/// released the node has no blocker and no hold.
#[tokio::test(flavor = "current_thread")]
async fn the_drain_gate_counts_a_suspended_sandbox_on_its_volumes_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = forced_draining_node(pool, "10.0.0.64").await?;
    let home = seed::worker(pool, "10.0.0.65").await?;
    let suspended = seed::suspended_from(pool, home).await?;
    bind_volume(pool, suspended, node).await?;

    for residency in [
        ResidencyEvidence::LifecycleOnly,
        ResidencyEvidence::NodeCensusAware,
    ] {
        let mut sink = SubstrateSink::with_suspend_execution(pool.clone(), |_| async move {
            unreachable!("the gate count never suspends");
        });
        sink.residency_evidence = residency;
        assert_eq!(
            sink.count_drain_blocking_sandboxes_on_node(node).await?,
            1,
            "{residency}"
        );
        let holds = node_holds::list(pool, node, residency, LIMIT).await?;
        let blockers: Vec<_> = holds
            .rows
            .iter()
            .filter(|row| row.terms.drain_blocker)
            .map(|row| (row.sandbox_id, row.reason, row.placement))
            .collect();
        assert_eq!(
            blockers,
            vec![(
                suspended,
                node_holds::NodeHoldReason::VolumeBound,
                node_holds::NodeHoldPlacement::Volume
            )],
            "{residency}"
        );
    }

    release_volumes(pool, suspended).await?;
    let sink = SubstrateSink::with_suspend_execution(pool.clone(), |_| async move {
        unreachable!("the gate count never suspends");
    });
    assert_eq!(sink.count_drain_blocking_sandboxes_on_node(node).await?, 0);
    assert_eq!(
        node_holds::list(pool, node, ResidencyEvidence::LifecycleOnly, LIMIT)
            .await?
            .total,
        0
    );
    Ok(())
}
