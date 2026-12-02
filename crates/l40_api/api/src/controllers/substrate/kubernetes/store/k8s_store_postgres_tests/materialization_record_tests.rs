//! `sandbox_k8s_executions.pod_materialized_at`, the set-once record that an
//! execution materialized a pod, through the store writers that record or
//! clear a `pod_uid`. Once a writer has recorded a pod, no supported write
//! path can forget it.

use pplx_space_k8s_ids::PodName;

use pplx_space_sandbox_store::debug_reads::{ExecutionRow, executions};
use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;

use super::*;
use crate::controllers::substrate::{ObservedPod, RecordedExecution};

async fn materialized_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<Option<OffsetDateTime>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT pod_materialized_at
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

/// Put a `pod_uid` on the row the way a writer from before the record did:
/// without a stamp.
async fn record_unstamped_pod_uid(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
    state: &str,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET pod_uid = $3, state = $4, pod_materialized_at = NULL
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .bind(state)
    .execute(pool)
    .await?;
    Ok(())
}

/// A write naming another generation stamps nothing. The first recorded pod
/// UID stamps the row, and a replacement UID or a cleared one leaves that
/// stamp as it was.
#[tokio::test]
async fn the_first_recorded_pod_stamps_the_execution_once() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    assert_eq!(
        materialized_at(&fixture.pool, sandbox_id, generation).await?,
        None
    );

    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation + 1, Some("other-pod"), None, None)
        .await?;
    assert_eq!(
        materialized_at(&fixture.pool, sandbox_id, generation).await?,
        None,
        "a write for another generation stamps nothing"
    );

    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("first-pod"), None, None)
        .await?;
    let stamped = materialized_at(&fixture.pool, sandbox_id, generation)
        .await?
        .expect("recording a pod UID stamps the execution");

    for (case, pod_uid, pod_ip) in [
        ("a replacement pod", Some("second-pod"), Some("10.90.0.9")),
        ("a cleared pod", None, None),
    ] {
        fixture
            .store
            .persist_pod_metadata(sandbox_id, generation, pod_uid, pod_ip, None)
            .await?;
        assert_eq!(
            materialized_at(&fixture.pool, sandbox_id, generation).await?,
            Some(stamped),
            "{case} keeps the first stamp"
        );
    }
    Ok(())
}

/// A row that recorded its pod before the stamp existed gains one from a
/// metadata write that changes nothing else, and that write leaves the row's
/// `state` and `updated_at` as they were. The UID fill that records a pod the
/// row never persisted stamps it too.
#[tokio::test]
async fn an_unchanged_write_stamps_a_row_from_before_the_record() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    record_unstamped_pod_uid(
        &fixture.pool,
        sandbox_id,
        generation,
        "legacy-pod",
        "created",
    )
    .await?;
    let state_and_updated_at = || async {
        let execution = execution_row(&fixture.pool, sandbox_id, generation).await?;
        TestResult::Ok((execution.state, execution.updated_at))
    };
    let before = state_and_updated_at().await?;

    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("legacy-pod"), None, None)
        .await?;
    assert!(
        materialized_at(&fixture.pool, sandbox_id, generation)
            .await?
            .is_some(),
        "the same metadata written again fills the missing stamp"
    );
    assert_eq!(
        state_and_updated_at().await?,
        before,
        "filling the stamp changes nothing else"
    );

    let backfilled = SandboxId::new();
    let pod_name = K8sStore::execution_pod_name(backfilled, 1);
    insert_sandbox(&fixture.pool, backfilled, "failed").await?;
    insert_creating_claim(&fixture.pool, backfilled, 1, &pod_name, "space")
        .await?
        .ok_or("the generation-1 claim inserts")?;
    let identity = ExecutionIdentity {
        pod_name: PodName::parse(&pod_name)?,
        generation: Some(1),
        activation_attempt_id: None,
        recorded: RecordedExecution::Read {
            pod_uid: None,
            route_activation_id: None,
        },
        pod: ObservedPod::Unobserved,
    };
    assert!(
        fixture
            .store
            .backfill_missing_pod_uid(backfilled, &identity, "observed-pod", None)
            .await?
    );
    assert!(
        materialized_at(&fixture.pool, backfilled, 1)
            .await?
            .is_some(),
        "backfilling a pod UID stamps the execution"
    );
    Ok(())
}

/// Each writer that clears or replaces a `pod_uid` on an active row stamps
/// the row first, so a pod recorded before the stamp existed isn't forgotten
/// by the write that overwrites it. A clear its guards refuse stamps nothing.
#[tokio::test]
async fn every_clearing_writer_stamps_the_pod_it_clears() -> TestResult {
    let fixture = postgres_store().await?;

    // The metadata write replacing or clearing a pod UID.
    for (case, pod_uid) in [("replacing", Some("replacement-pod")), ("clearing", None)] {
        let rewritten = SandboxId::new();
        insert_sandbox(&fixture.pool, rewritten, "started").await?;
        let generation = fixture
            .store
            .ensure_active_execution_claim(rewritten)
            .await?
            .row
            .generation;
        record_unstamped_pod_uid(&fixture.pool, rewritten, generation, "old-pod", "created")
            .await?;
        fixture
            .store
            .persist_pod_metadata(rewritten, generation, pod_uid, None, None)
            .await?;
        assert!(
            materialized_at(&fixture.pool, rewritten, generation)
                .await?
                .is_some(),
            "{case} an unstamped pod UID stamps the pod it overwrites"
        );
    }

    // Pod re-materialization.
    let rematerialized = SandboxId::new();
    insert_sandbox(&fixture.pool, rematerialized, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(rematerialized)
        .await?
        .row
        .generation;
    record_unstamped_pod_uid(
        &fixture.pool,
        rematerialized,
        generation,
        "old-pod",
        "running",
    )
    .await?;
    assert!(
        fixture
            .store
            .claim_active_execution_pod_materialization(
                rematerialized,
                generation,
                SandboxLifecycle::Started,
            )
            .await?
    );
    assert!(
        materialized_at(&fixture.pool, rematerialized, generation)
            .await?
            .is_some(),
        "re-materialization stamps the pod it clears"
    );

    // The cross-node re-drive's reset, refused for a foreign lease and then
    // applied for its owner.
    let reset = SandboxId::new();
    insert_sandbox(&fixture.pool, reset, "restoring").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(reset)
        .await?
        .row
        .generation;
    let owner = Uuid::now_v7();
    // An ownership window of 0 takes the lease over the claim just made.
    pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
        &fixture.pool,
        reset,
        120,
        owner,
        0,
    )
    .await?
    .ok_or("the markerless restoring row takes the lease")?;
    record_unstamped_pod_uid(&fixture.pool, reset, generation, "pinned-pod", "created").await?;
    assert!(
        !fixture
            .store
            .reset_active_execution_to_creating_if_generation(
                reset,
                generation,
                Some(Uuid::now_v7()),
                None,
            )
            .await?
    );
    assert_eq!(
        materialized_at(&fixture.pool, reset, generation).await?,
        None,
        "a reset its lease refuses stamps nothing"
    );
    assert!(
        fixture
            .store
            .reset_active_execution_to_creating_if_generation(reset, generation, Some(owner), None)
            .await?
    );
    assert!(
        materialized_at(&fixture.pool, reset, generation)
            .await?
            .is_some(),
        "the re-drive's reset stamps the pod it clears"
    );

    // Failed-recovery pod absence.
    let recovered = SandboxId::new();
    insert_sandbox(&fixture.pool, recovered, "started").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        recovered,
        "s3://space-test/materialization-record?region=us-east-1",
        -1,
        None,
    )
    .await?;
    let generation = match fixture.store.claim_started_recovery(recovered).await? {
        StartedRecoveryClaim::CreatedExecution { generation } => generation,
        other => panic!("expected a new execution claim, got {other:?}"),
    };
    fixture
        .store
        .persist_pod_metadata(recovered, generation, Some("failed-pod"), None, None)
        .await?;
    fixture
        .store
        .complete_started_recovery(
            recovered,
            generation,
            None,
            StartedRecoveryCompletion::Failed,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_materialized_at = NULL
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(recovered)
    .bind(generation)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        fixture
            .store
            .converge_failed_recovery_after_pod_absence_if_generation(
                recovered,
                generation,
                Some("failed-pod"),
                None,
                None,
            )
            .await?,
        FailedRecoveryPodAbsenceOutcome::ConvergedSuspended
    );
    assert!(
        materialized_at(&fixture.pool, recovered, generation)
            .await?
            .is_some(),
        "failed-recovery pod absence stamps the pod it clears"
    );
    Ok(())
}

/// Rolling back to writers that predate the record leaves stamps alone: they
/// clear `pod_uid` without touching `pod_materialized_at`, so a pod a newer
/// writer recorded stays on record.
#[tokio::test]
async fn writers_from_before_the_record_keep_existing_stamps() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("recorded-pod"), None, None)
        .await?;
    let stamped = materialized_at(&fixture.pool, sandbox_id, generation).await?;
    assert!(stamped.is_some());

    // The pre-record shape of the re-materialization clear.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET pod_uid = NULL, pod_ip = NULL, state = 'creating', updated_at = NOW()
          WHERE sandbox_id = $1 AND generation = $2 AND active"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        materialized_at(&fixture.pool, sandbox_id, generation).await?,
        stamped
    );
    Ok(())
}

/// The execution at `generation`, as the debug view reads it.
async fn execution_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<ExecutionRow> {
    Ok(executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == generation)
        .ok_or_else(|| format!("{sandbox_id} has an execution at generation {generation}"))?)
}

async fn execution_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<(String, Option<String>)> {
    let execution = execution_row(pool, sandbox_id, generation).await?;
    Ok((execution.state, execution.pod_ip))
}

/// A confirmed node address is recorded only on the `created` row that
/// records the pod it was confirmed for. A re-materialized row or a replaced
/// pod does not take it, and a writer that keeps no node address (an older
/// API replica) returns the row to `created` without one, to be confirmed
/// again.
#[tokio::test]
async fn confirmed_node_addresses_follow_the_recorded_pod() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    let materialize = |pod_uid| {
        fixture.store.persist_materialized_pod_metadata(
            sandbox_id,
            generation,
            SandboxLifecycle::Started,
            Some(pod_uid),
            None,
            None,
        )
    };
    let record = |pod_uid, pod_ip: &str| {
        let pod_ip = PodIp::parse(pod_ip).unwrap();
        fixture
            .store
            .record_confirmed_pod_ip(sandbox_id, generation, pod_uid, pod_ip)
    };
    let row = || execution_state(&fixture.pool, sandbox_id, generation);

    materialize("first-pod").await?;
    assert!(record("first-pod", "10.0.0.1").await?);
    assert!(record("first-pod", "10.0.0.1").await?);
    assert!(!record("first-pod", "10.0.0.9").await?);
    assert_eq!(row().await?, ("running".into(), Some("10.0.0.1".into())));

    let mut tx = Db::from(fixture.pool.clone()).begin().await?;
    fixture
        .store
        .update_active_execution_pod_metadata(
            &mut tx,
            sandbox_id,
            generation,
            Some("first-pod"),
            None,
        )
        .await?;
    tx.commit().await?;
    assert_eq!(row().await?, ("created".into(), None));
    assert!(record("first-pod", "10.0.0.1").await?);

    assert!(
        fixture
            .store
            .claim_active_execution_pod_materialization(
                sandbox_id,
                generation,
                SandboxLifecycle::Started,
            )
            .await?
    );
    assert!(!record("first-pod", "10.0.0.1").await?);
    assert!(!record("second-pod", "10.0.0.2").await?);

    materialize("second-pod").await?;
    assert!(!record("first-pod", "10.0.0.1").await?);
    assert!(record("second-pod", "10.0.0.2").await?);
    Ok(())
}

/// A confirmation or pod metadata arriving after a suspend commits leaves the
/// suspended execution as it is, and its retirement still completes.
#[tokio::test]
async fn a_late_confirmation_does_not_undo_a_committed_suspend() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    fixture
        .store
        .persist_materialized_pod_metadata(
            sandbox_id,
            generation,
            SandboxLifecycle::Started,
            Some("suspending-pod"),
            None,
            None,
        )
        .await?;
    let pod_ip = PodIp::parse("10.0.0.5")?;
    assert!(
        fixture
            .store
            .record_confirmed_pod_ip(sandbox_id, generation, "suspending-pod", pod_ip)
            .await?
    );
    let execution_generation = ExecutionGeneration::new(generation)?;
    let pod_uid = PodUid::parse("suspending-pod")?;
    if !pplx_space_sandbox_store::suspend::claim(
        &fixture.pool,
        sandbox_id,
        execution_generation,
        &pod_uid,
        SandboxLifecycle::Started,
    )
    .await?
    {
        return Err("the running execution claims the suspend".into());
    }
    let artifact = super::super::super::super::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    fixture
        .store
        .persist_or_accept_suspend_commit(sandbox_id, execution_generation, &pod_uid, artifact)
        .await?;

    assert!(
        !fixture
            .store
            .record_confirmed_pod_ip(sandbox_id, generation, "suspending-pod", pod_ip)
            .await?
    );
    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("suspending-pod"),
            Some("10.0.0.5"),
            None,
        )
        .await?;
    fixture
        .store
        .persist_materialized_pod_metadata(
            sandbox_id,
            generation,
            SandboxLifecycle::Suspending,
            Some("suspending-pod"),
            None,
            None,
        )
        .await?;
    assert_eq!(
        execution_state(&fixture.pool, sandbox_id, generation)
            .await?
            .0,
        "suspended"
    );
    fixture
        .store
        .finish_suspended_execution(sandbox_id, execution_generation, &pod_uid, artifact)
        .await?;
    Ok(())
}
