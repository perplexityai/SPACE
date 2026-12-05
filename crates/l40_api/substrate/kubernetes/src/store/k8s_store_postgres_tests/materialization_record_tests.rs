//! `sandbox_k8s_executions.pod_materialized_at`, the set-once record that an
//! execution materialized a pod, through the store writers that record or
//! clear a `pod_uid`. Once a writer has recorded a pod, no supported write
//! path can forget it.

use pplx_space_k8s_ids::PodName;

use pplx_space_sandbox_store::debug_reads::{ExecutionRow, executions};
use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
use pplx_space_sandbox_test_fixtures::other_release;

use super::*;
use pplx_space_substrate::{ObservedPod, RecordedExecution};

async fn materialized_at(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<Option<OffsetDateTime>> {
    Ok(stored_execution(pool, sandbox_id, generation)
        .await?
        .pod_materialized_at)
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
    other_release::pod_uid_recorded_unstamped(pool, sandbox_id, generation, pod_uid, state).await?;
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
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![use pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization as cm; macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } let (st, sid, g, u_q) = (&fixture.store, sandbox_id, generation, sql!("SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = $2")); let pm = |e, u, i, n| st.persist_pod_meta((sid, (g, e), (Some(u), Some(i), Some(n), None), (None, PlacementRetryDisposition::RetryConverges))); assert!(st.claim_active_execution_pod_materialization_at(sid, g, SandboxLifecycle::Started).await?.is_some()); let pre = st.ensure_active_execution_claim(sid).await?.row; ok![materialized_at(&fixture.pool, sid, g).await? == Some(stamped); pre.pod_uid.is_none(); st.claim_active_execution_pod_materialization_at(sid, g, SandboxLifecycle::Started).await?.is_some()]; let (r_stale, mut tx, mut ts) = (pm(pre.pod_fence(), "stale", "10.90.0.8", "n0").await?, fixture.pool.begin().await?, Vec::new()); for _ in 0..2 { assert!(cm(&mut *tx, sid, g, None).await?); ts.push(sqlx::query_scalar::<_, OffsetDateTime>(u_q).bind(sid).bind(g).fetch_one(&mut *tx).await?); } tx.commit().await?; ok![r_stale.is_none(); ts[1] > ts[0]; pm((None, Some(ts[0])), "stale", "10.90.0.8", "n0").await?.is_none(); pm((None, Some(ts[1])), "u1", "10.90.0.1", "n1").await?.is_some()]; let (n_ok, n_stale, role) = (NodeId::new(), NodeId::new(), pplx_space_node_model::NodeRole::Worker); let n2_id = space_k8s_node_id("n2", role.as_str()); for (exp, u, ip, nid, n, nuid, want) in [("u1", "u2", "10.90.0.2", n_ok, "n2", "n2-uid", Some(n_ok)), ("stale", "stale", "10.90.0.9", n_stale, "n9", "n9-uid", None)] { let p = PodNodePlacement { sandbox_id: sid, node_name: n, node_uid: nuid, node_id: nid, role, address: Some("10.0.0.1"), instance_id: None }; assert_eq!(st.persist_pod_meta((sid, (g, (Some(exp), None)), (Some(u), Some(ip), Some(n), None), (Some(p), PlacementRetryDisposition::RetryConverges))).await?.and_then(|(_, p)| p), want); } let (cur, p_n2) = (st.active_execution_status(sid).await?.unwrap(), PodNodePlacement { sandbox_id: sid, node_name: "n2", node_uid: "n2-w-uid", node_id: n2_id, role, address: Some("10.0.0.2"), instance_id: None }); let (adopt_n2, sbx_p) = (st.persist_pod_meta((sid, (g, (Some("u2"), None)), (Some("u3"), Some("10.90.0.4"), Some("n2"), None), (Some(p_n2), PlacementRetryDisposition::RetryConverges))).await?, sqlx::query_as::<_, (Option<NodeId>, Option<NodeId>, String)>(sql!("SELECT active_node_id, target_node_id, placement FROM sandboxes WHERE id = $1")).bind(sid).fetch_one(&fixture.pool).await?); ok![cur.pod_uid.as_ref().map(|u| u.as_str()) == Some("u2"); cur.pod_ip.as_deref() == Some("10.90.0.2"); cur.current_node_id == Some(n_ok); cur.placed_worker_node().is_none(); cur.k8s_node_name.as_deref() == Some("n2"); adopt_n2.and_then(|(_, p)| p) == Some(n2_id); sbx_p == (Some(n2_id), Some(n2_id), "on_node".to_string()); st.active_execution_status(sid).await?.unwrap().placed_worker_node().as_deref() == Some("n2"); pm((Some("u3"), None), "u3", "10.90.0.5", "n2").await?.is_some(); st.active_execution_status(sid).await?.unwrap().pod_ip.as_deref() == Some("10.90.0.5")];];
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
    other_release::pod_materialized_at_cleared(&fixture.pool, recovered, generation).await?;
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
    other_release::rematerialization_clear_before_the_record(&fixture.pool, sandbox_id, generation)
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
    let c1 = fixture.store.ensure_active_execution_claim(sandbox_id);
    let ts1 = c1.await?.row.updated_at;
    let materialize = |ts, pod_uid, pod_ip| {
        fixture.store.persist_materialized_pod_metadata(
            sandbox_id,
            (generation, ts),
            SandboxLifecycle::Started,
            Some(pod_uid),
            pod_ip,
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

    assert!(materialize(ts1, "first-pod", None).await?.is_some());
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

    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![let ts2 = fixture.store.ensure_active_execution_claim(sandbox_id).await?.row.updated_at; assert!(materialize(ts1, "first-pod", Some("10.0.0.1")).await?.is_none() && materialize(ts2, "second-pod", None).await?.is_some() && materialize(ts2, "second-pod", Some("10.0.0.2")).await?.is_some() && materialize(ts1, "first-pod", Some("10.0.0.1")).await?.is_none() && materialize(ts2, "second-pod", Some("10.0.0.9")).await?.is_none() && row().await? == ("running".into(), Some("10.0.0.2".into())));];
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
    let c0 = fixture.store.ensure_active_execution_claim(sandbox_id);
    let claim_ts = c0.await?.row.updated_at;
    fixture
        .store
        .persist_materialized_pod_metadata(
            sandbox_id,
            (generation, claim_ts),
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
    let artifact = pplx_space_substrate::PublishedLocalArtifact {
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
            (generation, claim_ts),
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

#[tokio::test]
async fn restoring_pod_materialization_requires_matching_lease_and_attempt() -> TestResult {
    let fx = postgres_store().await?;
    let (pl, sid, lc) = (&fx.pool, SandboxId::new(), SandboxLifecycle::Restoring);
    let su = sid.as_uuid();
    insert_sandbox(pl, sid, "restoring").await?;
    let cl0 = fx.store.ensure_active_execution_claim(sid).await?;
    let g = cl0.row.generation;
    let (tok_a, tok_b) = (Uuid::now_v7(), Uuid::now_v7());
    let att_a = SandboxActivationAttemptId::new();
    let att_b = SandboxActivationAttemptId::new();
    let (own_a, own_b) = ((Some(tok_a), Some(att_a)), (Some(tok_b), Some(att_b)));
    let lq = sql!(
        "UPDATE sandboxes SET restore_lease_token = $1, restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $2"
    );
    sqlx::query(lq).bind(tok_b).bind(su).execute(pl).await?;
    let aq = sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = $1 WHERE sandbox_id = $2 AND generation = $3"
    );
    let ab = att_b.as_uuid();
    sqlx::query(aq)
        .bind(ab)
        .bind(su)
        .bind(g)
        .execute(pl)
        .await?;
    let st = &fx.store;
    let claim_m = |own| st.claim_active_execution_pod_materialization_owned(sid, g, lc, own);
    let ts_before = execution_row(pl, sid, g).await?.updated_at;
    let stale_att = (Some(tok_b), Some(att_a));
    for stale_own in [own_a, stale_att, (None, Some(att_a)), (Some(tok_a), None)] {
        assert!(claim_m(stale_own).await?.is_none());
    }
    assert_eq!(execution_row(pl, sid, g).await?.updated_at, ts_before);
    let claim_ts = claim_m(own_b).await?.unwrap();
    let persist_m = |own, u, ip| {
        let pm = (Some(u), Some(ip), None);
        st.persist_materialized_pod_metadata_owned(sid, (g, claim_ts), lc, own, pm)
    };
    for stale in [(Some(tok_a), Some(att_b)), stale_att] {
        assert!(persist_m(stale, "stale-pod", "10.0.0.10").await?.is_none());
    }
    assert!(persist_m(own_b, "owner-pod", "10.0.0.11").await?.is_some());
    let sq = sql!(
        "UPDATE sandboxes SET lifecycle = 'started', restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
    );
    sqlx::query(sq).bind(su).execute(pl).await?;
    let rq = sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL, route_activation_id = $1 WHERE sandbox_id = $2 AND generation = $3"
    );
    sqlx::query(rq)
        .bind(ab)
        .bind(su)
        .bind(g)
        .execute(pl)
        .await?;
    assert!(persist_m(own_a, "owner-pod", "10.0.0.11").await?.is_none());
    assert!(persist_m(own_b, "owner-pod", "10.0.0.11").await?.is_some());
    Ok(())
}
