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
    let claim1 = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row;
    let generation = claim1.generation;
    let ts1 = claim1.updated_at;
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

    let ts2 = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .updated_at;
    assert!(
        materialize(ts1, "first-pod", Some("10.0.0.1"))
            .await?
            .is_none()
    );
    assert!(materialize(ts2, "second-pod", None).await?.is_some());
    assert!(
        materialize(ts2, "second-pod", Some("10.0.0.2"))
            .await?
            .is_some()
    );
    assert!(
        materialize(ts1, "first-pod", Some("10.0.0.1"))
            .await?
            .is_none()
    );
    assert!(
        materialize(ts2, "second-pod", Some("10.0.0.9"))
            .await?
            .is_none()
    );
    assert_eq!(row().await?, ("running".into(), Some("10.0.0.2".into())));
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
    let claim0 = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row;
    let generation = claim0.generation;
    let claim_ts = claim0.updated_at;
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
    let late = pplx_space_accounts::ClientId::parse("late-client")?;
    let (st, u) = (&fixture.store, Some("suspending-pod"));
    let r1 = st.persist_pod_metadata(sandbox_id, generation, u, Some("10.0.0.5"), Some(&late));
    let lc = SandboxLifecycle::Suspending;
    let r2 = st.persist_materialized_pod_metadata(
        sandbox_id,
        (generation, claim_ts),
        lc,
        u,
        None,
        Some(&late),
    );
    assert_eq!((r1.await?, r2.await?), (None, None));
    let row = st.active_execution_status(sandbox_id).await?;
    assert_eq!(row.and_then(|r| r.activating_client_id), None);
    assert_eq!(
        st.revoked_step(((sandbox_id, generation), (u, claim_ts), (None, None)))
            .await?,
        crate::store::PodTrackingCleanup::Unmatched
    );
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
async fn fenced_metadata_places_worker_atomically_and_refuses_stale_or_failed_rows() -> TestResult {
    use pplx_space_k8s_node_id::space_k8s_node_id;
    use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state as cas_state;
    use pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle;
    let fixture = postgres_store().await?;
    let store = &fixture.store;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let status =
        async |id| Ok::<_, SubstrateError>(store.active_execution_status(id).await?.unwrap());
    let claim = store.ensure_active_execution_claim(sandbox_id).await?.row;
    let initial = status(sandbox_id).await?;
    let alpha = pplx_space_accounts::ClientId::parse("client-alpha")?;
    let beta = pplx_space_accounts::ClientId::parse("client-beta")?;
    let node_id = space_k8s_node_id("worker-a", "worker");
    let w_a = ("worker-a", node_id, "10.0.1.10");
    let place_w = |(sbx, g), (f_uid, f_ts), (uid, ip, client), (node_name, nid, addr)| {
        let fence = ExpectedPodFence(f_uid, Some(f_ts));
        let meta = (Some(uid), Some(ip), Some(node_name), client);
        let p = PodNodePlacement {
            sandbox_id: sbx,
            node_name,
            node_uid: "worker-uid",
            node_id: nid,
            role: NodeRole::Worker,
            address: Some(addr),
            instance_id: None,
        };
        let retry = PlacementRetryDisposition::RetryDuplicatesExecution;
        store.persist_fenced_pod_metadata(sbx, (g, fence), meta, (Some(p), retry))
    };
    let m0 = ("uid-alpha", "10.244.0.41", Some(&alpha));
    let f0 = (None, initial.updated_at);
    let placed = place_w((sandbox_id, claim.generation), f0, m0, w_a).await?;
    assert_eq!(placed, Some((ActiveExecutionState::Running, Some(node_id))));
    let after = status(sandbox_id).await?;
    assert_eq!(after.k8s_node_name.as_deref(), Some("worker-a"));
    assert_eq!(after.current_node_id, Some(node_id));
    assert_eq!(after.activating_client_id.as_ref(), Some(&alpha));
    let (ua, run_ok) = ("uid-alpha", Some((ActiveExecutionState::Running, None)));
    let (t0, t1) = (Some(initial.updated_at), Some(after.updated_at));
    let conv = || (None, PlacementRetryDisposition::RetryConverges);
    for (f_uid, f_ts, obs_uid, obs_ip, c, exp) in [
        (None, t0, "uid-stale", "10.244.0.99", &beta, None),
        (Some(ua), None, ua, "10.244.0.42", &beta, None),
        (Some(ua), None, "uid-other", "10.244.0.10", &beta, None),
        (Some(ua), t1, ua, "10.244.0.42", &alpha, run_ok),
    ] {
        let fence = ExpectedPodFence(f_uid, f_ts);
        let meta = (Some(obs_uid), Some(obs_ip), None, Some(c));
        let got = store
            .persist_fenced_pod_metadata(sandbox_id, (claim.generation, fence), meta, conv())
            .await?;
        assert_eq!(got, exp);
    }
    let updated_row = status(sandbox_id).await?;
    assert_eq!(updated_row.pod_ip.as_deref(), Some("10.244.0.42"));
    stored_lifecycle(&fixture.pool, sandbox_id, "deleting").await?;
    let stale_id = space_k8s_node_id("worker-stale", "worker");
    let w_stale = ("worker-stale", stale_id, "10.0.1.99");
    let f_upd = (Some("uid-alpha"), updated_row.updated_at);
    let m_del = ("uid-alpha", "10.244.0.43", None);
    let del_out = place_w((sandbox_id, claim.generation), f_upd, m_del, w_stale).await?;
    assert_eq!(del_out, Some((ActiveExecutionState::Running, None)));
    let after_del = status(sandbox_id).await?;
    assert_eq!(after_del.pod_ip.as_deref(), Some("10.244.0.43"));
    assert_eq!(after_del.k8s_node_name.as_deref(), Some("worker-a"));
    let pool = &fixture.pool;
    let nq = pplx_space_sql_locator::sql!("SELECT COUNT(*) FROM nodes WHERE id = $1");
    let q_cnt = sqlx::query_scalar(nq).bind(stale_id.as_uuid());
    let n_cnt: i64 = q_cnt.fetch_one(pool).await?;
    assert_eq!(n_cnt, 0);
    let lcs = "stopping suspending suspended deleting quarantined failed deleted stopped";
    let run_nid = (ActiveExecutionState::Running, Some(node_id));
    let m_lc = ("uid-lc", "10.244.2.10", None);
    for lc in lcs.split_whitespace() {
        let (allows, sbx) = (lc == "stopped", SandboxId::new());
        insert_sandbox(pool, sbx, "creating").await?;
        let g = store
            .ensure_active_execution_claim(sbx)
            .await?
            .row
            .generation;
        let ts = status(sbx).await?.updated_at;
        stored_lifecycle(pool, sbx, lc).await?;
        let out = place_w((sbx, g), (None, ts), m_lc, w_a).await?;
        assert_eq!(out, allows.then_some(run_nid), "lc {lc}");
        let post = status(sbx).await?;
        assert_eq!(post.pod_uid.is_some(), allows);
        assert_eq!(post.current_node_id, allows.then_some(node_id));
    }
    let rec = SandboxId::new();
    insert_sandbox(pool, rec, "started").await?;
    let c1 = insert_creating_claim(pool, rec, 1, "space-sbx-rec-g1", "space").await?;
    c1.unwrap();
    cas_state(pool, rec, 1, "recovering", "creating").await?;
    let p_rec = |uid, ip, c| store.persist_pod_metadata(rec, 1, Some(uid), Some(ip), Some(c));
    let exp_rec = Some(ActiveExecutionState::Recovering);
    for _ in 0..2 {
        assert_eq!(p_rec("rec-uid", "10.244.1.5", &alpha).await?, exp_rec);
    }
    cas_state(pool, rec, 1, "recovery_failed", "recovering").await?;
    assert_eq!(p_rec("late-uid", "10.244.1.9", &beta).await?, None);
    let cq = pplx_space_sql_locator::sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = NULL WHERE sandbox_id = $1"
    );
    let _ = sqlx::query(cq).bind(rec.as_uuid()).execute(pool).await?;
    let recorded = RecordedExecution::Read {
        pod_uid: None,
        route_activation_id: None,
    };
    let id_g1 = ExecutionIdentity {
        pod_name: PodName::parse("space-sbx-rec-g1")?,
        generation: Some(1),
        activation_attempt_id: None,
        recorded,
        pod: ObservedPod::Unobserved,
    };
    let bf_f = store.backfill_missing_pod_uid(rec, &id_g1, "hyd-uid", Some(&beta));
    assert!(bf_f.await?);
    let rec_row = status(rec).await?;
    assert_eq!(
        rec_row.pod_uid.as_ref().map(PodUid::as_str),
        Some("hyd-uid")
    );
    assert_eq!(rec_row.activating_client_id, Some(alpha));
    Ok(())
}

#[tokio::test]
async fn restoring_pod_materialization_requires_matching_lease_and_attempt() -> TestResult {
    use pplx_space_sql_locator::sql;
    let fx = postgres_store().await?;
    let (pl, sid, lc, st) = (
        &fx.pool,
        SandboxId::new(),
        SandboxLifecycle::Restoring,
        &fx.store,
    );
    let su = sid.as_uuid();
    insert_sandbox(pl, sid, "restoring").await?;
    let g = st.ensure_active_execution_claim(sid).await?.row.generation;
    let (tok_a, tok_b) = (Uuid::now_v7(), Uuid::now_v7());
    let (att_a, att_b) = (
        SandboxActivationAttemptId::new(),
        SandboxActivationAttemptId::new(),
    );
    let (own_a, own_b, stale_att, ab) = (
        (Some(tok_a), Some(att_a)),
        (Some(tok_b), Some(att_b)),
        (Some(tok_b), Some(att_a)),
        att_b.as_uuid(),
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $1, restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $2"
    ))
    .bind(tok_b)
    .bind(su)
    .execute(pl)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = $1 WHERE sandbox_id = $2 AND generation = $3"
    ))
    .bind(ab)
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;
    let claim_m = |own| st.claim_active_execution_pod_materialization_owned(sid, g, lc, own);
    let ts_before = st.active_execution_status(sid).await?.unwrap().updated_at;
    for s in [
        own_a,
        stale_att,
        (None, Some(att_a)),
        (Some(tok_a), None),
        (Some(tok_a), Some(att_b)),
    ] {
        assert!(claim_m(s).await?.is_none());
    }
    assert_eq!(
        st.active_execution_status(sid).await?.unwrap().updated_at,
        ts_before
    );
    let claim_ts = claim_m(own_b).await?.unwrap();
    let persist_m = |own, u, ip| {
        st.persist_materialized_pod_metadata_owned(
            sid,
            (g, claim_ts),
            lc,
            own,
            (Some(u), Some(ip), None),
        )
    };
    for s in [(Some(tok_a), Some(att_b)), stale_att] {
        assert!(persist_m(s, "stale-pod", "10.0.0.10").await?.is_none());
    }
    assert!(persist_m(own_b, "owner-pod", "10.0.0.11").await?.is_some());
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started', restore_lease_token = NULL, restore_lease_expires_at = NULL WHERE id = $1"
    ))
    .bind(su)
    .execute(pl)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL, route_activation_id = $1 WHERE sandbox_id = $2 AND generation = $3"
    ))
    .bind(ab)
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;
    assert!(persist_m(own_a, "owner-pod", "10.0.0.11").await?.is_none());
    assert!(persist_m(own_b, "owner-pod", "10.0.0.11").await?.is_some());
    Ok(())
}

#[tokio::test]
async fn assign_activation_attempt_rejects_disarmed_row_before_and_after_lease_expiry() -> TestResult
{
    use pplx_space_sql_locator::sql;
    let fx = postgres_store().await?;
    let (pl, st) = (&fx.pool, &fx.store);
    let sid = SandboxId::new();
    let su = sid.as_uuid();
    insert_sandbox(pl, sid, "creating").await?;
    let g = st.ensure_active_execution_claim(sid).await?.row.generation;
    let owner = SandboxActivationAttemptId::new();
    let contender = SandboxActivationAttemptId::new();

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'running',
                pod_uid = 'uid-disarm',
                pod_ip = '10.0.0.5'::INET,
                route_activation_id = $1,
                activation_attempt_id = $1,
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE sandbox_id = $2 AND generation = $3"
    ))
    .bind(owner.as_uuid())
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;

    assert_eq!(
        pplx_space_sandbox_store::k8s_executions::activation_fence::disarm_attempt_completion(
            pl, sid, g, owner
        )
        .await?,
        1
    );

    // (a) Live lease on disarmed row -> ActivationInFlight.
    {
        let mut tx = st.pool.begin().await?;
        let err = K8sStore::assign_activation_attempt_in(
            &mut tx,
            sid,
            g,
            contender,
            SandboxTransitionTargetState::Started,
            ActivationRoutePublication::PreserveExisting,
            None,
        )
        .await
        .expect_err("live disarmed lease must reject contender");
        assert!(
            matches!(err, SubstrateError::ActivationInFlight { owner_attempt_id, .. } if owner_attempt_id == owner),
            "unexpected error: {err:?}"
        );
        tx.rollback().await?;
    }

    // (b) Expired lease on disarmed row -> still ActivationInFlight.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;
    {
        let mut tx = st.pool.begin().await?;
        let err = K8sStore::assign_activation_attempt_in(
            &mut tx,
            sid,
            g,
            contender,
            SandboxTransitionTargetState::Started,
            ActivationRoutePublication::PreserveExisting,
            None,
        )
        .await
        .expect_err("expired disarmed lease must still reject contender");
        assert!(
            matches!(err, SubstrateError::ActivationInFlight { owner_attempt_id, .. } if owner_attempt_id == owner),
            "unexpected error: {err:?}"
        );
        tx.rollback().await?;
    }

    // Legacy unleased attempt (target_state IS NULL, expires_at IS NULL) -> takeover succeeds.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NULL
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;
    {
        let mut tx = st.pool.begin().await?;
        let assigned = K8sStore::assign_activation_attempt_in(
            &mut tx,
            sid,
            g,
            contender,
            SandboxTransitionTargetState::Started,
            ActivationRoutePublication::PreserveExisting,
            None,
        )
        .await?;
        assert_eq!(assigned, contender);
        tx.rollback().await?;
    }

    // Normal expired attempt (target_state IS NOT NULL, expires_at in past) -> succeeds.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second',
                activation_attempt_target_state = 'started'
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(su)
    .bind(g)
    .execute(pl)
    .await?;
    {
        let mut tx = st.pool.begin().await?;
        let assigned = K8sStore::assign_activation_attempt_in(
            &mut tx,
            sid,
            g,
            contender,
            SandboxTransitionTargetState::Started,
            ActivationRoutePublication::PreserveExisting,
            None,
        )
        .await?;
        assert_eq!(assigned, contender);
        tx.rollback().await?;
    }
    Ok(())
}
