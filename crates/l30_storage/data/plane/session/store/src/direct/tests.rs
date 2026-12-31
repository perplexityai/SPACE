use pplx_space_accounts::UserId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_test_env::TestResult;

use super::*;
use crate::{NewSession, insert_session};

#[tokio::test(flavor = "current_thread")]
async fn only_one_launcher_spends_a_use_and_cleanup_cannot_refund_it() -> TestResult {
    for lost_start in [Some(true), Some(false), None] {
        exercise_claim(lost_start, None, None).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn route_rotation_cannot_free_the_occupied_vm() -> TestResult {
    for outcome in [grants::Evidence::Exited, grants::Evidence::Unknown] {
        exercise_claim(None, Some(outcome), None).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kubernetes_output_follows_the_claimed_pod_until_retirement() -> TestResult {
    exercise_claim(None, None, Some("original-pod")).await
}

async fn exercise_claim(
    lost_start: Option<bool>,
    rotation: Option<grants::Evidence>,
    pod: Option<&str>,
) -> TestResult {
    use grants::{Claim, Evidence, Reservation, claim, pending, report, reserve};
    use sqlx::types::Uuid;
    let fixture = pg_test_db().await?;
    let pool = &fixture.pool;
    let db = pplx_space_postgres_pool::Db::from(pool.clone());
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let actor_id = UserId::from_uuid(SEED_USER_ID);
    let sandbox_id = insert_suspended_sandbox(pool, org_id, actor_id).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    let activation_id = SandboxActivationAttemptId::new();
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started', active_node_id = $2,
            guest_config_generation = 1, guest_config_applied_generation = 1,
            guest_config_service_generation = 'guest', guest_config_apply_state = 'applied'
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    if let Some(uid) = pod {
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active, route_activation_id, pod_uid)
             SELECT $1, 1, 'report', 'space', k8s_node_name, 'running', true, $3, $4 FROM node_k8s WHERE node_id = $2"
        )).bind(sandbox_id).bind(node_id).bind(activation_id).bind(uid).execute(pool).await?;
    } else {
        sqlx::query(sql!(
            "INSERT INTO sandbox_direct_route_identities (sandbox_id, route_generation,
          current_node_id, substrate_kind, execution_generation, activation_attempt_id)
         VALUES ($1, 1, $2, 'space', 1, $3)"
        ))
        .bind(sandbox_id)
        .bind(node_id)
        .bind(activation_id)
        .execute(pool)
        .await?;
    }
    let now = OffsetDateTime::now_utc();
    let grant = Reservation {
        org_id,
        actor_id,
        sandbox_id,
        node_id,
        activation_id,
        revision: 1,
        execution_generation: ExecutionGeneration::new(1)?,
        daemon_id: "guest".into(),
        request_id: Uuid::now_v7(),
        operation_id: Uuid::now_v7(),
        launch_digest: [7; 32],
        specification: grants::LaunchSpec {
            name: "report".into(),
            executable: "/bin/report".into(),
            pod_uid: pod.map(str::to_owned),
            allow_vm_fence: true,
            issued_at: 1,
            withdrawal_margin_ms: 40_000,
        },
        start_by: now + time::Duration::seconds(30),
        recover_by: now + time::Duration::minutes(1),
        expires_at: now + time::Duration::minutes(2),
    };
    let session = "dps_report";
    let dispatch_id = Uuid::now_v7();
    let mut tx = db.begin().await?;
    insert_session(
        &mut tx,
        &crate::tests::new_session(
            session,
            sandbox_id,
            &["process:connect".into()],
            &serde_json::json!({"operation_id": grant.operation_id.to_string(), "dispatch_id": dispatch_id.to_string()}),
        ),
    )
    .await?;
    assert!(reserve(&mut tx, session, &grant).await?);
    tx.commit().await?;
    let next = Reservation {
        request_id: Uuid::now_v7(),
        operation_id: Uuid::now_v7(),
        ..grant.clone()
    };
    let second_dispatch = Uuid::now_v7();
    let mut tx = db.begin().await?;
    insert_session(
        &mut tx,
        &crate::tests::new_session(
            "dps_next",
            sandbox_id,
            &["process:connect".into()],
            &serde_json::json!({"operation_id":next.operation_id.to_string(), "dispatch_id":second_dispatch.to_string()}),
        ),
    )
    .await?;
    assert!(!reserve(&mut tx, "dps_next", &next).await?);
    tx.commit().await?;
    // No worker has polled. A new reservation may reclaim this slot only
    // past recovery, and a rollback must restore the original reservation.
    let mut tx = db.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandbox_policy_grants SET start_by = now() - interval '2 seconds',
        recover_by = now() - interval '1 second' WHERE operation_id = $1"
    ))
    .bind(grant.operation_id)
    .execute((&mut tx).into_sqlx())
    .await?;
    assert!(reserve(&mut tx, "dps_next", &next).await?);
    tx.rollback().await?;
    assert_eq!(
        crate::bind_session_process(pool, session, None, "other", true).await?,
        None
    );
    let attempt = || Claim {
        session_id: session,
        actor_id,
        operation_id: grant.operation_id,
        node_id,
        node_execution_id: Uuid::now_v7(),
        dispatch_id,
        launch_digest: &grant.launch_digest,
    };
    let mut stale = attempt();
    stale.launch_digest = &[1; 32];
    assert!(claim(&db, &stale).await?.is_none());
    let set_pod = |uid: &'static str, state: &'static str| {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = $2, state = $3 WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .bind(uid)
        .bind(state)
        .execute(pool)
    };
    if pod.is_some() {
        set_pod("replacement", "running").await?;
        assert!(claim(&db, &attempt()).await?.is_none());
        set_pod("original-pod", "recovering").await?;
        assert!(claim(&db, &attempt()).await?.is_none());
        set_pod("original-pod", "running").await?;
    }
    let a = attempt();
    let b = attempt();
    assert_ne!(a.node_execution_id, b.node_execution_id);
    let (first, second) = tokio::try_join!(claim(&db, &a), claim(&db, &b))?;
    assert_ne!(first.is_some(), second.is_some());
    let winner = if first.is_some() { a } else { b };
    assert_eq!(
        first.or(second).unwrap().node_execution_id,
        winner.node_execution_id
    );
    let confirmed = crate::bind_session_process(pool, session, None, session, true)
        .await?
        .unwrap();
    assert!(!confirmed.newly_bound);
    assert!(claim(&db, &winner).await?.is_none());
    let recovered = pending(pool, node_id, None).await?;
    assert_eq!(
        recovered[0].node_execution_id,
        Some(winner.node_execution_id)
    );
    assert_ne!(
        recovered[0].activation_id.as_uuid(),
        winner.node_execution_id
    );
    let dispatch = winner.dispatch_id;
    if let Some(outcome) = rotation {
        let expire = |op| {
            sqlx::query(sql!(
                "UPDATE sandbox_policy_grants SET start_by = now() - interval '2 seconds',
             recover_by = now() - interval '1 second' WHERE operation_id = $1"
            ))
            .bind(op)
            .execute(pool)
        };
        if matches!(outcome, Evidence::Unknown) {
            expire(grant.operation_id).await?;
        }
        assert!(report(&db, node_id, grant.operation_id, Some(dispatch), outcome).await?);
        let mut replacement = next;
        replacement.activation_id = SandboxActivationAttemptId::new();
        for generation in [1_i64, 2] {
            replacement.execution_generation = ExecutionGeneration::new(generation)?;
            let mut tx = db.begin().await?;
            sqlx::query(sql!(
                "UPDATE sandbox_direct_route_identities SET route_generation = route_generation + 1,
                 activation_attempt_id = $2, execution_generation = $3 WHERE sandbox_id = $1"
            ))
            .bind(sandbox_id)
            .bind(replacement.activation_id)
            .bind(generation)
            .execute((&mut tx).into_sqlx())
            .await?;
            assert_eq!(
                reserve(&mut tx, "dps_next", &replacement).await?,
                generation == 2
            );
            tx.commit().await?;
        }
        let mut second = Claim {
            session_id: "dps_next",
            operation_id: replacement.operation_id,
            dispatch_id: second_dispatch,
            ..winner
        };
        assert!(claim(&db, &second).await?.is_none());
        assert_eq!(pending(pool, node_id, None).await?.len(), 1);
        if matches!(outcome, Evidence::Unknown) {
            let unused = || report(&db, node_id, second.operation_id, None, Evidence::Unused);
            assert!(!unused().await?);
            expire(second.operation_id).await?;
            assert!(
                pending(pool, node_id, None)
                    .await?
                    .iter()
                    .any(|row| row.operation_id == second.operation_id
                        && row.node_execution_id.is_none())
            );
            assert!(unused().await?);
            assert_eq!(pending(pool, node_id, None).await?.len(), 1);
            return Ok(());
        }
        second.node_execution_id = Uuid::now_v7();
        assert!(claim(&db, &second).await?.is_some());
        return Ok(());
    }
    let observe = |event| report(&db, node_id, grant.operation_id, Some(dispatch), event);
    if lost_start == Some(false) {
        assert!(observe(Evidence::Started).await?);
        assert!(observe(Evidence::RuntimeStopped).await?);
    }
    let mut tx = db.begin().await?;
    crate::revoke_live_session(&mut tx, org_id, sandbox_id, session, "stop", true)
        .await?
        .unwrap();
    tx.commit().await?;
    crate::tests::expire(pool, session).await?;
    assert_eq!(crate::delete_ended_sessions(pool, 0, 1).await?, 1);
    assert!(!report(&db, node_id, grant.operation_id, None, Evidence::Unused).await?);
    if let Some(lost) = lost_start {
        let last = if lost {
            Evidence::TreeDrained
        } else {
            Evidence::RuntimeStopped
        };
        assert!(observe(Evidence::AdmissionClosed).await?);
        assert_eq!(pending(pool, node_id, None).await?.len(), usize::from(lost));
        assert!(observe(last).await?);
        assert!(pending(pool, node_id, None).await?.is_empty());
        let saved = grants::inspect(pool, node_id, grant.operation_id)
            .await?
            .unwrap();
        assert!(saved.withdrawn_at.is_some());
        assert!(saved.revoked_at.is_some());
        assert_eq!(saved.started_at.is_some(), !lost);
        assert_eq!(saved.outcome.as_deref(), Some("unknown"));
        assert!(observe(Evidence::Exited).await?);
        assert!(observe(last).await?);
        let late = grants::inspect(pool, node_id, grant.operation_id)
            .await?
            .unwrap();
        assert_eq!(late.outcome.as_deref(), Some("exited"));
        assert_eq!(late.withdrawn_at, saved.withdrawn_at);
        return Ok(());
    }
    assert!(!observe(Evidence::Unknown).await?);
    assert!(!observe(Evidence::ReceiptReclaimed).await?);
    assert!(observe(Evidence::Started).await?);
    sqlx::query(sql!(
        "UPDATE sandbox_policy_grants SET start_by = now() - interval '2 seconds',
        recover_by = now() - interval '1 second' WHERE operation_id = $1"
    ))
    .bind(grant.operation_id)
    .execute(pool)
    .await?;
    assert!(!observe(Evidence::Unknown).await?);
    assert!(observe(Evidence::AdmissionClosed).await?);
    let work = pending(pool, node_id, None).await?;
    assert_eq!(work.len(), 1);
    assert!(work[0].revoked_at.is_some() && work[0].started_at.is_some());
    let key = (true, work[0].recover_by, work[0].operation_id);
    assert!(pending(pool, node_id, Some(key)).await?.is_empty());
    assert!(pending(pool, NodeId::new(), None).await?.is_empty());
    assert!(observe(Evidence::Exited).await?);
    let mut tx = db.begin().await?;
    assert!(!reserve(&mut tx, "dps_next", &next).await?);
    tx.rollback().await?;
    assert!(observe(Evidence::RuntimeStopped).await?);
    let saved = grants::inspect(pool, node_id, grant.operation_id)
        .await?
        .unwrap();
    assert_eq!(saved.runtime_proof.as_deref(), Some("stopped"));
    assert_eq!(saved.outcome.as_deref(), Some("exited"));
    let read = |actor, op, epoch| {
        grants::retained(pool, actor, org_id, sandbox_id, session, op, (0, epoch))
    };
    let receipt = read(actor_id, grant.operation_id, 0).await?.unwrap();
    assert!(receipt.withdrawn && receipt.started && receipt.output_dispatch.is_none());
    assert!(read(UserId::new(), grant.operation_id, 0).await?.is_none());
    assert!(read(actor_id, Uuid::now_v7(), 0).await?.is_none());
    assert!(pending(pool, node_id, None).await?.is_empty());
    let mut tx = db.begin().await?;
    assert!(reserve(&mut tx, "dps_next", &next).await?);
    tx.commit().await?;
    assert!(observe(Evidence::RuntimeStopped).await?);
    assert!(!report(&db, node_id, next.operation_id, None, Evidence::Unused).await?);
    assert!(claim(&db, &winner).await?.is_none());
    let second = Claim {
        session_id: "dps_next",
        operation_id: next.operation_id,
        dispatch_id: second_dispatch,
        node_execution_id: winner.node_execution_id,
        ..attempt()
    };
    assert!(claim(&db, &second).await?.is_some());
    let observe = |event| {
        report(
            &db,
            node_id,
            next.operation_id,
            Some(second_dispatch),
            event,
        )
    };
    assert!(!observe(Evidence::TreeDrained).await?);
    if pod.is_some() {
        assert!(crate::close_exited_process_session(pool, "dps_next", None, "dps_next").await?);
        assert!(pending(pool, node_id, None).await?[0].revoked_at.is_none());
    } else {
        assert!(observe(Evidence::AdmissionClosed).await?);
        assert!(observe(Evidence::TreeDrained).await?);
        let work = pending(pool, node_id, None).await?;
        assert_eq!(work.len(), 1);
        assert!(work[0].withdrawn_at.is_some());
        assert_eq!(work[0].outcome.as_deref(), Some("unknown"));
    }
    assert!(observe(Evidence::Exited).await?);
    assert!(observe(Evidence::Exited).await?);
    let work = pending(pool, node_id, None).await?;
    assert_eq!(work.len(), usize::from(pod.is_some()));
    assert!(observe(Evidence::AdmissionClosed).await?);
    assert!(observe(Evidence::TreeDrained).await?);
    assert!(pending(pool, node_id, None).await?.is_empty());
    assert!(!crate::close_exited_process_session(pool, "dps_next", None, "dps_next").await?);
    let closed = live_session_route(pool, "dps_next", None).await?.unwrap();
    assert!(closed.guarded && closed.backend_process_id.as_deref() == Some("dps_next"));
    assert!(grants::subject(pool, "dps_next").await?.is_none());
    assert!(
        !crate::refresh_live_attach_token(
            pool,
            "dps_next",
            "replacement",
            grant.expires_at,
            grant.start_by,
            Some(actor_id)
        )
        .await?
    );
    let output = |epoch| {
        grants::retained(
            pool,
            actor_id,
            org_id,
            sandbox_id,
            "dps_next",
            next.operation_id,
            (epoch, 0),
        )
    };
    for collect in [false, true] {
        if collect {
            if pod.is_none() {
                // Earlier writers revoke the session without updating the grant.
                sqlx::query(sql!(
                    "UPDATE data_plane_sessions SET state = 'revoked',
                    revocation_status = 'revoked', revocation_epoch = revocation_epoch + 1
                    WHERE session_id = 'dps_next'"
                ))
                .execute(pool)
                .await?;
                crate::advance_org_revocation_epoch(pool, org_id).await?;
            }
            crate::tests::expire(pool, "dps_next").await?;
            assert_eq!(crate::delete_ended_sessions(pool, 0, 1).await?, 1);
            if pod.is_none() {
                assert!(
                    grants::retained(
                        pool,
                        actor_id,
                        org_id,
                        sandbox_id,
                        "dps_next",
                        next.operation_id,
                        (0, 1)
                    )
                    .await?
                    .unwrap()
                    .output_dispatch
                    .is_none()
                );
                break;
            }
        }
        assert_eq!(
            output(0).await?.unwrap().output_dispatch,
            Some(second_dispatch)
        );
        assert!(output(1).await?.unwrap().output_dispatch.is_none());
        assert!(grants::subject(pool, "dps_next").await?.is_none());
    }
    if pod.is_some() {
        set_pod("original-pod", "recovering").await?;
        assert!(output(0).await?.unwrap().output_dispatch.is_none());
        set_pod("replacement", "running").await?;
        assert!(output(0).await?.unwrap().output_dispatch.is_none());
        assert!(pending(pool, node_id, None).await?.is_empty());
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = false WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active, route_activation_id, pod_uid)
             SELECT sandbox_id, 2, 'replacement', pod_namespace, k8s_node_name, 'running', true, route_activation_id, 'new-pod'
             FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
        )).bind(sandbox_id).execute(pool).await?;
        let historical = output(0).await?.unwrap();
        assert!(historical.withdrawn && historical.output_dispatch.is_none());
        assert_eq!(historical.outcome.as_deref(), Some("exited"));
    }
    crate::advance_org_revocation_epoch(pool, org_id).await?;
    assert!(output(0).await?.is_none());
    sqlx::query(sql!(
        "DELETE FROM sandbox_direct_route_identities WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    assert_eq!(pending(pool, node_id, None).await?.len(), 2);
    for _ in 0..2 {
        assert!(observe(Evidence::ReceiptReclaimed).await?);
    }
    assert_eq!(pending(pool, node_id, None).await?.len(), 1);
    Ok(())
}

async fn insert(
    pool: &sqlx::PgPool,
    session_id: &str,
    sandbox_id: SandboxId,
) -> Result<(), sqlx::Error> {
    let now = OffsetDateTime::now_utc();
    let scopes = vec!["terminal:connect".to_string()];
    let adapter_state = serde_json::json!({"rows": 24});
    insert_session(
        pool,
        &NewSession {
            session_id,
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: Some(UserId::from_uuid(SEED_USER_ID)),
            sandbox_id,
            kind: "terminal",
            state: "pending",
            scopes: &scopes,
            token_hash: "token-hash",
            token_expires_at: now + time::Duration::minutes(5),
            attach_deadline_at: now + time::Duration::minutes(1),
            target_port: None,
            target_protocol: None,
            target_path: None,
            adapter_state: &adapter_state,
            expires_at: now + time::Duration::hours(24),
        },
    )
    .await?;
    Ok(())
}

async fn route(pool: &sqlx::PgPool, session_id: &str) -> Result<SessionRoute, sqlx::Error> {
    Ok(live_session_route(pool, session_id, None)
        .await?
        .expect("live session route"))
}

/// Runs [`repoint_session_route`] in a transaction of its own and commits it.
async fn repoint(
    pool: &sqlx::PgPool,
    session_id: &str,
    current_node_id: NodeId,
    backend_endpoint: &str,
    backend_transport: &str,
) -> TestResult<Option<SessionRoute>> {
    let mut tx = pool.begin().await?;
    let route = repoint_session_route(
        &mut *tx,
        session_id,
        current_node_id,
        backend_endpoint,
        backend_transport,
    )
    .await?;
    tx.commit().await?;
    Ok(route)
}

/// Catches the route read returning another session's values, or reading an
/// expired session or one whose protocol session id does not match.
#[tokio::test(flavor = "current_thread")]
async fn a_live_session_route_reads_its_session_and_sandbox() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let sandbox_id =
        insert_suspended_sandbox(&db.pool, org_id, UserId::from_uuid(SEED_USER_ID)).await?;
    insert(&db.pool, "dps_route", sandbox_id).await?;
    insert(&db.pool, "dps_expired", sandbox_id).await?;
    sqlx::query(sql!(
        "UPDATE data_plane_sessions
         SET expires_at = NOW() - INTERVAL '1 minute'
         WHERE session_id = $1"
    ))
    .bind("dps_expired")
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE data_plane_sessions
         SET protocol_session_id = $2
         WHERE session_id = $1"
    ))
    .bind("dps_route")
    .bind("proto_route")
    .execute(&db.pool)
    .await?;

    let read = route(&db.pool, "dps_route").await?;
    assert_eq!(read.session_id, "dps_route");
    assert_eq!(read.protocol_session_id.as_deref(), Some("proto_route"));
    assert_eq!(read.org_id, org_id);
    assert_eq!(read.sandbox_id, sandbox_id);
    assert_eq!(read.kind, "terminal");
    assert_eq!(read.scopes, ["terminal:connect"]);
    assert_eq!(read.token_hash.as_deref(), Some("token-hash"));
    assert_eq!(read.revocation_status, "active");
    assert_eq!(read.org_revocation_epoch, 0);
    assert_eq!(read.sandbox_lifecycle, SandboxLifecycle::Suspended);
    assert_eq!(read.current_node_id, None);
    assert_eq!(read.sandbox_active_node_id, None);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&read.adapter_state_json)?,
        serde_json::json!({"rows": 24})
    );

    assert!(
        live_session_route(&db.pool, "dps_expired", None)
            .await?
            .is_none()
    );
    assert!(
        live_session_route(&db.pool, "dps_route", Some("proto_route"))
            .await?
            .is_some()
    );
    assert!(
        live_session_route(&db.pool, "dps_route", Some("other-protocol"))
            .await?
            .is_none()
    );
    Ok(())
}

/// Catches a repoint that leaves the route where it was, advances the route
/// generation when nothing changed, or misses one that did. The losing case:
/// repointing a session that is gone matches no row and changes no other
/// session's route.
#[tokio::test(flavor = "current_thread")]
async fn a_repoint_advances_the_route_generation_only_on_change() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let sandbox_id =
        insert_suspended_sandbox(&db.pool, org_id, UserId::from_uuid(SEED_USER_ID)).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert(&db.pool, "dps_route", sandbox_id).await?;
    let first = route(&db.pool, "dps_route").await?;

    let moved = repoint(&db.pool, "dps_route", node_id, "10.0.0.45:50051", "grpc")
        .await?
        .expect("a live session repoints");
    assert_eq!(moved.current_node_id, Some(node_id));
    assert_eq!(moved.backend_endpoint.as_deref(), Some("10.0.0.45:50051"));
    assert_eq!(moved.backend_transport.as_deref(), Some("grpc"));
    assert_ne!(moved.route_generation, first.route_generation);

    let same = repoint(&db.pool, "dps_route", node_id, "10.0.0.45:50051", "grpc")
        .await?
        .expect("a live session repoints");
    assert_eq!(same.route_generation, moved.route_generation);

    let changed = repoint(&db.pool, "dps_route", node_id, "10.0.0.45:50052", "grpc")
        .await?
        .expect("a live session repoints");
    assert_eq!(changed.backend_endpoint.as_deref(), Some("10.0.0.45:50052"));
    assert_ne!(changed.route_generation, moved.route_generation);

    assert!(
        repoint(&db.pool, "dps_missing", node_id, "10.0.0.46:50051", "grpc")
            .await?
            .is_none()
    );
    let after = route(&db.pool, "dps_route").await?;
    assert_eq!(
        (
            after.route_generation,
            after.current_node_id,
            after.backend_endpoint
        ),
        (
            changed.route_generation,
            changed.current_node_id,
            changed.backend_endpoint
        )
    );
    Ok(())
}
