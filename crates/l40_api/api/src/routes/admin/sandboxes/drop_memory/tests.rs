//! The `:drop-memory` route against Postgres: the switch, the request's
//! shape, eligibility and the enqueued operation. The drop itself is
//! `controllers::sandbox::memory_drop`'s and the executor's.

use std::str::FromStr;

use axum::http::{Method, StatusCode};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api::{OperationId, PublicSandboxId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use serde_json::json;
use uuid::Uuid;

use crate::routes::admin::test_fixtures::{
    AdminRouterHarness, TestResult, admin_router_harness, admin_router_harness_with,
};

async fn enabled_harness() -> TestResult<Option<AdminRouterHarness>> {
    admin_router_harness_with(|state| state.memory_drop_enabled = true).await
}

/// A sandbox the drop accepts: Kubernetes, suspended and unplaced, pinned to a
/// durable full suspend snapshot.
async fn droppable_sandbox(
    pool: &sqlx::PgPool,
    org_id: OrgId,
    user_id: UserId,
) -> TestResult<PublicSandboxId> {
    let id = Uuid::now_v7();
    let artifact_id = Uuid::now_v7();
    // Its last run's node, `worker-gone`, has no `node_k8s` mapping: gone.
    crate::test_support::seed_suspended_off_a_gone_node(
        pool,
        SandboxId::from_uuid(id),
        user_id,
        org_id,
        LocalArtifactId::from_uuid(artifact_id),
    )
    .await?;
    let snapshot_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id, vcpu, memory_mib)
         VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '1 hour', $3, 'full',
                 'suspend', $4, 2, 512)"
    ))
    .bind(snapshot_id)
    .bind(id)
    .bind(artifact_id)
    .bind(org_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(snapshot_id)
    .bind(format!(
        "s3://test-bucket/suspend_snapshots/00/{id}/{snapshot_id}?region=us-east-1"
    ))
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(PublicSandboxId::from_uuid(id))
}

fn path(sandbox: PublicSandboxId) -> String {
    format!("/sandboxes/{sandbox}:drop-memory")
}

#[tokio::test]
async fn the_switch_off_refuses_with_a_503() -> TestResult {
    let Some(harness) = admin_router_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    let (status, body) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &[("idempotency-key", "drop-1")],
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let events = harness.audit_events(&path(sandbox)).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["status_code"], 503);
    assert_eq!(events[0]["target_id"], sandbox.to_string());
    Ok(())
}

#[tokio::test]
async fn only_operators_drop_memory() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    harness
        .assert_refused_to_non_operators(
            Method::POST,
            &path(sandbox),
            Some(json!({"reason": "node retired"})),
        )
        .await;
    Ok(())
}

#[tokio::test]
async fn a_drop_needs_a_reason_and_an_idempotency_key() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    let key = [("idempotency-key", "drop-1")];
    for body in [
        None,
        Some(json!({})),
        Some(json!({"reason": "  "})),
        Some(json!({"reason": "why", "extra": true})),
    ] {
        let (status, error) = harness
            .as_operator(Method::POST, &path(sandbox), &key, body.clone())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}: {error}");
    }
    let (status, error) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &[],
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    let missing = PublicSandboxId::from_uuid(Uuid::now_v7());
    let (status, _) = harness
        .as_operator(
            Method::POST,
            &path(missing),
            &key,
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

/// A sandbox another drop holds sealed is refused with a retryable 503, not
/// a 409: the refusal ends when that drop commits or its seal lapses.
#[tokio::test]
async fn a_sealed_sandbox_is_refused_as_retryable() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    // Another drop's seal, which keeps the row `suspended`, so the trigger
    // keeps the lease.
    pplx_space_sandbox_store::memory_drop::seal(
        &mut *harness.db.pool.acquire().await?,
        SandboxId::from_uuid(sandbox.as_uuid()),
        Uuid::now_v7(),
        std::time::Duration::from_secs(60),
    )
    .await?
    .ok_or("the other drop seals the row")?;
    let (status, error) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &[("idempotency-key", "drop-1")],
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert!(
        error["error"]
            .as_str()
            .is_some_and(|message| message.contains("memory_drop_in_progress")),
        "{error}"
    );
    assert_eq!(error["retryable"], true, "{error}");
    let operations: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM public_operations WHERE target_id = $1"
    ))
    .bind(sandbox.to_string())
    .fetch_one(&harness.db.pool)
    .await?;
    assert_eq!(operations, 0);
    Ok(())
}

#[tokio::test]
async fn an_ineligible_sandbox_is_refused_with_the_reason() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    // A wake restored it: the user restore claim, then the wake's
    // completion CAS (`wake::complete_wake`), which leaves it `started` and
    // `on_node`.
    let sandbox_id = SandboxId::from_uuid(sandbox.as_uuid());
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &harness.db.pool,
        sandbox_id,
        60,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?
    .ok_or("the wake claims the row")?;
    if !pplx_space_sandbox_store::wake::complete_wake(&harness.db.pool, sandbox_id, true).await? {
        return Err("the wake completes".into());
    }
    let (status, error) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &[("idempotency-key", "drop-1")],
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
    assert!(
        error["error"]
            .as_str()
            .is_some_and(|message| message.ends_with("not_suspended")),
        "{error}"
    );
    assert_eq!(error["retryable"], false, "{error}");
    let operations: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM public_operations WHERE target_id = $1"
    ))
    .bind(sandbox.to_string())
    .fetch_one(&harness.db.pool)
    .await?;
    assert_eq!(operations, 0);
    Ok(())
}

/// An eligible drop enqueues one `drop_sandbox_memory` operation under the
/// sandbox's organization, carrying the reason; a replay returns it, and the
/// same key with another reason is a conflict.
#[tokio::test]
async fn an_eligible_drop_enqueues_one_operation() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    let key = [("idempotency-key", "drop-1")];
    let body = json!({"reason": "node retired"});
    let (status, accepted) = harness
        .as_operator(Method::POST, &path(sandbox), &key, Some(body.clone()))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    assert_eq!(accepted["sandbox_id"], sandbox.to_string());
    let operation_id = accepted["operation_id"].clone();

    let rows: Vec<(Uuid, String, Uuid, serde_json::Value)> = sqlx::query_as(sql!(
        "SELECT operation_id, kind, org_id, payload_json
           FROM public_operations WHERE target_id = $1"
    ))
    .bind(sandbox.to_string())
    .fetch_all(&harness.db.pool)
    .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let (id, kind, org_id, payload) = &rows[0];
    let accepted_id = operation_id.as_str().expect("operation id");
    assert_eq!(*id, OperationId::from_str(accepted_id)?.as_uuid());
    assert_eq!(kind, "drop_sandbox_memory");
    assert_eq!(*org_id, harness.tenant_org.as_uuid());
    assert_eq!(
        *payload,
        json!({"sandbox_id": sandbox.to_string(), "reason": "node retired"})
    );

    let (status, replay) = harness
        .as_operator(Method::POST, &path(sandbox), &key, Some(body))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], operation_id);
    let (status, conflict) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &key,
            Some(json!({"reason": "another reason"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    let events = harness.audit_events(&path(sandbox)).await;
    let statuses: Vec<_> = events
        .iter()
        .map(|event| event["status_code"].clone())
        .collect();
    assert_eq!(statuses, vec![json!(409), json!(202), json!(202)]);

    // A sandbox whose execution node still has a live `node_k8s` mapping is
    // also accepted: restore names the pinned artifact, so a node-held full
    // copy can't satisfy a restore after the pin moves to the disk artifact.
    let live_sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    let live_node = pplx_space_accounts::NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '10.0.0.51'::INET, 'worker', $2, 'ready')"
    ))
    .bind(live_node)
    .bind(pplx_space_node_model::SubstrateKind::Kubernetes)
    .execute(&harness.db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, 'worker-gone')"
    ))
    .bind(live_node)
    .execute(&harness.db.pool)
    .await?;
    let (status, accepted_live) = harness
        .as_operator(
            Method::POST,
            &path(live_sandbox),
            &[("idempotency-key", "drop-live-1")],
            Some(json!({"reason": "drop memory on live node"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted_live}");
    Ok(())
}

/// A sandbox already dropped isn't refused: the operation finds it done, so
/// a retry under a new key answers as the first request did.
#[tokio::test]
async fn an_already_dropped_sandbox_is_accepted() -> TestResult {
    let Some(harness) = enabled_harness().await? else {
        return Ok(());
    };
    let sandbox =
        droppable_sandbox(&harness.db.pool, harness.tenant_org, harness.tenant_admin).await?;
    // The first drop's seal and commit, which repin it to its `disk` `stop`
    // artifact.
    let sandbox_id = SandboxId::from_uuid(sandbox.as_uuid());
    let token = Uuid::now_v7();
    let candidate = pplx_space_sandbox_store::memory_drop::seal(
        &mut *harness.db.pool.acquire().await?,
        sandbox_id,
        token,
        std::time::Duration::from_secs(60),
    )
    .await?
    .ok_or("the first drop seals the row")?;
    if !pplx_space_sandbox_store::memory_drop::commit(
        &harness.db.pool,
        sandbox_id,
        token,
        &candidate,
        LocalArtifactId::new(),
    )
    .await?
    {
        return Err("the first drop commits".into());
    }
    let (status, accepted) = harness
        .as_operator(
            Method::POST,
            &path(sandbox),
            &[("idempotency-key", "drop-2")],
            Some(json!({"reason": "node retired"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    Ok(())
}
