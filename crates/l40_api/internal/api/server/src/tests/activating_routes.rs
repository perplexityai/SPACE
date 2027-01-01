//! A data-plane session route to a sandbox that still has a node but is at
//! rest is held while a start, resume, restore or wake is about to bring it
//! back: the node would refuse the attach as final first.

use super::*;

use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
use pplx_space_public_operation_store::operations::{
    NewOperation, claim_created, complete_claimed, insert,
};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};

async fn resolve(fixture: &ClusterFixture, session_id: &str) -> Result<(), Status> {
    fixture
        .service
        .resolve_data_plane_session_route(data_plane_request(ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.to_owned(),
            protocol_session_id: None,
            token_sha256: None,
            required_scope: None,
            requested_transport: None,
        }))
        .await
        .map(|_| ())
}

/// Queue a `kind` operation on `sandbox_id`, as the API records one, and
/// carry it to `state`: the API's inline claim for `running`, then its
/// completion for `succeeded`.
async fn record_operation(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    kind: OperationKind,
    state: &str,
) -> TestResult {
    let operation_id = OperationId::new();
    let target_id = pplx_space_public_api::PublicSandboxId::from(sandbox_id).to_string();
    insert(
        pool,
        NewOperation {
            operation_id,
            org_id: OrgId::from_uuid(SEEDED_ORG_ID),
            actor_user_id: None,
            api_product: "native",
            kind,
            target_type: Some(&OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: serde_json::json!({}),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    let claim_token = "activating-routes-claim";
    match state {
        "queued" => {}
        "running" => {
            claim_created(&mut *pool.acquire().await?, operation_id, claim_token).await?;
        }
        "succeeded" => {
            claim_created(&mut *pool.acquire().await?, operation_id, claim_token).await?;
            complete_claimed(
                pool,
                operation_id,
                claim_token,
                "done",
                serde_json::json!({}),
            )
            .await?
            .then_some(())
            .ok_or("the completion lost its claim")?;
        }
        other => return Err(format!("no path to an operation {other}").into()),
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_placed_route_waits_for_an_activation_queued_for_its_sandbox() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    let node_id = NodeId::new();
    insert_data_plane_worker_node(&pool, node_id, "10.0.0.48").await?;
    use OperationKind::{ResumeSandbox, StartSandbox, SuspendSandbox, WakeSandbox};
    // The API's stamp after a stop or a pause of the started sandbox.
    let (stopped, paused) = (Some(ActionStamp::Stop), Some(ActionStamp::Pause));
    for (stamp, operation, held) in [
        // A stopped sandbox keeps its node; a client that follows the
        // `:start` hint and attaches before the start is claimed waits.
        (stopped, Some((StartSandbox, "queued")), true),
        (stopped, Some((StartSandbox, "running")), true),
        (paused, Some((ResumeSandbox, "queued")), true),
        (paused, Some((WakeSandbox, "queued")), true),
        // Nothing coming: routed, for the node to answer.
        (stopped, None, false),
        (stopped, Some((StartSandbox, "succeeded")), false),
        (paused, Some((SuspendSandbox, "queued")), false),
        // Running: routed whatever is queued.
        (None, Some((WakeSandbox, "queued")), false),
    ] {
        let sandbox_id = SandboxId::new();
        let session_id = format!("term_{}", Uuid::now_v7());
        insert_data_plane_active_sandbox(&pool, sandbox_id, node_id).await?;
        insert_active_execution(&pool, sandbox_id, "10.80.0.48", 2).await?;
        insert_data_plane_session(&pool, &session_id, sandbox_id).await?;
        if let Some(stamp) = stamp {
            stamp_action_lifecycle(&pool, sandbox_id, stamp)
                .await?
                .then_some(())
                .ok_or("the stamp was refused")?;
        }
        let lifecycle = stamp.map_or("started", |stamp| stamp.lifecycle().as_str());
        if let Some((kind, state)) = operation {
            record_operation(&pool, sandbox_id, kind, state).await?;
        }

        let resolved = resolve(&fixture, &session_id).await;
        let case = format!("{lifecycle} with {operation:?}");
        if held {
            let error = resolved.expect_err(&case);
            assert_eq!(error.code(), Code::FailedPrecondition, "{case}: {error:?}");
            // Retryable, not the at-rest mark: the sandbox is on its way.
            assert_eq!(
                pplx_space_sandbox_grpc::session_route_at_rest(&error),
                None,
                "{case}"
            );
        } else {
            resolved.map_err(|error| format!("{case}: {error:?}"))?;
        }
    }
    Ok(())
}
