//! A session route to a `started` sandbox left with no node asks the
//! activation owner for started recovery within the RPC's own deadline, so
//! the caller gets the retryable unplaced refusal even from an owner that
//! spends its whole budget, never the RPC's deadline.

use super::*;

/// An activation owner that spends a little more than the budget it is given
/// before it gives up, as an RPC to the lifecycle controller that returns
/// just after its deadline does.
struct OverrunningActivation(std::sync::atomic::AtomicUsize);

#[tonic::async_trait]
impl crate::ingress_activation::IngressActivation for OverrunningActivation {
    async fn prepare(&self, _: SandboxId, budget: std::time::Duration) -> Result<(), Status> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(budget + std::time::Duration::from_millis(20)).await;
        Err(Status::deadline_exceeded(
            "synthetic started recovery out of time",
        ))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_started_recovery_that_uses_its_whole_budget_leaves_the_route_retryable() -> TestResult {
    let Some(mut fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    let owner = std::sync::Arc::new(OverrunningActivation(std::sync::atomic::AtomicUsize::new(
        0,
    )));
    fixture.service.ingress_activation = Some(owner.clone());
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let session_id = format!("term_{}", Uuid::now_v7());
    insert_data_plane_worker_node(&pool, node_id, "10.0.0.45").await?;
    insert_data_plane_active_sandbox(&pool, sandbox_id, node_id).await?;
    insert_active_execution(&pool, sandbox_id, "10.80.0.45", 45).await?;
    insert_data_plane_session(&pool, &session_id, sandbox_id).await?;
    // A suspend's pod teardown that left the row `started`, an hour ago.
    pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(
        &mut *pool.acquire().await?,
        sandbox_id,
    )
    .await?
    .then_some(())
    .ok_or("the sandbox unplaces")?;
    pplx_space_sandbox_test_fixtures::aged::placement_changed_ago(
        &pool,
        sandbox_id,
        std::time::Duration::from_secs(3600),
    )
    .await?;

    let mut request = data_plane_request(ResolveDataPlaneSessionRouteRequest {
        session_id,
        protocol_session_id: None,
        token_sha256: None,
        required_scope: None,
        requested_transport: None,
    });
    request.metadata_mut().insert("grpc-timeout", "2S".parse()?);
    let error = fixture
        .service
        .resolve_data_plane_session_route(request)
        .await
        .expect_err("a sandbox with no node must not be routed to");

    assert_eq!(owner.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
    assert_eq!(
        pplx_space_sandbox_grpc::session_route_not_ready(&error),
        pplx_space_sandbox_grpc::SessionRouteNotReady {
            sandbox_id: Some(sandbox_id),
            reason: Some(pplx_space_sandbox_grpc::SessionRouteNotReadyReason::Unplaced),
        },
    );
    Ok(())
}
