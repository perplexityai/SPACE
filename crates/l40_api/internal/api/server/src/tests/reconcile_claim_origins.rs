use pplx_space_cluster_trigger_queue::{QueuedRefConflict, queue_node_reconcile_refs};

use super::*;

/// Queue a network-policy ref for each of `elements` on `node_id` in one
/// enqueue, under a span whose remote parent is `traceparent` when given.
/// Returns the trace context the enqueue ran under, which it saves with each
/// new ref.
async fn queue_refs(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    elements: &[&str],
    conflict: QueuedRefConflict,
    traceparent: Option<&str>,
) -> TestResult<Option<String>> {
    let refs: Vec<(String, String)> = elements
        .iter()
        .map(|element| ("network-policy".to_string(), (*element).to_string()))
        .collect();
    let enqueue = async {
        queue_node_reconcile_refs(pool, &[node_id], &refs, conflict).await?;
        TestResult::<Option<String>>::Ok(
            pplx_space_observability::trace_propagation::current_traceparent(),
        )
    };
    match traceparent {
        Some(traceparent) => {
            pplx_space_observability::test_trace::in_remote_parent_span(traceparent, enqueue).await
        }
        None => enqueue.await,
    }
}

/// [`queue_refs`] under `traceparent`, returning the context it saved.
async fn queue_traced(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    elements: &[&str],
    traceparent: &str,
) -> TestResult<String> {
    queue_refs(
        pool,
        node_id,
        elements,
        QueuedRefConflict::KeepProgress,
        Some(traceparent),
    )
    .await?
    .ok_or_else(|| format!("no trace context under {traceparent}").into())
}

#[tokio::test(flavor = "current_thread")]
async fn claim_returns_saved_origins_in_claim_order() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    let first = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let second = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
    let tie_low = "00-11111111111111111111111111111111-1111111111111111-01";
    let tie_high = "00-22222222222222222222222222222222-2222222222222222-01";
    let element = || format!("sandbox:{}", SandboxId::new());
    let mut tied = [element(), element()];
    tied.sort();
    let (oldest, requeued) = (element(), element());

    // Each enqueue stamps `requested_at` later than the one before. The claim's
    // order is `requested_at`, then facet, then element, and the origins
    // follow it, not the order the rows were last written in: coalescing
    // onto `tied[0]`, which saves the newer writer's context, and last onto
    // `oldest`, which keeps its saved one, keeps their `requested_at` but
    // rewrites `tied[0]`'s row after `tied[1]`'s and `oldest`'s after every
    // other.
    let first = queue_traced(pool, node_id, &[&oldest, &requeued], first).await?;
    let second = queue_traced(pool, node_id, &[&element()], second).await?;
    let tie_high = queue_traced(pool, node_id, &[&tied[0], &tied[1]], tie_high).await?;
    // Coalescing keeps the tied ref's `requested_at` and saves the newer
    // writer's context.
    let tie_low = queue_traced(pool, node_id, &[&tied[0]], tie_low).await?;
    // A writer without context keeps the saved one. `requeued` is queued again
    // as a new request, after the ties, so `first` keeps `oldest`'s place.
    queue_refs(
        pool,
        node_id,
        &[&requeued],
        QueuedRefConflict::RetryNow,
        None,
    )
    .await?;
    queue_refs(
        pool,
        node_id,
        &[&element()],
        QueuedRefConflict::KeepProgress,
        None,
    )
    .await?;
    queue_refs(
        pool,
        node_id,
        &[&oldest],
        QueuedRefConflict::KeepProgress,
        None,
    )
    .await?;
    // A traceparent of a version this build doesn't store: a newer writer
    // could save one and a rollback leave it, and the claim skips it.
    let newer = element();
    queue_refs(
        pool,
        node_id,
        &[&newer],
        QueuedRefConflict::KeepProgress,
        None,
    )
    .await?;
    let saved = sqlx::query(sql!(
        "UPDATE node_reconcile_queue SET traceparent = $3
         WHERE node_id = $1 AND facet = 'network-policy' AND element = $2"
    ))
    .bind(node_id)
    .bind(&newer)
    .bind("01-33333333333333333333333333333333-3333333333333333-01")
    .execute(pool)
    .await?
    .rows_affected();
    (saved == 1)
        .then_some(())
        .ok_or("no queued ref to save the traceparent on")?;

    let claim = fixture
        .service
        .claim_node_reconcile_refs(request_from_node(
            ClaimNodeReconcileRefsRequest {
                node_id: node_id.to_string(),
                limit: 0,
                role: None,
            },
            TEST_WORKER_IP,
        ))
        .await?
        .into_inner();

    assert_eq!(claim.refs.len(), 7);
    // A traceparent shared by two refs keeps its first ref's place; a ref
    // saved without one, or with one this build doesn't store, adds nothing.
    assert_eq!(
        claim.origin_traceparents,
        [first, second, tie_low, tie_high]
    );
    Ok(())
}
