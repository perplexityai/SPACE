//! A queued `node_reconcile_queue` ref that a reconciler claimed after two
//! failures, for the tests that pin what each internal-api enqueue does to it.

use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::ref_claims::{claim_node_refs, retry_claimed_ref};
use pplx_space_cluster_trigger_queue::{QueuedRefConflict, queue_node_reconcile_refs};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

/// The synthetic caller context the enqueues under test run in.
pub(crate) const CALLER_TRACEPARENT: &str =
    "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const CALLER_TRACE: &str = "00-0af7651916cd43dd8448eb211c80319c-";

/// Queue `(facet, element)` on `node_id` as a ref a reconciler claimed after
/// two failures, once its backoff ran out: queued and coalesced onto, then
/// twice claimed, failed and queued again, which leaves generation 3, then
/// claimed by `claimant`. Every write runs on the pool, so each stamps its
/// own clock and an enqueue after this one stamps a later one.
pub(crate) async fn queue_claimed_retrying_ref(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult {
    let refs = [(facet.to_string(), element.to_string())];
    let claim = |claim_token: &'static str| async move {
        let claimed = claim_node_refs(pool, node_id, 1, 300, claim_token).await?;
        match claimed.as_slice() {
            [claimed] if claimed.facet == facet && claimed.element.as_deref() == Some(element) => {
                TestResult::Ok(())
            }
            _ => Err(format!("{claim_token} claimed {claimed:?}").into()),
        }
    };
    for _ in 0..2 {
        queue_node_reconcile_refs(pool, &[node_id], &refs, QueuedRefConflict::KeepProgress).await?;
    }
    for attempt in ["first-claimant", "second-claimant"] {
        claim(attempt).await?;
        // No backoff, so the retry is due again at once.
        let retried = retry_claimed_ref(
            pool,
            node_id,
            facet,
            Some(element),
            attempt,
            "synthetic failure",
            0,
        )
        .await?;
        if retried != 1 {
            return Err(format!("{attempt}'s retry matched {retried} refs").into());
        }
        queue_node_reconcile_refs(pool, &[node_id], &refs, QueuedRefConflict::KeepProgress).await?;
    }
    claim("claimant").await
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct QueuedRefProgress {
    pub(crate) generation: i64,
    pub(crate) attempts: i32,
    pub(crate) last_error: String,
    pub(crate) claim_token: String,
    /// The enqueue restamped `requested_at`.
    pub(crate) requested_now: bool,
    /// The enqueue made the ref due at once.
    pub(crate) due_now: bool,
}

/// The ref's progress, and whether it saved a context in [`CALLER_TRACEPARENT`]'s trace.
pub(crate) async fn queued_ref_progress(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult<(QueuedRefProgress, bool)> {
    let (progress, traceparent): (QueuedRefProgress, Option<String>) = sqlx::query_as::<
        _,
        (i64, i32, String, String, bool, bool, Option<String>),
    >(sql!(
        "SELECT generation, attempts, last_error, claim_token,
                requested_at = updated_at, next_attempt_at = updated_at, traceparent
         FROM node_reconcile_queue
         WHERE node_id = $1 AND facet = $2 AND element = $3"
    ))
    .bind(node_id)
    .bind(facet)
    .bind(element)
    .fetch_one(pool)
    .await
    .map(
        |(generation, attempts, last_error, claim_token, requested_now, due_now, traceparent)| {
            (
                QueuedRefProgress {
                    generation,
                    attempts,
                    last_error,
                    claim_token,
                    requested_now,
                    due_now,
                },
                traceparent,
            )
        },
    )?;
    Ok((
        progress,
        traceparent.is_some_and(|saved| saved.starts_with(CALLER_TRACE)),
    ))
}
