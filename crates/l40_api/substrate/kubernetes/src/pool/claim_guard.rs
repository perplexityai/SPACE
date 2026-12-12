//! Cancellation and lagging-claim release guard for warm-pool claim scans.

use std::time::Duration;

use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::controller_error::ControllerError;
use pplx_space_substrate::{PooledExecutionClaim, pool_store_error};
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use super::invalidate_claimed_pool_slot;

const INLINE_DEFERRED_RELEASE_BUDGET: Duration = Duration::from_millis(250);
const DROP_RELEASE_BUDGET: Duration = Duration::from_secs(5);
const DROP_RELEASE_RETRY_DELAYS: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_millis(50),
    Duration::from_millis(150),
];

struct HeldPoolClaim {
    claim_id: Uuid,
    sandbox_id: SandboxId,
    pod_name: String,
}

impl From<&PooledExecutionClaim> for HeldPoolClaim {
    fn from(claim: &PooledExecutionClaim) -> Self {
        Self {
            claim_id: claim.claim_id,
            sandbox_id: claim.sandbox_id,
            pod_name: claim.pod_name.clone(),
        }
    }
}

/// Tracks every claimed warm-pool slot held during an
/// `execute_claim_pooled_execution` scan.
///
/// If the request future is dropped mid-await — either while scanning later
/// candidates after deferring reflector-lagging slots, or while releasing
/// deferred slots after selecting a usable candidate — `Drop` spawns a task on
/// `task_tracker` that releases every remaining deferred lagging claim
/// (rotating `ready_at` via [`WarmPoolStore::release_lagging_claimed_slot`])
/// and any unreturned active claim back to `ready`.
pub(crate) struct PoolClaimCancelGuard {
    pool: Db,
    task_tracker: TaskTracker,
    active_claim: Option<HeldPoolClaim>,
    deferred_lagging_claims: Vec<HeldPoolClaim>,
}

impl PoolClaimCancelGuard {
    pub(crate) fn new(pool: Db, task_tracker: TaskTracker) -> Self {
        Self {
            pool,
            task_tracker,
            active_claim: None,
            deferred_lagging_claims: Vec::new(),
        }
    }

    pub(crate) fn track_active(&mut self, claim: &PooledExecutionClaim) {
        debug_assert!(
            self.active_claim.is_none(),
            "PoolClaimCancelGuard::track_active called while a prior active claim is still tracked"
        );
        self.active_claim = Some(HeldPoolClaim::from(claim));
    }

    pub(crate) fn defer_active_as_lagging(&mut self) {
        if let Some(claim) = self.active_claim.take() {
            self.deferred_lagging_claims.push(claim);
        }
    }

    pub(crate) async fn release_active(&mut self) -> Result<(), ControllerError> {
        let Some(claim) = self.active_claim.as_ref() else {
            return Ok(());
        };
        release_claimed_pool_slot_by_ids(&self.pool, claim.claim_id, claim.sandbox_id).await?;
        self.active_claim = None;
        Ok(())
    }

    pub(crate) async fn invalidate_active(
        &mut self,
        claim: &PooledExecutionClaim,
    ) -> Result<bool, ControllerError> {
        // Disarm before invalidating so a mid-query cancellation leaves the
        // unusable slot `claimed` for the stale-claimed sweep rather than
        // releasing a broken pod back to `ready`.
        self.active_claim = None;
        invalidate_claimed_pool_slot(&self.pool, claim).await
    }

    pub(crate) async fn release_deferred_lagging(&mut self) -> Option<ControllerError> {
        if self.deferred_lagging_claims.is_empty() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + INLINE_DEFERRED_RELEASE_BUDGET;
        let pool = &self.pool;
        let outcomes = futures_util::future::join_all(self.deferred_lagging_claims.iter().map(
            |claim| async move {
                match tokio::time::timeout_at(
                    deadline,
                    release_lagging_claimed_pool_slot_by_ids(
                        pool,
                        claim.claim_id,
                        claim.sandbox_id,
                    ),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(release_err)) => {
                        tracing::warn!(
                            claim_id = %claim.claim_id,
                            sandbox_id = %claim.sandbox_id,
                            pod_name = %claim.pod_name,
                            error = %release_err,
                            "failed to release deferred reflector-lagging warm-pool claim; keeping queued for background retry"
                        );
                        Err(release_err)
                    }
                    Err(_) => {
                        tracing::warn!(
                            claim_id = %claim.claim_id,
                            sandbox_id = %claim.sandbox_id,
                            pod_name = %claim.pod_name,
                            "inline release of deferred reflector-lagging warm-pool claim exceeded budget; handing remaining claims to background drop retry"
                        );
                        Err(ControllerError::internal(
                            "inline deferred warm-pool claim release budget exhausted",
                        ))
                    }
                }
            },
        ))
        .await;

        let mut first_release_err = None;
        let mut remaining = Vec::new();
        for (claim, outcome) in std::mem::take(&mut self.deferred_lagging_claims)
            .into_iter()
            .zip(outcomes)
        {
            if let Err(err) = outcome {
                if first_release_err.is_none() {
                    first_release_err = Some(err);
                }
                remaining.push(claim);
            }
        }
        self.deferred_lagging_claims = remaining;
        first_release_err
    }

    pub(crate) fn transfer_selected_to_caller(&mut self) {
        self.active_claim = None;
    }
}

impl Drop for PoolClaimCancelGuard {
    fn drop(&mut self) {
        if self.active_claim.is_none() && self.deferred_lagging_claims.is_empty() {
            return;
        }
        let pool = self.pool.clone();
        let active_claim = self.active_claim.take();
        let deferred = std::mem::take(&mut self.deferred_lagging_claims);
        self.task_tracker.spawn(async move {
            let deadline = tokio::time::Instant::now() + DROP_RELEASE_BUDGET;
            let releases = deferred
                .into_iter()
                .map(|claim| (claim, true))
                .chain(active_claim.into_iter().map(|claim| (claim, false)))
                .map(|(claim, lagging)| {
                    let pool = &pool;
                    async move {
                        if let Err(error) = retry_release(pool, &claim, lagging, deadline).await {
                            let message = if lagging {
                                "failed to release deferred reflector-lagging warm-pool claim after bounded retries"
                            } else {
                                "failed to release unreturned warm-pool claim after cancellation"
                            };
                            tracing::warn!(
                                claim_id = %claim.claim_id,
                                sandbox_id = %claim.sandbox_id,
                                pod_name = %claim.pod_name,
                                %error,
                                "{message}"
                            );
                        }
                    }
                });
            futures_util::future::join_all(releases).await;
        });
    }
}

async fn retry_release(
    pool: &Db,
    claim: &HeldPoolClaim,
    lagging: bool,
    deadline: tokio::time::Instant,
) -> Result<(), ControllerError> {
    let mut last_error = None;
    for delay in DROP_RELEASE_RETRY_DELAYS {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or_else(|| {
                ControllerError::internal("warm-pool claim drop release budget exhausted")
            }));
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay.min(remaining)).await;
            if tokio::time::Instant::now() >= deadline {
                return Err(last_error.unwrap_or_else(|| {
                    ControllerError::internal("warm-pool claim drop release budget exhausted")
                }));
            }
        }
        let release_fut = async {
            if lagging {
                release_lagging_claimed_pool_slot_by_ids(pool, claim.claim_id, claim.sandbox_id)
                    .await
            } else {
                release_claimed_pool_slot_by_ids(pool, claim.claim_id, claim.sandbox_id).await
            }
        };
        match tokio::time::timeout_at(deadline, release_fut).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => {
                return Err(last_error.unwrap_or_else(|| {
                    ControllerError::internal("warm-pool claim drop release timed out")
                }));
            }
        }
    }
    Err(last_error.expect("DROP_RELEASE_RETRY_DELAYS is non-empty"))
}

pub(super) async fn release_claimed_pool_slot_by_ids(
    pool: &Db,
    claim_id: Uuid,
    sandbox_id: SandboxId,
) -> Result<(), ControllerError> {
    WarmPoolStore::new(pool.clone())
        .release_claimed_slot(claim_id, sandbox_id)
        .await
        .map_err(|err| pool_store_error("failed to release claimed pool slot", &err))?;
    Ok(())
}

pub(super) async fn release_lagging_claimed_pool_slot_by_ids(
    pool: &Db,
    claim_id: Uuid,
    sandbox_id: SandboxId,
) -> Result<(), ControllerError> {
    WarmPoolStore::new(pool.clone())
        .release_lagging_claimed_slot(claim_id, sandbox_id)
        .await
        .map_err(|err| pool_store_error("failed to release lagging claimed pool slot", &err))?;
    Ok(())
}
