//! One-shot copy of a suspended snapshot; the operation and location swap
//! commit together. There is deliberately no producer in this slice.

use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::StorageUri;
use pplx_space_postgres_pool::DbError;
use pplx_space_public_api::{OperationState, PublicErrorCode};
use pplx_space_public_operation_store::operations;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::org_storage::sandbox_org_storage;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_snapshot_retention::relocation::{
    LocationReplace, LocationReplaceOutcome, replace_suspend_snapshot_location,
};
use serde::Deserialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::controllers::substrate::{
    CopyDurableArtifact, DURABLE_COPY_RPC_BUDGET, DurableArtifactCopyMode,
    PublishedDurableSnapshot, Substrate,
};
use crate::fork_operations::ForkDiskStorageClass;
use crate::public_operation_driver::OperationExecutionResult;
use crate::public_operations::{
    ClaimedPublicOperation, CompleteClaimedPublicOperation, PublicOperationRequeueReason,
    archive_user_work_is_active, complete_claimed_operation_tx,
};

#[derive(Deserialize)]
struct ArchivePayload {
    org_id: OrgId,
    sandbox_id: SandboxId,
    source_snapshot_id: SnapshotId,
    source_location_id: Uuid,
    source_uri: String,
    destination_uri: String,
    storage_class: ForkDiskStorageClass,
    receipt: Option<PublishedDurableSnapshot>,
}

const COPY_DEADLINE_SLACK: Duration = Duration::from_secs(30);

impl ArchivePayload {
    fn validate_receipt(&self, receipt: &PublishedDurableSnapshot) -> Result<u64, ArchiveStop> {
        if receipt.storage_uri != self.destination_uri {
            return Err(ArchiveStop::Failed("invalid_archive_receipt"));
        }
        Ok(receipt.bytes_published)
    }
}

#[derive(Clone)]
pub struct ArchiveOperationExecutor {
    pool: PgPool,
    substrate: Substrate,
}

enum ArchiveStop {
    Failed(&'static str),
    Retry(&'static str),
    Database(DbError),
}

impl From<DbError> for ArchiveStop {
    fn from(error: DbError) -> Self {
        Self::Database(error)
    }
}

impl ArchiveOperationExecutor {
    pub fn new(pool: PgPool, substrate: Substrate) -> Self {
        Self { pool, substrate }
    }

    pub async fn execute(
        &self,
        claim_token: &str,
        operation: &ClaimedPublicOperation,
    ) -> OperationExecutionResult {
        let (state, reason) = match self.run(claim_token, operation).await {
            Ok(()) => (OperationState::Succeeded, "snapshot_archived"),
            Err(ArchiveStop::Failed(reason)) => (OperationState::Failed, reason),
            Err(ArchiveStop::Retry(reason)) => (OperationState::Queued, reason),
            Err(ArchiveStop::Database(error)) => {
                tracing::warn!(%error, "failed to record archive operation progress");
                (OperationState::Queued, "archive_database_error")
            }
        };
        let failed = state == OperationState::Failed;
        OperationExecutionResult {
            state,
            progress_message: reason.into(),
            result_json: None,
            terminal_error_code: failed.then_some(PublicErrorCode::OperationFailed),
            terminal_error_json: failed.then(|| serde_json::json!({"reason": reason})),
            retry_after: None,
            requeue_reason: PublicOperationRequeueReason::TransientFailure,
        }
    }

    async fn run(&self, token: &str, op: &ClaimedPublicOperation) -> Result<(), ArchiveStop> {
        let payload: ArchivePayload = serde_json::from_value(op.payload.clone())
            .map_err(|_| ArchiveStop::Failed("invalid_archive_payload"))?;
        if payload.org_id != op.org_id
            || op.sandbox_id().as_deref() != Some(&payload.sandbox_id.to_string())
            || payload.storage_class != ForkDiskStorageClass::Cold
            || payload.source_uri == payload.destination_uri
        {
            return Err(ArchiveStop::Failed("invalid_archive_payload"));
        }

        let bytes = match (&payload.receipt, op.payload.get("copy_issued").is_some()) {
            (Some(receipt), true) => payload.validate_receipt(receipt)?,
            (Some(_), false) => return Err(ArchiveStop::Failed("invalid_archive_receipt")),
            (None, true) => return Err(ArchiveStop::Failed("archive_copy_outcome_unknown")),
            (None, false) => self.copy_once(token, op, &payload).await?,
        };

        let mut tx = self.pool.begin().await.map_err(DbError::from)?;
        let result = replace_suspend_snapshot_location(
            &mut *tx,
            &LocationReplace {
                sandbox_id: payload.sandbox_id,
                snapshot_id: payload.source_snapshot_id,
                old: (payload.source_location_id, payload.source_uri),
                new: (op.id.as_uuid(), payload.destination_uri),
            },
        )
        .await?;
        if !matches!(result, LocationReplaceOutcome::Replaced)
            || archive_user_work_is_active(&mut *tx, op.org_id, payload.sandbox_id, op.id).await?
        {
            tx.rollback().await.map_err(DbError::from)?;
            return Err(ArchiveStop::Failed("archive_source_changed"));
        }
        if !complete_claimed_operation_tx(
            &mut *tx,
            CompleteClaimedPublicOperation {
                claim_token: token.into(),
                operation_id: op.id,
                progress_message: "snapshot_archived".into(),
                result_json: serde_json::json!({"bytes_published": bytes}),
            },
        )
        .await?
        {
            tx.rollback().await.map_err(DbError::from)?;
            return Err(ArchiveStop::Retry("archive_claim_lost"));
        }
        tx.commit().await.map_err(DbError::from)?;
        Ok(())
    }

    async fn copy_once(
        &self,
        token: &str,
        op: &ClaimedPublicOperation,
        payload: &ArchivePayload,
    ) -> Result<u64, ArchiveStop> {
        let base = sandbox_org_storage(&self.pool, payload.sandbox_id)
            .await?
            .filter(|storage| storage.organization_id == op.org_id)
            .and_then(|storage| {
                StorageUri::parse(storage.snapshot_base_object_storage_uri.as_deref()?).ok()
            })
            .ok_or(ArchiveStop::Failed("archive_destination_not_owned"))?;
        let expected = base.cold_snapshot_destination(
            &op.id.as_uuid().to_string(),
            &payload.sandbox_id.to_string(),
            &payload.source_snapshot_id.to_string(),
        );
        if !StorageUri::parse(&payload.destination_uri).is_ok_and(|frozen| frozen == expected) {
            return Err(ArchiveStop::Failed("archive_destination_not_owned"));
        }
        let worker = self
            .substrate
            .archive_copy_worker()
            .await
            .map_err(|_| ArchiveStop::Retry("archive_worker_unavailable"))?;
        let Some(copy_not_after_unix_ms) = operations::mark_archive_copy_issued(
            &self.pool,
            op.id,
            token,
            op.claim_generation,
            &worker,
            DURABLE_COPY_RPC_BUDGET + COPY_DEADLINE_SLACK,
        )
        .await?
        else {
            return Err(ArchiveStop::Retry("archive_claim_lost"));
        };
        let receipt = Substrate::copy_durable_artifact_at(
            &worker,
            CopyDurableArtifact {
                operation_id: op.id,
                source_sandbox_id: payload.sandbox_id,
                target_sandbox_id: payload.sandbox_id,
                source_storage_uri: payload.source_uri.clone(),
                destination_storage_uri: payload.destination_uri.clone(),
                disk_storage_class: Some(payload.storage_class.into()),
            },
            DurableArtifactCopyMode::Archive {
                copy_not_after_unix_ms,
            },
        )
        .await
        .map_err(|_| ArchiveStop::Failed("archive_copy_failed"))?;
        let bytes = payload.validate_receipt(&receipt)?;
        if !operations::set_archive_copy_receipt(
            &self.pool,
            op.id,
            token,
            op.claim_generation,
            serde_json::to_value(receipt)
                .map_err(|_| ArchiveStop::Failed("invalid_archive_receipt"))?,
        )
        .await?
        {
            return Err(ArchiveStop::Retry("archive_claim_lost"));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests;
