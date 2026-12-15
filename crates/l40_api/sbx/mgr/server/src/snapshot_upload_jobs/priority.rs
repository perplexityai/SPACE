//! Hand off an upload's durable priority to independently scheduled pushes.
use std::path::Path;
use std::time::Duration;

use pplx_space_accounts::JobId;
use pplx_space_volmgr_client::{FOREGROUND_PUSH_PRIORITY, proto::GetTransferJobRequest};

use super::{JobError, SnapshotUploadJobs, persist_submitted_transfer_ids};
use crate::db::SharedConnection;

fn priority(db: &SharedConnection, id: &JobId) -> Result<i32, JobError> {
    let conn = db
        .lock()
        .map_err(|_| JobError::permanent("upload database mutex poisoned"))?;
    crate::db::read::upload_priority(&conn, id)
        .map(|priority| priority.get())
        .map_err(|error| JobError::retriable(format!("read upload priority: {error}")))
}

pub(super) fn refresh(
    db: &SharedConnection,
    id: &JobId,
    payload: &mut SnapshotUploadJobs,
) -> Result<(), JobError> {
    payload.push_priority = payload.push_priority.max(priority(db, id)?);
    Ok(())
}

/// The promoter writes priority before re-reading IDs. We publish IDs
/// before re-reading priority, so whichever arrives last sees the other.
pub(crate) fn checkpoint(
    db: &SharedConnection,
    id: &JobId,
    payload: &SnapshotUploadJobs,
) -> Result<bool, JobError> {
    persist_submitted_transfer_ids(db, id, payload)?;
    Ok(payload.push_priority < FOREGROUND_PUSH_PRIORITY
        && priority(db, id)? >= FOREGROUND_PUSH_PRIORITY)
}

pub(super) async fn record_transfers(
    db: &SharedConnection,
    id: &JobId,
    payload: &SnapshotUploadJobs,
    socket: &Path,
) -> Result<(), JobError> {
    if checkpoint(db, id, payload)? {
        promote_pushes(socket, &payload.job_ids).await;
    }
    Ok(())
}

/// A slow or older volume manager can't veto resident evidence or turn a
/// successful handoff into a failed suspend.
pub(crate) async fn promote_pushes(socket: &Path, ids: &[JobId]) {
    if ids.is_empty() {
        return;
    }
    let client = pplx_space_volmgr_client::lazy(socket);
    let pushes = ids.iter().map(|id| {
        let mut client = client.clone();
        async move {
            if let Err(error) = client
                .promote_push(GetTransferJobRequest {
                    job_id: id.to_string(),
                })
                .await
            {
                tracing::debug!(%error, %id, "push promotion unavailable");
            }
        }
    });
    if tokio::time::timeout(
        Duration::from_secs(1),
        futures_util::future::join_all(pushes),
    )
    .await
    .is_err()
    {
        tracing::debug!("push promotion timed out");
    }
}
