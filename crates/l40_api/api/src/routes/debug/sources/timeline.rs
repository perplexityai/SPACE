use pplx_space_sandbox_model::SandboxId;

use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_sandbox_store::debug_reads;

use crate::routes::debug::response::TimelineEvent;

pub(in crate::routes::debug) async fn fetch(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<Vec<TimelineEvent>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let timeline = debug_reads::timeline(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(timeline
        .into_iter()
        .map(|event| TimelineEvent {
            at: event.at,
            kind: event.kind,
            detail: event.detail,
        })
        .collect())
}
