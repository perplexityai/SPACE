use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::debug_reads::{self, SandboxDebugRecord};

use pplx_space_postgres_pool::{Db, DbError};

pub(in crate::routes::debug) async fn fetch(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxDebugRecord>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let sandbox = debug_reads::record(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(sandbox)
}
