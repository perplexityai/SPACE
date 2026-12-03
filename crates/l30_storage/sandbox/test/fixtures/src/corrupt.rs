//! Values no release writes, kept because a reader has a refusal or
//! decode-failure arm for them that the test covers.
//!
//! Each function names the value and the arm that reads it. No writer in
//! any release stores these rows, so a test reaches the arm only by writing
//! the value itself.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

use crate::{DbError, Executor, wrote_a_row};

/// Store `cleanup_required` as `sandbox_id`'s lifecycle, through the
/// lifecycle triggers. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// `cleanup_required` is sandbox-manager's node-local cleanup status, not a
/// stored lifecycle: no control-plane writer in any release has stored it
/// (`pplx_space_sandbox_store`'s lifecycle module docs), and a row holding
/// it parses as an unknown lifecycle. Readers since the initial public
/// release still name it among the terminal values they skip, and the
/// orphaned-restore-pod classifier reads it through its `Unrecognized`
/// arm.
pub async fn node_local_cleanup_status_as_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'cleanup_required' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}
