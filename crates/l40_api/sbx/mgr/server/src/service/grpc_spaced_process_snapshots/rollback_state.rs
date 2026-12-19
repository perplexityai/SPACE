//! The full process-snapshot rollback's write to the node-local SQLite
//! `sandboxes.state`.

use super::super::cleanup_support::state_write_result;
use crate::db::{Connection, RollbackRestageOutcome};
use tonic::Status;

/// Restage a full process-snapshot rollback's `stopped` row as `suspended`, so
/// `start_from_checkpoint` can restore the snapshot, and atomically update the
/// row's execution binding when `execution` is supplied so an interruption
/// before `start_from_checkpoint` never leaves a newer binding stranded on the
/// row. A row that is already `suspended` still refreshes its execution binding
/// when supplied. Any other row was moved after the rollback checked it, for
/// example by a Stop admitted after the rollback's own stop, and the rollback
/// reports that it was superseded instead of overwriting it.
pub(super) fn restage_rolled_back_full_snapshot_with_execution(
    db: &Connection,
    sandbox_id: &str,
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> Result<(), Status> {
    const CONTEXT: &str = "complete process snapshot suspension";
    let outcome =
        crate::db::restage_rolled_back_full_snapshot_with_execution(db, sandbox_id, execution)
            .map_err(|error| Status::internal(format!("{CONTEXT}: {error}")))?;
    match outcome {
        RollbackRestageOutcome::Restaged { .. } | RollbackRestageOutcome::AlreadySuspended => {
            Ok(())
        }
        RollbackRestageOutcome::Refused(refused) => state_write_result(refused)
            .map(|_| ())
            .map_err(|rejected| rejected.into_status(CONTEXT)),
    }
}

#[cfg(test)]
pub(super) fn restage_rolled_back_full_snapshot(
    db: &Connection,
    sandbox_id: &str,
) -> Result<(), Status> {
    restage_rolled_back_full_snapshot_with_execution(db, sandbox_id, None)
}
