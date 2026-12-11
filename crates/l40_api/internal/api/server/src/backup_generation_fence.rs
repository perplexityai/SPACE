//! `BeginArtifactBackup`'s execution-generation fence: the registration of a
//! capture whose runtime the control plane superseded is refused.

use pplx_space_node_api_client::cluster::backup_execution_superseded_status;
use pplx_space_postgres_pool::Tx;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use pplx_space_sandbox_portability::execution_supersession::{
    ExecutionSupersessionRow, execution_generation_superseded,
};
use pplx_space_sandbox_store::k8s_executions::backup_generation_fence;
use tonic::Status;

/// Refuse a new execution-bound backup whose generation the control plane has
/// superseded: a newer execution is active or has materialized a pod, or this
/// generation's own execution was retired as `replaced` (an abandoned restore
/// claim, a started-recovery replacement, an activation its node rolled back
/// with nothing the capture could be the only copy of).
/// Either way no restore can adopt the runtime that captured the artifact.
///
/// A teardown or idle suspend runs on the node for whatever runtime the pod
/// carried, including such a runtime: a reaped orphaned restore pod's VM, say,
/// whose restore was rolled back. Its snapshot would be the newest ready full
/// snapshot of a markerless row, so the next restore would select it. The
/// refusal names the generation ([`backup_execution_superseded_status`]) so the
/// node releases that runtime instead of retrying.
///
/// Any other state is admitted, including an execution retired for another
/// reason (a suspend the transient-lifecycle sweeper aged out, a pod found
/// missing) with nothing newer: its capture may be the sandbox's latest state,
/// so it registers as it did before this fence. That holds on a row left on
/// no node too, where the source-node check then refuses the capture without
/// a verdict and the node keeps it resident: a ready earlier snapshot isn't
/// proof that the last execution's later writes are disposable. The predicate
/// is the generation, which retirement works in; it doesn't tell apart two
/// attempts of the same still-active generation.
///
/// The caller applies it to an artifact's first registration only. A capture
/// the control plane admitted once was taken while its execution was current
/// and may be what started recovery is restoring from, so a retry of it
/// registers whatever happened since.
///
/// `FOR SHARE` holds the execution rows at and above the generation against a
/// concurrent retire until commit, and a retire that commits while this waits
/// is re-read. A newer execution is inserted under the sandbox row's
/// `FOR UPDATE`, which conflicts with the key-share lock the snapshot insert
/// already holds, so it can't appear unseen either; the order is the
/// sandbox-then-execution order the substrate store uses.
pub(crate) async fn refuse_superseded_backup_execution(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
) -> Result<(), Status> {
    let rows =
        backup_generation_fence::share_lock_from_generation(&mut *tx, sandbox_id, generation)
            .await
            .map_err(|e| Status::internal(format!("backup execution lookup: {e}")))?;
    let executions: Vec<ExecutionSupersessionRow> = rows
        .into_iter()
        .map(|row| ExecutionSupersessionRow {
            generation: row.generation,
            active: row.active,
            replaced: row.replaced,
            materialized: row.materialized,
        })
        .collect();
    // A capture refused here stays on its node unless a backed copy of the
    // sandbox releases it. On a row that still exists, the orphaned-restore-pod
    // GC reaps only pods this same predicate superseded when it last read the
    // rows.
    let superseded = execution_generation_superseded(&executions, generation.get());
    if !superseded {
        return Ok(());
    }
    Err(backup_execution_superseded_status(
        format!(
            "execution generation {generation} of sandbox {sandbox_id} was superseded; no \
             restore can adopt the runtime that captured this artifact"
        ),
        generation,
    ))
}

/// Refuse a new backup registration on a row sealed for `:drop-memory` or
/// already committed to its dropped `(disk, stop)` pin so a delayed or
/// ungenerationed capture from an earlier node can't register a snapshot that
/// outranks the retained checkpoint or breaks the seal.
pub(crate) fn memory_drop_hold_status(
    sandbox_id: SandboxId,
    hold: pplx_space_sandbox_store::memory_drop::MemoryDropHold,
) -> Status {
    use pplx_space_sandbox_store::memory_drop::MemoryDropHold;
    let state = match hold {
        MemoryDropHold::Sealed => "sealed for memory drop",
        MemoryDropHold::Dropped => "pinned to a memory-dropped disk",
    };
    Status::failed_precondition(format!(
        "sandbox {sandbox_id} is {state}; new artifact backups cannot register while memory drop \
         holds the row"
    ))
}
