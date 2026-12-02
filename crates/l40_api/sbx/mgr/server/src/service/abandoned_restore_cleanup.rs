//! The removal of the `restoring` rows failed restores from a remote copy
//! left ([`crate::db::scan::abandoned_remote_restores`]), and only where the
//! control plane answers that it no longer needs them.
//!
//! Off unless [`super::ABANDONED_RESTORE_CLEANUP_ENV`] turns it on and the
//! node is Kubernetes-managed
//! ([`SandboxManagerService::abandoned_restore_cleanup_enabled`]). A pass, one
//! per periodic inventory tick, reads its candidates without asking anyone:
//! - rows the store's predicate names, whose route names no Direct node;
//! - no file of the row's in the cache, on one unchanged btrfs mount;
//! - no staging lock held;
//! - an exact persisted source that names a canonical snapshot of the row's
//!   own ([`super::drain_node::abandoned_restore_snapshot`]).
//!
//! A row with any other source is kept, and the pass says so. It takes at
//! most [`ABANDONED_RESTORE_REMOVALS_PER_PASS`] rows a pass. It asks
//! `ClusterApi.CheckNodeCleanupDisposition` about them, at most
//! [`CANDIDATES_PER_QUESTION`] at a time, outside every lock. Only
//! `NODE_CLEANUP_DISPOSITION_DROP` for a candidate it named once removes
//! anything. An error, a timeout, `UNIMPLEMENTED`, a missing, duplicate,
//! unknown or unspecified answer, and `ALREADY_UPLOADED` (no answer for a
//! restore) keep the row. For each dropped row it takes the cleanup and
//! staging locks again, lists the cache again on the same mount, and
//! deletes the row in one immediate transaction that re-reads its witness
//! ([`crate::db::delete_abandoned_remote_restore_if_witness_matches`]). A row
//! that changed meanwhile is kept.

use super::cache_cleanup::{CacheMountIdentity, sandboxes_without_files};
use super::cleanup_support::CleanupLockTryResult;
use super::cluster_questions::ClusterQuestionError;
use super::drain::StateWriterLease;
use super::*;
use crate::metrics::sandbox::worker::{
    AbandonedRestoreDisposition, InventoryReconcileOperation, InventoryReconcileOutcome,
    InventoryReconcileReason, abandoned_restore_disposition, inventory_reconcile,
};
use pplx_space_node_api_client::proto::{
    AbandonedRemoteRestoreCandidate, CheckNodeCleanupDispositionRequest,
    CheckNodeCleanupDispositionResponse, NodeCleanupCandidate, NodeCleanupDisposition,
    node_cleanup_candidate,
};
use pplx_space_snapshot_model::SnapshotId;

/// The most abandoned remote restores one pass asks about, and so removes.
/// A pass runs every inventory tick (60 s): a backlog of dozens clears in a
/// few minutes, while each pass stays one question and a few short write
/// transactions.
pub(super) const ABANDONED_RESTORE_REMOVALS_PER_PASS: usize = 16;

/// The most candidates one `CheckNodeCleanupDisposition` names, as the RPC
/// allows.
pub(super) const CANDIDATES_PER_QUESTION: usize = 64;

/// How often, and how far apart, a removal tries the row's registries before
/// it keeps the row for the next pass: at most about a tenth of a second.
const REGISTRY_RETIREMENT_TRIES: usize = 10;
const REGISTRY_RETIREMENT_WAIT: std::time::Duration = std::time::Duration::from_millis(10);

/// Whether `row` may be offered to the removal at all: a `restoring` row of
/// a restore from a remote copy whose staging failure was recorded, with no
/// runtime, pin or cleanup intent, and no route that names a Direct-managed
/// node. The removal decides on the stored row.
fn abandoned_restore_candidate(row: &crate::db::SandboxRow) -> bool {
    row.is_retryable_interrupted_restore()
        && row.failure_reason.is_some()
        && row.space_api_route_identity.substrate_kind != Some(NodeManagedBy::Space)
}

/// A row a pass asks about, with the snapshot its source names.
struct Candidate {
    row: crate::db::SandboxRow,
    snapshot: SnapshotId,
}

/// What a pass read before asking: its candidates, and the cache mount its
/// listing proved them absent on.
struct Selection {
    candidates: Vec<Candidate>,
    mount: CacheMountIdentity,
}

impl SandboxManagerService {
    /// One pass of the removal (the module docs), under `state_writer`: what
    /// it did with each row it considered, by sandbox.
    pub(super) async fn retire_abandoned_restores(
        &self,
        state_writer: StateWriterLease,
    ) -> Vec<(String, AbandonedRestoreDisposition)> {
        if !self.abandoned_restore_cleanup_enabled() {
            return Vec::new();
        }
        let service = self.clone();
        let writer = state_writer.clone();
        let selected = tokio::task::spawn_blocking(move || {
            let _state_writer = writer;
            service.select_abandoned_restores()
        })
        .await;
        let (selection, mut outcomes) = match selected {
            Ok(selected) => selected,
            Err(error) => {
                tracing::warn!(%error, "abandoned restore selection task failed");
                return Vec::new();
            }
        };
        let Some(selection) = selection else {
            return outcomes;
        };
        let verdicts = self.ask_cleanup_dispositions(&selection.candidates).await;
        let service = self.clone();
        let removed = tokio::task::spawn_blocking(move || {
            let _state_writer = state_writer;
            service.remove_dropped(selection, verdicts)
        })
        .await;
        match removed {
            Ok(removed) => outcomes.extend(removed),
            Err(error) => tracing::warn!(%error, "abandoned restore removal task failed"),
        }
        outcomes
    }

    /// The pass's candidates, and what it decided without asking: a row
    /// whose source names no canonical snapshot is kept. `None` when nothing
    /// is to be asked, or the cache isn't one mount that lists.
    fn select_abandoned_restores(
        &self,
    ) -> (
        Option<Selection>,
        Vec<(String, AbandonedRestoreDisposition)>,
    ) {
        let rows: Vec<crate::db::SandboxRow> = {
            let Ok(conn) = self.db_conn() else {
                return (None, Vec::new());
            };
            let ids = match crate::db::scan::abandoned_remote_restores(&conn) {
                Ok(ids) => ids,
                Err(error) => {
                    tracing::warn!(%error, "abandoned restore scan failed; will retry");
                    return (None, Vec::new());
                }
            };
            ids.iter()
                .filter_map(|id| crate::db::read::sandbox(&conn, id).ok().flatten())
                .filter(abandoned_restore_candidate)
                .collect()
        };
        if rows.is_empty() {
            return (None, Vec::new());
        }
        let Some((without_files, mount)) = sandboxes_without_files(
            self.inventory_paths(),
            rows.iter().map(|row| row.id.clone()).collect(),
        ) else {
            tracing::debug!("abandoned restore removal waits for a mounted cache that lists");
            return (None, Vec::new());
        };
        let mut outcomes = Vec::new();
        let mut candidates = Vec::new();
        for row in rows {
            if !without_files.contains(&row.id)
                || self.auto_lifecycle.try_staging_guard(&row.id).is_none()
            {
                continue;
            }
            let Some(snapshot) = super::drain_node::abandoned_restore_snapshot(&row) else {
                record(&row.id, AbandonedRestoreDisposition::UnverifiedSourceKeep);
                outcomes.push((row.id, AbandonedRestoreDisposition::UnverifiedSourceKeep));
                continue;
            };
            if candidates.len() == ABANDONED_RESTORE_REMOVALS_PER_PASS {
                inventory_reconcile(
                    InventoryReconcileOperation::AbandonedRestoreRemoval,
                    InventoryReconcileOutcome::Deferred,
                    InventoryReconcileReason::PassBudget,
                );
                continue;
            }
            candidates.push(Candidate { row, snapshot });
        }
        let selection = (!candidates.is_empty()).then_some(Selection { candidates, mount });
        (selection, outcomes)
    }

    /// The control plane's verdict on each candidate, in order: at most
    /// [`CANDIDATES_PER_QUESTION`] a question, each read by
    /// [`cleanup_verdicts`].
    async fn ask_cleanup_dispositions(
        &self,
        candidates: &[Candidate],
    ) -> Vec<AbandonedRestoreDisposition> {
        let mut verdicts = Vec::with_capacity(candidates.len());
        for chunk in candidates.chunks(CANDIDATES_PER_QUESTION) {
            let ids: Vec<String> = (0..chunk.len()).map(|n| n.to_string()).collect();
            let request = CheckNodeCleanupDispositionRequest {
                candidates: chunk
                    .iter()
                    .zip(&ids)
                    .map(|(candidate, id)| NodeCleanupCandidate {
                        candidate_id: id.clone(),
                        sandbox_id: candidate.row.id.clone(),
                        kind: Some(node_cleanup_candidate::Kind::AbandonedRemoteRestore(
                            AbandonedRemoteRestoreCandidate {
                                snapshot_id: candidate.snapshot.to_string(),
                            },
                        )),
                    })
                    .collect(),
            };
            let answer = self
                .cluster_questions
                .check_node_cleanup_disposition(request)
                .await
                .map_err(|error| match error {
                    ClusterQuestionError::Rpc(status) => status,
                    ClusterQuestionError::Connect(error) => Status::unavailable(error.to_string()),
                });
            verdicts.extend(cleanup_verdicts(&ids, answer));
        }
        verdicts
    }

    /// Remove each candidate the control plane dropped, and record what
    /// became of every one.
    fn remove_dropped(
        &self,
        selection: Selection,
        verdicts: Vec<AbandonedRestoreDisposition>,
    ) -> Vec<(String, AbandonedRestoreDisposition)> {
        let Selection { candidates, mount } = selection;
        candidates
            .into_iter()
            .zip(verdicts)
            .map(|(candidate, verdict)| {
                let disposition = if verdict == AbandonedRestoreDisposition::Drop {
                    self.remove_abandoned_restore(&candidate.row, &mount)
                } else {
                    verdict
                };
                record(&candidate.row.id, disposition);
                (candidate.row.id, disposition)
            })
            .collect()
    }

    /// Remove `row`, which the control plane dropped, only while nothing has
    /// changed since the pass read it: its cleanup and staging locks and its
    /// registrations are free, the cache on `mount` still holds no file of
    /// it, and its stored witness is the one read.
    fn remove_abandoned_restore(
        &self,
        row: &crate::db::SandboxRow,
        mount: &CacheMountIdentity,
    ) -> AbandonedRestoreDisposition {
        let CleanupLockTryResult::Acquired(_cleanup) = self.try_cleanup_fence(&row.id) else {
            return AbandonedRestoreDisposition::RecheckKeep;
        };
        let Some(_staging) = self.auto_lifecycle.try_staging_guard(&row.id) else {
            return AbandonedRestoreDisposition::RecheckKeep;
        };
        // The registries are node-wide maps that periodic tasks take for a
        // moment; a removal waits out such a moment, briefly, on its blocking
        // worker, rather than leave a dropped row for the next pass.
        let Some(retire_registrations) = (0..REGISTRY_RETIREMENT_TRIES).find_map(|attempt| {
            if attempt > 0 {
                std::thread::sleep(REGISTRY_RETIREMENT_WAIT);
            }
            self.try_registration_retirement(&row.id)
        }) else {
            return AbandonedRestoreDisposition::RecheckKeep;
        };
        match sandboxes_without_files(self.inventory_paths(), vec![row.id.clone()]) {
            Some((without_files, now)) if without_files.contains(&row.id) && now == *mount => {}
            _ => return AbandonedRestoreDisposition::RecheckKeep,
        }
        let removed = self.apply_route_identity_mutations("abandoned_restore_removal", || {
            let conn = self.db_conn()?;
            let mutation =
                crate::db::delete_abandoned_remote_restore_if_witness_matches(&conn, row)
                    .map_err(|error| Status::internal(error.to_string()))?;
            let changed = match mutation {
                crate::db::InventoryStaleRowMutation::Removed => {
                    // Keep a same-id creation excluded until the previous
                    // identity's obligations are retired.
                    retire_registrations();
                    row.id.parse().into_iter().collect()
                }
                _ => Vec::new(),
            };
            Ok::<_, Status>((mutation, changed))
        });
        match removed {
            Ok(crate::db::InventoryStaleRowMutation::Removed) => {
                inventory_reconcile(
                    InventoryReconcileOperation::AbandonedRestoreRemoval,
                    InventoryReconcileOutcome::Applied,
                    InventoryReconcileReason::Removed,
                );
                mark_sandboxes_dirty(&self.db, [row.id.clone()]);
                AbandonedRestoreDisposition::Drop
            }
            Ok(_) => AbandonedRestoreDisposition::WitnessChanged,
            Err(error) => {
                tracing::warn!(sandbox_id = %row.id, %error, "abandoned restore removal failed; kept");
                AbandonedRestoreDisposition::ErrorKeep
            }
        }
    }
}

/// The verdict on each candidate the question named as `ids`, from its
/// `answer`. Only one `DROP` for a candidate drops it. An error, of any
/// kind, keeps every candidate. A candidate the answer misses is kept, as is
/// one it decides twice, or decides with an unspecified, unknown or
/// `ALREADY_UPLOADED` disposition, which no abandoned restore can have. A
/// decision for a candidate the question didn't name is ignored.
pub(super) fn cleanup_verdicts(
    ids: &[String],
    answer: Result<CheckNodeCleanupDispositionResponse, Status>,
) -> Vec<AbandonedRestoreDisposition> {
    use AbandonedRestoreDisposition as D;
    let response = match answer {
        Ok(response) => response,
        Err(status) => {
            tracing::warn!(
                code = ?status.code(),
                message = status.message(),
                candidates = ids.len(),
                "CheckNodeCleanupDisposition unanswered; keeping every abandoned restore it named"
            );
            return vec![D::ErrorKeep; ids.len()];
        }
    };
    let mut decided: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for decision in &response.decisions {
        if ids.contains(&decision.candidate_id) {
            decided
                .entry(decision.candidate_id.as_str())
                .or_default()
                .push(decision.disposition);
        } else {
            tracing::warn!(
                candidate_id = decision.candidate_id,
                "ignoring a cleanup decision for a candidate this node didn't name"
            );
        }
    }
    ids.iter()
        .map(|id| match decided.get(id.as_str()).map(Vec::as_slice) {
            None | Some([]) => D::MissingKeep,
            Some([disposition]) => match NodeCleanupDisposition::try_from(*disposition) {
                Ok(NodeCleanupDisposition::Drop) => D::Drop,
                Ok(NodeCleanupDisposition::Keep) => D::Keep,
                Ok(
                    NodeCleanupDisposition::Unspecified | NodeCleanupDisposition::AlreadyUploaded,
                )
                | Err(_) => D::UnknownKeep,
            },
            Some(_) => D::DuplicateKeep,
        })
        .collect()
}

/// Count `disposition` and log it with the sandbox it was for.
fn record(sandbox_id: &str, disposition: AbandonedRestoreDisposition) {
    abandoned_restore_disposition(disposition);
    if disposition == AbandonedRestoreDisposition::Drop {
        tracing::warn!(
            sandbox_id,
            disposition = disposition.as_str(),
            "removed a restoring row a failed restore from a remote copy left, which the \
             control plane dropped and the node holds no file of"
        );
    } else {
        tracing::info!(
            sandbox_id,
            disposition = disposition.as_str(),
            "keeping a restoring row a failed restore from a remote copy left"
        );
    }
}

#[cfg(test)]
mod tests;
