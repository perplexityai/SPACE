//! Typed access to the `local_artifacts` table.
//!
//! This module is the sole entry point for all reads and writes of
//! `local_artifacts` rows. Callers do not import `crate::db` for
//! anything local-artifact-related; they go through [`LocalArtifacts`]
//! and the [`RestoreLease`] / [`DeleteLease`] handles it returns.
//!
//! ## State machine
//!
//! Each row carries a `state` column (migration 029) — one of
//! [`ArtifactState::Ready`], [`ArtifactState::Restoring`],
//! [`ArtifactState::Deleting`]. Rows are published in `Ready` and
//! transitioned via lease checkout:
//!
//! ```text
//!                publish (insert)
//!                     │
//!                     ▼
//!                  ready
//!                 /     \
//!     check_out  /       \ check_out
//!     _for_     /         \ _for_
//!     restore  /           \ delete
//!             ▼             ▼
//!         restoring      deleting
//!             │             │
//!     release │             │ commit
//!             │             ▼
//!             └─► ready   (row gone)
//!                            │
//!                       Drop │ (no commit)
//!                            ▼
//!          ready, or deleting once the bytes left local_path
//! ```
//!
//! `Restoring → Deleting` and `Deleting → Restoring` are never legal;
//! the CAS-based checkouts reject them as
//! [`CheckoutError::NotReady`].
//!
//! ## Why leases
//!
//! Operations that mutate `local_path` on disk (restore reads the
//! bytes, delete renames-and-removes the directory) must hold the
//! row in a transient non-`Ready` state so no concurrent operation
//! can race them. The lease handles encapsulate that contract:
//! checkout atomically CAS the row into the right state; the
//! caller's work happens with the lease held; an explicit
//! [`RestoreLease::release`] / [`DeleteLease::commit`] resolves the
//! transition; `Drop` rolls back best-effort if neither was called
//! (e.g. on a panic, an early `?` return or a failed restore), except
//! that a delete whose bytes have already left `local_path` stays
//! `deleting` for startup recovery to finish
//! ([`DeleteLease::mark_path_vacated`]). Process death (SIGKILL,
//! OOM, reboot) skips `Drop` entirely —
//! [`LocalArtifacts::recover_stuck_states`] runs at startup to
//! resolve rows stranded in a non-`Ready` state.
//!
//! ## Reaper interaction
//!
//! The reaper's guarded checkout validates pin and activity evidence in the
//! same transaction as delete admission. It shares the `local_path` safety
//! gate with explicit deletion, whose semantics do not require idle time.

use std::path::Path;
use std::sync::{Arc, Mutex};

use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId, SnapshotName};

use crate::db::LocalArtifactRow;
use crate::db::local_artifact_leases as leases;
pub(crate) use crate::db::local_artifact_leases::NamedArtifactPublication;
pub(crate) use crate::db::local_artifact_leases::{ArtifactState, PendingBackup};

/// Reason a checkout (restore or delete) failed.
#[derive(Debug, thiserror::Error)]
pub enum CheckoutError {
    #[error("local artifact {0} is pinned by a sandbox; refusing deletion")]
    Pinned(LocalArtifactId),
    #[error("local artifact {0} not found")]
    NotFound(LocalArtifactId),
    /// Named-snapshot lookup found no row for `(sandbox_id,
    /// snapshot_name)`. Distinct from [`Self::NotFound`] because at
    /// this point there is no artifact id to report.
    #[error("no local artifact for sandbox {sandbox_id} snapshot {snapshot_name}")]
    NamedNotFound {
        sandbox_id: String,
        snapshot_name: SnapshotName,
    },
    #[error("local artifact {id} is in state {state}, cannot check out")]
    NotReady {
        id: LocalArtifactId,
        state: ArtifactState,
    },
    /// Delete-only: refused because more than one `local_artifacts`
    /// row points at this `local_path`. Acting would corrupt the
    /// live sandbox's bytes. The deeper fix (publish must dedupe) is
    /// tracked separately; this is the defensive shield.
    #[error(
        "local artifact {id} shares local_path with {sibling_count} other row(s); refusing to act"
    )]
    SharedLocalPath {
        id: LocalArtifactId,
        sibling_count: u64,
    },
    /// The DB row's `state` column did not parse to a known
    /// [`ArtifactState`] value. The CHECK constraint should make
    /// this unreachable; if it ever fires, it indicates table
    /// corruption or a migration drift and the caller is expected
    /// to surface it loudly.
    #[error("local artifact {id} has unrecognized state value {raw_state:?}")]
    CorruptState {
        id: LocalArtifactId,
        raw_state: String,
    },
    #[error("database error: {0}")]
    Db(#[from] crate::db::Error),
}

impl CheckoutError {
    /// The artifact is held, so deleting its bytes would take them from under
    /// another owner: a pin or a checkout, which a later retry can outlast, or
    /// a second row at the same path, a catalog conflict that retrying does not
    /// clear.
    pub(crate) fn is_in_use(&self) -> bool {
        match self {
            Self::Pinned(_) | Self::NotReady { .. } | Self::SharedLocalPath { .. } => true,
            Self::NotFound(_)
            | Self::NamedNotFound { .. }
            | Self::CorruptState { .. }
            | Self::Db(_) => false,
        }
    }
}

/// How [`LocalArtifacts::delete_named_snapshot`] ended.
#[derive(Debug)]
pub(crate) enum NamedSnapshotDelete {
    /// `local_path` is gone. Its row, if one was published, is deleted, or
    /// stays `deleting` for startup recovery when that commit failed.
    /// `staging` is where a catalogued snapshot's bytes now wait, once nothing
    /// owns them: the caller deletes it with `snapshot_gc::delete_gc_staging`
    /// after releasing its locks, and the reaper's orphan sweep deletes what
    /// that leaves. It is `None` when nothing was at `local_path`, when the
    /// snapshot had no row, and when a failed row delete left the row owning
    /// the staging for startup recovery.
    Deleted { staging: Option<String> },
    /// The row refused deletion, so the bytes were left alone.
    Refused(CheckoutError),
    /// The row's `local_path` is not the path the caller deletes, so the
    /// bytes were left alone and the row is `ready` again.
    PathDiffers { local_path: String },
    /// The bytes are still at `local_path`: the rename to GC staging failed
    /// and the row is `ready` again, or the byte delete of a snapshot without
    /// a row failed.
    BytesNotDeleted(tonic::Status),
}

/// Why [`DeleteLease::commit_through_gc_staging`] did not finish.
#[derive(Debug, thiserror::Error)]
pub(crate) enum GcStagingError {
    /// The bytes are still at `local_path`, and the row is `ready` again.
    #[error("rename to GC staging: {0}")]
    Rename(std::io::Error),
    /// The bytes left `local_path`, but the row delete failed, so the row
    /// stays `deleting` for startup recovery.
    #[error("delete row after GC staging: {0}")]
    Commit(crate::db::Error),
}

#[derive(Clone, Copy)]
pub(crate) struct GcEligibility {
    pub now_secs: u64,
    pub idle_secs: u64,
    pub grace_secs: u64,
}

pub(crate) enum GcDeleteCheckout {
    Leased(DeleteLease),
    Pinned,
    Recent,
    Unbacked,
}

/// All `local_artifacts` operations route through this handle. The
/// underlying connection is the same `crate::db::SharedConnection`
/// that drives the rest of sbx-mgr's SQLite state, so transactions
/// here serialize against every other path that touches that
/// connection.
#[derive(Clone)]
pub struct LocalArtifacts {
    db: crate::db::SharedConnection,
    orphan_scan: Arc<Mutex<OrphanScan>>,
}

#[derive(Clone, Copy)]
struct OrphanScan {
    next: i64,
    through: Option<i64>,
}

impl Default for OrphanScan {
    fn default() -> Self {
        Self {
            next: i64::MIN,
            through: None,
        }
    }
}

impl LocalArtifacts {
    pub fn new(db: crate::db::SharedConnection) -> Self {
        Self {
            db,
            orphan_scan: Arc::new(Mutex::new(OrphanScan::default())),
        }
    }

    /// Read-only fetch by `local_artifact_id`. Does **not** change
    /// state; use [`Self::check_out_for_restore`] before reading the
    /// artifact's `local_path` bytes if the read is part of a
    /// long-lived lifecycle operation (e.g. restore).
    pub fn get(
        &self,
        local_artifact_id: LocalArtifactId,
    ) -> crate::db::Result<Option<LocalArtifactRow>> {
        let conn = self.db_conn()?;
        crate::db::read::local_artifact(
            &conn,
            crate::db::read::LocalArtifactKey::Id(local_artifact_id),
        )
    }

    /// Read-only fetch by `(sandbox_id, snapshot_name)` for the
    /// named-snapshot origin.
    pub fn get_named(
        &self,
        sandbox_id: &str,
        snapshot_name: &SnapshotName,
    ) -> crate::db::Result<Option<LocalArtifactRow>> {
        let conn = self.db_conn()?;
        crate::db::read::local_artifact(
            &conn,
            crate::db::read::LocalArtifactKey::Named {
                sandbox_id,
                snapshot_name,
            },
        )
    }

    /// Every sandbox whose **current lifecycle artifact** this node cannot
    /// prove is backed up.
    ///
    /// Scoped to the pin, not to the disk. Two kinds of unbacked local
    /// bytes are deliberately outside it, because the control-plane queue
    /// this feeds (`node_local_backup_pending`, in
    /// `db/postgres/20261002070625_baseline.up.sql`) is
    /// keyed `PRIMARY KEY (node_id, sandbox_id)` and so holds one artifact
    /// per sandbox: a suspended sandbox carrying **no** pin
    /// (`sandbox_eviction::LocalEvidence::Unpinned`), and `snapshot`-origin
    /// named snapshots whose upload is still in flight. Both are states
    /// sbx-mgr's own reapers protect, so a caller must not read this as
    /// "nothing else on this disk matters".
    ///
    /// Not reporting them does not risk releasing a node over them: the
    /// drain gate is a separate predicate over `sandboxes`
    /// (`drain_gate_blocker_pairs`, `... AND NOT
    /// snapshot_durable_for_source_release(s)`), and with no ready snapshot
    /// an unpinned row is not durable and holds the node. The exposure is
    /// the opposite one — a node held by rows no queue-driven pass
    /// enumerates for backup, so the drain parks. The controller side owns
    /// that: with the queue in use it still reads the history statement and
    /// enumerates the rows the queue does not name.
    ///
    /// Three cases produce a row, and only the first is the ordinary one:
    ///
    /// * the pinned artifact exists and has no `backup_completed_at` stamp;
    /// * the pin names a `local_artifacts` row that is **gone**;
    /// * the pin names a row owned by a **different** sandbox.
    ///
    /// The last two are why the join is a LEFT join driven from
    /// `sandboxes`. An inner join would omit exactly those sandboxes from a
    /// report that claims to be the node's whole answer for the artifacts
    /// it does cover, and the drain would then release the node over bytes
    /// nobody could account for. Reporting them only ever *adds* a
    /// candidate: the drain re-applies the authoritative durability
    /// predicate to every row, so a pin whose bytes really are durable
    /// still clears.
    ///
    /// `sandbox_eviction::gather_local_evidence` reaches the same verdict
    /// on both: its lookup is keyed on the same `(local_artifact_id,
    /// sandbox_id)` pair, and either mismatch becomes `PinnedRowMissing`,
    /// which refuses to evict. The two diverge only on an identity that
    /// will not parse — and they do not read it from the same columns:
    /// eviction passes the pin through as an opaque string and parses the
    /// artifact row's own `local_artifact_id` / `artifact_kind`, while
    /// this query parses the sandbox row's two pin columns. The
    /// difference in outcome is deliberate either way. Eviction degrades
    /// that one sandbox to `PinnedRowMissing`; this call fails outright,
    /// because a per-sandbox decision can afford to degrade per sandbox
    /// while a whole-node report cannot be wrong about one row and still
    /// claim to be the node's answer.
    ///
    /// Dangling pins stay rare rather than routine: the snapshot GC's
    /// second criterion is "not pinned to a live instance", filtered by its
    /// planner and re-checked in `snapshot_gc::execute_one`. That re-check
    /// sits deliberately *outside* the delete lease — pin status lives on
    /// `sandboxes`, not on the artifact row, so the lease cannot cover it —
    /// which narrows the window rather than closing it. One more reason to
    /// report the state than to drop it.
    ///
    /// The stamp is the node's own evidence, so this over-reports one
    /// class it cannot see past: a **restored** artifact.
    /// `db::publish_restored_suspended_artifact` inserts the row with no
    /// `backup_completed_at`, so a restored sandbox enters this set even
    /// though the backup it was restored *from* is durable.
    ///
    /// It can leave again without a re-suspend, but only sometimes:
    /// `snapshot_upload_jobs::backfill_backup_completed_markers` re-stamps
    /// from completed upload-job payloads keyed on `local_artifact_id`
    /// alone, and a restore reuses the id from the backup's metadata
    /// sidecar, so a restore landing back on the node that produced the
    /// backup is re-stamped if that job row survives pruning. A cross-node
    /// restore, or one whose job row is gone, stays reported until it is
    /// re-suspended and re-uploaded. It
    /// resolves on the reader's side rather than here: the restore reuses
    /// the artifact id carried in the backup's metadata sidecar
    /// (`recovery_cross_node::transition_restored_sandbox_to_suspended_parts`
    /// passes `meta.local_artifact_id`), so a ready `snapshots` row for
    /// that exact id already exists and the durability predicate clears
    /// it. `sandbox_eviction` resolves the same gap the same way, by
    /// asking the cluster (`PreDecision::ProvePinned`). The cost is
    /// volume, not correctness: on a restore-heavy node this set is larger
    /// than the in-flight backup count, so queue depth is a weaker signal
    /// than it looks.
    ///
    /// Identity comes from the pin columns, not the artifact row — in two
    /// of the three cases there is no artifact row to read. The two agree
    /// whenever both exist: every publish path writes the row and the pin
    /// in one `immediate_transaction` with the same kind.
    ///
    /// At most one row per sandbox, because `local_artifact_id` is the
    /// artifact table's primary key. That is what the queue's
    /// `PRIMARY KEY (node_id, sandbox_id)` needs from this surface — a
    /// report naming one sandbox twice could not be stored.
    ///
    /// A named snapshot cannot reach the pin because no publish path puts
    /// it there — `db::publish_named_local_artifact` inserts the artifact
    /// and deliberately leaves `current_local_artifact_id` alone. (Migration
    /// 026's CHECK is a weaker, separate guarantee: it constrains the
    /// sandbox row's own `current_local_artifact_origin` label, and nothing
    /// couples that column to `local_artifacts.artifact_origin`.)
    ///
    /// A pin that does not decode fails the whole call. Skipping it would
    /// hand the caller a set that looks complete and is short by exactly
    /// the artifact nobody can name; a failure instead leaves the caller
    /// with no report, which every consumer already has to handle.
    pub fn list_pending_backups(&self) -> crate::db::Result<Vec<PendingBackup>> {
        let conn = self.db_conn()?;
        crate::db::scan::pending_backups(&conn)
    }

    /// Inventory-only observation. Callers must still acquire a checkout before
    /// using the bytes; publication state may change after this read.
    pub(crate) fn list_named_publications(
        &self,
        sandbox_id: &str,
    ) -> Result<Vec<NamedArtifactPublication>, crate::db::inventory_read::InventoryReadError> {
        let conn = self.db_conn()?;
        crate::db::read::sandbox_view(&conn, sandbox_id)
            .artifacts()
            .named()
    }

    /// Mark the artifact's remote backup as durably completed. This
    /// local marker lets eviction and GC prove backup durability
    /// without another cluster API request.
    pub fn mark_backup_completed(
        &self,
        local_artifact_id: LocalArtifactId,
    ) -> crate::db::Result<()> {
        let conn = self.db_conn()?;
        crate::db::mark_local_artifact_backup_completed(&conn, &local_artifact_id.to_string())
    }

    /// Publish a stopped-sandbox disk artifact. INSERTs the row in
    /// `Ready` and atomically flips the sandbox row to `Stopped`
    /// with the new artifact pinned, provided the row still carries
    /// `expected_execution`, the execution the caller read (see
    /// `crate::db::publish_stopped_artifact` for when an earlier id comes back).
    pub fn publish_stopped(
        &self,
        sandbox_id: &str,
        expected_execution: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
        local_artifact_id: LocalArtifactId,
        local_path: &str,
    ) -> crate::db::Result<()> {
        let conn = self.db_conn()?;
        crate::db::publish_stopped_artifact(
            &conn,
            sandbox_id,
            expected_execution,
            local_artifact_id,
            local_path,
        )
    }

    /// Publish a named user snapshot. INSERTs the row in `Ready`;
    /// does NOT touch the sandbox row's pin (named snapshots are
    /// orthogonal to `current_local_artifact_id`).
    pub fn publish_named_snapshot(
        &self,
        sandbox_id: &str,
        local_artifact_id: LocalArtifactId,
        artifact_kind: ArtifactKind,
        snapshot_name: &SnapshotName,
        local_path: &str,
    ) -> crate::db::Result<()> {
        let conn = self.db_conn()?;
        crate::db::publish_named_local_artifact(
            &conn,
            sandbox_id,
            local_artifact_id,
            artifact_kind,
            snapshot_name,
            local_path,
        )
    }

    /// Legacy adoption path: when a Suspended sandbox row exists
    /// without `current_local_artifact_id` and on-disk files are
    /// present, retroactively assign the artifact id and pin it.
    /// Used by the restore-from-suspended code path for pre-026
    /// sandboxes.
    pub fn adopt_suspended(
        &self,
        sandbox_id: &str,
        local_artifact_id: LocalArtifactId,
        local_path: &str,
    ) -> crate::db::Result<bool> {
        let conn = self.db_conn()?;
        crate::db::adopt_suspended_local_artifact(&conn, sandbox_id, local_artifact_id, local_path)
    }

    /// Legacy adoption path for background repair. It pins the current
    /// suspended bytes without changing the sandbox's idle timestamp.
    pub fn adopt_suspended_preserving_updated_at(
        &self,
        sandbox_id: &str,
        local_artifact_id: LocalArtifactId,
        local_path: &str,
    ) -> crate::db::Result<bool> {
        let conn = self.db_conn()?;
        crate::db::adopt_suspended_local_artifact_preserving_updated_at(
            &conn,
            sandbox_id,
            local_artifact_id,
            local_path,
        )
    }

    /// Replace an already-`Suspended` row's local suspend pin after in-place
    /// remote staging overwrote `{id}/snapshot`.
    pub fn repin_staged_suspended(
        &self,
        sandbox_id: &str,
        local_artifact_id: Option<LocalArtifactId>,
        local_path: &str,
    ) -> crate::db::Result<()> {
        let conn = self.db_conn()?;
        crate::db::repin_staged_suspended_local_artifact(
            &conn,
            sandbox_id,
            local_artifact_id,
            local_path,
        )
    }

    /// Atomically CAS `state = 'ready' → 'restoring'` on the named
    /// row. Returns a [`RestoreLease`] on success; the artifact is
    /// held in `Restoring` until the lease is released or dropped.
    ///
    /// Errors:
    /// - [`CheckoutError::NotFound`]: no such row.
    /// - [`CheckoutError::NotReady`]: row is in `Restoring` or
    ///   `Deleting` — someone else holds it.
    pub fn check_out_for_restore(
        &self,
        local_artifact_id: LocalArtifactId,
    ) -> Result<RestoreLease, CheckoutError> {
        let conn = self.db_conn()?;
        let tx = crate::db::Transaction::immediate(&conn)?;
        let id_str = local_artifact_id.to_string();
        let row = leases::artifact_path_and_state(&tx, &id_str)?;
        let Some((local_path, state)) = row else {
            return Err(CheckoutError::NotFound(local_artifact_id));
        };
        let Ok(state) = state.parse::<ArtifactState>() else {
            return Err(CheckoutError::CorruptState {
                id: local_artifact_id,
                raw_state: state,
            });
        };
        if state != ArtifactState::Ready {
            return Err(CheckoutError::NotReady {
                id: local_artifact_id,
                state,
            });
        }
        // CAS — only flip if still ready. If a concurrent path won
        // the race between the SELECT and the UPDATE, the UPDATE
        // affects 0 rows and we surface NotReady.
        let changed = leases::mark_artifact_restoring(&tx, &id_str)?;
        if changed == 0 {
            return Err(CheckoutError::NotReady {
                id: local_artifact_id,
                state: ArtifactState::Restoring,
            });
        }
        tx.commit()?;
        drop(conn);
        Ok(RestoreLease {
            id: local_artifact_id,
            local_path,
            db: self.db.clone(),
            released: false,
        })
    }

    /// Atomically CAS `state = 'ready' → 'deleting'` on the named
    /// row, after enforcing the shared-`local_path` safety gate.
    /// Returns a [`DeleteLease`] on success.
    ///
    /// Errors include [`CheckoutError::SharedLocalPath`] when more
    /// than one row points at the same `local_path`; that's the
    /// defensive shield against successive suspended artifacts reusing a
    /// per-sandbox path.
    pub fn check_out_for_delete(
        &self,
        local_artifact_id: LocalArtifactId,
    ) -> Result<DeleteLease, CheckoutError> {
        let conn = self.db_conn()?;
        let tx = crate::db::Transaction::immediate(&conn)?;
        let local_path = Self::checkout_delete_in_transaction(&tx, local_artifact_id)?;
        tx.commit()?;
        drop(conn);
        Ok(DeleteLease {
            id: local_artifact_id,
            local_path,
            db: self.db.clone(),
            on_drop: DeleteDrop::RollBack,
        })
    }

    /// Eligibility and Ready→Deleting share a write transaction. A restore
    /// cannot release back to Ready and refresh activity between those checks.
    pub(crate) fn check_out_for_gc(
        &self,
        local_artifact_id: LocalArtifactId,
        sandbox_id: &str,
        eligibility: GcEligibility,
    ) -> Result<GcDeleteCheckout, CheckoutError> {
        let conn = self.db_conn()?;
        let tx = crate::db::Transaction::immediate(&conn)?;
        let row = leases::gc_checkout_evidence(&tx, &local_artifact_id.to_string(), sandbox_id)?;
        let Some((created_at, touched_at, pinned, backed_up)) = row else {
            return Err(CheckoutError::NotFound(local_artifact_id));
        };
        if pinned {
            return Ok(GcDeleteCheckout::Pinned);
        }
        if !backed_up {
            return Ok(GcDeleteCheckout::Unbacked);
        }
        let created_at = created_at.unsigned();
        let touched_at = touched_at.unsigned();
        if eligibility.now_secs.saturating_sub(touched_at) < eligibility.idle_secs
            || eligibility
                .now_secs
                .saturating_sub(created_at.max(touched_at))
                < eligibility.grace_secs
        {
            return Ok(GcDeleteCheckout::Recent);
        }
        let local_path = Self::checkout_delete_in_transaction(&tx, local_artifact_id)?;
        tx.commit()?;
        drop(conn);
        Ok(GcDeleteCheckout::Leased(DeleteLease {
            id: local_artifact_id,
            local_path,
            db: self.db.clone(),
            on_drop: DeleteDrop::RollBack,
        }))
    }

    fn checkout_delete_in_transaction(
        tx: &crate::db::Transaction<'_>,
        local_artifact_id: LocalArtifactId,
    ) -> Result<String, CheckoutError> {
        let id_str = local_artifact_id.to_string();
        // The IMMEDIATE transaction serializes pin changes with checkout for
        // every deleter, including named-snapshot deletion outside GC.
        let pinned = leases::artifact_is_pinned(tx, &id_str)?;
        if pinned {
            return Err(CheckoutError::Pinned(local_artifact_id));
        }
        let row = leases::artifact_path_and_state(tx, &id_str)?;
        let Some((local_path, state)) = row else {
            return Err(CheckoutError::NotFound(local_artifact_id));
        };
        let Ok(state) = state.parse::<ArtifactState>() else {
            return Err(CheckoutError::CorruptState {
                id: local_artifact_id,
                raw_state: state,
            });
        };
        if state != ArtifactState::Ready {
            return Err(CheckoutError::NotReady {
                id: local_artifact_id,
                state,
            });
        }
        // Shared-path safety gate. The reaper's old plan-time
        // check moved here so DeleteSnapshots gets it too.
        let path_count = leases::count_artifacts_at_path(tx, &local_path)?;
        if path_count != 1 {
            return Err(CheckoutError::SharedLocalPath {
                id: local_artifact_id,
                sibling_count: path_count.saturating_sub(1),
            });
        }
        let changed = leases::mark_artifact_deleting(tx, &id_str)?;
        if changed == 0 {
            return Err(CheckoutError::NotReady {
                id: local_artifact_id,
                state: ArtifactState::Deleting,
            });
        }
        Ok(local_path)
    }

    /// `check_out_for_delete` keyed by `(sandbox_id, snapshot_name)`
    /// — the lookup shape DeleteSnapshots uses. Returns
    /// [`CheckoutError::NamedNotFound`] if no row matches.
    pub fn check_out_named_for_delete(
        &self,
        sandbox_id: &str,
        snapshot_name: &SnapshotName,
    ) -> Result<DeleteLease, CheckoutError> {
        let id = {
            let conn = self.db_conn()?;
            let row = crate::db::read::local_artifact(
                &conn,
                crate::db::read::LocalArtifactKey::Named {
                    sandbox_id,
                    snapshot_name,
                },
            )?;
            match row {
                Some(r) => r.local_artifact_id,
                None => {
                    return Err(CheckoutError::NamedNotFound {
                        sandbox_id: sandbox_id.to_string(),
                        snapshot_name: snapshot_name.clone(),
                    });
                }
            }
        };
        self.check_out_for_delete(id)
    }

    /// Delete a named snapshot at `delete_path` the way the snapshot reaper
    /// deletes an artifact (`snapshot_gc::execute_one`): check its row out,
    /// rename `local_path` to its GC staging sibling and delete the row
    /// ([`DeleteLease::commit_through_gc_staging`]), and return the staging
    /// for the caller to delete once its locks are released. Node-manager
    /// deletes some trees entry by entry, so a failed delete can leave part of
    /// one behind; the rename keeps such a tree away from `local_path`, and
    /// the reaper's orphan sweep finishes it.
    ///
    /// A row that refuses checkout, or whose `local_path` is not
    /// `delete_path`, keeps its bytes. A failed rename keeps them too and
    /// returns the row to `ready`; a rename that finds nothing at
    /// `local_path` deletes the row. A snapshot without a row (older
    /// snapshots predate the catalog) has no id to stage under, so
    /// `delete_in_place` deletes it, under the caller's locks as before, and
    /// for it `NotFound` counts as deleted. `delete_in_place` runs only then.
    ///
    /// Callers run this to completion. DeleteSnapshots is a state-writer RPC,
    /// and restart admission runs its handler on a tracked task that a client
    /// deadline or disconnect does not cancel (`service::restart_admission`);
    /// a retention tick is not dropped mid-delete. Only a panic or a runtime
    /// shutdown drops the lease between the rename and the row delete, and
    /// then the row stays `deleting` for startup recovery.
    pub(crate) async fn delete_named_snapshot(
        &self,
        sandbox_id: &str,
        snapshot_name: &str,
        delete_path: &str,
        delete_in_place: impl Future<Output = Result<(), tonic::Status>>,
    ) -> NamedSnapshotDelete {
        // A name that does not parse can have no row.
        let lease = match SnapshotName::parse(snapshot_name.to_string()) {
            Ok(name) => match self.check_out_named_for_delete(sandbox_id, &name) {
                Ok(lease) if lease.local_path() != delete_path => {
                    let local_path = lease.local_path().to_owned();
                    if let Err(error) = lease.roll_back() {
                        tracing::warn!(sandbox_id, snapshot_name, %error,
                            "snapshot publication path differs; failed to roll back local artifact row");
                    }
                    return NamedSnapshotDelete::PathDiffers { local_path };
                }
                Ok(lease) => Some(lease),
                Err(CheckoutError::NotFound(_) | CheckoutError::NamedNotFound { .. }) => None,
                Err(error) => return NamedSnapshotDelete::Refused(error),
            },
            Err(_) => None,
        };
        let Some(lease) = lease else {
            return match delete_in_place.await {
                Ok(()) => NamedSnapshotDelete::Deleted { staging: None },
                Err(status) if status.code() == tonic::Code::NotFound => {
                    NamedSnapshotDelete::Deleted { staging: None }
                }
                Err(status) => NamedSnapshotDelete::BytesNotDeleted(status),
            };
        };
        // The reaper runs the rename and the row delete on the blocking pool
        // too. A task that never ran dropped its lease before the rename, which
        // returned the row to `ready`.
        let staged =
            match tokio::task::spawn_blocking(move || lease.commit_through_gc_staging()).await {
                Ok(staged) => staged,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(error) => {
                    return NamedSnapshotDelete::BytesNotDeleted(tonic::Status::unavailable(
                        format!("snapshot delete did not run: {error}"),
                    ));
                }
            };
        match staged {
            Ok(staging) => NamedSnapshotDelete::Deleted { staging },
            Err(error @ GcStagingError::Rename(_)) => {
                tracing::warn!(sandbox_id, snapshot_name, %error,
                    "snapshot bytes were not moved aside; local artifact row returned to 'ready'");
                NamedSnapshotDelete::BytesNotDeleted(tonic::Status::internal(error.to_string()))
            }
            // The row still owns the staging, so it waits for startup recovery
            // to delete the row and the sweep to delete the staging.
            Err(error @ GcStagingError::Commit(_)) => {
                tracing::warn!(sandbox_id, snapshot_name, %error,
                    "moved snapshot bytes aside but failed to remove local artifact row; startup recovery finishes it");
                NamedSnapshotDelete::Deleted { staging: None }
            }
        }
    }

    /// Crash recovery for rows stranded in a non-`Ready` state.
    /// Lease `Drop` rollback only runs on a live process; SIGKILL,
    /// OOM, or a node reboot skips it and leaves rows stuck in
    /// `restoring`/`deleting` forever (the reaper pins non-ready
    /// rows, so a stuck row is never reclaimed). Call once at
    /// startup, before any lease can be handed out.
    ///
    /// Decision per state:
    ///
    /// - `restoring` → reset to `ready`. A restore only reads the
    ///   artifact's bytes; whatever the crash interrupted, the disk
    ///   contents are intact.
    /// - `deleting` → decide by disk state. The delete sequence is
    ///   checkout → `rename(local_path, <parent>/.gc-pending-<id>)`
    ///   → row DELETE, so (an earlier version staged at
    ///   `<local_path>.gc-pending-<id>`, which counts as staging too):
    ///     - original path present and no staging dir → crash was
    ///       before the rename; the bytes are intact → reset to
    ///       `ready`.
    ///     - staging dir present, or neither path present → the
    ///       rename already happened (or the dir was already gone
    ///       at rename time) → finish the delete by removing the
    ///       row. Resetting to `ready` here would advertise an
    ///       artifact whose `local_path` no longer exists — and the
    ///       row would dangle indefinitely if the reaper never
    ///       selects it again (disabled, or under budget). The
    ///       staging dir itself is the orphan sweep's job, after
    ///       this transaction confirms the artifact remains unpinned.
    ///     - historical pinned rows with missing or ambiguous paths
    ///       retain `deleting` and their evidence. Never invent Ready
    ///       from a pin: adoption can reuse an existing artifact ID.
    ///       Explicit restore or cleanup owns progress; this recovery
    ///       does not promise an automatic repair deadline.
    pub fn recover_stuck_states(&self) -> crate::db::Result<StuckStateRecovery> {
        let conn = self.db_conn()?;
        let tx = crate::db::Transaction::immediate(&conn)?;
        let restoring_reset = leases::reset_restoring_artifacts(&tx)?;
        let stuck_deleting = leases::list_deleting_artifacts(&tx)?;
        let mut deleting_rolled_back = 0usize;
        let mut deleting_finished = 0usize;
        let mut deleting_deferred = 0usize;
        for (id, local_path) in stuck_deleting {
            let staging = gc_pending_staging_path(&local_path, &id);
            let legacy_staging = legacy_gc_pending_staging_path(&local_path, &id);
            let (original_present, staging_present) = match (
                std::path::Path::new(&local_path).try_exists(),
                std::path::Path::new(&staging).try_exists(),
                legacy_staging_exists(&legacy_staging),
            ) {
                (Ok(original), Ok(staging), Ok(legacy)) => (original, staging || legacy),
                (original, staging, legacy) => {
                    tracing::warn!(artifact_id = %id, ?original, ?staging, ?legacy,
                        "retaining deleting artifact with unreadable recovery paths");
                    deleting_deferred += 1;
                    continue;
                }
            };
            let pinned = leases::artifact_is_pinned(&tx, &id)?;
            if original_present && !staging_present {
                leases::roll_back_deleting_artifact(&tx, &id)?;
                deleting_rolled_back += 1;
            } else if pinned {
                tracing::warn!(artifact_id = %id, original_present, staging_present,
                    "retaining pinned deleting artifact evidence; explicit restore or cleanup required");
                deleting_deferred += 1;
            } else {
                leases::delete_deleting_artifact(&tx, &id)?;
                deleting_finished += 1;
            }
        }
        tx.commit()?;
        Ok(StuckStateRecovery {
            restoring_reset,
            deleting_rolled_back,
            deleting_finished,
            deleting_deferred,
        })
    }

    /// GC staging is disposable only after both its registry and pin are gone.
    /// Retain rows in every state, including historical deletion conflicts.
    pub(crate) fn gc_staging_is_unowned(&self, id: LocalArtifactId) -> crate::db::Result<bool> {
        let conn = self.db_conn()?;
        crate::db::read::local_artifact_unowned(&conn, id)
    }

    /// Examine at most `max_records` raw rows, advancing past owned, present,
    /// malformed, or unreadable entries. A fixed rowid ceiling makes each sweep
    /// finite under insertion churn; retained rows are reconsidered after wrap.
    /// Probes and guarded deletion retain the same immediate transaction.
    pub fn prune_missing_orphan_rows(&self, max_records: usize) -> crate::db::Result<usize> {
        if max_records == 0 {
            return Ok(0);
        }

        let conn = self.db_conn()?;
        let mut cursor = self.orphan_scan.lock().map_err(|error| {
            crate::db::Error::poisoned(format!("artifact scan mutex poisoned: {error}"))
        })?;
        let mut scan = *cursor;
        let tx = crate::db::Transaction::immediate(&conn)?;
        if scan.through.is_none() {
            scan.through = leases::max_artifact_rowid(&tx)?;
        }
        let Some(through) = scan.through else {
            return Ok(0);
        };
        let rows = leases::orphan_scan_rows(
            &tx,
            scan.next,
            through,
            i64::try_from(max_records).unwrap_or(i64::MAX),
        )?;
        let mut deleted = 0usize;
        let examined = rows.len();
        for (rowid, decoded) in rows {
            scan.next = rowid.saturating_add(1);
            if rowid == through {
                scan = OrphanScan::default();
            }
            let (id, local_path, owned) = match decoded {
                Ok(row) => row,
                Err(error) => {
                    tracing::warn!(rowid, %error, "preserving malformed local artifact metadata");
                    continue;
                }
            };
            if owned {
                continue;
            }
            match Path::new(&local_path).try_exists() {
                Ok(false) => {}
                Ok(true) => continue,
                Err(error) => {
                    tracing::warn!(artifact_id = %id, %error, "preserving local artifact with unreadable path");
                    continue;
                }
            }
            deleted += leases::delete_orphan_artifact_row(&tx, &id)?;
        }
        if examined < max_records {
            scan = OrphanScan::default();
        }
        tx.commit()?;
        *cursor = scan;
        Ok(deleted)
    }

    fn db_conn(&self) -> crate::db::Result<crate::db::ConnectionGuard<'_>> {
        self.db.lock().map_err(|error| {
            crate::db::Error::poisoned(format!("database mutex poisoned: {error}"))
        })
    }
}

/// Outcome of [`LocalArtifacts::recover_stuck_states`], for the
/// caller's startup log line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StuckStateRecovery {
    /// `restoring` rows reset to `ready`.
    pub restoring_reset: usize,
    /// `deleting` rows rolled back to `ready` (original bytes intact).
    pub deleting_rolled_back: usize,
    /// `deleting` rows whose delete was finished (row removed; bytes
    /// already renamed away or gone).
    pub deleting_finished: usize,
    /// Ambiguous, unreadable, or missing pinned evidence retained for repair.
    pub deleting_deferred: usize,
}

impl StuckStateRecovery {
    pub fn total(&self) -> usize {
        self.restoring_reset
            + self.deleting_rolled_back
            + self.deleting_finished
            + self.deleting_deferred
    }
}

/// Active checkout of an artifact in `Restoring` state. Holding this
/// lease prevents concurrent reaps and prevents another restore
/// from racing. The artifact's `local_path` is exposed via
/// [`Self::local_path`] for read-only use.
///
/// On drop without an explicit [`Self::release`], the lease attempts
/// a best-effort rollback to `Ready`. A failure there logs and
/// leaves the row in `Restoring` — the next restore attempt will
/// surface it as `NotReady` and an operator can recover manually.
pub struct RestoreLease {
    id: LocalArtifactId,
    local_path: String,
    db: crate::db::SharedConnection,
    released: bool,
}

impl RestoreLease {
    pub fn id(&self) -> LocalArtifactId {
        self.id
    }

    pub fn local_path(&self) -> &str {
        &self.local_path
    }

    /// Explicitly release the lease, transitioning `Restoring →
    /// Ready` **and** bumping `last_touched_at` to now. The touch is
    /// part of the release semantics: a successful restore (or any
    /// other operation that held the lease) means the artifact has
    /// just been used, so the reaper's idle clock should reset from
    /// this point. Prefer this over relying on `Drop` after a successful
    /// operation, so failures surface as `Result` instead of being
    /// swallowed, and so the idle-clock reset actually happens. A restore
    /// that fails drops the lease instead, so it does not touch.
    pub fn release(mut self) -> crate::db::Result<()> {
        let result = self.release_with_touch();
        self.released = true;
        result
    }

    fn release_with_touch(&self) -> crate::db::Result<()> {
        let conn = lock_db(&self.db)?;
        leases::release_restoring_artifact_with_touch(&conn, &self.id.to_string())?;
        Ok(())
    }

    /// Drop-path rollback. Restores `state = 'ready'` without
    /// bumping `last_touched_at` — Drop is the abort path (an early
    /// `?` or panic before `release()`, or a restore that returned an
    /// error), and the caller may not have actually read the
    /// artifact's bytes. The reaper's idle clock should reflect that.
    fn release_without_touch(&self) -> crate::db::Result<()> {
        let conn = lock_db(&self.db)?;
        leases::release_restoring_artifact(&conn, &self.id.to_string())?;
        Ok(())
    }
}

impl Drop for RestoreLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        if let Err(error) = self.release_without_touch() {
            tracing::warn!(
                local_artifact_id = %self.id,
                %error,
                "RestoreLease drop: failed to roll back state to 'ready'; row may be stuck in 'restoring' until manual intervention",
            );
        }
    }
}

/// Where a deleted artifact's bytes wait for removal: `.gc-pending-<id>` beside
/// `local_path`. The name has a fixed length, so a rename can stage a
/// `local_path` whose own name is as long as the filesystem allows. Startup
/// recovery and the reaper's orphan sweep recognize this shape and the
/// [`legacy_gc_pending_staging_path`] one; a name of either shape is internal,
/// never a snapshot ([`gc_staging_id`]).
pub(crate) fn gc_pending_staging_path(local_path: &str, id: impl std::fmt::Display) -> String {
    match local_path.trim_end_matches('/').rsplit_once('/') {
        Some((parent, _)) => format!("{parent}/{GC_PENDING_MARKER}{id}"),
        None => format!("{GC_PENDING_MARKER}{id}"),
    }
}

/// What every GC staging name contains, in either shape, just before the
/// artifact id.
pub(crate) const GC_PENDING_MARKER: &str = ".gc-pending-";

/// The artifact id a GC staging name was staged under, in either shape: the
/// whole name is `.gc-pending-<id>`, or it ends with `.gc-pending-<id>`. The
/// id must be spelled the way [`LocalArtifactId`]'s `Display` writes it, the
/// hyphenated lowercase UUID every staging rename and recovery probe uses.
/// The orphan sweep reclaims exactly the names this parses, so a name such as
/// `run.gc-pending-1`, or one whose id is uppercase or unhyphenated, stays an
/// ordinary snapshot.
pub(crate) fn gc_staging_id(name: &str) -> Option<LocalArtifactId> {
    let (_, suffix) = name.rsplit_once(GC_PENDING_MARKER)?;
    let id: LocalArtifactId = suffix.parse().ok()?;
    (id.to_string() == suffix).then_some(id)
}

/// Whether a directory name is GC staging, in either shape. Staging is
/// logically deleted bytes that only its deleter or the orphan sweep may
/// touch, so callers that list a sandbox's snapshots treat such a name as
/// internal.
pub(crate) fn is_gc_staging_name(name: &str) -> bool {
    gc_staging_id(name).is_some()
}

/// Whether `<local_path>.gc-pending-<id>` exists. That shape is 48 bytes longer
/// than `local_path`'s own name, so for a name of 208 bytes or more the path is
/// too long to exist, and the probe's ENAMETOOLONG means absent; treating it as
/// unreadable would defer the row on every restart. Every other error stays an
/// error.
fn legacy_staging_exists(legacy_staging: &str) -> std::io::Result<bool> {
    match std::path::Path::new(legacy_staging).try_exists() {
        Err(error) if error.kind() == std::io::ErrorKind::InvalidFilename => Ok(false),
        result => result,
    }
}

/// The staging shape before [`gc_pending_staging_path`] dropped the original
/// name, `<local_path>.gc-pending-<id>`. An earlier version may have left it
/// behind, so startup recovery still looks for it.
pub(crate) fn legacy_gc_pending_staging_path(
    local_path: &str,
    id: impl std::fmt::Display,
) -> String {
    format!("{local_path}{GC_PENDING_MARKER}{id}")
}

/// Active checkout of an artifact in `Deleting` state. The caller is
/// expected to perform any on-disk cleanup (rename, rmdir), record it with
/// [`Self::mark_path_vacated`], and then call [`Self::commit`] to remove the
/// row. Dropping the lease without commit best-effort rolls back the state to
/// `Ready` while the bytes are still at `local_path`, and otherwise leaves the
/// row `Deleting` for [`LocalArtifacts::recover_stuck_states`].
pub struct DeleteLease {
    id: LocalArtifactId,
    local_path: String,
    db: crate::db::SharedConnection,
    on_drop: DeleteDrop,
}

/// What dropping a [`DeleteLease`] does to its row.
#[derive(Clone, Copy)]
enum DeleteDrop {
    /// The bytes are still at `local_path`: roll back to `ready`.
    RollBack,
    /// The bytes may have left `local_path`, so a `ready` row could advertise
    /// a missing path: stay `deleting` until startup recovery decides from the
    /// disk.
    KeepDeleting,
    /// Committed or rolled back explicitly.
    Resolved,
}

impl DeleteLease {
    pub fn id(&self) -> LocalArtifactId {
        self.id
    }

    pub fn local_path(&self) -> &str {
        &self.local_path
    }

    /// Record that the bytes may no longer be at `local_path`: renamed
    /// away, deleted, or a delete is in flight. From here a dropped lease no
    /// longer rolls the row back to `ready`.
    pub fn mark_path_vacated(&mut self) {
        self.on_drop = DeleteDrop::KeepDeleting;
    }

    /// Rename the bytes to their GC staging sibling and record that they left
    /// `local_path`. Returns the staging path, or `None` when nothing was at
    /// `local_path`. On a rename error the bytes stay and a dropped lease
    /// returns the row to `ready`.
    pub(crate) fn vacate_to_gc_staging(&mut self) -> std::io::Result<Option<String>> {
        let staging = gc_pending_staging_path(&self.local_path, self.id);
        let present = match std::fs::rename(&self.local_path, &staging) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        self.mark_path_vacated();
        Ok(present.then_some(staging))
    }

    /// GC's delete after checkout: rename the bytes to their staging sibling
    /// ([`Self::vacate_to_gc_staging`]), then delete the row. Returns the
    /// staging path for the caller to delete through node-manager, or `None`
    /// when nothing was at `local_path`. On a rename error the bytes stay and
    /// the row returns to `ready`; on a row-delete error the row stays
    /// `deleting` and owns the staging until startup recovery.
    pub(crate) fn commit_through_gc_staging(mut self) -> Result<Option<String>, GcStagingError> {
        let staging = match self.vacate_to_gc_staging() {
            Ok(staging) => staging,
            Err(error) => {
                let id = self.id;
                if let Err(rollback) = self.roll_back() {
                    tracing::warn!(local_artifact_id = %id, error = %rollback,
                        "rename to GC staging failed; retrying the local artifact row rollback on drop");
                }
                return Err(GcStagingError::Rename(error));
            }
        };
        self.commit().map_err(GcStagingError::Commit)?;
        Ok(staging)
    }

    /// Return the row to `ready` because the bytes are still at `local_path`,
    /// surfacing a failure that `Drop` could only log; on failure `Drop`
    /// retries the rollback.
    pub fn roll_back(mut self) -> crate::db::Result<()> {
        self.on_drop = DeleteDrop::RollBack;
        let conn = lock_db(&self.db)?;
        leases::roll_back_deleting_artifact(&conn, &self.id.to_string())?;
        drop(conn);
        self.on_drop = DeleteDrop::Resolved;
        Ok(())
    }

    /// Finalize the delete by removing the row. The CAS condition
    /// `AND state = 'deleting'` makes this idempotent: a second
    /// commit (e.g. after rollback already ran) is a no-op rather
    /// than a foot-gun. A failure after [`Self::mark_path_vacated`]
    /// leaves the row `deleting` and is the caller's to report.
    pub fn commit(mut self) -> crate::db::Result<()> {
        let result = self.delete_row();
        if result.is_ok() || matches!(self.on_drop, DeleteDrop::KeepDeleting) {
            self.on_drop = DeleteDrop::Resolved;
        }
        result
    }

    fn delete_row(&self) -> crate::db::Result<()> {
        let conn = lock_db(&self.db)?;
        let deleted = leases::delete_deleting_artifact(&conn, &self.id.to_string())?;
        drop(conn);
        if deleted == 0 {
            tracing::warn!(
                local_artifact_id = %self.id,
                "DeleteLease commit: row was not in 'deleting' state (concurrent rollback?); no row removed",
            );
        }
        Ok(())
    }
}

impl Drop for DeleteLease {
    fn drop(&mut self) {
        match self.on_drop {
            DeleteDrop::RollBack => {}
            DeleteDrop::KeepDeleting => {
                tracing::warn!(
                    local_artifact_id = %self.id,
                    "DeleteLease drop: bytes may have left local_path; row stays 'deleting' until startup recovery",
                );
                return;
            }
            DeleteDrop::Resolved => return,
        }
        let conn = match lock_db(&self.db) {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(
                    local_artifact_id = %self.id,
                    %error,
                    "DeleteLease drop: failed to lock database for rollback; row stays 'deleting' until startup recovery",
                );
                return;
            }
        };
        if let Err(error) = leases::roll_back_deleting_artifact(&conn, &self.id.to_string()) {
            tracing::warn!(
                local_artifact_id = %self.id,
                %error,
                "DeleteLease drop: failed to roll back state to 'ready'; row stays 'deleting' until startup recovery",
            );
        }
    }
}

fn lock_db(db: &crate::db::SharedConnection) -> crate::db::Result<crate::db::ConnectionGuard<'_>> {
    db.lock()
        .map_err(|error| crate::db::Error::poisoned(format!("database mutex poisoned: {error}")))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod refusal_tests;
