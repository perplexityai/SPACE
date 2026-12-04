//! Postgres-backed implementation of [`super::SweeperSink`].
//!
//! Each method below calls `pplx_space_snapshot_store::orphan_locations` verbs:
//!
//! - [`SnapshotStorageDbStore::list_candidates`] — at the start of each full
//!   pass (`after.is_none()`), marks abandoned staged memory-drop locations in
//!   the sweeper's `scoped_bucket` whose lease aged past
//!   [`STAGED_LOCATION_ABANDON_AFTER`] as orphaned, then scans unowned
//!   `snapshot_storage_locations` rows (`orphaned_at IS NOT NULL AND snapshot_id IS NULL`)
//!   with an `EXISTS` check against `snapshot_storage_location_encrypted_fields`
//!   so each row carries a precomputed `has_encrypted_fields` flag. Ordered by
//!   `id` ASC with a cursor on `id > $after` so the reconciler can sweep past
//!   stuck rows without re-scanning the same prefix every tick.
//! - [`SnapshotStorageDbStore::delete_storage_location_if_orphan`] —
//!   conditional DELETE re-asserts `orphaned_at IS NOT NULL` under
//!   the row's lock. The `snapshot_storage_location_encrypted_fields`
//!   sidecar (when present) cascades via the FK declared in migration
//!   050.

use std::time::Duration;

use pplx_space_postgres_pool::{Db, DbError};
use uuid::Uuid;

use super::{SweepCandidate, SweeperSink};

/// How long an unowned, un-orphaned staged memory-drop location row must sit
/// without a renewal (`created_at`) before the sweeper marks it orphaned.
/// Live memory drops refresh their staged location every 20 seconds alongside
/// their seal or restore lease.
const STAGED_LOCATION_ABANDON_AFTER: Duration = Duration::from_secs(3600);

pub struct SnapshotStorageDbStore {
    db: Db,
    scoped_bucket: Option<String>,
}

impl SnapshotStorageDbStore {
    pub fn with_scoped_bucket(db: impl Into<Db>, scoped_bucket: Option<String>) -> Self {
        Self {
            db: db.into(),
            scoped_bucket,
        }
    }
}

impl SweeperSink for SnapshotStorageDbStore {
    async fn list_candidates(
        &self,
        limit: i64,
        after: Option<Uuid>,
        min_age: Option<Duration>,
    ) -> Result<Vec<SweepCandidate>, DbError> {
        if after.is_none()
            && let Some(bucket) = self.scoped_bucket.as_deref()
        {
            pplx_space_snapshot_store::orphan_locations::expire_abandoned_staged_locations(
                &self.db,
                STAGED_LOCATION_ABANDON_AFTER,
                bucket,
            )
            .await?;
        }
        // The page's `EXISTS` subquery against the sidecar is what powers the
        // sweeper's encrypted-row short-circuit. Joining would also
        // work, but `EXISTS` keeps the result shape one row per
        // storage-location regardless of any sidecar oddities, and
        // doesn't risk row multiplication if the sidecar ever grows
        // non-1:1 (it won't — there's a UNIQUE constraint — but the
        // shape is more robust to future schema drift).
        //
        // Defense-in-depth on the orphan contract: the writer
        // (`delete_with_dependents`) sets `snapshot_id = NULL`
        // and stamps `orphaned_at` in the same statement, so today
        // either column alone identifies an orphan. Both filters in the
        // page (and in `delete_storage_location_if_orphan` below) make the
        // pairing explicit, so any future code path that stamps
        // `orphaned_at` without nulling `snapshot_id` (admin
        // tombstone, retention policy, soft-cleanup migration) can't
        // accidentally feed live rows to the sweeper.
        //
        // `min_age` filter (when `Some`): hide rows whose orphan
        // timestamp is too recent to safely sweep. A sandbox DELETE
        // can race with an in-flight suspend-snapshot upload that's
        // still writing objects to the same prefix; reaping the row
        // mid-upload would orphan every late-arriving object with no
        // DB anchor for a future sweep. Pass the grace duration in
        // as a typed `INTERVAL` so SQL injection is impossible. The
        // user-CLAUDE.md rule on `Option<Duration>` calls out exactly
        // this destructive sentinel-zero case
        // (`NOW() - INTERVAL '0s'` matches every row); using
        // `Option<Duration>` means a forgotten check at any layer
        // collapses to the inner `is_some` filter, not to "no
        // grace".
        let rows =
            pplx_space_snapshot_store::orphan_locations::page(&self.db, after, limit, min_age)
                .await?;
        Ok(rows
            .into_iter()
            .map(|row| SweepCandidate {
                id: row.id,
                storage_connection_string: row.storage_connection_string,
                has_encrypted_fields: row.has_encrypted_fields,
            })
            .collect())
    }

    async fn delete_storage_location_if_orphan(&self, id: Uuid) -> Result<bool, DbError> {
        // Re-assert both halves of the orphan contract
        // (`orphaned_at IS NOT NULL AND snapshot_id IS NULL`). See
        // the candidate-scan above for the rationale; the symmetric
        // filter here means a row that drifted out of the orphan
        // state between scan and DELETE (any future admin tooling
        // that resets either column) is left alone.
        pplx_space_snapshot_store::orphan_locations::delete_if_orphan(&self.db, id).await
    }
}
