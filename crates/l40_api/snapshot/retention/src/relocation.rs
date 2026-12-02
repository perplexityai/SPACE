//! Replacing the storage location of an idle suspended sandbox's newest
//! suspend snapshot with a verified copy, in the caller's transaction.
//!
//! Locks follow retention's claim order (fork-source advisory lock, sandbox
//! row, snapshot, location), and idleness is checked before any snapshot lock,
//! so a snapshot-first writer of a placed sandbox can't deadlock with it. A
//! wake selects its source only after it moves the row out of `suspended`, and
//! the snapshot must be one both suspend restore selectors then pick (see
//! `is_newest_ready_suspend`), so the next wake carries the new route.

use pplx_space_artifact_model::StorageUri;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::row_locks::lock_exists;
use pplx_space_sandbox_store::suspend_reads::suspended_idle;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_snapshot_store::location_replace::{is_newest_ready_suspend, replace_location};
use pplx_space_snapshot_store::retention::{
    lock_sandbox_snapshot_state, lock_usable_storage_location,
};
use pplx_space_snapshot_store::storage_location::has_attached_prefix_conflict;
use uuid::Uuid;

/// A replacement of one snapshot's live storage location (id, route).
#[derive(Clone, Debug)]
pub struct LocationReplace {
    pub sandbox_id: SandboxId,
    pub snapshot_id: SnapshotId,
    pub old: (Uuid, String),
    pub new: (Uuid, String),
}

/// What [`replace_suspend_snapshot_location`] did. A refusal writes nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocationReplaceOutcome {
    Replaced,
    /// The sandbox is busy or another location still depends on the prefix.
    Busy(&'static str),
    /// The replacement can never apply as requested.
    Ineligible(&'static str),
}

/// Replace `req.old` with `req.new` as the snapshot's live location. Runs in
/// the caller's open transaction, which keeps the locks; never commits.
pub async fn replace_suspend_snapshot_location<C>(
    tx: &mut C,
    req: &LocationReplace,
) -> Result<LocationReplaceOutcome, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    use LocationReplaceOutcome::{Busy, Ineligible, Replaced};
    if !routes_disjoint(&req.old.1, &req.new.1) {
        return Ok(Ineligible("new route is not disjoint from the old one"));
    }
    lock_fork_source_lifecycle(tx, req.sandbox_id).await?;
    if !lock_exists(tx, req.sandbox_id).await? {
        return Ok(Ineligible("sandbox is gone"));
    }
    if !suspended_idle(&mut *tx, req.sandbox_id).await? {
        return Ok(Busy("sandbox is not suspended and idle"));
    }
    if active_fork_source_operation_exists(tx, req.sandbox_id).await? {
        return Ok(Busy("a fork reads the sandbox"));
    }
    if lock_sandbox_snapshot_state(tx, req.snapshot_id, req.sandbox_id)
        .await?
        .is_none()
        || !is_newest_ready_suspend(&mut *tx, req.snapshot_id).await?
    {
        return Ok(Ineligible(
            "snapshot is not the newest ready full suspend snapshot",
        ));
    }
    let live = lock_usable_storage_location(tx, req.snapshot_id).await?;
    let unchanged = live.is_some_and(|live| {
        !live.has_encrypted_fields
            && (live.id, live.storage_connection_string.as_str()) == (req.old.0, &req.old.1)
    });
    let (old, new) = ((req.old.0, &*req.old.1), (req.new.0, &*req.new.1));
    if !unchanged {
        return Ok(Ineligible("live location is not the unencrypted old one"));
    }
    if has_attached_prefix_conflict(&mut *tx, old.0, old.1).await? {
        return Ok(Busy("another attached location shares the old prefix"));
    }
    if !replace_location(tx, req.snapshot_id, old, new).await? {
        return Ok(Ineligible("live location is not the unencrypted old one"));
    }
    Ok(Replaced)
}

/// Fails closed: both routes name the same store, neither prefix is empty, and
/// neither equals or contains the other.
fn routes_disjoint(old: &str, new: &str) -> bool {
    let (Ok(old), Ok(new)) = (StorageUri::parse(old), StorageUri::parse(new)) else {
        return false;
    };
    let within = |inner: &str, outer: &str| {
        inner == outer
            || inner
                .strip_prefix(outer)
                .is_some_and(|rest| rest.starts_with('/'))
    };
    let (a, b) = (old.key_prefix.as_str(), new.key_prefix.as_str());
    (&old.bucket, &old.region, &old.endpoint, old.path_style)
        == (&new.bucket, &new.region, &new.endpoint, new.path_style)
        && !a.is_empty()
        && !b.is_empty()
        && !within(a, b)
        && !within(b, a)
}
