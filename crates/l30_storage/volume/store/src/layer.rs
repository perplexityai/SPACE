//! Layers: the saved files that a volume is made of.
//!
//! Each step runs in the caller's transaction, at `READ COMMITTED`. Whoever
//! starts or stops using a layer locks its row first, so the statement that
//! follows the lock sees what the other one committed. Rows are locked
//! `FOR NO KEY UPDATE`, which the foreign key checks of new rows do not wait
//! for: volumes before layers, and a layer before the layer below it.
//!
//! A release first locks the volumes that made the layers it may mark, so it
//! takes turns with an attach of one of them.
//! `crate::memory` holds the behaviour that the stand-in follows.

use std::sync::LazyLock;

use crate::contract::{BackupPage, LayerBucket};
use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::VolumeId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use sqlx::Row;
use sqlx::postgres::PgRow;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::contract::WriteClaim;

/// The most layers one stack may hold: a stop or suspend goes up to here.
pub const MAX_STACK_LAYERS: usize = 255;
/// A checkpoint that a caller asked for, a fork, and a start or resume are
/// refused on a stack of this many layers or more.
pub const CHECKPOINT_STACK_LAYERS: usize = 240;
/// A save on a timer waits on a stack of this many layers or more.
pub const TIMED_STACK_LAYERS: usize = 200;
/// A fork is refused when the layer it starts from is deeper than this,
/// counting that layer. A fork cannot merge its source's layers, so it cannot
/// get shallower than it started.
pub const FORK_STACK_LAYERS: usize = 100;
/// The sweep leaves a layer with no stored date alone until its row is this
/// old, so that a merged layer is not taken while its upload runs.
pub const UNSTORED_LAYER_GRACE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// Where the file of a layer is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayerStorage {
    S3 { bucket: String, object_key: String },
}

/// A layer to record. The node that made the file picks `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewLayer {
    pub id: Uuid,
    pub storage: LayerStorage,
    pub size_bytes: i64,
    /// 64 lower-case hex characters. The column is `BYTEA`: the Postgres body
    /// decodes this.
    pub content_sha256: String,
    pub source_node_id: Uuid,
}

/// A recorded layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layer {
    pub id: Uuid,
    /// The volume whose save made it.
    pub volume_id: Uuid,
    pub parent_id: Option<Uuid>,
    pub storage: LayerStorage,
    pub size_bytes: i64,
    pub content_sha256: String,
    pub source_node_id: Uuid,
    pub created_at: OffsetDateTime,
    /// Set once this layer and every layer below it are in the object store.
    pub backup_completed_at: Option<OffsetDateTime>,
    pub delete_requested_at: Option<OffsetDateTime>,
    pub deleted_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertLayer {
    Inserted,
    AlreadyDone,
    /// The id is taken by a different layer.
    OtherLayer,
    ParentBeingDeleted,
    StackFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkBackedUp {
    Done,
    AlreadyDone,
    BelowNotBackedUp { layer_id: Uuid },
    OtherNode,
    OtherDigest,
    BeingDeleted,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertMerged {
    Inserted,
    AlreadyDone,
    StaleToken,
    AttachmentEnded,
    OtherLayer,
    ParentNotBackedUp,
    ParentBeingDeleted,
    /// `parent_id` has no row.
    NoSuchParent,
    /// `parent_id` is not a layer of the volume's current stack.
    ParentNotInVolume,
    /// The claimed attachment only reads.
    ReadOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Release {
    MarkedForDelete,
    StillUsed,
    AlreadyMarked,
    NotFound,
}

/// A layer whose file the cleanup job may delete now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerToDelete {
    pub id: Uuid,
    pub storage: LayerStorage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkDeleted {
    Done,
    AlreadyDone,
    /// Nobody asked for the delete of this layer.
    NotMarked,
    /// Never recorded as stored and marked less than 24 hours ago: an upload
    /// of it may still be running.
    TooEarly,
    NotFound,
}

/// The columns that [`layer_from`] reads, of the table named `l`.
const COLUMNS: &str = "l.id, l.volume_id, l.parent_id, l.storage_type,
    l.storage_location->>'bucket' AS bucket,
    l.storage_location->>'object_key' AS object_key,
    l.size_bytes, encode(l.content_sha256, 'hex') AS content_sha256,
    l.source_node_id, l.created_at, l.backup_completed_at,
    l.delete_requested_at, l.deleted_at";

fn storage_from(row: &PgRow) -> Result<LayerStorage, DbError> {
    let storage_type: String = row.try_get("storage_type")?;
    if storage_type != "s3" {
        return Err(sqlx::Error::Decode("volume layer of an unknown storage type".into()).into());
    }
    Ok(LayerStorage::S3 {
        bucket: row.try_get("bucket")?,
        object_key: row.try_get("object_key")?,
    })
}

fn layer_from(row: &PgRow) -> Result<Layer, DbError> {
    Ok(Layer {
        id: row.try_get("id")?,
        volume_id: row.try_get("volume_id")?,
        parent_id: row.try_get("parent_id")?,
        storage: storage_from(row)?,
        size_bytes: row.try_get("size_bytes")?,
        content_sha256: row.try_get("content_sha256")?,
        source_node_id: row.try_get("source_node_id")?,
        created_at: row.try_get("created_at")?,
        backup_completed_at: row.try_get("backup_completed_at")?,
        delete_requested_at: row.try_get("delete_requested_at")?,
        deleted_at: row.try_get("deleted_at")?,
    })
}

/// The 32 bytes of a digest of 64 lower-case hex characters.
fn digest(hex: &str) -> Option<Vec<u8>> {
    fn nibble(c: u8) -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        }
    }
    if hex.len() != 64 {
        return None;
    }
    let (pairs, _) = hex.as_bytes().as_chunks::<2>();
    pairs
        .iter()
        .map(|&[high, low]| Some(nibble(high)? << 4 | nibble(low)?))
        .collect()
}

async fn find(tx: &mut Tx<'_>, id: Uuid) -> Result<Option<Layer>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT {COLUMNS} FROM volume_layers l WHERE l.id = $1"
        ))
    });
    let row = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .fetch_optional(tx.into_sqlx())
        .await?;
    row.as_ref().map(layer_from).transpose()
}

/// Locks the layer until the transaction ends. `None` when there is no such
/// layer, else whether it is marked for delete or deleted.
async fn lock(tx: &mut Tx<'_>, id: Uuid) -> Result<Option<bool>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT delete_requested_at IS NOT NULL OR deleted_at IS NOT NULL
           FROM volume_layers
          WHERE id = $1
            FOR NO KEY UPDATE"
    ))
    .bind(id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Whether `found` is the layer that a repeat of this insert would have left.
fn same(found: &Layer, volume_id: Uuid, parent_id: Option<Uuid>, new: &NewLayer) -> bool {
    found.volume_id == volume_id
        && found.parent_id == parent_id
        && found.storage == new.storage
        && found.size_bytes == new.size_bytes
        && found.content_sha256 == new.content_sha256
        && found.source_node_id == new.source_node_id
}

/// `false` when the id is taken, by a row that this waited for if need be.
async fn insert_row(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    parent_id: Option<Uuid>,
    new: &NewLayer,
) -> Result<bool, DbError> {
    let Some(sha256) = digest(&new.content_sha256) else {
        return Err(sqlx::Error::Encode(
            "a layer's content_sha256 is not 64 lower-case hex characters".into(),
        )
        .into());
    };
    // No database rule covers this, and a negative size fails a whole layer list.
    if new.size_bytes <= 0 {
        return Err(sqlx::Error::Encode("a layer's size_bytes is not positive".into()).into());
    }
    let LayerStorage::S3 { bucket, object_key } = &new.storage;
    // Not the column default, which is the start of the transaction: that can be
    // before the parent was saved, if this waited for the volume row.
    let done = sqlx::query(sql!(
        "INSERT INTO volume_layers
             (id, volume_id, parent_id, storage_type, storage_location,
              size_bytes, content_sha256, source_node_id, created_at)
         VALUES ($1, $2, $3, 's3',
                 jsonb_build_object('bucket', $4::text, 'object_key', $5::text),
                 $6, $7, $8, clock_timestamp())
         ON CONFLICT (id) DO NOTHING"
    ))
    .bind(new.id)
    .bind(volume_id)
    .bind(parent_id)
    .bind(bucket)
    .bind(object_key)
    .bind(new.size_bytes)
    .bind(sha256)
    .bind(new.source_node_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(done.rows_affected() == 1)
}

/// The layers from the bottom of the stack up to `top`.
pub async fn layer_stack(tx: &mut Tx<'_>, top: Uuid) -> Result<Vec<Layer>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "WITH RECURSIVE stack (id, parent_id, depth) AS (
                 SELECT id, parent_id, 0 FROM volume_layers WHERE id = $1
                  UNION ALL
                 SELECT b.id, b.parent_id, s.depth + 1
                   FROM stack s JOIN volume_layers b ON b.id = s.parent_id
             )
             SELECT {COLUMNS}
               FROM stack s JOIN volume_layers l ON l.id = s.id
              ORDER BY s.depth DESC"
        ))
    });
    let rows = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(top)
        .fetch_all(tx.into_sqlx())
        .await?;
    rows.iter().map(layer_from).collect()
}

/// Records a layer. The caller has locked the volume and judged the token,
/// the attachment and the layer it was built on.
pub async fn insert_layer(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    parent_id: Option<Uuid>,
    new: &NewLayer,
    bucket: &LayerBucket,
) -> Result<InsertLayer, DbError> {
    let org_id: Uuid = sqlx::query_scalar(sql!("SELECT org_id FROM volumes WHERE id = $1"))
        .bind(volume_id)
        .fetch_one(tx.into_sqlx())
        .await?;
    let new = &bucket.place(
        OrgId::from_uuid(org_id),
        VolumeId::from_uuid(volume_id),
        new,
    );
    let judge = |found: &Layer| {
        if same(found, volume_id, parent_id, new) {
            InsertLayer::AlreadyDone
        } else {
            InsertLayer::OtherLayer
        }
    };
    if let Some(found) = find(tx, new.id).await? {
        return Ok(judge(&found));
    }
    if let Some(parent) = parent_id {
        if lock(tx, parent).await? != Some(false) {
            return Ok(InsertLayer::ParentBeingDeleted);
        }
        if layer_stack(tx, parent).await?.len() >= MAX_STACK_LAYERS {
            return Ok(InsertLayer::StackFull);
        }
    }
    if insert_row(tx, volume_id, parent_id, new).await? {
        return Ok(InsertLayer::Inserted);
    }
    Ok(find(tx, new.id)
        .await?
        .map_or(InsertLayer::OtherLayer, |found| judge(&found)))
}

/// Judged by the layer, its node, its digest and its deletion, never by an
/// attachment or a token: a node may finish an upload after the volume moved.
pub async fn mark_layer_backed_up(
    tx: &mut Tx<'_>,
    layer_id: Uuid,
    node_id: Uuid,
    content_sha256: &str,
) -> Result<MarkBackedUp, DbError> {
    let Some(deleting) = lock(tx, layer_id).await? else {
        return Ok(MarkBackedUp::NotFound);
    };
    if deleting {
        return Ok(MarkBackedUp::BeingDeleted);
    }
    // The stack is read after the lock. A backup time is never cleared, so
    // the layers below need no lock.
    let stack = layer_stack(tx, layer_id).await?;
    let Some((layer, below)) = stack.split_last() else {
        return Ok(MarkBackedUp::NotFound);
    };
    if layer.source_node_id != node_id {
        return Ok(MarkBackedUp::OtherNode);
    }
    if layer.content_sha256 != content_sha256 {
        return Ok(MarkBackedUp::OtherDigest);
    }
    if layer.backup_completed_at.is_some() {
        return Ok(MarkBackedUp::AlreadyDone);
    }
    if let Some(unstored) = below.iter().find(|b| b.backup_completed_at.is_none()) {
        return Ok(MarkBackedUp::BelowNotBackedUp {
            layer_id: unstored.id,
        });
    }
    sqlx::query(sql!(
        "UPDATE volume_layers SET backup_completed_at = now() WHERE id = $1"
    ))
    .bind(layer_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(MarkBackedUp::Done)
}

/// Records the layer that a merge made. The database takes the node's word on
/// which layers went into it.
pub async fn insert_merged_layer(
    tx: &mut Tx<'_>,
    claim: &WriteClaim,
    parent_id: Option<Uuid>,
    merged: &NewLayer,
    bucket: &LayerBucket,
) -> Result<InsertMerged, DbError> {
    let volume_id = claim.volume_id.as_uuid();
    // The volume first: the token cannot move until this transaction ends.
    let volume: Option<(i64, Uuid)> = sqlx::query_as(sql!(
        "SELECT fencing_token, org_id FROM volumes WHERE id = $1 FOR NO KEY UPDATE"
    ))
    .bind(volume_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    let Some((token, org_id)) = volume else {
        return Ok(InsertMerged::AttachmentEnded);
    };
    let merged = &bucket.place(OrgId::from_uuid(org_id), claim.volume_id, merged);
    let judge = |found: &Layer| {
        if same(found, volume_id, parent_id, merged) {
            InsertMerged::AlreadyDone
        } else {
            InsertMerged::OtherLayer
        }
    };
    if let Some(found) = find(tx, merged.id).await? {
        return Ok(judge(&found));
    }
    let writable: Option<bool> = sqlx::query_scalar(sql!(
        "SELECT access = 'write' FROM volume_attachments
          WHERE id = $1 AND volume_id = $2 AND detached_at IS NULL"
    ))
    .bind(claim.attachment_id.as_uuid())
    .bind(volume_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    let Some(writable) = writable else {
        return Ok(InsertMerged::AttachmentEnded);
    };
    if token != claim.fencing_token {
        return Ok(InsertMerged::StaleToken);
    }
    if !writable {
        return Ok(InsertMerged::ReadOnly);
    }
    if let Some(parent) = parent_id {
        if find(tx, parent).await?.is_none() {
            return Ok(InsertMerged::NoSuchParent);
        }
        let in_current: bool = sqlx::query_scalar(sql!(
            "WITH RECURSIVE stack (id, parent_id) AS (
                 SELECT l.id, l.parent_id
                   FROM volumes v JOIN volume_layers l ON l.id = v.current_layer_id
                  WHERE v.id = $1
                  UNION ALL
                 SELECT b.id, b.parent_id
                   FROM stack s JOIN volume_layers b ON b.id = s.parent_id
             )
             SELECT EXISTS (SELECT 1 FROM stack WHERE id = $2)"
        ))
        .bind(volume_id)
        .bind(parent)
        .fetch_one(tx.into_sqlx())
        .await?;
        if !in_current {
            return Ok(InsertMerged::ParentNotInVolume);
        }
        if lock(tx, parent).await? != Some(false) {
            return Ok(InsertMerged::ParentBeingDeleted);
        }
        if find(tx, parent)
            .await?
            .is_none_or(|p| p.backup_completed_at.is_none())
        {
            return Ok(InsertMerged::ParentNotBackedUp);
        }
    }
    if insert_row(tx, volume_id, parent_id, merged).await? {
        return Ok(InsertMerged::Inserted);
    }
    Ok(find(tx, merged.id)
        .await?
        .map_or(InsertMerged::OtherLayer, |found| judge(&found)))
}

/// Locks, in id order, `volume_id` and the volumes that made the layers from
/// `tops` down.
async fn lock_volumes(
    tx: &mut Tx<'_>,
    volume_id: Option<Uuid>,
    tops: &[Uuid],
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "WITH RECURSIVE reach (volume_id, parent_id) AS (
             SELECT volume_id, parent_id FROM volume_layers WHERE id = ANY($2)
              UNION
             SELECT b.volume_id, b.parent_id
               FROM reach r JOIN volume_layers b ON b.id = r.parent_id
         )
         SELECT id FROM volumes
          WHERE id = $1 OR id IN (SELECT volume_id FROM reach)
          ORDER BY id
            FOR NO KEY UPDATE"
    ))
    .bind(volume_id)
    .bind(tops)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// `volume_id` and the volumes that made the layers from its own down, in id
/// order: every volume row that a release of its layers locks.
async fn volume_chain(tx: &mut Tx<'_>, volume_id: Uuid) -> Result<Vec<Uuid>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "WITH RECURSIVE reach (volume_id, parent_id) AS (
             SELECT volume_id, parent_id FROM volume_layers
              WHERE volume_id = $1
                 OR id = (SELECT current_layer_id FROM volumes WHERE id = $1)
              UNION
             SELECT b.volume_id, b.parent_id
               FROM reach r JOIN volume_layers b ON b.id = r.parent_id
         )
         SELECT id FROM volumes
          WHERE id = $1 OR id IN (SELECT volume_id FROM reach)
          ORDER BY id"
    ))
    .bind(volume_id)
    .fetch_all(tx.into_sqlx())
    .await?)
}

/// Locks the volumes of the chain of `volume_id` in id order, and waits for
/// each. For a transaction that holds no volume row yet and releases the
/// layers of this one.
pub async fn lock_volume_chain(tx: &mut Tx<'_>, volume_id: Uuid) -> Result<(), DbError> {
    let chain = volume_chain(tx, volume_id).await?;
    sqlx::query(sql!(
        "SELECT id FROM volumes WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE"
    ))
    .bind(chain)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Nothing uses the layer `l`: no volume has it as current, unless that
/// volume's delete is asked for and it has no open attachment; no live saved
/// state; no layer on top that is not itself marked; and no open attachment of
/// the volume that made it. What is below a kept layer stays through the layer
/// on top of it, so an attached volume keeps its whole current stack.
const UNUSED: &str = "l.delete_requested_at IS NULL
    AND l.deleted_at IS NULL
    AND NOT EXISTS (
        SELECT 1 FROM volumes v
         WHERE v.current_layer_id = l.id
           AND (v.delete_requested_at IS NULL OR EXISTS (
               SELECT 1 FROM volume_attachments h
                WHERE h.volume_id = v.id AND h.detached_at IS NULL)))
    AND NOT EXISTS (
        SELECT 1 FROM volume_snapshots s
         WHERE s.layer_id = l.id AND s.deleted_at IS NULL)
    AND NOT EXISTS (
        SELECT 1 FROM volume_layers c
         WHERE c.parent_id = l.id
           AND c.delete_requested_at IS NULL
           AND c.deleted_at IS NULL)
    AND NOT EXISTS (
        SELECT 1 FROM volume_attachments t
         WHERE t.volume_id = l.volume_id AND t.detached_at IS NULL)";

/// Stored, or past [`UNSTORED_LAYER_GRACE`] from both its own row and the last
/// end of an attachment of the volume that made it. A merged layer is written
/// down before its upload, so the end of its writer's attachment must not mark
/// it at once.
fn settled() -> String {
    let grace = UNSTORED_LAYER_GRACE.as_secs();
    format!(
        "(l.backup_completed_at IS NOT NULL
          OR greatest(l.created_at, (
                 SELECT max(t.detached_at) FROM volume_attachments t
                  WHERE t.volume_id = l.volume_id))
             <= now() - {grace} * interval '1 second')"
    )
}

/// Marks one layer, which the caller has locked, if [`UNUSED`]. Returns its
/// parent when it marked the layer.
async fn mark_if_unused(
    tx: &mut Tx<'_>,
    id: Uuid,
    swept: bool,
) -> Result<Option<Option<Uuid>>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let settled = settled();
        sql!(format!(
            "UPDATE volume_layers l
                SET delete_requested_at = now()
              WHERE l.id = $1 AND {UNUSED} AND (NOT $2 OR {settled})
            RETURNING l.parent_id"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .bind(swept)
        .fetch_optional(tx.into_sqlx())
        .await?)
}

/// Locks `tops` and every layer below them that is not marked, the deepest in
/// its stack first, and returns them in that order. A child so comes before its
/// parent, as in [`release_below`]; creation times do not promise that.
async fn lock_reach(tx: &mut Tx<'_>, tops: &[Uuid]) -> Result<Vec<Uuid>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "WITH RECURSIVE reach (id, parent_id) AS (
             SELECT id, parent_id FROM volume_layers WHERE id = ANY($1)
              UNION
             SELECT b.id, b.parent_id
               FROM reach r JOIN volume_layers b ON b.id = r.parent_id
         ),
         depth (id, depth) AS (
             SELECT id, 1 FROM reach WHERE parent_id IS NULL
              UNION ALL
             SELECT c.id, d.depth + 1
               FROM depth d JOIN volume_layers c ON c.parent_id = d.id
              WHERE c.id IN (SELECT id FROM reach)
         )
         SELECT l.id
           FROM depth d JOIN volume_layers l ON l.id = d.id
          WHERE l.delete_requested_at IS NULL
            AND l.deleted_at IS NULL
          ORDER BY d.depth DESC, l.id
            FOR NO KEY UPDATE OF l"
    ))
    .bind(tops)
    .fetch_all(tx.into_sqlx())
    .await?)
}

/// Marks what is unused among the locked `ids`, at most `limit` of them. A
/// sweep (`swept`) also leaves what is not [`settled`].
async fn mark_unused_of(
    tx: &mut Tx<'_>,
    ids: &[Uuid],
    limit: u64,
    swept: bool,
) -> Result<u64, DbError> {
    let mut marked = 0;
    loop {
        // A mark can free a layer that an earlier turn found used.
        let before = marked;
        for id in ids {
            if marked == limit {
                return Ok(marked);
            }
            if mark_if_unused(tx, *id, swept).await?.is_some() {
                marked += 1;
            }
        }
        if marked == before {
            return Ok(marked);
        }
    }
}

/// Goes down from the parent of a layer that was just marked, marking while
/// nothing else uses the next one. Returns how many it marked.
async fn release_below(tx: &mut Tx<'_>, mut next: Option<Uuid>) -> Result<u64, DbError> {
    let mut marked = 0;
    while let Some(id) = next {
        // Locked before the check: of two releases of two children, the
        // second waits here for the first and then sees its mark.
        if lock(tx, id).await? != Some(false) {
            break;
        }
        let Some(parent) = mark_if_unused(tx, id, false).await? else {
            break;
        };
        marked += 1;
        next = parent;
    }
    Ok(marked)
}

/// Marks the layer for deletion if no volume, live saved state, live layer or
/// open attachment uses it (see [`UNUSED`]). A mark also takes away a use of the layer below, so in the same
/// step this goes on down and marks what is now unused.
pub async fn release_layer_if_unused(tx: &mut Tx<'_>, layer_id: Uuid) -> Result<Release, DbError> {
    lock_volumes(tx, None, &[layer_id]).await?;
    match lock(tx, layer_id).await? {
        None => return Ok(Release::NotFound),
        Some(true) => return Ok(Release::AlreadyMarked),
        Some(false) => {}
    }
    let Some(parent) = mark_if_unused(tx, layer_id, false).await? else {
        return Ok(Release::StillUsed);
    };
    release_below(tx, parent).await?;
    Ok(Release::MarkedForDelete)
}

/// Marks every layer that the volume made or had as current and that nothing
/// uses, and what is unused below them. Returns how many it
/// marked. For after the volume's delete is asked for, and after an attachment
/// of it ends, when what the attachment held can go.
pub async fn release_layers_of_volume(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    former_current: Option<Uuid>,
) -> Result<u64, DbError> {
    let tops: Vec<Uuid> = sqlx::query_scalar(sql!(
        "SELECT id FROM volume_layers
          WHERE volume_id = $1
             OR id = $2
             OR id IN (SELECT current_layer_id FROM volumes WHERE id = $1)"
    ))
    .bind(volume_id)
    .bind(former_current)
    .fetch_all(tx.into_sqlx())
    .await?;
    lock_volumes(tx, Some(volume_id), &tops).await?;
    let ids = lock_reach(tx, &tops).await?;
    mark_unused_of(tx, &ids, u64::MAX, false).await
}

/// Marks layers that nothing uses, at most `limit` of them: what an ended
/// attachment held, and whatever a release left behind. Call it until it
/// returns less than `limit`. A layer never recorded as stored is left until it
/// is [`settled`].
pub async fn release_unused_layers(tx: &mut Tx<'_>, limit: u32) -> Result<u64, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let settled = settled();
        sql!(format!(
            "SELECT l.id FROM volume_layers l WHERE {UNUSED} AND {settled} LIMIT $1"
        ))
    });
    let tops: Vec<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(i64::from(limit))
        .fetch_all(tx.into_sqlx())
        .await?;
    if tops.is_empty() {
        return Ok(0);
    }
    lock_volumes(tx, None, &tops).await?;
    let ids = lock_reach(tx, &tops).await?;
    mark_unused_of(tx, &ids, u64::from(limit), true).await
}

/// Layers that are marked and not deleted and whose file may go now: the
/// volume that made them has no open attachment, and no unmarked layer is on
/// them. A layer never recorded as stored waits until 24 hours after its mark.
/// The longest marked first, at most `limit`.
pub async fn layers_to_delete(tx: &mut Tx<'_>, limit: u32) -> Result<Vec<LayerToDelete>, DbError> {
    let rows = sqlx::query(sql!(
        "SELECT l.id, l.storage_type,
                l.storage_location->>'bucket' AS bucket,
                l.storage_location->>'object_key' AS object_key
           FROM volume_layers l
          WHERE l.deleted_at IS NULL
            AND l.delete_requested_at IS NOT NULL
            AND (l.backup_completed_at IS NOT NULL
                 OR l.delete_requested_at <= now() - interval '24 hours')
            AND NOT EXISTS (
                SELECT 1 FROM volume_attachments t
                 WHERE t.volume_id = l.volume_id AND t.detached_at IS NULL)
            AND NOT EXISTS (
                SELECT 1 FROM volume_layers c
                 WHERE c.parent_id = l.id
                   AND c.delete_requested_at IS NULL
                   AND c.deleted_at IS NULL)
          ORDER BY l.deleted_at, l.delete_requested_at
          LIMIT $1"
    ))
    .bind(i64::from(limit))
    .fetch_all(tx.into_sqlx())
    .await?;
    rows.iter()
        .map(|row| {
            Ok(LayerToDelete {
                id: row.try_get("id")?,
                storage: storage_from(row)?,
            })
        })
        .collect()
}

/// Records that the file of a marked layer is gone. Safe to repeat. The
/// caller commits, and finishes the delete of the volume.
pub async fn mark_layer_deleted(tx: &mut Tx<'_>, layer_id: Uuid) -> Result<MarkDeleted, DbError> {
    let state: Option<(bool, bool, bool)> = sqlx::query_as(sql!(
        "SELECT delete_requested_at IS NOT NULL, deleted_at IS NOT NULL,
                (backup_completed_at IS NULL
                 AND delete_requested_at > now() - interval '24 hours') IS TRUE
           FROM volume_layers
          WHERE id = $1
            FOR NO KEY UPDATE"
    ))
    .bind(layer_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    match state {
        None => return Ok(MarkDeleted::NotFound),
        Some((_, true, _)) => return Ok(MarkDeleted::AlreadyDone),
        Some((false, false, _)) => return Ok(MarkDeleted::NotMarked),
        Some((true, false, true)) => return Ok(MarkDeleted::TooEarly),
        Some((true, false, false)) => {}
    }
    sqlx::query(sql!(
        "UPDATE volume_layers SET deleted_at = now() WHERE id = $1"
    ))
    .bind(layer_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(MarkDeleted::Done)
}

/// Whether a layer that this volume made is marked and its file not gone.
pub async fn volume_has_layers_waiting_for_delete(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1 FROM volume_layers
              WHERE volume_id = $1
                AND deleted_at IS NULL
                AND delete_requested_at IS NOT NULL)"
    ))
    .bind(volume_id)
    .fetch_one(tx.into_sqlx())
    .await?)
}

/// Layers of the node that are not backed up, not marked for delete and not
/// deleted, in the order of their ids. Only those that a volume's list holds:
/// the current layer of a volume that is not being deleted or the layer of a
/// live saved state, and what is below either. A layer that is only registered
/// is left to whoever registered it.
pub async fn layers_to_back_up(
    tx: &mut Tx<'_>,
    source_node_id: Uuid,
    after_layer_id: Option<Uuid>,
    limit: u32,
) -> Result<BackupPage, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "WITH RECURSIVE unstored (id) AS (
                 SELECT id FROM volume_layers
                  WHERE source_node_id = $1
                    AND deleted_at IS NULL
                    AND backup_completed_at IS NULL
                    AND delete_requested_at IS NULL
             ),
             above (id) AS (
                 SELECT id FROM unstored
                  UNION
                 SELECT c.id
                   FROM above a JOIN volume_layers c ON c.parent_id = a.id
             ),
             tops (id) AS (
                 SELECT a.id FROM above a
                  WHERE EXISTS (
                            SELECT 1 FROM volumes v
                             WHERE v.current_layer_id = a.id
                               AND v.delete_requested_at IS NULL)
                     OR EXISTS (
                            SELECT 1 FROM volume_snapshots s
                             WHERE s.layer_id = a.id AND s.deleted_at IS NULL)
             ),
             listed (id, parent_id) AS (
                 SELECT id, parent_id FROM volume_layers
                  WHERE id IN (SELECT id FROM tops)
                  UNION
                 SELECT b.id, b.parent_id
                   FROM listed c JOIN volume_layers b ON b.id = c.parent_id
             )
             SELECT {COLUMNS}
               FROM volume_layers l
              WHERE l.id IN (SELECT id FROM unstored)
                AND l.id IN (SELECT id FROM listed)
                AND ($2::uuid IS NULL OR l.id > $2)
              ORDER BY l.id
              LIMIT $3"
        ))
    });
    // One more than the page tells whether another one follows.
    let rows = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(source_node_id)
        .bind(after_layer_id)
        .bind(i64::from(limit) + 1)
        .fetch_all(tx.into_sqlx())
        .await?;
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_more = rows.len() > limit;
    let layers = rows
        .iter()
        .take(limit)
        .map(layer_from)
        .collect::<Result<_, _>>()?;
    Ok(BackupPage { layers, has_more })
}

/// Each layer up to `top`, bottom first, with whether it is backed up.
pub async fn stack_backup_state(tx: &mut Tx<'_>, top: Uuid) -> Result<Vec<(Uuid, bool)>, DbError> {
    Ok(layer_stack(tx, top)
        .await?
        .into_iter()
        .map(|layer| (layer.id, layer.backup_completed_at.is_some()))
        .collect())
}
