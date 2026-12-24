//! The bind state of a volume: whether it is in use, by which sandbox, and
//! how far its mount came.
//!
//! A volume is `available`, or it is bound to one sandbox: `attaching` while
//! a mount is in progress, `attached` once the mount is confirmed, and
//! `failed_bound` after an attach failed in a way that leaves it unsafe, or
//! not certain, to give the volume to another sandbox. A bound volume has one
//! `volume_mounts` row for each path at which it is mounted in that sandbox,
//! and one `volume_device_slots` row: the slot of the sandbox at which its
//! disk is connected.
//!
//! A mount is a row of verbs:
//!
//! 1. [`reserve_volume`] binds the volume, takes a slot and raises the
//!    command counter of the volume.
//! 2. [`mark_node_asked`] records that a node is asked, which node, the
//!    UUID of the file system and the user and group that own it. The
//!    caller commits it before its first command goes to the node.
//! 3. [`confirm_volume_formatted`] records that the node made the file
//!    system.
//! 4. [`confirm_volume_attached`] ends the mount.
//!
//! A failed attach ends in one of two ways. While no node was asked,
//! [`cancel_volume_attach`] returns the volume to `available`. Once a node
//! was asked it may hold the disk, so the cancel is refused and only
//! [`fail_volume_attach`] is open: the volume stays bound, `failed_bound`.
//!
//! A cleanup frees a `failed_bound` volume. Each of its passes calls
//! [`begin_volume_operation`], which raises the command counter, before its
//! command goes to the node; when the sandbox does not have the disk,
//! [`release_volume`] returns the volume to `available`. An `attached`
//! volume is let go only with its sandbox, by
//! [`release_volume_of_removed_sandbox`]. A volume forgets its node only
//! when a release is told that the node has no file of it left.
//!
//! A mount whose operation ended without success while the volume is still
//! `attaching` is ended by [`end_abandoned_attach`]: before a node was asked
//! the volume is `available` again, after it the volume is `failed_bound`
//! and the cleanup takes it. A mount whose operation succeeded is not
//! ended: the verb answers that and changes nothing.
//!
//! Every verb takes the caller's open transaction and locks the `volumes`
//! row first, so two calls for one volume run one after the other and the
//! second judges what the first wrote. A verb does not begin or commit: the
//! caller commits the new state with whatever else it records.
//!
//! A verb is all or none inside that transaction. One that writes more than
//! one statement writes them in a savepoint: a refusal or an error in the
//! middle leaves the volume, its mount rows and its slot as they were, and
//! the caller's transaction stays usable.
//!
//! Each statement that writes a `volumes` row names, in its `WHERE`, the
//! state it starts from and what else the move needs. The verb has judged
//! the same under the row lock, so the statement finds its row; if it does
//! not, it returns no row, which is an error, and nothing is written.
//!
//! A verb that takes a mount forward runs only for a sandbox that is there:
//! [`reserve_volume`], [`mark_node_asked`], [`confirm_volume_formatted`],
//! [`confirm_volume_attached`] and a cleanup pass of
//! [`begin_volume_operation`]. Before it locks the volume, each locks the
//! row of the sandbox and tests under that lock that the row is not
//! `deleted` and not `deleting`. The lock stays until the caller's
//! transaction ends. So a statement that marks the sandbox waits for the
//! commit of a verb that is open, and a verb that starts while a mark is
//! open waits for it and is then refused: the answer names the sandbox and
//! nothing is written. No write of a forward verb commits after a mark has
//! committed. The four verbs of a mount lock the row `FOR SHARE`, so two of
//! them for one sandbox do not wait for each other. A cleanup pass locks it
//! `FOR NO KEY UPDATE`, so a pass and a mount of one sandbox run one after
//! the other. None of them writes the sandbox row. A delete of the sandbox
//! waits as long as the transaction of a forward verb is open, so the
//! caller commits it before it calls a node or a guest.
//!
//! This order holds only where each statement sees what committed before
//! it: in a `READ COMMITTED` transaction. A forward verb reads the level
//! of the caller's transaction in the statement that takes the lock and is
//! refused at any other level, before it locks or writes anything.
//!
//! Every verb takes its locks in one order: the sandbox row first, then
//! the `volumes` row. The verbs that end a mount or free a volume lock no
//! sandbox row and do not test the sandbox: they run also while it is
//! `deleted` or `deleting`, and after its row is gone.
//!
//! No verb here changes `created_at`, so the time in use does not move the
//! expiry time of a volume. One that returns to `available` after its
//! lifetime is expired at once, and the next expiry pass deletes it.

use std::sync::LazyLock;

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_public_api::OperationState;
use pplx_space_public_api::mounts::MountAccess;
use pplx_space_sql_locator::sql;
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use crate::{expired_sql, judge_locked_volume};

/// Whether a volume is in use. The word is what the `bind_state` column
/// holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindState {
    /// Not in use. No sandbox is bound, and no mount row and no slot exist.
    Available,
    /// Reserved for a sandbox; the mount is in progress.
    Attaching,
    /// Mounted in its sandbox.
    Attached,
    /// An attach failed and the volume stays bound to its sandbox.
    FailedBound,
}

impl BindState {
    pub const ALL: [Self; 4] = [
        Self::Available,
        Self::Attaching,
        Self::Attached,
        Self::FailedBound,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Attaching => "attaching",
            Self::Attached => "attached",
            Self::FailedBound => "failed_bound",
        }
    }

    /// The state that the column word names. An unknown word is a decode
    /// error: the database does not list the words, so a row that another
    /// release wrote can hold one.
    fn from_word(word: &str) -> Result<Self, DbError> {
        Self::ALL
            .into_iter()
            .find(|state| state.as_str() == word)
            .ok_or_else(|| {
                let unknown = format!("unknown volume bind state {word:?}");
                DbError::from(sqlx::Error::Decode(unknown.into()))
            })
    }
}

/// The states of a volume in use.
const BOUND: [BindState; 3] = [
    BindState::Attaching,
    BindState::Attached,
    BindState::FailedBound,
];

/// Why an attach left a volume `failed_bound`. The word is what the
/// `failure_reason` column holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindFailureReason {
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

impl BindFailureReason {
    pub const ALL: [Self; 3] = [
        Self::DeviceAttachFailed,
        Self::MountFailed,
        Self::AttachOutcomeUnknown,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeviceAttachFailed => "device_attach_failed",
            Self::MountFailed => "mount_failed",
            Self::AttachOutcomeUnknown => "attach_outcome_unknown",
        }
    }
}

/// One path at which a volume is mounted in a sandbox. The caller has
/// checked the path and the subpath; the store keeps them as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MountPath<'a> {
    /// Where the sandbox sees the volume.
    pub path: &'a str,
    /// The folder of the volume that is mounted there; `None` for its root.
    pub subpath: Option<&'a str>,
    pub access: MountAccess,
}

/// The word that the `access` column holds.
const fn access_word(access: MountAccess) -> &'static str {
    match access {
        MountAccess::Read => "read",
        MountAccess::Write => "write",
    }
}

/// A mount to reserve a volume for: the sandbox, the operation that does
/// the mount, every path of it, and how many device slots the sandbox has.
#[derive(Clone, Copy, Debug)]
pub struct MountReservation<'a> {
    pub org_id: OrgId,
    pub volume_id: Uuid,
    pub sandbox_id: Uuid,
    pub operation_id: Uuid,
    pub mounts: &'a [MountPath<'a>],
    /// The slots of the sandbox are `0` to `device_slots - 1`.
    pub device_slots: u16,
}

/// What [`reserve_volume`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reserve {
    /// The volume is `attaching`, bound to the sandbox, and has its mount
    /// rows and its slot.
    Reserved {
        /// The slot of the sandbox at which the disk is to be connected:
        /// the lowest that no other volume of the sandbox holds.
        device_slot: u16,
        /// The command counter of the volume after the reservation raised
        /// it. Each command of this mount to a node carries it.
        command_counter: i64,
    },
    /// No row has that id, the row is of another organization, or the
    /// volume is expired.
    NotFound,
    /// The volume is in use, in this state. Nothing changed.
    InUse(BindState),
    /// The sandbox has no row, or its row is `deleted` or `deleting`.
    /// Nothing changed.
    SandboxGone,
    /// The caller's transaction is not `READ COMMITTED`. No row was locked
    /// and nothing changed.
    NotReadCommitted,
    /// The sandbox already has a mount at one of the paths, or the
    /// reservation names one path twice. Nothing changed.
    PathTaken,
    /// Every slot of the sandbox holds another volume. Nothing changed.
    NoFreeSlot,
    /// The reservation has no path. No statement ran.
    NoMountPath,
}

/// Why a verb for a reserved volume did nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No row has that id, the row is of another organization, or the
    /// volume is expired.
    NotFound,
    /// The latest operation of the volume is not the caller's: another one
    /// reserved the volume or took it over.
    OtherOperation,
    /// The verb does not start from the state the volume is in.
    State(BindState),
    /// A node was asked for this mount, so the node may hold the disk.
    NodeAsked,
    /// No node was asked for this mount yet.
    NodeNotAsked,
    /// The node has not answered that the file system is made.
    NotFormatted,
    /// The volume is on another node, this one. No verb moves a volume
    /// between nodes.
    OtherNode(Uuid),
    /// The sandbox of the volume is `deleted` or `deleting`. Only a verb
    /// that takes a mount forward answers this; the mount ends by its
    /// cleanup, and the caller sends a new one.
    SandboxGone,
    /// The caller's transaction is not `READ COMMITTED`. Only a verb that
    /// takes a mount forward answers this. No row was locked.
    NotReadCommitted,
}

/// What a verb that moves a reserved volume, or records a fact of its
/// mount, did. A refusal changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transition {
    Done,
    Refused(Refusal),
}

/// The user and the group that own the root of the file system of a volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesystemOwner {
    pub uid: u32,
    pub gid: u32,
}

/// What the store holds for the commands of a mount to its node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeFacts {
    /// The node that holds, or is asked to hold, the volume.
    pub node_id: Uuid,
    /// The UUID of the file system of the volume.
    pub filesystem_uuid: Uuid,
    /// Whether a node has answered that the file system is made.
    pub formatted: bool,
    /// The owner that the command that makes the file system carries, on
    /// its first attempt and on each repeat. `None` only for a volume whose
    /// file system was made while the store held no owner.
    pub owner: Option<FilesystemOwner>,
    /// The command counter of the volume.
    pub command_counter: i64,
}

/// What [`mark_node_asked`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskNode {
    /// The mark is set. These are the facts as the store holds them: the
    /// caller sends them to the node, not its own.
    Asked(NodeFacts),
    Refused(Refusal),
}

/// What a verb reads of the row it has locked.
struct Locked {
    state: BindState,
    latest_operation_id: Option<Uuid>,
    bound_sandbox_id: Option<Uuid>,
    node_id: Option<Uuid>,
    node_asked: bool,
    formatted: bool,
}

/// How a forward verb locks the row of the sandbox.
#[derive(Clone, Copy)]
enum SandboxLock {
    /// A verb of a mount. Two of them do not wait for each other; a
    /// statement that writes the row waits for both.
    Share,
    /// A cleanup pass. A verb of a mount waits for it, and it for them.
    NoKeyUpdate,
}

/// What a forward verb read in the statement that locks the sandbox row.
struct HeldSandbox {
    /// The caller's transaction is `READ COMMITTED`. When it is not, no
    /// row is locked.
    read_committed: bool,
    /// The sandbox that the statement looked for: the one the verb names,
    /// or the one the volume was bound to when the statement started.
    sandbox_id: Option<Uuid>,
    /// That sandbox has its row, the row is not `deleted` and not
    /// `deleting`, and it is locked until the caller's transaction ends.
    here: bool,
}

/// The statement of [`hold_sandbox`] with the row lock `lock`.
fn hold_sandbox_sql(lock: &str) -> String {
    sql!(format!(
        "SELECT current_setting('transaction_isolation') = 'read committed' AS read_committed,
                asked.id AS sandbox_id,
                held.id IS NOT NULL AS here
           FROM (SELECT COALESCE($1::UUID,
                                 (SELECT v.bound_sandbox_id
                                    FROM volumes v
                                   WHERE v.id = $2
                                     AND v.org_id = $3)) AS id) asked
           LEFT JOIN LATERAL (SELECT s.id
                                FROM sandboxes s
                               WHERE s.id = asked.id
                                 AND s.lifecycle NOT IN ('deleted', 'deleting')
                                 AND current_setting('transaction_isolation') = 'read committed'
                                 {lock}) held ON TRUE"
    ))
}

/// Lock the row of a sandbox until the caller's transaction ends, and test
/// under the lock that it is not `deleted` and not `deleting`. The sandbox
/// is `named`, or else the one that the volume is bound to.
///
/// A statement of another transaction that has written the row and has not
/// committed makes this one wait; it then reads what that one committed.
/// A row that is `deleted` or `deleting` is not locked, and no row is
/// locked in a transaction that is not `READ COMMITTED`: there a statement
/// does not see what committed after the transaction took its snapshot,
/// so the test would not hold.
async fn hold_sandbox(
    tx: &mut Tx<'_>,
    named: Option<Uuid>,
    org_id: OrgId,
    volume_id: Uuid,
    lock: SandboxLock,
) -> Result<HeldSandbox, DbError> {
    static SHARE: LazyLock<String> = LazyLock::new(|| hold_sandbox_sql("FOR SHARE"));
    static NO_KEY_UPDATE: LazyLock<String> =
        LazyLock::new(|| hold_sandbox_sql("FOR NO KEY UPDATE"));
    let query = match lock {
        SandboxLock::Share => SHARE.as_str(),
        SandboxLock::NoKeyUpdate => NO_KEY_UPDATE.as_str(),
    };
    let row = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(named)
        .bind(volume_id)
        .bind(org_id)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(HeldSandbox {
        read_committed: row.try_get("read_committed")?,
        sandbox_id: row.try_get("sandbox_id")?,
        here: row.try_get("here")?,
    })
}

/// The error of a forward verb that finds its volume bound to another
/// sandbox than the one it looked for before it locked the volume. No verb
/// moves a bound volume to another sandbox under one operation, so the
/// verbs of this crate leave no such row. Nothing is written.
fn other_sandbox() -> DbError {
    unreadable("a volume went to another sandbox under one operation")
}

/// Lock the `volumes` row `volume_id` of `org_id` until the caller's
/// transaction ends, and read its bind state.
///
/// `None` when no row has that id, when the row is of another organization
/// and when the volume is expired, as [`crate::volume_by_id`] reads it. Only
/// an available volume expires, so a bound volume is found at any age.
///
/// The expiry is judged in a second statement, after the row lock is held:
/// [`judge_locked_volume`]. The statement that takes the lock can wait for
/// another transaction, and would judge by the mount rows as they were
/// before it waited.
async fn lock_volume(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
) -> Result<Option<Locked>, DbError> {
    let lock = sqlx::query(sql!(
        "SELECT v.bind_state, v.latest_operation_id, v.bound_sandbox_id, v.node_id,
                v.node_asked_at IS NOT NULL AS node_asked,
                v.formatted_at IS NOT NULL AS formatted
           FROM volumes v
          WHERE v.id = $1
            AND v.org_id = $2
            FOR UPDATE"
    ));
    let row = lock
        .bind(volume_id)
        .bind(org_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if judge_locked_volume(tx, volume_id).await?.expired {
        return Ok(None);
    }
    Ok(Some(Locked {
        state: BindState::from_word(row.try_get("bind_state")?)?,
        latest_operation_id: row.try_get("latest_operation_id")?,
        bound_sandbox_id: row.try_get("bound_sandbox_id")?,
        node_id: row.try_get("node_id")?,
        node_asked: row.try_get("node_asked")?,
        formatted: row.try_get("formatted")?,
    }))
}

/// Remove the mount rows and the slot of a volume. A volume returns to
/// `available` only after this: the rows reference the sandbox that the
/// volume is bound to.
async fn delete_mounts_and_slot(tx: &mut Tx<'_>, volume_id: Uuid) -> Result<(), DbError> {
    sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = $1"))
        .bind(volume_id)
        .execute((&mut *tx).into_sqlx())
        .await?;
    sqlx::query(sql!("DELETE FROM volume_device_slots WHERE volume_id = $1"))
        .bind(volume_id)
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}

/// The first-version rule: a volume is mounted in at most one sandbox at a
/// time, and a mount in progress counts. This is the one place in the store
/// that applies it: a volume in any state but `available` takes no second
/// reservation, whichever sandbox asks. The schema holds the same rule in
/// one place, the single `bound_sandbox_id` of a volume that the foreign
/// keys of its mount rows and of its slot point at. To lift the rule, change
/// this function and those keys.
const fn takes_a_reservation(state: BindState) -> bool {
    match state {
        BindState::Available => true,
        BindState::Attaching | BindState::Attached | BindState::FailedBound => false,
    }
}

/// Bind an available volume that the caller has locked: `attaching`, with
/// the sandbox and the operation, and the command counter one higher.
/// Returns the new counter.
async fn write_reserved(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    sandbox_id: Uuid,
    operation_id: Uuid,
) -> Result<i64, DbError> {
    let row = sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $3,
                bound_sandbox_id = $4,
                latest_operation_id = $5,
                failure_reason = NULL,
                command_counter = command_counter + 1
          WHERE id = $1
            AND bind_state = $2
      RETURNING command_counter"
    ))
    .bind(volume_id)
    .bind(BindState::Available.as_str())
    .bind(BindState::Attaching.as_str())
    .bind(sandbox_id)
    .bind(operation_id)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(row.try_get("command_counter")?)
}

/// Take the lowest slot of the sandbox that no volume holds, for a volume
/// that is bound to the sandbox. `None` when every slot is held.
///
/// Two reservations of two volumes for one sandbox lock two rows, so both
/// can try one slot. The second waits for the first to end; if the first
/// committed, the slot is held and the second goes on to the next.
async fn take_slot(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    sandbox_id: Uuid,
    device_slots: u16,
) -> Result<Option<u16>, DbError> {
    for slot in 0..device_slots {
        let taken = sqlx::query(sql!(
            "INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
             VALUES ($1, $2, $3)
                 ON CONFLICT ON CONSTRAINT volume_device_slots_pkey DO NOTHING"
        ))
        .bind(sandbox_id)
        .bind(i64::from(slot))
        .bind(volume_id)
        .execute((&mut *tx).into_sqlx())
        .await?
        .rows_affected();
        if taken == 1 {
            return Ok(Some(slot));
        }
    }
    Ok(None)
}

/// Insert one mount row for each path. `false` when the sandbox already has
/// a mount at one of them, or `mounts` names one path twice; some rows may
/// then be in.
async fn insert_mounts(
    tx: &mut Tx<'_>,
    reservation: &MountReservation<'_>,
) -> Result<bool, DbError> {
    let mounts = reservation.mounts;
    let paths: Vec<&str> = mounts.iter().map(|mount| mount.path).collect();
    let subpaths: Vec<Option<&str>> = mounts.iter().map(|mount| mount.subpath).collect();
    let accesses: Vec<&str> = mounts
        .iter()
        .map(|mount| access_word(mount.access))
        .collect();
    // A path that the sandbox already has is skipped, not an error, so the
    // caller gets an answer.
    let inserted = sqlx::query(sql!(
        "INSERT INTO volume_mounts
                (volume_id, org_id, sandbox_id, path, subpath, access, operation_id)
         SELECT $1, $2, $3, m.path, m.subpath, m.access, $4
           FROM UNNEST($5::TEXT[], $6::TEXT[], $7::TEXT[]) AS m (path, subpath, access)
             ON CONFLICT ON CONSTRAINT volume_mounts_sandbox_id_path_key DO NOTHING"
    ))
    .bind(reservation.volume_id)
    .bind(reservation.org_id)
    .bind(reservation.sandbox_id)
    .bind(reservation.operation_id)
    .bind(paths)
    .bind(subpaths)
    .bind(accesses)
    .execute(tx.into_sqlx())
    .await?
    .rows_affected();
    Ok(usize::try_from(inserted).is_ok_and(|inserted| inserted == mounts.len()))
}

/// Reserve an available volume for a mount in a sandbox: `available` to
/// `attaching`, with the sandbox, the operation, one mount row for each
/// path, the lowest free slot of the sandbox, and the command counter one
/// higher.
///
/// A volume in use is refused with its state, see [`Reserve::InUse`]. A
/// sandbox can hold several volumes, each at paths and at a slot of its
/// own; a path that the sandbox already has is refused, see
/// [`Reserve::PathTaken`], and so is a sandbox with no free slot, see
/// [`Reserve::NoFreeSlot`]. When two reservations for one path or one slot
/// of one sandbox run at the same time, the second waits for the first to
/// end and then judges what the first left.
///
/// The verb locks the row of the sandbox `FOR SHARE` before it locks the
/// volume. A sandbox that has no row, or whose row is `deleted` or
/// `deleting`, takes no volume, see [`Reserve::SandboxGone`]. The caller's
/// transaction is `READ COMMITTED`: only there the verb reads a mark of
/// the sandbox that committed after the transaction began. At another
/// level the answer is [`Reserve::NotReadCommitted`].
///
/// The three writes are in a savepoint of the caller's transaction: a
/// refusal or an error after the first of them undoes it.
pub async fn reserve_volume(
    tx: &mut Tx<'_>,
    reservation: &MountReservation<'_>,
) -> Result<Reserve, DbError> {
    let MountReservation {
        org_id,
        volume_id,
        sandbox_id,
        operation_id,
        mounts,
        device_slots,
    } = *reservation;
    if mounts.is_empty() {
        return Ok(Reserve::NoMountPath);
    }
    let held = hold_sandbox(tx, Some(sandbox_id), org_id, volume_id, SandboxLock::Share).await?;
    if !held.read_committed {
        return Ok(Reserve::NotReadCommitted);
    }
    let Some(locked) = lock_volume(tx, org_id, volume_id).await? else {
        return Ok(Reserve::NotFound);
    };
    if !takes_a_reservation(locked.state) {
        return Ok(Reserve::InUse(locked.state));
    }
    if !held.here {
        return Ok(Reserve::SandboxGone);
    }

    // The slot and the mount rows reference the bound sandbox, so the
    // volume is bound first.
    let mut writes = tx.savepoint().await?;
    let command_counter = write_reserved(&mut writes, volume_id, sandbox_id, operation_id).await?;
    let Some(device_slot) = take_slot(&mut writes, volume_id, sandbox_id, device_slots).await?
    else {
        writes.rollback().await?;
        return Ok(Reserve::NoFreeSlot);
    };
    if !insert_mounts(&mut writes, reservation).await? {
        writes.rollback().await?;
        return Ok(Reserve::PathTaken);
    }
    writes.commit().await?;
    Ok(Reserve::Reserved {
        device_slot,
        command_counter,
    })
}

/// What a caller asks of a volume after its reservation.
#[derive(Clone, Copy)]
enum Step {
    /// A node is asked: this one.
    AskNode(Uuid),
    Formatted,
    Confirm,
    Fail,
    Cancel,
    /// The cleanup of a failed attach is done.
    Release,
    /// The sandbox of the volume is removed.
    ReleaseOfRemovedSandbox,
    /// The operation of the mount ended without success and left the
    /// volume `attaching`.
    EndAbandoned,
}

/// Every move of a reserved volume, in one place: whether `step` is open
/// from what the verb has locked, or why it is not.
///
/// - A node is asked: the volume stays `attaching`. Not open for a node
///   other than the one the volume is on.
/// - The file system is made: the volume stays `attaching`. Open only after
///   a node was asked.
/// - The mount is confirmed: `attaching` to `attached`. Open only after a
///   node was asked and the file system is made.
/// - The attach failed and no node was asked: the cancel leads from
///   `attaching` back to `available`.
/// - The attach failed after a node was asked: the cancel is not open, and
///   the failure leads from `attaching` to `failed_bound`. The volume then
///   stays bound until a cleanup frees it.
/// - The cleanup of a failed attach is done: the release leads from
///   `failed_bound` back to `available`.
/// - The sandbox is removed: the release leads from every bound state back
///   to `available`. Nothing else leaves `attached`.
/// - The operation of the mount ended without success and left the volume
///   `attaching`: the end is open from `attaching` only. Where it leads
///   depends on whether a node was asked, as for a failed attach.
///
/// A request that is refused before its operation starts calls no verb, so
/// nothing changes.
fn open(step: Step, locked: &Locked) -> Result<(), Refusal> {
    match (step, locked.state) {
        (Step::AskNode(node_id), BindState::Attaching) => match locked.node_id {
            Some(held) if held != node_id => Err(Refusal::OtherNode(held)),
            Some(_) | None => Ok(()),
        },
        (Step::Formatted, BindState::Attaching) => {
            if locked.node_asked {
                Ok(())
            } else {
                Err(Refusal::NodeNotAsked)
            }
        }
        (Step::Confirm, BindState::Attaching) => match (locked.node_asked, locked.formatted) {
            (true, true) => Ok(()),
            (true, false) => Err(Refusal::NotFormatted),
            (false, _) => Err(Refusal::NodeNotAsked),
        },
        (Step::Fail | Step::EndAbandoned, BindState::Attaching)
        | (Step::Release, BindState::FailedBound)
        | (
            Step::ReleaseOfRemovedSandbox,
            BindState::Attaching | BindState::Attached | BindState::FailedBound,
        ) => Ok(()),
        (Step::Cancel, BindState::Attaching) => {
            if locked.node_asked {
                Err(Refusal::NodeAsked)
            } else {
                Ok(())
            }
        }
        (
            Step::AskNode(_)
            | Step::Formatted
            | Step::Confirm
            | Step::Fail
            | Step::Cancel
            | Step::EndAbandoned,
            BindState::Available | BindState::Attached | BindState::FailedBound,
        )
        | (Step::Release, BindState::Available | BindState::Attaching | BindState::Attached)
        | (Step::ReleaseOfRemovedSandbox, BindState::Available) => {
            Err(Refusal::State(locked.state))
        }
    }
}

/// Judge `step` for the operation `operation_id` from what the verb has
/// locked: only the latest operation of the volume takes a step. `None`
/// when the step is open.
fn refusal_for(locked: Option<&Locked>, operation_id: Uuid, step: Step) -> Option<Refusal> {
    let Some(locked) = locked else {
        return Some(Refusal::NotFound);
    };
    if locked.latest_operation_id != Some(operation_id) {
        return Some(Refusal::OtherOperation);
    }
    open(step, locked).err()
}

/// Lock the volume and judge `step` for the operation `operation_id`, for
/// a step that ends a mount or frees a volume. `None` when the step is
/// open. The sandbox is not locked and not tested.
async fn refusal_of(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    step: Step,
) -> Result<Option<Refusal>, DbError> {
    let locked = lock_volume(tx, org_id, volume_id).await?;
    Ok(refusal_for(locked.as_ref(), operation_id, step))
}

/// Lock the sandbox of the volume `FOR SHARE`, then the volume, and judge
/// `step` for the operation `operation_id`, for a step that takes a mount
/// forward. `None` when the step is open.
///
/// A step that the volume itself refuses keeps that answer. One that is
/// open is refused when the sandbox is `deleted` or `deleting`.
async fn forward_refusal_of(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    step: Step,
) -> Result<Option<Refusal>, DbError> {
    let held = hold_sandbox(tx, None, org_id, volume_id, SandboxLock::Share).await?;
    if !held.read_committed {
        return Ok(Some(Refusal::NotReadCommitted));
    }
    let locked = lock_volume(tx, org_id, volume_id).await?;
    if let Some(refusal) = refusal_for(locked.as_ref(), operation_id, step) {
        return Ok(Some(refusal));
    }
    // The sandbox was read before the volume was locked. The lock that
    // this transaction holds is of the sandbox the volume was bound to then.
    if locked.and_then(|locked| locked.bound_sandbox_id) != held.sandbox_id {
        return Err(other_sandbox());
    }
    Ok((!held.here).then_some(Refusal::SandboxGone))
}

/// The owner of the file system as a row holds it: both columns or none,
/// each a value of 32 bits without a sign. Anything else is a decode error.
fn owner_of(row: &PgRow) -> Result<Option<FilesystemOwner>, DbError> {
    let uid: Option<i64> = row.try_get("owner_uid")?;
    let gid: Option<i64> = row.try_get("owner_gid")?;
    match (uid, gid) {
        (None, None) => Ok(None),
        (Some(uid), Some(gid)) => match (u32::try_from(uid), u32::try_from(gid)) {
            (Ok(uid), Ok(gid)) => Ok(Some(FilesystemOwner { uid, gid })),
            _ => Err(unreadable(&format!(
                "volume owner {uid}:{gid} is no uid and gid"
            ))),
        },
        _ => Err(unreadable(
            "a volume has one of the uid and the gid of its owner",
        )),
    }
}

/// Set the mark that a node is asked, and the node, the UUID of the file
/// system and its owner where the volume has none. The owner of a file
/// system that is made is not written, also where the volume has none. A
/// row whose owner is half a pair, or no uid and gid, is not found, so
/// nothing is written to it. Returns what the row then holds.
async fn write_node_asked(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
    node_id: Uuid,
    new_filesystem_uuid: Uuid,
    owner: FilesystemOwner,
) -> Result<NodeFacts, DbError> {
    let row = sqlx::query(sql!(
        "UPDATE volumes
            SET node_asked_at = COALESCE(node_asked_at, now()),
                node_id = COALESCE(node_id, $4),
                filesystem_uuid = COALESCE(filesystem_uuid, $5),
                owner_uid = CASE WHEN formatted_at IS NULL
                                 THEN COALESCE(owner_uid, $6) ELSE owner_uid END,
                owner_gid = CASE WHEN formatted_at IS NULL
                                 THEN COALESCE(owner_gid, $7) ELSE owner_gid END
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND (node_id IS NULL OR node_id = $4)
            AND (owner_uid IS NULL) = (owner_gid IS NULL)
            AND COALESCE(owner_uid BETWEEN 0 AND 4294967295
                         AND owner_gid BETWEEN 0 AND 4294967295, TRUE)
      RETURNING node_id, filesystem_uuid, formatted_at IS NOT NULL AS formatted,
                owner_uid, owner_gid, command_counter"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(node_id)
    .bind(new_filesystem_uuid)
    .bind(i64::from(owner.uid))
    .bind(i64::from(owner.gid))
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(NodeFacts {
        node_id: row.try_get("node_id")?,
        filesystem_uuid: row.try_get("filesystem_uuid")?,
        formatted: row.try_get("formatted")?,
        owner: owner_of(&row)?,
        command_counter: row.try_get("command_counter")?,
    })
}

/// Record that the mount of operation `operation_id` asks the node
/// `node_id`, before its first command goes there. The caller commits this
/// and only then sends the command: from here on the node may hold the
/// disk, so [`cancel_volume_attach`] is refused.
///
/// One statement sets four facts, each only where the volume has none:
/// the mark, the node, the UUID of the file system (`new_filesystem_uuid`,
/// which the caller makes for this call) and the owner of the file system
/// (`owner`, which the caller read from the node for this call). The answer
/// holds the facts as the store has them after the call. A volume that had a
/// UUID or an owner keeps it, and the caller sends that one to the node; so
/// a second call for the same operation changes nothing and answers the
/// same, and each repeat of the command that makes the file system carries
/// the owner of the first.
///
/// The owner of a file system that is made never changes: the statement
/// does not write it then, so the answer has the owner that the file system
/// was made for, whatever `owner` is. A volume that returns to `available`
/// without a file system loses its owner in the statement that frees it,
/// and its next mount stores the owner of its own call.
///
/// Refused when the volume is on another node ([`Refusal::OtherNode`]),
/// when another operation reserved the volume last and when the volume is
/// not `attaching`.
///
/// The verb locks the row of the sandbox `FOR SHARE` before it locks the
/// volume, and is refused while the sandbox is `deleted` or `deleting`
/// ([`Refusal::SandboxGone`]), also when it is sent a second time. The
/// caller's transaction is `READ COMMITTED`: only there the verb reads a
/// mark of the sandbox that committed after the transaction began. At
/// another level the answer is [`Refusal::NotReadCommitted`].
pub async fn mark_node_asked(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    node_id: Uuid,
    new_filesystem_uuid: Uuid,
    owner: FilesystemOwner,
) -> Result<AskNode, DbError> {
    let step = Step::AskNode(node_id);
    if let Some(refusal) = forward_refusal_of(tx, org_id, volume_id, operation_id, step).await? {
        return Ok(AskNode::Refused(refusal));
    }
    let facts = write_node_asked(
        tx,
        volume_id,
        operation_id,
        node_id,
        new_filesystem_uuid,
        owner,
    )
    .await?;
    Ok(AskNode::Asked(facts))
}

/// Record that the file system of an `attaching` volume is made, once: only
/// after a node was asked.
async fn write_formatted(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE volumes
            SET formatted_at = COALESCE(formatted_at, now())
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND node_asked_at IS NOT NULL
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(())
}

/// The node answered the mount of operation `operation_id` that the file
/// system of the volume is made. The fact is set once and stays for the
/// life of the volume; a second call changes nothing.
///
/// Refused while no node was asked ([`Refusal::NodeNotAsked`]), when
/// another operation reserved the volume last and when the volume is not
/// `attaching`.
///
/// The verb locks the row of the sandbox `FOR SHARE` before it locks the
/// volume, and is refused while the sandbox is `deleted` or `deleting`
/// ([`Refusal::SandboxGone`]). The caller's transaction is `READ
/// COMMITTED`, for the reason that [`mark_node_asked`] gives; at another
/// level the answer is [`Refusal::NotReadCommitted`].
pub async fn confirm_volume_formatted(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<Transition, DbError> {
    let step = Step::Formatted;
    if let Some(refusal) = forward_refusal_of(tx, org_id, volume_id, operation_id, step).await? {
        return Ok(Transition::Refused(refusal));
    }
    write_formatted(tx, volume_id, operation_id).await?;
    Ok(Transition::Done)
}

/// `attaching` to `attached`: only after a node was asked and the file
/// system is made.
async fn write_attached(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND node_asked_at IS NOT NULL
            AND formatted_at IS NOT NULL
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(BindState::Attached.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(())
}

/// The mount of operation `operation_id` is done: `attaching` to `attached`.
/// The sandbox, the mount rows and the slot stay.
///
/// Refused while no node was asked ([`Refusal::NodeNotAsked`]) and while
/// the file system is not made ([`Refusal::NotFormatted`]), when another
/// operation reserved the volume last and when the volume is not
/// `attaching`.
///
/// The verb locks the row of the sandbox `FOR SHARE` before it locks the
/// volume, and is refused while the sandbox is `deleted` or `deleting`
/// ([`Refusal::SandboxGone`]): no mount is confirmed after a mark of the
/// sandbox has committed. The caller's transaction is `READ COMMITTED`,
/// for the reason that [`mark_node_asked`] gives; at another level the
/// answer is [`Refusal::NotReadCommitted`].
pub async fn confirm_volume_attached(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<Transition, DbError> {
    let step = Step::Confirm;
    if let Some(refusal) = forward_refusal_of(tx, org_id, volume_id, operation_id, step).await? {
        return Ok(Transition::Refused(refusal));
    }
    write_attached(tx, volume_id, operation_id).await?;
    Ok(Transition::Done)
}

/// `attaching` to `failed_bound`, with the reason.
async fn write_failed(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
    reason: BindFailureReason,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4,
                failure_reason = $5
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(BindState::FailedBound.as_str())
    .bind(reason.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(())
}

/// The attach of operation `operation_id` failed, and it is unsafe, or not
/// certain, that another sandbox can take the volume: `attaching` to
/// `failed_bound`, with `reason`. The sandbox, the mount rows, the slot and
/// what is known of the node stay, so the volume stays in use: it does not
/// expire, is not deleted and takes no reservation.
///
/// This is the only end of a failed attach once a node was asked. Refused
/// when another operation reserved the volume last and when the volume is
/// not `attaching`.
pub async fn fail_volume_attach(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    reason: BindFailureReason,
) -> Result<Transition, DbError> {
    if let Some(refusal) = refusal_of(tx, org_id, volume_id, operation_id, Step::Fail).await? {
        return Ok(Transition::Refused(refusal));
    }
    write_failed(tx, volume_id, operation_id, reason).await?;
    Ok(Transition::Done)
}

/// `attaching` back to `available`, only while no node was asked. A volume
/// without a file system then has no owner of one. The caller has removed
/// the mount rows and the slot.
async fn write_cancelled(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4,
                bound_sandbox_id = NULL,
                owner_uid = CASE WHEN formatted_at IS NULL THEN NULL ELSE owner_uid END,
                owner_gid = CASE WHEN formatted_at IS NULL THEN NULL ELSE owner_gid END
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND node_asked_at IS NULL
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(BindState::Available.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(())
}

/// The attach of operation `operation_id` failed before a node was asked,
/// so no node holds the disk. `attaching` back to `available`: the mount
/// rows and the slot go and no sandbox is bound; `latest_operation_id` and
/// the command counter stay. The volume has the expiry time it had before.
///
/// Refused once a node was asked ([`Refusal::NodeAsked`]): the failure then
/// goes to [`fail_volume_attach`]. Also refused when another operation
/// reserved the volume last and when the volume is not `attaching`.
///
/// The three writes are in a savepoint of the caller's transaction: an
/// error after the first of them undoes it.
pub async fn cancel_volume_attach(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<Transition, DbError> {
    if let Some(refusal) = refusal_of(tx, org_id, volume_id, operation_id, Step::Cancel).await? {
        return Ok(Transition::Refused(refusal));
    }
    let mut writes = tx.savepoint().await?;
    delete_mounts_and_slot(&mut writes, volume_id).await?;
    write_cancelled(&mut writes, volume_id, operation_id).await?;
    writes.commit().await?;
    Ok(Transition::Done)
}

/// What begins on a bound volume, for [`begin_volume_operation`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationKind {
    /// One pass of the cleanup after a failed attach. It begins only on a
    /// `failed_bound` volume.
    CleanupPass,
    /// The removal of the sandbox that the volume is bound to. It begins on
    /// a volume in any bound state.
    SandboxRemoval,
}

/// The states that an operation of `kind` begins from.
const fn begins_from(kind: OperationKind) -> &'static [BindState] {
    match kind {
        OperationKind::CleanupPass => &[BindState::FailedBound],
        OperationKind::SandboxRemoval => &BOUND,
    }
}

/// An operation to begin on a bound volume.
#[derive(Clone, Copy, Debug)]
pub struct VolumeOperation {
    pub org_id: OrgId,
    pub volume_id: Uuid,
    /// The operation that begins: the latest operation of the volume after
    /// the call. A cleanup pass that goes on for the operation whose attach
    /// failed names that operation here and in `expected_operation_id`.
    pub operation_id: Uuid,
    /// The latest operation of the volume as the caller read it.
    pub expected_operation_id: Uuid,
    pub kind: OperationKind,
}

/// What [`begin_volume_operation`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Begin {
    /// The operation is the latest of the volume, and the command counter
    /// went up by one, to this value. Each command of the operation to a
    /// node carries it.
    Begun { command_counter: i64 },
    /// No row has that id, the row is of another organization, or the
    /// volume is expired.
    NotFound,
    /// The latest operation of the volume is not the expected one, or the
    /// volume is not in a state that an operation of this kind begins from.
    /// Nothing changed, and the caller stops.
    OtherOperation,
    /// A cleanup pass on a volume whose sandbox is `deleted` or `deleting`.
    /// Nothing changed. The removal of the sandbox takes the volume.
    SandboxGone,
    /// A cleanup pass in a transaction that is not `READ COMMITTED`. No
    /// row was locked and nothing changed.
    NotReadCommitted,
}

/// Whether an operation of `kind` takes a mount forward, so that it runs
/// only for a sandbox that is there. A cleanup pass does: its commands go
/// to the node of a sandbox that still runs. The removal of the sandbox
/// does not: it runs while the sandbox is `deleting` or `deleted`, and its
/// caller holds the sandbox.
const fn goes_forward(kind: OperationKind) -> bool {
    match kind {
        OperationKind::CleanupPass => true,
        OperationKind::SandboxRemoval => false,
    }
}

/// The words of `states`, as one array parameter of a statement.
fn words(states: &[BindState]) -> Vec<&'static str> {
    states.iter().map(|state| state.as_str()).collect()
}

/// Make `operation` the latest of its volume and raise the command counter,
/// only where the volume is in a state that the kind begins from and its
/// latest operation is the expected one. `None` when it is not; nothing is
/// then written.
async fn write_begun(tx: &mut Tx<'_>, operation: &VolumeOperation) -> Result<Option<i64>, DbError> {
    let row = sqlx::query(sql!(
        "UPDATE volumes
            SET latest_operation_id = $4,
                command_counter = command_counter + 1
          WHERE id = $1
            AND bind_state = ANY($2::TEXT[])
            AND latest_operation_id = $3
      RETURNING command_counter"
    ))
    .bind(operation.volume_id)
    .bind(words(begins_from(operation.kind)))
    .bind(operation.expected_operation_id)
    .bind(operation.operation_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(match row {
        Some(row) => Some(row.try_get("command_counter")?),
        None => None,
    })
}

/// Begin an operation that is not a mount on a bound volume: a pass of the
/// cleanup after a failed attach, or the removal of its sandbox. The
/// operation becomes the latest of the volume and the command counter goes
/// up by one; the state, the sandbox, the mount rows, the slot and what is
/// known of the node stay. The caller commits this before the first command
/// of the operation goes to a node, and each command carries the counter of
/// the answer, so a node tells them from a command of an earlier operation
/// or pass that arrives late.
///
/// The statement tests in its `WHERE` that the latest operation is
/// `expected_operation_id` and that the state is one the kind begins from:
/// a cleanup pass only `failed_bound`. A volume that another caller freed,
/// reserved again or took over meanwhile is a miss: nothing changes, the
/// counter stays, and the answer is [`Begin::OtherOperation`]. The operation
/// that was the latest before gets [`Refusal::OtherOperation`] from every
/// verb from then on.
///
/// The store does not know the result of an operation. A caller that begins
/// only for an operation without a final result tests that in this
/// transaction, with its own statement.
///
/// A cleanup pass locks the row of the sandbox `FOR NO KEY UPDATE` before
/// it locks the volume, so it does not run at the same time as a verb of a
/// mount for that sandbox: each then reads what the other committed. It
/// does not begin while the sandbox is `deleted` or `deleting`
/// ([`Begin::SandboxGone`]). Its transaction is `READ COMMITTED`, the level
/// at which it reads what committed after the transaction began; at
/// another level the answer is [`Begin::NotReadCommitted`]. The removal of
/// a sandbox locks and tests no sandbox row here.
pub async fn begin_volume_operation(
    tx: &mut Tx<'_>,
    operation: &VolumeOperation,
) -> Result<Begin, DbError> {
    let VolumeOperation {
        org_id,
        volume_id,
        kind,
        ..
    } = *operation;
    let held = if goes_forward(kind) {
        let lock = SandboxLock::NoKeyUpdate;
        let held = hold_sandbox(tx, None, org_id, volume_id, lock).await?;
        if !held.read_committed {
            return Ok(Begin::NotReadCommitted);
        }
        Some(held)
    } else {
        None
    };
    let Some(locked) = lock_volume(tx, org_id, volume_id).await? else {
        return Ok(Begin::NotFound);
    };
    // A pass that the volume itself refuses keeps that answer.
    let begins = locked.latest_operation_id == Some(operation.expected_operation_id)
        && begins_from(kind).contains(&locked.state);
    if let Some(held) = held.filter(|_| begins) {
        if locked.bound_sandbox_id != held.sandbox_id {
            return Err(other_sandbox());
        }
        if !held.here {
            return Ok(Begin::SandboxGone);
        }
    }
    Ok(match write_begun(tx, operation).await? {
        Some(command_counter) => Begin::Begun { command_counter },
        None => Begin::OtherOperation,
    })
}

/// What the node answered about the file of a volume that is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeFile {
    /// The node holds the file of the volume, or the caller does not know.
    /// The volume keeps its node.
    MayBeLeft,
    /// The node answered that no file of the volume is left on it. Only
    /// this makes a volume forget its node.
    NoneLeft,
}

/// A bound volume in one of the states `from` back to `available`: no
/// sandbox, no failure reason and no mark. With [`NodeFile::NoneLeft`] the
/// volume also forgets its node and that a file system was made: both were
/// facts of the file. A volume that then has no file system has no owner of
/// one. The caller has removed the mount rows and the slot.
async fn write_released(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
    from: &[BindState],
    node_file: NodeFile,
) -> Result<(), DbError> {
    let none_left = match node_file {
        NodeFile::MayBeLeft => false,
        NodeFile::NoneLeft => true,
    };
    sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4,
                bound_sandbox_id = NULL,
                failure_reason = NULL,
                node_asked_at = NULL,
                node_id = CASE WHEN $5 THEN NULL ELSE node_id END,
                formatted_at = CASE WHEN $5 THEN NULL ELSE formatted_at END,
                owner_uid = CASE WHEN $5 OR formatted_at IS NULL
                                 THEN NULL ELSE owner_uid END,
                owner_gid = CASE WHEN $5 OR formatted_at IS NULL
                                 THEN NULL ELSE owner_gid END
          WHERE id = $1
            AND bind_state = ANY($2::TEXT[])
            AND latest_operation_id = $3
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(words(from))
    .bind(operation_id)
    .bind(BindState::Available.as_str())
    .bind(none_left)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Judge `step`, a release, and write it: the mount rows and the slot go,
/// then the volume is `available`. The three writes are in a savepoint of
/// the caller's transaction.
async fn release(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    (step, from): (Step, &[BindState]),
    node_file: NodeFile,
) -> Result<Transition, DbError> {
    if let Some(refusal) = refusal_of(tx, org_id, volume_id, operation_id, step).await? {
        return Ok(Transition::Refused(refusal));
    }
    let mut writes = tx.savepoint().await?;
    delete_mounts_and_slot(&mut writes, volume_id).await?;
    write_released(&mut writes, volume_id, operation_id, from, node_file).await?;
    writes.commit().await?;
    Ok(Transition::Done)
}

/// The cleanup of the failed attach is done: the sandbox does not have the
/// disk. `failed_bound` back to `available`: the mount rows and the slot go,
/// no sandbox is bound, and the failure reason and the mark that a node was
/// asked are cleared, so the next mount starts as a first one does.
/// `latest_operation_id`, the command counter and the UUID of the file
/// system stay. The volume has the expiry time it had before.
///
/// `operation_id` is the operation that the caller cleaned for. The release
/// is refused when it is not the latest operation of the volume
/// ([`Refusal::OtherOperation`]): the volume was then reserved again or
/// taken over, and this cleanup has no say in it. It is also refused from
/// every state but `failed_bound`; an `attached` volume is let go only by
/// [`release_volume_of_removed_sandbox`].
///
/// The volume keeps its node, formatted or not, unless the caller hands in
/// the node's answer [`NodeFile::NoneLeft`]. Then the volume has no node
/// and no file system, and its next mount can ask any node.
pub async fn release_volume(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    node_file: NodeFile,
) -> Result<Transition, DbError> {
    let release_failed = (Step::Release, [BindState::FailedBound].as_slice());
    release(
        tx,
        org_id,
        volume_id,
        operation_id,
        release_failed,
        node_file,
    )
    .await
}

/// Let a volume go with its sandbox: from any bound state back to
/// `available`, as [`release_volume`] writes it. The caller calls this in
/// the transaction that removes the sandbox row, and nowhere else: it is
/// the only way out of `attached`, and the store cannot see the sandbox, so
/// the caller's transaction is what makes "the sandbox is gone" and "the
/// volume is free" one fact.
///
/// `operation_id` is the operation of the removal, which
/// [`begin_volume_operation`] made the latest of the volume. Refused for
/// another operation and for an `available` volume.
pub async fn release_volume_of_removed_sandbox(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    node_file: NodeFile,
) -> Result<Transition, DbError> {
    let release_bound = (Step::ReleaseOfRemovedSandbox, BOUND.as_slice());
    release(
        tx,
        org_id,
        volume_id,
        operation_id,
        release_bound,
        node_file,
    )
    .await
}

/// What [`end_abandoned_attach`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbandonedAttach {
    /// No node was asked: the volume is `available` again, without its
    /// mount rows and its slot, as after [`cancel_volume_attach`].
    Cancelled,
    /// A node was asked: the volume is `failed_bound` with the reason
    /// [`BindFailureReason::AttachOutcomeUnknown`], and a cleanup follows.
    Failed,
    /// The volume is not there, is not `attaching`, or its latest operation
    /// is not the expected one. Nothing changed.
    Refused(Refusal),
    /// The latest operation of the volume succeeded, yet the volume is
    /// still `attaching`. A mount that succeeded has confirmed the attach,
    /// so this is a fault and not an abandoned attach: the sandbox may use
    /// the volume. Nothing changed, and the caller reports it.
    OperationSucceeded,
    /// The latest operation of the volume is not finished. Nothing changed.
    OperationNotFinished,
}

/// The state words of an operation that ended without success, as one
/// array parameter of a statement.
fn unsuccessful_end_words() -> Vec<String> {
    [
        OperationState::Failed,
        OperationState::Canceled,
        OperationState::Expired,
    ]
    .iter()
    .map(|state| state.as_str().to_owned())
    .collect()
}

/// An abandoned attach back to `available`, only while no node was asked
/// and only where the latest operation ended without success. `false` when the
/// statement found no such row; nothing is then written. A volume without a
/// file system then has no owner of one. The caller has removed the mount
/// rows and the slot.
async fn write_abandoned_cancelled(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<bool, DbError> {
    let row = sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4,
                bound_sandbox_id = NULL,
                owner_uid = CASE WHEN formatted_at IS NULL THEN NULL ELSE owner_uid END,
                owner_gid = CASE WHEN formatted_at IS NULL THEN NULL ELSE owner_gid END
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND node_asked_at IS NULL
            AND EXISTS (SELECT 1
                          FROM public_operations
                         WHERE operation_id = volumes.latest_operation_id
                           AND state = ANY($5::TEXT[]))
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(BindState::Available.as_str())
    .bind(unsuccessful_end_words())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(row.is_some())
}

/// An abandoned attach to `failed_bound`, only after a node was asked and
/// only where the latest operation ended without success. `false` when the
/// statement found no such row; nothing is then written.
async fn write_abandoned_failed(
    tx: &mut Tx<'_>,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<bool, DbError> {
    let row = sqlx::query(sql!(
        "UPDATE volumes
            SET bind_state = $4,
                failure_reason = $5
          WHERE id = $1
            AND bind_state = $2
            AND latest_operation_id = $3
            AND node_asked_at IS NOT NULL
            AND EXISTS (SELECT 1
                          FROM public_operations
                         WHERE operation_id = volumes.latest_operation_id
                           AND state = ANY($6::TEXT[]))
      RETURNING id"
    ))
    .bind(volume_id)
    .bind(BindState::Attaching.as_str())
    .bind(operation_id)
    .bind(BindState::FailedBound.as_str())
    .bind(BindFailureReason::AttachOutcomeUnknown.as_str())
    .bind(unsuccessful_end_words())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(row.is_some())
}

/// Why a statement of [`end_abandoned_attach`] found no row for an
/// `attaching` volume under `operation_id`: the operation succeeded, or it
/// is not finished. An operation that has no row is not finished.
async fn not_ended(tx: &mut Tx<'_>, operation_id: Uuid) -> Result<AbandonedAttach, DbError> {
    let succeeded = sqlx::query(sql!(
        "SELECT 1
           FROM public_operations
          WHERE operation_id = $1
            AND state = $2"
    ))
    .bind(operation_id)
    .bind(OperationState::Succeeded.as_str())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(if succeeded.is_some() {
        AbandonedAttach::OperationSucceeded
    } else {
        AbandonedAttach::OperationNotFinished
    })
}

/// End an attach that its operation left behind: the volume is still
/// `attaching` and the operation that reserved it ended without success, so
/// no one goes on with the mount. A cleanup pass calls this for such a
/// volume.
///
/// - No node was asked: no node holds the disk, and the volume goes back
///   to `available` as [`cancel_volume_attach`] writes it.
/// - A node was asked: the node may hold the disk, and the volume goes to
///   `failed_bound` with [`BindFailureReason::AttachOutcomeUnknown`]. The
///   cleanup then takes it as it takes every failed attach: with
///   [`begin_volume_operation`] and, in the end, [`release_volume`].
///
/// `latest_operation_id` and the command counter stay. Each statement tests
/// in its `WHERE` the state, that the latest operation is
/// `expected_operation_id`, the mark, and that the row of that operation in
/// `public_operations` is failed, canceled or expired. The writes of the
/// first case are in a savepoint of the caller's transaction. The verb
/// writes rows of the volume only and never the row of the operation.
///
/// Two operations are not ended, and nothing changes:
///
/// - One that is queued or running, or that has no row, is not finished:
///   the answer is [`AbandonedAttach::OperationNotFinished`].
/// - One that succeeded while its volume is still `attaching`: the answer
///   is [`AbandonedAttach::OperationSucceeded`]. The sandbox may use the
///   volume, so it is not freed and not failed; the caller reports it.
///
/// The verb holds the lock of the volumes row, so a mark of the same mount
/// is written either before it, and is then seen, or after it, and is then
/// refused, because the volume is not `attaching` any more.
pub async fn end_abandoned_attach(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    volume_id: Uuid,
    expected_operation_id: Uuid,
) -> Result<AbandonedAttach, DbError> {
    let Some(locked) = lock_volume(tx, org_id, volume_id).await? else {
        return Ok(AbandonedAttach::Refused(Refusal::NotFound));
    };
    if locked.latest_operation_id != Some(expected_operation_id) {
        return Ok(AbandonedAttach::Refused(Refusal::OtherOperation));
    }
    if let Err(refusal) = open(Step::EndAbandoned, &locked) {
        return Ok(AbandonedAttach::Refused(refusal));
    }
    if locked.node_asked {
        let failed = write_abandoned_failed(tx, volume_id, expected_operation_id).await?;
        return if failed {
            Ok(AbandonedAttach::Failed)
        } else {
            not_ended(tx, expected_operation_id).await
        };
    }
    let mut writes = tx.savepoint().await?;
    delete_mounts_and_slot(&mut writes, volume_id).await?;
    if !write_abandoned_cancelled(&mut writes, volume_id, expected_operation_id).await? {
        writes.rollback().await?;
        return not_ended(tx, expected_operation_id).await;
    }
    writes.commit().await?;
    Ok(AbandonedAttach::Cancelled)
}

/// How a volume is bound, as [`volume_binding`] reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VolumeBinding {
    /// Not in use.
    Available {
        /// The latest operation of the volume; `None` when none ever
        /// reserved it.
        latest_operation_id: Option<Uuid>,
        /// The command counter of the volume.
        command_counter: i64,
        file: VolumeFile,
    },
    /// In use.
    Bound(BoundVolume),
}

impl VolumeBinding {
    pub const fn state(&self) -> BindState {
        match self {
            Self::Available { .. } => BindState::Available,
            Self::Bound(bound) => match bound.state {
                BoundState::Attaching => BindState::Attaching,
                BoundState::Attached => BindState::Attached,
                BoundState::FailedBound(_) => BindState::FailedBound,
            },
        }
    }

    /// The command counter of the volume.
    pub const fn command_counter(&self) -> i64 {
        match self {
            Self::Available {
                command_counter, ..
            } => *command_counter,
            Self::Bound(bound) => bound.command_counter,
        }
    }

    /// What the store holds of the file of the volume.
    pub const fn file(&self) -> VolumeFile {
        match self {
            Self::Available { file, .. } => *file,
            Self::Bound(bound) => bound.file,
        }
    }
}

/// What the store holds of the file of a volume on a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeFile {
    /// The node that holds the file, or was asked to hold it. `None` when
    /// no node was asked yet and after a node answered that no file is
    /// left.
    pub node_id: Option<Uuid>,
    /// The UUID of the file system. `None` until the first mount asks a
    /// node.
    pub filesystem_uuid: Option<Uuid>,
    /// Whether a node has answered that the file system is made.
    pub formatted: bool,
    /// The owner of the file system: of one that is made, or of one that a
    /// node is asked to make. `None` when no node was asked for one yet and
    /// when the volume was freed without a file system.
    pub owner: Option<FilesystemOwner>,
}

/// A volume in use: the sandbox it is bound to, its latest operation, what
/// a command to its node carries, and its mounts in that sandbox.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundVolume {
    pub state: BoundState,
    pub sandbox_id: Uuid,
    /// The latest operation of the volume: the mount that reserved it, or
    /// the operation that began on it since.
    pub latest_operation_id: Uuid,
    /// The slot of the sandbox at which the disk is connected.
    pub device_slot: u16,
    /// The command counter of the volume. A command of the latest
    /// operation to a node carries this value.
    pub command_counter: i64,
    /// Whether a node was asked for this mount, so that it may hold the
    /// disk.
    pub node_asked: bool,
    pub file: VolumeFile,
    pub mounts: BoundMounts,
}

/// The state of a volume in use. Only a failed attach has a reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundState {
    Attaching,
    Attached,
    FailedBound(BindFailureReason),
}

/// The mounts of a bound volume, in the order of their paths. A bound
/// volume has at least one, so there is always a first. A mount names no
/// sandbox: each is in [`BoundVolume::sandbox_id`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundMounts {
    pub first: BoundMount,
    pub rest: Vec<BoundMount>,
}

impl BoundMounts {
    /// The first mount and then the rest.
    pub fn iter(&self) -> impl Iterator<Item = &BoundMount> {
        std::iter::once(&self.first).chain(&self.rest)
    }
}

/// One path at which a bound volume is mounted, as the store holds it.
/// `operation_id` is the operation that reserved this mount.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundMount {
    pub path: String,
    pub subpath: Option<String>,
    pub access: MountAccess,
    pub operation_id: Uuid,
}

/// A decode error for a row that this code cannot read. The verbs of this
/// crate write no such row.
fn unreadable(what: &str) -> DbError {
    DbError::from(sqlx::Error::Decode(what.into()))
}

/// The reason that the column word names. An unknown word is a decode
/// error.
fn reason_from_word(word: &str) -> Result<BindFailureReason, DbError> {
    BindFailureReason::ALL
        .into_iter()
        .find(|reason| reason.as_str() == word)
        .ok_or_else(|| unreadable(&format!("unknown volume failure reason {word:?}")))
}

/// The access that the column word names. An unknown word is a decode
/// error.
fn access_from_word(word: &str) -> Result<MountAccess, DbError> {
    [MountAccess::Read, MountAccess::Write]
        .into_iter()
        .find(|access| access_word(*access) == word)
        .ok_or_else(|| unreadable(&format!("unknown volume mount access {word:?}")))
}

/// The mount of a row of [`volume_binding`]; `None` for the one row of a
/// volume that has no mount.
fn mount_of(row: &PgRow) -> Result<Option<BoundMount>, DbError> {
    let Some(path) = row.try_get::<Option<String>, _>("path")? else {
        return Ok(None);
    };
    Ok(Some(BoundMount {
        path,
        subpath: row.try_get("subpath")?,
        access: access_from_word(row.try_get("access")?)?,
        operation_id: row.try_get("operation_id")?,
    }))
}

/// Read how the volume `volume_id` of the organization `org_id` is bound:
/// its state, its latest operation, its command counter and what the store
/// holds of its file on a node; and, for a volume in use, its sandbox, its
/// device slot, the reason of a failed attach, whether a node was asked,
/// and its mounts. A caller that sends a command to a node reads the slot
/// and the counter here: the store is the only place that holds them.
///
/// `None` when no row has that id, when the row is of another organization
/// and when the volume is expired, as [`crate::volume_by_id`] reads it. A
/// volume in use is not expired, so the read returns it at any age.
///
/// The read is one statement and takes no lock. Every verb writes the row,
/// its mount rows and its slot in one transaction, so what the read returns
/// is of one moment. A caller that acts on it calls a verb, which locks the
/// row and judges it again.
///
/// An error of kind `Decode` for a row that no verb writes: a volume in use
/// that has no mount row, no slot or no latest operation, a slot that is
/// not a slot number, an owner with one of its two ids or with an id that is
/// no uid or gid, a failure reason on a volume whose attach did not
/// fail or none on one whose attach did, a sandbox on an available volume,
/// and a state, a reason or an access word that the code does not know.
/// The schema refuses some of these rows.
pub async fn volume_binding(
    executor: impl Executor<'_>,
    org_id: OrgId,
    volume_id: Uuid,
) -> Result<Option<VolumeBinding>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT v.bind_state, v.bound_sandbox_id, v.latest_operation_id,
                    v.failure_reason, v.command_counter, v.node_id, v.filesystem_uuid,
                    v.node_asked_at IS NOT NULL AS node_asked,
                    v.formatted_at IS NOT NULL AS formatted,
                    v.owner_uid, v.owner_gid,
                    s.slot, m.path, m.subpath, m.access, m.operation_id
               FROM volumes v
               LEFT JOIN volume_device_slots s ON s.volume_id = v.id
               LEFT JOIN volume_mounts m ON m.volume_id = v.id
              WHERE v.id = $1
                AND v.org_id = $2
                AND NOT ({expired})
              ORDER BY m.path"
        ))
    });
    let rows = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(volume_id)
        .bind(org_id)
        .fetch_all(executor.into_sqlx())
        .await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let state = BindState::from_word(row.try_get("bind_state")?)?;
    let sandbox_id: Option<Uuid> = row.try_get("bound_sandbox_id")?;
    let latest_operation_id: Option<Uuid> = row.try_get("latest_operation_id")?;
    let failure_reason = row
        .try_get::<Option<&str>, _>("failure_reason")?
        .map(reason_from_word)
        .transpose()?;
    let command_counter: i64 = row.try_get("command_counter")?;
    let node_asked: bool = row.try_get("node_asked")?;
    let file = VolumeFile {
        node_id: row.try_get("node_id")?,
        filesystem_uuid: row.try_get("filesystem_uuid")?,
        formatted: row.try_get("formatted")?,
        owner: owner_of(row)?,
    };
    let device_slot = row
        .try_get::<Option<i64>, _>("slot")?
        .map(|slot| {
            u16::try_from(slot)
                .map_err(|_| unreadable(&format!("volume device slot {slot} is no slot number")))
        })
        .transpose()?;
    let mut mounts = Vec::with_capacity(rows.len());
    for row in &rows {
        mounts.extend(mount_of(row)?);
    }
    let mut mounts = mounts.into_iter();
    let first = mounts.next();
    let mounts = first.map(|first| BoundMounts {
        first,
        rest: mounts.collect(),
    });

    let misfit = || {
        unreadable("the bind columns, the slot and the mount rows of a volume do not fit its state")
    };
    let bound_state = match (state, failure_reason) {
        (BindState::Available, None) => None,
        (BindState::Attaching, None) => Some(BoundState::Attaching),
        (BindState::Attached, None) => Some(BoundState::Attached),
        (BindState::FailedBound, Some(reason)) => Some(BoundState::FailedBound(reason)),
        (BindState::Available | BindState::Attaching | BindState::Attached, Some(_))
        | (BindState::FailedBound, None) => return Err(misfit()),
    };
    match (
        bound_state,
        sandbox_id,
        latest_operation_id,
        device_slot,
        mounts,
    ) {
        (None, None, latest_operation_id, None, None) => Ok(Some(VolumeBinding::Available {
            latest_operation_id,
            command_counter,
            file,
        })),
        (
            Some(state),
            Some(sandbox_id),
            Some(latest_operation_id),
            Some(device_slot),
            Some(mounts),
        ) => Ok(Some(VolumeBinding::Bound(BoundVolume {
            state,
            sandbox_id,
            latest_operation_id,
            device_slot,
            command_counter,
            node_asked,
            file,
            mounts,
        }))),
        _ => Err(misfit()),
    }
}

/// What a caller outside the crate cannot do. These examples are tests: they
/// compile as a caller of the crate does. Each `compile_fail` example is
/// followed by the same text with a transaction in place of the connection,
/// and that one compiles.
#[cfg(doctest)]
mod outside_callers {
    /// A reservation writes the volume, a slot and the mount rows. It takes
    /// a transaction, so a caller that holds a plain connection, where each
    /// statement would commit by itself, does not compile.
    ///
    /// ```compile_fail,E0308
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{MountReservation, Reserve, reserve_volume};
    ///
    /// async fn caller(
    ///     held: &mut sqlx::PgConnection,
    ///     reservation: &MountReservation<'_>,
    /// ) -> Result<Reserve, DbError> {
    ///     reserve_volume(held, reservation).await
    /// }
    /// ```
    ///
    /// ```
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{MountReservation, Reserve, reserve_volume};
    ///
    /// async fn caller(
    ///     held: &mut pplx_space_postgres_pool::Tx<'_>,
    ///     reservation: &MountReservation<'_>,
    /// ) -> Result<Reserve, DbError> {
    ///     reserve_volume(held, reservation).await
    /// }
    /// ```
    fn a_reservation_takes_a_transaction_and_not_a_connection() {}

    /// A verb for a reserved volume locks the row and then writes, and the
    /// cancel writes three statements. Each takes a transaction, here the
    /// cancel.
    ///
    /// ```compile_fail,E0308
    /// use pplx_space_accounts::OrgId;
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{Transition, cancel_volume_attach};
    /// use uuid::Uuid;
    ///
    /// async fn caller(
    ///     held: &mut sqlx::PgConnection,
    ///     org_id: OrgId,
    ///     id: Uuid,
    /// ) -> Result<Transition, DbError> {
    ///     cancel_volume_attach(held, org_id, id, id).await
    /// }
    /// ```
    ///
    /// ```
    /// use pplx_space_accounts::OrgId;
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{Transition, cancel_volume_attach};
    /// use uuid::Uuid;
    ///
    /// async fn caller(
    ///     held: &mut pplx_space_postgres_pool::Tx<'_>,
    ///     org_id: OrgId,
    ///     id: Uuid,
    /// ) -> Result<Transition, DbError> {
    ///     cancel_volume_attach(held, org_id, id, id).await
    /// }
    /// ```
    fn a_cancel_takes_a_transaction_and_not_a_connection() {}

    /// A release removes the mount rows and the slot and then writes the
    /// volume, and its caller ends its operation in the same transaction.
    /// It takes a transaction.
    ///
    /// ```compile_fail,E0308
    /// use pplx_space_accounts::OrgId;
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{NodeFile, Transition, release_volume};
    /// use uuid::Uuid;
    ///
    /// async fn caller(
    ///     held: &mut sqlx::PgConnection,
    ///     org_id: OrgId,
    ///     id: Uuid,
    /// ) -> Result<Transition, DbError> {
    ///     release_volume(held, org_id, id, id, NodeFile::MayBeLeft).await
    /// }
    /// ```
    ///
    /// ```
    /// use pplx_space_accounts::OrgId;
    /// use pplx_space_postgres_pool::DbError;
    /// use pplx_space_volume_store::{NodeFile, Transition, release_volume};
    /// use uuid::Uuid;
    ///
    /// async fn caller(
    ///     held: &mut pplx_space_postgres_pool::Tx<'_>,
    ///     org_id: OrgId,
    ///     id: Uuid,
    /// ) -> Result<Transition, DbError> {
    ///     release_volume(held, org_id, id, id, NodeFile::MayBeLeft).await
    /// }
    /// ```
    fn a_release_takes_a_transaction_and_not_a_connection() {}
}

#[cfg(test)]
mod abandoned_tests;
#[cfg(test)]
mod binding_tests;
#[cfg(test)]
mod owner_tests;
#[cfg(test)]
mod release_tests;
#[cfg(test)]
mod sandbox_tests;
#[cfg(test)]
mod tests;
