//! The verbs that reserve a volume for a mount and take it through the
//! mount. Each test of a refusal checks the answer and that every `volumes`
//! row, every `volume_mounts` row and every `volume_device_slots` row is as
//! it was. Each test starts with [`test_db`], where the sandboxes of the
//! cases have their rows.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDb, pg_test_db};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind, Executor, Tx};
use pplx_space_public_api::mounts::MountAccess;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    AskNode, BindFailureReason, BindState, FilesystemOwner, MountPath, MountReservation, NodeFacts,
    NodeFile, Refusal, Reserve, Transition, cancel_volume_attach, confirm_volume_attached,
    confirm_volume_formatted, fail_volume_attach, mark_node_asked, release_volume, reserve_volume,
    write_attached, write_cancelled, write_failed, write_formatted, write_node_asked,
    write_reserved,
};
use crate::in_use_tests::wait_until_blocked;
use crate::{
    NewVolume, count_expired_volumes, delete_volume, insert_volume, lock_volume_owner,
    prune_expired_volumes, volume_by_id,
};

const HOUR: i64 = 60 * 60;

/// The slots that a sandbox of these tests has.
pub(crate) const SLOTS: u16 = 3;

pub(crate) const DATA: MountPath<'static> = MountPath {
    path: "/data",
    subpath: None,
    access: MountAccess::Write,
};

const OTHER: MountPath<'static> = MountPath {
    path: "/other",
    ..DATA
};

pub(crate) fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// The sandbox of case `n`.
pub(crate) fn sandbox(n: u128) -> Uuid {
    id(1000 + n)
}

/// The number of the last case whose sandbox has a row in [`test_db`].
const LAST_CASE: u128 = 99;

/// A database for a test of the verbs: the sandbox of each case from 1 to
/// [`LAST_CASE`] has its row, started, of the seed user in the seed
/// organization. A volume is bound only to a sandbox that has its row.
pub(crate) async fn test_db() -> TestResult<TestDb> {
    let db = pg_test_db().await?;
    let sandboxes: Vec<Uuid> = (1..=LAST_CASE).map(sandbox).collect();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
         SELECT s.id, $2, $3, 'started', 1 FROM UNNEST($1::UUID[]) AS s (id)"
    ))
    .bind(sandboxes)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    Ok(db)
}

/// The operation of case `n`.
pub(crate) fn operation(n: u128) -> Uuid {
    id(2000 + n)
}

/// The node of case `n`.
pub(crate) fn node(n: u128) -> Uuid {
    id(3000 + n)
}

/// The UUID that the caller of case `n` makes for a file system.
pub(crate) fn filesystem(n: u128) -> Uuid {
    id(4000 + n)
}

/// The owner that the caller of case `n` read from its node.
pub(crate) const fn owner(n: u32) -> FilesystemOwner {
    FilesystemOwner {
        uid: 5000 + n,
        gid: 6000 + n,
    }
}

pub(crate) fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG_ID)
}

/// A transaction of the kind that the verbs take.
pub(crate) async fn begin(pool: &PgPool) -> Result<Tx<'static>, DbError> {
    Db::from(pool.clone()).begin().await
}

pub(crate) async fn insert_org_with_user(pool: &PgPool, org_id: Uuid, user_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, 'bind test', $2)"
    ))
    .bind(org_id)
    .bind(format!("bind-test-{org_id}"))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($1, $2, 'unused', 'bind test', $3, 'member')"
    ))
    .bind(user_id)
    .bind(format!("bind-test-{user_id}@example.com"))
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert volume `id` of `user_id` in `org_id` with the store's own verb: it
/// is available and its `created_at` is the database's `now()`.
pub(crate) async fn insert_for(
    executor: impl Executor<'_>,
    id: Uuid,
    org_id: Uuid,
    user_id: Uuid,
) -> TestResult {
    let new = NewVolume {
        id,
        org_id: OrgId::from_uuid(org_id),
        user_id: UserId::from_uuid(user_id),
        tenant_id: None,
        created_by: None,
        limit_mib: 1,
    };
    insert_volume(executor, &new).await?;
    Ok(())
}

pub(crate) async fn insert(executor: impl Executor<'_>, id: Uuid) -> TestResult {
    insert_for(executor, id, SEED_ORG_ID, SEED_USER_ID).await
}

/// Make volume `id` `past_expiry_secs` seconds older than 720 hours, by the
/// database clock.
pub(crate) async fn backdate(
    executor: impl Executor<'_>,
    id: Uuid,
    past_expiry_secs: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes
            SET created_at = now() - INTERVAL '720 hours' - ($2::BIGINT * INTERVAL '1 second')
          WHERE id = $1"
    ))
    .bind(id)
    .bind(past_expiry_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// A reservation of a volume of the seed organization, for a sandbox with
/// [`SLOTS`] slots.
pub(crate) fn reservation<'a>(
    volume_id: Uuid,
    sandbox_id: Uuid,
    operation_id: Uuid,
    mounts: &'a [MountPath<'a>],
) -> MountReservation<'a> {
    MountReservation {
        org_id: seed_org(),
        volume_id,
        sandbox_id,
        operation_id,
        mounts,
        device_slots: SLOTS,
    }
}

/// What a caller asks of a volume after its reservation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ask {
    /// Ask the node of case 1, with the file-system UUID and the owner of
    /// case 1.
    Node,
    Formatted,
    Confirm,
    Fail,
    Cancel,
}

pub(crate) const ASKS: [Ask; 5] = [
    Ask::Node,
    Ask::Formatted,
    Ask::Confirm,
    Ask::Fail,
    Ask::Cancel,
];

/// Call the verb of `ask` and keep the store's own error.
pub(crate) async fn try_ask(
    tx: &mut Tx<'_>,
    ask: Ask,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
) -> Result<Transition, DbError> {
    match ask {
        Ask::Node => {
            let asked = mark_node_asked(
                tx,
                org_id,
                volume_id,
                operation_id,
                node(1),
                filesystem(1),
                owner(1),
            );
            Ok(match asked.await? {
                AskNode::Asked(_) => Transition::Done,
                AskNode::Refused(refusal) => Transition::Refused(refusal),
            })
        }
        Ask::Formatted => confirm_volume_formatted(tx, org_id, volume_id, operation_id).await,
        Ask::Confirm => confirm_volume_attached(tx, org_id, volume_id, operation_id).await,
        Ask::Fail => {
            let reason = BindFailureReason::MountFailed;
            fail_volume_attach(tx, org_id, volume_id, operation_id, reason).await
        }
        Ask::Cancel => cancel_volume_attach(tx, org_id, volume_id, operation_id).await,
    }
}

/// Call the verb of `ask` for a volume of the seed organization.
pub(crate) async fn ask(
    tx: &mut Tx<'_>,
    ask: Ask,
    volume_id: Uuid,
    operation_id: Uuid,
) -> TestResult<Transition> {
    Ok(try_ask(tx, ask, seed_org(), volume_id, operation_id).await?)
}

/// Call each verb of `asks` in turn; each must be done.
async fn all_done(
    tx: &mut Tx<'_>,
    asks: &[Ask],
    volume_id: Uuid,
    operation_id: Uuid,
) -> TestResult {
    for asked in asks {
        let answer = ask(tx, *asked, volume_id, operation_id).await?;
        assert_eq!(answer, Transition::Done, "{asked:?}");
    }
    Ok(())
}

/// Insert volume `volume_id` and bring it into `state` with the verbs, in
/// one committed transaction: reserved at `/data` in `sandbox_id` by
/// `operation_id`, and then
///
/// - `Attaching`: nothing more, so no node is asked;
/// - `Attached`: the node of case 1 asked, formatted, confirmed;
/// - `FailedBound`: failed before a node was asked;
/// - `Available`: cancelled.
///
/// So `operation_id` is the latest operation of the volume in every state.
pub(crate) async fn volume_in(
    pool: &PgPool,
    volume_id: Uuid,
    state: BindState,
    sandbox_id: Uuid,
    operation_id: Uuid,
) -> TestResult {
    insert(pool, volume_id).await?;
    let mut tx = begin(pool).await?;
    let reserved = reservation(volume_id, sandbox_id, operation_id, &[DATA]);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    let then: &[Ask] = match state {
        BindState::Attaching => &[],
        BindState::Attached => &[Ask::Node, Ask::Formatted, Ask::Confirm],
        BindState::FailedBound => &[Ask::Fail],
        BindState::Available => &[Ask::Cancel],
    };
    all_done(&mut tx, then, volume_id, operation_id).await?;
    tx.commit().await?;
    Ok(())
}

/// Insert volume `n`, reserve it at `/data` for case `n` and take it
/// through `asks`, committed.
pub(crate) async fn volume_after(pool: &PgPool, n: u128, asks: &[Ask]) -> TestResult {
    volume_in(pool, id(n), BindState::Attaching, sandbox(n), operation(n)).await?;
    let mut tx = begin(pool).await?;
    all_done(&mut tx, asks, id(n), operation(n)).await?;
    tx.commit().await?;
    Ok(())
}

/// Every `volumes` row, every `volume_mounts` row and every
/// `volume_device_slots` row, each whole, as text.
pub(crate) async fn everything(executor: impl Executor<'_>) -> TestResult<Vec<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(v)::TEXT FROM volumes v
          UNION ALL
         SELECT to_jsonb(m)::TEXT FROM volume_mounts m
          UNION ALL
         SELECT to_jsonb(s)::TEXT FROM volume_device_slots s
          ORDER BY 1"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The columns of a `volumes` row that no verb of the mount may change, as
/// text. The owner of the file system is not among them.
pub(crate) async fn rest_of(executor: impl Executor<'_>, id: Uuid) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT (to_jsonb(v) - 'bind_state' - 'bound_sandbox_id' - 'latest_operation_id'
                 - 'failure_reason' - 'node_id' - 'filesystem_uuid' - 'node_asked_at'
                 - 'formatted_at' - 'command_counter' - 'owner_uid' - 'owner_gid')::TEXT
           FROM volumes v
          WHERE v.id = $1"
    ))
    .bind(id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The state, the bound sandbox, the latest operation and the failure
/// reason of a volume.
pub(crate) type Bind = (String, Option<Uuid>, Option<Uuid>, Option<String>);

pub(crate) fn bind(
    state: BindState,
    sandbox_id: Option<Uuid>,
    operation_id: Option<Uuid>,
    reason: Option<BindFailureReason>,
) -> Bind {
    (
        state.as_str().to_owned(),
        sandbox_id,
        operation_id,
        reason.map(|reason| reason.as_str().to_owned()),
    )
}

pub(crate) async fn bind_of(executor: impl Executor<'_>, id: Uuid) -> TestResult<Bind> {
    Ok(sqlx::query_as(sql!(
        "SELECT bind_state, bound_sandbox_id, latest_operation_id, failure_reason
           FROM volumes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The node, the UUID of the file system, whether a node was asked, whether
/// the file system is made, and the command counter of a volume.
pub(crate) type Facts = (Option<Uuid>, Option<Uuid>, bool, bool, i64);

/// The facts of a volume that asked no node and never had a file system.
const fn no_node(command_counter: i64) -> Facts {
    (None, None, false, false, command_counter)
}

pub(crate) async fn facts_of(executor: impl Executor<'_>, id: Uuid) -> TestResult<Facts> {
    Ok(sqlx::query_as(sql!(
        "SELECT node_id, filesystem_uuid, node_asked_at IS NOT NULL, formatted_at IS NOT NULL,
                command_counter
           FROM volumes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The sandbox, the path, the subpath, the access and the operation of a
/// mount row.
pub(crate) type Mount = (Uuid, String, Option<String>, String, Uuid);

/// The mount rows of a volume, by path.
pub(crate) async fn mounts_of(executor: impl Executor<'_>, id: Uuid) -> TestResult<Vec<Mount>> {
    Ok(sqlx::query_as(sql!(
        "SELECT sandbox_id, path, subpath, access, operation_id
           FROM volume_mounts
          WHERE volume_id = $1
          ORDER BY path"
    ))
    .bind(id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The `/data` row of a volume that [`volume_in`] reserved for case `n`.
pub(crate) fn data_mount(n: u128) -> Mount {
    (
        sandbox(n),
        "/data".to_owned(),
        None,
        "write".to_owned(),
        operation(n),
    )
}

/// The sandbox and the number of the slot of a volume; `None` when it has
/// none.
pub(crate) async fn slot_of(
    executor: impl Executor<'_>,
    id: Uuid,
) -> TestResult<Option<(Uuid, i64)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT sandbox_id, slot FROM volume_device_slots WHERE volume_id = $1"
    ))
    .bind(id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// A reservation binds an available volume: it is `attaching`, bound to the
/// sandbox, its latest operation is the reservation's, and it has one mount
/// row for each path, with the subpath and the access as given, and slot 0
/// of the sandbox. Its command counter goes from 0 to 1, and the answer
/// names the slot and the counter. No node is asked. No other column of the
/// volume changes.
#[tokio::test]
async fn reserve_volume_binds_an_available_volume_with_its_paths_a_slot_and_a_counter() -> TestResult
{
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    let rest = rest_of(&db.pool, id(1)).await?;
    assert_eq!(facts_of(&db.pool, id(1)).await?, no_node(0));
    let mounts = [
        DATA,
        MountPath {
            path: "/models",
            subpath: Some("llm/v1"),
            access: MountAccess::Read,
        },
    ];

    let mut tx = begin(&db.pool).await?;
    let reserved = reservation(id(1), sandbox(1), operation(1), &mounts);
    assert_eq!(
        reserve_volume(&mut tx, &reserved).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 1
        }
    );
    tx.commit().await?;

    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attaching,
            Some(sandbox(1)),
            Some(operation(1)),
            None
        )
    );
    let models = (
        sandbox(1),
        "/models".to_owned(),
        Some("llm/v1".to_owned()),
        "read".to_owned(),
        operation(1),
    );
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1), models]);
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
    assert_eq!(facts_of(&db.pool, id(1)).await?, no_node(1));
    assert_eq!(rest_of(&db.pool, id(1)).await?, rest);
    Ok(())
}

/// A volume in use takes no second reservation, from another sandbox or
/// from its own, and the answer says the state it is in. A mount in
/// progress counts. The volume, its mount rows and its slot stay as they
/// were, and the counter does not move.
#[tokio::test]
async fn reserve_volume_refuses_a_volume_in_use_and_says_its_state() -> TestResult {
    let db = test_db().await?;
    let in_use = [
        (1, BindState::Attaching),
        (2, BindState::Attached),
        (3, BindState::FailedBound),
    ];
    for (n, state) in in_use {
        volume_in(&db.pool, id(n), state, sandbox(n), operation(n)).await?;
    }
    let before = everything(&db.pool).await?;

    for (n, state) in in_use {
        for asking in [sandbox(9), sandbox(n)] {
            let mut tx = begin(&db.pool).await?;
            let second = reservation(id(n), asking, operation(9), &[OTHER]);
            assert_eq!(
                reserve_volume(&mut tx, &second).await?,
                Reserve::InUse(state)
            );
            tx.commit().await?;
            assert_eq!(everything(&db.pool).await?, before, "{state:?}");
        }
    }
    Ok(())
}

/// A reservation finds no volume of another organization, no expired volume
/// and no unknown id, and changes nothing. The volume of the other
/// organization is reserved once its own organization asks.
#[tokio::test]
async fn reserve_volume_finds_no_volume_that_the_read_does_not_find() -> TestResult {
    let db = test_db().await?;
    insert_org_with_user(&db.pool, id(101), id(201)).await?;
    insert_for(&db.pool, id(1), id(101), id(201)).await?;
    insert(&db.pool, id(2)).await?;
    backdate(&db.pool, id(2), 0).await?;
    let before = everything(&db.pool).await?;

    for volume in [id(1), id(2), id(3)] {
        let mut tx = begin(&db.pool).await?;
        assert_eq!(volume_by_id(&mut tx, seed_org(), volume).await?, None);
        let reserved = reservation(volume, sandbox(1), operation(1), &[DATA]);
        assert_eq!(reserve_volume(&mut tx, &reserved).await?, Reserve::NotFound);
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before);
    }

    let mut tx = begin(&db.pool).await?;
    let own = MountReservation {
        org_id: OrgId::from_uuid(id(101)),
        ..reservation(id(1), sandbox(1), operation(1), &[DATA])
    };
    let answer = reserve_volume(&mut tx, &own).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    Ok(())
}

/// A sandbox has one mount at a path. A reservation that names a path the
/// sandbox already has, or one path twice, is refused whole: the volume
/// stays available with the latest operation and the counter it had, and
/// gets no mount row and no slot. The refusal is an answer, not an error,
/// and the caller's transaction goes on: the same volume is then reserved at
/// a free path, at the next slot of the sandbox.
#[tokio::test]
async fn reserve_volume_refuses_a_path_that_the_sandbox_already_has() -> TestResult {
    let db = test_db().await?;
    // Volume 1 holds /data and slot 0 in sandbox 1. Volume 2 is available
    // again after an earlier operation.
    volume_in(
        &db.pool,
        id(1),
        BindState::Attached,
        sandbox(1),
        operation(1),
    )
    .await?;
    volume_in(
        &db.pool,
        id(2),
        BindState::Available,
        sandbox(2),
        operation(2),
    )
    .await?;
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    for taken in [[OTHER, DATA], [OTHER, OTHER]] {
        let refused = reservation(id(2), sandbox(1), operation(3), &taken);
        assert_eq!(reserve_volume(&mut tx, &refused).await?, Reserve::PathTaken);
        assert_eq!(everything(&mut tx).await?, before);
    }
    let free = reservation(id(2), sandbox(1), operation(4), &[OTHER]);
    assert_eq!(
        reserve_volume(&mut tx, &free).await?,
        Reserve::Reserved {
            device_slot: 1,
            command_counter: 2
        }
    );
    tx.commit().await?;

    assert_eq!(
        bind_of(&db.pool, id(2)).await?,
        bind(
            BindState::Attaching,
            Some(sandbox(1)),
            Some(operation(4)),
            None
        )
    );
    assert_eq!(mounts_of(&db.pool, id(2)).await?.len(), 1);
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    Ok(())
}

/// A reservation with no path is refused before any statement runs: it
/// does not wait for the row that another session has locked, where the
/// same reservation with a path does.
#[tokio::test]
async fn reserve_volume_with_no_path_runs_no_statement() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    let before = everything(&db.pool).await?;
    let mut holder = db.pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id(1))
        .execute(&mut *holder)
        .await?;

    let mut tx = begin(&db.pool).await?;
    tx.set_local_lock_timeout(std::time::Duration::from_millis(200))
        .await?;
    let no_path = reservation(id(1), sandbox(1), operation(1), &[]);
    assert_eq!(
        reserve_volume(&mut tx, &no_path).await?,
        Reserve::NoMountPath
    );
    let one_path = reservation(id(1), sandbox(1), operation(1), &[DATA]);
    let waited = reserve_volume(&mut tx, &one_path)
        .await
        .map_err(|error| error.kind());
    assert_eq!(waited, Err(DbErrorKind::LockNotAvailable));
    tx.rollback().await?;
    holder.rollback().await?;
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// A sandbox holds several volumes, each at a path and at a slot of its
/// own, and two sandboxes each hold a volume at the same path and the same
/// slot number. A reservation takes the lowest slot that is free: a slot
/// that a cancel gave back is taken again before a higher one.
#[tokio::test]
async fn a_sandbox_holds_several_volumes_each_at_its_own_path_and_slot() -> TestResult {
    let db = test_db().await?;
    let models = MountPath {
        path: "/models",
        ..DATA
    };
    let cache = MountPath {
        path: "/cache",
        ..DATA
    };
    // (volume, sandbox, path, slot)
    let cases = [
        (1, 1, DATA, 0),
        (2, 1, models, 1),
        (3, 2, DATA, 0),
        (4, 1, cache, 2),
    ];
    let mut tx = begin(&db.pool).await?;
    for (n, in_sandbox, path, slot) in cases {
        insert(&mut tx, id(n)).await?;
        let paths = [path];
        let reserved = reservation(id(n), sandbox(in_sandbox), operation(n), &paths);
        assert_eq!(
            reserve_volume(&mut tx, &reserved).await?,
            Reserve::Reserved {
                device_slot: slot,
                command_counter: 1
            }
        );
    }
    tx.commit().await?;

    for (n, in_sandbox, path, slot) in cases {
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(
                BindState::Attaching,
                Some(sandbox(in_sandbox)),
                Some(operation(n)),
                None
            )
        );
        let row = (
            sandbox(in_sandbox),
            path.path.to_owned(),
            None,
            "write".to_owned(),
            operation(n),
        );
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [row]);
        let held = Some((sandbox(in_sandbox), i64::from(slot)));
        assert_eq!(slot_of(&db.pool, id(n)).await?, held);
    }

    // Volume 2 gives slot 1 of sandbox 1 back; volume 5 takes it, below the
    // held slot 2.
    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Cancel], id(2), operation(2)).await?;
    insert(&mut tx, id(5)).await?;
    let paths = [models];
    let again = reservation(id(5), sandbox(1), operation(5), &paths);
    assert_eq!(
        reserve_volume(&mut tx, &again).await?,
        Reserve::Reserved {
            device_slot: 1,
            command_counter: 1
        }
    );
    tx.commit().await?;
    assert_eq!(slot_of(&db.pool, id(2)).await?, None);
    Ok(())
}

/// A sandbox whose slots all hold a volume takes no further one: the
/// reservation is refused whole, as an answer. The volume stays available
/// with the counter it had, and the caller's transaction goes on: the same
/// volume is reserved for another sandbox, and for the first one once a
/// slot is free. A sandbox with no slot at all takes no volume.
#[tokio::test]
async fn reserve_volume_refuses_a_sandbox_with_no_free_slot() -> TestResult {
    let db = test_db().await?;
    let paths = ["/a", "/b", "/c"].map(|path| MountPath { path, ..DATA });
    for (n, path) in (1..).zip(paths) {
        insert(&db.pool, id(n)).await?;
        let mut tx = begin(&db.pool).await?;
        let paths = [path];
        let reserved = reservation(id(n), sandbox(1), operation(n), &paths);
        let answer = reserve_volume(&mut tx, &reserved).await?;
        assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
        tx.commit().await?;
    }
    insert(&db.pool, id(4)).await?;
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    let full = reservation(id(4), sandbox(1), operation(4), &[DATA]);
    assert_eq!(reserve_volume(&mut tx, &full).await?, Reserve::NoFreeSlot);
    assert_eq!(everything(&mut tx).await?, before);
    let none = MountReservation {
        device_slots: 0,
        ..reservation(id(4), sandbox(2), operation(4), &[DATA])
    };
    assert_eq!(reserve_volume(&mut tx, &none).await?, Reserve::NoFreeSlot);
    assert_eq!(everything(&mut tx).await?, before);
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Cancel], id(2), operation(2)).await?;
    assert_eq!(
        reserve_volume(&mut tx, &full).await?,
        Reserve::Reserved {
            device_slot: 1,
            command_counter: 1
        }
    );
    Ok(())
}

/// The whole table of moves, each verb from each state, for a volume whose
/// mount asked no node yet. A verb moves a volume only from the states it
/// starts from:
///
/// - ask the node: stays `attaching`, with the mark, the node and the UUID;
/// - formatted, confirm: refused, no node was asked;
/// - fail: `attaching` to `failed_bound` with the reason, the binding, the
///   mount row and the slot kept;
/// - cancel: `attaching` to `available`, with no sandbox, no mount row and
///   no slot.
///
/// From every other state the verb is refused with the state. A refusal
/// changes nothing. No move changes the latest operation, the counter or
/// another column of the volume.
#[tokio::test]
async fn every_verb_moves_a_volume_only_from_the_states_it_starts_from() -> TestResult {
    let db = test_db().await?;
    let mut n = 0;
    for asked in ASKS {
        for from in BindState::ALL {
            n += 1;
            let case = format!("{asked:?} from {from:?}");
            volume_in(&db.pool, id(n), from, sandbox(n), operation(n)).await?;
            let before = everything(&db.pool).await?;
            let rest = rest_of(&db.pool, id(n)).await?;

            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, asked, id(n), operation(n)).await?;
            tx.commit().await?;

            let (to, facts) = match (asked, from) {
                (Ask::Node, BindState::Attaching) => (
                    BindState::Attaching,
                    (Some(node(1)), Some(filesystem(1)), true, false, 1),
                ),
                (Ask::Fail, BindState::Attaching) => (BindState::FailedBound, no_node(1)),
                (Ask::Cancel, BindState::Attaching) => (BindState::Available, no_node(1)),
                (Ask::Formatted | Ask::Confirm, BindState::Attaching) => {
                    let refused = Transition::Refused(Refusal::NodeNotAsked);
                    assert_eq!(answer, refused, "{case}");
                    assert_eq!(everything(&db.pool).await?, before, "{case}");
                    continue;
                }
                (_, BindState::Available | BindState::Attached | BindState::FailedBound) => {
                    let refused = Transition::Refused(Refusal::State(from));
                    assert_eq!(answer, refused, "{case}");
                    assert_eq!(everything(&db.pool).await?, before, "{case}");
                    continue;
                }
            };
            assert_eq!(answer, Transition::Done, "{case}");
            let (bound, reason, rows, slot) = match to {
                BindState::Available => (None, None, vec![], None),
                BindState::FailedBound => (
                    Some(sandbox(n)),
                    Some(BindFailureReason::MountFailed),
                    vec![data_mount(n)],
                    Some((sandbox(n), 0)),
                ),
                BindState::Attaching | BindState::Attached => (
                    Some(sandbox(n)),
                    None,
                    vec![data_mount(n)],
                    Some((sandbox(n), 0)),
                ),
            };
            assert_eq!(
                bind_of(&db.pool, id(n)).await?,
                bind(to, bound, Some(operation(n)), reason),
                "{case}"
            );
            assert_eq!(facts_of(&db.pool, id(n)).await?, facts, "{case}");
            assert_eq!(mounts_of(&db.pool, id(n)).await?, rows, "{case}");
            assert_eq!(slot_of(&db.pool, id(n)).await?, slot, "{case}");
            assert_eq!(rest_of(&db.pool, id(n)).await?, rest, "{case}");
        }
    }
    assert_eq!(n, 20);
    Ok(())
}

/// The mark that a node is asked closes the cancel and opens the rest of
/// the mount, step by step:
///
/// - once a node is asked the cancel is refused, and the confirm is still
///   refused: the file system is not made;
/// - once the file system is made the confirm is done: `attaching` to
///   `attached`, with the binding, the mount row, the slot, the node, the
///   UUID and the counter kept.
///
/// Each refusal changes nothing.
#[tokio::test]
async fn a_mount_is_confirmed_only_after_the_node_was_asked_and_the_file_system_is_made()
-> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Node]).await?;
    let rest = rest_of(&db.pool, id(1)).await?;

    let refusals = [
        (Ask::Cancel, Refusal::NodeAsked),
        (Ask::Confirm, Refusal::NotFormatted),
    ];
    let before = everything(&db.pool).await?;
    for (asked, refusal) in refusals {
        let mut tx = begin(&db.pool).await?;
        let answer = ask(&mut tx, asked, id(1), operation(1)).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Refused(refusal), "{asked:?}");
        assert_eq!(everything(&db.pool).await?, before, "{asked:?}");
    }

    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Formatted], id(1), operation(1)).await?;
    tx.commit().await?;
    let asked_and_made = (Some(node(1)), Some(filesystem(1)), true, true, 1);
    assert_eq!(facts_of(&db.pool, id(1)).await?, asked_and_made);
    let before = everything(&db.pool).await?;

    // The cancel stays closed, and a second "formatted" changes nothing.
    let mut tx = begin(&db.pool).await?;
    let answer = ask(&mut tx, Ask::Cancel, id(1), operation(1)).await?;
    assert_eq!(answer, Transition::Refused(Refusal::NodeAsked));
    all_done(&mut tx, &[Ask::Formatted], id(1), operation(1)).await?;
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Confirm], id(1), operation(1)).await?;
    tx.commit().await?;
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attached,
            Some(sandbox(1)),
            Some(operation(1)),
            None
        )
    );
    assert_eq!(facts_of(&db.pool, id(1)).await?, asked_and_made);
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
    assert_eq!(rest_of(&db.pool, id(1)).await?, rest);
    Ok(())
}

/// After a node was asked, a failed attach has one end: the volume stays
/// bound. The cancel is refused and changes nothing; the failure is taken,
/// at each step of the mount, and keeps the node, the UUID, the mark and
/// the counter. From `failed_bound` no verb of the mount frees the volume.
#[tokio::test]
async fn after_a_node_was_asked_a_failed_attach_keeps_the_volume_bound() -> TestResult {
    let db = test_db().await?;
    let steps: [&[Ask]; 2] = [&[Ask::Node], &[Ask::Node, Ask::Formatted]];
    for (n, asks) in (1..).zip(steps) {
        volume_after(&db.pool, n, asks).await?;
        let facts = facts_of(&db.pool, id(n)).await?;
        let before = everything(&db.pool).await?;

        let mut tx = begin(&db.pool).await?;
        let answer = ask(&mut tx, Ask::Cancel, id(n), operation(n)).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Refused(Refusal::NodeAsked));
        assert_eq!(everything(&db.pool).await?, before);

        let mut tx = begin(&db.pool).await?;
        all_done(&mut tx, &[Ask::Fail], id(n), operation(n)).await?;
        tx.commit().await?;
        let failed = bind(
            BindState::FailedBound,
            Some(sandbox(n)),
            Some(operation(n)),
            Some(BindFailureReason::MountFailed),
        );
        assert_eq!(bind_of(&db.pool, id(n)).await?, failed);
        assert_eq!(facts_of(&db.pool, id(n)).await?, facts);
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [data_mount(n)]);
        assert_eq!(slot_of(&db.pool, id(n)).await?, Some((sandbox(n), 0)));

        let before = everything(&db.pool).await?;
        for asked in ASKS {
            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, asked, id(n), operation(n)).await?;
            tx.commit().await?;
            let refused = Transition::Refused(Refusal::State(BindState::FailedBound));
            assert_eq!(answer, refused, "{asked:?}");
            assert_eq!(everything(&db.pool).await?, before, "{asked:?}");
        }
    }
    Ok(())
}

/// The first call that asks a node sets the node and the UUID of the file
/// system and answers them with the counter of the reservation. Each is set
/// once: a second call for the same operation, with another new UUID,
/// answers the stored ones and changes nothing, also after the file system
/// is made, when the answer says so. A call for another node is refused
/// with the node that the volume is on, and changes nothing.
#[tokio::test]
async fn mark_node_asked_sets_the_node_and_the_file_system_once() -> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::Attaching,
        sandbox(1),
        operation(1),
    )
    .await?;
    let stored = NodeFacts {
        node_id: node(1),
        filesystem_uuid: filesystem(1),
        formatted: false,
        owner: Some(owner(1)),
        command_counter: 1,
    };

    let mut tx = begin(&db.pool).await?;
    let first = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(1),
        node(1),
        filesystem(1),
        owner(1),
    )
    .await?;
    tx.commit().await?;
    assert_eq!(first, AskNode::Asked(stored));
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    let again = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(1),
        node(1),
        filesystem(2),
        owner(2),
    )
    .await?;
    assert_eq!(again, AskNode::Asked(stored));
    let elsewhere = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(1),
        node(2),
        filesystem(2),
        owner(2),
    )
    .await?;
    assert_eq!(elsewhere, AskNode::Refused(Refusal::OtherNode(node(1))));
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Formatted], id(1), operation(1)).await?;
    let made = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(1),
        node(1),
        filesystem(3),
        owner(3),
    )
    .await?;
    let formatted = NodeFacts {
        formatted: true,
        ..stored
    };
    assert_eq!(made, AskNode::Asked(formatted));
    Ok(())
}

/// Only the operation that last reserved a volume takes a step of its
/// mount. Another operation is refused and nothing changes, also the
/// operation of an earlier reservation of the same volume, at each step of
/// the mount.
#[tokio::test]
async fn only_the_operation_that_reserved_the_volume_takes_a_step_of_its_mount() -> TestResult {
    let db = test_db().await?;
    // Operation 1 reserved the volume and cancelled; operation 2 has it now.
    volume_in(
        &db.pool,
        id(1),
        BindState::Available,
        sandbox(1),
        operation(1),
    )
    .await?;
    let mut tx = begin(&db.pool).await?;
    let again = reservation(id(1), sandbox(2), operation(2), &[DATA]);
    assert_eq!(
        reserve_volume(&mut tx, &again).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 2
        }
    );
    tx.commit().await?;

    for step in [None, Some(Ask::Node), Some(Ask::Formatted)] {
        let mut tx = begin(&db.pool).await?;
        all_done(&mut tx, step.as_slice(), id(1), operation(2)).await?;
        tx.commit().await?;
        let before = everything(&db.pool).await?;
        for asked in ASKS {
            for late in [operation(1), operation(9)] {
                let mut tx = begin(&db.pool).await?;
                let answer = ask(&mut tx, asked, id(1), late).await?;
                tx.commit().await?;
                let refused = Transition::Refused(Refusal::OtherOperation);
                assert_eq!(answer, refused, "{asked:?} after {step:?}");
                assert_eq!(everything(&db.pool).await?, before, "{asked:?}");
            }
        }
    }
    Ok(())
}

/// A failed attach keeps the volume bound: the state is `failed_bound` with
/// the reason given, and the sandbox, the operation, the mount row and the
/// slot stay. The volume is still in use: it is not deleted and takes no
/// reservation.
#[tokio::test]
async fn fail_volume_attach_keeps_the_binding_and_stores_the_reason() -> TestResult {
    let db = test_db().await?;
    for (n, reason) in (1..).zip(BindFailureReason::ALL) {
        volume_in(
            &db.pool,
            id(n),
            BindState::Attaching,
            sandbox(n),
            operation(n),
        )
        .await?;
        let mut tx = begin(&db.pool).await?;
        assert_eq!(
            fail_volume_attach(&mut tx, seed_org(), id(n), operation(n), reason).await?,
            Transition::Done
        );
        tx.commit().await?;

        let failed = bind(
            BindState::FailedBound,
            Some(sandbox(n)),
            Some(operation(n)),
            Some(reason),
        );
        assert_eq!(bind_of(&db.pool, id(n)).await?, failed);
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [data_mount(n)]);
        assert_eq!(slot_of(&db.pool, id(n)).await?, Some((sandbox(n), 0)));
        let before = everything(&db.pool).await?;

        assert!(!delete_volume(&db.pool, seed_org(), id(n)).await?);
        let mut tx = begin(&db.pool).await?;
        let second = reservation(id(n), sandbox(9), operation(9), &[DATA]);
        assert_eq!(
            reserve_volume(&mut tx, &second).await?,
            Reserve::InUse(BindState::FailedBound)
        );
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before);
    }
    Ok(())
}

/// The time a volume is reserved does not move its expiry time. A volume
/// that passes 720 hours while it is `attaching` is not expired; once the
/// attach is cancelled it is expired at once, by its first `created_at`, and
/// the next pass deletes it.
///
/// One transaction seeds the row and calls the verbs, so they all judge by
/// one `now()`.
#[tokio::test]
async fn cancel_volume_attach_returns_the_volume_with_its_first_expiry_time() -> TestResult {
    let db = test_db().await?;
    let mut tx = begin(&db.pool).await?;
    insert(&mut tx, id(1)).await?;
    let reserved = reservation(id(1), sandbox(1), operation(1), &[DATA]);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    backdate(&mut tx, id(1), HOUR).await?;
    let rest = rest_of(&mut tx, id(1)).await?;
    assert!(volume_by_id(&mut tx, seed_org(), id(1)).await?.is_some());
    assert_eq!(count_expired_volumes(&mut tx).await?, 0);
    assert_eq!(prune_expired_volumes(&mut tx, 10).await?, 0);

    all_done(&mut tx, &[Ask::Cancel], id(1), operation(1)).await?;
    assert_eq!(rest_of(&mut tx, id(1)).await?, rest);
    assert_eq!(volume_by_id(&mut tx, seed_org(), id(1)).await?, None);
    assert_eq!(count_expired_volumes(&mut tx).await?, 1);
    assert_eq!(prune_expired_volumes(&mut tx, 10).await?, 1);
    assert!(everything(&mut tx).await?.is_empty());
    Ok(())
}

/// A cancel frees the volume, its path and its slot: another sandbox
/// reserves the volume, and another volume takes its path and its slot in
/// the first sandbox. The counter of the volume goes on from where it was.
#[tokio::test]
async fn cancel_volume_attach_frees_the_volume_its_paths_and_its_slot() -> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::Attaching,
        sandbox(1),
        operation(1),
    )
    .await?;
    insert(&db.pool, id(2)).await?;

    let mut tx = begin(&db.pool).await?;
    all_done(&mut tx, &[Ask::Cancel], id(1), operation(1)).await?;
    let elsewhere = reservation(id(1), sandbox(2), operation(3), &[DATA]);
    assert_eq!(
        reserve_volume(&mut tx, &elsewhere).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 2
        }
    );
    let same_path = reservation(id(2), sandbox(1), operation(4), &[DATA]);
    assert_eq!(
        reserve_volume(&mut tx, &same_path).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 1
        }
    );
    tx.commit().await?;

    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attaching,
            Some(sandbox(2)),
            Some(operation(3)),
            None
        )
    );
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(2), 0)));
    assert_eq!(slot_of(&db.pool, id(2)).await?, Some((sandbox(1), 0)));
    Ok(())
}

/// No verb finds a volume of another organization or an unknown id, and
/// nothing changes. The organization of the volume gets its answer.
#[tokio::test]
async fn no_verb_finds_a_volume_of_another_organization() -> TestResult {
    let db = test_db().await?;
    insert_org_with_user(&db.pool, id(101), id(201)).await?;
    insert_for(&db.pool, id(1), id(101), id(201)).await?;
    let other_org = OrgId::from_uuid(id(101));
    let mut tx = begin(&db.pool).await?;
    let reserved = MountReservation {
        org_id: other_org,
        ..reservation(id(1), sandbox(1), operation(1), &[DATA])
    };
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    tx.commit().await?;
    let before = everything(&db.pool).await?;

    for asked in ASKS {
        for volume in [id(1), id(2)] {
            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, asked, volume, operation(1)).await?;
            tx.commit().await?;
            let refused = Transition::Refused(Refusal::NotFound);
            assert_eq!(answer, refused, "{asked:?}");
            assert_eq!(everything(&db.pool).await?, before, "{asked:?}");
        }
    }

    let mut tx = begin(&db.pool).await?;
    let answer = try_ask(&mut tx, Ask::Node, other_org, id(1), operation(1)).await?;
    assert_eq!(answer, Transition::Done);
    Ok(())
}

/// Two reservations of one volume run one after the other. The second
/// waits for the row that the first has locked, and when the first commits
/// it is refused with the state that the first wrote.
#[tokio::test]
async fn a_second_reservation_waits_for_the_first_and_is_then_refused() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;

    // The holder has one of the pool's two connections and the second
    // reservation the other, so the polls run on the holder's.
    let mut holder = begin(&db.pool).await?;
    let first = reservation(id(1), sandbox(1), operation(1), &[DATA]);
    let answer = reserve_volume(&mut holder, &first).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    let pool = db.pool.clone();
    let second = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let second = reservation(id(1), sandbox(2), operation(2), &[DATA]);
        let answer = reserve_volume(&mut tx, &second)
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || second.is_finished()).await;
    // The holder ends before any assert, so a failure leaves no blocked task.
    holder.commit().await?;
    let answer = second.await.expect("second reservation task");
    assert_eq!(seen, Ok(()));
    assert_eq!(answer, Ok(Reserve::InUse(BindState::Attaching)));
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attaching,
            Some(sandbox(1)),
            Some(operation(1)),
            None
        )
    );
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert_eq!(facts_of(&db.pool, id(1)).await?, no_node(1));
    Ok(())
}

/// A reservation judges the expiry of the volume after it has the row.
/// Volume 1 is `attaching` in sandbox 1 and an hour past its lifetime: in
/// use, it is not expired. A cancel of that attach is not committed when a
/// reservation for sandbox 2 asks, so the reservation waits for the row.
/// The cancel commits: the volume is available and past its lifetime, so it
/// is expired. The reservation finds no volume, as the read finds none, and
/// writes nothing: the rows are as the cancel left them.
#[tokio::test]
async fn a_reservation_that_waited_for_a_cancel_finds_no_volume_that_is_expired_after_it()
-> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::Attaching,
        sandbox(1),
        operation(1),
    )
    .await?;
    backdate(&db.pool, id(1), HOUR).await?;
    assert!(volume_by_id(&db.pool, seed_org(), id(1)).await?.is_some());

    // The holder has one of the pool's two connections and the reservation
    // the other, so the polls run on the holder's.
    let mut holder = begin(&db.pool).await?;
    all_done(&mut holder, &[Ask::Cancel], id(1), operation(1)).await?;
    let after_the_cancel = everything(&mut holder).await?;
    let pool = db.pool.clone();
    let second = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let second = reservation(id(1), sandbox(2), operation(2), &[DATA]);
        let answer = reserve_volume(&mut tx, &second)
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || second.is_finished()).await;
    // The holder ends before any assert, so a failure leaves no blocked task.
    holder.commit().await?;
    let answer = second.await.expect("second reservation task");
    assert_eq!(seen, Ok(()));
    assert_eq!(answer, Ok(Reserve::NotFound));
    assert_eq!(volume_by_id(&db.pool, seed_org(), id(1)).await?, None);
    assert_eq!(everything(&db.pool).await?, after_the_cancel);
    assert_eq!(slot_of(&db.pool, id(1)).await?, None);
    Ok(())
}

/// The lock of the owner judges the expiry of the volume after it has the
/// row. Volume 1 is `failed_bound` in sandbox 1 and an hour past its
/// lifetime: in use, it is not expired, and the lock of the owner answers
/// it. A release of that volume is not committed when the lock is asked
/// again, so the lock waits for the row. The release commits: the volume
/// is available and past its lifetime, so it is expired. The lock answers
/// no volume, as the read finds none, and the rows are as the release left
/// them.
#[tokio::test]
async fn a_lock_of_the_owner_that_waited_for_a_release_finds_no_volume_that_is_expired_after_it()
-> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::FailedBound,
        sandbox(1),
        operation(1),
    )
    .await?;
    backdate(&db.pool, id(1), HOUR).await?;
    let mut first = begin(&db.pool).await?;
    let before = lock_volume_owner(&mut first, seed_org(), id(1)).await?;
    first.rollback().await?;
    assert_eq!(before.map(|locked| locked.free), Some(false));

    // The holder has one of the pool's two connections and the lock the
    // other, so the polls run on the holder's.
    let mut holder = begin(&db.pool).await?;
    let released = release_volume(
        &mut holder,
        seed_org(),
        id(1),
        operation(1),
        NodeFile::NoneLeft,
    )
    .await?;
    assert_eq!(released, Transition::Done);
    let after_the_release = everything(&mut holder).await?;
    let pool = db.pool.clone();
    let lock = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let locked = lock_volume_owner(&mut tx, seed_org(), id(1))
            .await
            .map_err(|error| error.to_string())?;
        tx.rollback().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(locked)
    });
    let seen = wait_until_blocked(&mut holder, || lock.is_finished()).await;
    // The holder ends before any assert, so a failure leaves no blocked task.
    holder.commit().await?;
    let locked = lock.await.expect("lock task");
    assert_eq!(seen, Ok(()));
    assert_eq!(locked, Ok(None));
    assert_eq!(volume_by_id(&db.pool, seed_org(), id(1)).await?, None);
    assert_eq!(everything(&db.pool).await?, after_the_release);
    Ok(())
}

/// A verb of the mount locks the row first: a cancel that is called while
/// the mark of the same mount is not committed waits for it, and is then
/// refused by what the mark wrote.
#[tokio::test]
async fn a_cancel_waits_for_the_mark_that_holds_the_row_and_is_then_refused() -> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::Attaching,
        sandbox(1),
        operation(1),
    )
    .await?;

    let mut holder = begin(&db.pool).await?;
    all_done(&mut holder, &[Ask::Node], id(1), operation(1)).await?;
    let pool = db.pool.clone();
    let cancel = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let answer = cancel_volume_attach(&mut tx, seed_org(), id(1), operation(1))
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || cancel.is_finished()).await;
    holder.commit().await?;
    let answer = cancel.await.expect("cancel task");
    assert_eq!(seen, Ok(()));
    assert_eq!(answer, Ok(Transition::Refused(Refusal::NodeAsked)));
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attaching,
            Some(sandbox(1)),
            Some(operation(1)),
            None
        )
    );
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
    Ok(())
}

/// Two reservations of two volumes for one sandbox, at two paths, end at
/// two slots. The second waits for the slot that the first took, and when
/// the first commits it takes the next one.
#[tokio::test]
async fn two_reservations_for_one_sandbox_end_at_two_slots() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    insert(&db.pool, id(2)).await?;

    let mut holder = begin(&db.pool).await?;
    let first = reservation(id(1), sandbox(1), operation(1), &[DATA]);
    assert_eq!(
        reserve_volume(&mut holder, &first).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 1
        }
    );
    let pool = db.pool.clone();
    let second = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let second = reservation(id(2), sandbox(1), operation(2), &[OTHER]);
        let answer = reserve_volume(&mut tx, &second)
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || second.is_finished()).await;
    holder.commit().await?;
    let answer = second.await.expect("second reservation task");
    assert_eq!(seen, Ok(()));
    let next_slot = Reserve::Reserved {
        device_slot: 1,
        command_counter: 1,
    };
    assert_eq!(answer, Ok(next_slot));
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
    assert_eq!(slot_of(&db.pool, id(2)).await?, Some((sandbox(1), 1)));
    Ok(())
}

/// Two reservations of two volumes for one path of one sandbox end in one
/// mount. The second waits for the first, and when the first commits it is
/// refused as an answer: its volume stays available with no mount row, no
/// slot and its counter at 0, and its transaction commits.
#[tokio::test]
async fn two_reservations_for_one_path_of_a_sandbox_end_in_one_mount() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    insert(&db.pool, id(2)).await?;

    let mut holder = begin(&db.pool).await?;
    let first = reservation(id(1), sandbox(1), operation(1), &[DATA]);
    let answer = reserve_volume(&mut holder, &first).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    let pool = db.pool.clone();
    let second = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let second = reservation(id(2), sandbox(1), operation(2), &[DATA]);
        let answer = reserve_volume(&mut tx, &second)
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || second.is_finished()).await;
    holder.commit().await?;
    let answer = second.await.expect("second reservation task");
    assert_eq!(seen, Ok(()));
    assert_eq!(answer, Ok(Reserve::PathTaken));
    assert_eq!(
        bind_of(&db.pool, id(2)).await?,
        bind(BindState::Available, None, None, None)
    );
    assert_eq!(facts_of(&db.pool, id(2)).await?, no_node(0));
    assert!(mounts_of(&db.pool, id(2)).await?.is_empty());
    assert_eq!(slot_of(&db.pool, id(2)).await?, None);
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    Ok(())
}

/// The state words are the store's and not the database's: the schema
/// stores a word that this release does not know, as a later release may
/// write one. Every verb then answers an error of kind `Decode` and changes
/// nothing: the volume, its sandbox, its mount row and its slot are as
/// before, also for a caller that commits after the error.
#[tokio::test]
async fn a_state_word_that_the_store_does_not_know_is_an_error_and_changes_nothing() -> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(1),
        BindState::Attached,
        sandbox(1),
        operation(1),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'detaching' WHERE id = $1"
    ))
    .bind(id(1))
    .execute(&db.pool)
    .await?;
    let before = everything(&db.pool).await?;
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);

    let mut tx = begin(&db.pool).await?;
    let reserved = reservation(id(1), sandbox(2), operation(2), &[DATA]);
    let error = reserve_volume(&mut tx, &reserved)
        .await
        .expect_err("a volume in a state that the store does not know was reserved");
    assert_eq!(error.kind(), DbErrorKind::Decode, "reserve: {error}");
    assert_eq!(everything(&mut tx).await?, before);
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    for asked in ASKS {
        let mut tx = begin(&db.pool).await?;
        let error = try_ask(&mut tx, asked, seed_org(), id(1), operation(1))
            .await
            .expect_err("a volume in a state that the store does not know was moved");
        assert_eq!(error.kind(), DbErrorKind::Decode, "{asked:?}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{asked:?}");
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before, "{asked:?}");
    }
    Ok(())
}

/// Make every later statement of `event` on `table` fail, in the test's
/// own database, until [`let_writes_pass`].
pub(crate) async fn fail_writes(pool: &PgPool, event: &str, table: &str) -> TestResult {
    sqlx::query(sql!(
        "CREATE OR REPLACE FUNCTION fail_the_write() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN RAISE EXCEPTION 'the test fails this write'; END $$"
    ))
    .execute(pool)
    .await?;
    let trigger = sql!(format!(
        "CREATE TRIGGER fail_the_write BEFORE {event} ON {table}
            FOR EACH ROW EXECUTE FUNCTION fail_the_write()"
    ));
    sqlx::query(sqlx::AssertSqlSafe(trigger))
        .execute(pool)
        .await?;
    Ok(())
}

pub(crate) async fn let_writes_pass(pool: &PgPool, table: &str) -> TestResult {
    let trigger = sql!(format!("DROP TRIGGER fail_the_write ON {table}"));
    sqlx::query(sqlx::AssertSqlSafe(trigger))
        .execute(pool)
        .await?;
    Ok(())
}

/// A verb is all or none: when a write in the middle of a verb fails, the
/// verb answers the error and has changed nothing, and the caller's
/// transaction goes on: it reads the rows as they were, and a caller that
/// commits after the error commits nothing of the verb. The test makes a
/// later write fail with a trigger in its own database:
///
/// - a reservation: the insert of the slot, after the volume was bound;
/// - a reservation: the insert of the mount rows, after the volume was
///   bound and the slot taken;
/// - a cancel: the update of the volume, after its mount rows and its slot
///   were removed.
///
/// Without the trigger the same call is done.
#[tokio::test]
async fn a_verb_whose_later_write_fails_changes_nothing_and_the_transaction_goes_on() -> TestResult
{
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    volume_in(
        &db.pool,
        id(2),
        BindState::Attaching,
        sandbox(2),
        operation(2),
    )
    .await?;
    let before = everything(&db.pool).await?;
    let reserved = reservation(id(1), sandbox(1), operation(1), &[DATA]);

    for table in ["volume_device_slots", "volume_mounts"] {
        fail_writes(&db.pool, "INSERT", table).await?;
        let mut tx = begin(&db.pool).await?;
        reserve_volume(&mut tx, &reserved)
            .await
            .expect_err("the insert did not fail");
        assert_eq!(everything(&mut tx).await?, before, "{table}");
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before, "{table}");
        let_writes_pass(&db.pool, table).await?;
    }

    fail_writes(&db.pool, "UPDATE", "volumes").await?;
    let mut tx = begin(&db.pool).await?;
    cancel_volume_attach(&mut tx, seed_org(), id(2), operation(2))
        .await
        .expect_err("the update of the volume did not fail");
    assert_eq!(everything(&mut tx).await?, before);
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);
    let_writes_pass(&db.pool, "volumes").await?;

    let mut tx = begin(&db.pool).await?;
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    all_done(&mut tx, &[Ask::Cancel], id(2), operation(2)).await?;
    tx.commit().await?;
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert!(mounts_of(&db.pool, id(2)).await?.is_empty());
    assert_eq!(slot_of(&db.pool, id(2)).await?, None);
    Ok(())
}

/// A verb does not commit. When the session of the caller ends after the
/// verbs and before a commit, as it does when the caller's process dies,
/// nothing has changed and the rows are free again: the next caller gets
/// the volume, and the mount that was marked is still not marked.
#[tokio::test]
async fn a_verb_whose_session_dies_before_the_commit_changes_nothing() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    volume_in(
        &db.pool,
        id(2),
        BindState::Attaching,
        sandbox(2),
        operation(2),
    )
    .await?;
    let before = everything(&db.pool).await?;
    let reserved = reservation(id(1), sandbox(1), operation(1), &[DATA]);

    let mut tx = begin(&db.pool).await?;
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    all_done(&mut tx, &[Ask::Node], id(2), operation(2)).await?;
    assert_ne!(everything(&mut tx).await?, before);
    let session: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one((&mut tx).into_sqlx())
        .await?;

    let ended: bool = sqlx::query_scalar(sql!("SELECT pg_terminate_backend($1, 30000)"))
        .bind(session)
        .fetch_one(&db.pool)
        .await?;
    assert!(ended, "the session of the caller did not end");
    assert_eq!(everything(&db.pool).await?, before);
    // The dead session's transaction has nothing left to end.
    drop(tx);

    let mut tx = begin(&db.pool).await?;
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    all_done(&mut tx, &[Ask::Cancel], id(2), operation(2)).await?;
    tx.commit().await?;
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert!(mounts_of(&db.pool, id(2)).await?.is_empty());
    Ok(())
}

/// One statement that writes a `volumes` row, as a verb calls it after it
/// judged the row.
#[derive(Clone, Copy, Debug)]
enum Write {
    Reserved,
    NodeAsked,
    Formatted,
    Attached,
    Failed,
    Cancelled,
}

/// Run the statement of `write` on volume `n` for the operation of case
/// `operation_of`, with the sandbox, the node and the UUID of case `n`.
async fn write(tx: &mut Tx<'_>, write: Write, n: u128, operation_of: u128) -> Result<(), DbError> {
    let (volume, by) = (id(n), operation(operation_of));
    match write {
        Write::Reserved => write_reserved(tx, volume, sandbox(n), by).await.map(drop),
        Write::NodeAsked => write_node_asked(tx, volume, by, node(n), filesystem(n), owner(1))
            .await
            .map(drop),
        Write::Formatted => write_formatted(tx, volume, by).await,
        Write::Attached => write_attached(tx, volume, by).await,
        Write::Failed => write_failed(tx, volume, by, BindFailureReason::MountFailed).await,
        Write::Cancelled => write_cancelled(tx, volume, by).await,
    }
}

/// The statements guard themselves: each names in its `WHERE` the state it
/// starts from, the operation, and what else its move needs, so a statement
/// that is run on a row its verb would have refused finds no row. That is an
/// error of kind `NotFound`, nothing is written, and the transaction goes
/// on. The test runs each statement without its verb:
///
/// - volume 1 is `attaching` and no node was asked: not formatted, not
///   attached; nothing for another operation;
/// - volume 2 is `attaching` and its node was asked: not cancelled, not
///   attached before the file system is made, and no other node is asked;
/// - volume 3 is `attached`: no statement of the mount finds it.
#[tokio::test]
async fn each_statement_tests_the_state_the_operation_and_the_mark_in_its_where() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    volume_after(&db.pool, 2, &[Ask::Node]).await?;
    volume_after(&db.pool, 3, &[Ask::Node, Ask::Formatted, Ask::Confirm]).await?;
    // Volume 2 is on the node of case 1; the statement of case 2 asks
    // another.
    assert_eq!(facts_of(&db.pool, id(2)).await?.0, Some(node(1)));
    let before = everything(&db.pool).await?;

    // (statement, volume, the case whose operation asks)
    let closed = [
        (Write::Formatted, 1, 1),
        (Write::Attached, 1, 1),
        (Write::Reserved, 1, 1),
        (Write::NodeAsked, 1, 9),
        (Write::Failed, 1, 9),
        (Write::Cancelled, 1, 9),
        (Write::Cancelled, 2, 2),
        (Write::Attached, 2, 2),
        (Write::NodeAsked, 2, 2),
        (Write::Formatted, 2, 9),
        (Write::Reserved, 3, 3),
        (Write::NodeAsked, 3, 3),
        (Write::Formatted, 3, 3),
        (Write::Attached, 3, 3),
        (Write::Failed, 3, 3),
        (Write::Cancelled, 3, 3),
    ];
    let mut tx = begin(&db.pool).await?;
    for (statement, n, by) in closed {
        let case = format!("{statement:?} on volume {n} by operation {by}");
        let error = write(&mut tx, statement, n, by)
            .await
            .expect_err("a statement wrote a row that its verb refuses");
        assert_eq!(error.kind(), DbErrorKind::NotFound, "{case}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{case}");
    }
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    // The same statements find the rows that their verbs let through.
    let mut tx = begin(&db.pool).await?;
    for (statement, n) in [
        (Write::Failed, 1),
        (Write::Formatted, 2),
        (Write::Attached, 2),
    ] {
        write(&mut tx, statement, n, n).await?;
    }
    Ok(())
}

/// The statements of the bind verbs, in lower case with one space between
/// words and without comment lines.
fn statements() -> String {
    let words: Vec<&str> = include_str!("../bind.rs")
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(str::split_whitespace)
        .collect();
    words.join(" ").to_ascii_lowercase()
}

/// What `code`, in the form of [`statements`], breaks of the rule of the
/// writes. The rule is for every statement that writes a `volumes` row, of
/// the verbs of today and of a verb that is added later:
///
/// - it is spelled `UPDATE volumes SET`, the one form that this rule reads;
/// - its `WHERE` names the row and then, as a whole term, the state or the
///   states that it starts from, and no `OR` outside parentheses stands
///   beside them;
/// - it sets neither the owner, the organization nor the creation time of
///   the volume;
/// - it is no upsert, and no statement deletes a volume.
///
/// A statement is read from its `SET` to the end of its string.
fn broken_by_the_writes(code: &str) -> Vec<String> {
    const STATES: [&str; 2] = ["bind_state = $2", "bind_state = any($2::text[])"];
    let mut broken = Vec::new();
    for other in ["do update", "delete from volumes"] {
        if code.contains(other) {
            broken.push(format!("`{other}`"));
        }
    }
    for (table, write) in updates(code) {
        if table != "volumes" {
            if names_volumes(table) {
                broken.push(format!("not `update volumes set`: update {table} set"));
            }
            continue;
        }
        let statement = write
            .split_once('"')
            .map_or(write, |(statement, _)| statement);
        let (set, filter) = statement.split_once(" where ").unwrap_or((statement, ""));
        let after_the_state = filter
            .strip_prefix("id = $1 and ")
            .and_then(|filter| STATES.iter().find_map(|state| filter.strip_prefix(state)));
        let the_state_is_a_whole_term = after_the_state.is_some_and(|rest| {
            rest.is_empty() || rest.starts_with(" and ") || rest.starts_with(" returning ")
        });
        if !the_state_is_a_whole_term {
            broken.push(format!("no state to start from: {statement}"));
        } else if outside_parentheses(filter)
            .split(' ')
            .any(|word| word == "or")
        {
            broken.push(format!("an `or` beside the state: {statement}"));
        }
        for column in ["created_at", "user_id", "org_id"] {
            if set.contains(column) {
                broken.push(format!("{column} is set: {statement}"));
            }
        }
    }
    broken
}

/// Every `UPDATE` of `code` that names a table: the words between `UPDATE`
/// and `SET`, and the text after `SET`. A table is written in letters,
/// digits, spaces and `_ . " \ *` only, so the `UPDATE` of a lock and a word
/// of the Rust code give nothing. Words that name `volumes` are kept whatever
/// else they hold, so a comment before the name does not hide a write.
fn updates(code: &str) -> Vec<(&str, &str)> {
    code.split("update ")
        .skip(1)
        .filter_map(|after| after.split_once(" set "))
        .filter(|(table, _)| {
            names_volumes(table)
                || table
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || " _.\"\\*".contains(c))
        })
        .collect()
}

/// Whether `table`, the words between `UPDATE` and `SET`, names the table
/// `volumes` in any spelling: after `ONLY`, with its schema, in quotes, with
/// `*` or with an alias.
fn names_volumes(table: &str) -> bool {
    table.split(' ').any(|word| {
        let name: String = word
            .chars()
            .filter(|c| !matches!(c, '"' | '\\' | '*'))
            .collect();
        name.rsplit('.').next() == Some("volumes")
    })
}

/// `text` without what stands in parentheses or in single quotes. A
/// parenthesis inside quotes opens and closes nothing.
fn outside_parentheses(text: &str) -> String {
    let mut depth = 0_usize;
    let mut quoted = false;
    let mut outside = String::new();
    for c in text.chars() {
        match c {
            // A quote written twice inside quotes closes and opens again.
            '\'' => quoted = !quoted,
            _ if quoted => {}
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => outside.push(c),
            _ => {}
        }
    }
    outside
}

/// The statements of the bind verbs keep the rule of
/// [`broken_by_the_writes`]. The examples show that the rule tells a
/// statement that keeps it from one that breaks it. The second example names
/// no state in its `WHERE`, and it sets the owner. Then come filters that let
/// every row pass with an `OR`: right after the state, after a later term,
/// and after a quoted parenthesis. Then come writes of a volume in a form
/// that the rule does not read, one of them with a comment before the name.
/// The statement of another table is not a write of a volume.
#[test]
fn every_write_of_a_volume_names_the_state_it_starts_from() {
    let kept = "\"update volumes set formatted_at = now() where id = $1 and bind_state = $2\"";
    assert_eq!(broken_by_the_writes(kept), Vec::<String>::new());
    let not_kept = "\"update volumes set user_id = $2 where id = $1\"";
    assert_eq!(
        broken_by_the_writes(not_kept),
        [
            "no state to start from: user_id = $2 where id = $1",
            "user_id is set: user_id = $2 where id = $1",
        ]
    );
    for (filter, broken) in [
        (
            "id = $1 and bind_state = $2 or true",
            "no state to start from",
        ),
        (
            "id = $1 and bind_state = $2 and node_asked_at is null or true",
            "an `or` beside the state",
        ),
        (
            "id = $1 and bind_state = $2 and failure_reason = '(' or true",
            "an `or` beside the state",
        ),
    ] {
        let statement = format!("formatted_at = now() where {filter}");
        assert_eq!(
            broken_by_the_writes(&format!("\"update volumes set {statement}\"")),
            [format!("{broken}: {statement}")]
        );
    }
    for table in [
        "only volumes",
        "public.volumes",
        "\\\"volumes\\\"",
        "/* x */ volumes",
    ] {
        assert_eq!(
            broken_by_the_writes(&format!(
                "\"update {table} set user_id = $2 where id = $1\""
            )),
            [format!("not `update volumes set`: update {table} set")]
        );
    }
    let other_table = "\"update volume_mounts set mounted_at = now() where volume_id = $1\"";
    assert_eq!(broken_by_the_writes(other_table), Vec::<String>::new());
    assert_eq!(broken_by_the_writes(&statements()), Vec::<String>::new());
}

/// The bind verbs share one lock of the row of a volume. The test reads the
/// text of `bind.rs` and finds `FOR UPDATE` once in it. It takes no lock
/// itself: a lock in other words, as `FOR SHARE`, or a lock in another file
/// is not counted, and a change that keeps the count and moves the lock is
/// not seen.
#[test]
fn the_text_of_the_bind_verbs_holds_one_for_update() {
    assert_eq!(statements().matches("for update").count(), 1);
}

/// The three reasons of a failed attach are stored under these words. A
/// release that renamed one could not read the rows of the release before,
/// so the test names the words itself and does not take them from the
/// code.
#[tokio::test]
async fn a_failed_attach_stores_its_reason_under_one_of_three_fixed_words() -> TestResult {
    let db = test_db().await?;
    let words = [
        (
            BindFailureReason::DeviceAttachFailed,
            "device_attach_failed",
        ),
        (BindFailureReason::MountFailed, "mount_failed"),
        (
            BindFailureReason::AttachOutcomeUnknown,
            "attach_outcome_unknown",
        ),
    ];
    assert_eq!(BindFailureReason::ALL.len(), words.len());
    for (n, (reason, word)) in (1..).zip(words) {
        volume_after(&db.pool, n, &[]).await?;
        let mut tx = begin(&db.pool).await?;
        let answer = fail_volume_attach(&mut tx, seed_org(), id(n), operation(n), reason).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Done, "{word}");
        let stored: Option<String> =
            sqlx::query_scalar(sql!("SELECT failure_reason FROM volumes WHERE id = $1"))
                .bind(id(n))
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(stored.as_deref(), Some(word));
    }
    Ok(())
}
