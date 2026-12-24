//! The owner of the file system of a volume: the mark stores it, a file
//! system that is made keeps it, and a volume that is free without a file
//! system has none. Each test of a refusal checks the answer and that every
//! `volumes` row, every `volume_mounts` row and every `volume_device_slots`
//! row is as it was.

use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_postgres_pool::{DbErrorKind, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::abandoned_tests::{end_committed, operation_in};
use super::tests::{
    Ask, DATA, ask, begin, everything, facts_of, filesystem, id, node, operation, owner,
    reservation, sandbox, seed_org, test_db, volume_after,
};
use super::{
    AbandonedAttach, AskNode, Begin, BindState, FilesystemOwner, NodeFacts, NodeFile,
    OperationKind, Refusal, Reserve, Transition, VolumeOperation, begin_volume_operation,
    mark_node_asked, release_volume, release_volume_of_removed_sandbox, reserve_volume,
    volume_binding,
};

/// The uid and the gid of the owner of the file system, as the row holds
/// them.
type Pair = (Option<i64>, Option<i64>);

const NO_PAIR: Pair = (None, None);

fn pair_of(owner: FilesystemOwner) -> Pair {
    (Some(i64::from(owner.uid)), Some(i64::from(owner.gid)))
}

async fn pair(executor: impl Executor<'_>, id: Uuid) -> TestResult<Pair> {
    Ok(sqlx::query_as(sql!(
        "SELECT owner_uid, owner_gid FROM volumes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Write the two columns of volume `id` as no verb does.
async fn set_pair(pool: &PgPool, id: Uuid, pair: Pair) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes SET owner_uid = $2, owner_gid = $3 WHERE id = $1"
    ))
    .bind(id)
    .bind(pair.0)
    .bind(pair.1)
    .execute(pool)
    .await?;
    Ok(())
}

/// Mark that the node of case 1 is asked for volume `n`, for the operation
/// of case `by` and with the UUID and the owner that the call of case
/// `call` brings, committed.
async fn mark_committed(pool: &PgPool, n: u128, by: u128, call: u32) -> TestResult<AskNode> {
    let mut tx = begin(pool).await?;
    let answer = mark_node_asked(
        &mut tx,
        seed_org(),
        id(n),
        operation(by),
        node(1),
        filesystem(u128::from(call)),
        owner(call),
    )
    .await?;
    tx.commit().await?;
    Ok(answer)
}

/// The answer of a mark for a volume on the node of case 1 whose UUID is
/// the one of case 1.
fn asked(owner: Option<FilesystemOwner>, formatted: bool, command_counter: i64) -> AskNode {
    AskNode::Asked(NodeFacts {
        node_id: node(1),
        filesystem_uuid: filesystem(1),
        formatted,
        owner,
        command_counter,
    })
}

/// Reserve volume `n` at `/data` for the sandbox and the operation of case
/// `by`, committed.
async fn reserve_committed(pool: &PgPool, n: u128, by: u128) -> TestResult {
    let mut tx = begin(pool).await?;
    let reserved = reservation(id(n), sandbox(by), operation(by), &[DATA]);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    tx.commit().await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    Ok(())
}

/// Call the verb of `asked` for volume `n` and the operation of case `by`,
/// committed; it must be done.
async fn ask_committed(pool: &PgPool, asked: Ask, n: u128, by: u128) -> TestResult {
    let mut tx = begin(pool).await?;
    let answer = ask(&mut tx, asked, id(n), operation(by)).await?;
    tx.commit().await?;
    assert_eq!(answer, Transition::Done, "{asked:?}");
    Ok(())
}

/// One of the two ways that free a bound volume.
#[derive(Clone, Copy, Debug)]
enum Free {
    /// [`release_volume`], by the latest operation of a failed volume.
    AfterCleanup,
    /// The removal of the sandbox begins as an operation of its own and
    /// calls [`release_volume_of_removed_sandbox`].
    AtRemoval,
}

/// Free volume `n`, whose latest operation is the one of case `latest`, in
/// one committed transaction. A removal is the operation of case `removal`.
async fn free_committed(
    pool: &PgPool,
    free: Free,
    n: u128,
    latest: u128,
    removal: u128,
    node_file: NodeFile,
) -> TestResult {
    let mut tx = begin(pool).await?;
    let answer = match free {
        Free::AfterCleanup => {
            release_volume(&mut tx, seed_org(), id(n), operation(latest), node_file).await?
        }
        Free::AtRemoval => {
            let begins = VolumeOperation {
                org_id: seed_org(),
                volume_id: id(n),
                operation_id: operation(removal),
                expected_operation_id: operation(latest),
                kind: OperationKind::SandboxRemoval,
            };
            let begun = begin_volume_operation(&mut tx, &begins).await?;
            assert!(matches!(begun, Begin::Begun { .. }), "{begun:?}");
            let by = operation(removal);
            release_volume_of_removed_sandbox(&mut tx, seed_org(), id(n), by, node_file).await?
        }
    };
    tx.commit().await?;
    assert_eq!(answer, Transition::Done, "{free:?}");
    Ok(())
}

/// The owner of the file system of volume `n`, as the read returns it.
async fn owner_read(pool: &PgPool, n: u128) -> TestResult<Option<FilesystemOwner>> {
    let binding = volume_binding(pool, seed_org(), id(n)).await?;
    Ok(binding.expect("the volume is there").file().owner)
}

/// The mark stores the owner that the caller brings, in the statement that
/// sets the mark: both are in the caller's transaction, and neither is
/// there when it rolls back. The answer has the owner as the row holds it.
///
/// A repeat of the mark, here with the owner and the UUID of another call,
/// answers what the first answered and changes nothing.
///
/// A uid and a gid may each be 0 and 4294967295.
#[tokio::test]
async fn the_mark_stores_the_owner_and_a_repeat_answers_the_first() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, NO_PAIR);
    let before = everything(&db.pool).await?;
    let first = asked(Some(owner(1)), false, 1);

    let mut tx = begin(&db.pool).await?;
    let answer = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(1),
        node(1),
        filesystem(1),
        owner(1),
    )
    .await?;
    assert_eq!(answer, first);
    assert_eq!(pair(&mut tx, id(1)).await?, pair_of(owner(1)));
    assert!(facts_of(&mut tx, id(1)).await?.2, "the mark is not set");
    tx.rollback().await?;
    assert_eq!(everything(&db.pool).await?, before);

    assert_eq!(mark_committed(&db.pool, 1, 1, 1).await?, first);
    assert_eq!(pair(&db.pool, id(1)).await?, (Some(5001), Some(6001)));
    assert_eq!(owner_read(&db.pool, 1).await?, Some(owner(1)));
    let marked = everything(&db.pool).await?;
    assert_ne!(marked, before);

    assert_eq!(mark_committed(&db.pool, 1, 1, 2).await?, first);
    assert_eq!(everything(&db.pool).await?, marked);

    let ends = [
        FilesystemOwner {
            uid: u32::MAX,
            gid: 0,
        },
        FilesystemOwner {
            uid: 0,
            gid: u32::MAX,
        },
    ];
    for (n, end) in (2..).zip(ends) {
        volume_after(&db.pool, n, &[]).await?;
        let mut tx = begin(&db.pool).await?;
        let by = operation(n);
        let answer =
            mark_node_asked(&mut tx, seed_org(), id(n), by, node(1), filesystem(1), end).await?;
        tx.commit().await?;
        assert_eq!(answer, asked(Some(end), false, 1));
        let stored = [Some(4_294_967_295), Some(0)];
        let stored = if end.uid == 0 {
            (stored[1], stored[0])
        } else {
            (stored[0], stored[1])
        };
        assert_eq!(pair(&db.pool, id(n)).await?, stored);
        assert_eq!(owner_read(&db.pool, n).await?, Some(end));
    }
    Ok(())
}

/// A mark of an older mount that arrives after a newer mount reserved the
/// volume is refused, and it leaves no owner and no other change: the rows
/// are as they were, before the newer mount has marked and after. The newer
/// mount then stores the owner of its own call.
#[tokio::test]
async fn an_older_mark_after_a_newer_mount_is_refused_and_changes_nothing() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Cancel]).await?;
    reserve_committed(&db.pool, 1, 2).await?;
    let newer = AskNode::Asked(NodeFacts {
        node_id: node(1),
        filesystem_uuid: filesystem(2),
        formatted: false,
        owner: Some(owner(2)),
        command_counter: 2,
    });

    for (case, stored) in [
        ("before the newer mark", NO_PAIR),
        ("after the newer mark", pair_of(owner(2))),
    ] {
        let before = everything(&db.pool).await?;
        let answer = mark_committed(&db.pool, 1, 1, 1).await?;
        assert_eq!(answer, AskNode::Refused(Refusal::OtherOperation), "{case}");
        assert_eq!(everything(&db.pool).await?, before, "{case}");
        assert_eq!(pair(&db.pool, id(1)).await?, stored, "{case}");

        assert_eq!(mark_committed(&db.pool, 1, 2, 2).await?, newer, "{case}");
        assert_eq!(pair(&db.pool, id(1)).await?, pair_of(owner(2)), "{case}");
    }
    Ok(())
}

/// Once the file system of a volume is made, its owner never changes. The
/// volume keeps the pair through:
///
/// - a repeat of the mark with another pair;
/// - a failed attach and the release after its cleanup;
/// - the mark of the next mount, which brings another pair and is answered
///   the stored one;
/// - the release at the removal of its sandbox;
/// - a mount that is cancelled;
/// - the end of an abandoned attach.
///
/// A volume whose file system was made while the row held no pair stays
/// without one: a mark writes none and answers none.
#[tokio::test]
async fn the_owner_of_a_file_system_that_is_made_never_changes() -> TestResult {
    let db = test_db().await?;
    let made_for = pair_of(owner(1));
    volume_after(&db.pool, 1, &[Ask::Node, Ask::Formatted]).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, made_for);

    let answer = mark_committed(&db.pool, 1, 1, 2).await?;
    assert_eq!(answer, asked(Some(owner(1)), true, 1));
    assert_eq!(pair(&db.pool, id(1)).await?, made_for, "a repeat");

    ask_committed(&db.pool, Ask::Fail, 1, 1).await?;
    free_committed(&db.pool, Free::AfterCleanup, 1, 1, 1, NodeFile::MayBeLeft).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, made_for, "a release");

    reserve_committed(&db.pool, 1, 2).await?;
    let answer = mark_committed(&db.pool, 1, 2, 2).await?;
    assert_eq!(answer, asked(Some(owner(1)), true, 2));
    assert_eq!(pair(&db.pool, id(1)).await?, made_for, "the next mount");

    free_committed(&db.pool, Free::AtRemoval, 1, 2, 3, NodeFile::MayBeLeft).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, made_for, "a removal");

    reserve_committed(&db.pool, 1, 4).await?;
    ask_committed(&db.pool, Ask::Cancel, 1, 4).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, made_for, "a cancel");

    reserve_committed(&db.pool, 1, 5).await?;
    operation_in(&db.pool, 5, SEED_ORG_ID, "failed").await?;
    let ended = end_committed(&db.pool, 1, 5).await?;
    assert_eq!(ended, AbandonedAttach::Cancelled);
    assert_eq!(
        pair(&db.pool, id(1)).await?,
        made_for,
        "an abandoned attach"
    );
    assert!(facts_of(&db.pool, id(1)).await?.3, "no file system is made");
    assert_eq!(owner_read(&db.pool, 1).await?, Some(owner(1)));

    volume_after(&db.pool, 2, &[Ask::Node, Ask::Formatted]).await?;
    set_pair(&db.pool, id(2), NO_PAIR).await?;
    let before = everything(&db.pool).await?;
    let answer = mark_committed(&db.pool, 2, 2, 2).await?;
    assert_eq!(answer, asked(None, true, 1));
    assert_eq!(everything(&db.pool).await?, before);
    assert_eq!(owner_read(&db.pool, 2).await?, None);
    Ok(())
}

/// A volume that returns to `available` without a file system loses its
/// owner in the transaction that frees it:
///
/// - the release after a cleanup, of a volume whose file system was not
///   made, whatever the node answered about its file;
/// - the release at the removal of the sandbox, of such a volume;
/// - either release with the answer that no file is left, of a volume
///   whose file system was made: it is not made any more.
///
/// The next mount of the volume stores the owner of its own call, and
/// keeps the UUID of the volume.
#[tokio::test]
async fn a_volume_that_is_freed_without_a_file_system_loses_its_owner() -> TestResult {
    let db = test_db().await?;
    let failed: &[Ask] = &[Ask::Node, Ask::Fail];
    let made_and_failed: &[Ask] = &[Ask::Node, Ask::Formatted, Ask::Fail];
    let mounted: &[Ask] = &[Ask::Node, Ask::Formatted, Ask::Confirm];
    // (what the mount did, how the volume is freed, the answer of the node,
    //  the command counter of the next mount)
    let cases = [
        (failed, Free::AfterCleanup, NodeFile::MayBeLeft, 2),
        (failed, Free::AfterCleanup, NodeFile::NoneLeft, 2),
        (&[Ask::Node][..], Free::AtRemoval, NodeFile::MayBeLeft, 3),
        (made_and_failed, Free::AfterCleanup, NodeFile::NoneLeft, 2),
        (mounted, Free::AtRemoval, NodeFile::NoneLeft, 3),
    ];
    for (n, (asks, free, node_file, counter)) in (1..).zip(cases) {
        let case = format!("{asks:?} {free:?} {node_file:?}");
        volume_after(&db.pool, n, asks).await?;
        assert_eq!(pair(&db.pool, id(n)).await?, pair_of(owner(1)), "{case}");

        free_committed(&db.pool, free, n, n, 50 + n, node_file).await?;
        assert_eq!(pair(&db.pool, id(n)).await?, NO_PAIR, "{case}");
        assert!(!facts_of(&db.pool, id(n)).await?.3, "{case}");
        assert_eq!(owner_read(&db.pool, n).await?, None, "{case}");

        reserve_committed(&db.pool, n, 60 + n).await?;
        let answer = mark_committed(&db.pool, n, 60 + n, 2).await?;
        assert_eq!(answer, asked(Some(owner(2)), false, counter), "{case}");
        assert_eq!(pair(&db.pool, id(n)).await?, pair_of(owner(2)), "{case}");
    }
    Ok(())
}

/// A cancel and the end of an abandoned attach return a volume to
/// `available` before a node was asked. No verb leaves an owner on such a
/// volume, so the test writes one. Both clear it where no file system is
/// made.
#[tokio::test]
async fn a_cancel_and_the_end_of_an_abandoned_attach_clear_an_owner_without_a_file_system()
-> TestResult {
    let db = test_db().await?;
    for n in [1, 2] {
        volume_after(&db.pool, n, &[]).await?;
        set_pair(&db.pool, id(n), pair_of(owner(1))).await?;
        assert_eq!(owner_read(&db.pool, n).await?, Some(owner(1)));
    }

    ask_committed(&db.pool, Ask::Cancel, 1, 1).await?;
    assert_eq!(pair(&db.pool, id(1)).await?, NO_PAIR);

    operation_in(&db.pool, 2, SEED_ORG_ID, "failed").await?;
    let ended = end_committed(&db.pool, 2, 2).await?;
    assert_eq!(ended, AbandonedAttach::Cancelled);
    assert_eq!(pair(&db.pool, id(2)).await?, NO_PAIR);

    for n in [1, 2] {
        let binding = volume_binding(&db.pool, seed_org(), id(n)).await?;
        let binding = binding.expect("the volume is there");
        assert_eq!(binding.state(), BindState::Available);
        assert_eq!(binding.file().owner, None);
    }
    Ok(())
}

/// A row whose owner is half a pair, or holds a value that is no uid and
/// gid, is one that no verb writes. The read answers a decode error for it.
/// The mark finds no such row: it answers an error, writes nothing, and the
/// caller's transaction goes on. With no owner on the row the same mark is
/// done.
///
/// The schema refuses half a pair, so the test takes that `CHECK` away in
/// its own database.
#[tokio::test]
async fn an_owner_that_is_no_uid_and_gid_is_neither_read_nor_marked() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    sqlx::query(sql!(
        "ALTER TABLE volumes DROP CONSTRAINT volumes_owner_check"
    ))
    .execute(&db.pool)
    .await?;

    let misfits = [
        (Some(4_294_967_296), Some(0)),
        (Some(0), Some(4_294_967_296)),
        (Some(-1), Some(0)),
        (Some(0), Some(-1)),
        (Some(1000), None),
        (None, Some(1000)),
    ];
    for misfit in misfits {
        set_pair(&db.pool, id(1), misfit).await?;
        let before = everything(&db.pool).await?;
        let error = volume_binding(&db.pool, seed_org(), id(1))
            .await
            .expect_err("the read answered an owner that is none");
        assert_eq!(error.kind(), DbErrorKind::Decode, "{misfit:?}: {error}");

        let mut tx = begin(&db.pool).await?;
        let error = mark_node_asked(
            &mut tx,
            seed_org(),
            id(1),
            operation(1),
            node(1),
            filesystem(1),
            owner(1),
        )
        .await
        .expect_err("the mark was set over an owner that is none");
        assert_eq!(error.kind(), DbErrorKind::NotFound, "{misfit:?}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{misfit:?}");
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before, "{misfit:?}");
    }

    set_pair(&db.pool, id(1), NO_PAIR).await?;
    let answer = mark_committed(&db.pool, 1, 1, 1).await?;
    assert_eq!(answer, asked(Some(owner(1)), false, 1));
    Ok(())
}

/// An operation that begins on a bound volume writes no owner. A volume
/// whose file system was made while the row held no pair has none after
/// the operation began: after a pass of the cleanup, which begins on a
/// volume whose attach failed, and after the removal of the sandbox, here
/// of a mounted volume. Each answer names the raised command counter, so
/// each operation did begin.
#[tokio::test]
async fn an_operation_that_begins_on_a_volume_without_an_owner_writes_none() -> TestResult {
    let db = test_db().await?;
    let failed: &[Ask] = &[Ask::Node, Ask::Formatted, Ask::Fail];
    let mounted: &[Ask] = &[Ask::Node, Ask::Formatted, Ask::Confirm];
    let cases = [
        (OperationKind::CleanupPass, failed),
        (OperationKind::SandboxRemoval, mounted),
    ];
    for (n, (kind, asks)) in (1..).zip(cases) {
        volume_after(&db.pool, n, asks).await?;
        set_pair(&db.pool, id(n), NO_PAIR).await?;

        let begins = VolumeOperation {
            org_id: seed_org(),
            volume_id: id(n),
            operation_id: operation(50 + n),
            expected_operation_id: operation(n),
            kind,
        };
        let mut tx = begin(&db.pool).await?;
        let answer = begin_volume_operation(&mut tx, &begins).await?;
        tx.commit().await?;
        assert_eq!(answer, Begin::Begun { command_counter: 2 }, "{kind:?}");
        assert_eq!(pair(&db.pool, id(n)).await?, NO_PAIR, "{kind:?}");
    }
    Ok(())
}
