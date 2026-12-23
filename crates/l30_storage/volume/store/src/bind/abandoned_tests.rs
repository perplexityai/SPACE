//! The verb that ends an attach whose operation ended without success.
//! Each test of a refusal checks the answer and that every `volumes` row, every
//! `volume_mounts` row and every `volume_device_slots` row is as it was.

use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::tests::{
    Ask, DATA, ask, begin, bind, bind_of, data_mount, everything, facts_of, fail_writes,
    filesystem, id, insert_for, insert_org_with_user, let_writes_pass, mounts_of, node, operation,
    reservation, sandbox, seed_org, slot_of, test_db, volume_after,
};
use super::{
    AbandonedAttach, Begin, BindFailureReason, BindState, MountReservation, NodeFile,
    OperationKind, Refusal, Reserve, Transition, VolumeOperation, begin_volume_operation,
    end_abandoned_attach, release_volume, reserve_volume, write_abandoned_cancelled,
    write_abandoned_failed,
};
use crate::in_use_tests::wait_until_blocked;

/// The states of an operation that ended without success, as the
/// operations table names them.
const ENDED_WITHOUT_SUCCESS: [&str; 3] = ["failed", "canceled", "expired"];

/// The states of an operation that is not finished.
const NOT_FINISHED: [&str; 2] = ["queued", "running"];

/// Insert the row of the operation of case `n` for `org_id`, in `state`.
pub(crate) async fn operation_in(pool: &PgPool, n: u128, org_id: Uuid, state: &str) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, state)
         VALUES ($1, $2, 'update_sandbox', $3)"
    ))
    .bind(operation(n))
    .bind(org_id)
    .bind(state)
    .execute(pool)
    .await?;
    Ok(())
}

/// Move the operation of case `n` to `state`.
async fn operation_to(pool: &PgPool, n: u128, state: &str) -> TestResult {
    sqlx::query(sql!(
        "UPDATE public_operations SET state = $2 WHERE operation_id = $1"
    ))
    .bind(operation(n))
    .bind(state)
    .execute(pool)
    .await?;
    Ok(())
}

/// Every row of the operations table, as text, in the order of the ids.
async fn operations(pool: &PgPool) -> TestResult<Vec<String>> {
    let rows = sqlx::query_scalar(sql!(
        "SELECT o::TEXT FROM public_operations o ORDER BY o.operation_id"
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// End the attach of volume `n` of the seed organization, for a caller that
/// read the operation of case `expected` as the latest, in a transaction of
/// its own, committed.
pub(crate) async fn end_committed(
    pool: &PgPool,
    n: u128,
    expected: u128,
) -> TestResult<AbandonedAttach> {
    let mut tx = begin(pool).await?;
    let answer = end_abandoned_attach(&mut tx, seed_org(), id(n), operation(expected)).await?;
    tx.commit().await?;
    Ok(answer)
}

/// An attach whose operation failed, was canceled or expired before a node
/// was asked: the volume is `available` again, with no sandbox, no mount
/// row and no slot. Its latest operation and its command counter stay, and
/// the row of the operation is as it was. A mark of the ended operation
/// that arrives late is refused and changes nothing.
#[tokio::test]
async fn an_attach_whose_operation_ended_before_a_node_was_asked_is_cancelled() -> TestResult {
    let db = test_db().await?;
    for (n, state) in (1..).zip(ENDED_WITHOUT_SUCCESS) {
        volume_after(&db.pool, n, &[]).await?;
        operation_in(&db.pool, n, SEED_ORG_ID, state).await?;
    }
    let operations = operations(&db.pool).await?;

    for (n, state) in (1..).zip(ENDED_WITHOUT_SUCCESS) {
        let answer = end_committed(&db.pool, n, n).await?;
        assert_eq!(answer, AbandonedAttach::Cancelled, "{state}");
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(BindState::Available, None, Some(operation(n)), None),
            "{state}"
        );
        assert_eq!(
            facts_of(&db.pool, id(n)).await?,
            (None, None, false, false, 1),
            "{state}"
        );
        assert!(mounts_of(&db.pool, id(n)).await?.is_empty(), "{state}");
        assert_eq!(slot_of(&db.pool, id(n)).await?, None, "{state}");
    }
    assert_eq!(operations, self::operations(&db.pool).await?);

    let before = everything(&db.pool).await?;
    let mut tx = begin(&db.pool).await?;
    let answer = ask(&mut tx, Ask::Node, id(1), operation(1)).await?;
    tx.commit().await?;
    let refused = Transition::Refused(Refusal::State(BindState::Available));
    assert_eq!(answer, refused);
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// An attach whose operation is finished after a node was asked, with the
/// file system made or not: the node may hold the disk, so the volume stays
/// bound, as `failed_bound` with the reason that the outcome is not known.
/// The sandbox, the mount row, the slot, the node, the UUID, the marks, the
/// latest operation and the command counter stay. The cleanup of a failed
/// attach then takes the volume: a pass begins and the release frees it.
#[tokio::test]
async fn an_attach_whose_operation_ended_after_a_node_was_asked_stays_bound_as_failed() -> TestResult
{
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Node]).await?;
    volume_after(&db.pool, 2, &[Ask::Node, Ask::Formatted]).await?;
    for (n, state) in (1..).zip(["failed", "expired"]) {
        operation_in(&db.pool, n, SEED_ORG_ID, state).await?;
    }

    for (n, formatted) in [(1, false), (2, true)] {
        let answer = end_committed(&db.pool, n, n).await?;
        assert_eq!(answer, AbandonedAttach::Failed, "volume {n}");
        let reason = BindFailureReason::AttachOutcomeUnknown;
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(
                BindState::FailedBound,
                Some(sandbox(n)),
                Some(operation(n)),
                Some(reason)
            ),
            "volume {n}"
        );
        assert_eq!(
            facts_of(&db.pool, id(n)).await?,
            (Some(node(1)), Some(filesystem(1)), true, formatted, 1),
            "volume {n}"
        );
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [data_mount(n)]);
        assert_eq!(slot_of(&db.pool, id(n)).await?, Some((sandbox(n), 0)));
    }

    let mut tx = begin(&db.pool).await?;
    let pass = VolumeOperation {
        org_id: seed_org(),
        volume_id: id(1),
        operation_id: operation(1),
        expected_operation_id: operation(1),
        kind: OperationKind::CleanupPass,
    };
    let answer = begin_volume_operation(&mut tx, &pass).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    let node_file = NodeFile::MayBeLeft;
    let answer = release_volume(&mut tx, seed_org(), id(1), operation(1), node_file).await?;
    tx.commit().await?;
    assert_eq!(answer, Transition::Done);
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(BindState::Available, None, Some(operation(1)), None)
    );
    Ok(())
}

/// An attach whose operation is not finished is not abandoned: while the
/// operation is queued or running, and while it has no row, the answer says
/// so and nothing changes, before the mark and after it. The mount rows and
/// the slot of a volume that asked no node are still there. Once the
/// operation is finished the same call ends the attach.
#[tokio::test]
async fn an_attach_whose_operation_is_not_finished_is_left_as_it_is() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    volume_after(&db.pool, 2, &[Ask::Node]).await?;
    let before = everything(&db.pool).await?;

    for n in [1, 2] {
        let answer = end_committed(&db.pool, n, n).await?;
        let not_finished = AbandonedAttach::OperationNotFinished;
        assert_eq!(answer, not_finished, "volume {n}, no row");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}, no row");
        operation_in(&db.pool, n, SEED_ORG_ID, "queued").await?;
        for state in NOT_FINISHED {
            operation_to(&db.pool, n, state).await?;
            let answer = end_committed(&db.pool, n, n).await?;
            assert_eq!(answer, not_finished, "volume {n}, {state}");
            assert_eq!(everything(&db.pool).await?, before, "volume {n}, {state}");
        }
    }
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));

    for (n, ended) in [
        (1, AbandonedAttach::Cancelled),
        (2, AbandonedAttach::Failed),
    ] {
        operation_to(&db.pool, n, "canceled").await?;
        assert_eq!(end_committed(&db.pool, n, n).await?, ended, "volume {n}");
    }
    Ok(())
}

/// An attach whose operation succeeded is not abandoned, though the volume
/// is still `attaching`: the sandbox may use the volume. Before the mark
/// and after it the answer names the success and nothing changes: the
/// volume is not freed and not failed, and its mount rows and its slot are
/// still there.
#[tokio::test]
async fn an_attach_whose_operation_succeeded_is_neither_freed_nor_failed() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    volume_after(&db.pool, 2, &[Ask::Node]).await?;
    volume_after(&db.pool, 3, &[Ask::Node, Ask::Formatted]).await?;
    for n in 1..=3 {
        operation_in(&db.pool, n, SEED_ORG_ID, "succeeded").await?;
    }
    let before = everything(&db.pool).await?;
    let operations = operations(&db.pool).await?;

    for n in 1..=3 {
        let answer = end_committed(&db.pool, n, n).await?;
        assert_eq!(answer, AbandonedAttach::OperationSucceeded, "volume {n}");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}");
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(
                BindState::Attaching,
                Some(sandbox(n)),
                Some(operation(n)),
                None
            ),
            "volume {n}"
        );
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [data_mount(n)]);
        assert_eq!(slot_of(&db.pool, id(n)).await?, Some((sandbox(n), 0)));
    }
    assert_eq!(operations, self::operations(&db.pool).await?);
    Ok(())
}

/// Only an `attaching` volume under the operation that the caller expects
/// is ended. A volume in another state is refused with its state, a volume
/// whose latest operation is another one is refused, though both
/// operations are finished, and a volume of another organization is not
/// found. Nothing changes.
#[tokio::test]
async fn only_an_attaching_volume_under_the_expected_operation_is_ended() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Cancel]).await?;
    volume_after(&db.pool, 2, &[Ask::Node, Ask::Formatted, Ask::Confirm]).await?;
    volume_after(&db.pool, 3, &[Ask::Node, Ask::Fail]).await?;
    volume_after(&db.pool, 4, &[Ask::Fail]).await?;
    volume_after(&db.pool, 5, &[]).await?;
    volume_after(&db.pool, 6, &[Ask::Node]).await?;
    for n in 1..=7 {
        operation_in(&db.pool, n, SEED_ORG_ID, "failed").await?;
    }
    insert_org_with_user(&db.pool, id(101), id(201)).await?;
    insert_for(&db.pool, id(8), id(101), id(201)).await?;
    let before = everything(&db.pool).await?;

    for (n, state) in [
        (1, BindState::Available),
        (2, BindState::Attached),
        (3, BindState::FailedBound),
        (4, BindState::FailedBound),
    ] {
        let answer = end_committed(&db.pool, n, n).await?;
        let refused = AbandonedAttach::Refused(Refusal::State(state));
        assert_eq!(answer, refused, "volume {n}");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}");
    }
    for n in [5, 6] {
        let answer = end_committed(&db.pool, n, 7).await?;
        let refused = AbandonedAttach::Refused(Refusal::OtherOperation);
        assert_eq!(answer, refused, "volume {n}");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}");
    }
    for n in [8, 9] {
        let answer = end_committed(&db.pool, n, n).await?;
        let refused = AbandonedAttach::Refused(Refusal::NotFound);
        assert_eq!(answer, refused, "volume {n}");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}");
    }
    Ok(())
}

/// The two statements guard themselves: each names in its `WHERE` the
/// state, the operation, the mark and how the operation ended, so a
/// statement that is run on a row its verb would have refused finds no row
/// and writes nothing. The test runs them without the verb:
///
/// - the one that frees finds no volume that asked a node;
/// - the one that fails finds no volume that asked no node;
/// - neither finds a volume that is not `attaching`, one under another
///   operation, one whose operation is not finished, or one whose operation
///   succeeded.
#[tokio::test]
async fn the_statements_that_end_an_abandoned_attach_test_what_the_verb_tests() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    volume_after(&db.pool, 2, &[Ask::Node]).await?;
    volume_after(&db.pool, 3, &[Ask::Node, Ask::Formatted, Ask::Confirm]).await?;
    volume_after(&db.pool, 4, &[Ask::Fail]).await?;
    volume_after(&db.pool, 5, &[]).await?;
    volume_after(&db.pool, 6, &[Ask::Node]).await?;
    volume_after(&db.pool, 8, &[]).await?;
    volume_after(&db.pool, 9, &[Ask::Node]).await?;
    for n in [1, 2, 3, 4, 7] {
        operation_in(&db.pool, n, SEED_ORG_ID, "failed").await?;
    }
    for n in [5, 6] {
        operation_in(&db.pool, n, SEED_ORG_ID, "running").await?;
    }
    for n in [8, 9] {
        operation_in(&db.pool, n, SEED_ORG_ID, "succeeded").await?;
    }
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    for (n, by, case) in [
        (2, 2, "a node was asked"),
        (3, 3, "attached"),
        (4, 4, "failed"),
        (1, 7, "another operation"),
        (5, 5, "the operation runs"),
        (8, 8, "the operation succeeded"),
    ] {
        let wrote = write_abandoned_cancelled(&mut tx, id(n), operation(by)).await?;
        assert!(!wrote, "freed: {case}");
    }
    for (n, by, case) in [
        (1, 1, "no node was asked"),
        (3, 3, "attached"),
        (4, 4, "failed"),
        (2, 7, "another operation"),
        (6, 6, "the operation runs"),
        (9, 9, "the operation succeeded"),
    ] {
        let wrote = write_abandoned_failed(&mut tx, id(n), operation(by)).await?;
        assert!(!wrote, "failed: {case}");
    }
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// The end of an abandoned attach waits for a mark of the same mount that
/// holds the row, and then judges what the mark left: the node was asked,
/// so the volume is not freed. It stays bound, as `failed_bound`.
#[tokio::test]
async fn an_end_that_waits_for_the_mark_keeps_the_volume_bound() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    operation_in(&db.pool, 1, SEED_ORG_ID, "expired").await?;

    // The holder has one of the pool's two connections and the pass the
    // other, so the polls run on the holder's.
    let mut holder = begin(&db.pool).await?;
    let answer = ask(&mut holder, Ask::Node, id(1), operation(1)).await?;
    assert_eq!(answer, Transition::Done);
    let pool = db.pool.clone();
    let pass = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let answer = end_abandoned_attach(&mut tx, seed_org(), id(1), operation(1))
            .await
            .map_err(|error| error.to_string())?;
        tx.commit().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(answer)
    });
    let seen = wait_until_blocked(&mut holder, || pass.is_finished()).await;
    // The holder ends before any assert, so a failure leaves no blocked task.
    holder.commit().await?;
    let answer = pass.await.expect("cleanup pass task");
    assert_eq!(seen, Ok(()));
    assert_eq!(answer, Ok(AbandonedAttach::Failed));
    let reason = BindFailureReason::AttachOutcomeUnknown;
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::FailedBound,
            Some(sandbox(1)),
            Some(operation(1)),
            Some(reason)
        )
    );
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
    assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
    Ok(())
}

/// The end of an abandoned attach is all or none. When the update of the
/// volume fails after the mount rows and the slot were removed, the verb
/// answers the error and has changed nothing, and the caller's transaction
/// goes on: it reads the rows as they were, and a commit after the error
/// commits nothing of the verb. Without the failure the same call is done.
#[tokio::test]
async fn an_end_whose_last_write_fails_changes_nothing_and_the_transaction_goes_on() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    operation_in(&db.pool, 1, SEED_ORG_ID, "failed").await?;
    let before = everything(&db.pool).await?;

    fail_writes(&db.pool, "UPDATE", "volumes").await?;
    let mut tx = begin(&db.pool).await?;
    end_abandoned_attach(&mut tx, seed_org(), id(1), operation(1))
        .await
        .expect_err("the update of the volume did not fail");
    assert_eq!(everything(&mut tx).await?, before);
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);
    let_writes_pass(&db.pool, "volumes").await?;

    let answer = end_committed(&db.pool, 1, 1).await?;
    assert_eq!(answer, AbandonedAttach::Cancelled);
    Ok(())
}

/// A volume of another organization is ended only for that organization.
#[tokio::test]
async fn an_abandoned_attach_is_ended_only_for_its_organization() -> TestResult {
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
    operation_in(&db.pool, 1, id(101), "failed").await?;
    let before = everything(&db.pool).await?;

    let answer = end_committed(&db.pool, 1, 1).await?;
    assert_eq!(answer, AbandonedAttach::Refused(Refusal::NotFound));
    assert_eq!(everything(&db.pool).await?, before);

    let mut tx = begin(&db.pool).await?;
    let answer = end_abandoned_attach(&mut tx, other_org, id(1), operation(1)).await?;
    tx.commit().await?;
    assert_eq!(answer, AbandonedAttach::Cancelled);
    Ok(())
}
