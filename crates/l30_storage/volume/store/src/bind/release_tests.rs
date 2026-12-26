//! The verbs that begin an operation on a bound volume and the verbs that
//! free one. Each test of a refusal checks the answer and that every
//! `volumes` row, every `volume_mounts` row and every `volume_device_slots`
//! row is as it was.

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::{DbError, DbErrorKind, Executor, Tx};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::tests::{
    ASKS, Ask, DATA, Facts, ask, begin, bind, bind_of, data_mount, everything, facts_of,
    fail_writes, filesystem, id, insert_for, insert_org_with_user, let_writes_pass, mounts_of,
    node, operation, owner, reservation, rest_of, sandbox, seed_org, slot_of, test_db, try_ask,
    volume_after,
};
use super::{
    AskNode, BOUND, Begin, BindFailureReason, BindState, MountReservation, NodeFacts, NodeFile,
    OperationKind, Refusal, Reserve, Transition, VolumeOperation, begin_volume_operation,
    delete_mounts_and_slot, mark_node_asked, release_volume, release_volume_of_removed_sandbox,
    reserve_volume, write_begun, write_released,
};
use crate::in_use_tests::wait_until_blocked;

/// Insert volume `n`, reserve it for case `n` and bring it into `state`.
/// In a bound state the node of case 1 was asked and the file system is
/// made; an available volume was reserved and cancelled.
async fn volume_on_node(pool: &PgPool, n: u128, state: BindState) -> TestResult {
    let asks: &[Ask] = match state {
        BindState::Attaching => &[Ask::Node, Ask::Formatted],
        BindState::Attached => &[Ask::Node, Ask::Formatted, Ask::Confirm],
        BindState::FailedBound => &[Ask::Node, Ask::Formatted, Ask::Fail],
        BindState::Available => &[Ask::Cancel],
    };
    volume_after(pool, n, asks).await
}

/// The facts of a volume that [`volume_on_node`] bound, while it is bound.
fn on_node(command_counter: i64) -> Facts {
    (
        Some(node(1)),
        Some(filesystem(1)),
        true,
        true,
        command_counter,
    )
}

/// The failure reason of a volume that [`volume_on_node`] brought into
/// `state`.
fn reason_in(state: BindState) -> Option<BindFailureReason> {
    match state {
        BindState::FailedBound => Some(BindFailureReason::MountFailed),
        BindState::Available | BindState::Attaching | BindState::Attached => None,
    }
}

/// An operation of `kind` on volume `n` of the seed organization: the
/// operation of case `by` begins, and the caller read the operation of case
/// `expected` as the latest.
fn operation_on(n: u128, kind: OperationKind, by: u128, expected: u128) -> VolumeOperation {
    VolumeOperation {
        org_id: seed_org(),
        volume_id: id(n),
        operation_id: operation(by),
        expected_operation_id: operation(expected),
        kind,
    }
}

/// Begin `operation` in a transaction of its own, committed.
async fn begin_committed(pool: &PgPool, operation: &VolumeOperation) -> TestResult<Begin> {
    let mut tx = begin(pool).await?;
    let answer = begin_volume_operation(&mut tx, operation).await?;
    tx.commit().await?;
    Ok(answer)
}

/// One of the two verbs that free a bound volume.
#[derive(Clone, Copy, Debug)]
enum Release {
    /// [`release_volume`]
    Failed,
    /// [`release_volume_of_removed_sandbox`]
    OfRemovedSandbox,
}

const RELEASES: [Release; 2] = [Release::Failed, Release::OfRemovedSandbox];

/// Call the verb of `release` and keep the store's own error.
async fn try_release(
    tx: &mut Tx<'_>,
    release: Release,
    org_id: OrgId,
    volume_id: Uuid,
    operation_id: Uuid,
    node_file: NodeFile,
) -> Result<Transition, DbError> {
    match release {
        Release::Failed => release_volume(tx, org_id, volume_id, operation_id, node_file).await,
        Release::OfRemovedSandbox => {
            release_volume_of_removed_sandbox(tx, org_id, volume_id, operation_id, node_file).await
        }
    }
}

/// Call the verb of `release` for volume `n` of the seed organization and
/// the operation of case `by`, in a transaction of its own, committed.
async fn release_committed(
    pool: &PgPool,
    release: Release,
    n: u128,
    by: u128,
    node_file: NodeFile,
) -> TestResult<Transition> {
    let mut tx = begin(pool).await?;
    let answer = try_release(
        &mut tx,
        release,
        seed_org(),
        id(n),
        operation(by),
        node_file,
    )
    .await?;
    tx.commit().await?;
    Ok(answer)
}

/// A cleanup pass begins on a volume that a failed attach left bound: the
/// command counter goes up by one and the answer names it. A pass that goes
/// on for the operation whose attach failed leaves that operation the
/// latest. The state, the sandbox, the reason, the mount row, the slot, the
/// node, the UUID and the two marks stay, and so does every other column.
/// The next pass raises the counter again.
///
/// A pass that begins as an operation of its own becomes the latest
/// operation, and a pass that still expects the one before is then a miss:
/// nothing changes and the counter stays.
#[tokio::test]
async fn each_cleanup_pass_raises_the_command_counter_and_changes_nothing_else() -> TestResult {
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::FailedBound).await?;
    let rest = rest_of(&db.pool, id(1)).await?;
    let failed = Some(BindFailureReason::MountFailed);

    let pass = operation_on(1, OperationKind::CleanupPass, 1, 1);
    for command_counter in [2, 3] {
        let answer = begin_committed(&db.pool, &pass).await?;
        assert_eq!(answer, Begin::Begun { command_counter });
        assert_eq!(
            bind_of(&db.pool, id(1)).await?,
            bind(
                BindState::FailedBound,
                Some(sandbox(1)),
                Some(operation(1)),
                failed
            )
        );
        assert_eq!(facts_of(&db.pool, id(1)).await?, on_node(command_counter));
        assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);
        assert_eq!(slot_of(&db.pool, id(1)).await?, Some((sandbox(1), 0)));
        assert_eq!(rest_of(&db.pool, id(1)).await?, rest);
    }

    let own = operation_on(1, OperationKind::CleanupPass, 7, 1);
    let answer = begin_committed(&db.pool, &own).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 4 });
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::FailedBound,
            Some(sandbox(1)),
            Some(operation(7)),
            failed
        )
    );
    let before = everything(&db.pool).await?;
    let answer = begin_committed(&db.pool, &pass).await?;
    assert_eq!(answer, Begin::OtherOperation);
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// A cleanup pass begins only on a `failed_bound` volume whose latest
/// operation is the one the pass expects. An available volume, one whose
/// mount is in progress, a mounted one, and a failed one under another
/// operation are each a miss: the answer is `OtherOperation`, the counter
/// is not raised and nothing changes. A volume that does not exist is not
/// found.
#[tokio::test]
async fn a_cleanup_pass_begins_only_on_a_failed_volume_under_the_operation_it_expects() -> TestResult
{
    let db = test_db().await?;
    let states = [
        (1, BindState::Available),
        (2, BindState::Attaching),
        (3, BindState::Attached),
        (4, BindState::FailedBound),
    ];
    for (n, state) in states {
        volume_on_node(&db.pool, n, state).await?;
    }
    let before = everything(&db.pool).await?;

    // (volume, the case whose operation the pass expects)
    for (n, expected) in [(1, 1), (2, 2), (3, 3), (4, 9)] {
        let pass = operation_on(n, OperationKind::CleanupPass, expected, expected);
        let answer = begin_committed(&db.pool, &pass).await?;
        assert_eq!(answer, Begin::OtherOperation, "volume {n}");
        assert_eq!(everything(&db.pool).await?, before, "volume {n}");
    }

    let unknown = operation_on(99, OperationKind::CleanupPass, 1, 1);
    assert_eq!(begin_committed(&db.pool, &unknown).await?, Begin::NotFound);
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// The removal of a sandbox begins on a volume in any bound state: its
/// operation becomes the latest and the command counter goes up by one.
/// The state, the sandbox, the reason, the mount row with the operation
/// that reserved it, the slot, the node, the UUID and the two marks stay.
///
/// The operation that was the latest before is from then on refused by
/// every verb, and nothing changes. The removal does not begin on an
/// available volume, and not when the latest operation is not the one it
/// expects.
#[tokio::test]
async fn the_removal_of_a_sandbox_takes_a_bound_volume_over_from_its_latest_operation() -> TestResult
{
    let db = test_db().await?;
    for (n, state) in (1..).zip(BOUND) {
        let case = format!("{state:?}");
        volume_on_node(&db.pool, n, state).await?;
        let rest = rest_of(&db.pool, id(n)).await?;

        let removal = operation_on(n, OperationKind::SandboxRemoval, 50 + n, n);
        let answer = begin_committed(&db.pool, &removal).await?;
        assert_eq!(answer, Begin::Begun { command_counter: 2 }, "{case}");
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(
                state,
                Some(sandbox(n)),
                Some(operation(50 + n)),
                reason_in(state)
            ),
            "{case}"
        );
        assert_eq!(facts_of(&db.pool, id(n)).await?, on_node(2), "{case}");
        assert_eq!(mounts_of(&db.pool, id(n)).await?, [data_mount(n)], "{case}");
        assert_eq!(
            slot_of(&db.pool, id(n)).await?,
            Some((sandbox(n), 0)),
            "{case}"
        );
        assert_eq!(rest_of(&db.pool, id(n)).await?, rest, "{case}");

        let before = everything(&db.pool).await?;
        for asked in ASKS {
            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, asked, id(n), operation(n)).await?;
            tx.commit().await?;
            let refused = Transition::Refused(Refusal::OtherOperation);
            assert_eq!(answer, refused, "{case}: {asked:?}");
            assert_eq!(everything(&db.pool).await?, before, "{case}: {asked:?}");
        }
        // A second removal that read the row before the first began.
        let answer = begin_committed(&db.pool, &removal).await?;
        assert_eq!(answer, Begin::OtherOperation, "{case}");
        assert_eq!(everything(&db.pool).await?, before, "{case}");
    }

    volume_on_node(&db.pool, 4, BindState::Available).await?;
    let before = everything(&db.pool).await?;
    let removal = operation_on(4, OperationKind::SandboxRemoval, 54, 4);
    assert_eq!(
        begin_committed(&db.pool, &removal).await?,
        Begin::OtherOperation
    );
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// The release after a cleanup frees a `failed_bound` volume: it is
/// available, no sandbox is bound, the reason and the mark that a node was
/// asked are cleared, and its mount row and its slot are gone. The latest
/// operation, the command counter, the node, the UUID of the file system
/// and the fact that the file system is made stay, and so does every other
/// column: the expiry time does not move.
///
/// The next mount is a first mount again: it takes a slot and raises the
/// counter, it cannot ask another node than the one the volume is on, and
/// it gets the stored UUID, with the file system made.
#[tokio::test]
async fn release_volume_frees_a_failed_volume_and_keeps_its_node_and_its_file_system() -> TestResult
{
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::FailedBound).await?;
    let rest = rest_of(&db.pool, id(1)).await?;

    let answer = release_committed(&db.pool, Release::Failed, 1, 1, NodeFile::MayBeLeft).await?;
    assert_eq!(answer, Transition::Done);
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(BindState::Available, None, Some(operation(1)), None)
    );
    assert_eq!(
        facts_of(&db.pool, id(1)).await?,
        (Some(node(1)), Some(filesystem(1)), false, true, 1)
    );
    assert!(mounts_of(&db.pool, id(1)).await?.is_empty());
    assert_eq!(slot_of(&db.pool, id(1)).await?, None);
    assert_eq!(rest_of(&db.pool, id(1)).await?, rest);

    let mut tx = begin(&db.pool).await?;
    let next = reservation(id(1), sandbox(2), operation(2), &[DATA]);
    assert_eq!(
        reserve_volume(&mut tx, &next).await?,
        Reserve::Reserved {
            device_slot: 0,
            command_counter: 2
        }
    );
    let other_node = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(2),
        node(2),
        filesystem(2),
        owner(2),
    )
    .await?;
    assert_eq!(other_node, AskNode::Refused(Refusal::OtherNode(node(1))));
    let same_node = mark_node_asked(
        &mut tx,
        seed_org(),
        id(1),
        operation(2),
        node(1),
        filesystem(2),
        owner(2),
    )
    .await?;
    assert_eq!(
        same_node,
        AskNode::Asked(NodeFacts {
            node_id: node(1),
            filesystem_uuid: filesystem(1),
            formatted: true,
            owner: Some(owner(1)),
            command_counter: 2,
        })
    );
    Ok(())
}

/// A release makes a volume forget its node only when the caller hands in
/// the node's answer that no file is left. A volume whose file system was
/// never made keeps its node like any other. With that answer the node and
/// the fact that the file system is made go, from a failed volume and from
/// one that goes with its sandbox; the UUID of the file system stays. The
/// next mount of such a volume can ask another node, and is told to make
/// the file system.
#[tokio::test]
async fn only_the_answer_that_no_file_is_left_makes_a_volume_forget_its_node() -> TestResult {
    let db = test_db().await?;
    let stored = Some(filesystem(1));
    // (volume, what was asked before the attach failed, the node's answer,
    //  the facts after the release)
    let failed: [(u128, &[Ask], NodeFile, Facts); 4] = [
        (
            1,
            &[Ask::Node, Ask::Fail],
            NodeFile::MayBeLeft,
            (Some(node(1)), stored, false, false, 1),
        ),
        (
            2,
            &[Ask::Node, Ask::Formatted, Ask::Fail],
            NodeFile::MayBeLeft,
            (Some(node(1)), stored, false, true, 1),
        ),
        (
            3,
            &[Ask::Node, Ask::Fail],
            NodeFile::NoneLeft,
            (None, stored, false, false, 1),
        ),
        (
            4,
            &[Ask::Node, Ask::Formatted, Ask::Fail],
            NodeFile::NoneLeft,
            (None, stored, false, false, 1),
        ),
    ];
    for (n, asks, node_file, facts) in failed {
        volume_after(&db.pool, n, asks).await?;
        let answer = release_committed(&db.pool, Release::Failed, n, n, node_file).await?;
        assert_eq!(answer, Transition::Done, "volume {n}");
        assert_eq!(facts_of(&db.pool, id(n)).await?, facts, "volume {n}");
    }

    let removed = [
        (
            5,
            NodeFile::MayBeLeft,
            (Some(node(1)), stored, false, true, 1),
        ),
        (6, NodeFile::NoneLeft, (None, stored, false, false, 1)),
    ];
    for (n, node_file, facts) in removed {
        volume_on_node(&db.pool, n, BindState::Attached).await?;
        let release = Release::OfRemovedSandbox;
        let answer = release_committed(&db.pool, release, n, n, node_file).await?;
        assert_eq!(answer, Transition::Done, "volume {n}");
        assert_eq!(facts_of(&db.pool, id(n)).await?, facts, "volume {n}");
    }

    let mut tx = begin(&db.pool).await?;
    let next = reservation(id(4), sandbox(9), operation(9), &[DATA]);
    let answer = reserve_volume(&mut tx, &next).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    let asked = mark_node_asked(
        &mut tx,
        seed_org(),
        id(4),
        operation(9),
        node(2),
        filesystem(2),
        owner(2),
    )
    .await?;
    assert_eq!(
        asked,
        AskNode::Asked(NodeFacts {
            node_id: node(2),
            filesystem_uuid: filesystem(1),
            formatted: false,
            owner: Some(owner(2)),
            command_counter: 2,
        })
    );
    Ok(())
}

/// The release after a cleanup is for the operation that was cleaned, and
/// only from `failed_bound`. It is refused, and nothing changes,
///
/// - from every other state, with the state;
/// - for an operation that is not the latest of the volume;
/// - for the operation whose attach failed, once the removal of the sandbox
///   took the volume over.
#[tokio::test]
async fn release_volume_is_refused_for_another_operation_and_from_every_other_state() -> TestResult
{
    let db = test_db().await?;
    let states = [
        (1, BindState::Available),
        (2, BindState::Attaching),
        (3, BindState::Attached),
    ];
    for (n, state) in states {
        volume_on_node(&db.pool, n, state).await?;
        let before = everything(&db.pool).await?;
        let answer = release_committed(&db.pool, Release::Failed, n, n, NodeFile::NoneLeft).await?;
        assert_eq!(answer, Transition::Refused(Refusal::State(state)));
        assert_eq!(everything(&db.pool).await?, before, "{state:?}");
    }

    volume_on_node(&db.pool, 4, BindState::FailedBound).await?;
    let other = Transition::Refused(Refusal::OtherOperation);
    let before = everything(&db.pool).await?;
    let answer = release_committed(&db.pool, Release::Failed, 4, 9, NodeFile::NoneLeft).await?;
    assert_eq!(answer, other);
    assert_eq!(everything(&db.pool).await?, before);

    let removal = operation_on(4, OperationKind::SandboxRemoval, 54, 4);
    let answer = begin_committed(&db.pool, &removal).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    let before = everything(&db.pool).await?;
    let answer = release_committed(&db.pool, Release::Failed, 4, 4, NodeFile::NoneLeft).await?;
    assert_eq!(answer, other);
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// The release at the removal of a sandbox frees a volume from every bound
/// state, for the operation of the removal: the volume is available with no
/// sandbox, no reason, no mark, no mount row and no slot; the latest
/// operation, the counter, the node, the UUID and every other column stay.
///
/// It is refused, and nothing changes, for an available volume and for an
/// operation that is not the latest of the volume.
#[tokio::test]
async fn release_volume_of_removed_sandbox_frees_a_volume_from_every_bound_state() -> TestResult {
    let db = test_db().await?;
    let release = Release::OfRemovedSandbox;
    for (n, state) in (1..).zip(BOUND) {
        let case = format!("{state:?}");
        volume_on_node(&db.pool, n, state).await?;
        let rest = rest_of(&db.pool, id(n)).await?;
        let removal = operation_on(n, OperationKind::SandboxRemoval, 50 + n, n);
        let answer = begin_committed(&db.pool, &removal).await?;
        assert_eq!(answer, Begin::Begun { command_counter: 2 }, "{case}");

        let before = everything(&db.pool).await?;
        let answer = release_committed(&db.pool, release, n, n, NodeFile::MayBeLeft).await?;
        let other = Transition::Refused(Refusal::OtherOperation);
        assert_eq!(answer, other, "{case}");
        assert_eq!(everything(&db.pool).await?, before, "{case}");

        let answer = release_committed(&db.pool, release, n, 50 + n, NodeFile::MayBeLeft).await?;
        assert_eq!(answer, Transition::Done, "{case}");
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(BindState::Available, None, Some(operation(50 + n)), None),
            "{case}"
        );
        assert_eq!(
            facts_of(&db.pool, id(n)).await?,
            (Some(node(1)), Some(filesystem(1)), false, true, 2),
            "{case}"
        );
        assert!(mounts_of(&db.pool, id(n)).await?.is_empty(), "{case}");
        assert_eq!(slot_of(&db.pool, id(n)).await?, None, "{case}");
        assert_eq!(rest_of(&db.pool, id(n)).await?, rest, "{case}");
    }

    volume_on_node(&db.pool, 4, BindState::Available).await?;
    let before = everything(&db.pool).await?;
    let answer = release_committed(&db.pool, release, 4, 4, NodeFile::MayBeLeft).await?;
    let refused = Transition::Refused(Refusal::State(BindState::Available));
    assert_eq!(answer, refused);
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// A mounted volume leaves `attached` only by the release at the removal
/// of its sandbox. Every other verb of the store leaves it as it is: a
/// reservation, each step of a mount, the release after a cleanup and a
/// cleanup pass are refused and change nothing, and the removal that begins
/// changes the operation and the counter but not the state.
#[tokio::test]
async fn only_the_release_at_the_removal_of_its_sandbox_leaves_attached() -> TestResult {
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::Attached).await?;
    let before = everything(&db.pool).await?;
    let mounted = Transition::Refused(Refusal::State(BindState::Attached));

    let mut tx = begin(&db.pool).await?;
    let second = reservation(id(1), sandbox(2), operation(2), &[DATA]);
    assert_eq!(
        reserve_volume(&mut tx, &second).await?,
        Reserve::InUse(BindState::Attached)
    );
    for asked in ASKS {
        let answer = ask(&mut tx, asked, id(1), operation(1)).await?;
        assert_eq!(answer, mounted, "{asked:?}");
    }
    let release = Release::Failed;
    let node_file = NodeFile::NoneLeft;
    let answer = try_release(&mut tx, release, seed_org(), id(1), operation(1), node_file).await?;
    assert_eq!(answer, mounted);
    let pass = operation_on(1, OperationKind::CleanupPass, 1, 1);
    assert_eq!(
        begin_volume_operation(&mut tx, &pass).await?,
        Begin::OtherOperation
    );
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    let removal = operation_on(1, OperationKind::SandboxRemoval, 51, 1);
    let answer = begin_committed(&db.pool, &removal).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    let attached = bind(
        BindState::Attached,
        Some(sandbox(1)),
        Some(operation(51)),
        None,
    );
    assert_eq!(bind_of(&db.pool, id(1)).await?, attached);
    assert_eq!(mounts_of(&db.pool, id(1)).await?, [data_mount(1)]);

    let release = Release::OfRemovedSandbox;
    let answer = release_committed(&db.pool, release, 1, 51, NodeFile::MayBeLeft).await?;
    assert_eq!(answer, Transition::Done);
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(BindState::Available, None, Some(operation(51)), None)
    );
    Ok(())
}

/// A cleanup pass locks the row first: one that begins while a release of
/// the same volume is not committed waits for it, then finds the volume
/// freed and stops. The counter is not raised.
#[tokio::test]
async fn a_cleanup_pass_that_waits_for_a_release_finds_the_volume_freed_and_stops() -> TestResult {
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::FailedBound).await?;

    // The holder has one of the pool's two connections and the pass the
    // other, so the polls run on the holder's.
    let mut holder = begin(&db.pool).await?;
    let node_file = NodeFile::MayBeLeft;
    let release = Release::Failed;
    let answer = try_release(
        &mut holder,
        release,
        seed_org(),
        id(1),
        operation(1),
        node_file,
    )
    .await?;
    assert_eq!(answer, Transition::Done);
    let pool = db.pool.clone();
    let pass = tokio::spawn(async move {
        let mut tx = begin(&pool).await.map_err(|error| error.to_string())?;
        let pass = operation_on(1, OperationKind::CleanupPass, 1, 1);
        let answer = begin_volume_operation(&mut tx, &pass)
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
    assert_eq!(answer, Ok(Begin::OtherOperation));
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(BindState::Available, None, Some(operation(1)), None)
    );
    assert_eq!(
        facts_of(&db.pool, id(1)).await?,
        (Some(node(1)), Some(filesystem(1)), false, true, 1)
    );
    Ok(())
}

/// A release is all or none. When its last write, the update of the
/// volume, fails after the mount rows and the slot were removed, the verb
/// answers the error and has changed nothing, and the caller's transaction
/// goes on: it reads the rows as they were, and a commit after the error
/// commits nothing of the verb. Without the failure the same calls are
/// done.
#[tokio::test]
async fn a_release_whose_last_write_fails_changes_nothing_and_the_transaction_goes_on() -> TestResult
{
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::FailedBound).await?;
    volume_on_node(&db.pool, 2, BindState::Attached).await?;
    let before = everything(&db.pool).await?;
    let node_file = NodeFile::NoneLeft;

    fail_writes(&db.pool, "UPDATE", "volumes").await?;
    for (n, release) in (1..).zip(RELEASES) {
        let mut tx = begin(&db.pool).await?;
        try_release(&mut tx, release, seed_org(), id(n), operation(n), node_file)
            .await
            .expect_err("the update of the volume did not fail");
        assert_eq!(everything(&mut tx).await?, before, "{release:?}");
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before, "{release:?}");
    }
    let_writes_pass(&db.pool, "volumes").await?;

    for (n, release) in (1..).zip(RELEASES) {
        let answer = release_committed(&db.pool, release, n, n, node_file).await?;
        assert_eq!(answer, Transition::Done, "{release:?}");
        assert!(mounts_of(&db.pool, id(n)).await?.is_empty(), "{release:?}");
        assert_eq!(slot_of(&db.pool, id(n)).await?, None, "{release:?}");
    }
    Ok(())
}

/// Neither a new operation nor a release commits. When the session of the
/// caller ends after the verbs and before a commit, as it does when the
/// caller's process dies, the counter is not raised and the volume is still
/// bound, with its mount row and its slot; the next pass begins with the
/// same counter value.
#[tokio::test]
async fn a_cleanup_whose_session_dies_before_the_commit_changes_nothing() -> TestResult {
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::FailedBound).await?;
    let before = everything(&db.pool).await?;
    let pass = operation_on(1, OperationKind::CleanupPass, 1, 1);

    let mut tx = begin(&db.pool).await?;
    let answer = begin_volume_operation(&mut tx, &pass).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    let node_file = NodeFile::MayBeLeft;
    let release = Release::Failed;
    let answer = try_release(&mut tx, release, seed_org(), id(1), operation(1), node_file).await?;
    assert_eq!(answer, Transition::Done);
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

    let answer = begin_committed(&db.pool, &pass).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    Ok(())
}

/// The statements guard themselves: the one of a new operation and the one
/// of a release name in their `WHERE` the states they start from and the
/// operation, so a statement that is run on a row its verb would have
/// refused finds no row and writes nothing. The test runs them without
/// their verbs, on an `attaching`, an `attached` and a `failed_bound`
/// volume:
///
/// - a cleanup pass finds no volume that is not failed, and no failed one
///   under another operation; a removal finds none under another operation;
/// - a release after a cleanup finds no mounted volume and no failed one
///   under another operation; a release at a removal finds none under
///   another operation.
#[tokio::test]
async fn the_statements_of_a_new_operation_and_of_a_release_test_the_state_and_the_operation()
-> TestResult {
    let db = test_db().await?;
    for (n, state) in (1..).zip(BOUND) {
        volume_on_node(&db.pool, n, state).await?;
    }
    let before = everything(&db.pool).await?;
    let pass = OperationKind::CleanupPass;
    let removal = OperationKind::SandboxRemoval;
    let failed = [BindState::FailedBound];

    let mut tx = begin(&db.pool).await?;
    // (volume, kind, the case whose operation is expected)
    for (n, kind, expected) in [(1, pass, 1), (2, pass, 2), (3, pass, 9), (2, removal, 9)] {
        let case = format!("{kind:?} on volume {n} expecting operation {expected}");
        let begun = write_begun(&mut tx, &operation_on(n, kind, expected, expected)).await?;
        assert_eq!(begun, None, "{case}");
        assert_eq!(everything(&mut tx).await?, before, "{case}");
    }
    // (volume, the states the release starts from, the case whose operation
    //  releases)
    let closed: [(u128, &[BindState], u128); 4] = [
        (1, &failed, 1),
        (2, &failed, 2),
        (3, &failed, 9),
        (2, &BOUND, 9),
    ];
    for (n, from, by) in closed {
        let case = format!("release of volume {n} from {from:?} by operation {by}");
        let error = write_released(&mut tx, id(n), operation(by), from, NodeFile::NoneLeft)
            .await
            .expect_err("a statement freed a volume that its verb refuses");
        assert_eq!(error.kind(), DbErrorKind::NotFound, "{case}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{case}");
    }
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);

    // The same statements find the rows that their verbs let through.
    let mut tx = begin(&db.pool).await?;
    let begun = write_begun(&mut tx, &operation_on(3, pass, 3, 3)).await?;
    assert_eq!(begun, Some(2));
    delete_mounts_and_slot(&mut tx, id(3)).await?;
    write_released(&mut tx, id(3), operation(3), &failed, NodeFile::MayBeLeft).await?;
    Ok(())
}

/// A row with a state word that this release does not know is a decode
/// error for a new operation and for both releases, and nothing changes.
#[tokio::test]
async fn a_new_operation_and_a_release_refuse_a_state_word_that_the_store_does_not_know()
-> TestResult {
    let db = test_db().await?;
    volume_on_node(&db.pool, 1, BindState::Attached).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'detaching' WHERE id = $1"
    ))
    .bind(id(1))
    .execute(&db.pool)
    .await?;
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    for kind in [OperationKind::CleanupPass, OperationKind::SandboxRemoval] {
        let error = begin_volume_operation(&mut tx, &operation_on(1, kind, 1, 1))
            .await
            .expect_err("an operation began on a volume in a state that the store does not know");
        assert_eq!(error.kind(), DbErrorKind::Decode, "{kind:?}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{kind:?}");
    }
    for release in RELEASES {
        let node_file = NodeFile::NoneLeft;
        let error = try_release(&mut tx, release, seed_org(), id(1), operation(1), node_file)
            .await
            .expect_err("a volume in a state that the store does not know was freed");
        assert_eq!(error.kind(), DbErrorKind::Decode, "{release:?}: {error}");
        assert_eq!(everything(&mut tx).await?, before, "{release:?}");
    }
    tx.commit().await?;
    assert_eq!(everything(&db.pool).await?, before);
    Ok(())
}

/// Neither a new operation nor a release finds a volume of another
/// organization or an unknown id, and nothing changes. The organization of
/// the volume gets its answer.
#[tokio::test]
async fn no_operation_and_no_release_finds_a_volume_of_another_organization() -> TestResult {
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
    let answer = try_ask(&mut tx, Ask::Fail, other_org, id(1), operation(1)).await?;
    assert_eq!(answer, Transition::Done);
    tx.commit().await?;
    let before = everything(&db.pool).await?;

    for n in [1, 2] {
        for kind in [OperationKind::CleanupPass, OperationKind::SandboxRemoval] {
            let answer = begin_committed(&db.pool, &operation_on(n, kind, 1, 1)).await?;
            assert_eq!(answer, Begin::NotFound, "{kind:?} on volume {n}");
            assert_eq!(
                everything(&db.pool).await?,
                before,
                "{kind:?} on volume {n}"
            );
        }
        for release in RELEASES {
            let answer = release_committed(&db.pool, release, n, 1, NodeFile::NoneLeft).await?;
            let refused = Transition::Refused(Refusal::NotFound);
            assert_eq!(answer, refused, "{release:?} of volume {n}");
            assert_eq!(
                everything(&db.pool).await?,
                before,
                "{release:?} of volume {n}"
            );
        }
    }

    let pass = VolumeOperation {
        org_id: other_org,
        ..operation_on(1, OperationKind::CleanupPass, 1, 1)
    };
    let answer = begin_committed(&db.pool, &pass).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });
    let mut tx = begin(&db.pool).await?;
    let release = Release::Failed;
    let node_file = NodeFile::MayBeLeft;
    let answer = try_release(&mut tx, release, other_org, id(1), operation(1), node_file).await?;
    assert_eq!(answer, Transition::Done);
    Ok(())
}
