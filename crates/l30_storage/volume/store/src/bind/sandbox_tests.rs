//! The sandbox that a mount is for. A verb that takes a mount forward is
//! refused when the sandbox has no row and while its row is `deleted` or
//! `deleting`; a verb that ends a mount or frees a volume runs all the
//! same. Each test of a refusal checks the answer and that every `volumes`
//! row, every `volume_mounts` row and every `volume_device_slots` row is as
//! it was.
//!
//! A forward verb holds the row of the sandbox until its transaction ends.
//! The tests with two open transactions show the order that this gives: a
//! mark of the sandbox waits for a verb that is open, and a verb waits for
//! a mark that is open and then reads it. The pool of a test has two
//! connections, one for each of the two transactions.

use std::fmt::Debug;
use std::time::Duration;

use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_postgres_pool::{DbError, DbErrorKind, Executor, Tx};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{PgPool, Postgres, Transaction};

use super::abandoned_tests::{end_committed, operation_in};
use super::tests::{
    Ask, DATA, ask, begin, bind, bind_of, everything, id, insert, mounts_of, operation,
    reservation, sandbox, seed_org, slot_of, test_db, try_ask, volume_after,
};
use super::{
    AbandonedAttach, Begin, BindFailureReason, BindState, MountPath, NodeFile, OperationKind,
    Refusal, Reserve, Transition, VolumeOperation, begin_volume_operation, end_abandoned_attach,
    release_volume, release_volume_of_removed_sandbox, reserve_volume,
};
use crate::in_use_tests::wait_until_blocked;

/// The two words of a sandbox row that a delete writes.
const DELETE_WORDS: [&str; 2] = ["deleting", "deleted"];

const SANDBOX_GONE: Transition = Transition::Refused(Refusal::SandboxGone);

/// Write `word` as the lifecycle of the sandbox of case `n`.
async fn set_lifecycle(pool: &PgPool, n: u128, word: &str) -> TestResult {
    let set = sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sandbox(n))
        .bind(word)
        .execute(pool)
        .await?;
    assert_eq!(set.rows_affected(), 1, "the sandbox of case {n}");
    Ok(())
}

/// The operation `by` on volume `n`, for a caller that read the operation
/// of case `n` as the latest.
fn operation_on(n: u128, kind: OperationKind, by: u128) -> VolumeOperation {
    VolumeOperation {
        org_id: seed_org(),
        volume_id: id(n),
        operation_id: operation(by),
        expected_operation_id: operation(n),
        kind,
    }
}

/// A reserve for a sandbox that has no row, and for one whose row is
/// `deleted` or `deleting`, is refused with the answer that names the
/// sandbox: no volume is bound, no path and no slot is taken, the command
/// counter stays, and the caller's transaction goes on. A sandbox whose
/// delete was undone, so that its row is `started` again, takes the volume.
#[tokio::test]
async fn reserve_volume_is_refused_for_a_sandbox_that_is_not_there() -> TestResult {
    let db = test_db().await?;
    for n in 1..=3 {
        insert(&db.pool, id(n)).await?;
    }
    let gone = sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(sandbox(1))
        .execute(&db.pool)
        .await?;
    assert_eq!(gone.rows_affected(), 1);
    set_lifecycle(&db.pool, 2, "deleted").await?;
    set_lifecycle(&db.pool, 3, "deleting").await?;
    let before = everything(&db.pool).await?;

    let mut tx = begin(&db.pool).await?;
    for (n, case) in [(1, "no row"), (2, "deleted"), (3, "deleting")] {
        let reserved = reservation(id(n), sandbox(n), operation(n), &[DATA]);
        let answer = reserve_volume(&mut tx, &reserved).await?;
        assert_eq!(answer, Reserve::SandboxGone, "{case}");
        assert_eq!(everything(&mut tx).await?, before, "{case}");
    }
    // The same transaction reserves the first volume for a sandbox that is
    // there.
    let reserved = reservation(id(1), sandbox(4), operation(4), &[DATA]);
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
            Some(sandbox(4)),
            Some(operation(4)),
            None
        )
    );
    for n in 2..=3 {
        assert_eq!(
            bind_of(&db.pool, id(n)).await?,
            bind(BindState::Available, None, None, None)
        );
        assert_eq!(slot_of(&db.pool, id(n)).await?, None);
    }

    set_lifecycle(&db.pool, 3, "started").await?;
    let mut tx = begin(&db.pool).await?;
    let reserved = reservation(id(3), sandbox(3), operation(3), &[DATA]);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    tx.commit().await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    Ok(())
}

/// The mark that a node is asked, the fact that the file system is made and
/// the confirmation of the mount are refused while the sandbox of the volume
/// is `deleting` or `deleted`, each from the state in which it is open, and
/// the mark also when it is sent a second time. Nothing is written. A call
/// of an operation that is not the latest of the volume keeps the answer
/// that names the operation. Once the row is `started` again, the same call
/// is done.
#[tokio::test]
async fn a_step_forward_is_refused_while_the_sandbox_is_deleting_or_deleted() -> TestResult {
    let db = test_db().await?;
    // (the step, the steps before it)
    let steps: [(Ask, &[Ask]); 4] = [
        (Ask::Node, &[]),
        (Ask::Node, &[Ask::Node]),
        (Ask::Formatted, &[Ask::Node]),
        (Ask::Confirm, &[Ask::Node, Ask::Formatted]),
    ];
    let mut n = 0;
    for word in DELETE_WORDS {
        for (step, earlier) in steps {
            n += 1;
            let case = format!("{step:?} after {earlier:?} while {word}");
            volume_after(&db.pool, n, earlier).await?;
            set_lifecycle(&db.pool, n, word).await?;
            let before = everything(&db.pool).await?;

            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, step, id(n), operation(n)).await?;
            assert_eq!(answer, SANDBOX_GONE, "{case}");
            assert_eq!(everything(&mut tx).await?, before, "{case}");
            let older = ask(&mut tx, step, id(n), operation(90)).await?;
            let other_operation = Transition::Refused(Refusal::OtherOperation);
            assert_eq!(older, other_operation, "{case}");
            assert_eq!(everything(&mut tx).await?, before, "{case}");
            tx.commit().await?;
            assert_eq!(everything(&db.pool).await?, before, "{case}");

            set_lifecycle(&db.pool, n, "started").await?;
            let mut tx = begin(&db.pool).await?;
            let answer = ask(&mut tx, step, id(n), operation(n)).await?;
            tx.commit().await?;
            assert_eq!(answer, Transition::Done, "{case}");
        }
    }
    Ok(())
}

/// A cleanup pass does not begin while the sandbox of the volume is
/// `deleting` or `deleted`: the answer names the sandbox, and the latest
/// operation and the command counter stay. A pass that the volume itself
/// refuses keeps that answer. The removal of the sandbox begins on the same
/// volume, and a pass begins once the row is `started` again.
#[tokio::test]
async fn a_cleanup_pass_does_not_begin_while_the_sandbox_is_deleting_or_deleted() -> TestResult {
    let db = test_db().await?;
    let pass = OperationKind::CleanupPass;
    for (n, word) in (1..).zip(DELETE_WORDS) {
        volume_after(&db.pool, n, &[Ask::Node, Ask::Fail]).await?;
        set_lifecycle(&db.pool, n, word).await?;
        let before = everything(&db.pool).await?;

        let mut tx = begin(&db.pool).await?;
        let answer = begin_volume_operation(&mut tx, &operation_on(n, pass, n)).await?;
        assert_eq!(answer, Begin::SandboxGone, "{word}");
        assert_eq!(everything(&mut tx).await?, before, "{word}");
        let other = VolumeOperation {
            expected_operation_id: operation(9),
            ..operation_on(n, pass, n)
        };
        let answer = begin_volume_operation(&mut tx, &other).await?;
        assert_eq!(answer, Begin::OtherOperation, "{word}");
        assert_eq!(everything(&mut tx).await?, before, "{word}");
        tx.commit().await?;
        assert_eq!(everything(&db.pool).await?, before, "{word}");

        // A removal begins, here in a transaction that is rolled back.
        let removal = operation_on(n, OperationKind::SandboxRemoval, 50 + n);
        let mut tx = begin(&db.pool).await?;
        let answer = begin_volume_operation(&mut tx, &removal).await?;
        assert_eq!(answer, Begin::Begun { command_counter: 2 }, "{word}");
        tx.rollback().await?;
        assert_eq!(everything(&db.pool).await?, before, "{word}");

        set_lifecycle(&db.pool, n, "started").await?;
        let mut tx = begin(&db.pool).await?;
        let answer = begin_volume_operation(&mut tx, &operation_on(n, pass, n)).await?;
        tx.commit().await?;
        assert_eq!(answer, Begin::Begun { command_counter: 2 }, "{word}");
    }
    Ok(())
}

/// The verbs that end a mount or free a volume run while the sandbox is
/// `deleting` or `deleted`: the cancel, the failure, the release after a
/// cleanup, the release with the sandbox, and the end of an abandoned
/// attach before and after a node was asked. Each leaves the volume as it
/// does for a sandbox that is started.
#[tokio::test]
async fn the_verbs_that_end_a_mount_run_while_the_sandbox_is_deleting_or_deleted() -> TestResult {
    let db = test_db().await?;
    let free = |n| bind(BindState::Available, None, Some(operation(n)), None);
    let mut n = 0;
    for word in DELETE_WORDS {
        // The cancel.
        n += 1;
        volume_after(&db.pool, n, &[]).await?;
        set_lifecycle(&db.pool, n, word).await?;
        let mut tx = begin(&db.pool).await?;
        let answer = ask(&mut tx, Ask::Cancel, id(n), operation(n)).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Done, "cancel while {word}");
        assert_eq!(bind_of(&db.pool, id(n)).await?, free(n), "{word}");

        // The failure, and then the release after the cleanup.
        n += 1;
        volume_after(&db.pool, n, &[Ask::Node]).await?;
        set_lifecycle(&db.pool, n, word).await?;
        let mut tx = begin(&db.pool).await?;
        let answer = ask(&mut tx, Ask::Fail, id(n), operation(n)).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Done, "fail while {word}");
        let failed = bind(
            BindState::FailedBound,
            Some(sandbox(n)),
            Some(operation(n)),
            Some(BindFailureReason::MountFailed),
        );
        assert_eq!(bind_of(&db.pool, id(n)).await?, failed, "{word}");
        let mut tx = begin(&db.pool).await?;
        let none_left = NodeFile::NoneLeft;
        let answer = release_volume(&mut tx, seed_org(), id(n), operation(n), none_left).await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Done, "release while {word}");
        assert_eq!(bind_of(&db.pool, id(n)).await?, free(n), "{word}");

        // The release with the sandbox, from `attached`.
        n += 1;
        volume_after(&db.pool, n, &[Ask::Node, Ask::Formatted, Ask::Confirm]).await?;
        set_lifecycle(&db.pool, n, word).await?;
        let removal = operation_on(n, OperationKind::SandboxRemoval, 50 + n);
        let mut tx = begin(&db.pool).await?;
        let begun = begin_volume_operation(&mut tx, &removal).await?;
        assert_eq!(begun, Begin::Begun { command_counter: 2 }, "{word}");
        let answer = release_volume_of_removed_sandbox(
            &mut tx,
            seed_org(),
            id(n),
            operation(50 + n),
            NodeFile::MayBeLeft,
        )
        .await?;
        tx.commit().await?;
        assert_eq!(answer, Transition::Done, "release with the sandbox, {word}");
        assert_eq!(bind_of(&db.pool, id(n)).await?, free(50 + n), "{word}");

        // The end of an abandoned attach, before a node was asked.
        n += 1;
        volume_after(&db.pool, n, &[]).await?;
        operation_in(&db.pool, n, SEED_ORG_ID, "failed").await?;
        set_lifecycle(&db.pool, n, word).await?;
        let answer = end_committed(&db.pool, n, n).await?;
        assert_eq!(answer, AbandonedAttach::Cancelled, "{word}");
        assert_eq!(bind_of(&db.pool, id(n)).await?, free(n), "{word}");

        // The end of an abandoned attach, after a node was asked.
        n += 1;
        volume_after(&db.pool, n, &[Ask::Node]).await?;
        operation_in(&db.pool, n, SEED_ORG_ID, "failed").await?;
        set_lifecycle(&db.pool, n, word).await?;
        let answer = end_committed(&db.pool, n, n).await?;
        assert_eq!(answer, AbandonedAttach::Failed, "{word}");
        let unknown = bind(
            BindState::FailedBound,
            Some(sandbox(n)),
            Some(operation(n)),
            Some(BindFailureReason::AttachOutcomeUnknown),
        );
        assert_eq!(bind_of(&db.pool, id(n)).await?, unknown, "{word}");
    }
    // A volume that is free has no path and no slot.
    for freed in [1, 2, 3, 4] {
        assert!(mounts_of(&db.pool, id(freed)).await?.is_empty());
        assert_eq!(slot_of(&db.pool, id(freed)).await?, None);
    }
    Ok(())
}

/// A verb that takes a mount forward.
#[derive(Clone, Copy, Debug)]
enum Forward {
    Reserve,
    Node,
    Formatted,
    Confirm,
    /// The start of a cleanup pass.
    Pass,
}

const FORWARD: [Forward; 5] = [
    Forward::Reserve,
    Forward::Node,
    Forward::Formatted,
    Forward::Confirm,
    Forward::Pass,
];

/// What a forward verb answered.
#[derive(Debug, PartialEq, Eq)]
enum Went {
    Done,
    SandboxGone,
    NotReadCommitted,
    /// Another answer of the verb, as it prints.
    Other(String),
}

fn other(answer: impl Debug) -> Went {
    Went::Other(format!("{answer:?}"))
}

/// Insert volume `n` and take it to where `verb` is open, committed. Every
/// verb but the reserve finds the volume bound to the sandbox of case `n`
/// by the operation of case `n`.
async fn ready_for(pool: &PgPool, n: u128, verb: Forward) -> TestResult {
    match verb {
        Forward::Reserve => insert(pool, id(n)).await,
        Forward::Node => volume_after(pool, n, &[]).await,
        Forward::Formatted => volume_after(pool, n, &[Ask::Node]).await,
        Forward::Confirm => volume_after(pool, n, &[Ask::Node, Ask::Formatted]).await,
        Forward::Pass => volume_after(pool, n, &[Ask::Node, Ask::Fail]).await,
    }
}

/// Call `verb` for volume `n` and the operation of case `n`; a pass begins
/// the operation of case `50 + n`. The reserve is for the sandbox of case
/// `n`.
async fn go(tx: &mut Tx<'_>, verb: Forward, n: u128) -> Result<Went, DbError> {
    let step = match verb {
        Forward::Reserve => {
            let reserved = reservation(id(n), sandbox(n), operation(n), &[DATA]);
            return Ok(match reserve_volume(tx, &reserved).await? {
                Reserve::Reserved { .. } => Went::Done,
                Reserve::SandboxGone => Went::SandboxGone,
                Reserve::NotReadCommitted => Went::NotReadCommitted,
                answer => other(answer),
            });
        }
        Forward::Pass => {
            let pass = operation_on(n, OperationKind::CleanupPass, 50 + n);
            return Ok(match begin_volume_operation(tx, &pass).await? {
                Begin::Begun { .. } => Went::Done,
                Begin::SandboxGone => Went::SandboxGone,
                Begin::NotReadCommitted => Went::NotReadCommitted,
                answer => other(answer),
            });
        }
        Forward::Node => Ask::Node,
        Forward::Formatted => Ask::Formatted,
        Forward::Confirm => Ask::Confirm,
    };
    Ok(
        match try_ask(tx, step, seed_org(), id(n), operation(n)).await? {
            Transition::Done => Went::Done,
            Transition::Refused(Refusal::SandboxGone) => Went::SandboxGone,
            Transition::Refused(Refusal::NotReadCommitted) => Went::NotReadCommitted,
            answer => other(answer),
        },
    )
}

/// Call `verb` for volume `n` in a transaction of its own and commit it.
async fn go_committed(pool: PgPool, verb: Forward, n: u128) -> Result<Went, DbError> {
    let mut tx = begin(&pool).await?;
    let went = go(&mut tx, verb, n).await?;
    tx.commit().await?;
    Ok(went)
}

/// A transaction that has written `word` as the lifecycle of the sandbox of
/// case `n` and has not committed: a mark that is open.
async fn open_mark(
    pool: &PgPool,
    n: u128,
    word: &str,
) -> TestResult<Transaction<'static, Postgres>> {
    let mut mark = pool.begin().await?;
    let set = sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(sandbox(n))
        .bind(word)
        .execute(&mut *mark)
        .await?;
    assert_eq!(set.rows_affected(), 1, "the sandbox of case {n}");
    Ok(mark)
}

async fn lifecycle_of(pool: &PgPool, n: u128) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox(n))
            .fetch_one(pool)
            .await?,
    )
}

/// The row of the sandbox of case `n`, whole, as text.
async fn sandbox_row(executor: impl Executor<'_>, n: u128) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(s)::TEXT FROM sandboxes s WHERE s.id = $1"
    ))
    .bind(sandbox(n))
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// A second path of a sandbox.
const MODELS: MountPath<'static> = MountPath {
    path: "/models",
    ..DATA
};

/// Insert volume `n`, reserve it at `/models` for the sandbox of case
/// `in_sandbox` by the operation of case `n` and take it through `asks`,
/// committed.
async fn second_volume(pool: &PgPool, n: u128, in_sandbox: u128, asks: &[Ask]) -> TestResult {
    insert(pool, id(n)).await?;
    let mut tx = begin(pool).await?;
    let reserved = reservation(id(n), sandbox(in_sandbox), operation(n), &[MODELS]);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    for step in asks {
        let answer = ask(&mut tx, *step, id(n), operation(n)).await?;
        assert_eq!(answer, Transition::Done, "{step:?}");
    }
    tx.commit().await?;
    Ok(())
}

/// A statement that marks the sandbox while a forward verb is open waits
/// for the transaction of the verb: it is seen waiting for the row that the
/// verb holds, and it ends only after the verb's commit. What the verb
/// wrote is then committed, and the sandbox has the mark. The verb itself
/// writes no column of the sandbox row.
#[tokio::test]
async fn a_mark_of_the_sandbox_waits_for_a_forward_verb_that_is_open() -> TestResult {
    let db = test_db().await?;
    for (n, verb) in (1..).zip(FORWARD) {
        ready_for(&db.pool, n, verb).await?;
        let before = everything(&db.pool).await?;
        let sandbox_before = sandbox_row(&db.pool, n).await?;

        let mut tx = begin(&db.pool).await?;
        let went = go(&mut tx, verb, n).await?;
        let written = everything(&mut tx).await?;
        let sandbox_after = sandbox_row(&mut tx, n).await?;
        let pool = db.pool.clone();
        let mark = tokio::spawn(async move {
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"
            ))
            .bind(sandbox(n))
            .execute(&pool)
            .await
            .map(|set| set.rows_affected())
            .map_err(|error| error.to_string())
        });
        let seen = wait_until_blocked(&mut tx, || mark.is_finished()).await;
        // The verb ends before any assert, so a failure leaves no blocked task.
        tx.commit().await?;
        let marked = mark.await?;

        assert_eq!(went, Went::Done, "{verb:?}");
        assert_ne!(written, before, "{verb:?}");
        assert_eq!(sandbox_after, sandbox_before, "{verb:?}");
        assert_eq!(seen, Ok(()), "{verb:?}: the mark did not wait for the verb");
        assert_eq!(marked, Ok(1), "{verb:?}");
        assert_eq!(everything(&db.pool).await?, written, "{verb:?}");
        assert_eq!(lifecycle_of(&db.pool, n).await?, "deleting", "{verb:?}");
    }
    Ok(())
}

/// A forward verb that starts while a mark of the sandbox is open waits for
/// it. When the mark commits, the verb is refused with the answer that
/// names the sandbox and writes nothing. When the mark is rolled back, the
/// verb is done.
#[tokio::test]
async fn a_forward_verb_waits_for_a_mark_that_is_open_and_then_reads_it() -> TestResult {
    let db = test_db().await?;
    let mut n = 0;
    for verb in FORWARD {
        for commit in [true, false] {
            n += 1;
            let case = format!("{verb:?}, the mark commits: {commit}");
            ready_for(&db.pool, n, verb).await?;
            let before = everything(&db.pool).await?;

            let mut mark = open_mark(&db.pool, n, "deleting").await?;
            let call = tokio::spawn(go_committed(db.pool.clone(), verb, n));
            let seen = wait_until_blocked(&mut *mark, || call.is_finished()).await;
            // The mark ends before any assert, so a failure leaves no blocked task.
            if commit {
                mark.commit().await?;
            } else {
                mark.rollback().await?;
            }
            let went = call.await?.map_err(|error| error.to_string());

            assert_eq!(seen, Ok(()), "{case}: the verb did not wait for the mark");
            let after = everything(&db.pool).await?;
            if commit {
                assert_eq!(went, Ok(Went::SandboxGone), "{case}");
                assert_eq!(after, before, "{case}");
            } else {
                assert_eq!(went, Ok(Went::Done), "{case}");
                assert_ne!(after, before, "{case}");
            }
        }
    }
    Ok(())
}

/// A mount does not go on after the mark of its sandbox has committed. The
/// six steps, for each verb that follows the reserve:
///
/// 1. The reserve runs: it reads the sandbox as started and binds the
///    volume, not committed.
/// 2. The reserve commits: the volume is bound and `attaching`.
/// 3. The mark takes its lock on the sandbox row and writes `deleting`, not
///    committed.
/// 4. The next verb of the mount starts: it waits for the mark.
/// 5. The mark commits.
/// 6. The verb is refused with the answer that names the sandbox, and
///    nothing is written.
#[tokio::test]
async fn a_mount_does_not_go_on_after_the_mark_of_its_sandbox_has_committed() -> TestResult {
    let db = test_db().await?;
    // (the verb of step 4, the steps of the mount that committed before the mark)
    let later: [(Forward, &[Ask]); 3] = [
        (Forward::Node, &[]),
        (Forward::Formatted, &[Ask::Node]),
        (Forward::Confirm, &[Ask::Node, Ask::Formatted]),
    ];
    for (n, (verb, earlier)) in (1..).zip(later) {
        insert(&db.pool, id(n)).await?;
        let free = bind(BindState::Available, None, None, None);
        let bound = bind(
            BindState::Attaching,
            Some(sandbox(n)),
            Some(operation(n)),
            None,
        );

        // 1. and 2.
        let mut reserve = begin(&db.pool).await?;
        assert_eq!(go(&mut reserve, Forward::Reserve, n).await?, Went::Done);
        assert_eq!(bind_of(&mut reserve, id(n)).await?, bound, "{verb:?}");
        assert_eq!(bind_of(&db.pool, id(n)).await?, free, "{verb:?}");
        reserve.commit().await?;
        assert_eq!(bind_of(&db.pool, id(n)).await?, bound, "{verb:?}");
        let mut tx = begin(&db.pool).await?;
        for step in earlier {
            let answer = ask(&mut tx, *step, id(n), operation(n)).await?;
            assert_eq!(answer, Transition::Done, "{step:?} before {verb:?}");
        }
        tx.commit().await?;

        // 3.
        let mut mark = open_mark(&db.pool, n, "deleting").await?;
        assert_eq!(lifecycle_of(&db.pool, n).await?, "started", "{verb:?}");
        let before = everything(&db.pool).await?;
        // 4.
        let call = tokio::spawn(go_committed(db.pool.clone(), verb, n));
        let seen = wait_until_blocked(&mut *mark, || call.is_finished()).await;
        // 5.
        mark.commit().await?;
        // 6.
        let went = call.await?.map_err(|error| error.to_string());
        assert_eq!(seen, Ok(()), "{verb:?} did not wait for the mark");
        assert_eq!(went, Ok(Went::SandboxGone), "{verb:?}");
        assert_eq!(everything(&db.pool).await?, before, "{verb:?}");
        assert_eq!(lifecycle_of(&db.pool, n).await?, "deleting", "{verb:?}");
    }
    Ok(())
}

/// A verb that ends a mount or frees a volume.
#[derive(Clone, Copy, Debug)]
enum End {
    Cancel,
    Fail,
    /// The release after a cleanup.
    Release,
    /// The release with the sandbox, by the operation of case `50 + n`.
    ReleaseWithSandbox,
    /// The end of an abandoned attach.
    Abandoned,
}

/// What a verb that ends a mount answered.
#[derive(Debug, PartialEq, Eq)]
enum Ended {
    Step(Transition),
    Attach(AbandonedAttach),
}

const ENDED: Ended = Ended::Step(Transition::Done);

/// Call `verb` for volume `n` and the operation of case `n`.
async fn end(tx: &mut Tx<'_>, verb: End, n: u128) -> Result<Ended, DbError> {
    let (org, volume, by) = (seed_org(), id(n), operation(n));
    Ok(match verb {
        End::Cancel => Ended::Step(try_ask(tx, Ask::Cancel, org, volume, by).await?),
        End::Fail => Ended::Step(try_ask(tx, Ask::Fail, org, volume, by).await?),
        End::Release => Ended::Step(release_volume(tx, org, volume, by, NodeFile::NoneLeft).await?),
        End::ReleaseWithSandbox => {
            let (removal, left) = (operation(50 + n), NodeFile::MayBeLeft);
            let answer = release_volume_of_removed_sandbox(tx, org, volume, removal, left);
            Ended::Step(answer.await?)
        }
        End::Abandoned => Ended::Attach(end_abandoned_attach(tx, org, volume, by).await?),
    })
}

/// Call `verb` for volume `n` in a transaction of its own and commit it.
async fn end_in_its_own(pool: PgPool, verb: End, n: u128) -> Result<Ended, DbError> {
    let mut tx = begin(&pool).await?;
    let ended = end(&mut tx, verb, n).await?;
    tx.commit().await?;
    Ok(ended)
}

/// An ending verb and a forward verb that are both open on one volume.
struct Pair {
    end: End,
    /// The steps of the mount before the two.
    earlier: &'static [Ask],
    forward: Forward,
    /// What each answers when it runs first.
    first: (Ended, Went),
    /// What each answers when it runs after the other has committed.
    second: (Ended, Went),
}

fn pairs() -> [Pair; 5] {
    let refused = |refusal| Ended::Step(Transition::Refused(refusal));
    let in_state = |state| other(Transition::Refused(Refusal::State(state)));
    let other_operation = || other(Transition::Refused(Refusal::OtherOperation));
    [
        Pair {
            end: End::Cancel,
            earlier: &[],
            forward: Forward::Node,
            first: (ENDED, Went::Done),
            second: (refused(Refusal::NodeAsked), in_state(BindState::Available)),
        },
        Pair {
            end: End::Fail,
            earlier: &[Ask::Node],
            forward: Forward::Formatted,
            first: (ENDED, Went::Done),
            second: (ENDED, in_state(BindState::FailedBound)),
        },
        Pair {
            end: End::Release,
            earlier: &[Ask::Node, Ask::Fail],
            forward: Forward::Pass,
            first: (ENDED, Went::Done),
            second: (
                refused(Refusal::OtherOperation),
                other(Begin::OtherOperation),
            ),
        },
        // The removal has begun, so the mount's own operation is not the
        // latest: the confirmation is refused, and it holds its locks all
        // the same.
        Pair {
            end: End::ReleaseWithSandbox,
            earlier: &[Ask::Node, Ask::Formatted, Ask::Confirm],
            forward: Forward::Confirm,
            first: (ENDED, other_operation()),
            second: (ENDED, other_operation()),
        },
        Pair {
            end: End::Abandoned,
            earlier: &[Ask::Node],
            forward: Forward::Formatted,
            first: (Ended::Attach(AbandonedAttach::Failed), Went::Done),
            second: (
                Ended::Attach(AbandonedAttach::Failed),
                in_state(BindState::FailedBound),
            ),
        },
    ]
}

/// Insert volume `n` and take it to where the two verbs of `pair` are open.
async fn ready_for_pair(pool: &PgPool, n: u128, pair: &Pair) -> TestResult {
    volume_after(pool, n, pair.earlier).await?;
    match pair.end {
        End::ReleaseWithSandbox => {
            let removal = operation_on(n, OperationKind::SandboxRemoval, 50 + n);
            let mut tx = begin(pool).await?;
            let begun = begin_volume_operation(&mut tx, &removal).await?;
            tx.commit().await?;
            assert!(matches!(begun, Begin::Begun { .. }), "{begun:?}");
        }
        End::Abandoned => operation_in(pool, n, SEED_ORG_ID, "failed").await?,
        End::Cancel | End::Fail | End::Release => {}
    }
    Ok(())
}

/// A forward verb and a verb that ends a mount, started against each other
/// on one volume, both end, one after the other: the second waits for the
/// first and then answers from what the first committed. Each pair runs in
/// both orders. The forward verb holds the sandbox row and then the volume
/// row; the ending verb holds the volume row only.
#[tokio::test]
async fn a_forward_verb_and_a_verb_that_ends_a_mount_end_one_after_the_other() -> TestResult {
    let db = test_db().await?;
    let mut n = 0;
    for pair in pairs() {
        let case = format!("{:?} and {:?}", pair.forward, pair.end);
        let (end_verb, forward) = (pair.end, pair.forward);

        // The forward verb is open, and the ending verb starts.
        n += 1;
        ready_for_pair(&db.pool, n, &pair).await?;
        let mut tx = begin(&db.pool).await?;
        let went = go(&mut tx, forward, n).await?;
        let ending = tokio::spawn(end_in_its_own(db.pool.clone(), end_verb, n));
        let seen = wait_until_blocked(&mut tx, || ending.is_finished()).await;
        tx.commit().await?;
        let ended = ending.await?.map_err(|error| error.to_string());
        assert_eq!(seen, Ok(()), "{case}: the ending verb did not wait");
        assert_eq!(went, pair.first.1, "{case}");
        assert_eq!(ended.as_ref(), Ok(&pair.second.0), "{case}");

        // The ending verb is open, and the forward verb starts.
        n += 1;
        ready_for_pair(&db.pool, n, &pair).await?;
        let mut tx = begin(&db.pool).await?;
        let ended = end(&mut tx, end_verb, n).await?;
        let call = tokio::spawn(go_committed(db.pool.clone(), forward, n));
        let seen = wait_until_blocked(&mut tx, || call.is_finished()).await;
        tx.commit().await?;
        let went = call.await?.map_err(|error| error.to_string());
        assert_eq!(seen, Ok(()), "{case}: the forward verb did not wait");
        assert_eq!(ended, pair.first.0, "{case}");
        assert_eq!(went.as_ref(), Ok(&pair.second.1), "{case}");
    }
    Ok(())
}

/// A forward verb locks the sandbox row before the volume row. Another
/// session holds the volume row, so the verb waits for it; while it waits,
/// the sandbox row is locked: the holder asks for it and skips it.
#[tokio::test]
async fn a_forward_verb_locks_the_sandbox_row_before_the_volume_row() -> TestResult {
    let db = test_db().await?;
    for (n, verb) in (1..).zip(FORWARD) {
        ready_for(&db.pool, n, verb).await?;
        let mut holder = db.pool.begin().await?;
        sqlx::query(sql!("SELECT 1 FROM volumes WHERE id = $1 FOR UPDATE"))
            .bind(id(n))
            .execute(&mut *holder)
            .await?;
        let call = tokio::spawn(go_committed(db.pool.clone(), verb, n));
        let seen = wait_until_blocked(&mut *holder, || call.is_finished()).await;
        let free: Vec<i32> = sqlx::query_scalar(sql!(
            "SELECT 1 FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE SKIP LOCKED"
        ))
        .bind(sandbox(n))
        .fetch_all(&mut *holder)
        .await?;
        holder.rollback().await?;
        let went = call.await?.map_err(|error| error.to_string());

        assert_eq!(seen, Ok(()), "{verb:?} did not wait for the volume row");
        assert!(free.is_empty(), "{verb:?} did not hold the sandbox row");
        assert_eq!(went, Ok(Went::Done), "{verb:?}");
    }
    Ok(())
}

/// A verb that ends a mount or frees a volume, and the start of the removal
/// of the sandbox, hold no row of the sandbox: each is done while a mark of
/// the sandbox is open. Each runs with a lock timeout, so a wait would be an
/// error here.
#[tokio::test]
async fn a_verb_that_ends_a_mount_does_not_wait_for_a_mark_that_is_open() -> TestResult {
    let db = test_db().await?;
    for (n, pair) in (1..).zip(pairs()) {
        ready_for_pair(&db.pool, n, &pair).await?;
        let mark = open_mark(&db.pool, n, "deleting").await?;
        let mut tx = begin(&db.pool).await?;
        tx.set_local_lock_timeout(Duration::from_millis(500))
            .await?;
        let ended = end(&mut tx, pair.end, n).await?;
        tx.commit().await?;
        mark.rollback().await?;
        assert_eq!(ended, pair.first.0, "{:?}", pair.end);
    }

    volume_after(&db.pool, 9, &[Ask::Node]).await?;
    let mark = open_mark(&db.pool, 9, "deleting").await?;
    let mut tx = begin(&db.pool).await?;
    tx.set_local_lock_timeout(Duration::from_millis(500))
        .await?;
    let removal = operation_on(9, OperationKind::SandboxRemoval, 59);
    let begun = begin_volume_operation(&mut tx, &removal).await?;
    tx.commit().await?;
    mark.commit().await?;
    assert_eq!(begun, Begin::Begun { command_counter: 2 });
    Ok(())
}

/// Two verbs of a mount for one sandbox, each for a volume of its own, are
/// open at the same time and both commit: the reserve, the mark that a node
/// is asked, the fact that the file system is made and the confirmation.
/// Each runs with a lock timeout, so a wait would be an error here.
#[tokio::test]
async fn two_verbs_of_a_mount_for_one_sandbox_are_open_at_the_same_time() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    insert(&db.pool, id(2)).await?;
    // (the verb for volume 1, the verb for volume 2), both in the sandbox of
    // case 1.
    let rounds = [
        (Ask::Node, None),
        (Ask::Formatted, Some(Ask::Node)),
        (Ask::Confirm, Some(Ask::Formatted)),
    ];
    for (first, second) in rounds {
        let case = format!("{first:?} and {second:?}");
        let mut one = begin(&db.pool).await?;
        one.set_local_lock_timeout(Duration::from_millis(500))
            .await?;
        let mut two = begin(&db.pool).await?;
        two.set_local_lock_timeout(Duration::from_millis(500))
            .await?;

        let went = ask(&mut one, first, id(1), operation(1)).await?;
        assert_eq!(went, Transition::Done, "{case}");
        if let Some(second) = second {
            let went = ask(&mut two, second, id(2), operation(2)).await?;
            assert_eq!(went, Transition::Done, "{case}");
        } else {
            let reserved = reservation(id(2), sandbox(1), operation(2), &[MODELS]);
            let went = reserve_volume(&mut two, &reserved).await?;
            assert!(matches!(went, Reserve::Reserved { .. }), "{went:?}");
        }
        two.commit().await?;
        one.commit().await?;
    }
    assert_eq!(
        bind_of(&db.pool, id(1)).await?,
        bind(
            BindState::Attached,
            Some(sandbox(1)),
            Some(operation(1)),
            None
        )
    );
    let mut tx = begin(&db.pool).await?;
    let confirmed = ask(&mut tx, Ask::Confirm, id(2), operation(2)).await?;
    tx.commit().await?;
    assert_eq!(confirmed, Transition::Done);
    Ok(())
}

/// A cleanup pass and a verb of a mount for one sandbox, each for a volume
/// of its own, run one after the other, in both orders: the one that starts
/// second waits for the commit of the first and is then done.
#[tokio::test]
async fn a_cleanup_pass_and_a_mount_of_one_sandbox_run_one_after_the_other() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Node, Ask::Fail]).await?;
    second_volume(&db.pool, 2, 1, &[]).await?;

    // The pass is open, and the mark that a node is asked starts.
    let mut pass = begin(&db.pool).await?;
    let begun = go(&mut pass, Forward::Pass, 1).await?;
    let call = tokio::spawn(go_committed(db.pool.clone(), Forward::Node, 2));
    let seen = wait_until_blocked(&mut pass, || call.is_finished()).await;
    pass.commit().await?;
    let went = call.await?.map_err(|error| error.to_string());
    assert_eq!(begun, Went::Done);
    assert_eq!(seen, Ok(()), "the mount did not wait for the pass");
    assert_eq!(went, Ok(Went::Done));

    // The next step of the mount is open, and the next pass starts.
    let mut tx = begin(&db.pool).await?;
    let went = go(&mut tx, Forward::Formatted, 2).await?;
    let pool = db.pool.clone();
    let next_pass = tokio::spawn(async move {
        let mut tx = begin(&pool).await?;
        let next = VolumeOperation {
            expected_operation_id: operation(51),
            ..operation_on(1, OperationKind::CleanupPass, 52)
        };
        let begun = begin_volume_operation(&mut tx, &next).await?;
        tx.commit().await?;
        Ok::<_, DbError>(begun)
    });
    let seen = wait_until_blocked(&mut tx, || next_pass.is_finished()).await;
    tx.commit().await?;
    let begun = next_pass.await?.map_err(|error| error.to_string());
    assert_eq!(went, Went::Done);
    assert_eq!(seen, Ok(()), "the pass did not wait for the mount");
    assert_eq!(begun, Ok(Begin::Begun { command_counter: 3 }));
    Ok(())
}

/// A forward verb that waits for a mark longer than the lock timeout of its
/// transaction fails with the contention error of the pool, and nothing is
/// written. The test sets the timeout in the transaction of the verb.
#[tokio::test]
async fn a_forward_verb_that_waits_past_the_lock_timeout_fails_with_the_contention_error()
-> TestResult {
    let db = test_db().await?;
    for (n, verb) in (1..).zip(FORWARD) {
        ready_for(&db.pool, n, verb).await?;
        let before = everything(&db.pool).await?;
        let mark = open_mark(&db.pool, n, "deleting").await?;

        let mut tx = begin(&db.pool).await?;
        tx.set_local_lock_timeout(Duration::from_millis(200))
            .await?;
        let waited = go(&mut tx, verb, n).await;
        tx.rollback().await?;
        mark.rollback().await?;

        let error = waited.expect_err("a forward verb did not wait for the mark");
        assert!(error.is_lock_contention(), "{verb:?}: {error}");
        assert_eq!(error.kind(), DbErrorKind::LockNotAvailable, "{verb:?}");
        assert_eq!(error.sqlstate(), Some("55P03"), "{verb:?}");
        assert_eq!(everything(&db.pool).await?, before, "{verb:?}");
    }
    Ok(())
}

/// A forward verb in a transaction that is not `READ COMMITTED` is refused
/// with the answer that names the level. Nothing is written, and neither
/// the sandbox row nor the volume row is locked: another session locks both
/// at once. The same call in a `READ COMMITTED` transaction is done.
#[tokio::test]
async fn a_forward_verb_is_refused_in_a_transaction_that_is_not_read_committed() -> TestResult {
    let db = test_db().await?;
    let levels = [
        sql!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        sql!("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
    ];
    let mut n = 0;
    for level in levels {
        for verb in FORWARD {
            n += 1;
            let case = format!("{verb:?} after {level}");
            ready_for(&db.pool, n, verb).await?;
            let before = everything(&db.pool).await?;

            let mut tx = begin(&db.pool).await?;
            sqlx::query(level).execute((&mut tx).into_sqlx()).await?;
            let went = go(&mut tx, verb, n).await?;
            assert_eq!(went, Went::NotReadCommitted, "{case}");
            assert_eq!(everything(&mut tx).await?, before, "{case}");
            let free: Vec<i32> = sqlx::query_scalar(sql!(
                "SELECT 1 FROM (SELECT s.id FROM sandboxes s WHERE s.id = $1 FOR UPDATE NOWAIT) s
                  UNION ALL
                 SELECT 2 FROM (SELECT v.id FROM volumes v WHERE v.id = $2 FOR UPDATE NOWAIT) v"
            ))
            .bind(sandbox(n))
            .bind(id(n))
            .fetch_all(&db.pool)
            .await?;
            assert_eq!(free, [1, 2], "{case}");
            tx.commit().await?;
            assert_eq!(everything(&db.pool).await?, before, "{case}");

            let mut tx = begin(&db.pool).await?;
            let went = go(&mut tx, verb, n).await?;
            tx.commit().await?;
            assert_eq!(went, Went::Done, "{case}");
        }
    }
    Ok(())
}

/// A forward verb reads the sandbox of its volume before it locks the
/// volume. When the volume is bound to another sandbox under the same
/// operation once the verb holds both rows, the verb fails and writes
/// nothing: the row that it holds is not the row of the sandbox that the
/// volume is in. The mark that a node is asked stands for the steps of a
/// mount; the start of a cleanup pass has its own case.
///
/// The holder writes the sandbox row of case 1 without a change, so the
/// verb waits for it. Then the holder frees the volume, reserves it for the
/// sandbox of case 2 by the same operation, takes it to the state in which
/// the verb is open, and commits.
#[tokio::test]
async fn a_forward_verb_fails_when_its_volume_went_to_another_sandbox_while_it_waited() -> TestResult
{
    for verb in [Forward::Node, Forward::Pass] {
        let db = test_db().await?;
        ready_for(&db.pool, 1, verb).await?;

        let mut holder = begin(&db.pool).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = lifecycle WHERE id = $1"
        ))
        .bind(sandbox(1))
        .execute((&mut holder).into_sqlx())
        .await?;
        let call = tokio::spawn(go_committed(db.pool.clone(), verb, 1));
        let seen = wait_until_blocked(&mut holder, || call.is_finished()).await;
        let (freed, again): (Transition, &[Ask]) = if matches!(verb, Forward::Pass) {
            let none_left = NodeFile::NoneLeft;
            let freed =
                release_volume(&mut holder, seed_org(), id(1), operation(1), none_left).await?;
            (freed, &[Ask::Node, Ask::Fail])
        } else {
            let freed = ask(&mut holder, Ask::Cancel, id(1), operation(1)).await?;
            (freed, &[])
        };
        let moved = reservation(id(1), sandbox(2), operation(1), &[DATA]);
        let moved = reserve_volume(&mut holder, &moved).await?;
        for step in again {
            let answer = ask(&mut holder, *step, id(1), operation(1)).await?;
            assert_eq!(answer, Transition::Done, "{verb:?}: {step:?}");
        }
        let before = everything(&mut holder).await?;
        holder.commit().await?;
        let went = call.await?.map_err(|error| error.to_string());

        assert_eq!(seen, Ok(()), "{verb:?} did not wait for the holder");
        assert_eq!(freed, Transition::Done, "{verb:?}");
        assert!(
            matches!(moved, Reserve::Reserved { .. }),
            "{verb:?}: {moved:?}"
        );
        let error = went.expect_err("a verb went forward for a volume in another sandbox");
        assert!(error.contains("another sandbox"), "{verb:?}: {error}");
        assert_eq!(everything(&db.pool).await?, before, "{verb:?}");
        let (state, reason) = if matches!(verb, Forward::Pass) {
            (BindState::FailedBound, Some(BindFailureReason::MountFailed))
        } else {
            (BindState::Attaching, None)
        };
        assert_eq!(
            bind_of(&db.pool, id(1)).await?,
            bind(state, Some(sandbox(2)), Some(operation(1)), reason),
            "{verb:?}"
        );
    }
    Ok(())
}
