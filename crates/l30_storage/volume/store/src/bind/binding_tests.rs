//! The read of how a volume is bound: its state, its latest operation, its
//! command counter, what the store holds of its file, and, for a volume in
//! use, its sandbox, its slot and its mounts.

use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_postgres_pool::{DbErrorKind, Executor};
use pplx_space_public_api::mounts::MountAccess;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::tests::{
    Ask, DATA, ask, backdate, begin, filesystem, id, insert, insert_for, insert_org_with_user,
    node, operation, owner, reservation, sandbox, seed_org, test_db, volume_after, volume_in,
};
use super::{
    Begin, BindFailureReason, BindState, BoundMount, BoundMounts, BoundState, BoundVolume,
    MountPath, NodeFile, OperationKind, Reserve, Transition, VolumeBinding, VolumeFile,
    VolumeOperation, begin_volume_operation, fail_volume_attach, release_volume, reserve_volume,
    volume_binding,
};
use crate::in_use_tests::insert_sandbox;

const HOUR: i64 = 60 * 60;

const LOGS: MountPath<'static> = MountPath {
    path: "/logs",
    subpath: Some("app/logs"),
    access: MountAccess::Read,
};

/// `mount` as the read returns it, reserved by the operation of case `n`.
fn read_of(mount: MountPath<'_>, n: u128) -> BoundMount {
    BoundMount {
        path: mount.path.to_owned(),
        subpath: mount.subpath.map(str::to_owned),
        access: mount.access,
        operation_id: operation(n),
    }
}

/// The file of a volume that never asked a node.
const NO_FILE: VolumeFile = VolumeFile {
    node_id: None,
    filesystem_uuid: None,
    formatted: false,
    owner: None,
};

/// The file of a volume whose mount asked the node of case 1.
fn file_on_node(formatted: bool) -> VolumeFile {
    VolumeFile {
        node_id: Some(node(1)),
        filesystem_uuid: Some(filesystem(1)),
        formatted,
        owner: Some(owner(1)),
    }
}

/// Free the failed volume `n` of the seed organization, committed.
async fn released(pool: &PgPool, n: u128, node_file: NodeFile) -> TestResult {
    let mut tx = begin(pool).await?;
    let answer = release_volume(&mut tx, seed_org(), id(n), operation(n), node_file).await?;
    tx.commit().await?;
    assert_eq!(answer, Transition::Done);
    Ok(())
}

/// A volume that was never reserved is available, has no latest operation,
/// counter 0 and no file. One that was reserved and is available again
/// still names its latest operation and has the counter that the
/// reservation raised. After a release it keeps its node, its UUID and that
/// the file system is made; after a release with the answer that no file
/// is left it keeps only the UUID.
#[tokio::test]
async fn volume_binding_reads_an_available_volume_with_what_the_store_keeps_of_it() -> TestResult {
    let db = test_db().await?;
    insert(&db.pool, id(1)).await?;
    volume_after(&db.pool, 2, &[Ask::Cancel]).await?;
    for n in [3, 4] {
        volume_after(&db.pool, n, &[Ask::Node, Ask::Formatted, Ask::Fail]).await?;
    }
    released(&db.pool, 3, NodeFile::MayBeLeft).await?;
    released(&db.pool, 4, NodeFile::NoneLeft).await?;

    let only_uuid = VolumeFile {
        node_id: None,
        filesystem_uuid: Some(filesystem(1)),
        formatted: false,
        owner: None,
    };
    for (n, latest_operation_id, command_counter, file) in [
        (1, None, 0, NO_FILE),
        (2, Some(operation(2)), 1, NO_FILE),
        (3, Some(operation(3)), 1, file_on_node(true)),
        (4, Some(operation(4)), 1, only_uuid),
    ] {
        let binding = volume_binding(&db.pool, seed_org(), id(n)).await?;
        assert_eq!(
            binding,
            Some(VolumeBinding::Available {
                latest_operation_id,
                command_counter,
                file,
            }),
            "volume {n}"
        );
        let binding = binding.expect("checked above");
        assert_eq!(binding.state(), BindState::Available, "volume {n}");
        assert_eq!(binding.command_counter(), command_counter, "volume {n}");
        assert_eq!(binding.file(), file, "volume {n}");
    }
    Ok(())
}

/// A volume in use is read with its state, its sandbox, its latest
/// operation, its slot, its counter and every mount, in the order of the
/// paths and not in the order of the reservation. The subpath and the
/// access of a mount come back as they were reserved. Before a node was
/// asked the read says so and names no node; after, it names the node and
/// the UUID, and whether the file system is made. A failed attach is read
/// with each reason.
#[tokio::test]
async fn volume_binding_reads_a_volume_in_use_with_its_sandbox_its_slot_and_its_mounts()
-> TestResult {
    let db = test_db().await?;
    let mut cases = vec![
        (BoundState::Attaching, BindState::Attaching),
        (BoundState::Attached, BindState::Attached),
    ];
    for reason in BindFailureReason::ALL {
        cases.push((BoundState::FailedBound(reason), BindState::FailedBound));
    }
    assert_eq!(cases.len(), 5);

    for (n, (state, word)) in (1..).zip(cases) {
        insert(&db.pool, id(n)).await?;
        let mut tx = begin(&db.pool).await?;
        let paths = [LOGS, DATA];
        let reserved = reservation(id(n), sandbox(n), operation(n), &paths);
        let answer = reserve_volume(&mut tx, &reserved).await?;
        assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
        let (node_asked, file) = match state {
            BoundState::Attaching => (false, NO_FILE),
            BoundState::Attached => {
                for step in [Ask::Node, Ask::Formatted, Ask::Confirm] {
                    let answer = ask(&mut tx, step, id(n), operation(n)).await?;
                    assert_eq!(answer, Transition::Done, "{step:?}");
                }
                (true, file_on_node(true))
            }
            BoundState::FailedBound(reason) => {
                let answer = ask(&mut tx, Ask::Node, id(n), operation(n)).await?;
                assert_eq!(answer, Transition::Done);
                let answer =
                    fail_volume_attach(&mut tx, seed_org(), id(n), operation(n), reason).await?;
                assert_eq!(answer, Transition::Done, "{reason:?}");
                (true, file_on_node(false))
            }
        };
        tx.commit().await?;

        let binding = volume_binding(&db.pool, seed_org(), id(n)).await?;
        let mounts = BoundMounts {
            first: read_of(DATA, n),
            rest: vec![read_of(LOGS, n)],
        };
        let paths: Vec<&str> = mounts.iter().map(|mount| mount.path.as_str()).collect();
        assert_eq!(paths, ["/data", "/logs"]);
        assert_eq!(
            binding,
            Some(VolumeBinding::Bound(BoundVolume {
                state,
                sandbox_id: sandbox(n),
                latest_operation_id: operation(n),
                device_slot: 0,
                command_counter: 1,
                node_asked,
                file,
                mounts,
            })),
            "{state:?}"
        );
        let binding = binding.expect("checked above");
        assert_eq!(binding.state(), word, "{state:?}");
        assert_eq!(binding.command_counter(), 1, "{state:?}");
        assert_eq!(binding.file(), file, "{state:?}");
    }
    Ok(())
}

/// Three volumes in one sandbox: the read of each returns its own slot and
/// its own mount and not those of the others.
#[tokio::test]
async fn volume_binding_reads_the_slot_and_the_mounts_of_its_own_volume() -> TestResult {
    let db = test_db().await?;
    let cases = [
        (1, DATA),
        (2, LOGS),
        (
            3,
            MountPath {
                path: "/cache",
                subpath: None,
                access: MountAccess::Write,
            },
        ),
    ];
    for (n, mount) in cases {
        insert(&db.pool, id(n)).await?;
        let mut tx = begin(&db.pool).await?;
        let paths = [mount];
        let reserved = reservation(id(n), sandbox(1), operation(n), &paths);
        let answer = reserve_volume(&mut tx, &reserved).await?;
        assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
        tx.commit().await?;
    }

    for ((n, mount), device_slot) in cases.into_iter().zip(0..) {
        assert_eq!(
            volume_binding(&db.pool, seed_org(), id(n)).await?,
            Some(VolumeBinding::Bound(BoundVolume {
                state: BoundState::Attaching,
                sandbox_id: sandbox(1),
                latest_operation_id: operation(n),
                device_slot,
                command_counter: 1,
                node_asked: false,
                file: NO_FILE,
                mounts: BoundMounts {
                    first: read_of(mount, n),
                    rest: Vec::new(),
                },
            })),
            "volume {n}"
        );
    }
    Ok(())
}

/// After a cleanup pass began as an operation of its own, the read returns
/// that operation as the latest and the counter that the pass raised: what
/// the command of the pass to the node carries. The mount still names the
/// operation that reserved it.
#[tokio::test]
async fn volume_binding_reads_the_operation_and_the_counter_of_a_cleanup_pass() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Node, Ask::Fail]).await?;
    let mut tx = begin(&db.pool).await?;
    let pass = VolumeOperation {
        org_id: seed_org(),
        volume_id: id(1),
        operation_id: operation(9),
        expected_operation_id: operation(1),
        kind: OperationKind::CleanupPass,
    };
    let answer = begin_volume_operation(&mut tx, &pass).await?;
    assert_eq!(answer, Begin::Begun { command_counter: 2 });

    // The pass has not committed: the read still returns what was there.
    let before = volume_binding(&db.pool, seed_org(), id(1)).await?;
    let before = before.expect("the volume is there");
    assert_eq!(before.command_counter(), 1);
    tx.commit().await?;

    assert_eq!(
        volume_binding(&db.pool, seed_org(), id(1)).await?,
        Some(VolumeBinding::Bound(BoundVolume {
            state: BoundState::FailedBound(BindFailureReason::MountFailed),
            sandbox_id: sandbox(1),
            latest_operation_id: operation(9),
            device_slot: 0,
            command_counter: 2,
            node_asked: true,
            file: file_on_node(false),
            mounts: BoundMounts {
                first: read_of(DATA, 1),
                rest: Vec::new(),
            },
        }))
    );
    Ok(())
}

/// A volume that was freed with its node kept and is reserved again names
/// the node of the earlier mount and that its file system is made, and
/// says that no node was asked for this mount yet. The counter went up
/// with the second reservation.
#[tokio::test]
async fn volume_binding_tells_the_node_of_an_earlier_mount_from_a_node_asked_for_this_one()
-> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[Ask::Node, Ask::Formatted, Ask::Fail]).await?;
    released(&db.pool, 1, NodeFile::MayBeLeft).await?;
    let mut tx = begin(&db.pool).await?;
    let paths = [DATA];
    let reserved = reservation(id(1), sandbox(2), operation(2), &paths);
    let answer = reserve_volume(&mut tx, &reserved).await?;
    assert!(matches!(answer, Reserve::Reserved { .. }), "{answer:?}");
    tx.commit().await?;

    assert_eq!(
        volume_binding(&db.pool, seed_org(), id(1)).await?,
        Some(VolumeBinding::Bound(BoundVolume {
            state: BoundState::Attaching,
            sandbox_id: sandbox(2),
            latest_operation_id: operation(2),
            device_slot: 0,
            command_counter: 2,
            node_asked: false,
            file: file_on_node(true),
            mounts: BoundMounts {
                first: read_of(DATA, 2),
                rest: Vec::new(),
            },
        }))
    );
    Ok(())
}

/// The read takes no lock: while a verb of another transaction holds the
/// row, the read does not wait and returns what is committed. The reader
/// gives a lock two seconds, so a read that waited would be an error.
#[tokio::test]
async fn volume_binding_does_not_wait_for_a_verb_that_holds_the_row() -> TestResult {
    let db = test_db().await?;
    volume_after(&db.pool, 1, &[]).await?;
    let mut holder = begin(&db.pool).await?;
    let answer = ask(&mut holder, Ask::Node, id(1), operation(1)).await?;
    assert_eq!(answer, Transition::Done);

    let mut reader = begin(&db.pool).await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '2s'"))
        .execute((&mut reader).into_sqlx())
        .await?;
    let binding = volume_binding(&mut reader, seed_org(), id(1)).await;
    // Both end before any assert, so a failure leaves no open transaction.
    reader.commit().await?;
    holder.commit().await?;
    let binding = binding?.expect("the volume is there");
    assert_eq!(binding.state(), BindState::Attaching);
    assert_eq!(binding.file(), NO_FILE);

    let binding = volume_binding(&db.pool, seed_org(), id(1)).await?;
    let binding = binding.expect("the volume is there");
    assert_eq!(binding.file(), file_on_node(false));
    Ok(())
}

/// The read finds no volume of another organization, no expired volume and
/// no unknown id. The organization of the volume reads it, an available
/// volume is read until it expires, and a volume in use is read at any age.
#[tokio::test]
async fn volume_binding_finds_no_volume_of_another_organization_and_no_expired_one() -> TestResult {
    let db = test_db().await?;
    insert_org_with_user(&db.pool, id(101), id(201)).await?;
    insert_for(&db.pool, id(1), id(101), id(201)).await?;
    insert(&db.pool, id(2)).await?;
    backdate(&db.pool, id(2), 0).await?;
    insert(&db.pool, id(4)).await?;
    backdate(&db.pool, id(4), -HOUR).await?;
    volume_in(
        &db.pool,
        id(5),
        BindState::Attached,
        sandbox(5),
        operation(5),
    )
    .await?;
    backdate(&db.pool, id(5), HOUR).await?;

    for volume in [id(1), id(2), id(3)] {
        assert_eq!(
            volume_binding(&db.pool, seed_org(), volume).await?,
            None,
            "volume {volume}"
        );
    }

    let never_reserved = Some(VolumeBinding::Available {
        latest_operation_id: None,
        command_counter: 0,
        file: NO_FILE,
    });
    let own = OrgId::from_uuid(id(101));
    assert_eq!(volume_binding(&db.pool, own, id(1)).await?, never_reserved);
    assert_eq!(
        volume_binding(&db.pool, seed_org(), id(4)).await?,
        never_reserved
    );
    let old_in_use = volume_binding(&db.pool, seed_org(), id(5)).await?;
    assert_eq!(
        old_in_use.map(|binding| binding.state()),
        Some(BindState::Attached)
    );
    Ok(())
}

/// Bring volume `n` into `state` with the verbs and check that it is read.
/// Then run `statement`, which changes one row of it, and check that the
/// read is now an error of kind `Decode`.
async fn assert_unreadable_after(
    pool: &PgPool,
    n: u128,
    state: BindState,
    statement: &'static str,
) -> TestResult {
    volume_in(pool, id(n), state, sandbox(n), operation(n)).await?;
    let binding = volume_binding(pool, seed_org(), id(n)).await?;
    assert_eq!(
        binding.map(|binding| binding.state()),
        Some(state),
        "{statement}"
    );

    let changed = sqlx::query(statement).bind(id(n)).execute(pool).await?;
    assert_eq!(changed.rows_affected(), 1, "{statement}");

    let error = volume_binding(pool, seed_org(), id(n))
        .await
        .expect_err(statement);
    assert_eq!(error.kind(), DbErrorKind::Decode, "{statement}: {error}");
    Ok(())
}

/// The schema accepts seven rows that no verb writes, and the read refuses
/// each: a volume in use with no mount row, one with no slot, one with a
/// slot that is not a slot number, one with no latest operation, a state
/// word that the store does not know, a mount with an access word that is
/// not one of the two, and a failed attach with a reason that is not one of
/// the three. A volume that the test does not change still reads.
#[tokio::test]
async fn volume_binding_is_a_decode_error_for_a_row_that_no_verb_writes() -> TestResult {
    let db = test_db().await?;
    volume_in(
        &db.pool,
        id(9),
        BindState::Attached,
        sandbox(9),
        operation(9),
    )
    .await?;

    let cases = [
        (
            BindState::Attached,
            sql!("DELETE FROM volume_mounts WHERE volume_id = $1"),
        ),
        (
            BindState::Attached,
            sql!("DELETE FROM volume_device_slots WHERE volume_id = $1"),
        ),
        (
            BindState::Attached,
            sql!("UPDATE volume_device_slots SET slot = 65536 WHERE volume_id = $1"),
        ),
        (
            BindState::Attached,
            sql!("UPDATE volumes SET latest_operation_id = NULL WHERE id = $1"),
        ),
        (
            BindState::Attached,
            sql!("UPDATE volumes SET bind_state = 'detaching' WHERE id = $1"),
        ),
        (
            BindState::Attached,
            sql!("UPDATE volume_mounts SET access = 'execute' WHERE volume_id = $1"),
        ),
        (
            BindState::FailedBound,
            sql!("UPDATE volumes SET failure_reason = 'no_reason' WHERE id = $1"),
        ),
    ];
    for (n, (state, statement)) in (1..).zip(cases) {
        assert_unreadable_after(&db.pool, n, state, statement).await?;
    }

    let untouched = volume_binding(&db.pool, seed_org(), id(9)).await?;
    assert_eq!(
        untouched.map(|binding| binding.state()),
        Some(BindState::Attached)
    );
    Ok(())
}

/// The read also refuses the rows that the schema refuses: a failure
/// reason on a volume whose attach did not fail, a failed attach with no
/// reason, and a sandbox on an available volume. The test drops the two
/// `CHECK`s of `volumes` that refuse them, in its own database.
#[tokio::test]
async fn volume_binding_is_a_decode_error_for_a_row_that_the_schema_refuses() -> TestResult {
    let db = test_db().await?;
    sqlx::query(sql!(
        "ALTER TABLE volumes
           DROP CONSTRAINT volumes_bound_sandbox_id_check,
           DROP CONSTRAINT volumes_failure_reason_check"
    ))
    .execute(&db.pool)
    .await?;

    let cases = [
        (
            BindState::Attached,
            sql!("UPDATE volumes SET failure_reason = 'mount_failed' WHERE id = $1"),
        ),
        (
            BindState::FailedBound,
            sql!("UPDATE volumes SET failure_reason = NULL WHERE id = $1"),
        ),
        (
            BindState::Available,
            sql!("UPDATE volumes SET bound_sandbox_id = id WHERE id = $1"),
        ),
    ];
    // The statement of the third case binds the volume to a sandbox that
    // has the id of the volume.
    insert_sandbox(&db.pool, id(3), SEED_ORG_ID, SEED_USER_ID).await?;
    for (n, (state, statement)) in (1..).zip(cases) {
        assert_unreadable_after(&db.pool, n, state, statement).await?;
    }
    Ok(())
}
