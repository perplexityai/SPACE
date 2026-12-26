//! Suspend's auto-pause against an operation that moves the node-local SQLite
//! `sandboxes.state` row between suspend's `started` read and its writes.
//!
//! The auto-pause holds the cleanup fence and the wake and artifact locks, so
//! only a writer that takes none of them can move the row. Warm-snapshot
//! Start takes none, but restages only a `created` or `stopped` row as
//! `suspended`, so no production writer is known to reach these writes; the
//! test moves the row itself. Each auto-pause write applies only over the
//! state the auto-pause left: any other row belongs to the operation that
//! moved it.
//!
//! [`GUEST_PREPARATION`] replaces guest preparation, which would dial the
//! host's spaced-host socket. node-manager is a test-served fake.

use pplx_space_sbx_mgr_client::proto::StopRequest;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::pause_resume::{GUEST_PREPARATION, GuestPreparation};
use super::*;
use crate::db::test_fixtures::state_write_fixtures::{
    Snapshot, assert_unchanged, force_state, snapshot,
};
use crate::guest_filesystem_flush::GuestFlushError;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::node_manager_transport::{
    ConnectError, NodeManagerConnector, NodeManagerGrpcClient, NodeManagerTransport,
};
use crate::service::SandboxManagerServiceOptions;
use crate::service::activation_support::internal_request;
use pplx_space_execution_spec::EmptyDiskSlots;
use pplx_space_node_mgr_client::proto::{PauseSandboxRequest, PauseSandboxResponse};
use pplx_space_sbx_mgr_client::proto::SuspendSnapshotFormat;

const WAIT: Duration = Duration::from_secs(30);

/// Rejects the `suspending` write that begins the suspend, so no case reaches
/// snapshot work: the completion control stops there once it has written
/// `paused`, and any other case that got that far fails on it.
const TRIPWIRE: &str = "suspend reached begin_suspend";

/// The auto-pause write a case interleaves with.
#[derive(Clone, Copy, Debug)]
enum Exit {
    /// The row moves while suspend connects to node-manager, between its
    /// `started` read and its `pausing` write. Guest preparation fails.
    Begin,
    /// The row moves during guest preparation, which then fails: the
    /// rollback writes `started`.
    Rollback,
    /// The row moves during guest preparation, which succeeds. node-manager
    /// confirms the pause, and the completion writes `paused`.
    Complete,
}

/// A node-manager transport whose `connect` holds until the test releases it.
/// Suspend's auto-pause connects after it reads the row as `started` and
/// before it writes `pausing`, so a write the test makes while `connect` holds
/// lands in that gap.
struct GatedConnect {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    client: NodeManagerGrpcClient,
}

#[async_trait::async_trait]
impl NodeManagerTransport for GatedConnect {
    async fn connect(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        self.entered.notify_one();
        let _permit = self.release.acquire().await.unwrap();
        Ok(self.client.clone())
    }

    async fn connect_once(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        self.connect().await
    }

    fn lazy(&self) -> NodeManagerGrpcClient {
        self.client.clone()
    }
}

/// What Suspend answers, and the row it leaves.
#[derive(Debug, Eq, PartialEq)]
enum Expected {
    /// `Internal` for the failed guest preparation, with the row rolled back
    /// to `started`.
    RolledBack,
    /// `Internal` for the failed guest preparation, with every row as the
    /// interleaving left it: the rollback was refused.
    PreparationFailed,
    /// The row `paused`, and `Internal` from the tripwire on the next write.
    Paused,
    /// `Aborted` with this message, with every row as the interleaving left
    /// it.
    Rejected(String),
}

/// The generic guard that refuses a `pausing`, `started` or `paused` write
/// over `found`, as the generic guards' message names it, or `None` when
/// only the from-set refuses. Written out per status for a row with no cleanup
/// intent or episode, not derived from the writer.
fn guard_refusal(found: SandboxStatus) -> Option<&'static str> {
    match found.unowned() {
        Some(SandboxState::Stopping | SandboxState::Deleting) | None => {
            Some("superseded_by_cleanup_episode")
        }
        Some(SandboxState::Quarantined) => Some("blocked_by_quarantine"),
        Some(
            SandboxState::Creating
            | SandboxState::Created
            | SandboxState::Starting
            | SandboxState::Started
            | SandboxState::Stopped
            | SandboxState::Pausing
            | SandboxState::Paused
            | SandboxState::Resuming
            | SandboxState::Checkpointing
            | SandboxState::Suspending
            | SandboxState::Suspended
            | SandboxState::Restoring
            | SandboxState::Failed,
        ) => None,
    }
}

fn rejected(context: &str, found: SandboxStatus) -> Expected {
    Expected::Rejected(match guard_refusal(found) {
        Some(outcome) => format!("{context}: sandbox state write was not applied: {outcome}"),
        None => format!("{context}: sandbox state write was superseded: sandbox is {found}"),
    })
}

/// Suspend's answer when the exit's write finds the row in `found`. Only the
/// state the auto-pause expects there is written: `started` at the begin, and
/// its own `pausing` after it.
fn expected(exit: Exit, found: SandboxStatus) -> Expected {
    match exit {
        Exit::Begin if found.is_unowned(SandboxState::Started) => Expected::RolledBack,
        Exit::Begin => rejected("begin checkpoint pause", found),
        Exit::Rollback if found.is_unowned(SandboxState::Pausing) => Expected::RolledBack,
        Exit::Rollback => Expected::PreparationFailed,
        Exit::Complete if found.is_unowned(SandboxState::Pausing) => Expected::Paused,
        Exit::Complete => rejected("complete checkpoint pause", found),
    }
}

/// Move the row to `state` with no other column changed, and install the
/// tripwire. The state the auto-pause left at the exit is left as it is.
fn interleave(
    conn: &crate::db::Connection,
    id: &str,
    exit: Exit,
    state: SandboxStatus,
) -> Snapshot {
    let left = match exit {
        Exit::Begin => SandboxState::Started,
        Exit::Rollback | Exit::Complete => SandboxState::Pausing,
    };
    if !state.is_unowned(left) {
        force_state(conn, id, state);
    }
    conn.execute_batch(&format!(
        "CREATE TEMP TRIGGER begin_suspend_tripwire
         BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'suspending'
         BEGIN SELECT RAISE(ABORT, '{TRIPWIRE}'); END"
    ))
    .unwrap();
    snapshot(conn)
}

/// Suspend a `started` sandbox, moving its row to `state` at the exit's
/// interleaving, and check the answer and the database.
async fn check_suspend(exit: Exit, state: SandboxStatus) {
    let case = format!("{exit:?}, {state:?}");
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    // An encrypted volume skips suspend's plaintext-COW probe of the host
    // cache directory.
    crate::service::reconcile::tests::insert_encrypted_test_sandbox(
        &conn,
        &id,
        SandboxState::Started,
    );
    let node_manager = FakeNodeManager::default()
        .unary("PauseSandbox", |_: PauseSandboxRequest| {
            Ok(PauseSandboxResponse {})
        })
        .serve();
    let gate = Arc::new(GatedConnect {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
        client: node_manager.connector().lazy(),
    });
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: NodeManagerConnector::new(gate.clone()),
            ..SandboxManagerServiceOptions::for_test_in(scratch.path())
        },
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let interleaved = Arc::new(Mutex::new(None::<Snapshot>));
    let prepare: GuestPreparation = {
        let (calls, interleaved) = (Arc::clone(&calls), Arc::clone(&interleaved));
        let db = service.db.clone();
        Arc::new(move |sandbox_id| {
            calls.fetch_add(1, Ordering::SeqCst);
            if !matches!(exit, Exit::Begin) {
                let db = db.lock().unwrap();
                *interleaved.lock().unwrap() = Some(interleave(&db, &sandbox_id, exit, state));
            }
            Box::pin(async move {
                match exit {
                    Exit::Begin | Exit::Rollback => Err(GuestFlushError::Guest(
                        Status::unavailable("test guest preparation failed"),
                    )),
                    Exit::Complete => Ok(()),
                }
            })
        })
    };

    let rpc_service = service.clone();
    let rpc_id = id.clone();
    let rpc = tokio::spawn(GUEST_PREPARATION.scope(prepare, async move {
        rpc_service
            .suspend(internal_request(SuspendRequest {
                sandbox_id: rpc_id,
                blocking: true,
                format: SuspendSnapshotFormat::Unspecified as i32,
            }))
            .await
    }));
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap_or_else(|_| panic!("{case}: suspend never connected to node-manager"));
    if let Exit::Begin = exit {
        let db = service.db.lock().unwrap();
        *interleaved.lock().unwrap() = Some(interleave(&db, &id, exit, state));
    }
    gate.release.add_permits(1);
    let result = tokio::time::timeout(WAIT, rpc)
        .await
        .unwrap_or_else(|_| panic!("{case}: Suspend waited longer than {WAIT:?}"))
        .unwrap();

    let interleaved = interleaved
        .lock()
        .unwrap()
        .take()
        .unwrap_or_else(|| panic!("{case}: the interleaving never ran"));
    let expected = expected(exit, state);
    let preparations = match (exit, &expected) {
        (Exit::Begin, Expected::Rejected(_)) => 0,
        _ => 1,
    };
    assert_eq!(
        calls.load(Ordering::SeqCst),
        preparations,
        "{case}: guest preparation calls"
    );
    let node_calls: &[&str] = match exit {
        Exit::Begin | Exit::Rollback => &[],
        Exit::Complete => &["PauseSandbox"],
    };
    assert_eq!(
        node_manager.calls(),
        node_calls,
        "{case}: node-manager calls"
    );
    {
        let db = service.db_conn().unwrap();
        let row = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
        let status = result.expect_err(&case);
        match expected {
            Expected::RolledBack => {
                assert_eq!(
                    row.state,
                    SandboxStatus::from(SandboxState::Started),
                    "{case}"
                );
                assert_eq!(status.code(), tonic::Code::Internal, "{case}: {status:?}");
                assert!(
                    status
                        .message()
                        .starts_with("guest snapshot preparation before suspend failed: "),
                    "{case}: {status:?}"
                );
            }
            Expected::PreparationFailed => {
                assert_unchanged(&case, &interleaved, &db);
                assert_eq!(status.code(), tonic::Code::Internal, "{case}: {status:?}");
                assert!(
                    status
                        .message()
                        .starts_with("guest snapshot preparation before suspend failed: "),
                    "{case}: {status:?}"
                );
            }
            Expected::Paused => {
                assert_eq!(
                    row.state,
                    SandboxStatus::from(SandboxState::Paused),
                    "{case}"
                );
                assert_eq!(status.code(), tonic::Code::Internal, "{case}: {status:?}");
                assert_eq!(status.message(), format!("db error: {TRIPWIRE}"), "{case}");
            }
            Expected::Rejected(message) => {
                assert_unchanged(&case, &interleaved, &db);
                assert_eq!(status.code(), tonic::Code::Aborted, "{case}: {status:?}");
                assert_eq!(status.message(), message, "{case}");
            }
        }
    }
    assert!(
        matches!(
            service.try_cleanup_fence(&id),
            crate::service::cleanup_support::CleanupLockTryResult::Acquired(_)
        ),
        "{case}: suspend releases the cleanup fence"
    );
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(WAIT, service.task_tracker.wait())
        .await
        .unwrap_or_else(|_| panic!("{case}: service tasks outlived shutdown"));
}

/// Every state the row can be in at each auto-pause write. Only the state
/// the auto-pause expects there is written: `started` at the begin and
/// `pausing` at the rollback and the completion are the accepting controls.
#[rstest::rstest]
#[tokio::test]
async fn suspend_auto_pause_writes_only_over_the_state_it_expects(
    #[values(Exit::Begin, Exit::Rollback, Exit::Complete)] exit: Exit,
) {
    for state in SandboxStatus::sweep() {
        check_suspend(exit, state).await;
    }
}

#[tokio::test]
async fn cancelled_suspend_keeps_preparation_owned_but_never_detaches_lock_waiters() {
    for blocking in [false, true] {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        crate::service::reconcile::tests::insert_encrypted_test_sandbox(
            &conn,
            &id,
            SandboxState::Started,
        );
        let node = FakeNodeManager::default().serve();
        let gate = Arc::new(GatedConnect {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            client: node.connector().lazy(),
        });
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: NodeManagerConnector::new(gate.clone()),
                ..SandboxManagerServiceOptions::for_test_in(scratch.path())
            },
        );
        let preparation_calls = Arc::new(AtomicUsize::new(0));
        let prepare: GuestPreparation = {
            let preparation_calls = Arc::clone(&preparation_calls);
            Arc::new(move |_| {
                preparation_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Err(GuestFlushError::Guest(Status::unavailable(
                        "synthetic preparation refusal",
                    )))
                })
            })
        };
        let call = || {
            let (service, id, prepare) = (service.clone(), id.clone(), prepare.clone());
            tokio::spawn(GUEST_PREPARATION.scope(prepare, async move {
                service
                    .suspend(internal_request(SuspendRequest {
                        sandbox_id: id,
                        blocking,
                        format: 0,
                    }))
                    .await
            }))
        };
        let initial_tasks = service.task_tracker.len();
        let waiting = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let request = call();
        tokio::task::yield_now().await;
        request.abort();
        let _ = request.await;
        drop(waiting);
        assert_eq!(
            service.task_tracker.len(),
            initial_tasks,
            "cancelled lock wait must not spawn work"
        );
        assert_eq!(preparation_calls.load(Ordering::SeqCst), 0);

        let request = call();
        tokio::time::timeout(WAIT, gate.entered.notified())
            .await
            .unwrap();
        request.abort();
        let _ = request.await;
        service
            .auto_lifecycle
            .wake_lock(&id)
            .try_lock_owned()
            .unwrap_err();
        assert!(
            service
                .write_gate
                .try_lock_for_read(&id, crate::service::write_gate::Reader::Test)
                .is_none()
        );
        gate.release.add_permits(1);
        // Preparation still completes its rollback after the response is gone.
        let _settled =
            tokio::time::timeout(WAIT, service.auto_lifecycle.wake_lock(&id).lock_owned())
                .await
                .unwrap();
        assert_eq!(
            preparation_calls.load(Ordering::SeqCst),
            1,
            "owned work must reach guest preparation before settling its rollback"
        );
        assert!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .state
                .is_unowned(SandboxState::Started)
        );
        assert!(
            node.calls().is_empty(),
            "preparation refusal must precede capture"
        );
    }
}

/// A suspend of the sandbox whose cache directory, under the test's own root,
/// holds `record` as its `metadata.json`, on a node whose setting is `setting`
/// empty disk slots. The `suspending` write is rejected, so a suspend that is
/// not refused before it stops there.
struct Suspend {
    service: SandboxManagerService,
    id: String,
    node: crate::node_manager_transport::fake::ServedNodeManager,
    scratch: tempfile::TempDir,
}

impl Suspend {
    fn new(state: SandboxState, setting: u8, record: Option<&[u8]>) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        crate::service::reconcile::tests::insert_encrypted_test_sandbox(&conn, &id, state);
        conn.execute_batch(&format!(
            "CREATE TEMP TRIGGER begin_suspend_tripwire
             BEFORE UPDATE OF state ON sandboxes WHEN NEW.state = 'suspending'
             BEGIN SELECT RAISE(ABORT, '{TRIPWIRE}'); END"
        ))
        .unwrap();
        let sandbox_dir = scratch.path().join("cache").join(&id);
        std::fs::create_dir_all(&sandbox_dir).unwrap();
        if let Some(record) = record {
            std::fs::write(sandbox_dir.join("metadata.json"), record).unwrap();
        }
        let node = FakeNodeManager::default()
            .unary("PauseSandbox", |_: PauseSandboxRequest| {
                Ok(PauseSandboxResponse {})
            })
            .unary(
                "CleanupSandbox",
                |_: pplx_space_node_mgr_client::proto::CleanupSandboxRequest| {
                    Ok(pplx_space_node_mgr_client::proto::CleanupSandboxResponse::default())
                },
            )
            .serve();
        let service = SandboxManagerService::new_with_config(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node.connector(),
                ..SandboxManagerServiceOptions::for_test_in(scratch.path())
            },
            crate::config::SandboxConfig {
                empty_disk_slots: EmptyDiskSlots::new(setting).unwrap(),
                ..Default::default()
            },
        );
        Self {
            service,
            id,
            node,
            scratch,
        }
    }

    async fn call(&self) -> Status {
        let prepare: GuestPreparation = Arc::new(|_| Box::pin(async { Ok(()) }));
        GUEST_PREPARATION
            .scope(
                prepare,
                self.service.suspend(internal_request(SuspendRequest {
                    sandbox_id: self.id.clone(),
                    blocking: true,
                    format: SuspendSnapshotFormat::Unspecified as i32,
                })),
            )
            .await
            .unwrap_err()
    }

    /// Every path under the cache root.
    fn files(&self) -> Vec<std::path::PathBuf> {
        let mut found = Vec::new();
        let mut pending = vec![self.scratch.path().join("cache")];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path.clone());
                }
                found.push(path);
            }
        }
        found.sort();
        found
    }
}

#[tokio::test]
async fn a_suspend_without_a_record_is_refused_before_the_pause() {
    let bound = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap()
    .into_iter()
    .find(|environment| environment.supports_memory_state())
    .unwrap()
    .definition()
    .execution_requirements()
    .unwrap();
    for state in [SandboxState::Started, SandboxState::Paused] {
        for (record, saved) in [(None, None), (Some(&b"{"[..]), None), (None, Some(&bound))] {
            let case = format!("{state:?}, {record:?}, bound {}", saved.is_some());
            let suspend = Suspend::new(state, 2, record);
            // No launch recorded the count of this VM.
            crate::db::forget_launched_empty_disk_slots(
                &suspend.service.db_conn().unwrap(),
                &suspend.id,
            )
            .unwrap();
            if let Some(saved) = saved {
                let db = suspend.service.db_conn().unwrap();
                crate::db::upsert_sandbox_execution_metadata(&db, &suspend.id, saved).unwrap();
            }
            let before = snapshot(&suspend.service.db_conn().unwrap());
            let files = suspend.files();

            let status = suspend.call().await;

            assert_eq!(
                status.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {status:?}"
            );
            assert!(
                status.message().starts_with(&format!(
                    "suspend refused: cannot read the recorded empty disk slots of sandbox {}: ",
                    suspend.id
                )),
                "{case}: {status:?}"
            );
            assert!(
                !status.message().contains(
                    pplx_space_rpc_contracts::node_drain_signals::SUSPEND_SANDBOX_FAILED_MARKER
                ),
                "{case}: {status:?}"
            );
            // What the refusal left done, and its way out. A stop and a start
            // write the record again only where it is missing and the start
            // can do without it.
            let restartable = record.is_none() && saved.is_none();
            let way_out = if restartable {
                "fewer slots than it has now, and with none where the setting is 0"
            } else {
                "copy out the data you need, or have an operator repair the record"
            };
            assert_eq!(
                status.message().contains("stop and start"),
                restartable,
                "{case}: {status:?}"
            );
            for said in [
                "; no snapshot was saved; ",
                way_out,
                "a guest update that was waiting, if any, was finished or cancelled",
            ] {
                assert!(status.message().contains(said), "{case}: {status:?}");
            }
            assert_unchanged(&case, &before, &suspend.service.db_conn().unwrap());
            assert_eq!(suspend.node.calls(), Vec::<String>::new(), "{case}");
            assert_eq!(suspend.files(), files, "{case}");
        }
    }
}

#[tokio::test]
async fn a_suspend_without_a_record_goes_on_where_the_node_gives_none() {
    for (setting, builder) in [(0, false), (2, true)] {
        let suspend = Suspend::new(SandboxState::Paused, setting, None);
        if builder {
            crate::db::update_user(
                &suspend.service.db_conn().unwrap(),
                &suspend.id,
                &pplx_space_accounts::BUILDER_SANDBOX_OWNER,
            )
            .unwrap();
        }

        let status = suspend.call().await;

        assert_eq!(
            status.message(),
            format!("db error: {TRIPWIRE}"),
            "setting {setting}"
        );
    }
}

/// The node drain reads the failed sandbox's answer to stop asking.
#[tokio::test]
async fn a_failed_sandbox_keeps_its_own_suspend_answer() {
    let suspend = Suspend::new(SandboxState::Failed, 2, None);

    let status = suspend.call().await;

    assert!(
        status
            .message()
            .contains(pplx_space_rpc_contracts::node_drain_signals::SUSPEND_SANDBOX_FAILED_MARKER),
        "{status:?}"
    );
}

/// The suspend at the end of a pod leaves the sandbox as it was, and its job
/// records why.
#[tokio::test]
async fn a_teardown_suspend_without_a_record_leaves_the_vm_and_records_why() {
    let suspend = Suspend::new(SandboxState::Started, 2, None);
    let sandbox_id: SandboxId = suspend.id.parse().unwrap();
    let generation = pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap();
    {
        let db = suspend.service.db_conn().unwrap();
        // No launch recorded the count of this VM.
        crate::db::forget_launched_empty_disk_slots(&db, &suspend.id).unwrap();
        crate::db::update_space_api_route_identity(
            &db,
            sandbox_id,
            &pplx_space_sandbox_model::SpaceApiRouteIdentity {
                execution_generation: Some(generation),
                ..Default::default()
            },
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
        )
        .unwrap();
        crate::db::begin_teardown_suspend_operation(&db, &suspend.id, generation).unwrap();
    }
    let files = suspend.files();

    let error = suspend
        .service
        .drive_teardown_suspend(sandbox_id, generation, SandboxEventTrigger::System)
        .await
        .unwrap_err();

    assert!(
        error.message().starts_with("suspend refused: "),
        "{error:?}"
    );
    assert_eq!(suspend.node.calls(), Vec::<String>::new());
    assert_eq!(suspend.files(), files);
    let db = suspend.service.db_conn().unwrap();
    let row = crate::db::get_sandbox(&db, &suspend.id).unwrap().unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Started));
    let job = crate::db::latest_teardown_suspend_operation(&db, &suspend.id)
        .unwrap()
        .unwrap();
    assert_eq!(
        job.status,
        crate::db::TeardownSuspendOperationStatus::Running
    );
    let recorded: String = db
        .query_row(
            "SELECT error FROM jobs WHERE job_id = ?1",
            [job.job_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded, error.message());
}

#[tokio::test]
async fn a_suspend_with_a_failed_look_and_setting_0_goes_on() {
    for record in [None, Some(&b"{"[..])] {
        let suspend = Suspend::new(SandboxState::Paused, 0, record);
        // A file where the jails' directory belongs fails every look into a jail.
        let jails = suspend.scratch.path().join("cache").join("jails");
        std::fs::write(&jails, b"").unwrap();
        let looked = std::fs::symlink_metadata(jails.join(&suspend.id)).unwrap_err();
        assert_ne!(looked.kind(), std::io::ErrorKind::NotFound);

        let status = suspend.call().await;

        assert_eq!(status.message(), format!("db error: {TRIPWIRE}"));
    }
}

/// A count over the limit, in the database or in the record, refuses a suspend
/// by name before node-manager is reached, and a stop still ends the sandbox.
#[tokio::test]
async fn a_count_over_the_limit_refuses_a_suspend_and_not_a_stop() {
    for (in_database, said) in [
        (true, "launch count in the database"),
        (false, "count that no node can have: 200"),
    ] {
        let record = (!in_database).then_some(&br#"{"empty_disk_slots":200}"#[..]);
        let suspend = Suspend::new(SandboxState::Paused, 2, record);
        std::fs::create_dir_all(suspend.scratch.path().join("cache/jails").join(&suspend.id))
            .unwrap();
        let count = if in_database { 200 } else { 0 };
        suspend
            .service
            .db_conn()
            .unwrap()
            .execute(
                &format!("UPDATE sandboxes SET launched_empty_disk_slots = {count}"),
                [],
            )
            .unwrap();

        let status = suspend.call().await;

        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
        for part in ["suspend refused", said, "no snapshot was saved"] {
            assert!(status.message().contains(part), "{status:?}");
        }
        assert_eq!(suspend.node.calls(), Vec::<String>::new(), "{said}");

        // A stop looks for a runtime to end.
        std::fs::create_dir_all(suspend.scratch.path().join(&suspend.id)).unwrap();
        std::os::unix::fs::symlink(
            suspend.scratch.path(),
            suspend.scratch.path().join(&suspend.id).join("fc.pid"),
        )
        .unwrap();
        suspend
            .service
            .stop(internal_request(StopRequest {
                sandbox_id: suspend.id.clone(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            }))
            .await
            .unwrap();
        assert_eq!(
            suspend.service.lookup_sandbox(&suspend.id).unwrap().state,
            SandboxStatus::from(SandboxState::Stopped),
            "{said}"
        );
    }
}
