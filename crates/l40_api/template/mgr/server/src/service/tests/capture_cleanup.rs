use super::*;
use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_template_mgr_store::capture_sandboxes::pending_captures;
use pplx_space_template_mgr_store::database;
use sbx_proto::SandboxLifecycleState::{
    Checkpointing, Created, Creating, Deleting, Paused, Started, Stopping,
};
use sbx_proto::{SandboxCleanup, SandboxCleanupCompletion, SandboxCleanupState};

mod wire;

#[tokio::test]
async fn older_catalog_opens_a_pending_journal_but_downgrade_refuses_it() {
    use pplx_space_sqlite::{EmbeddedMigrators, migrate_embedded};
    use pplx_space_template_mgr_store::capture_sandboxes::{forget_capture, record_capture};
    use sqlx::migrate::Migrator;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("templates.db");
    database::migrate(&path).await.unwrap();
    let id = Uuid::now_v7().to_string();
    let hash = format!("sha256:{}", "a".repeat(64));
    record_capture(&database::open(&path).unwrap(), &id, "seed", &hash, false).unwrap();

    // Freeze the two catalogs at the last versions shipped before the journal.
    let through = |catalog: &Migrator, last| Migrator {
        migrations: catalog
            .iter()
            .filter(|m| m.version <= last)
            .cloned()
            .collect::<Vec<_>>()
            .into(),
        ..Migrator::DEFAULT
    };
    migrate_embedded(
        "template-manager",
        &path,
        EmbeddedMigrators {
            service: &through(&database::MIGRATOR, 20261031050126),
            common: Some(&through(&database::COMMON_MIGRATOR, 20260930000000)),
        },
    )
    .await
    .unwrap();
    let service =
        TemplateManagerService::new_with_template_root(database::open(&path).unwrap(), dir.path())
            .unwrap();
    insert_ready_build(&service.db.lock().unwrap(), "seed", &hash);
    drop(service);
    let conn = database::open(&path).unwrap();
    let down = database::MIGRATOR
        .iter()
        .find(|m| m.version == 20261214224200 && m.migration_type.is_down_migration())
        .unwrap();
    {
        let tx = conn.raw().unchecked_transaction().unwrap();
        let error = tx.execute_batch(down.sql.as_ref()).unwrap_err();
        assert_eq!(
            error.sqlite_error().unwrap().extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
        );
    }
    let pending = pending_captures(&conn).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].sandbox_id, id);
    assert!(!pending[0].observed);
    forget_capture(&conn, &id).unwrap();
    conn.raw().execute_batch(down.sql.as_ref()).unwrap();
}

#[tokio::test]
async fn recovery_requires_opt_in() {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_TEMPLATE_RECOVER_CAPTURE_SANDBOXES",
        None,
    )]) {
        return;
    }
    let mut service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let (claim, _) = service.begin_capture(&request()).await.unwrap();
    let row = capture_row(claim.key.clone());
    let rows = std::cell::RefCell::new(vec![row]);
    service.recover_legacy_captures = true;
    service
        .reconcile_captures(
            async |_| panic!("recovery listed while disabled"),
            |_| async { panic!("recovery deleted while disabled") },
        )
        .await
        .unwrap();
    assert_eq!(
        pending_captures(&service.db.lock().unwrap()).unwrap().len(),
        1
    );
    service.recover_captures = true;
    service.recover_legacy_captures = false;
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().len(), 1);
    drop(claim);
    recover(&service, &rows).await;
    assert!(rows.borrow().is_empty());
    assert!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

fn recovering_service() -> TemplateManagerService {
    let mut service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    service.recover_captures = true;
    service
}

#[rstest::rstest]
#[case::legacy_binding(
    TemplateCachePartition::Legacy,
    pplx_space_execution_spec::RuntimeKind::Firecracker
)]
#[case::standalone(TemplateCachePartition::Environment(
    pplx_space_execution_spec::EnvironmentReference::new(Digest::sha256([5; 32]))
), pplx_space_execution_spec::RuntimeKind::CloudHypervisor)]
#[tokio::test]
async fn local_selection_journals_the_assigned_id_before_start(
    #[case] partition: TemplateCachePartition,
    #[case] runtime: pplx_space_execution_spec::RuntimeKind,
) {
    let mut service = recovering_service();
    service.recover_legacy_captures = true;
    let id = Uuid::now_v7().to_string();
    let rows = std::cell::RefCell::new(vec![capture_row(id.clone())]);
    let req = snapshots::base_snapshot_create_request(
        "seed",
        &format!("sha256:{}", "a".repeat(64)),
        partition,
        None,
        runtime,
    );
    let result = service
        .capture_in_temporary_sandbox(
            req,
            60,
            async |req| {
                assert!(
                    req.sandbox_id.is_none(),
                    "capture must permit node-local admission"
                );
                recover(&service, &rows).await;
                assert_eq!(rows.borrow().len(), 1, "legacy inference raced Create");
                Ok(Response::new(sbx_proto::CreateResponse {
                    sandbox_id: id.clone(),
                    ..Default::default()
                }))
            },
            async |sandbox, _| {
                assert_eq!(sandbox, id);
                let pending = pending_captures(&service.db.lock().unwrap()).unwrap();
                assert_eq!(pending[0].sandbox_id, id);
                assert!(pending[0].observed);
                Err(Status::internal("start failed").into())
            },
            |_| Done.respond(),
            |request| {
                assert_eq!(request.sandbox_id, id);
                Refused.delete(request.sandbox_id)
            },
        )
        .await;
    assert!(result.is_err());
    service.recover_legacy_captures = false;
    recover(&service, &rows).await;
    assert!(rows.borrow().is_empty());
}

#[tokio::test(start_paused = true)]
async fn unchanged_unobserved_journal_backs_off_but_rechecks_late_inserts() {
    let service = recovering_service();
    let (claim, _) = service.begin_capture(&request()).await.unwrap();
    let row = capture_row(claim.key.clone());
    drop(claim);
    let rows = std::cell::RefCell::default();
    recover(&service, &rows).await;
    service
        .reconcile_captures(
            async |_| panic!("unchanged unobserved journal scanned again"),
            |_| async { panic!("nothing to delete") },
        )
        .await
        .unwrap();
    let (another, template) = service.begin_capture(&request()).await.unwrap();
    service.observe_capture(&another.key, &template).await;
    drop(another);
    recover(&service, &rows).await;
    let pending = pending_captures(&service.db.lock().unwrap()).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].sandbox_id, row.sandbox_id);
    tokio::time::advance(std::time::Duration::from_secs(3600)).await;
    rows.borrow_mut().push(row);
    recover(&service, &rows).await;
    assert!(rows.borrow().is_empty());
}

#[tokio::test]
async fn claim_protects_a_listed_pause_then_visible_checkpoint_defers_cleanup() {
    let service = recovering_service();
    let (claim, _) = service.begin_capture(&request()).await.unwrap();
    let mut listed = capture_row(claim.key.clone());
    listed.lifecycle = Some(Paused as i32);
    let rows = std::cell::RefCell::new(vec![listed]);
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().len(), 1);
    rows.borrow_mut()[0].lifecycle = Some(Checkpointing as i32);
    drop(claim);
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().len(), 1);
    rows.borrow_mut()[0].lifecycle = Some(Paused as i32);
    recover(&service, &rows).await;
    assert!(rows.borrow().is_empty());
}

enum Interruption {
    RefusedDelete,
    LostCreate,
    Restart,
    LostCheckpoint,
}

fn lost_reply() -> Status {
    let mut status = Status::unavailable("reply lost");
    status.set_source(Arc::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionReset,
    )));
    status
}

fn wrapped_reset() -> Status {
    let mut status = Status::resource_exhausted("checkpoint failed");
    status.set_source(Arc::new(Status::from(h2::Error::from(
        h2::Reason::ENHANCE_YOUR_CALM,
    ))));
    status
}

pub(super) fn request() -> sbx_proto::CreateRequest {
    snapshots::base_snapshot_create_request(
        "seed",
        &format!("sha256:{}", "a".repeat(64)),
        TemplateCachePartition::Environment(pplx_space_execution_spec::EnvironmentReference::new(
            Digest::sha256([2; 32]),
        )),
        None,
        pplx_space_execution_spec::RuntimeKind::Firecracker,
    )
}

fn capture_row(id: String) -> sbx_proto::SandboxListElement {
    sbx_proto::SandboxListElement {
        sandbox_id: id,
        template: Some("seed".into()),
        image_hash: Some(format!("sha256:{}", "a".repeat(64))),
        owner: Some(TEMPLATE_MANAGER_SANDBOX_OWNER.to_string()),
        runtime: Some(RUNTIME_FIRECRACKER_ALIAS.into()),
        lifecycle: Some(Created as i32),
        ..Default::default()
    }
}

#[rstest::rstest]
#[case::refused_delete(Interruption::RefusedDelete)]
#[case::lost_create_reply(Interruption::LostCreate)]
#[case::restart_during_build(Interruption::Restart)]
#[case::lost_checkpoint_reply(Interruption::LostCheckpoint)]
#[tokio::test(start_paused = true)]
async fn recovers_interrupted_capture(#[case] fault: Interruption) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("templates.db");
    crate::db::init_in_memory(&mut database::open(&path).unwrap());
    let rows = std::cell::RefCell::new(Vec::new());
    let open = || {
        let mut service = TemplateManagerService::new_with_template_root(
            database::open(&path).unwrap(),
            dir.path(),
        )
        .unwrap();
        service.recover_captures = true;
        service
    };
    let service = open();
    let hash = format!("sha256:{}", "a".repeat(64));
    let key = crate::db::SnapshotKey {
        name: "seed",
        content_hash: &hash,
        cache_partition: TemplateCachePartition::Legacy,
        vcpu: 2,
        memory_mib: 768,
    };
    let artifact = snapshot_artifacts_dir(
        dir.path(),
        key.name,
        &hash,
        key.cache_partition,
        key.vcpu,
        key.memory_mib,
    );
    {
        let started = tokio::sync::Notify::new();
        let capture = service.capture_in_temporary_sandbox(
            request(),
            60,
            async |request| {
                let id = request.sandbox_id.unwrap();
                let stored = pending_captures(&database::open(&path).unwrap()).unwrap();
                assert_eq!(stored[0].sandbox_id, id, "commit must precede Create");
                rows.borrow_mut().push(capture_row(id.clone()));
                if matches!(fault, Interruption::LostCreate) {
                    return Err(lost_reply());
                }
                Ok(Response::new(sbx_proto::CreateResponse {
                    sandbox_id: id.clone(),
                    ..Default::default()
                }))
            },
            async |_, _| {
                if matches!(fault, Interruption::LostCheckpoint) {
                    rows.borrow_mut()[0].lifecycle = Some(Checkpointing as i32);
                    return Err(snapshots::CaptureError::checkpoint(Status::unknown(
                        "reply lost",
                    )));
                }
                if matches!(fault, Interruption::Restart) {
                    rows.borrow_mut()[0].lifecycle = Some(Paused as i32);
                    started.notify_one();
                    std::future::pending::<()>().await;
                }
                insert_ready_build(&service.db.lock().unwrap(), key.name, &hash);
                std::fs::create_dir_all(&artifact).unwrap();
                for file in ["snapshot.base", "vmstate.base"] {
                    std::fs::write(artifact.join(file), b"published").unwrap();
                }
                assert!(
                    service
                        .publish_captured_base_snapshot(key, "captured", &artifact)
                        .await
                        .unwrap()
                );
                Ok(snapshots::BuiltBaseSnapshot {
                    memory_mib: key.memory_mib,
                })
            },
            |_| {
                assert!(matches!(fault, Interruption::RefusedDelete));
                Done.respond()
            },
            |_| Refused.respond(),
        );
        tokio::pin!(capture);
        tokio::select! {
            result = &mut capture => match fault {
                Interruption::LostCreate | Interruption::LostCheckpoint => assert!(result.is_err()),
                Interruption::RefusedDelete => assert_eq!(result.unwrap().memory_mib, 768),
                Interruption::Restart => panic!("build did not stay in flight"),
            },
            () = started.notified() => {
                recover(&service, &rows).await;
                assert_eq!(rows.borrow().len(), 1, "deleted a live capture");
            }
        }
    }
    assert_eq!(rows.borrow().len(), 1);
    let service = if matches!(fault, Interruption::Restart) {
        drop(service);
        open()
    } else {
        service
    };
    if matches!(fault, Interruption::LostCheckpoint) {
        recover(&service, &rows).await;
        rows.borrow_mut()[0].lifecycle = Some(Paused as i32);
    }
    if matches!(fault, Interruption::LostCreate) {
        // A scan can beat the insert, then encounter Create still in progress.
        let mut row = rows.borrow_mut().pop().unwrap();
        recover(&service, &rows).await;
        tokio::time::advance(std::time::Duration::from_secs(3600)).await;
        row.lifecycle = Some(Creating as i32);
        rows.borrow_mut().push(row);
        recover(&service, &rows).await;
        rows.borrow_mut()[0].lifecycle = Some(Created as i32);
    }
    if matches!(fault, Interruption::RefusedDelete) {
        let failed = service
            .reconcile_captures(
                async |_| Err(Status::unavailable("inventory unavailable")),
                |_| Done.respond(),
            )
            .await;
        assert!(failed.is_err());
        let listed = rows.borrow().clone();
        service
            .reconcile_captures(async |_| page(listed.clone()), |_| Refused.respond())
            .await
            .unwrap();
    }
    recover(&service, &rows).await;
    assert!(rows.borrow().is_empty(), "capture row survived recovery");
    if matches!(fault, Interruption::RefusedDelete) {
        let published = pplx_space_template_mgr_store::snapshots::get_snapshot(
            &service.db.lock().unwrap(),
            key,
        )
        .unwrap()
        .unwrap();
        assert_eq!(published.snapshot_hash, "captured");
        for file in ["snapshot.base", "vmstate.base"] {
            assert_eq!(std::fs::read(artifact.join(file)).unwrap(), b"published");
        }
    }
    assert!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

fn page(
    sandboxes: Vec<sbx_proto::SandboxListElement>,
) -> Result<Response<sbx_proto::ListResponse>, Status> {
    Ok(Response::new(sbx_proto::ListResponse {
        sandboxes,
        next_page_token: String::new(),
    }))
}

async fn recover(
    service: &TemplateManagerService,
    rows: &std::cell::RefCell<Vec<sbx_proto::SandboxListElement>>,
) {
    let listed = rows.borrow().clone();
    service
        .reconcile_captures(
            async |_| page(listed.clone()),
            |request| {
                assert!(!request.blocking);
                assert_eq!(request.template_filter.as_deref(), Some("seed"));
                assert!(request.discard_retained_filesystem_reason.is_none());
                rows.borrow_mut()
                    .retain(|row| row.sandbox_id != request.sandbox_id);
                Done.delete(request.sandbox_id)
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn legacy_cleanup_requires_opt_in_and_unambiguous_provenance() {
    let mut service = recovering_service();
    let mut excluded = Vec::new();
    for change in [
        (|row: &mut sbx_proto::SandboxListElement| row.pool_template = Some("seed".into()))
            as fn(&mut sbx_proto::SandboxListElement),
        |row| row.owner = Some("root@local".into()),
        |row| row.owner = None,
        |row| row.template = None,
        |row| row.template = Some("../seed".into()),
        |row| {
            row.cleanup = Some(SandboxCleanup {
                completion: SandboxCleanupCompletion::DeleteRow as i32,
                state: SandboxCleanupState::Unspecified as i32,
            })
        },
        |row| row.runtime = None,
        |row| row.runtime = Some("ch".into()),
        |row| row.image_hash = Some("invalid".into()),
        |row| row.lifecycle = Some(Started as i32),
        |row| row.lifecycle = None,
        |row| row.sandbox_id = "invalid".into(),
        |row| {
            row.sandbox_id = Uuid::from_bytes([0xab; 16])
                .to_string()
                .to_ascii_uppercase()
        },
    ] {
        let mut row = capture_row(Uuid::now_v7().to_string());
        change(&mut row);
        excluded.push(row);
    }
    let request = request();
    let (claim, _) = service.begin_capture(&request).await.unwrap();
    let mut active = capture_row(claim.key.clone());
    let rows = std::cell::RefCell::new(excluded.clone());
    rows.borrow_mut()
        .extend([active.clone(), capture_row(Uuid::now_v7().to_string())]);
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().len(), excluded.len() + 2);
    service.recover_legacy_captures = true;
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().last(), Some(&active));
    drop(claim);
    for change in [
        (|row: &mut sbx_proto::SandboxListElement| row.pool_template = Some("seed".into()))
            as fn(&mut sbx_proto::SandboxListElement),
        |row| row.owner = Some("root@local".into()),
        |row| row.template = Some("other".into()),
        |row| row.image_hash = Some(format!("sha256:{}", "b".repeat(64))),
    ] {
        let mut mismatched = active.clone();
        change(&mut mismatched);
        *rows.borrow_mut().last_mut().unwrap() = mismatched.clone();
        recover(&service, &rows).await;
        assert_eq!(rows.borrow().last(), Some(&mismatched));
    }
    active.lifecycle = Some(Paused as i32);
    *rows.borrow_mut().last_mut().unwrap() = active;
    recover(&service, &rows).await;
    assert_eq!(*rows.borrow(), excluded);
}

#[rstest::rstest]
#[case::lost_reply(Unavailable)]
#[case::timeout(NoReply)]
#[case::no_admission(CaptureReply::NoAdmission)]
#[tokio::test(start_paused = true)]
async fn a_lost_delete_reply_retires_only_after_confirmed_absence(#[case] reply: CaptureReply) {
    let service = recovering_service();
    let (claim, _) = service.begin_capture(&request()).await.unwrap();
    let row = capture_row(claim.key.clone());
    drop(claim);
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        std::time::Duration::from_secs(6),
        service.reconcile_captures(
            async |_| page(vec![row.clone()]),
            |req| reply.delete(req.sandbox_id),
        ),
    )
    .await
    .expect("a stalled recovery Delete must not block the tick")
    .unwrap();
    if matches!(reply, NoReply) {
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(5));
    }
    let pending = pending_captures(&service.db.lock().unwrap()).unwrap();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].observed);
    recover(&service, &std::cell::RefCell::default()).await;
    assert!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn recovery_bounds_each_page_and_never_retires_on_a_partial_scan() {
    use std::time::Duration;
    let service = recovering_service();
    let (claim, template) = service.begin_capture(&request()).await.unwrap();
    let id = claim.key.clone();
    drop(claim);
    service.observe_capture(&id, &template).await;
    let (unseen, _) = service.begin_capture(&request()).await.unwrap();
    let sighting = capture_row(unseen.key.clone());
    drop(unseen);
    for delay in [6, 3] {
        let result = service
            .reconcile_captures(
                async |request| {
                    let mut response = sbx_proto::ListResponse::default();
                    if request.page_token.is_empty() {
                        if delay == 6 {
                            response.sandboxes.push(sighting.clone());
                        }
                        response.next_page_token = "more".into();
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    } else {
                        assert_eq!(request.page_token, "more");
                        tokio::time::sleep(Duration::from_secs(delay)).await;
                    }
                    Ok(Response::new(response))
                },
                |_| async { panic!("empty inventory") },
            )
            .await;
        if delay == 6 {
            assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
            assert_eq!(
                pending_captures(&service.db.lock().unwrap()).unwrap().len(),
                2
            );
        } else {
            result.unwrap();
            assert!(
                pending_captures(&service.db.lock().unwrap())
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[rstest::rstest]
#[case::creating(Creating)]
#[case::deleting(Deleting)]
#[case::cleanup_owned(Stopping)]
#[tokio::test]
async fn listed_in_flight_capture_retires_only_after_absence(
    #[case] state: sbx_proto::SandboxLifecycleState,
) {
    let service = recovering_service();
    let (claim, _) = service.begin_capture(&request()).await.unwrap();
    let mut row = capture_row(claim.key.clone());
    drop(claim);
    row.lifecycle = Some(state as i32);
    if state == Stopping {
        row.cleanup = Some(SandboxCleanup {
            completion: SandboxCleanupCompletion::MarkStopped as i32,
            state: SandboxCleanupState::Required as i32,
        });
    }
    let rows = std::cell::RefCell::new(vec![row]);
    recover(&service, &rows).await;
    assert_eq!(rows.borrow().len(), 1, "deleted an in-flight sandbox");
    assert!(pending_captures(&service.db.lock().unwrap()).unwrap()[0].observed);
    rows.borrow_mut().clear();
    recover(&service, &rows).await;
    assert!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[rstest::rstest]
#[case::before_send(false, None, true)]
#[case::after_send(true, None, false)]
#[case::replied(true, Some(Status::internal("capture failed")), true)]
#[case::peer_unavailable(true, Some(Status::unavailable("refused")), true)]
#[case::transport(true, Some(lost_reply()), false)]
#[case::reset(true, Some(wrapped_reset()), false)]
#[case::cancelled(true, Some(Status::cancelled("cancelled")), false)]
#[case::deadline(true, Some(Status::deadline_exceeded("deadline")), true)]
#[tokio::test(start_paused = true)]
async fn build_failure_cleanup_depends_on_checkpoint_outcome(
    #[case] sent: bool,
    #[case] reply: Option<Status>,
    #[case] inline: bool,
) {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let calls = std::cell::RefCell::new(Vec::new());
    let timed_out = reply.is_none();
    let result = service
        .capture_in_temporary_sandbox(
            request(),
            60,
            async |request| {
                Ok(Response::new(sbx_proto::CreateResponse {
                    sandbox_id: request.sandbox_id.unwrap(),
                    ..Default::default()
                }))
            },
            async |_, checkpoint_sent| {
                *checkpoint_sent = sent;
                match reply {
                    Some(error) => Err(snapshots::CaptureError::checkpoint(error)),
                    None => std::future::pending().await,
                }
            },
            |_| {
                calls.borrow_mut().push("stop");
                Done.respond()
            },
            |request| {
                calls.borrow_mut().push("delete");
                Done.delete(request.sandbox_id)
            },
        )
        .await;
    let Err(error) = result else {
        panic!("failed build succeeded")
    };
    if timed_out {
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    }
    assert_eq!(
        calls.into_inner(),
        if inline {
            vec!["stop", "delete"]
        } else {
            vec![]
        }
    );
    assert_eq!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty(),
        inline
    );
}

#[rstest::rstest]
#[case::admission(
    pplx_space_sbx_mgr_client::restart_retry_on_successor_status("draining"),
    None
)]
#[case::completed(Status::internal("create failed"), Some(true))]
#[case::aborted(Status::aborted("create interrupted"), Some(true))]
#[case::deadline(Status::deadline_exceeded("admission timed out"), Some(true))]
#[case::reset(wire::reset(h2::Reason::INTERNAL_ERROR).await, Some(false))]
#[case::refused_stream(wire::reset(h2::Reason::REFUSED_STREAM).await, None)]
#[case::refused_dial(wire::dial_failure(true).await, None)]
#[case::missing_socket(wire::dial_failure(false).await, None)]
#[case::reset_not_refusal(wire::reset(h2::Reason::INADEQUATE_SECURITY).await, Some(false))]
#[case::unknown(Status::unknown("reply lost"), Some(false))]
#[tokio::test]
async fn create_failure_records_only_possible_work(
    #[case] status: Status,
    #[case] observed: Option<bool>,
) {
    let service = recovering_service();
    let result = service
        .capture_in_temporary_sandbox(
            request(),
            60,
            async |_| Err(status),
            async |_, _| panic!("cannot build without Create"),
            |_| async { panic!("unexpected Stop") },
            |_| async { panic!("unexpected Delete") },
        )
        .await;
    assert!(result.is_err());
    let records = || pending_captures(&service.db.lock().unwrap()).unwrap();
    assert_eq!(records().first().map(|r| r.observed), observed);
    recover(&service, &std::cell::RefCell::default()).await;
    assert_eq!(records().is_empty(), observed != Some(false));
}
