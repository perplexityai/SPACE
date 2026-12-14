use super::*;
use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_template_mgr_store::database;
use pplx_space_template_mgr_store::snapshots::pending_captures;
use sbx_proto::SandboxLifecycleState::{Checkpointing, Created, Creating, Paused, Started};

enum Interruption {
    RefusedDelete,
    LostCreate,
    Restart,
    LostCheckpoint,
}

pub(super) fn request() -> sbx_proto::CreateRequest {
    snapshots::base_snapshot_create_request(
        "seed",
        &format!("sha256:{}", "a".repeat(64)),
        TemplateCachePartition::Legacy,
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
#[tokio::test]
async fn recovers_interrupted_capture(#[case] fault: Interruption) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("templates.db");
    crate::db::init_in_memory(&mut database::open(&path).unwrap());
    let rows = std::cell::RefCell::new(Vec::new());
    let open = || {
        TemplateManagerService::new_with_template_root(database::open(&path).unwrap(), dir.path())
            .unwrap()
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
                    return Err(Status::unavailable("reply lost"));
                }
                Ok(Response::new(sbx_proto::CreateResponse {
                    sandbox_id: id.clone(),
                    ..Default::default()
                }))
            },
            async |_| {
                if matches!(fault, Interruption::LostCheckpoint) {
                    rows.borrow_mut()[0].lifecycle = Some(Checkpointing as i32);
                    return Err(snapshots::CaptureError::CheckpointUnconfirmed(
                        Status::unavailable("reply lost"),
                    ));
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
        row.lifecycle = Some(Creating as i32);
        rows.borrow_mut().push(row);
        recover(&service, &rows).await;
        rows.borrow_mut()[0].lifecycle = Some(Created as i32);
    }
    if matches!(fault, Interruption::RefusedDelete) {
        let failed = service
            .reconcile_captures(
                async { Err(Status::unavailable("inventory unavailable")) },
                |_| Done.respond(),
            )
            .await;
        assert!(failed.is_err());
        let listed = rows.borrow().clone();
        service
            .reconcile_captures(async { Ok(listed) }, |_| Refused.respond())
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

async fn recover(
    service: &TemplateManagerService,
    rows: &std::cell::RefCell<Vec<sbx_proto::SandboxListElement>>,
) {
    let listed = rows.borrow().clone();
    service
        .reconcile_captures(async { Ok(listed) }, |request| {
            assert!(!request.blocking);
            assert_eq!(request.template_filter.as_deref(), Some("seed"));
            assert!(request.discard_retained_filesystem_reason.is_none());
            rows.borrow_mut()
                .retain(|row| row.sandbox_id != request.sandbox_id);
            Done.respond()
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn legacy_cleanup_requires_opt_in_and_unambiguous_provenance() {
    let mut service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let mut excluded = Vec::new();
    for change in [
        (|row: &mut sbx_proto::SandboxListElement| row.pool_template = Some("seed".into()))
            as fn(&mut sbx_proto::SandboxListElement),
        |row| row.owner = Some("root@local".into()),
        |row| row.owner = None,
        |row| row.template = None,
        |row| row.runtime = None,
        |row| row.image_hash = Some("invalid".into()),
        |row| row.lifecycle = Some(Started as i32),
        |row| row.lifecycle = None,
        |row| row.sandbox_id = "invalid".into(),
    ] {
        let mut row = capture_row(Uuid::now_v7().to_string());
        change(&mut row);
        excluded.push(row);
    }
    let request = request();
    let claim = service.begin_capture(&request).await.unwrap();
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

#[tokio::test]
async fn a_lost_delete_reply_retires_only_after_confirmed_absence() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let claim = service.begin_capture(&request()).await.unwrap();
    let row = capture_row(claim.key.clone());
    drop(claim);
    service
        .reconcile_captures(async { Ok(vec![row]) }, |_| Unavailable.respond())
        .await
        .unwrap();
    assert!(pending_captures(&service.db.lock().unwrap()).unwrap()[0].observed);
    recover(&service, &std::cell::RefCell::default()).await;
    assert!(
        pending_captures(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}
