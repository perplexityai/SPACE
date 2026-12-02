use super::*;
use bytes::Bytes;
use pplx_space_sandbox_model::SandboxId;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct CopyStore {
    source: Option<Vec<u8>>,
    destination: Mutex<Option<Vec<u8>>>,
    supported_copy_class: Mutex<Option<CopyStorageClass>>,
    corrupt: bool,
    stall_copy: bool,
    copies: AtomicUsize,
}

#[async_trait::async_trait]
impl ObjectStore for CopyStore {
    async fn head(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Option<ObjectMeta>, ObjectStoreError> {
        let size = if target.key == "source" {
            self.source.as_ref().map(Vec::len)
        } else {
            self.destination.lock().unwrap().as_ref().map(Vec::len)
        };
        Ok(size.map(|size| ObjectMeta {
            size: size as u64,
            etag: None,
        }))
    }
    async fn copy_object(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        source: ObjectTarget<'_>,
        destination: ObjectTarget<'_>,
        source_meta: &ObjectMeta,
    ) -> Result<(), ObjectStoreError> {
        assert_eq!(source.key, "source");
        assert_eq!(destination.key, "destination");
        let mut bytes = self.source.clone().expect("source exists");
        assert_eq!(source_meta.size, bytes.len() as u64);
        self.copies.fetch_add(1, Ordering::SeqCst);
        if self.stall_copy {
            std::future::pending::<()>().await;
        }
        if self.corrupt {
            bytes.pop();
        }
        *self.destination.lock().unwrap() = Some(bytes);
        Ok(())
    }
    async fn copy_object_with_storage_class(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        source: ObjectTarget<'_>,
        destination: ObjectTarget<'_>,
        source_meta: &ObjectMeta,
        class: CopyStorageClass,
    ) -> Result<ObjectMeta, ObjectStoreError> {
        match *self.supported_copy_class.lock().unwrap() {
            None => return Err(ObjectStoreError::CopyStorageClassUnsupported),
            Some(stored) if stored != class => {
                return Err(ObjectStoreError::CopyStorageClassMismatch {
                    expected: class,
                    actual: stored.to_string(),
                });
            }
            Some(_) => {}
        }
        assert_eq!(source.key, "source");
        assert_eq!(destination.key, "destination");
        let bytes = self.source.clone().expect("source exists");
        assert_eq!(source_meta.size, bytes.len() as u64);
        *self.destination.lock().unwrap() = Some(bytes);
        Ok(ObjectMeta {
            size: source_meta.size,
            etag: None,
        })
    }
    async fn put_bytes(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        _: ObjectTarget<'_>,
        _: Bytes,
    ) -> Result<(), ObjectStoreError> {
        panic!("server-side copies must not upload payload bytes")
    }
    async fn get_bytes(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        _: ObjectTarget<'_>,
    ) -> Result<Vec<u8>, ObjectStoreError> {
        panic!("server-side copies must not download payload bytes")
    }
    async fn put_file(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        _: ObjectTarget<'_>,
        _: &Path,
    ) -> Result<u64, ObjectStoreError> {
        panic!("server-side copies must not stage an upload")
    }
    async fn get_file(
        &self,
        _: &pplx_space_object_store::ObjectCredentials,
        _: ObjectTarget<'_>,
        _: &Path,
    ) -> Result<u64, ObjectStoreError> {
        panic!("server-side copies must not stage a download")
    }
}

fn request() -> CopyObjectRequest {
    CopyObjectRequest {
        subject_id: format!("sandbox:{}", SandboxId::new()),
        source_s3_uri: "s3://example-artifacts/source?region=us-east-1".into(),
        destination_s3_uri: "s3://example-artifacts/destination?region=us-east-1".into(),
        destination_storage_class: None,
        not_after_unix_ms: None,
    }
}

#[test]
fn durable_copy_payload_retains_exact_source_and_destination_uris() {
    let request = CopyObjectRequest {
        subject_id: "sandbox:019f8000-0000-7000-8000-000000000002".into(),
        source_s3_uri: "s3://example-artifacts/source?endpoint=http://object-store.example:9000&region=us-east-1".into(),
        destination_s3_uri: "s3://example-artifacts/destination?region=us-east-1&endpoint=http://object-store.example:9000".into(),
        destination_storage_class: None,
        not_after_unix_ms: None,
    };
    let payload = CopyPayload::try_from(request.clone()).unwrap();
    assert_eq!(
        payload.dedup_key(),
        "copy_object:f27af3228b5fd723490fdcde8088b41ecd7c0c7b4c850feacf82362c117f39fa",
        "existing queued copies must retain their original dedup key"
    );
    insta::assert_snapshot!(
        "durable_copy_payload",
        serde_json::to_string_pretty(&payload).unwrap()
    );
    let recovered: CopyPayload =
        serde_json::from_str(&serde_json::to_string(&payload).unwrap()).unwrap();
    assert_eq!(CopyObjectRequest::from(recovered), request);
}

fn fixture(source: Option<Vec<u8>>, corrupt: bool) -> (Arc<CopyStore>, TransferExecutor, Job) {
    stalling_fixture(source, corrupt, false)
}

fn stalling_fixture(
    source: Option<Vec<u8>>,
    corrupt: bool,
    stall_copy: bool,
) -> (Arc<CopyStore>, TransferExecutor, Job) {
    let store = Arc::new(CopyStore {
        source,
        corrupt,
        stall_copy,
        destination: Mutex::new(None),
        supported_copy_class: Mutex::new(None),
        copies: AtomicUsize::new(0),
    });
    let executor = TransferExecutor::new_for_test(
        TransferExecutorConfig {
            static_credentials: Some(pplx_space_object_store::ObjectCredentials {
                access_key_id: "fixture".into(),
                secret_access_key: "fixture".into(),
                session_token: None,
            }),
            ..Default::default()
        },
        store.clone(),
    );
    let payload = CopyPayload::try_from(request()).unwrap();
    let mut job = super::super::tests::test_job(KIND);
    job.payload = serde_json::to_string(&payload).unwrap();
    (store, executor, job)
}

#[tokio::test]
async fn copy_preserves_encoded_bytes_without_local_payload_io() {
    for bytes in [vec![], vec![0x28, 0xb5, 0x2f, 0xfd, 0, 255, 42, 13]] {
        let (store, executor, job) = fixture(Some(bytes.clone()), false);
        assert_eq!(
            executor
                .execute(&job, CancellationToken::new())
                .await
                .unwrap(),
            bytes.len() as i64
        );
        assert_eq!(store.destination.lock().unwrap().as_ref(), Some(&bytes));
        assert_eq!(store.copies.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn copy_refuses_missing_sources_and_unverified_destinations() {
    let (store, executor, job) = fixture(None, false);
    let error = executor
        .execute(&job, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.failure_reason(), Some(JobFailureReason::NotFound));
    assert!(store.destination.lock().unwrap().is_none());
    assert_eq!(store.copies.load(Ordering::SeqCst), 0);

    let (_, executor, job) = fixture(Some(vec![1, 2, 3]), true);
    assert!(matches!(
        executor
            .execute(&job, CancellationToken::new())
            .await
            .unwrap_err(),
        JobError::Retriable(_)
    ));
}

#[tokio::test]
async fn cancellation_and_invalid_recovered_payloads_cannot_start_a_copy() {
    let (store, executor, mut job) = fixture(Some(vec![1, 2, 3]), false);
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert!(matches!(
        executor.execute(&job, cancellation).await.unwrap_err(),
        JobError::Retriable(_)
    ));
    let mut wire: serde_json::Value = serde_json::from_str(&job.payload).unwrap();
    wire["source_s3_uri"] = "s3://example-artifacts/source?region=us-west-2".into();
    job.payload = serde_json::to_string(&wire).unwrap();
    let error = executor
        .execute(&job, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.failure_reason(), Some(JobFailureReason::InvalidInput));
    assert_eq!(store.copies.load(Ordering::SeqCst), 0);
    assert!(store.destination.lock().unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn copy_deadline_refuses_late_attempts_and_bounds_a_running_copy() {
    // Without static credentials an exchange would fail as unavailable, so a
    // permanent deadline refusal proves the check runs first.
    let (store, _, mut job) = fixture(Some(vec![1, 2, 3]), false);
    let executor = TransferExecutor::new_for_test(Default::default(), store.clone());
    let base = request();
    let mut late = base.clone();
    late.not_after_unix_ms = Some(0);
    let payload = CopyPayload::try_from(late).unwrap();
    assert_ne!(
        payload.dedup_key(),
        CopyPayload::try_from(base.clone()).unwrap().dedup_key()
    );
    job.payload = serde_json::to_string(&payload).unwrap();
    let error = executor
        .execute(&job, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.failure_reason(), Some(JobFailureReason::InvalidInput));
    assert_eq!(store.copies.load(Ordering::SeqCst), 0);

    // A copy that has started but outlives its deadline is cut off there.
    let (stalled, executor, mut job) = stalling_fixture(Some(vec![1, 2, 3]), false, true);
    let mut running = base;
    running.not_after_unix_ms = Some(
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
            + 60_000,
    );
    job.payload = serde_json::to_string(&CopyPayload::try_from(running).unwrap()).unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(120),
        executor.execute(&job, CancellationToken::new()),
    )
    .await
    .expect("the copy deadline ends a running copy")
    .unwrap_err();
    assert_eq!(error.failure_reason(), Some(JobFailureReason::InvalidInput));
    assert_eq!(stalled.copies.load(Ordering::SeqCst), 1);
    assert!(stalled.destination.lock().unwrap().is_none());
}

#[tokio::test]
async fn classed_copies_never_execute_a_legacy_copy() {
    let (store, executor, mut job) = fixture(Some(vec![1, 2, 3]), false);
    let legacy_payload = job.payload.clone();
    let mut request = request();
    request.destination_storage_class = Some(WireCopyStorageClass::Cold as i32);
    let classed_payload = serde_json::to_string(&CopyPayload::try_from(request).unwrap()).unwrap();
    for (kind, payload) in [
        (CLASSED_KIND, &legacy_payload),
        (KIND, &classed_payload),
        (CLASSED_KIND, &classed_payload), // Backend has no class support yet.
    ] {
        job.kind = kind.to_string();
        job.payload = payload.clone();
        let error = executor
            .execute(&job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(error.failure_reason(), Some(JobFailureReason::InvalidInput));
    }
    assert_eq!(store.copies.load(Ordering::SeqCst), 0);
    assert!(store.destination.lock().unwrap().is_none());

    // A valid request the backend stored under another class is not caller error.
    *store.supported_copy_class.lock().unwrap() = Some(CopyStorageClass::Hot);
    let error = executor
        .execute(&job, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.failure_reason(), Some(JobFailureReason::Internal));

    *store.supported_copy_class.lock().unwrap() = Some(CopyStorageClass::Cold);
    assert_eq!(
        executor
            .execute(&job, CancellationToken::new())
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        store.destination.lock().unwrap().as_deref(),
        Some(&[1, 2, 3][..])
    );
    assert_eq!(store.copies.load(Ordering::SeqCst), 0);
}

#[test]
fn storage_credential_rejections_are_terminal_but_transient_failures_retry() {
    let directory = tempfile::tempdir().unwrap();
    let endpoint = format!(
        "unix://{}/credential-manager.sock",
        directory.path().display()
    );
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_CREDMGR_ENDPOINT",
        Some(std::ffi::OsStr::new(&endpoint)),
    )]) {
        return;
    }
    let endpoint = std::env::var("SPACE_CREDMGR_ENDPOINT").unwrap();
    let socket = endpoint.strip_prefix("unix://").unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let reply = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let response_code = Arc::clone(&reply);
        let router = axum::Router::new().fallback(move || {
            let code = tonic::Code::from_i32(response_code.load(Ordering::SeqCst));
            async move {
                tonic::Status::new(code, "synthetic credential exchange failure")
                    .into_http::<axum::body::Body>()
            }
        });
        let shutdown = CancellationToken::new();
        let stopped = shutdown.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(stopped.cancelled_owned())
                .await
                .unwrap();
        });
        for (code, permanent) in [
            (tonic::Code::InvalidArgument, true),
            (tonic::Code::NotFound, true),
            (tonic::Code::PermissionDenied, true),
            (tonic::Code::Unauthenticated, true),
            (tonic::Code::FailedPrecondition, true),
            (tonic::Code::Unimplemented, true),
            (tonic::Code::Unavailable, false),
            (tonic::Code::DeadlineExceeded, false),
            (tonic::Code::ResourceExhausted, false),
            (tonic::Code::Aborted, false),
            (tonic::Code::Internal, false),
        ] {
            reply.store(code as i32, Ordering::SeqCst);
            let (store, mut executor, job) = fixture(Some(vec![1, 2, 3]), false);
            executor.config.static_credentials = None;
            let error = executor
                .execute(&job, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(
                matches!(
                    error,
                    JobError::Permanent(_) | JobError::PermanentWithReason { .. }
                ),
                permanent,
                "{code:?}: permanent credential rejections must allow prompt copy fallback; {error}"
            );
            assert_eq!(store.copies.load(Ordering::SeqCst), 0);
            assert!(store.destination.lock().unwrap().is_none());

            let local_path = directory.path().join("snapshot.luks");
            let mut pull = super::super::tests::test_job("pull");
            pull.payload =
                serde_json::to_string(&super::super::tests::verified_payload(&local_path)).unwrap();
            let error = executor
                .execute(&pull, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(
                matches!(
                    error,
                    JobError::Permanent(_) | JobError::PermanentWithReason { .. }
                ),
                permanent,
                "{code:?}: a pull for a deleted subject must release its restore promptly; {error}"
            );
        }
        shutdown.cancel();
        server.await.unwrap();
    });
}
