use super::*;
use uuid::Uuid;

#[tokio::test(start_paused = true)]
async fn dek_fetch_bounds_connection_and_retries_only_not_found() {
    let calls = std::cell::Cell::new(0);
    let started = tokio::time::Instant::now();
    let value = fetch_dek_with_placement_retry(std::future::ready(Ok(())), |()| {
        let attempt = calls.get() + 1;
        calls.set(attempt);
        async move {
            if attempt < 3 {
                Err(Status::not_found("placement not recorded"))
            } else {
                Ok(7)
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(value, 7);
    assert_eq!(calls.get(), 3);
    assert_eq!(started.elapsed(), DEK_PLACEMENT_RETRY_DELAY * 2);

    for (code, expected_calls) in [
        (tonic::Code::NotFound, DEK_PLACEMENT_MAX_ATTEMPTS),
        (tonic::Code::Unavailable, 1),
        (tonic::Code::PermissionDenied, 1),
        (tonic::Code::FailedPrecondition, 1),
    ] {
        calls.set(0);
        let error = fetch_dek_with_placement_retry(std::future::ready(Ok(())), |()| {
            calls.set(calls.get() + 1);
            async move {
                Err::<(), _>(Status::with_details(
                    code,
                    "final status",
                    tonic::codegen::Bytes::from_static(b"final-detail"),
                ))
            }
        })
        .await
        .unwrap_err();
        assert_eq!(calls.get(), expected_calls);
        assert_eq!(error.code(), code);
        assert_eq!(error.details(), b"final-detail");
    }

    for stall_connect in [true, false] {
        let started = tokio::time::Instant::now();
        let fetch = fetch_dek_with_placement_retry(
            async move {
                if stall_connect {
                    std::future::pending::<()>().await;
                }
                Ok(())
            },
            |()| std::future::pending::<Result<(), Status>>(),
        );
        let error = tokio::time::timeout(DEK_FETCH_BUDGET + Duration::from_secs(1), fetch)
            .await
            .expect("the key fetch must release a stalled connection or RPC")
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(started.elapsed(), DEK_FETCH_BUDGET);
    }

    calls.set(0);
    let started = tokio::time::Instant::now();
    let fetch = fetch_dek_with_placement_retry(
        async {
            tokio::time::sleep(Duration::from_secs(40)).await;
            Ok(())
        },
        |()| {
            let attempt = calls.get() + 1;
            calls.set(attempt);
            async move {
                if attempt == 1 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    Err(Status::not_found("sandbox not found"))
                } else {
                    std::future::pending::<Result<(), Status>>().await
                }
            }
        },
    );
    let error = tokio::time::timeout(DEK_FETCH_BUDGET + Duration::from_secs(1), fetch)
        .await
        .expect("connection and all attempts must share one deadline")
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(calls.get(), 2);
    assert_eq!(started.elapsed(), DEK_FETCH_BUDGET);
}

/// Root reads the copy across the uploader's actual DAC boundary, as uid 65534
/// in the copy's group, without changing this test process's credentials.
#[test]
fn ciphertext_publication_is_readable_without_exposing_private_backings() {
    if !pplx_space_test_env::root_or_skip("publish to another group and read as another uid") {
        return;
    }
    assert_ciphertext_staging(65534, Some(65534));
}

/// The unprivileged path: the copy can only be published to this process's
/// own group, and no other uid can be borrowed to read it.
#[test]
fn repeated_ciphertext_staging_replaces_the_copy_without_loosening_the_backing() {
    assert_ciphertext_staging(nix::unistd::getegid().as_raw(), None);
}

fn assert_ciphertext_staging(reader_gid: u32, reader_uid: Option<u32>) {
    use std::io::Write;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::os::unix::process::CommandExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    let instance = root.join("instance");
    let published = root.join("published");
    std::fs::create_dir(&instance).unwrap();
    std::fs::create_dir(&published).unwrap();
    for dir in [&instance, &published] {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    for name in ["snapshot.luks", "cow.luks"] {
        let src = instance.join(name);
        let dst = published.join(name);
        let mut backing = crate::device_backing::Backing::create(&src).unwrap();
        backing.file.write_all(b"sealed ciphertext").unwrap();
        // Repeated staging must replace the copy, not loosen the live backing.
        for _ in 0..2 {
            stage_ciphertext(&root, &src, &dst, reader_gid).unwrap();
            if let Some(reader_uid) = reader_uid {
                let read_as_peer = |file: &Path| {
                    std::process::Command::new("/bin/cat")
                        .arg(file)
                        .uid(reader_uid)
                        .gid(reader_gid)
                        .output()
                        .unwrap()
                };
                let output = read_as_peer(&dst);
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(output.stdout, b"sealed ciphertext");
                assert!(!read_as_peer(&src).status.success());
            }
            let source = std::fs::metadata(&src).unwrap();
            let copy = std::fs::metadata(&dst).unwrap();
            assert_eq!(source.mode() & 0o7777, 0o600);
            assert_eq!(copy.mode() & 0o7777, 0o660);
            assert_eq!(copy.gid(), reader_gid);
            assert_ne!(source.ino(), copy.ino());
            assert_eq!(std::fs::read(&dst).unwrap(), b"sealed ciphertext");
        }
    }
}

#[tokio::test]
async fn cancelled_device_waiter_retains_serialization_until_work_finishes() {
    let service = crate::service::tests::service_tests::service_for_unit_tests().await;
    let id = sid().to_string();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let worker = service.clone();
    let worker_id = id.clone();
    let waiter = tokio::spawn(async move {
        worker
            .run_owned_device_operation(
                &worker_id,
                crate::lifecycle_limiter::LifecycleMethod::PrepareSandbox,
                async move {
                    entered_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok(())
                },
            )
            .await
    });
    entered_rx.await.unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    let device = service.sandbox_device_stack_lock(&sid()).await;
    device.try_lock().unwrap_err();
    let (second_tx, mut second_rx) = tokio::sync::oneshot::channel();
    let second = service.run_owned_device_operation(
        &id,
        crate::lifecycle_limiter::LifecycleMethod::PrepareSandbox,
        async move {
            second_tx.send(()).unwrap();
            Ok(())
        },
    );
    tokio::pin!(second);
    assert!(futures_util::poll!(&mut second).is_pending());
    assert!(matches!(
        second_rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    release_tx.send(()).unwrap();
    second.await.unwrap();
    second_rx.await.unwrap();
    drop(device.try_lock().unwrap());
}

fn sid() -> SandboxId {
    SandboxId::from_uuid(Uuid::parse_str("019d84bd-280d-7331-99c6-b63377f3a3a2").unwrap())
}

#[test]
fn derived_paths_match_the_sandbox_layout() {
    let s = sid();
    assert_eq!(
        volume_backing_path(&s, "snapshot"),
        PathBuf::from(format!(
            "{}/019d84bd-280d-7331-99c6-b63377f3a3a2/instance/snapshot.luks",
            paths::SANDBOX_CACHE_DIR
        ))
    );
    assert_eq!(
        volume_mount_dir(&s, "snapshot"),
        PathBuf::from(format!(
            "{}/019d84bd-280d-7331-99c6-b63377f3a3a2/snapshot-vol",
            paths::SANDBOX_CACHE_DIR
        ))
    );
}

#[test]
fn credmgr_error_context_preserves_machine_readable_reason() {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        pplx_space_credmgr_client::CREDMGR_ERROR_REASON_METADATA_KEY,
        pplx_space_credmgr_client::CREDMGR_ERROR_REASON_INVALID_KEY_REFERENCE
            .parse()
            .unwrap(),
    );
    let status = tonic::Status::with_metadata(
        tonic::Code::FailedPrecondition,
        "provider rejected key",
        metadata,
    );

    let contextualized = credmgr_status_with_context(status);

    assert!(pplx_space_credmgr_client::status_is_invalid_key_reference(
        &contextualized
    ));
    assert!(contextualized.message().contains("provider rejected key"));
}

#[test]
fn volume_name_accepts_the_snapshot_volume_and_rejects_unsafe_names() {
    assert_eq!(validate_volume_name("snapshot").unwrap(), "snapshot");
    assert_eq!(validate_volume_name(" data-1 ").unwrap(), "data-1");

    for bad in ["", "  ", "UPPER", "a/b", "a b", "a\0b", "..", "名前"] {
        validate_volume_name(bad).unwrap_err();
    }
    validate_volume_name(&"x".repeat(MAX_VOLUME_NAME_LEN + 1)).unwrap_err();
}

#[test]
fn sandbox_scoped_path_requires_the_calling_sandbox_prefix() {
    let s = sid();
    let base = paths::sandbox_cache_dir(&s.to_string());
    let ok = validate_sandbox_scoped_path(
        &s,
        &format!("{base}/snapshot/cow.luks"),
        "restore_cow_source",
    )
    .expect("path under the sandbox cache dir must be accepted");
    assert!(ok.ends_with("snapshot/cow.luks"));

    // Another sandbox's dir, relative paths, traversal, and prefix tricks
    // (sibling dir sharing the id as a name prefix) are all rejected.
    let other = paths::sandbox_cache_dir("ffffffff-280d-7331-99c6-b63377f3a3a2");
    for bad in [
        format!("{other}/snapshot/cow.luks"),
        "relative/cow.luks".to_string(),
        format!("{base}/../etc/shadow"),
        format!("{base}-evil/cow.luks"),
        String::new(),
    ] {
        assert!(
            validate_sandbox_scoped_path(&s, &bad, "restore_cow_source").is_err(),
            "path {bad:?} must be rejected"
        );
    }
}

#[test]
fn stage_dst_name_must_be_a_bare_file_name() {
    assert_eq!(
        validate_stage_dst_name("snapshot.luks").unwrap(),
        "snapshot.luks"
    );
    for bad in ["", ".", "..", "a/b", "/abs"] {
        assert!(
            validate_stage_dst_name(bad).is_err(),
            "dst name {bad:?} must be rejected"
        );
    }
}
