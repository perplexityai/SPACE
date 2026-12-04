pub(crate) mod catalog;
mod environments;

use super::*;
use pplx_space_node_api_client::proto::{FindTemplateReleaseResponse, TemplateRelease};

struct AuthorizedReleaseFixture {
    org: OrgId,
    hash: String,
    response: FindTemplateReleaseResponse,
}

#[rstest::fixture]
fn authorized_release_fixture() -> AuthorizedReleaseFixture {
    let org = OrgId::new();
    let hash = format!("sha256:{}", "a".repeat(64));
    let response = FindTemplateReleaseResponse {
        authorized_org_id: Some(org.to_string()),
        release: Some(TemplateRelease {
            template_name: "base".into(),
            runtime: DEFAULT_RUNTIME.into(),
            hash: hash.clone(),
            ..Default::default()
        }),
        ..Default::default()
    };
    AuthorizedReleaseFixture {
        org,
        hash,
        response,
    }
}

/// A lookup of `base` by digest, or by tag when `hash` is empty, naming no
/// environment.
fn lookup(hash: &str) -> ReleaseLookup<'_> {
    ReleaseLookup {
        name: "base",
        req_hash: hash,
        req_tag: "",
        environment: None,
    }
}

#[rstest::rstest]
fn scoped_release_response_must_acknowledge_the_org_and_exact_release(
    authorized_release_fixture: AuthorizedReleaseFixture,
) {
    let AuthorizedReleaseFixture {
        org,
        hash,
        response: valid,
    } = authorized_release_fixture;
    assert_eq!(
        parse_release_response(lookup(&hash), Some(org), false, valid.clone())
            .unwrap()
            .hash,
        hash
    );
    let mut legacy_response = valid.clone();
    legacy_response.authorized_org_id = None;
    for requested_hash in ["", hash.as_str()] {
        let release =
            parse_release_response(lookup(requested_hash), None, false, legacy_response.clone())
                .expect("unscoped callers accept releases from an older ClusterApi");
        assert_eq!(release.hash, hash);
    }

    let mut generic = legacy_response.clone();
    generic.template_visibility = TemplateVisibility::Generic.into();
    assert!(matches!(
        parse_release_response(lookup(&hash), None, true, generic.clone()),
        Err(FindReleaseError::InvalidResponse)
    ));
    generic.generic_authorized = true;
    parse_release_response(lookup(&hash), None, true, generic)
        .expect("generic-only catalog acknowledgement permits prefetch");

    for mutation in 0..6 {
        let mut response = valid.clone();
        match mutation {
            0 => response.authorized_org_id = None,
            1 => response.authorized_org_id = Some(OrgId::new().to_string()),
            2 => response.release.as_mut().unwrap().hash = format!("sha256:{}", "b".repeat(64)),
            3 => response.release.as_mut().unwrap().template_name = "other".into(),
            4 => response.release.as_mut().unwrap().runtime = "other".into(),
            5 => response.release = None,
            _ => unreachable!(),
        }
        assert!(matches!(
            parse_release_response(lookup(&hash), Some(org), false, response),
            Err(FindReleaseError::InvalidResponse)
        ));
    }
}
use pplx_space_artifact_model::TEMPLATE_ROOTFS_ZSTD_FILE;

#[test]
fn volmgr_admission_rejection_is_retryable() {
    let status = Status::resource_exhausted("pull admission limit reached");

    let disposition = pull_status_disposition(&status);

    assert_eq!(disposition, PullStatusDisposition::Retryable);
}

#[test]
fn downstream_status_classification_preserves_permanent_failures() {
    let cluster_status = Status::permission_denied("cluster metadata access denied");
    let FindReleaseError::Status(cluster_status) = classify_find_release_status(cluster_status)
    else {
        panic!("permanent cluster status must be preserved");
    };
    assert_eq!(cluster_status.code(), tonic::Code::PermissionDenied);

    let volume_status = Status::failed_precondition("object store is misconfigured");
    assert_eq!(
        pull_status_disposition(&volume_status),
        PullStatusDisposition::Failed
    );
}

#[test]
fn replicated_pull_prefers_retryable_failure_regardless_of_uri_order() {
    for (first, second) in [
        (
            PullFailure::StorageUnavailable,
            PullFailure::StorageObjectMissing,
        ),
        (
            PullFailure::StorageObjectMissing,
            PullFailure::StorageUnavailable,
        ),
    ] {
        assert_eq!(
            prefer_retryable_failure(first, second),
            PullFailure::StorageUnavailable
        );
    }

    let permanent = Status::permission_denied("replica access denied");
    assert!(matches!(
        finish_pull_failures(PullFailure::StorageObjectMissing, Some(permanent)),
        PullError::Failed(status) if status.code() == tonic::Code::PermissionDenied
    ));
    assert!(matches!(
        finish_pull_failures(
            PullFailure::StorageUnavailable,
            Some(Status::permission_denied("replica access denied"))
        ),
        PullError::Failure(PullFailure::StorageUnavailable)
    ));
}

#[test]
fn template_control_requests_use_protected_priority() {
    let metadata = build_pull_file_request(
        "template:seed".to_string(),
        "s3://bucket/metadata.json".to_string(),
        "/cache/metadata.json".to_string(),
        PullOptions::control("metadata"),
    );
    let manifest = build_pull_file_request(
        "template:seed".to_string(),
        "s3://bucket/manifest.json".to_string(),
        "/cache/manifest.json".to_string(),
        PullOptions::control("manifest"),
    );
    let rootfs = build_pull_file_request(
        "template:seed".to_string(),
        "s3://bucket/rootfs.ext4.zst".to_string(),
        "/cache/rootfs.ext4.zst".to_string(),
        PullOptions::bulk("rootfs_zstd", true),
    );

    assert_eq!(metadata.priority, RESTORE_PRIORITY);
    assert_eq!(manifest.priority, RESTORE_PRIORITY);
    assert_eq!(rootfs.priority, 0);
}

#[test]
fn retryable_outcome_preserves_status_for_coalesced_callers() {
    let mut status = Status::resource_exhausted("pull admission limit reached");
    status
        .metadata_mut()
        .insert("x-space-retry-after-ms", "250".parse().unwrap());
    let outcome = PullOutcome::Retryable(status);

    let restored = PullOutcomeSnapshot::from(&outcome).into_outcome();

    let PullOutcome::Retryable(status) = restored else {
        panic!("expected retryable pull outcome");
    };
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(status.message(), "pull admission limit reached");
    assert_eq!(
        status.metadata().get("x-space-retry-after-ms").unwrap(),
        "250"
    );
}

#[test]
fn lookup_tag_returns_req_tag_or_default() {
    // req_tag is used when set.
    assert_eq!(lookup_tag("v1"), "v1");
    assert_eq!(lookup_tag("latest"), "latest");
    assert_eq!(lookup_tag("prod"), "prod");
    // Empty falls back to "latest".
    assert_eq!(lookup_tag(""), "latest");
}

/// `do_pull` must refuse to start when the build's row is in
/// `state='deleting'`. Without this guard, an
/// on-demand pull racing eviction would write artifacts the
/// eviction is about to delete (and its upsert would either
/// no-op or resurrect the doomed row depending on which fix
/// is in place).
#[tokio::test]
async fn do_pull_aborts_early_when_build_is_marked_deleting() {
    let conn = crate::db::test_conn();
    let hash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    crate::db::upsert_build(
        &conn,
        &crate::db::BuildUpsert {
            name: "seed",
            content_hash: hash,
            cache_partition: crate::db::TemplateCachePartition::Legacy,
            build_date: "2026-01-01T00:00:00Z",
            manifest_json: "{}",
            runtime: "fc",
            arch: "aarch64",
            artifact_size_bytes: 100,
            state: "ready",
        },
    )
    .unwrap();
    // Eviction Phase 1: flip to deleting.
    crate::db::mark_build_deleting_for_test(
        &conn,
        "seed",
        hash,
        crate::db::TemplateCachePartition::Legacy,
    );
    let db = crate::db::SharedConnection::new(conn);

    // `storage_uris` is empty; the early-abort check fires
    // before the storage-iteration loop so an empty list is
    // fine here. If the guard wasn't in place, do_pull would
    // proceed to the "no usable storage" failure with a
    // different reason.
    let outcome = do_pull(
        db,
        ResolvedPull {
            name: "seed",
            content_hash: hash,
            environment: None,
            served_environment: None,
        },
        &[],
        &[],
        None,
        RootfsBackingPolicy::Inherit,
    )
    .await;
    match outcome {
        Err(PullError::Failure(failure)) => {
            assert_eq!(failure, PullFailure::EvictionInProgress);
        }
        other => panic!("expected eviction-in-progress failure, got {other:?}"),
    }
}

#[tokio::test]
async fn do_pull_treats_empty_storage_locations_as_local_only_uncached() {
    let conn = crate::db::test_conn();
    let db = crate::db::SharedConnection::new(conn);
    let hash = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    let outcome = do_pull(
        db,
        ResolvedPull {
            name: "seed",
            content_hash: hash,
            environment: None,
            served_environment: None,
        },
        &[],
        &[],
        None,
        RootfsBackingPolicy::Inherit,
    )
    .await;

    match outcome {
        Err(PullError::Failure(failure)) => {
            assert_eq!(failure, PullFailure::NoStorageLocations);
        }
        other => panic!("expected no-storage-locations failure, got {other:?}"),
    }
}

#[tokio::test]
async fn pull_flight_publishes_result_to_waiters_and_cleans_map() {
    let puller = VolumePuller::new();
    let key = PullKey::new("app-runtime", "sha256:test");
    let flight = Arc::new(InFlightPull::default());
    puller
        .in_flight
        .lock()
        .unwrap()
        .insert(key.clone(), Arc::clone(&flight));
    let guard = PullFlightGuard::new(key, Arc::clone(&flight), Arc::clone(&puller.in_flight));

    let waiter_flight = Arc::clone(&flight);
    let waiter = tokio::spawn(async move { waiter_flight.wait_for_result().await });
    tokio::task::yield_now().await;

    guard.finish(PullTaskResult {
        outcome: PullOutcomeSnapshot::Materialized,
        path: PullPath::FreshPull,
        required: None,
    });

    let result = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("waiter must be notified")
        .expect("waiter task must finish")
        .expect("owner must publish a result");
    assert!(matches!(result.outcome, PullOutcomeSnapshot::Materialized));
    assert_eq!(result.path, PullPath::FreshPull);
    assert!(
        puller.in_flight.lock().unwrap().is_empty(),
        "finished flight must be removed from the in-flight map"
    );
}

#[tokio::test]
async fn pull_flight_drop_notifies_waiters_without_result() {
    let puller = VolumePuller::new();
    let key = PullKey::new("app-runtime", "sha256:test");
    let flight = Arc::new(InFlightPull::default());
    puller
        .in_flight
        .lock()
        .unwrap()
        .insert(key.clone(), Arc::clone(&flight));
    let guard = PullFlightGuard::new(
        key.clone(),
        Arc::clone(&flight),
        Arc::clone(&puller.in_flight),
    );

    let waiter_flight = Arc::clone(&flight);
    let waiter = tokio::spawn(async move { waiter_flight.wait_for_result().await });
    tokio::task::yield_now().await;

    drop(guard);

    let result = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("waiter must be notified")
        .expect("waiter task must finish");
    assert!(
        result.is_none(),
        "dropped owner must not strand waiters behind an absent result"
    );
    assert!(
        puller.in_flight.lock().unwrap().is_empty(),
        "dropped owner must remove the stale flight"
    );
    let (_flight, started) = puller.start_or_join_flight(key);
    assert!(started, "next caller must be able to become the owner");
}

#[test]
fn coalesced_materialized_result_is_tagged_and_counted() {
    let mut result = PullTaskResult {
        outcome: PullOutcomeSnapshot::Materialized,
        path: PullPath::FreshPull,
        required: None,
    };

    assert!(result.mark_coalesced_if_materialized());
    assert_eq!(result.path, PullPath::Coalesced);
    assert_eq!(
        outcome_label(&result.outcome.clone().into_outcome(), result.path),
        "coalesced"
    );
}

#[test]
fn coalesced_non_materialized_result_keeps_owner_path() {
    for outcome in [
        PullOutcomeSnapshot::ClassifiedFailure(PullFailure::ClusterMetadataMissing),
        PullOutcomeSnapshot::HashMismatch(Status::internal("boom")),
    ] {
        let mut result = PullTaskResult {
            outcome,
            path: PullPath::FreshPull,
            required: None,
        };

        assert!(!result.mark_coalesced_if_materialized());
        assert_eq!(result.path, PullPath::FreshPull);
    }
}

#[test]
fn start_or_join_flight_coalesces_same_key() {
    let puller = VolumePuller::new();
    let key = PullKey::new("app-runtime", "sha256:test");

    let (first, first_started) = puller.start_or_join_flight(key.clone());
    let (second, second_started) = puller.start_or_join_flight(key);

    assert!(first_started);
    assert!(!second_started);
    assert!(
        Arc::ptr_eq(&first, &second),
        "same key must join the existing flight"
    );
}

fn storage(bucket: &str, key_prefix: &str, region: &str) -> StorageUri {
    StorageUri {
        bucket: bucket.to_string(),
        key_prefix: key_prefix.to_string(),
        region: region.to_string(),
        endpoint: None,
        path_style: false,
    }
}

#[test]
fn build_object_uri_handles_prefix_with_and_without_slashes() {
    // Plain prefix, no trailing slash.
    assert_eq!(
        build_object_uri(&storage("b", "p", "us-east-2"), "metadata.json"),
        "s3://b/p/metadata.json?region=us-east-2",
    );
    // Surrounding slashes on the prefix are trimmed so we don't emit
    // `s3://b//p//file`.
    assert_eq!(
        build_object_uri(&storage("b", "/p/", "us-east-2"), "manifest.json"),
        "s3://b/p/manifest.json?region=us-east-2",
    );
    // Empty prefix puts the file at the bucket root with no leading "/".
    assert_eq!(
        build_object_uri(&storage("b", "", "us-east-2"), "rootfs.ext4.zst"),
        "s3://b/rootfs.ext4.zst?region=us-east-2",
    );
}

#[test]
fn build_object_uri_percent_encodes_reserved_chars() {
    // psi-review-bot flagged: a future cluster registrar that emits
    // an endpoint with `&`, `?`, `#`, or whitespace would otherwise
    // produce a URI that vol-mgr's StorageUri::parse rejects (split
    // on the wrong `&`, or premature query/fragment boundary). The
    // function must percent-encode those characters so the
    // registration round-trips cleanly. The `:` and `/` in normal
    // endpoints pass through.
    let s = StorageUri::parse(
        "s3://b/p?region=us east 2&endpoint=https://minio:9000?foo=bar%26baz=qux&path_style=true",
    )
    .expect("storage URI must parse");
    let uri = build_object_uri(&s, "rootfs.ext4.zst");
    // Region: space encoded.
    assert!(
        uri.contains("region=us%20east%202"),
        "region whitespace must be percent-encoded: {uri}"
    );
    // Endpoint: `?` and the percent escape for `&` are protected from the
    // outer query parser. We don't escape `=` because the parser only
    // splits on the first `=` of each pair, so embedded `=` in values
    // survives.
    assert!(
        uri.contains("%3F"),
        "endpoint '?' must be percent-encoded: {uri}"
    );
    assert!(
        uri.contains("%2526"),
        "endpoint '&' escape must be protected: {uri}"
    );
    // The `:` and `/` in the endpoint pass through untouched.
    assert!(
        uri.contains("https://minio:9000"),
        "endpoint scheme/host should pass through: {uri}"
    );
    // And the resulting URI must still round-trip through
    // StorageUri::parse — that's the real contract. `=` is not
    // encoded (the parser uses split_once which only consumes the
    // first `=`), so embedded `=` survives untouched.
    let parsed = StorageUri::parse(&uri).expect("round-trip parse must succeed");
    assert_eq!(
        parsed.endpoint.as_deref(),
        Some("https://minio:9000%3Ffoo=bar%2526baz=qux")
    );
    // (Vol-mgr at the receiving end is responsible for decoding the
    // value back if it needs the literal endpoint URL; for our
    // purposes the round-trip preserving the encoded form is enough.)
    assert_eq!(parsed.region, "us%20east%202");
}

#[test]
fn build_object_uri_includes_endpoint_and_path_style() {
    let s =
        StorageUri::parse("s3://b/p?region=us-east-2&endpoint=https://minio:9000&path_style=true")
            .expect("storage URI must parse");
    assert_eq!(
        build_object_uri(&s, "metadata.json"),
        "s3://b/p/metadata.json?region=us-east-2&endpoint=https://minio:9000&path_style=true",
    );
}

/// Build the file shape `try_pull_from` would leave behind right before
/// the DB upsert: all four artifacts present in `digest_dir`, with an
/// unnormalized manifest (the worst case — a cancellation between
/// rootfs.ext4 rename and the atomic manifest re-write).
async fn populate_orphaned_digest_dir(digest_dir: &Path) {
    tokio::fs::write(digest_dir.join("metadata.json"), br#"{"arch":"aarch64"}"#)
        .await
        .unwrap();
    // Raw, pre-normalize manifest — missing the fields
    // normalize_template_manifest injects.
    tokio::fs::write(
        digest_dir.join("manifest.json"),
        br#"{"runtime":"fc","build_date":"2026-05-19T00:00:00Z"}"#,
    )
    .await
    .unwrap();
    tokio::fs::write(
        digest_dir.join(TEMPLATE_ROOTFS_FILE),
        b"decompressed rootfs bytes (test fixture)",
    )
    .await
    .unwrap();
    tokio::fs::write(
        digest_dir.join(TEMPLATE_ROOTFS_ZSTD_FILE),
        b"zstd bytes (test fixture)",
    )
    .await
    .unwrap();
}

#[test]
fn build_manifest_pull_plan_dedups_zst_pair() {
    use pplx_space_template_manifest::{
        TemplateManifest, TemplateManifestCompression, TemplateManifestFile,
    };

    let storage =
        StorageUri::parse("s3://b/templates/seed/sha256:abc?region=us-east-2&path_style=false")
            .expect("storage URI must parse");

    // New-format manifest: both rootfs.ext4 and rootfs.ext4.zst listed.
    let mut new_format = TemplateManifest {
        bootable_artifact: "rootfs.ext4".to_string(),
        ..Default::default()
    };
    new_format.files.insert(
        "rootfs.ext4".to_string(),
        TemplateManifestFile {
            digest: "sha256:abc".to_string(),
            size: Some(1024),
            compression: None,
        },
    );
    new_format.files.insert(
        "rootfs.ext4.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:def".to_string(),
            size: Some(256),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );
    let plan = build_manifest_pull_plan(&new_format, &storage, "/space/cache/templates/seed/h");
    assert_eq!(
        plan.len(),
        1,
        "dedup must drop rootfs.ext4 when the .zst sibling is present"
    );
    assert_eq!(plan[0].manifest_key, "rootfs.ext4.zst");
    assert!(
        plan[0].raw,
        "compressed entries must pull with raw=true so vol-mgr doesn't transparently decompress"
    );

    // Legacy manifest: only rootfs.ext4.
    let mut legacy = TemplateManifest {
        bootable_artifact: "rootfs.ext4".to_string(),
        ..Default::default()
    };
    legacy.files.insert(
        "rootfs.ext4".to_string(),
        TemplateManifestFile {
            digest: "sha256:abc".to_string(),
            size: Some(1024),
            compression: None,
        },
    );
    let plan = build_manifest_pull_plan(&legacy, &storage, "/space/cache/templates/seed/h");
    assert_eq!(
        plan.len(),
        1,
        "legacy manifest yields a single uncompressed entry"
    );
    assert_eq!(plan[0].manifest_key, "rootfs.ext4");
    assert!(
        !plan[0].raw,
        "uncompressed entries must pull with raw=false"
    );
}

#[test]
fn build_manifest_pull_plan_handles_multiple_files_and_pairs() {
    // Forward-compat: when manifests start listing files beyond the
    // rootfs, the pull plan must (a) include every standalone file
    // and (b) apply the dedup rule to every `(X, X.zst)` pair, not
    // just the rootfs pair.
    use pplx_space_template_manifest::{
        TemplateManifest, TemplateManifestCompression, TemplateManifestFile,
    };

    let storage =
        StorageUri::parse("s3://b/templates/seed/sha256:abc?region=us-east-2&path_style=false")
            .expect("storage URI must parse");

    let mut manifest = TemplateManifest {
        bootable_artifact: "rootfs.ext4".to_string(),
        ..Default::default()
    };
    // Rootfs + its zstd sibling.
    manifest.files.insert(
        "rootfs.ext4".to_string(),
        TemplateManifestFile {
            digest: "sha256:rootfs".to_string(),
            size: Some(1024),
            compression: None,
        },
    );
    manifest.files.insert(
        "rootfs.ext4.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:rootfs-zst".to_string(),
            size: Some(256),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );
    // A second compressed pair, e.g. an extra config blob.
    manifest.files.insert(
        "extra-config.json".to_string(),
        TemplateManifestFile {
            digest: "sha256:cfg".to_string(),
            size: Some(512),
            compression: None,
        },
    );
    manifest.files.insert(
        "extra-config.json.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:cfg-zst".to_string(),
            size: Some(128),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );
    // A standalone file with no compressed counterpart.
    manifest.files.insert(
        "kernel".to_string(),
        TemplateManifestFile {
            digest: "sha256:kern".to_string(),
            size: Some(2048),
            compression: None,
        },
    );

    let plan = build_manifest_pull_plan(&manifest, &storage, "/dir");
    let keys: std::collections::HashSet<String> =
        plan.iter().map(|e| e.manifest_key.clone()).collect();
    assert_eq!(
        plan.len(),
        3,
        "expected 3 entries after dedup, got {plan:?}"
    );
    assert!(
        keys.contains("rootfs.ext4.zst"),
        "rootfs.ext4 must dedup to its .zst sibling"
    );
    assert!(
        keys.contains("extra-config.json.zst"),
        "extra-config.json must dedup to its .zst sibling"
    );
    assert!(
        keys.contains("kernel"),
        "standalone files with no .zst sibling must pull as-is"
    );
    assert!(
        !keys.contains("rootfs.ext4"),
        "uncompressed rootfs entry must not appear when its .zst sibling is listed"
    );
    assert!(
        !keys.contains("extra-config.json"),
        "uncompressed config entry must not appear when its .zst sibling is listed"
    );
}

#[test]
fn build_decompress_targets_pairs_every_zst_with_its_sibling() {
    // Symmetric to `build_manifest_pull_plan_handles_multiple_files_and_pairs`:
    // every `.zst` whose sibling is in the manifest becomes one
    // decompress target, regardless of whether it's the rootfs.
    use pplx_space_template_manifest::{
        TemplateManifest, TemplateManifestCompression, TemplateManifestFile,
    };

    let mut manifest = TemplateManifest {
        bootable_artifact: "rootfs.ext4".to_string(),
        ..Default::default()
    };
    // Rootfs pair.
    manifest.files.insert(
        "rootfs.ext4".to_string(),
        TemplateManifestFile {
            digest: "sha256:rootfs".to_string(),
            size: Some(1024),
            compression: None,
        },
    );
    manifest.files.insert(
        "rootfs.ext4.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:rootfs-zst".to_string(),
            size: Some(256),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );
    // Extra config pair.
    manifest.files.insert(
        "extra-config.json".to_string(),
        TemplateManifestFile {
            digest: "sha256:cfg".to_string(),
            size: Some(512),
            compression: None,
        },
    );
    manifest.files.insert(
        "extra-config.json.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:cfg-zst".to_string(),
            size: Some(128),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );
    // A .zst with NO uncompressed sibling — should be skipped
    // (nothing to materialize, the manifest didn't ask).
    manifest.files.insert(
        "orphan.bin.zst".to_string(),
        TemplateManifestFile {
            digest: "sha256:orphan".to_string(),
            size: Some(64),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );

    let targets = build_decompress_targets(&manifest, "/dir");
    let names: std::collections::HashSet<String> = targets
        .iter()
        .map(|t| t.uncompressed_name.clone())
        .collect();
    assert_eq!(
        targets.len(),
        2,
        "expected 2 decompress pairs, got {targets:?}"
    );
    assert!(names.contains("rootfs.ext4"));
    assert!(names.contains("extra-config.json"));
    // Each target must carry the expected digest for both sides: the
    // compressed bytes and the rehashed expanded bytes are each
    // verified against them during materialization.
    for t in &targets {
        assert!(
            !t.expected_uncompressed_digest.is_empty(),
            "expected_uncompressed_digest must propagate from manifest.files"
        );
        assert!(
            !t.expected_compressed_digest.is_empty(),
            "expected_compressed_digest must propagate from manifest.files"
        );
    }
}

#[test]
fn manifest_digest_check_requires_both_digests_and_rootfs_release_match() {
    let rootfs_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let compressed_digest =
        "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let rootfs_target = DecompressTarget {
        uncompressed_name: TEMPLATE_ROOTFS_FILE.to_string(),
        compressed_path: "/dir/rootfs.ext4.zst".to_string(),
        uncompressed_path: "/dir/rootfs.ext4".to_string(),
        expected_uncompressed_digest: rootfs_digest.to_string(),
        expected_compressed_digest: compressed_digest.to_string(),
    };
    check_manifest_digests_for_target(&rootfs_target, TEMPLATE_ROOTFS_FILE, rootfs_digest)
        .expect("matching rootfs manifest digest passes the manifest check");

    let mismatch = check_manifest_digests_for_target(
        &rootfs_target,
        TEMPLATE_ROOTFS_FILE,
        "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
    )
    .expect_err("rootfs manifest digest must match resolved release hash");
    assert!(matches!(
        mismatch,
        PullError::HashMismatch {
            expected,
            actual
        } if expected == "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
            && actual == rootfs_digest
    ));

    let missing_uncompressed = DecompressTarget {
        expected_uncompressed_digest: String::new(),
        ..rootfs_target.clone()
    };
    assert!(matches!(
        check_manifest_digests_for_target(
            &missing_uncompressed,
            TEMPLATE_ROOTFS_FILE,
            rootfs_digest
        ),
        Err(PullError::Failure(PullFailure::ManifestDigestMissing))
    ));

    let missing_compressed = DecompressTarget {
        expected_compressed_digest: String::new(),
        ..rootfs_target.clone()
    };
    assert!(matches!(
        check_manifest_digests_for_target(&missing_compressed, TEMPLATE_ROOTFS_FILE, rootfs_digest),
        Err(PullError::Failure(
            PullFailure::ManifestCompressedDigestMissing
        ))
    ));

    let non_rootfs_target = DecompressTarget {
        uncompressed_name: "extra-config.json".to_string(),
        ..rootfs_target
    };
    check_manifest_digests_for_target(&non_rootfs_target, TEMPLATE_ROOTFS_FILE, rootfs_digest)
        .expect("a non-rootfs pair is not compared with the release hash");
}

#[test]
fn recovery_normalizes_manifest_before_db_commit() {
    // Disk-recovery's old behavior stored whatever manifest.json was on
    // disk straight into the DB. If a cancellation lands between the
    // rootfs.ext4 rename and the atomic manifest re-write, the on-disk
    // manifest is the raw object vol-mgr wrote — missing the fields
    // normalize_template_manifest injects (`content_hash`,
    // `bootable_artifact`, `files["rootfs.ext4"]`). The fix re-runs
    // normalization on recovery so the DB row carries the same shape
    // a fresh pull would have committed.
    let raw_manifest = pplx_space_template_manifest::TemplateManifest {
        runtime: "fc".to_string(),
        ..Default::default()
    };
    let metadata = pplx_space_template_manifest::TemplateMetadata {
        arch: Some("aarch64".to_string()),
        ..Default::default()
    };

    let normalized = crate::service::normalize_template_manifest(
        raw_manifest,
        "seed",
        "sha256:abc123",
        &metadata,
        4096,
        None,
    )
    .unwrap();

    assert_eq!(
        normalized.name, "seed",
        "name must be injected on recovery normalization"
    );
    assert_eq!(
        normalized.content_hash, "sha256:abc123",
        "content_hash must be injected on recovery normalization"
    );
    assert_eq!(
        normalized.bootable_artifact, TEMPLATE_ROOTFS_FILE,
        "bootable_artifact must be injected on recovery normalization"
    );
    let rootfs_entry = normalized
        .files
        .get(TEMPLATE_ROOTFS_FILE)
        .expect("files[rootfs.ext4] must be present on recovery normalization");
    assert_eq!(
        rootfs_entry.digest, "sha256:abc123",
        "files[rootfs.ext4].digest must be injected on recovery normalization"
    );
    assert_eq!(
        rootfs_entry.size,
        Some(4096),
        "files[rootfs.ext4].size must reflect on-disk rootfs.ext4 length"
    );
    // We don't have decompress stats on recovery, so the .zst entry is
    // intentionally absent.
    assert!(
        !normalized.files.contains_key(TEMPLATE_ROOTFS_ZSTD_FILE),
        "rootfs.ext4.zst entry must be absent without decompress stats"
    );
    // `TemplateManifest`'s derived `Default` leaves `config: Null`
    // (serde_json::Value's Default is Null). The pre-typing helper
    // patched this to `{}` so the on-disk manifest stayed consistent
    // across writers; pin that behavior so the typed normalize keeps
    // matching what `serde_json::to_string_pretty` would have emitted.
    assert!(
        matches!(&normalized.config, serde_json::Value::Object(o) if o.is_empty()),
        "null/default config must normalize to {{}} on recovery, got {:?}",
        normalized.config
    );
}

#[test]
fn normalize_patches_explicit_null_config_to_empty_object() {
    // A wire manifest carrying `"config": null` deserializes to
    // `Value::Null`; without the null→{} patch the round-trip would
    // re-emit `"config": null` and the seed-register on-disk shape
    // would drift from the pre-typing one.
    let raw_manifest = pplx_space_template_manifest::TemplateManifest {
        config: serde_json::Value::Null,
        ..Default::default()
    };
    let metadata = pplx_space_template_manifest::TemplateMetadata::default();
    let normalized = crate::service::normalize_template_manifest(
        raw_manifest,
        "seed",
        "sha256:abc",
        &metadata,
        4096,
        None,
    )
    .unwrap();
    let json = serde_json::to_string(&normalized).unwrap();
    assert!(
        json.contains("\"config\":{}"),
        "null config must normalize to empty object on the wire: {json}"
    );
}

#[test]
fn normalize_rejects_conflicting_execution_metadata() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::RuntimeVersion;
    use pplx_space_execution_spec::{
        ExecutionMetadata, GuestOperatingSystem, GuestPlatform, RuntimeIdentity, RuntimeKind,
    };

    let metadata_execution = ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]);
    let manifest_execution = ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: RuntimeVersion::parse("1.16.0").unwrap(),
        },
        GuestPlatform {
            os: GuestOperatingSystem::Linux,
            architecture: Arch::Aarch64,
        },
        metadata_execution.state_format().cloned(),
        vec![],
    )
    .unwrap();
    let mut raw_manifest = pplx_space_template_manifest::TemplateManifest::default();
    raw_manifest.set_execution_metadata(manifest_execution);
    let metadata = pplx_space_template_manifest::TemplateMetadata {
        schema_version: Some(pplx_space_template_manifest::TEMPLATE_METADATA_SCHEMA_VERSION),
        execution: Some(metadata_execution),
        arch: Some("aarch64".to_string()),
        ..Default::default()
    };

    let error = crate::service::normalize_template_manifest(
        raw_manifest,
        "seed",
        "sha256:abc",
        &metadata,
        4096,
        None,
    )
    .unwrap_err();

    assert!(matches!(
        error,
        crate::service::NormalizeTemplateManifestError::ExecutionMismatch
    ));
}

#[tokio::test]
async fn hash_mismatch_cleanup_removes_digest_dir() {
    // Hash mismatch is the cluster-metadata-vs-S3 inconsistency signal.
    // The bad bytes have already been atomically renamed onto
    // rootfs.ext4 by `decompress_rootfs` before we hash-verify, so the
    // cleanup MUST clear the dir before returning `HashMismatch`: a dir
    // left without a row blocks every later pull of the build until
    // startup recovery drops it.
    let tmp = tempfile::tempdir().unwrap();
    let digest_dir = tmp.path().join("digest");
    tokio::fs::create_dir_all(&digest_dir).await.unwrap();
    populate_orphaned_digest_dir(&digest_dir).await;
    assert!(digest_dir.join(TEMPLATE_ROOTFS_FILE).exists());

    // Simulate the cleanup that runs on hash mismatch in
    // try_pull_from. In production this goes through
    // node-manager's BtrfsDeleteTemplateSubvolume RPC; the local
    // sync helper is what nodemgr's handler effectively runs
    // on the privileged side and is what we exercise here in
    // tests (no nodemgr running in this unit-test context).
    cleanup_digest_dir_sync(&digest_dir).unwrap();

    assert!(!digest_dir.exists());
}

/// A failed storage location's build dir is gone before the next location's
/// attempt starts, since a pull refuses a build dir that exists when it
/// starts. The cleanup the guard spawns lands in the attempt's slot and the
/// failover loop waits for it. With no node-manager here, the guard removes
/// the dir locally, as its fallback does.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_location_s_cleanup_finishes_before_the_next_attempt() {
    let tmp = tempfile::tempdir().unwrap();
    let content_hash = format!("sha256:{}", "e".repeat(64));
    let digest_dir = tmp.path().join("seed").join(&content_hash);
    tokio::fs::create_dir_all(&digest_dir).await.unwrap();
    populate_orphaned_digest_dir(&digest_dir).await;
    let slot = PullCleanupSlot::default();

    let mut guard = PullCleanupGuard::new("seed", &content_hash, &digest_dir, &slot);
    guard.remove = |_, _, dir| {
        Box::pin(async move {
            cleanup_digest_dir_local_fallback(dir).await.unwrap();
        })
    };
    drop(guard);
    slot.finish().await;

    assert!(!digest_dir.exists());
    // Nothing left to wait for.
    slot.finish().await;
}

/// A pull whose node-manager subvolume create fails, as when node-manager's
/// socket can't be reached in time, installs a plain build dir only where the
/// cache is positively not btrfs. On a btrfs cache, or one whose filesystem
/// couldn't be read, it fails retryably and leaves no build dir, so no build
/// is committed that every btrfs-send restore on the node would reject as its
/// parent, and the caller's retry pulls the digest again. Finalize refuses a
/// plain build dir it finds on such a cache the same way, rather than letting
/// the pull commit it.
#[rstest::rstest]
#[case::btrfs(CacheFilesystem::Btrfs, false)]
#[case::unknown(CacheFilesystem::Unknown("statfs failed".into()), false)]
#[case::not_btrfs(CacheFilesystem::NotBtrfs, true)]
#[tokio::test]
async fn a_failed_subvolume_create_installs_a_plain_build_dir_only_off_btrfs(
    #[case] cache_filesystem: CacheFilesystem,
    #[case] plain_dir_expected: bool,
) {
    let root = tempfile::tempdir().unwrap();
    let content_hash = format!("sha256:{}", "f".repeat(64));
    let digest_dir = root.path().join("seed").join(&content_hash);
    let unreachable = Err(crate::btrfs_via_nodemgr::BtrfsViaNodemgrError::Connect(
        "timed out".into(),
    ));

    let created = create_build_dir(
        "seed",
        &content_hash,
        digest_dir.to_str().unwrap(),
        &cache_filesystem,
        unreachable,
    )
    .await;

    match created {
        Ok(()) => assert!(
            plain_dir_expected,
            "installed a plain dir on {cache_filesystem}"
        ),
        Err(PullError::Retryable(status)) => {
            assert!(
                !plain_dir_expected,
                "refused a plain dir on {cache_filesystem}"
            );
            assert_eq!(status.code(), tonic::Code::Unavailable);
        }
        Err(other) => panic!("unexpected pull error on {cache_filesystem}: {other}"),
    }
    assert_eq!(digest_dir.is_dir(), plain_dir_expected);
    let refusal =
        plain_build_dir_refusal("seed", &content_hash, &cache_filesystem, "needs subvolume");
    assert_eq!(
        matches!(refusal, Some(PullError::Retryable(_))),
        !plain_dir_expected
    );
}

/// A build dir on disk without a catalog row, laid out under `root` in
/// `partition` as recovery keeps one.
async fn place_rowless_build_dir(
    root: &Path,
    content_hash: &str,
    partition: &TemplateCachePartition,
) -> PathBuf {
    let dir = root
        .join("seed")
        .join(partition.build_dir_name(content_hash));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    for file in ["manifest.json", "metadata.json", TEMPLATE_ROOTFS_FILE] {
        tokio::fs::write(dir.join(file), b"kept").await.unwrap();
    }
    dir
}

async fn assert_untouched(dir: &Path) {
    for file in ["manifest.json", "metadata.json", TEMPLATE_ROOTFS_FILE] {
        assert_eq!(tokio::fs::read(dir.join(file)).await.unwrap(), b"kept");
    }
}

/// The manifest of a release bound to `partition`'s environment, or an
/// unbound one for the legacy partition, as the partition probe reads it.
fn probed_manifest(partition: &TemplateCachePartition) -> Vec<u8> {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::ExecutionMetadata;
    use pplx_space_template_manifest::TemplateManifest;
    let mut manifest = TemplateManifest::default();
    if let Some(environment) = partition.environment() {
        manifest.set_execution_metadata(
            ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![])
                .with_environment(environment),
        );
    }
    serde_json::to_vec(&manifest).unwrap()
}

/// A pull whose release probes to the partition of a build dir that's on
/// disk without a catalog row refuses retryably and leaves the dir as it
/// found it: it neither adopts the dir nor downloads into it, whichever
/// partition that is.
#[rstest::rstest]
#[case::legacy(false)]
#[case::twin(true)]
#[tokio::test]
async fn a_pull_refuses_a_rowless_build_dir_and_deletes_nothing(#[case] twin: bool) {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::EnvironmentReference;
    let root = tempfile::tempdir().unwrap();
    let content_hash = format!("sha256:{}", "c".repeat(64));
    let partition = if twin {
        TemplateCachePartition::Environment(EnvironmentReference::new(Digest::sha256([2; 32])))
    } else {
        TemplateCachePartition::Legacy
    };
    let dir = place_rowless_build_dir(root.path(), &content_hash, &partition).await;

    let probed = release_partition(&probed_manifest(&partition), b"{}").unwrap();
    assert_eq!(probed, partition);
    let refusal = probed_partition_refusal(root.path(), "seed", &content_hash, probed)
        .expect("the pull refuses its own partition's rowless dir");

    assert_eq!(
        refusal,
        rowless_build_dir_refusal("seed", &content_hash, partition)
    );
    assert_untouched(&dir).await;
}

/// The probe-time refusal is scoped to the probed partition: a build dir
/// without a row in another partition of the digest, such as a twin recovery
/// keeps rowless because it can't read its manifest, doesn't refuse a pull
/// that probes to the legacy partition. Driving the whole pull past that check
/// needs a volume manager, which these tests don't serve.
#[tokio::test]
async fn a_rowless_dir_in_another_partition_does_not_block_a_pull() {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::EnvironmentReference;
    let root = tempfile::tempdir().unwrap();
    let content_hash = format!("sha256:{}", "d".repeat(64));
    let twin =
        TemplateCachePartition::Environment(EnvironmentReference::new(Digest::sha256([2; 32])));
    place_rowless_build_dir(root.path(), &content_hash, &twin).await;

    let probed =
        release_partition(&probed_manifest(&TemplateCachePartition::Legacy), b"{}").unwrap();
    assert_eq!(probed, TemplateCachePartition::Legacy);
    assert_eq!(
        probed_partition_refusal(root.path(), "seed", &content_hash, probed),
        None
    );
    assert_eq!(
        probed_partition_refusal(root.path(), "seed", &content_hash, twin),
        Some(rowless_build_dir_refusal("seed", &content_hash, twin))
    );
}

/// A credential that can write the artifact prefix can replace the compressed
/// rootfs and keep the manifest's declared expanded digest equal to the
/// release hash. The bytes that would boot must be rehashed and refused, and
/// they must never reach the rootfs path, where a refusal that published
/// first would leave unverified bytes at the path sandboxes boot from.
#[rstest::rstest]
#[case(pplx_space_content_digest::HashAlg::Sha256)]
#[case(pplx_space_content_digest::HashAlg::Blake3)]
#[tokio::test(start_paused = true)]
async fn materialize_rootfs_rejects_decoded_bytes_that_disagree_with_the_release_hash(
    #[case] algorithm: pplx_space_content_digest::HashAlg,
) {
    use pplx_space_template_manifest::{
        TemplateManifest, TemplateManifestCompression, TemplateManifestFile,
    };

    let temp = tempfile::tempdir().unwrap();
    let digest_dir = temp.path().join("digest");
    std::fs::create_dir_all(&digest_dir).unwrap();
    let rootfs_path = digest_dir.join(TEMPLATE_ROOTFS_FILE);
    let compressed_name = format!("{TEMPLATE_ROOTFS_FILE}{ZSTD_FILENAME_SUFFIX}");
    let compressed_path = digest_dir.join(&compressed_name);
    let replaced_bytes = b"rootfs bytes the release never hashed";
    std::fs::write(&rootfs_path, replaced_bytes).unwrap();
    let (replaced_hash, _) = crate::rootfs_zstd::hash_rootfs_file(&rootfs_path, algorithm).unwrap();
    let compress_stats = crate::rootfs_zstd::compress_rootfs(
        &rootfs_path,
        &compressed_path,
        crate::file_reader::TemplateReadMode::Sparse,
    )
    .unwrap();
    std::fs::remove_file(&rootfs_path).unwrap();
    let release_hash = format!("{algorithm}:{}", "a".repeat(64));
    assert_ne!(replaced_hash, release_hash);

    let mut manifest = TemplateManifest {
        bootable_artifact: TEMPLATE_ROOTFS_FILE.to_string(),
        ..Default::default()
    };
    manifest.files.insert(
        TEMPLATE_ROOTFS_FILE.to_string(),
        TemplateManifestFile {
            digest: release_hash.clone(),
            size: Some(replaced_bytes.len() as u64),
            compression: None,
        },
    );
    manifest.files.insert(
        compressed_name,
        TemplateManifestFile {
            digest: compress_stats.compressed_hash,
            size: Some(compress_stats.compressed_size),
            compression: Some(TemplateManifestCompression {
                codec: "zstd".to_string(),
                level: 3,
            }),
        },
    );

    let result = materialize_rootfs(
        &manifest,
        digest_dir.to_str().unwrap(),
        TEMPLATE_ROOTFS_FILE,
        &[],
        "seed",
        &release_hash,
        RootfsBackingPolicy::Inherit,
    )
    .await;

    match result {
        Err(PullError::HashMismatch { expected, actual }) => {
            assert_eq!(expected, release_hash);
            assert_eq!(actual, replaced_hash);
        }
        Ok(outcome) => panic!(
            "replaced rootfs bytes were committed as ready with digest {}",
            outcome.rootfs_hash
        ),
        Err(other) => panic!("expected a hash mismatch, got {other}"),
    }
    assert!(
        !rootfs_path.exists(),
        "replaced bytes must not be published at the rootfs path"
    );
}

#[rstest::rstest]
#[case::raw(false)]
#[case::compressed(true)]
#[tokio::test]
async fn materialize_blake3_release(#[case] compressed: bool) {
    use pplx_space_template_manifest::{TemplateManifest, TemplateManifestFile, TemplateMetadata};
    let directory = tempfile::tempdir().unwrap();
    let rootfs = directory.path().join(TEMPLATE_ROOTFS_FILE);
    std::fs::write(&rootfs, b"abc").unwrap();
    let hash = "blake3:6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85";
    let stats = compressed.then(|| {
        let stats = crate::rootfs_zstd::compress_rootfs(
            &rootfs,
            &directory.path().join(TEMPLATE_ROOTFS_ZSTD_FILE),
            crate::file_reader::TemplateReadMode::Sparse,
        )
        .unwrap();
        std::fs::remove_file(&rootfs).unwrap();
        stats
    });
    let manifest = crate::service::normalize_template_manifest(
        TemplateManifest::default(),
        "seed",
        hash,
        &TemplateMetadata::default(),
        3,
        stats
            .as_ref()
            .map(|stats| (stats.compressed_hash.as_str(), stats.compressed_size)),
    )
    .unwrap();
    let outcome = materialize_rootfs(
        &manifest,
        directory.path().to_str().unwrap(),
        TEMPLATE_ROOTFS_FILE,
        &[],
        "seed",
        hash,
        RootfsBackingPolicy::Inherit,
    )
    .await
    .unwrap();
    assert_eq!(outcome.rootfs_hash, hash);
    assert_eq!(std::fs::read(&rootfs).unwrap(), b"abc");
    assert_eq!(
        manifest.files[TEMPLATE_ROOTFS_FILE],
        TemplateManifestFile {
            digest: hash.to_string(),
            size: Some(3),
            compression: None,
        }
    );
}

/// A pull that arrives while the digest is claimed waits for the claim to go
/// and then runs as the owner.
#[tokio::test]
async fn a_pull_waits_for_a_digest_claim_then_runs() {
    let puller = VolumePuller::new();
    let content_hash = format!("sha256:{}", "d".repeat(64));
    let claim = puller
        .try_claim_digest("claim-wait-test", &content_hash)
        .unwrap();
    let pull = tokio::spawn({
        let puller = puller.clone();
        let content_hash = content_hash.clone();
        async move {
            puller
                .pull_resolved(
                    crate::db::SharedConnection::new(crate::db::test_conn()),
                    "claim-wait-test".to_string(),
                    content_hash,
                    Vec::new(),
                    &[],
                    PullTarget::default(),
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!pull.is_finished(), "the pull must wait for the claim");
    assert!(
        puller
            .try_claim_digest("claim-wait-test", &content_hash)
            .is_none()
    );

    drop(claim);
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), pull)
        .await
        .expect("the pull runs once the claim goes")
        .unwrap();

    // It ran as the owner: with no storage locations it fails, rather than
    // reporting a result it waited on.
    assert!(!result.outcome.is_materialized());
    assert!(!puller.is_claimed("claim-wait-test", &content_hash));
}

/// A template's claim holds every digest of the template, including ones
/// nothing has claimed yet, and waits for none: it's refused while any digest
/// of the template is held. Other templates are unaffected.
#[tokio::test]
async fn a_template_claim_holds_every_digest_of_the_template() {
    let puller = VolumePuller::new();
    let hash = format!("sha256:{}", "e".repeat(64));
    let other_hash = format!("sha256:{}", "f".repeat(64));

    let digest = puller.try_claim_digest("seed", &hash).unwrap();
    assert!(puller.try_claim_template("seed").is_none());
    assert!(puller.try_claim_template("other").is_some());
    drop(digest);

    let template = puller.try_claim_template("seed").unwrap();
    assert!(puller.try_claim_digest("seed", &other_hash).is_none());
    assert!(puller.try_claim_template("seed").is_none());
    assert!(puller.try_claim_digest("other", &hash).is_some());
    let waiter = tokio::spawn({
        let puller = puller.clone();
        let hash = hash.clone();
        async move { puller.claim_digest("seed", &hash).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !waiter.is_finished(),
        "a digest claim must wait for its template's"
    );

    drop(template);
    let claim = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .expect("the digest claim goes through once the template's goes")
        .unwrap();
    assert!(puller.is_claimed("seed", &hash));
    drop(claim);
    assert!(puller.try_claim_template("seed").is_some());
}

#[test]
fn digest_dir_partition_reads_build_dirs_only() {
    let hash = format!("sha256:{}", "7".repeat(64));
    let twin =
        TemplateCachePartition::Environment(pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([2; 32]),
        ));
    assert_eq!(
        digest_dir_partition(&Path::new("/t/seed").join(&hash)),
        Some(TemplateCachePartition::Legacy)
    );
    assert_eq!(
        digest_dir_partition(&Path::new("/t/seed").join(twin.build_dir_name(&hash))),
        Some(twin)
    );
    // Transient siblings aren't builds; their delete must not target one.
    assert_eq!(
        digest_dir_partition(&Path::new("/t/seed").join(format!("{hash}.importing.x"))),
        None
    );
}

/// A partition probe dir is a transient sibling the pre-serving cleanup reaps, never
/// a build dir a lookup or recovery could adopt.
#[test]
fn partition_probe_dirs_are_reaped_staging_dirs_not_builds() {
    let hash = format!("sha256:{}", "a".repeat(64));
    let probe = partition_probe_dir_name(&hash, uuid::Uuid::now_v7());
    assert!(crate::service::is_import_staging_dir(&probe), "{probe}");
    assert!(
        TemplateCachePartition::parse_build_dir_name(&probe).is_none(),
        "{probe}"
    );
}

/// A pull files a release under the binding its manifest carries, else the
/// one its metadata carries, as registration does.
#[test]
fn release_partition_reads_the_manifest_then_the_metadata_binding() {
    use pplx_space_content_digest::Digest;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
    use pplx_space_template_manifest::{TemplateManifest, TemplateMetadata};
    let environment = EnvironmentReference::new(Digest::sha256([2; 32]));
    let twin = TemplateCachePartition::Environment(environment);
    let bound =
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]).with_environment(environment);
    let mut bound_manifest = TemplateManifest::default();
    bound_manifest.set_execution_metadata(bound.clone());
    let mut bound_metadata = TemplateMetadata::default();
    bound_metadata.set_execution_metadata(bound);

    let unbound_manifest = serde_json::to_vec(&TemplateManifest::default()).unwrap();
    let bound_manifest = serde_json::to_vec(&bound_manifest).unwrap();
    let bound_metadata = serde_json::to_vec(&bound_metadata).unwrap();
    assert_eq!(release_partition(&bound_manifest, b"{}"), Ok(twin));
    assert_eq!(
        release_partition(&unbound_manifest, &bound_metadata),
        Ok(twin)
    );
    assert_eq!(
        release_partition(&unbound_manifest, b"not json"),
        Ok(TemplateCachePartition::Legacy)
    );
    assert_eq!(
        release_partition(b"not json", &bound_metadata),
        Err(PullFailure::ManifestMalformed)
    );
}

/// A digest mid-eviction refuses the pull before the DB fast path, which
/// would otherwise count the doomed row as present and report a pull that
/// left nothing to serve.
#[tokio::test]
async fn pull_refuses_retryably_before_counting_a_row_mid_eviction() {
    let conn = crate::db::test_conn();
    let hash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    crate::db::upsert_build(
        &conn,
        &crate::db::BuildUpsert {
            name: "seed",
            content_hash: hash,
            cache_partition: crate::db::TemplateCachePartition::Legacy,
            build_date: "2026-01-01T00:00:00Z",
            manifest_json: "{}",
            runtime: "fc",
            arch: "aarch64",
            artifact_size_bytes: 100,
            state: "ready",
        },
    )
    .unwrap();
    crate::db::mark_build_deleting_for_test(
        &conn,
        "seed",
        hash,
        crate::db::TemplateCachePartition::Legacy,
    );

    let (outcome, _) = pull_resolved_owner(
        crate::db::SharedConnection::new(conn),
        OwnedPull {
            name: "seed",
            resolved_hash: hash,
            storage_uris: &[],
            required: None,
            environment: None,
            served_environment: None,
        },
        &[],
        None,
        RootfsBackingPolicy::Inherit,
    )
    .await;

    assert!(
        matches!(
            outcome,
            PullOutcome::ClassifiedFailure(PullFailure::EvictionInProgress)
        ),
        "{outcome:?}"
    );
}

/// A DB holding the legacy-partition build of `hash`, unbound.
fn db_with_legacy_build(hash: &str) -> crate::db::SharedConnection {
    db_with_legacy_build_bound_to(hash, None)
}

/// A DB holding the legacy-partition build of `hash` bound to `environment`,
/// or unbound. One bound to a non-initial environment is a build startup
/// recovery adopted in place.
fn db_with_legacy_build_bound_to(
    hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> crate::db::SharedConnection {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::ExecutionMetadata;
    use pplx_space_template_manifest::TemplateManifest;
    let mut manifest = TemplateManifest::default();
    if let Some(environment) = environment {
        manifest.set_execution_metadata(
            ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![])
                .with_environment(environment),
        );
    }
    let manifest_json = serde_json::to_string(&manifest).unwrap();
    let conn = crate::db::test_conn();
    crate::db::upsert_build(
        &conn,
        &crate::db::BuildUpsert {
            name: "seed",
            content_hash: hash,
            cache_partition: TemplateCachePartition::Legacy,
            build_date: "2026-01-01T00:00:00Z",
            manifest_json: &manifest_json,
            runtime: "fc",
            arch: "x86_64",
            artifact_size_bytes: 100,
            state: "ready",
        },
    )
    .unwrap();
    crate::db::SharedConnection::new(conn)
}

fn twin_partition() -> TemplateCachePartition {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::EnvironmentReference;
    TemplateCachePartition::Environment(EnvironmentReference::new(Digest::sha256([2; 32])))
}

/// The owner's fast path skips a pull when the node holds the digest: any
/// build of it for a pull that requires no partition, and only one bound to
/// the required partition for one that does. With no storage locations, a
/// pull that gets past the fast path fails.
#[rstest::rstest]
#[case::unrequired(None, true)]
#[case::legacy_required(Some(TemplateCachePartition::Legacy), true)]
#[case::twin_required(Some(twin_partition()), false)]
#[tokio::test]
async fn a_required_pull_takes_the_fast_path_only_for_the_required_partition_s_build(
    #[case] required: Option<TemplateCachePartition>,
    #[case] fast_path: bool,
) {
    let hash = format!("sha256:{}", "b".repeat(64));
    let result = VolumePuller::new()
        .pull_resolved(
            db_with_legacy_build(&hash),
            "seed".to_string(),
            hash,
            Vec::new(),
            &[],
            PullTarget {
                required,
                environment: None,
                served_environment: None,
            },
        )
        .await;
    assert_eq!(result.outcome.is_materialized(), fast_path);
}

/// Once a pull has probed where its release lands: a row there means the
/// release's build is already on the node, which a pull that required another
/// partition reaches past the fast path; a dir there without a row refuses
/// the pull; and an empty partition is pulled into.
#[tokio::test]
async fn a_probed_partition_is_present_refused_or_pulled_into() {
    let root = tempfile::tempdir().unwrap();
    let hash = format!("sha256:{}", "a".repeat(64));
    let db = db_with_legacy_build(&hash);
    let action = |partition| probed_partition_action(&db, root.path(), "seed", &hash, partition);

    assert_eq!(
        action(TemplateCachePartition::Legacy).unwrap(),
        ProbedPartition::Present
    );
    assert_eq!(action(twin_partition()).unwrap(), ProbedPartition::Pull);
    place_rowless_build_dir(root.path(), &hash, &twin_partition()).await;
    assert_eq!(
        action(twin_partition()).unwrap(),
        ProbedPartition::Refuse(rowless_build_dir_refusal("seed", &hash, twin_partition()))
    );
}

/// The legacy partition's row of the digest is the release's build only when
/// it's bound there: unbound, or bound to the initial environment. A build
/// bound to another environment, as startup recovery adopts in place, holds
/// the dir the release would land in, so the probe reports it rather than a
/// hit that a lookup of the legacy partition wouldn't find.
#[rstest::rstest]
#[case::unbound(None, ProbedPartition::Present)]
#[case::initial_environment(
    Some(pplx_space_execution_catalog::catalog::initial_environment_reference()),
    ProbedPartition::Present
)]
#[case::adopted(
    twin_partition().environment(),
    ProbedPartition::HeldByAnotherEnvironment(twin_partition())
)]
fn a_legacy_row_is_present_only_when_bound_to_the_legacy_partition(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    #[case] expected: ProbedPartition,
) {
    let root = tempfile::tempdir().unwrap();
    let hash = format!("sha256:{}", "c".repeat(64));
    let db = db_with_legacy_build_bound_to(&hash, environment);
    assert_eq!(
        probed_partition_action(
            &db,
            root.path(),
            "seed",
            &hash,
            TemplateCachePartition::Legacy
        )
        .unwrap(),
        expected
    );
}

/// A cache partition held by another environment's build ends the pull at
/// the location that found it: every location's copy of the digest lands in
/// that partition, so the next one could only hide the conflict behind its
/// own failure, a missing manifest's here. Other failures still fall through
/// to the next location.
#[tokio::test]
async fn a_held_partition_ends_the_pull_at_the_location_that_found_it() {
    let uris = [
        "s3://bucket/first?region=us-east-1".to_string(),
        "s3://bucket/second?region=us-east-1".to_string(),
    ];
    // Each location's outcome, in order, and how many were tried.
    let pull = async |outcomes: [Result<PullWrite, PullFailure>; 2]| {
        let mut outcomes = outcomes.into_iter();
        let mut tried = 0;
        let result = pull_from_locations(&uris, &PullCleanupSlot::default(), |_| {
            tried += 1;
            std::future::ready(outcomes.next().unwrap().map_err(PullError::Failure))
        })
        .await;
        (result, tried)
    };

    let (result, tried) = pull([
        Err(PullFailure::PartitionHeldByAnotherEnvironment),
        Err(PullFailure::StorageObjectMissing),
    ])
    .await;
    assert!(
        matches!(
            result,
            Err(PullError::Failure(
                PullFailure::PartitionHeldByAnotherEnvironment
            ))
        ),
        "{result:?}"
    );
    assert_eq!(tried, 1);

    let (result, tried) = pull([
        Err(PullFailure::StorageObjectMissing),
        Ok(PullWrite::AlreadyPresent),
    ])
    .await;
    assert!(
        matches!(result, Ok(PullWrite::AlreadyPresent)),
        "{result:?}"
    );
    assert_eq!(tried, 2);
}

/// A pull that requires a partition and joins a flight whose owner found the
/// digest cached elsewhere goes round again rather than take that answer,
/// and pulls as the owner: with no storage locations here, that pull fails.
/// The join is established by polling the pull while the test holds the
/// flight, not by waiting.
/// A pull that requires nothing, or the partition the owner's caller
/// required, takes the owner's answer, as a coalesced pull, which shows it
/// joined the flight: concurrent required creates of one digest probe once.
#[rstest::rstest]
#[case::required(None, Some(twin_partition()), false, PullPath::FreshPull)]
#[case::unrequired(None, None, true, PullPath::Coalesced)]
#[case::same_requirement(
    Some(twin_partition()),
    Some(twin_partition()),
    true,
    PullPath::Coalesced
)]
#[tokio::test]
async fn a_required_pull_retries_after_joining_another_partition_s_fast_path(
    #[case] owner_required: Option<TemplateCachePartition>,
    #[case] required: Option<TemplateCachePartition>,
    #[case] takes_owner_answer: bool,
    #[case] path: PullPath,
) {
    let puller = VolumePuller::new();
    let hash = format!("sha256:{}", "9".repeat(64));
    let key = PullKey::new("seed", hash.clone());
    let (flight, started) = puller.start_or_join_flight(key.clone());
    assert!(started);
    let owner = PullFlightGuard::new(key, flight, Arc::clone(&puller.in_flight));
    let mut joined = Box::pin(puller.pull_resolved(
        db_with_legacy_build(&hash),
        "seed".to_string(),
        hash.clone(),
        Vec::new(),
        &[],
        PullTarget {
            required,
            environment: None,
            served_environment: None,
        },
    ));
    // One poll runs the pull to its first wait. The test holds the digest's
    // flight, so the pull can only join it, and pending there is the join.
    // Its notification is enabled before the state is read, so the later
    // await sees `finish` whichever waker this poll registered.
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(
        joined.as_mut().poll(&mut context).is_pending(),
        "the pull waits on the owner's flight"
    );

    owner.finish(PullTaskResult::new(
        &PullOutcome::Materialized,
        PullPath::DbHit,
        owner_required,
    ));
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), joined)
        .await
        .expect("the joined pull finishes");
    assert_eq!(result.outcome.is_materialized(), takes_owner_answer);
    assert_eq!(result.path, path);
}

#[tokio::test]
async fn write_file_atomic_replaces_contents_with_the_mode_a_plain_write_gives() {
    use std::os::unix::fs::PermissionsExt as _;
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manifest.json");
    std::fs::write(&path, b"old").unwrap();

    write_file_atomic(&path, b"new").await.unwrap();

    assert_eq!(std::fs::read(&path).unwrap(), b"new");
    let reference = dir.path().join("reference");
    std::fs::write(&reference, b"").unwrap();
    assert_eq!(mode(&path), mode(&reference));
    let mut names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["manifest.json", "reference"]);
}
