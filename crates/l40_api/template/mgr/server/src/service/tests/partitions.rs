//! An E0 build and its E1 twin of one rootfs on one node: lookups, deletes and
//! base-snapshot capture each act on their own build.

use super::*;
use crate::db::TemplateCachePartition;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_template_manifest::TemplateManifest;

const NAME: &str = "seed";

fn hash() -> String {
    lookup_hash(b"verified")
}

fn write_partition(root: &Path, partition: TemplateCachePartition) {
    write_lookup_rootfs(
        &root.join(NAME).join(partition.build_dir_name(&hash())),
        b"verified",
    );
}

fn lookup_fixture() -> (tempfile::TempDir, TemplateManagerService) {
    let (root, service) = twin_fixture();
    write_partition(root.path(), TemplateCachePartition::Legacy);
    write_partition(root.path(), twin());
    (root, service)
}

fn initial() -> EnvironmentReference {
    pplx_space_execution_catalog::catalog::initial_environment_reference()
}

fn twin_environment() -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([2; 32]))
}

fn twin() -> TemplateCachePartition {
    TemplateCachePartition::Environment(twin_environment())
}

fn insert_bound_build(conn: &crate::db::Connection, environment: EnvironmentReference) {
    let cache_partition =
        pplx_space_execution_catalog::catalog::template_cache_partition(Some(environment));
    upsert_bound_build_in(conn, environment, cache_partition);
    crate::db::upsert_snapshot(
        conn,
        crate::db::SnapshotKey {
            name: NAME,
            content_hash: &hash(),
            cache_partition,
            vcpu: 2,
            memory_mib: 1024,
        },
        &cache_partition.to_string(),
    )
    .unwrap();
}

/// Records the build bound to `environment` in `cache_partition`, without a
/// base snapshot.
fn upsert_bound_build_in(
    conn: &crate::db::Connection,
    environment: EnvironmentReference,
    cache_partition: TemplateCachePartition,
) {
    let mut manifest = TemplateManifest {
        runtime: "fc".to_string(),
        arch: "x86_64".to_string(),
        ..Default::default()
    };
    manifest.set_execution_metadata(
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]).with_environment(environment),
    );
    let hash = hash();
    crate::db::upsert_build(
        conn,
        &crate::db::BuildUpsert {
            name: NAME,
            content_hash: &hash,
            cache_partition,
            build_date: "2026-10-01T00:00:00Z",
            manifest_json: &serde_json::to_string(&manifest).unwrap(),
            runtime: RUNTIME_FIRECRACKER_ALIAS,
            arch: "x86_64",
            artifact_size_bytes: 1,
            state: "ready",
        },
    )
    .unwrap();
}

fn twin_fixture() -> (tempfile::TempDir, TemplateManagerService) {
    let root = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    insert_bound_build(&conn, initial());
    insert_bound_build(&conn, twin_environment());
    let service = TemplateManagerService::new_with_template_root(conn, root.path()).unwrap();
    (root, service)
}

fn lookup(environment: Option<EnvironmentReference>) -> Request<crate::proto::GetTemplateRequest> {
    internal_request(crate::proto::GetTemplateRequest {
        template: Some(crate::proto::TemplateRef {
            name: NAME.into(),
            content_hash: Some(hash()),
            tag: None,
            environment: environment.map(|environment| environment.to_string()),
        }),
        caller_org_id: None,
        vcpu: Some(2),
        memory_mib: Some(1024),
        cached_only: false,
        environment_required: false,
    })
}

#[rstest::rstest]
#[case::unselected(None, TemplateCachePartition::Legacy, initial())]
#[case::initial(Some(initial()), TemplateCachePartition::Legacy, initial())]
#[case::twin(Some(twin_environment()), twin(), twin_environment())]
#[tokio::test]
async fn get_template_resolves_each_environment_build_of_one_rootfs(
    #[case] selected: Option<EnvironmentReference>,
    #[case] partition: TemplateCachePartition,
    #[case] bound: EnvironmentReference,
) {
    let (root, service) = lookup_fixture();
    let response = service
        .get_template_resolving(
            lookup(selected),
            async |_, _, _, _| panic!("cached exact digests resolve offline"),
            async |_, _, _| panic!("cached builds are not pulled"),
        )
        .await
        .unwrap()
        .into_inner();

    let build_dir = partition.build_dir_name(&hash());
    assert_eq!(
        response.template_dir,
        root.path().join(NAME).join(&build_dir).to_string_lossy()
    );
    assert_eq!(
        response.snapshot_dir.as_deref(),
        Some(
            root.path()
                .join(NAME)
                .join("snapshots")
                .join(&build_dir)
                .join("2vcpu-1024mib")
                .to_string_lossy()
                .as_ref()
        )
    );
    assert_eq!(response.snapshot_hash, Some(partition.to_string()));
    assert_eq!(
        response.template.unwrap().environment,
        Some(bound.to_string())
    );
}

/// A lookup's LRU touches land on the build it serves, so a twin's traffic
/// doesn't keep its legacy sibling from eviction.
#[tokio::test]
async fn a_lookup_touches_only_the_build_it_serves() {
    let (_root, service) = lookup_fixture();
    let last_used = |partition: TemplateCachePartition| {
        crate::db::last_used_at_for_test(&service.db.lock().unwrap(), NAME, &hash(), partition)
    };
    // Plant 1, not 0: `last_used_at_for_test` reads an unparseable value as 0.
    crate::db::set_last_used_at_for_test(&service.db.lock().unwrap(), NAME, &hash(), 1).unwrap();
    let mut request = lookup(Some(twin_environment()));
    // Without snapshot dimensions, the lookup also reads the template's
    // base-snapshot policy.
    request.get_mut().vcpu = None;
    request.get_mut().memory_mib = None;
    service
        .get_template_resolving(
            request,
            async |_, _, _, _| panic!("cached exact digests resolve offline"),
            async |_, _, _| panic!("cached builds are not pulled"),
        )
        .await
        .unwrap();

    assert_eq!(last_used(TemplateCachePartition::Legacy), 1);
    assert!(last_used(twin()) > 1);
}

#[tokio::test]
async fn an_environment_without_its_own_build_falls_back_to_the_legacy_build() {
    let (root, service) = lookup_fixture();
    let other = EnvironmentReference::new(Digest::sha256([3; 32]));
    let response = service
        .get_template_resolving(
            lookup(Some(other)),
            async |_, _, _, _| panic!("cached exact digests resolve offline"),
            async |_, _, _| panic!("a cached build of the digest is not pulled"),
        )
        .await
        .unwrap()
        .into_inner();
    // The caller checks it as a compatible cold-boot source.
    assert_eq!(
        response.template_dir,
        root.path().join(NAME).join(hash()).to_string_lossy()
    );
    assert_eq!(
        response.template.unwrap().environment,
        Some(initial().to_string())
    );
}

#[tokio::test]
async fn an_uncached_digest_pulls_without_a_partition_selector() {
    use crate::volume::{PullOutcome, ResolvedRelease};
    let root = tempfile::tempdir().unwrap();
    let service =
        TemplateManagerService::new_with_template_root(crate::db::test_conn(), root.path())
            .unwrap();
    let mut request = lookup(Some(twin_environment()));
    request.get_mut().caller_org_id = Some(OrgId::new().to_string());
    let materialized = std::cell::Cell::new(false);
    let response = service
        .get_template_resolving(
            request,
            async |_, _, _, _| {
                Ok(ResolvedRelease {
                    hash: hash(),
                    storage_uris: vec![],
                    visibility: pplx_space_node_api_client::proto::TemplateVisibility::Generic,
                    environment: None,
                })
            },
            async |_, _, _| {
                // The release's manifest decides the partition; here it's a
                // twin bound to the selected environment.
                write_partition(root.path(), twin());
                insert_bound_build(&service.db.lock().unwrap(), twin_environment());
                materialized.set(true);
                PullOutcome::Materialized
            },
        )
        .await
        .unwrap()
        .into_inner();
    assert!(materialized.get());
    assert_eq!(
        response.template_dir,
        root.path()
            .join(NAME)
            .join(twin().build_dir_name(&hash()))
            .to_string_lossy()
    );
}

#[test]
fn requested_environments_select_their_partition() {
    use super::lookup::requested_cache_partition;
    assert_eq!(requested_cache_partition(None).unwrap(), None);
    assert_eq!(
        requested_cache_partition(Some(&initial().to_string())).unwrap(),
        Some(TemplateCachePartition::Legacy)
    );
    assert_eq!(
        requested_cache_partition(Some(&twin_environment().to_string())).unwrap(),
        Some(twin())
    );
    assert_eq!(
        requested_cache_partition(Some("not-a-digest"))
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}

#[tokio::test]
async fn deleting_a_digest_removes_every_cached_partition() {
    let (root, service) = twin_fixture();
    for partition in [TemplateCachePartition::Legacy, twin()] {
        let build_dir = root
            .path()
            .join(NAME)
            .join(partition.build_dir_name(&hash()));
        std::fs::create_dir_all(&build_dir).unwrap();
        std::fs::write(build_dir.join(TEMPLATE_ROOTFS_FILE), b"rootfs").unwrap();
        std::fs::create_dir_all(
            root.path()
                .join(NAME)
                .join("snapshots")
                .join(partition.build_dir_name(&hash()))
                .join("2vcpu-1024mib"),
        )
        .unwrap();
    }

    service
        .delete_template_build_after_dependency_checks(NAME, &hash())
        .await
        .unwrap();

    for partition in [TemplateCachePartition::Legacy, twin()] {
        let build_dir_name = partition.build_dir_name(&hash());
        assert!(!root.path().join(NAME).join(&build_dir_name).exists());
        assert!(
            !root
                .path()
                .join(NAME)
                .join("snapshots")
                .join(&build_dir_name)
                .exists()
        );
    }
    assert!(
        crate::db::list_builds_for_hash(&service.db.lock().unwrap(), NAME, &hash())
            .unwrap()
            .is_empty()
    );
}

/// A complete twin dir an interrupted pull left without a row goes too, so a
/// later pull can't recover the deleted build from it.
#[tokio::test]
async fn deleting_a_digest_removes_a_partition_without_a_row() {
    let (root, service) = twin_fixture();
    crate::db::delete_build(&service.db.lock().unwrap(), NAME, &hash(), twin()).unwrap();
    let twin_dir = root.path().join(NAME).join(twin().build_dir_name(&hash()));
    std::fs::create_dir_all(&twin_dir).unwrap();
    std::fs::write(twin_dir.join(TEMPLATE_ROOTFS_FILE), b"rootfs").unwrap();

    service
        .delete_template_build_after_dependency_checks(NAME, &hash())
        .await
        .unwrap();

    assert!(!twin_dir.exists());
}

/// A delete whose template dir can't be listed fails retryably instead of
/// reporting success over build dirs it never saw.
#[tokio::test]
async fn deleting_a_digest_whose_dirs_cannot_be_listed_fails_retryably() {
    let (root, service) = twin_fixture();
    // The snapshots dir is where the template's build dir names repeat; a
    // file there can't be listed.
    std::fs::create_dir_all(root.path().join(NAME)).unwrap();
    std::fs::write(root.path().join(NAME).join("snapshots"), b"not a dir").unwrap();

    let status = service
        .delete_template_build_after_dependency_checks(NAME, &hash())
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    // With no rows, only the dirs can show the digest is cached.
    {
        let conn = service.db.lock().unwrap();
        for partition in [TemplateCachePartition::Legacy, twin()] {
            crate::db::delete_build(&conn, NAME, &hash(), partition).unwrap();
        }
    }
    let status = super::lookup::cached_builds_to_delete(&service.db, root.path(), NAME, &hash())
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
}

/// A twin's base-snapshot dir left without its build dir or row goes too, so
/// startup recovery doesn't re-register its snapshot.
#[tokio::test]
async fn deleting_a_digest_removes_a_partition_s_leftover_snapshots() {
    let (root, service) = twin_fixture();
    crate::db::delete_build(&service.db.lock().unwrap(), NAME, &hash(), twin()).unwrap();
    let snapshot_dir = root
        .path()
        .join(NAME)
        .join("snapshots")
        .join(twin().build_dir_name(&hash()));
    std::fs::create_dir_all(snapshot_dir.join("2vcpu-1024mib")).unwrap();

    service
        .delete_template_build_after_dependency_checks(NAME, &hash())
        .await
        .unwrap();

    assert!(!snapshot_dir.exists());
}

/// A name whose only build is cached for another environment is already in
/// the digest layout.
#[tokio::test]
async fn registering_a_flat_layout_finds_partitioned_builds() {
    let (root, service) = twin_fixture();
    let twin_dir = root.path().join(NAME).join(twin().build_dir_name(&hash()));
    std::fs::create_dir_all(&twin_dir).unwrap();
    std::fs::write(twin_dir.join(TEMPLATE_ROOTFS_FILE), b"rootfs").unwrap();

    let error = service
        .register_template(internal_request(crate::proto::RegisterTemplateRequest {
            template: Some(crate::proto::TemplateRef {
                name: NAME.into(),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::AlreadyExists, "{error}");
}

#[tokio::test]
async fn delete_template_build_rejects_an_environment_selector() {
    let (_root, service) = twin_fixture();
    let error = service
        .delete_template_build(internal_request(crate::proto::DeleteTemplateBuildRequest {
            template: Some(crate::proto::TemplateRef {
                name: NAME.into(),
                content_hash: Some(hash()),
                tag: None,
                environment: Some(twin_environment().to_string()),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        crate::db::list_builds_for_hash(&service.db.lock().unwrap(), NAME, &hash())
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn base_snapshot_capture_boots_a_twin_under_its_environment() {
    let legacy = snapshots::base_snapshot_create_request(
        NAME,
        &hash(),
        TemplateCachePartition::Legacy,
        Some(4),
        pplx_space_execution_spec::RuntimeKind::Firecracker,
    );
    assert_eq!(legacy.environment, None);
    assert_eq!(legacy.template, NAME);
    assert_eq!(legacy.runtime, RUNTIME_FIRECRACKER_ALIAS);

    let twin = snapshots::base_snapshot_create_request(
        NAME,
        &hash(),
        twin(),
        Some(4),
        pplx_space_execution_spec::RuntimeKind::Firecracker,
    );
    let input = twin
        .environment
        .expect("twin capture selects its environment");
    assert_eq!(input.reference, twin_environment().to_string());
    assert_eq!(input.template, NAME);
    // Environment creates carry the template inside the input only.
    assert!(twin.template.is_empty() && twin.runtime.is_empty());
    assert_eq!(twin.content_hash, Some(hash()));
    assert_eq!(
        twin.boot_mode,
        pplx_space_sbx_mgr_client::proto::BootMode::Cold as i32
    );
    assert_eq!(twin.rootfs_size_mb, Some(4));
}

/// A new base snapshot in partition X invalidates only the pool sandboxes
/// that booted X's build, read from each sandbox's own execution; a legacy
/// snapshot invalidates the template's pool sandboxes as it always has, and
/// one whose partition can't be read is invalidated too.
#[test]
fn a_snapshot_in_one_partition_invalidates_only_that_partition_s_pools() {
    let other =
        TemplateCachePartition::Environment(EnvironmentReference::new(Digest::sha256([3; 32])));
    for booted in [
        None,
        Some(TemplateCachePartition::Legacy),
        Some(twin()),
        Some(other),
    ] {
        assert!(
            snapshots::snapshot_invalidates_pool_sandbox(TemplateCachePartition::Legacy, booted),
            "{booted:?}"
        );
    }
    assert!(snapshots::snapshot_invalidates_pool_sandbox(
        twin(),
        Some(twin())
    ));
    assert!(snapshots::snapshot_invalidates_pool_sandbox(twin(), None));
    for booted in [Some(TemplateCachePartition::Legacy), Some(other)] {
        assert!(
            !snapshots::snapshot_invalidates_pool_sandbox(twin(), booted),
            "{booted:?}"
        );
    }

    let execution = |environment: Option<EnvironmentReference>| {
        let execution = ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]);
        let execution = match environment {
            Some(environment) => execution.with_environment(environment),
            None => execution,
        };
        pplx_space_execution_common::proto::ExecutionMetadata::from(&execution)
    };
    assert_eq!(
        snapshots::pool_sandbox_partition(Some(&execution(Some(twin_environment())))),
        Some(twin())
    );
    assert_eq!(
        snapshots::pool_sandbox_partition(Some(&execution(Some(initial())))),
        Some(TemplateCachePartition::Legacy)
    );
    assert_eq!(snapshots::pool_sandbox_partition(None), None);
}

#[test]
fn partition_reconciles_report_the_legacy_hash_and_label_twin_errors() {
    use snapshots::PartitionReconcile;
    let mut combined = PartitionReconcile::default();
    combined.merge(
        TemplateCachePartition::Legacy,
        PartitionReconcile::recorded(SnapshotReconcileOutcome {
            reconciled: true,
            content_hash: Some("legacy".into()),
            ..Default::default()
        }),
    );
    combined.merge(
        twin(),
        PartitionReconcile::failed(Some("twin".into()), "capture refused".into()),
    );
    assert!(combined.outcome.reconciled);
    assert_eq!(combined.outcome.content_hash.as_deref(), Some("legacy"));
    assert_eq!(
        combined.outcome.error,
        Some(format!("{}: capture refused", twin()))
    );
    assert_eq!(
        combined.recorded_result(),
        Some(combined.outcome.error.as_deref())
    );

    // A deferred retry records nothing, and its error never reaches what the
    // other partitions record, whichever order they merge in.
    let deferred = || {
        PartitionReconcile::unrecorded(SnapshotReconcileOutcome {
            error: Some("deferred".into()),
            ..Default::default()
        })
    };
    let recorded = || {
        PartitionReconcile::recorded(SnapshotReconcileOutcome {
            error: Some("legacy failed".into()),
            ..Default::default()
        })
    };
    let mut alone = PartitionReconcile::default();
    alone.merge(twin(), deferred());
    assert_eq!(alone.recorded_result(), None);
    let mut after = PartitionReconcile::default();
    after.merge(TemplateCachePartition::Legacy, recorded());
    after.merge(twin(), deferred());
    let mut before = PartitionReconcile::default();
    before.merge(twin(), deferred());
    before.merge(TemplateCachePartition::Legacy, recorded());
    for merged in [after, before] {
        assert_eq!(merged.recorded_result(), Some(Some("legacy failed")));
        assert!(merged.outcome.error.unwrap().contains("deferred"));
    }
}

fn import_header(
    manifest_environment: Option<Option<EnvironmentReference>>,
    selected: Option<EnvironmentReference>,
) -> crate::proto::ImportTemplateHeader {
    let manifest_json = manifest_environment
        .map(|environment| {
            let execution = ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]);
            let mut manifest = TemplateManifest::default();
            manifest.set_execution_metadata(match environment {
                Some(environment) => execution.with_environment(environment),
                None => execution,
            });
            serde_json::to_vec(&manifest).unwrap()
        })
        .unwrap_or_default();
    crate::proto::ImportTemplateHeader {
        template: Some(crate::proto::TemplateRef {
            name: NAME.into(),
            content_hash: Some(hash()),
            tag: None,
            environment: selected.map(|environment| environment.to_string()),
        }),
        manifest_json,
        ..Default::default()
    }
}

#[test]
fn imports_target_the_partition_their_manifest_binds() {
    let hash = hash();
    for (manifest, selected, partition) in [
        (Some(Some(twin_environment())), None, twin()),
        (
            Some(Some(twin_environment())),
            Some(twin_environment()),
            twin(),
        ),
        (
            Some(Some(initial())),
            Some(initial()),
            TemplateCachePartition::Legacy,
        ),
        (Some(None), None, TemplateCachePartition::Legacy),
        // No manifest: the existing validators decide.
        (None, None, TemplateCachePartition::Legacy),
    ] {
        let header = import_header(manifest, selected);
        let target = ImportTarget::from_header(NAME, &hash, &header).unwrap();
        assert_eq!(target.partition, partition);
        assert_eq!(
            target.lock_key(),
            format!("{NAME}@{}", partition.build_dir_name(&hash))
        );
    }
    for (manifest, selected) in [
        (Some(Some(initial())), Some(twin_environment())),
        (Some(Some(twin_environment())), Some(initial())),
        (Some(None), Some(twin_environment())),
    ] {
        let header = import_header(manifest, selected);
        assert_eq!(
            ImportTarget::from_header(NAME, &hash, &header)
                .err()
                .map(|error| error.code()),
            Some(tonic::Code::InvalidArgument)
        );
    }

    // A manifest without execution metadata takes the header metadata's
    // binding, which registration copies into it.
    let mut metadata = pplx_space_template_manifest::TemplateMetadata::default();
    metadata.set_execution_metadata(
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![])
            .with_environment(twin_environment()),
    );
    let header = crate::proto::ImportTemplateHeader {
        manifest_json: serde_json::to_vec(&TemplateManifest::default()).unwrap(),
        metadata_json: serde_json::to_vec(&metadata).unwrap(),
        ..import_header(None, None)
    };
    assert_eq!(
        ImportTarget::from_header(NAME, &hash, &header)
            .unwrap()
            .partition,
        twin()
    );
}

/// A legacy row bound to another environment, as startup recovery adopts a
/// legacy-layout build in place, is the legacy partition's build to capture.
#[tokio::test]
async fn base_snapshot_reconcile_resolves_an_adopted_legacy_build() {
    let (root, service) = twin_fixture();
    {
        let conn = service.db.lock().unwrap();
        crate::db::delete_build(&conn, NAME, &hash(), TemplateCachePartition::Legacy).unwrap();
        crate::db::delete_build(&conn, NAME, &hash(), twin()).unwrap();
        upsert_bound_build_in(&conn, twin_environment(), TemplateCachePartition::Legacy);
    }
    let service = service.without_sbx_connect_retries();

    let reconciled = service
        .reconcile_partition_base_snapshot(NAME, TemplateCachePartition::Legacy, 2, 1024)
        .await;

    // The fixture's root has no rootfs, so the capture starts and stops at its
    // rootfs check, before it reaches sandbox-manager or a host path.
    assert_eq!(
        reconciled.outcome.content_hash.as_deref(),
        Some(hash().as_str())
    );
    let error = reconciled.outcome.error.unwrap_or_default();
    assert!(error.contains("template rootfs not found"), "{error}");
    assert!(error.contains(&*root.path().to_string_lossy()), "{error}");
}

/// Each listed build names its row's partition, which names its directory: a
/// reader such as node-ctl can't derive it from the binding, since an adopted
/// legacy build is bound to another environment.
#[tokio::test]
async fn list_templates_reports_each_build_s_cache_partition() {
    let (_root, service) = twin_fixture();
    let listed = service
        .without_sbx_connect_retries()
        .list_templates(internal_request(crate::proto::ListTemplatesRequest {
            omit_sandbox_counts: true,
        }))
        .await
        .unwrap()
        .into_inner();

    let mut partitions = listed
        .templates
        .iter()
        .map(|template| template.cache_partition.clone())
        .collect::<Vec<_>>();
    partitions.sort();
    assert_eq!(partitions, vec![Some(String::new()), Some(twin().key())]);
}

#[tokio::test]
async fn base_snapshot_reconcile_resolves_the_newest_build_of_its_own_partition() {
    let (_root, service) = twin_fixture();
    // A newer legacy build of a different rootfs: an environment-blind
    // resolution would pick it for the twin's partition.
    let newer = format!("sha256:{}", "9".repeat(64));
    crate::db::upsert_build(
        &service.db.lock().unwrap(),
        &crate::db::BuildUpsert {
            name: NAME,
            content_hash: &newer,
            cache_partition: TemplateCachePartition::Legacy,
            build_date: "2026-10-20T00:00:00Z",
            manifest_json: "{}",
            runtime: RUNTIME_FIRECRACKER_ALIAS,
            arch: "x86_64",
            artifact_size_bytes: 1,
            state: "ready",
        },
    )
    .unwrap();
    let service = service.without_sbx_connect_retries();
    for (partition, expected) in [(twin(), hash()), (TemplateCachePartition::Legacy, newer)] {
        let reconciled = service
            .reconcile_partition_base_snapshot(NAME, partition, 2, 1024)
            .await;
        // The fixture's root has no rootfs, so this partition's capture starts
        // and stops at its rootfs check, before it reaches sandbox-manager.
        assert_eq!(
            reconciled.outcome.content_hash.as_deref(),
            Some(expected.as_str()),
            "{partition}"
        );
        let error = reconciled.outcome.error.unwrap_or_default();
        assert!(error.contains("template rootfs not found"), "{error}");
    }
}

/// Reconciling a template reconciles every partition, so any sibling's
/// snapshot miss reaches an idle twin. Only a capture that starts touches its
/// build; one that backoff defers serves no request and leaves the build's LRU
/// clock alone, so the twin can still age out.
#[tokio::test]
async fn a_deferred_partition_reconcile_leaves_the_build_s_lru_clock_alone() {
    let (root, service) = twin_fixture();
    let service = service.without_sbx_connect_retries();
    let reset = || {
        // Plant 1, not 0: `last_used_at_for_test` reads an unparseable value as 0.
        crate::db::set_last_used_at_for_test(&service.db.lock().unwrap(), NAME, &hash(), 1)
            .unwrap();
    };
    let last_used =
        || crate::db::last_used_at_for_test(&service.db.lock().unwrap(), NAME, &hash(), twin());

    reset();
    // The capture starts, touching its build, and stops at its rootfs check:
    // the fixture's root has none.
    let started = service
        .reconcile_partition_base_snapshot(NAME, twin(), 2, 1024)
        .await;
    let error = started.outcome.error.unwrap_or_default();
    assert!(error.contains("template rootfs not found"), "{error}");
    assert!(error.contains(&*root.path().to_string_lossy()), "{error}");
    assert!(last_used() > 1);

    reset();
    let deferred = service
        .reconcile_partition_base_snapshot(NAME, twin(), 2, 1024)
        .await;
    let error = deferred.outcome.error.unwrap_or_default();
    assert!(error.contains("retry deferred"), "{error}");
    assert_eq!(last_used(), 1);
}

fn cached_only_lookup() -> Request<crate::proto::GetTemplateRequest> {
    let mut request = lookup(None);
    let request_body = request.get_mut();
    request_body.cached_only = true;
    request_body.vcpu = None;
    request_body.memory_mib = None;
    request
}

/// A `cached_only` answer comes from a ready catalog row, never from a build
/// dir that merely exists. A rowless partial legacy dir next to a verified
/// twin resolves to the twin; alone, it's NOT_FOUND, and nothing is pulled.
#[tokio::test]
async fn a_cached_only_lookup_skips_a_rowless_dir_for_a_verified_sibling() {
    let root = tempfile::tempdir().unwrap();
    let legacy_dir = root
        .path()
        .join(NAME)
        .join(TemplateCachePartition::Legacy.build_dir_name(&hash()));
    std::fs::create_dir_all(&legacy_dir).unwrap();
    std::fs::write(legacy_dir.join("rootfs.ext4"), b"partial").unwrap();
    // The verified twin: a rootfs of the size its manifest records.
    let twin_dir = root.path().join(NAME).join(twin().build_dir_name(&hash()));
    std::fs::create_dir_all(&twin_dir).unwrap();
    let rootfs = b"verified";
    std::fs::write(twin_dir.join("rootfs.ext4"), rootfs).unwrap();
    std::fs::write(
        twin_dir.join("manifest.json"),
        serde_json::json!({ "files": { "rootfs.ext4": { "digest": hash(), "size": rootfs.len() } } })
            .to_string(),
    )
    .unwrap();
    let conn = crate::db::test_conn();
    insert_bound_build(&conn, twin_environment());
    let service = TemplateManagerService::new_with_template_root(conn, root.path()).unwrap();

    let response = service
        .get_template_resolving(
            cached_only_lookup(),
            async |_, _, _, _| panic!("cached_only resolves no release"),
            async |_, _, _| panic!("cached_only pulls nothing"),
        )
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.template_dir, twin_dir.to_string_lossy());

    crate::db::delete_build(&service.db.lock().unwrap(), NAME, &hash(), twin()).unwrap();
    let status = service
        .get_template_resolving(
            cached_only_lookup(),
            async |_, _, _, _| panic!("cached_only resolves no release"),
            async |_, _, _| panic!("cached_only pulls nothing"),
        )
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
    assert_eq!(
        std::fs::read(legacy_dir.join("rootfs.ext4")).unwrap(),
        b"partial"
    );
}

#[rstest::rstest]
#[case::no_hash(true, false)]
#[case::caller_org(false, true)]
#[tokio::test]
async fn a_cached_only_lookup_takes_an_exact_digest_and_no_org(
    #[case] drop_hash: bool,
    #[case] with_org: bool,
) {
    let (_root, service) = twin_fixture();
    let mut request = cached_only_lookup();
    if drop_hash {
        request.get_mut().template.as_mut().unwrap().content_hash = None;
    }
    if with_org {
        request.get_mut().caller_org_id = Some(OrgId::new().to_string());
    }
    let status = service
        .get_template_resolving(
            request,
            async |_, _, _, _| panic!("cached_only resolves no release"),
            async |_, _, _| panic!("cached_only pulls nothing"),
        )
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
}

/// A lookup that requires `environment`'s build, as sandbox-manager sends for
/// a Kubernetes pod the environment placement gate requires it for.
fn required_lookup(environment: EnvironmentReference) -> Request<crate::proto::GetTemplateRequest> {
    let mut request = lookup(Some(environment));
    request.get_mut().environment_required = true;
    request
}

/// [`required_lookup`] on the path whose release resolution and pull the test
/// supplies: a tenant lookup resolves its release before reading the cache.
fn resolved_required_lookup(
    environment: EnvironmentReference,
) -> Request<crate::proto::GetTemplateRequest> {
    let mut request = required_lookup(environment);
    request.get_mut().caller_org_id = Some(OrgId::new().to_string());
    request
}

fn generic_release() -> crate::volume::ResolvedRelease {
    crate::volume::ResolvedRelease {
        hash: hash(),
        storage_uris: vec![],
        visibility: pplx_space_node_api_client::proto::TemplateVisibility::Generic,
        environment: None,
    }
}

/// A fixture holding only the legacy build of the digest.
fn legacy_only_fixture() -> (tempfile::TempDir, TemplateManagerService) {
    let root = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    insert_bound_build(&conn, initial());
    let service = TemplateManagerService::new_with_template_root(conn, root.path()).unwrap();
    (root, service)
}

/// A required lookup answers with the required environment's build of the
/// digest, from whichever builds the node holds.
#[rstest::rstest]
#[case::twin(twin_environment(), twin())]
#[case::initial(initial(), TemplateCachePartition::Legacy)]
#[tokio::test]
async fn a_required_lookup_answers_with_the_environment_s_own_build(
    #[case] required: EnvironmentReference,
    #[case] partition: TemplateCachePartition,
) {
    let (root, service) = lookup_fixture();
    let response = service
        .get_template_resolving(
            required_lookup(required),
            async |_, _, _, _| panic!("cached exact digests resolve offline"),
            async |_, _, _| panic!("cached builds are not pulled"),
        )
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.template_dir,
        root.path()
            .join(NAME)
            .join(partition.build_dir_name(&hash()))
            .to_string_lossy()
    );
    assert_eq!(
        response.template.unwrap().environment,
        Some(required.to_string())
    );
}

/// Unlike a preference, which falls back to the legacy build, a required
/// lookup of a digest the node holds only under another environment pulls
/// the release, which lands in the required environment's partition here.
#[tokio::test]
async fn a_required_lookup_pulls_the_environment_s_build_of_a_digest_held_under_another() {
    let (root, service) = legacy_only_fixture();
    let materialized = std::cell::Cell::new(false);
    let response = service
        .get_template_resolving(
            resolved_required_lookup(twin_environment()),
            async |_, _, _, _| Ok(generic_release()),
            async |spec, _, _| {
                assert_eq!(spec.required, Some(twin()), "the pull knows the partition");
                assert_eq!(
                    spec.environment,
                    Some(twin_environment()),
                    "the pull resolves the release bound to the required environment"
                );
                write_partition(root.path(), twin());
                insert_bound_build(&service.db.lock().unwrap(), twin_environment());
                materialized.set(true);
                crate::volume::PullOutcome::Materialized
            },
        )
        .await
        .unwrap()
        .into_inner();
    assert!(materialized.get(), "the legacy build must not answer");
    assert_eq!(
        response.template_dir,
        root.path()
            .join(NAME)
            .join(twin().build_dir_name(&hash()))
            .to_string_lossy()
    );
}

/// A release that doesn't land in the required partition leaves the lookup
/// unanswered, rather than answered with the build that's there.
#[tokio::test]
async fn a_required_lookup_whose_release_lands_elsewhere_is_not_found() {
    let (_root, service) = legacy_only_fixture();
    let error = service
        .get_template_resolving(
            resolved_required_lookup(twin_environment()),
            async |_, _, _, _| Ok(generic_release()),
            // The release is the legacy build the node already holds.
            async |_, _, _| crate::volume::PullOutcome::Materialized,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
}

/// The path sandbox-manager's creates take, an exact digest with no caller
/// org, resolves the release inside the puller, which is told the partition
/// too.
#[tokio::test]
async fn a_required_lookup_on_the_default_path_pulls_rather_than_answer_with_the_legacy_build() {
    let (root, service) = legacy_only_fixture();
    let pulled = std::cell::Cell::new(false);
    let response = service
        .get_template_with(
            required_lookup(twin_environment()),
            async |_, _, _, _| panic!("exact digests aren't resolved before the cache"),
            async |_, _, _| panic!("the default path pulls through the puller"),
            async |spec, _| {
                assert_eq!(spec.required, Some(twin()), "the pull knows the partition");
                assert_eq!(
                    spec.environment,
                    Some(twin_environment()),
                    "the pull resolves the release bound to the required environment"
                );
                write_partition(root.path(), twin());
                insert_bound_build(&service.db.lock().unwrap(), twin_environment());
                pulled.set(true);
                crate::volume::PullOutcome::Materialized
            },
        )
        .await
        .unwrap()
        .into_inner();
    assert!(pulled.get(), "the legacy build must not answer");
    assert_eq!(
        response.template_dir,
        root.path()
            .join(NAME)
            .join(twin().build_dir_name(&hash()))
            .to_string_lossy()
    );
}

/// A legacy row bound to the required environment, as startup recovery
/// adopts a legacy-layout build in place, is that environment's build.
#[tokio::test]
async fn a_required_lookup_answers_with_an_adopted_legacy_build_bound_to_it() {
    let (root, service) = lookup_fixture();
    {
        let conn = service.db.lock().unwrap();
        crate::db::delete_build(&conn, NAME, &hash(), TemplateCachePartition::Legacy).unwrap();
        crate::db::delete_build(&conn, NAME, &hash(), twin()).unwrap();
        upsert_bound_build_in(&conn, twin_environment(), TemplateCachePartition::Legacy);
    }
    let mut request = required_lookup(twin_environment());
    request.get_mut().vcpu = None;
    request.get_mut().memory_mib = None;
    let response = service
        .get_template_resolving(
            request,
            async |_, _, _, _| panic!("cached exact digests resolve offline"),
            async |_, _, _| panic!("cached builds are not pulled"),
        )
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        response.template_dir,
        root.path().join(NAME).join(hash()).to_string_lossy()
    );
    assert_eq!(
        response.template.unwrap().environment,
        Some(twin_environment().to_string())
    );
}

#[tokio::test]
async fn a_required_lookup_needs_an_environment_and_an_exact_digest_and_isn_t_cached_only() {
    let (_root, service) = twin_fixture();
    let without_environment = {
        let mut request = lookup(None);
        request.get_mut().environment_required = true;
        request
    };
    let without_digest = {
        let mut request = required_lookup(twin_environment());
        request.get_mut().template.as_mut().unwrap().content_hash = None;
        request
    };
    let cached_only = {
        let mut request = required_lookup(twin_environment());
        request.get_mut().cached_only = true;
        request.get_mut().vcpu = None;
        request.get_mut().memory_mib = None;
        request
    };
    for (name, request) in [
        ("without environment", without_environment),
        ("without digest", without_digest),
        ("cached only", cached_only),
    ] {
        let error = service
            .get_template_resolving(
                request,
                async |_, _, _, _| panic!("{name}: refused before resolution"),
                async |_, _, _| panic!("{name}: refused before any pull"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{name}: {error}"
        );
    }
}

/// A required lookup's base-snapshot policy read takes the template's
/// settings by name and resolves no build, so another environment's build of
/// the digest isn't touched and kept from eviction by lookups it doesn't
/// serve.
#[tokio::test]
async fn a_required_lookup_touches_no_other_environment_s_build() {
    let (root, service) = legacy_only_fixture();
    let legacy_last_used = || {
        crate::db::last_used_at_for_test(
            &service.db.lock().unwrap(),
            NAME,
            &hash(),
            TemplateCachePartition::Legacy,
        )
    };
    // Plant 1, not 0: `last_used_at_for_test` reads an unparseable value as 0.
    crate::db::set_last_used_at_for_test(&service.db.lock().unwrap(), NAME, &hash(), 1).unwrap();
    let mut request = required_lookup(twin_environment());
    // Without snapshot dimensions, the lookup also reads the template's
    // base-snapshot policy.
    request.get_mut().vcpu = None;
    request.get_mut().memory_mib = None;
    service
        .get_template_with(
            request,
            async |_, _, _, _| panic!("exact digests aren't resolved before the cache"),
            async |_, _, _| panic!("the default path pulls through the puller"),
            async |_, _| {
                write_partition(root.path(), twin());
                insert_bound_build(&service.db.lock().unwrap(), twin_environment());
                crate::volume::PullOutcome::Materialized
            },
        )
        .await
        .unwrap();
    assert_eq!(legacy_last_used(), 1);
}

/// An authorized lookup that requires its environment's build resolves the
/// release bound to it, so its resolution names the environment; one that
/// only prefers it, or names none, resolves as before twins.
#[test]
fn a_required_lookup_resolves_with_its_environment() {
    use super::lookup::required_lookup_environment;
    let request =
        |environment: Option<String>, environment_required| crate::proto::GetTemplateRequest {
            template: Some(crate::proto::TemplateRef {
                name: "base".into(),
                content_hash: Some(hash()),
                tag: None,
                environment,
            }),
            environment_required,
            ..Default::default()
        };
    let twin = twin_environment();
    assert_eq!(
        required_lookup_environment(&request(Some(twin.to_string()), true)),
        Some(twin)
    );
    assert_eq!(
        required_lookup_environment(&request(Some(twin.to_string()), false)),
        None
    );
    assert_eq!(required_lookup_environment(&request(None, true)), None);
}
