use super::*;
use crate::volume::{CacheFilesystem, FindReleaseError, PullOutcome, ResolvedRelease};
use pplx_space_artifact_model::TEMPLATE_ROOTFS_FILE;
use std::collections::HashSet;

const NAME: &str = "base";

fn hash() -> String {
    format!("sha256:{}", "a".repeat(64))
}

/// What stands between a lookup and the plain build dir it finds.
#[derive(Debug, Clone, Copy)]
enum Case {
    /// Nothing: the build is replaced by a pull of the same digest.
    Replaceable,
    /// The cache isn't btrfs, where a plain build dir is the expected shape.
    NotBtrfs,
    /// A sandbox depends on the digest.
    DependentSandbox,
    /// The cluster has no release of the digest, as for an imported build.
    NoRelease,
}

/// A btrfs-send restore asks template-manager for its parent build by exact
/// digest, as sandbox-manager does, on a node whose cached build of that
/// digest is a plain directory because the pull that installed it fell back
/// after a failed subvolume create. On a btrfs cache the lookup removes the
/// plain build and pulls the digest again, so the restore's parent is the
/// pulled build rather than one node-manager refuses. Where that isn't safe,
/// or the cache isn't btrfs, the lookup serves the cached build unchanged, as
/// before.
#[rstest::rstest]
#[case::replaceable(Case::Replaceable)]
#[case::not_btrfs(Case::NotBtrfs)]
#[case::dependent_sandbox(Case::DependentSandbox)]
#[case::no_release(Case::NoRelease)]
#[tokio::test]
async fn a_restore_s_parent_lookup_replaces_a_plain_build_dir_on_a_btrfs_cache(#[case] case: Case) {
    let root = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    insert_ready_build(&conn, NAME, &hash());
    let mut service = TemplateManagerService::new_with_template_root(conn, root.path()).unwrap();
    if !matches!(case, Case::NotBtrfs) {
        service = service.with_cache_filesystem(|_| CacheFilesystem::Btrfs);
    }
    if matches!(case, Case::DependentSandbox) {
        service = service.with_dependent_sandboxes(Arc::new(|| {
            Box::pin(async { Ok(HashSet::from([(NAME.to_string(), hash())])) })
        }));
    }
    let build_dir = root.path().join(NAME).join(hash());
    std::fs::create_dir_all(&build_dir).unwrap();
    std::fs::write(build_dir.join(TEMPLATE_ROOTFS_FILE), b"plain").unwrap();

    let lookup = || {
        internal_request(crate::proto::GetTemplateRequest {
            template: Some(crate::proto::TemplateRef {
                name: NAME.into(),
                content_hash: Some(hash()),
                tag: None,
                environment: None,
            }),
            caller_org_id: None,
            cached_only: false,
            vcpu: None,
            memory_mib: None,
            environment_required: false,
        })
    };
    let pulled = std::cell::Cell::new(false);
    let response = service
        .get_template_with(
            lookup(),
            async |name, content_hash, tag, caller_org| {
                assert!(!matches!(case, Case::NotBtrfs), "nothing to replace");
                assert_eq!((name, tag, caller_org), (NAME, "", None));
                assert_eq!(content_hash, hash());
                match case {
                    Case::NoRelease => Err(FindReleaseError::NotFound),
                    _ => Ok(ResolvedRelease {
                        hash: hash(),
                        storage_uris: vec!["s3://templates/base".into()],
                        visibility: pplx_space_node_api_client::proto::TemplateVisibility::Generic,
                        environment: None,
                    }),
                }
            },
            async |spec, _, release| {
                assert!(matches!(case, Case::Replaceable), "{case:?} must not pull");
                assert_eq!((spec.name, release.hash.as_str()), (NAME, hash().as_str()));
                // The pull starts from a clean slate, as it requires: the
                // plain build's row and dir are both gone.
                assert!(!build_dir.exists(), "the plain build dir is removed first");
                assert!(
                    crate::db::get_build(
                        &service.db.lock().unwrap(),
                        NAME,
                        &hash(),
                        crate::db::TemplateCachePartition::Legacy,
                    )
                    .unwrap()
                    .is_none(),
                    "the plain build's row is removed first"
                );
                std::fs::create_dir_all(&build_dir).unwrap();
                std::fs::write(build_dir.join(TEMPLATE_ROOTFS_FILE), b"pulled").unwrap();
                insert_ready_build(&service.db.lock().unwrap(), spec.name, &release.hash);
                pulled.set(true);
                PullOutcome::Materialized
            },
            async |_, _| panic!("a resolved release is materialized, not pulled by digest"),
        )
        .await
        .unwrap()
        .into_inner();

    assert_eq!(pulled.get(), matches!(case, Case::Replaceable));
    assert_eq!(response.template_dir, build_dir.to_string_lossy());
    let expected = if matches!(case, Case::Replaceable) {
        b"pulled".as_slice()
    } else {
        b"plain".as_slice()
    };
    assert_eq!(
        std::fs::read(build_dir.join(TEMPLATE_ROOTFS_FILE)).unwrap(),
        expected
    );

    // A build that was kept is served without another release lookup until
    // the retry interval passes.
    if !matches!(case, Case::Replaceable | Case::NotBtrfs) {
        service
            .get_template_with(
                lookup(),
                async |_, _, _, _| panic!("{case:?}: tried again within the interval"),
                async |_, _, _| panic!("{case:?}: tried again within the interval"),
                async |_, _| panic!("{case:?}: tried again within the interval"),
            )
            .await
            .unwrap();
    }
}
