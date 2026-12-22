use sha2::{Digest as _, Sha256};
use std::collections::HashMap;
use std::sync::Mutex;

use super::*;

#[test]
fn docker_hub_token_and_access_token_fields_are_compatible() {
    let response = serde_json::from_str::<client::TokenResponse>(
        r#"{"token":"signed-token","access_token":"signed-token"}"#,
    )
    .expect("Docker Hub token response should deserialize");

    assert_eq!(response.into_token().as_deref(), Some("signed-token"));
}

#[rstest::fixture]
fn manifest_body() -> Vec<u8> {
    br#"{"schemaVersion":2}"#.to_vec()
}

#[rstest::rstest]
fn manifest_without_digest_header_uses_computed_digest(manifest_body: Vec<u8>) {
    let expected = Digest::sha256(Sha256::digest(&manifest_body).into());

    let payload = client::verified_manifest_payload(None, manifest_body)
        .expect("registries may omit the manifest digest header");

    assert_eq!(payload.digest, expected);
}

#[rstest::rstest]
fn manifest_digest_header_must_match_body(manifest_body: Vec<u8>) {
    let digest_header = reqwest::header::HeaderValue::from_static(
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
    );

    let error = match client::verified_manifest_payload(Some(&digest_header), manifest_body) {
        Ok(_) => panic!("a mismatched manifest digest must be rejected"),
        Err(error) => error,
    };

    assert!(matches!(error, RegistryError::ManifestDigestMismatch));
}

#[rstest::rstest]
#[case("")]
#[case("..")]
#[case("registry.example/nested")]
#[case("registry.example/.")]
fn registry_that_is_not_one_path_component_is_refused(#[case] registry: &str) {
    let root = tempfile::tempdir().expect("create authentication root");
    let auth = EcrPullAuth::new(registry.to_string(), "token".to_string());

    let error = match auth.materialize(root.path(), "auth-") {
        Ok(_) => panic!("{registry:?} must be refused"),
        Err(error) => error,
    };

    assert!(matches!(error, RegistryError::RegistryNotPathComponent));
}

#[cfg(feature = "aws-ecr")]
#[rstest::fixture]
fn ecr_repositories() -> Vec<ecr::EcrRepository> {
    ecr::repositories_from_json(
        r#"[{"reference":"111111111111.dkr.ecr.us-east-1.amazonaws.com/example/browser-runtime","region":"us-east-1"}]"#,
        "ECR_REPOSITORIES",
    )
    .expect("valid ECR repository configuration")
}

#[cfg(feature = "aws-ecr")]
#[rstest::rstest]
fn ecr_allowlist_does_not_authorize_other_repositories_or_registries(
    ecr_repositories: Vec<ecr::EcrRepository>,
) {
    let allowed = "111111111111.dkr.ecr.us-east-1.amazonaws.com/example/browser-runtime:test"
        .parse()
        .expect("valid allowed ECR reference");
    let sibling = "111111111111.dkr.ecr.us-east-1.amazonaws.com/example/other:latest"
        .parse()
        .expect("valid sibling ECR reference");
    let other_account =
        "222222222222.dkr.ecr.us-east-1.amazonaws.com/example/browser-runtime:latest"
            .parse()
            .expect("valid cross-account ECR reference");
    let arbitrary_registry = "127.0.0.1:5000/example/browser-runtime:latest"
        .parse()
        .expect("valid private registry reference");

    let repository = ecr::repository_for(&allowed, &ecr_repositories)
        .expect("configured repository should be allowed");
    assert_eq!(repository.region.as_ref(), "us-east-1");
    assert!(ecr::repository_for(&sibling, &ecr_repositories).is_none());
    assert!(ecr::repository_for(&other_account, &ecr_repositories).is_none());
    assert!(ecr::repository_for(&arbitrary_registry, &ecr_repositories).is_none());
}

#[cfg(feature = "aws-ecr")]
#[rstest::rstest]
#[case("not JSON")]
#[case(r#"[{"reference":"not a reference","region":"us-east-1"}]"#)]
#[case(r#"[{"reference":"docker.io/library/python","region":""}]"#)]
fn invalid_ecr_repository_configuration_is_rejected(#[case] raw: &str) {
    ecr::repositories_from_json(raw, "ECR_REPOSITORIES").unwrap_err();
}

struct FixtureSource {
    payload: Vec<u8>,
}

fn payload(body: Vec<u8>) -> ManifestPayload {
    let digest = Digest::sha256(Sha256::digest(&body).into());
    ManifestPayload { digest, body }
}

#[async_trait]
impl ManifestSource for FixtureSource {
    async fn fetch(
        &self,
        _repository: &str,
        _manifest: &str,
    ) -> Result<ManifestPayload, RegistryError> {
        Ok(payload(self.payload.clone()))
    }
}

struct GraphSource {
    root: Vec<u8>,
    child: Vec<u8>,
    child_digest: Digest,
    fetched: Mutex<Vec<String>>,
}

#[async_trait]
impl ManifestSource for GraphSource {
    async fn fetch(
        &self,
        _repository: &str,
        manifest: &str,
    ) -> Result<ManifestPayload, RegistryError> {
        self.fetched.lock().unwrap().push(manifest.to_string());
        if manifest == "3.12-slim" {
            return Ok(payload(self.root.clone()));
        }
        if manifest == self.child_digest.to_string() {
            return Ok(payload(self.child.clone()));
        }
        Err(RegistryError::ManifestRejected {
            status: reqwest::StatusCode::NOT_FOUND,
        })
    }
}

#[rstest::rstest]
#[case(Arch::X86_64, "amd64")]
#[case(Arch::X86_64, "x86_64")]
#[case(Arch::Aarch64, "arm64")]
#[case(Arch::Aarch64, "aarch64")]
#[tokio::test]
async fn selected_manifest_alternate_urls_are_rejected(
    #[case] arch: Arch,
    #[case] image_arch: &str,
) {
    let source = FixtureSource {
        payload: format!(
            r#"{{
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": [{{
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
                    "size": 1,
                    "urls": ["http://169.254.169.254/latest/meta-data"],
                    "platform": {{"architecture": "{image_arch}", "os": "linux"}}
                }}]
            }}"#
        )
        .into_bytes(),
    };
    let reference = "docker.io/library/python:3.12-slim"
        .parse()
        .expect("valid OCI reference");

    let error = resolve_with_source(&reference, arch, &source)
        .await
        .expect_err("alternate descriptor URL must be rejected");

    assert!(matches!(error, RegistryError::AlternateDownloadUrls));
}

#[tokio::test]
async fn layer_alternate_urls_are_rejected() {
    let source = FixtureSource {
        payload: br#"{
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
                "size": 1
            },
            "layers": [{
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
                "size": 1,
                "urls": ["http://169.254.169.254/latest/meta-data"]
            }]
        }"#
        .to_vec(),
    };
    let reference = "docker.io/library/python:3.12-slim"
        .parse()
        .expect("valid OCI reference");

    let error = resolve_with_source(&reference, Arch::X86_64, &source)
        .await
        .expect_err("alternate layer URL must be rejected");

    assert!(matches!(error, RegistryError::AlternateDownloadUrls));
}

#[tokio::test]
async fn verified_manifest_graph_is_pinned_to_its_leaf_digest() {
    let child = br#"{
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "size": 1
        },
        "layers": [{
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
            "size": 1
        }]
    }"#
    .to_vec();
    let child_digest = payload(child.clone()).digest;
    let root = format!(
        r#"{{
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [{{
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": "{child_digest}",
                "size": {},
                "platform": {{"architecture": "amd64", "os": "linux"}}
            }}]
        }}"#,
        child.len()
    )
    .into_bytes();
    let root_digest = payload(root.clone()).digest;
    assert_ne!(root_digest, child_digest);
    let source = GraphSource {
        root,
        child,
        child_digest,
        fetched: Mutex::new(Vec::new()),
    };
    let reference = "docker.io/library/python:3.12-slim"
        .parse::<OciReference>()
        .expect("valid OCI reference");

    let resolved = resolve_with_source(&reference, Arch::X86_64, &source)
        .await
        .expect("safe graph should resolve");

    assert_eq!(
        resolved.reference,
        reference.clone_with_digest(child_digest.to_string())
    );
    assert_eq!(
        resolved.config_digest.to_string(),
        "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    );
    assert_eq!(
        *source.fetched.lock().unwrap(),
        ["3.12-slim".to_string(), child_digest.to_string()]
    );
}

const INDEX_MEDIA_TYPE: &str = "application/vnd.oci.image.index.v1+json";
const MANIFEST_MEDIA_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
const ROOT_TAG: &str = "3.12-slim";
const ALTERNATE_URL: &str = "http://169.254.169.254/latest/meta-data";

/// Serves documents by tag or digest and records every selector it was asked for.
#[derive(Default)]
struct MapSource {
    documents: HashMap<String, Vec<u8>>,
    fetched: Mutex<Vec<String>>,
}

impl MapSource {
    fn add(&mut self, body: Vec<u8>) -> IndexEntry {
        let digest = payload(body.clone()).digest;
        let size = body.len();
        self.documents.insert(digest.to_string(), body);
        IndexEntry { digest, size }
    }

    fn add_root(&mut self, body: Vec<u8>) -> Digest {
        let digest = payload(body.clone()).digest;
        self.documents.insert(ROOT_TAG.to_string(), body);
        digest
    }

    fn fetched(&self) -> Vec<String> {
        self.fetched.lock().unwrap().clone()
    }
}

#[async_trait]
impl ManifestSource for MapSource {
    async fn fetch(
        &self,
        _repository: &str,
        manifest: &str,
    ) -> Result<ManifestPayload, RegistryError> {
        self.fetched.lock().unwrap().push(manifest.to_string());
        self.documents
            .get(manifest)
            .map(|body| payload(body.clone()))
            .ok_or(RegistryError::ManifestRejected {
                status: reqwest::StatusCode::NOT_FOUND,
            })
    }
}

#[derive(Clone)]
struct IndexEntry {
    digest: Digest,
    size: usize,
}

fn image_manifest(layer: char, layer_urls: &[&str]) -> Vec<u8> {
    let mut layer_descriptor = serde_json::json!({
        "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
        "digest": format!("sha256:{}", layer.to_string().repeat(64)),
        "size": 1,
    });
    if !layer_urls.is_empty() {
        layer_descriptor["urls"] = serde_json::json!(layer_urls);
    }
    serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "size": 1,
        },
        "layers": [layer_descriptor],
    }))
    .unwrap()
}

fn image_index(entries: &[(&IndexEntry, &str, &str, &str)]) -> Vec<u8> {
    let manifests = entries
        .iter()
        .map(|(descriptor, media_type, os, arch)| {
            serde_json::json!({
                "mediaType": media_type,
                "digest": descriptor.digest.to_string(),
                "size": descriptor.size,
                "platform": {"architecture": arch, "os": os},
            })
        })
        .collect::<Vec<_>>();
    serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": INDEX_MEDIA_TYPE,
        "manifests": manifests,
    }))
    .unwrap()
}

fn python_reference() -> OciReference {
    format!("docker.io/library/python:{ROOT_TAG}")
        .parse()
        .expect("valid OCI reference")
}

#[rstest::rstest]
#[case(Arch::X86_64, "linux", "amd64", "linux", "x86_64")]
#[case(Arch::X86_64, "linux", "amd64", "linux", "x86-64")]
#[case(Arch::X86_64, "linux", "amd64", "linux", "AMD64")]
#[case(Arch::X86_64, "linux", "amd64", "Linux", "amd64")]
#[case(Arch::Aarch64, "linux", "arm64", "linux", "aarch64")]
#[case(Arch::Aarch64, "linux", "arm64", "LINUX", "ARM64")]
#[tokio::test]
async fn index_with_canonical_and_alias_entries_for_one_platform_is_ambiguous(
    #[case] arch: Arch,
    #[case] canonical_os: &str,
    #[case] canonical_arch: &str,
    #[case] alias_os: &str,
    #[case] alias_arch: &str,
) {
    let mut source = MapSource::default();
    let canonical = source.add(image_manifest('2', &[]));
    let alias = source.add(image_manifest('3', &[]));
    source.add_root(image_index(&[
        (
            &canonical,
            MANIFEST_MEDIA_TYPE,
            canonical_os,
            canonical_arch,
        ),
        (&alias, MANIFEST_MEDIA_TYPE, alias_os, alias_arch),
    ]));

    let error = resolve_with_source(&python_reference(), arch, &source)
        .await
        .expect_err("two entries for the target platform must be refused");

    assert!(matches!(error, RegistryError::MissingOrAmbiguousPlatform));
    assert_eq!(source.fetched(), [ROOT_TAG]);
}

#[rstest::rstest]
#[case(Arch::X86_64, "linux", "x86_64")]
#[case(Arch::X86_64, "linux", "X86_64")]
#[case(Arch::X86_64, "linux", "x86-64")]
#[case(Arch::X86_64, "Linux", "amd64")]
#[case(Arch::Aarch64, "linux", "aarch64")]
#[case(Arch::Aarch64, "LINUX", "AARCH64")]
#[tokio::test]
async fn index_with_only_an_alias_entry_resolves_to_that_child(
    #[case] arch: Arch,
    #[case] os: &str,
    #[case] image_arch: &str,
) {
    let mut source = MapSource::default();
    let child = source.add(image_manifest('2', &[]));
    source.add_root(image_index(&[(
        &child,
        MANIFEST_MEDIA_TYPE,
        os,
        image_arch,
    )]));
    let reference = python_reference();

    let resolved = resolve_with_source(&reference, arch, &source)
        .await
        .expect("alias platform entry should resolve");

    assert_eq!(
        resolved.reference,
        reference.clone_with_digest(child.digest.to_string())
    );
}

#[tokio::test]
async fn nested_index_resolves_to_the_leaf_manifest_digest() {
    let mut source = MapSource::default();
    let leaf = source.add(image_manifest('2', &[]));
    let inner = source.add(image_index(&[(
        &leaf,
        MANIFEST_MEDIA_TYPE,
        "linux",
        "amd64",
    )]));
    let root_digest = source.add_root(image_index(&[(&inner, INDEX_MEDIA_TYPE, "linux", "amd64")]));
    let reference = python_reference();

    let resolved = resolve_with_source(&reference, Arch::X86_64, &source)
        .await
        .expect("nested index should resolve");

    assert_ne!(leaf.digest, root_digest);
    assert_eq!(
        resolved.reference,
        reference.clone_with_digest(leaf.digest.to_string())
    );
    assert_eq!(
        source.fetched(),
        [
            ROOT_TAG.to_string(),
            inner.digest.to_string(),
            leaf.digest.to_string()
        ]
    );
}

#[rstest::rstest]
#[case(Arch::X86_64, "x86_64")]
#[case(Arch::Aarch64, "aarch64")]
#[tokio::test]
async fn alias_entry_with_alternate_layer_url_never_becomes_the_pull_target(
    #[case] arch: Arch,
    #[case] alias_arch: &str,
) {
    let canonical_arch = match arch {
        Arch::X86_64 => "amd64",
        Arch::Aarch64 => "arm64",
    };
    let mut source = MapSource::default();
    let clean = source.add(image_manifest('2', &[]));
    let alias = source.add(image_manifest('3', &[ALTERNATE_URL]));
    source.add_root(image_index(&[
        (&clean, MANIFEST_MEDIA_TYPE, "linux", canonical_arch),
        (&alias, MANIFEST_MEDIA_TYPE, "linux", alias_arch),
    ]));
    let reference = python_reference();

    let result = resolve_with_source(&reference, arch, &source).await;

    match result {
        Err(error) => assert!(matches!(error, RegistryError::MissingOrAmbiguousPlatform)),
        Ok(resolved) => assert_eq!(
            resolved.reference,
            reference.clone_with_digest(clean.digest.to_string()),
            "the pull target must be the checked clean child, not an index the puller selects from"
        ),
    }
    let fetched = source.fetched();
    assert!(
        !fetched
            .iter()
            .any(|selector| selector.contains(ALTERNATE_URL))
    );
    assert!(!fetched.contains(&alias.digest.to_string()));
}

#[tokio::test]
async fn single_manifest_resolves_to_its_own_digest() {
    let mut source = MapSource::default();
    let manifest_digest = source.add_root(image_manifest('2', &[]));
    let reference = python_reference();

    let resolved = resolve_with_source(&reference, Arch::X86_64, &source)
        .await
        .expect("single manifest should resolve");

    assert_eq!(
        resolved.reference,
        reference.clone_with_digest(manifest_digest.to_string())
    );
}

#[rstest::rstest]
#[case(Arch::X86_64)]
#[case(Arch::Aarch64)]
#[tokio::test]
async fn two_platform_index_resolves_each_arch_to_its_child(#[case] arch: Arch) {
    let mut source = MapSource::default();
    let amd64 = source.add(image_manifest('2', &[]));
    let arm64 = source.add(image_manifest('3', &[]));
    source.add_root(image_index(&[
        (&amd64, MANIFEST_MEDIA_TYPE, "linux", "amd64"),
        (&arm64, MANIFEST_MEDIA_TYPE, "linux", "arm64"),
    ]));
    let reference = python_reference();
    let expected = match arch {
        Arch::X86_64 => &amd64,
        Arch::Aarch64 => &arm64,
    };

    let resolved = resolve_with_source(&reference, arch, &source)
        .await
        .expect("two-platform index should resolve");

    assert_eq!(
        resolved.reference,
        reference.clone_with_digest(expected.digest.to_string())
    );
}
