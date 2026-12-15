//! `space-template-publish` — makes a cluster's pinned template releases
//! resolvable, so a freshly provisioned cluster can create a sandbox.
//!
//! A cluster whose Helm releases are all green still cannot create a sandbox
//! until `ClusterApi.FindTemplateRelease("seed", "latest")` resolves. That
//! needs two things per template: the builder's artifacts in *this* cluster's
//! object store, and the release rows that point at them. Registration state is
//! per-cluster database rows, so sharing another cluster's bucket supplies
//! bytes and never rows.
//!
//! For each `--template <name>@<content-hash>` pin, in the order given:
//!
//! 1. ask `FindTemplateRelease` for `latest`. If it resolves, this template is
//!    already published — **stop here**. Nothing is copied and nothing is
//!    registered, which is what makes a second run against a live cluster a
//!    no-op and what stops a pin from dragging `latest` backwards over a newer
//!    release a builder has since published;
//! 2. otherwise put the builder's three artifacts in the destination bucket,
//!    copying each from the source bucket server-side when the destination
//!    lacks it. The bytes never pass through this process;
//! 3. verify the destination `manifest.json` names this template and this
//!    content hash — the artifacts stay exactly as the builder authored them,
//!    and the pin is checked against them rather than trusted;
//! 4. register the template (tolerating one that already exists) and the
//!    release, tagged `latest` plus its own digest, with a self-describing
//!    storage URI derived from the destination bucket.
//!
//! Everything goes through the real ClusterApi RPCs. Nothing here writes
//! Postgres directly and nothing is staged onto a worker: each worker's
//! template-manager prefetch loop resolves the tags it tracks and pulls the
//! digests it is missing, so registering the release is the whole job.
//!
//! This crate is the whole job. The `space-template-publish` binary is a thin
//! `main` that parses flags, initializes logging, and calls [`run`], so a
//! deployment that needs private wiring can supply its own `main` against this
//! library without copying any of the publisher.

use std::str::FromStr;

use pplx_space_artifact_model::{
    StorageUri, TemplateArtifact, template_object_key, template_object_prefix,
};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_common::proto::ExecutionMetadata;
use pplx_space_execution_spec::RUNTIME_FIRECRACKER_ALIAS;
use pplx_space_node_api_client::cluster::{
    AuthenticatedClusterApiClient, ConnectClusterApiError,
    connect_from_env as connect_cluster_api_from_env,
};
use pplx_space_node_api_client::proto::{
    FindTemplateReleaseRequest, FindTemplateReleaseResponse, RegisterTemplateReleaseRequest,
    RegisterTemplateReleaseResponse, RegisterTemplateRequest, RegisterTemplateResponse,
};
use pplx_space_object_store::{
    ObjectCredentials, ObjectCredentialsError, ObjectStore, ObjectStoreError, ObjectTarget,
    S3ObjectStore,
};
use pplx_space_template_manifest::TemplateManifest;
pub use pplx_space_template_model::TemplateTag;
use pplx_space_template_model::{
    DEFAULT_TEMPLATE_TAG, TemplateName, TemplateParseError, TemplateReference,
    TemplateReferenceParseError, TemplateSelector, TemplateTagParseError,
};
use tokio::sync::OnceCell;
use tonic::Code;
use tracing::{info, warn};

/// Name the job logs under, shared with the binary's startup banner.
pub const SERVICE_NAME: &str = "space-template-publish";

/// One `(template, content hash)` pin from a cluster's publish list.
///
/// Spelled `<name>@<content-hash>` on the command line, which is exactly
/// [`TemplateReference`]'s digest form — so parsing goes through that shared
/// grammar rather than a second one, and this type only adds the constraint the
/// grammar deliberately does not have: a pin must name one immutable build, so a
/// tag or an abbreviated digest is rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TemplatePin {
    template: TemplateName,
    content_hash: ContentHash,
}

#[derive(Debug, thiserror::Error)]
pub enum TemplatePinParseError {
    #[error("template pin '{pin}' is not a valid template reference: {source}")]
    Reference {
        pin: String,
        #[source]
        source: TemplateReferenceParseError,
    },
    #[error(
        "template pin '{pin}' must name a full content hash ('<name>@sha256:<64 hex>'); a tag or \
         abbreviated digest would let the artifacts a pin resolves to change underneath it"
    )]
    NotAFullDigest { pin: String },
}

impl FromStr for TemplatePin {
    type Err = TemplatePinParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let reference: TemplateReference =
            value
                .parse()
                .map_err(|source| TemplatePinParseError::Reference {
                    pin: value.to_string(),
                    source,
                })?;
        let TemplateSelector::ArtifactDigest(digest) = reference.selector() else {
            return Err(TemplatePinParseError::NotAFullDigest {
                pin: value.to_string(),
            });
        };
        Ok(Self {
            content_hash: digest.content_hash(),
            template: reference.name().clone(),
        })
    }
}

impl std::fmt::Display for TemplatePin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.template.as_str(), self.content_hash)
    }
}

/// One `--tag` argument: either a bare `<tag>` applied to every pinned
/// template or a scoped `<template>=<tag>` applied only to `<template>`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishTag {
    template: Option<TemplateName>,
    tag: TemplateTag,
}

impl PublishTag {
    pub fn bare(tag: TemplateTag) -> Self {
        Self {
            template: None,
            tag,
        }
    }

    pub fn scoped(template: TemplateName, tag: TemplateTag) -> Self {
        Self {
            template: Some(template),
            tag,
        }
    }

    pub fn template(&self) -> Option<&TemplateName> {
        self.template.as_ref()
    }

    pub fn tag(&self) -> &TemplateTag {
        &self.tag
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PublishTagParseError {
    #[error("invalid scoped tag '{value}': extra '=' in tag name")]
    ExtraEquals { value: String },
    #[error("invalid template name in '--tag {value}': {source}")]
    InvalidTemplate {
        value: String,
        #[source]
        source: TemplateParseError,
    },
    #[error("invalid tag in '--tag {value}': {source}")]
    InvalidTag {
        value: String,
        #[source]
        source: TemplateTagParseError,
    },
    #[error("'--tag {value}' cannot target mutable 'latest'")]
    LatestForbidden { value: String },
}

impl FromStr for PublishTag {
    type Err = PublishTagParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Some((template_raw, tag_raw)) = value.split_once('=') {
            if tag_raw.contains('=') {
                return Err(PublishTagParseError::ExtraEquals {
                    value: value.to_string(),
                });
            }
            let template = TemplateName::parse(template_raw).map_err(|source| {
                PublishTagParseError::InvalidTemplate {
                    value: value.to_string(),
                    source,
                }
            })?;
            let tag =
                TemplateTag::parse(tag_raw).map_err(|source| PublishTagParseError::InvalidTag {
                    value: value.to_string(),
                    source,
                })?;
            if tag.as_str().eq_ignore_ascii_case(DEFAULT_TEMPLATE_TAG) {
                return Err(PublishTagParseError::LatestForbidden {
                    value: value.to_string(),
                });
            }
            Ok(Self::scoped(template, tag))
        } else {
            let tag =
                TemplateTag::parse(value).map_err(|source| PublishTagParseError::InvalidTag {
                    value: value.to_string(),
                    source,
                })?;
            if tag.as_str().eq_ignore_ascii_case(DEFAULT_TEMPLATE_TAG) {
                return Err(PublishTagParseError::LatestForbidden {
                    value: value.to_string(),
                });
            }
            Ok(Self::bare(tag))
        }
    }
}

impl std::fmt::Display for PublishTag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.template {
            Some(template) => write!(f, "{}={}", template.as_str(), self.tag.as_str()),
            None => f.write_str(self.tag.as_str()),
        }
    }
}

/// What one pin did, so the run's log reads as a per-template ledger.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PinOutcome {
    /// `latest` already resolved. Nothing was copied, nothing registered.
    AlreadyPublished,
    /// Every artifact was already in the destination bucket; only the release
    /// rows were missing.
    Registered,
    /// Artifacts were copied from the source bucket, then registered.
    CopiedAndRegistered,
}

impl PinOutcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyPublished => "already_published",
            Self::Registered => "registered",
            Self::CopiedAndRegistered => "copied_and_registered",
        }
    }
}

impl std::fmt::Display for PinOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Every way a publish run fails. Named per step so the Job's exit reason
/// identifies the pin and the artifact an operator has to look at.
#[derive(Debug, thiserror::Error)]
pub enum RunTemplatePublishError {
    #[error("--no-latest requires at least one --tag")]
    NoTagsConfigured,
    #[error("--tag cannot target mutable 'latest'")]
    LatestTagForbidden,
    #[error("scoped tag '{template}={tag}' does not match any pinned --template")]
    UnknownTagTemplate {
        template: TemplateName,
        tag: TemplateTag,
    },
    #[error(
        "{template}: --no-latest requires at least one matching --tag for every pinned template"
    )]
    TemplateMissingTags { template: TemplateName },
    #[error("cluster api connect failed: {0}")]
    ClusterApiConnect(#[from] ConnectClusterApiError),
    #[error(transparent)]
    Credentials(#[from] ObjectCredentialsError),
    #[error("{template}: looking up release tag '{tag}' failed: {source}")]
    FindRelease {
        template: TemplateName,
        tag: TemplateTag,
        #[source]
        source: tonic::Status,
    },
    #[error(
        "{template}: immutable tag '{tag}' already resolves to '{resolved}', not pinned {pinned}"
    )]
    TagConflict {
        template: TemplateName,
        tag: TemplateTag,
        resolved: String,
        pinned: ContentHash,
    },
    #[error("{template}: object store operation on '{key}' failed: {source}")]
    ObjectStore {
        template: TemplateName,
        key: String,
        #[source]
        source: ObjectStoreError,
    },
    #[error("{template}: manifest.json at '{key}' is not valid JSON: {source}")]
    ManifestMalformed {
        template: TemplateName,
        key: String,
        #[source]
        source: serde_json::Error,
    },
    #[error(
        "{template}: manifest.json at '{key}' describes {manifest_name}@{manifest_hash}, not the pinned release"
    )]
    ManifestMismatch {
        template: TemplateName,
        key: String,
        manifest_name: String,
        manifest_hash: String,
    },
    #[error(
        "{template}: manifest.json at '{key}' carries no content hash, so the pin cannot be \
         checked against the artifacts it claims"
    )]
    ManifestUnstamped { template: TemplateName, key: String },
    #[error("{template}: RegisterTemplate failed: {source}")]
    RegisterTemplate {
        template: TemplateName,
        #[source]
        source: tonic::Status,
    },
    #[error("{template}: RegisterTemplateRelease failed: {source}")]
    RegisterTemplateRelease {
        template: TemplateName,
        #[source]
        source: tonic::Status,
    },
}

/// Where a cluster's template artifacts live, and where they come from.
///
/// There is deliberately no key-prefix knob. Keys are always
/// `templates/<name>/<hash>/<file>`, because that is the one prefix the IAM
/// policies authorize — `builder_template_artifacts_publish` and
/// `template_artifacts_pull` are both scoped to `<bucket>/templates/*`. A prefix
/// input would be a setting whose only reachable value is the default, and whose
/// every other value fails at runtime with `AccessDenied`.
#[derive(Clone, Debug, Eq, PartialEq)]
struct BucketLocation {
    bucket: String,
    region: String,
}

impl BucketLocation {
    fn target<'a>(&'a self, key: &'a str) -> ObjectTarget<'a> {
        ObjectTarget {
            bucket: &self.bucket,
            key,
            region: &self.region,
            // Real S3 only: a custom endpoint and path-style addressing are the
            // local kind object store's business, and the kind stack has its own
            // publish Job.
            endpoint: None,
            path_style: false,
        }
    }

    /// The self-describing connection string a release in this location gets.
    fn storage_uri(&self, pin: &TemplatePin) -> String {
        StorageUri {
            bucket: self.bucket.clone(),
            key_prefix: template_object_prefix("", &pin.template, pin.content_hash),
            region: self.region.clone(),
            endpoint: None,
            path_style: false,
        }
        .to_string()
    }
}

/// Everything one publish run needs: the binary's flags, parsed.
///
/// The source bucket and region stay optional here rather than being resolved
/// by the caller, so the fallback to the destination — the shape every cluster
/// but one runs in — is the library's behavior and is covered by its tests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TemplatePublishRunConfig {
    /// Pins to settle, in the order given, so a template may be listed after
    /// the one it derives from.
    pub templates: Vec<TemplatePin>,

    /// Destination bucket: this cluster's own template-artifacts bucket.
    pub bucket: String,

    /// Destination bucket region.
    pub region: String,

    /// Bucket already holding the pinned builds. `None` means `bucket`, which
    /// makes the copy step a no-op for a cluster that already has its own
    /// artifacts.
    pub source_bucket: Option<String>,

    /// Source bucket region. `None` means `region`.
    pub source_region: Option<String>,

    /// Extra tags to attach to published releases. A bare `<tag>` applies to
    /// every pinned template; a scoped `<template>=<tag>` applies only to that
    /// template. When `no_latest` is false, `latest` is attached alongside
    /// these tags; when `no_latest` is true, only matching tags (plus each
    /// release's own digest) are attached.
    pub tags: Vec<PublishTag>,

    /// Do not attach or move the mutable `latest` tag. Requires at least one
    /// matching tag in `tags` for every pinned template and rejects `latest`.
    pub no_latest: bool,
}

impl TemplatePublishRunConfig {
    fn destination(&self) -> BucketLocation {
        BucketLocation {
            bucket: self.bucket.clone(),
            region: self.region.clone(),
        }
    }

    fn source(&self) -> BucketLocation {
        BucketLocation {
            bucket: self
                .source_bucket
                .clone()
                .unwrap_or_else(|| self.bucket.clone()),
            region: self
                .source_region
                .clone()
                .unwrap_or_else(|| self.region.clone()),
        }
    }

    fn resolved_tags_by_pin(&self) -> Result<Vec<Vec<TemplateTag>>, RunTemplatePublishError> {
        if self.no_latest && self.tags.is_empty() {
            return Err(RunTemplatePublishError::NoTagsConfigured);
        }

        for entry in &self.tags {
            if entry
                .tag()
                .as_str()
                .eq_ignore_ascii_case(DEFAULT_TEMPLATE_TAG)
            {
                return Err(RunTemplatePublishError::LatestTagForbidden);
            }
            if let Some(target_template) = entry.template()
                && !self
                    .templates
                    .iter()
                    .any(|pin| &pin.template == target_template)
            {
                return Err(RunTemplatePublishError::UnknownTagTemplate {
                    template: target_template.clone(),
                    tag: entry.tag().clone(),
                });
            }
        }

        let mut per_pin = Vec::with_capacity(self.templates.len());
        for pin in &self.templates {
            let mut resolved = Vec::new();
            if !self.no_latest {
                resolved.push(TemplateTag::latest());
            }
            for entry in &self.tags {
                if entry
                    .template()
                    .is_none_or(|target_template| target_template == &pin.template)
                    && !resolved.contains(entry.tag())
                {
                    resolved.push(entry.tag().clone());
                }
            }
            if self.no_latest && resolved.is_empty() {
                return Err(RunTemplatePublishError::TemplateMissingTags {
                    template: pin.template.clone(),
                });
            }
            per_pin.push(resolved);
        }
        Ok(per_pin)
    }
}

/// Settles every pin in `config`, in order: publishing what is missing and
/// leaving alone what already resolves.
pub async fn run(config: TemplatePublishRunConfig) -> Result<(), RunTemplatePublishError> {
    let per_pin_tags = config.resolved_tags_by_pin()?;
    let destination = config.destination();
    let source = config.source();
    let mut cluster_api = connect_cluster_api_from_env().await?;
    // Resolved on the first object-store call rather than up front: the steady
    // state is that every pin already resolves, and that run touches S3 not at
    // all — so it should not pay an STS round-trip, nor fail on a cluster whose
    // workload identity is broken while it has nothing to publish.
    let credentials = Credentials::default();
    let store = S3ObjectStore::new();

    info!(
        pins = config.templates.len(),
        destination_bucket = destination.bucket,
        source_bucket = source.bucket,
        no_latest = config.no_latest,
        "publishing pinned template releases"
    );

    for (pin, target_tags) in config.templates.iter().zip(&per_pin_tags) {
        let outcome = publish_pin(
            &mut cluster_api,
            &store,
            &credentials,
            &destination,
            &source,
            pin,
            target_tags,
        )
        .await?;
        info!(
            template = pin.template.as_str(),
            content_hash = %pin.content_hash,
            %outcome,
            "template pin settled"
        );
    }

    Ok(())
}

/// One process-lifetime snapshot of the AWS default credential chain, resolved
/// on first use.
#[derive(Default)]
struct Credentials(OnceCell<ObjectCredentials>);

impl Credentials {
    async fn get(&self) -> Result<&ObjectCredentials, RunTemplatePublishError> {
        self.0
            .get_or_try_init(ObjectCredentials::from_default_chain)
            .await
            .map_err(RunTemplatePublishError::from)
    }
}

trait TemplateReleaseRegistry {
    async fn find_template_release(
        &mut self,
        request: FindTemplateReleaseRequest,
    ) -> Result<FindTemplateReleaseResponse, tonic::Status>;

    async fn register_template(
        &mut self,
        request: RegisterTemplateRequest,
    ) -> Result<RegisterTemplateResponse, tonic::Status>;

    async fn register_template_release(
        &mut self,
        request: RegisterTemplateReleaseRequest,
    ) -> Result<RegisterTemplateReleaseResponse, tonic::Status>;
}

impl TemplateReleaseRegistry for AuthenticatedClusterApiClient {
    async fn find_template_release(
        &mut self,
        request: FindTemplateReleaseRequest,
    ) -> Result<FindTemplateReleaseResponse, tonic::Status> {
        AuthenticatedClusterApiClient::find_template_release(self, request)
            .await
            .map(tonic::Response::into_inner)
    }

    async fn register_template(
        &mut self,
        request: RegisterTemplateRequest,
    ) -> Result<RegisterTemplateResponse, tonic::Status> {
        AuthenticatedClusterApiClient::register_template(self, request)
            .await
            .map(tonic::Response::into_inner)
    }

    async fn register_template_release(
        &mut self,
        request: RegisterTemplateReleaseRequest,
    ) -> Result<RegisterTemplateReleaseResponse, tonic::Status> {
        AuthenticatedClusterApiClient::register_template_release(self, request)
            .await
            .map(tonic::Response::into_inner)
    }
}

async fn publish_pin(
    cluster_api: &mut impl TemplateReleaseRegistry,
    store: &impl ObjectStore,
    credentials: &Credentials,
    destination: &BucketLocation,
    source: &BucketLocation,
    pin: &TemplatePin,
    target_tags: &[TemplateTag],
) -> Result<PinOutcome, RunTemplatePublishError> {
    let missing = missing_target_tags(cluster_api, pin, target_tags).await?;
    if missing.is_empty() {
        // Mutable `latest` is deliberately skipped regardless of hash so a
        // routine publish never drags `latest` backwards; every explicit tag
        // has already been verified by `missing_target_tags` to resolve to
        // `pin.content_hash`.
        info!(
            template = pin.template.as_str(),
            pinned = %pin.content_hash,
            "all target tags already resolve; leaving this template alone"
        );
        return Ok(PinOutcome::AlreadyPublished);
    }

    let copied = ensure_artifacts(store, credentials, destination, source, pin).await?;
    let execution = verify_manifest(store, credentials, destination, pin).await?;

    // Re-checked immediately before writing the tags. Copying an artifact set
    // can take minutes, so re-checking skips already-published tags and fails
    // fast before registration; explicit tags are also sent via
    // `RegisterTemplateReleaseRequest.immutable_tags` so the server enforces
    // non-overwrite atomically inside the registration transaction.
    let missing = missing_target_tags(cluster_api, pin, target_tags).await?;
    if missing.is_empty() {
        info!(
            template = pin.template.as_str(),
            pinned = %pin.content_hash,
            "all target tags were published while artifacts were being copied; leaving tags alone"
        );
        return Ok(PinOutcome::AlreadyPublished);
    }
    let register_latest = missing
        .iter()
        .any(|tag| tag.as_str() == DEFAULT_TEMPLATE_TAG);
    register(
        cluster_api,
        destination,
        pin,
        execution,
        target_tags,
        register_latest,
    )
    .await?;

    Ok(if copied {
        PinOutcome::CopiedAndRegistered
    } else {
        PinOutcome::Registered
    })
}

/// Evaluates an existing tag lookup for `pin`.
///
/// Returns `Ok(true)` when the tag is missing and should be registered,
/// `Ok(false)` when it should be skipped, or `Err(TagConflict)` when any
/// explicit tag (`tag != "latest"`) already resolves to a content hash other
/// than `pin.content_hash`. The floor-rule skip for mismatched hashes applies
/// only to mutable `latest`.
fn should_register_tag(
    pin: &TemplatePin,
    tag: &TemplateTag,
    resolved: Option<&str>,
) -> Result<bool, RunTemplatePublishError> {
    let Some(resolved) = resolved else {
        return Ok(true);
    };
    if tag.as_str() != DEFAULT_TEMPLATE_TAG
        && !resolved
            .parse::<ContentHash>()
            .is_ok_and(|hash| hash == pin.content_hash)
    {
        return Err(RunTemplatePublishError::TagConflict {
            template: pin.template.clone(),
            tag: tag.clone(),
            resolved: resolved.to_string(),
            pinned: pin.content_hash,
        });
    }
    info!(
        template = pin.template.as_str(),
        tag = tag.as_str(),
        resolved,
        "target tag already resolves; skipping tag"
    );
    Ok(false)
}

/// Returns the subset of `target_tags` that do not currently resolve for `pin`.
///
/// Any explicit tag (`tag != "latest"`) that already resolves to a content hash
/// other than `pin.content_hash` returns [`RunTemplatePublishError::TagConflict`],
/// in both default mode and `--no-latest` mode.
async fn missing_target_tags(
    cluster_api: &mut impl TemplateReleaseRegistry,
    pin: &TemplatePin,
    target_tags: &[TemplateTag],
) -> Result<Vec<TemplateTag>, RunTemplatePublishError> {
    let mut missing = Vec::new();
    for tag in target_tags {
        let resolved = resolved_tag_hash(cluster_api, &pin.template, tag).await?;
        if should_register_tag(pin, tag, resolved.as_deref())? {
            missing.push(tag.clone());
        }
    }
    Ok(missing)
}

/// Content hash `tag` currently resolves to, or `None` when the template has
/// no release for `tag` yet.
async fn resolved_tag_hash(
    cluster_api: &mut impl TemplateReleaseRegistry,
    template: &TemplateName,
    tag: &TemplateTag,
) -> Result<Option<String>, RunTemplatePublishError> {
    let request = FindTemplateReleaseRequest {
        environment: None,
        generic_only: false,
        caller_org_id: None,
        template_name: template.as_str().to_string(),
        runtime: RUNTIME_FIRECRACKER_ALIAS.to_string(),
        tag: tag.as_str().to_string(),
    };
    match cluster_api.find_template_release(request).await {
        Ok(response) => match response.release {
            Some(release) => Ok(Some(release.hash)),
            // An OK response carrying no release is undocumented (the server
            // answers NOT_FOUND). Treat it as absent only for mutable `latest`;
            // fail closed for explicit tags so we never overwrite an existing tag.
            None if tag.as_str() == DEFAULT_TEMPLATE_TAG => Ok(None),
            None => Err(RunTemplatePublishError::FindRelease {
                template: template.clone(),
                tag: tag.clone(),
                source: tonic::Status::internal(
                    "FindTemplateRelease returned OK without a release",
                ),
            }),
        },
        Err(status) if status.code() == Code::NotFound => Ok(None),
        Err(source) => Err(RunTemplatePublishError::FindRelease {
            template: template.clone(),
            tag: tag.clone(),
            source,
        }),
    }
}

/// Puts every published artifact in the destination bucket, copying from the
/// source bucket server-side where the destination is missing or truncated.
/// Returns whether any copy ran.
async fn ensure_artifacts(
    store: &impl ObjectStore,
    credentials: &Credentials,
    destination: &BucketLocation,
    source: &BucketLocation,
    pin: &TemplatePin,
) -> Result<bool, RunTemplatePublishError> {
    let mut copied = false;
    for artifact in TemplateArtifact::PUBLISHED {
        // One key: the layout is fixed, so a given pin's artifact sits at the
        // same key in either bucket and only the bucket differs.
        let key = template_object_key("", &pin.template, pin.content_hash, artifact);

        let credentials = credentials.get().await?;
        let present = store
            .head(credentials, destination.target(&key))
            .await
            .map_err(|source| RunTemplatePublishError::ObjectStore {
                template: pin.template.clone(),
                key: key.clone(),
                source,
            })?;

        // A cluster with no separate source reads its own bucket, so both keys
        // address one object: there is nothing to compare it against and a copy
        // would be a self-copy. Its presence still has to be confirmed, though —
        // the builder uploads `manifest.json` *before* the rootfs, so a publish
        // that died in between leaves a manifest that verifies against a rootfs
        // that is not there. Registering that yields a `latest` no worker can
        // pull, and every later run skips it because `latest` now resolves.
        let self_sourced = destination.bucket == source.bucket;
        if self_sourced {
            if present.is_none() {
                return Err(RunTemplatePublishError::ObjectStore {
                    template: pin.template.clone(),
                    key: key.clone(),
                    source: ObjectStoreError::NotFound {
                        key: format!("{}/{key}", destination.bucket),
                    },
                });
            }
            continue;
        }

        let upstream = store
            .head(credentials, source.target(&key))
            .await
            .map_err(|source| RunTemplatePublishError::ObjectStore {
                template: pin.template.clone(),
                key: key.clone(),
                source,
            })?;

        let upstream_meta = match (present, upstream) {
            // A complete copy already. Sizes are the check available without
            // reading either object; the manifest verification below is what
            // actually pins the contents.
            (Some(here), Some(there)) if here.size == there.size => continue,
            // Nothing upstream to copy from, but the destination already holds
            // it. A cluster can reach this state legitimately: its own builder
            // published the release and the source bucket never had it.
            (Some(_), None) => {
                info!(
                    template = pin.template.as_str(),
                    key, "artifact present in the destination and absent upstream; keeping it"
                );
                continue;
            }
            // Nothing to copy from. Named as the source so the operator checks
            // the pin against the source bucket, not the destination.
            (_, None) => {
                return Err(RunTemplatePublishError::ObjectStore {
                    template: pin.template.clone(),
                    key: key.clone(),
                    source: ObjectStoreError::NotFound {
                        key: format!("{}/{key}", source.bucket),
                    },
                });
            }
            (_, Some(there)) => there,
        };

        info!(
            template = pin.template.as_str(),
            source_bucket = source.bucket,
            bucket = destination.bucket,
            key,
            "copying artifact into the destination bucket"
        );
        store
            .copy_object(
                credentials,
                source.target(&key),
                destination.target(&key),
                &upstream_meta,
            )
            .await
            .map_err(|error| RunTemplatePublishError::ObjectStore {
                template: pin.template.clone(),
                key: key.clone(),
                source: error,
            })?;
        copied = true;
    }
    Ok(copied)
}

/// Reads the destination `manifest.json`, checks it describes the pinned release
/// — so a wrong hash in a cluster's publish list fails here instead of producing
/// a release row that points at somebody else's bytes — and returns the build's
/// execution metadata for the registration to carry.
///
/// The metadata comes from the manifest rather than anywhere else for the same
/// reason the builder takes it from there: the manifest is hash-addressed, so
/// the value frozen at registration is the one the content hash implies.
/// Registration is first-write-wins on `(template_name, hash)`, so a release
/// registered without it keeps that gap.
async fn verify_manifest(
    store: &impl ObjectStore,
    credentials: &Credentials,
    destination: &BucketLocation,
    pin: &TemplatePin,
) -> Result<Option<ExecutionMetadata>, RunTemplatePublishError> {
    let key = template_object_key(
        "",
        &pin.template,
        pin.content_hash,
        TemplateArtifact::Manifest,
    );
    let bytes = store
        .get_bytes(credentials.get().await?, destination.target(&key))
        .await
        .map_err(|source| RunTemplatePublishError::ObjectStore {
            template: pin.template.clone(),
            key: key.clone(),
            source,
        })?;
    let manifest: TemplateManifest = serde_json::from_slice(&bytes).map_err(|source| {
        RunTemplatePublishError::ManifestMalformed {
            template: pin.template.clone(),
            key: key.clone(),
            source,
        }
    })?;

    match manifest_verdict(&manifest, pin) {
        ManifestVerdict::Matches => Ok(execution_metadata(&manifest, &pin.template, &key)),
        // Rejected rather than waved through with a warning. An unverifiable pin
        // is the one thing this check exists to prevent, and template-manager's
        // own recovery path rejects a manifest whose content hash disagrees with
        // the digest directory it sits under — so accepting one here registers a
        // release the node side will not accept.
        ManifestVerdict::Unstamped => Err(RunTemplatePublishError::ManifestUnstamped {
            template: pin.template.clone(),
            key,
        }),
        ManifestVerdict::Mismatch => Err(RunTemplatePublishError::ManifestMismatch {
            template: pin.template.clone(),
            key,
            manifest_name: manifest.name.clone(),
            manifest_hash: manifest.content_hash.clone(),
        }),
    }
}

/// Execution metadata to attach to the release, or `None` when the manifest
/// carries none it can vouch for.
///
/// A schema-invalid or legacy manifest is reported and dropped rather than
/// failing the publish: the release itself is still correct and pullable, and
/// the node side treats absent execution metadata as a value to fill in later.
fn execution_metadata(
    manifest: &TemplateManifest,
    template: &TemplateName,
    key: &str,
) -> Option<ExecutionMetadata> {
    match manifest.execution_metadata() {
        Ok(execution) => execution.map(ExecutionMetadata::from),
        Err(error) => {
            warn!(
                template = template.as_str(),
                key,
                %error,
                "manifest execution metadata failed schema validation; registering the release without it"
            );
            None
        }
    }
}

/// Outcome of checking a manifest against the pin that claims it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ManifestVerdict {
    Matches,
    /// The manifest predates normalization and carries no content hash, so
    /// there is nothing to compare.
    Unstamped,
    Mismatch,
}

fn manifest_verdict(manifest: &TemplateManifest, pin: &TemplatePin) -> ManifestVerdict {
    if manifest.content_hash.is_empty() {
        return ManifestVerdict::Unstamped;
    }
    // Parsed rather than string-compared: a malformed digest in the manifest is
    // a mismatch, not an inequality that happens to read the same way.
    let hash_matches = manifest
        .content_hash
        .parse::<ContentHash>()
        .is_ok_and(|hash| hash == pin.content_hash);
    // An empty name is the same pre-normalization gap as an empty hash, so it
    // is not evidence of a mismatch on its own.
    let name_matches = manifest.name.is_empty() || manifest.name == pin.template.as_str();
    if hash_matches && name_matches {
        ManifestVerdict::Matches
    } else {
        ManifestVerdict::Mismatch
    }
}

#[derive(Debug, PartialEq, Eq)]
struct RegistrationTags {
    tags: Vec<String>,
    immutable_tags: Vec<String>,
    bind_latest_if_absent: bool,
}

fn split_release_tags(
    pin: &TemplatePin,
    target_tags: &[TemplateTag],
    register_latest: bool,
) -> RegistrationTags {
    let explicit: Vec<String> = target_tags
        .iter()
        .filter(|tag| tag.as_str() != DEFAULT_TEMPLATE_TAG)
        .map(|tag| tag.as_str().to_string())
        .collect();
    if explicit.is_empty() {
        // Default `latest`-only publish: keep the legacy `tags` wire format so
        // callers without `--tag` remain compatible with older servers.
        let mut tags = Vec::with_capacity(2);
        tags.push(pin.content_hash.to_string());
        if register_latest {
            tags.push(DEFAULT_TEMPLATE_TAG.to_string());
        }
        RegistrationTags {
            tags,
            immutable_tags: Vec::new(),
            bind_latest_if_absent: false,
        }
    } else {
        // Explicit `--tag` publish: pass every requested explicit tag (and the
        // digest tag) in `immutable_tags` with `tags` empty, and carry `latest`
        // via `bind_latest_if_absent`. Servers built before fields 11-12 reject
        // empty `tags` with INVALID_ARGUMENT before opening a transaction, so
        // an old server can never move `latest` while ignoring `immutable_tags`.
        let mut immutable_tags = Vec::with_capacity(explicit.len() + 1);
        immutable_tags.push(pin.content_hash.to_string());
        for tag in explicit {
            if !immutable_tags.contains(&tag) {
                immutable_tags.push(tag);
            }
        }
        RegistrationTags {
            tags: Vec::new(),
            immutable_tags,
            bind_latest_if_absent: register_latest,
        }
    }
}

async fn register(
    cluster_api: &mut impl TemplateReleaseRegistry,
    destination: &BucketLocation,
    pin: &TemplatePin,
    execution: Option<ExecutionMetadata>,
    target_tags: &[TemplateTag],
    register_latest: bool,
) -> Result<(), RunTemplatePublishError> {
    match cluster_api
        .register_template(RegisterTemplateRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            name: pin.template.as_str().to_string(),
            description: None,
            org_id: None,
        })
        .await
    {
        Ok(_) => {}
        Err(status) if status.code() == Code::AlreadyExists => {}
        Err(source) => {
            return Err(RunTemplatePublishError::RegisterTemplate {
                template: pin.template.clone(),
                source,
            });
        }
    }

    let storage_uri = destination.storage_uri(pin);
    let RegistrationTags {
        tags,
        immutable_tags,
        bind_latest_if_absent,
    } = split_release_tags(pin, target_tags, register_latest);
    info!(
        template = pin.template.as_str(),
        content_hash = %pin.content_hash,
        storage_uri,
        ?tags,
        ?immutable_tags,
        bind_latest_if_absent,
        "registering release"
    );
    let response = cluster_api
        .register_template_release(RegisterTemplateReleaseRequest {
            system_publication_grant_id: None,
            tenant_publication_grant_id: None,
            template_name: pin.template.as_str().to_string(),
            runtime: RUNTIME_FIRECRACKER_ALIAS.to_string(),
            hash: pin.content_hash.to_string(),
            // Default publishes send `[content_hash, "latest"]`; explicit
            // `--tag` publishes leave `tags` empty and use `immutable_tags` +
            // `bind_latest_if_absent` so older servers fail closed before write.
            tags,
            // Every requested explicit `--tag` (plus the digest tag) is
            // confirmed atomically inside the registration transaction.
            immutable_tags: immutable_tags.clone(),
            bind_latest_if_absent,
            storage_connection_strings: vec![storage_uri],
            org_id: None,
            // Carried so a bootstrapped release is indistinguishable from a
            // builder-published one. Registration is first-write-wins, so a
            // release registered without it never gains it later.
            execution,
        })
        .await
        .map_err(|source| RunTemplatePublishError::RegisterTemplateRelease {
            template: pin.template.clone(),
            source,
        })?;

    // Fail closed if an older server ignored unknown proto field `immutable_tags`.
    for expected in &immutable_tags {
        if !response.tags.iter().any(|t| t.tag == *expected) {
            return Err(RunTemplatePublishError::RegisterTemplateRelease {
                template: pin.template.clone(),
                source: tonic::Status::unimplemented(format!(
                    "server did not register immutable tag '{expected}'; upgrade cluster-api"
                )),
            });
        }
    }
    if register_latest {
        let latest_in_response = response.tags.iter().any(|t| t.tag == DEFAULT_TEMPLATE_TAG);
        let looked_up_latest = if latest_in_response {
            None
        } else {
            resolved_tag_hash(cluster_api, &pin.template, &TemplateTag::latest()).await?
        };
        verify_latest_bound(pin, latest_in_response, looked_up_latest.as_deref())?;
    }
    Ok(())
}

fn verify_latest_bound(
    pin: &TemplatePin,
    latest_in_response: bool,
    looked_up_latest: Option<&str>,
) -> Result<(), RunTemplatePublishError> {
    if latest_in_response || looked_up_latest.is_some() {
        return Ok(());
    }
    Err(RunTemplatePublishError::RegisterTemplateRelease {
        template: pin.template.clone(),
        source: tonic::Status::failed_precondition(
            "template release was registered, but mutable tag 'latest' remains unbound (e.g. twin registration without 'latest' on the original release)",
        ),
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tag_tests {
    use super::*;

    fn pin(name: &str, byte: &str) -> TemplatePin {
        format!("{name}@sha256:{}", byte.repeat(32))
            .parse()
            .expect("valid pin")
    }

    fn base_config(templates: Vec<TemplatePin>) -> TemplatePublishRunConfig {
        TemplatePublishRunConfig {
            templates,
            bucket: "dest-bucket".to_string(),
            region: "us-east-1".to_string(),
            source_bucket: None,
            source_region: None,
            tags: Vec::new(),
            no_latest: false,
        }
    }

    #[test]
    fn publish_tag_parse_validation() {
        assert_eq!(
            "release-1".parse::<PublishTag>().expect("bare").to_string(),
            "release-1"
        );
        assert_eq!(
            "seed=release-1"
                .parse::<PublishTag>()
                .expect("scoped")
                .to_string(),
            "seed=release-1"
        );
        assert!(matches!(
            "seed=a=b".parse::<PublishTag>(),
            Err(PublishTagParseError::ExtraEquals { .. })
        ));
        assert!(matches!(
            "=release-1".parse::<PublishTag>(),
            Err(PublishTagParseError::InvalidTemplate { .. })
        ));
        assert!(matches!(
            "seed=".parse::<PublishTag>(),
            Err(PublishTagParseError::InvalidTag { .. })
        ));
        for bad in ["latest", "LATEST", "seed=latest", "seed=LATEST"] {
            assert!(matches!(
                bad.parse::<PublishTag>(),
                Err(PublishTagParseError::LatestForbidden { .. })
            ));
        }
    }

    #[test]
    fn resolved_tags_by_pin_rules() {
        let seed = pin("seed", "ab");
        let app = pin("app-prod", "cd");

        // Default mode attaches `latest` + split_release_tags prepends content_hash.
        let default_cfg = base_config(vec![seed.clone()]);
        let default_tags = default_cfg.resolved_tags_by_pin().expect("default");
        assert_eq!(default_tags, vec![vec![TemplateTag::latest()]]);
        assert_eq!(
            split_release_tags(&seed, &default_tags[0], true),
            RegistrationTags {
                tags: vec![seed.content_hash.to_string(), "latest".to_string()],
                immutable_tags: Vec::new(),
                bind_latest_if_absent: false,
            },
        );

        // --no-latest with scoped tags covers each pin and deduplicates.
        let scoped_cfg = TemplatePublishRunConfig {
            tags: vec![
                "seed=r1".parse().expect("tag"),
                "seed=r1".parse().expect("dup"),
                "app-prod=r2".parse().expect("tag"),
            ],
            no_latest: true,
            ..base_config(vec![seed.clone(), app.clone()])
        };
        let scoped = scoped_cfg.resolved_tags_by_pin().expect("scoped");
        assert_eq!(
            scoped[0]
                .iter()
                .map(TemplateTag::as_str)
                .collect::<Vec<_>>(),
            vec!["r1"]
        );
        assert_eq!(
            scoped[1]
                .iter()
                .map(TemplateTag::as_str)
                .collect::<Vec<_>>(),
            vec!["r2"]
        );

        // Fail-closed cases.
        assert!(matches!(
            TemplatePublishRunConfig {
                no_latest: true,
                ..base_config(vec![seed.clone()])
            }
            .resolved_tags_by_pin(),
            Err(RunTemplatePublishError::NoTagsConfigured)
        ));
        assert!(matches!(
            TemplatePublishRunConfig {
                tags: vec!["app-prod=r1".parse().expect("tag")],
                no_latest: true,
                ..base_config(vec![seed.clone()])
            }
            .resolved_tags_by_pin(),
            Err(RunTemplatePublishError::UnknownTagTemplate { .. })
        ));
        assert!(matches!(
            TemplatePublishRunConfig {
                tags: vec!["seed=r1".parse().expect("tag")],
                no_latest: true,
                ..base_config(vec![seed.clone(), app])
            }
            .resolved_tags_by_pin(),
            Err(RunTemplatePublishError::TemplateMissingTags { .. })
        ));
        assert!(matches!(
            TemplatePublishRunConfig {
                tags: vec![PublishTag::bare(TemplateTag::latest())],
                ..base_config(vec![seed])
            }
            .resolved_tags_by_pin(),
            Err(RunTemplatePublishError::LatestTagForbidden)
        ));
    }

    #[test]
    fn tag_conflict_and_split_release_tags() {
        let seed = pin("seed", "ab");
        let same = seed.content_hash.to_string();
        let other = format!("sha256:{}", "cd".repeat(32));
        let tag = TemplateTag::parse("release-1").expect("tag");

        assert!(should_register_tag(&seed, &tag, None).expect("missing registers"));
        assert!(!should_register_tag(&seed, &tag, Some(&same)).expect("same skips"));
        assert!(
            !should_register_tag(&seed, &TemplateTag::latest(), Some(&other))
                .expect("latest skips")
        );
        assert!(matches!(
            should_register_tag(&seed, &tag, Some(&other)),
            Err(RunTemplatePublishError::TagConflict { .. })
        ));

        let latest_only = split_release_tags(&seed, &[TemplateTag::latest()], true);
        assert_eq!(
            latest_only,
            RegistrationTags {
                tags: vec![same.clone(), "latest".to_string()],
                immutable_tags: Vec::new(),
                bind_latest_if_absent: false,
            }
        );

        let with_latest = split_release_tags(&seed, &[TemplateTag::latest(), tag.clone()], true);
        assert_eq!(
            with_latest,
            RegistrationTags {
                tags: Vec::new(),
                immutable_tags: vec![same.clone(), "release-1".to_string()],
                bind_latest_if_absent: true,
            }
        );

        let tag2 = TemplateTag::parse("release-2").expect("tag");
        let multiple_no_latest = split_release_tags(&seed, &[tag, tag2], false);
        assert_eq!(
            multiple_no_latest,
            RegistrationTags {
                tags: Vec::new(),
                immutable_tags: vec![
                    same.clone(),
                    "release-1".to_string(),
                    "release-2".to_string()
                ],
                bind_latest_if_absent: false,
            }
        );

        verify_latest_bound(&seed, true, None).expect("latest returned in response");
        verify_latest_bound(&seed, false, Some(&other)).expect("existing latest with other hash");
        verify_latest_bound(&seed, false, Some(&same)).expect("existing latest with same hash");
        assert!(matches!(
            verify_latest_bound(&seed, false, None),
            Err(RunTemplatePublishError::RegisterTemplateRelease { source, .. })
                if source.code() == Code::FailedPrecondition
        ));
    }
}
