//! Resolves an OCI image reference to its manifest and config digest on
//! Docker Hub or, with the `aws-ecr` feature, on an allowlisted Amazon ECR
//! repository, and writes ECR pull credentials as a containerd `hosts.toml`.

use async_trait::async_trait;
use oci_spec::distribution::Reference as OciReference;
use pplx_space_content_digest::{Digest, DigestParseError};
use pplx_space_cpu_arch::Arch;
use reqwest::StatusCode;

mod client;
#[cfg(feature = "aws-ecr")]
mod ecr;
mod ecr_auth;
mod manifest;

#[cfg(feature = "aws-ecr")]
pub use ecr::EcrConfigurationError;

const DOCKER_HUB_REGISTRY: &str = "docker.io";

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RegistryError {
    #[error("OCI image configuration exceeds the 4 MiB limit")]
    ImageConfigTooLarge,
    #[error("OCI manifest contains alternate download URLs")]
    AlternateDownloadUrls,
    #[error("OCI image registry is not supported")]
    UnsupportedRegistry,
    #[error("failed to configure the OCI registry client")]
    ClientConfiguration {
        #[source]
        source: reqwest::Error,
    },
    #[error("Docker Hub authentication request failed")]
    AuthenticationRequest {
        #[source]
        source: reqwest::Error,
    },
    #[error("Docker Hub authentication was rejected with status {status}")]
    AuthenticationRejected { status: StatusCode },
    #[error("Docker Hub authentication response was too large")]
    AuthenticationResponseTooLarge,
    #[error("Docker Hub authentication response was invalid")]
    InvalidAuthenticationResponse {
        #[source]
        source: serde_json::Error,
    },
    #[error("Docker Hub returned an empty authentication token")]
    EmptyAuthenticationToken,
    #[error("OCI registry manifest request failed")]
    ManifestRequest {
        #[source]
        source: reqwest::Error,
    },
    #[error("OCI registry manifest request was rejected with status {status}")]
    ManifestRejected { status: StatusCode },
    #[error("OCI registry manifest response was too large")]
    ManifestResponseTooLarge,
    #[error("OCI registry manifest digest is missing")]
    MissingManifestDigest,
    #[error("OCI registry manifest digest is invalid")]
    InvalidManifestDigest {
        #[source]
        source: DigestParseError,
    },
    #[error("OCI registry manifest body does not match its digest")]
    ManifestDigestMismatch,
    #[error("OCI registry manifest document is invalid")]
    InvalidManifest {
        #[source]
        source: serde_json::Error,
    },
    #[error("OCI image does not contain exactly one matching Linux platform")]
    MissingOrAmbiguousPlatform,
    #[error("OCI image index nesting exceeds the supported depth")]
    IndexNestingTooDeep,
    #[cfg(feature = "aws-ecr")]
    #[error(transparent)]
    EcrConfiguration(#[from] EcrConfigurationError),
    #[cfg(feature = "aws-ecr")]
    #[error("ECR repository is not allowed on this builder")]
    EcrRepositoryNotAllowed,
    #[cfg(feature = "aws-ecr")]
    #[error("ECR authentication request failed")]
    EcrAuthenticationRequest {
        #[source]
        source: Box<
            aws_sdk_ecr::error::SdkError<
                aws_sdk_ecr::operation::get_authorization_token::GetAuthorizationTokenError,
            >,
        >,
    },
    #[cfg(feature = "aws-ecr")]
    #[error("ECR returned no authorization token for the requested registry")]
    EmptyEcrAuthenticationToken,
    #[error("OCI registry name is not a single path component")]
    RegistryNotPathComponent,
    #[error("failed to create the ECR authentication directory {path}")]
    EcrAuthDirectory {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to serialize ECR authentication")]
    EcrAuthSerialization {
        #[source]
        source: toml::ser::Error,
    },
    #[error("failed to write ECR authentication file {path}")]
    EcrAuthFile {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
}

pub struct ManifestPayload {
    pub digest: Digest,
    pub body: Vec<u8>,
}

#[async_trait]
pub trait ManifestSource: Send + Sync {
    /// Returns the manifest bytes and their SHA-256 digest. [`resolve_with_source`] checks
    /// `digest` against the digest the reference or the parent index names, when there is one,
    /// pins the result to it, and does not hash `body` again.
    async fn fetch(
        &self,
        repository: &str,
        manifest: &str,
    ) -> Result<ManifestPayload, RegistryError>;
}

pub struct RegistrySession {
    manifest_source: client::RegistryManifestSource,
    ecr_pull_auth: Option<ecr_auth::EcrPullAuth>,
}

impl RegistrySession {
    fn new(
        manifest_source: client::RegistryManifestSource,
        ecr_pull_auth: Option<ecr_auth::EcrPullAuth>,
    ) -> Self {
        Self {
            manifest_source,
            ecr_pull_auth,
        }
    }

    pub fn manifest_source(&self) -> &dyn ManifestSource {
        &self.manifest_source
    }

    pub fn ecr_pull_auth(&self) -> Option<&ecr_auth::EcrPullAuth> {
        self.ecr_pull_auth.as_ref()
    }
}

pub async fn session_for(
    reference: &OciReference,
    #[cfg_attr(
        not(feature = "aws-ecr"),
        expect(
            unused_variables,
            reason = "only an `aws-ecr` build reads the parameter"
        )
    )]
    repositories_env: &'static str,
) -> Result<RegistrySession, RegistryError> {
    if reference.registry() == DOCKER_HUB_REGISTRY {
        let source = client::RegistryManifestSource::docker_hub(reference.repository()).await?;
        return Ok(RegistrySession::new(source, None));
    }
    #[cfg(feature = "aws-ecr")]
    {
        return ecr::session_for(reference, repositories_env).await;
    }
    #[cfg(not(feature = "aws-ecr"))]
    Err(RegistryError::UnsupportedRegistry)
}

pub use ecr_auth::{EcrAuthDirectory, EcrPullAuth};

#[cfg(feature = "aws-ecr")]
pub fn validate_configuration(repositories_env: &'static str) -> Result<(), EcrConfigurationError> {
    ecr::validate_configuration(repositories_env)
}

#[derive(Debug)]
pub struct ResolvedImage {
    pub reference: OciReference,
    pub config_digest: Digest,
}

pub async fn resolve_with_source(
    reference: &OciReference,
    arch: Arch,
    source: &dyn ManifestSource,
) -> Result<ResolvedImage, RegistryError> {
    manifest::resolve(reference, arch, source).await
}

#[cfg(test)]
mod tests;
