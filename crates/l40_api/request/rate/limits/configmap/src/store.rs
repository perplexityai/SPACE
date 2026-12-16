//! Reading the limits, the version-guarded write, and the rotation after it.

use std::collections::BTreeMap;

use k8s_openapi::api::{apps::v1::Deployment, core::v1::ConfigMap};
use kube::api::{Api, ObjectMeta, Patch, PatchParams, PostParams};
use pplx_space_request_rate_limits::{RequestRateLimitConfig, RequestRateLimits};
use serde::Serialize;
use serde_json::json;

use crate::{
    LIMITS_KEY, LimitsStoreConfig, RESTARTED_AT_ANNOTATION, UPDATED_AT_ANNOTATION,
    UPDATED_BY_ANNOTATION,
};

/// The limits as stored, for the editor. All `None` when the ConfigMap is
/// missing; `limits` is `None` when it holds no document (the pods then run
/// the default limits).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StoredLimits {
    pub limits: Option<String>,
    /// The ConfigMap's `resourceVersion`; a replace must send it back.
    pub version: Option<String>,
    pub updated_by: Option<String>,
    pub updated_at: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum LimitsStoreError {
    #[error("invalid limits: {0}")]
    Invalid(String),
    #[error("the limits changed since they were loaded; reload and try again")]
    Conflict,
    #[error(
        "the limits were saved, but rotating {deployment} failed ({message}); reload and save again to retry"
    )]
    RotationFailed { deployment: String, message: String },
    #[error("the Kubernetes API failed: {0}")]
    Kubernetes(String),
}

/// The largest limits document [`LimitsStore::replace`] stores.
const MAX_LIMITS_BYTES: usize = 64 * 1024;

/// The limits ConfigMap and the Deployments that read it, in the client's
/// namespace.
#[derive(Clone)]
pub struct LimitsStore {
    configmaps: Api<ConfigMap>,
    deployments: Api<Deployment>,
    configmap: String,
    rotated: Vec<String>,
}

impl LimitsStore {
    /// The store `config` names, through the in-cluster (or kubeconfig)
    /// client.
    pub async fn connect(config: LimitsStoreConfig) -> Result<Self, String> {
        let client = pplx_space_kube_client::traced_kube_client_from_env()
            .await
            .map_err(|error| format!("no Kubernetes client: {error}"))?;
        Ok(Self::new(client, config))
    }

    pub fn new(client: kube::Client, config: LimitsStoreConfig) -> Self {
        tracing::info!(
            configmap = config.configmap,
            namespace = client.default_namespace(),
            deployments = ?config.deployments,
            "request rate limits kept in a ConfigMap"
        );
        Self {
            configmaps: Api::default_namespaced(client.clone()),
            deployments: Api::default_namespaced(client),
            configmap: config.configmap,
            rotated: config.deployments,
        }
    }

    pub async fn get(&self) -> Result<StoredLimits, LimitsStoreError> {
        let found = self
            .configmaps
            .get_opt(&self.configmap)
            .await
            .map_err(kube_error)?;
        Ok(found.map(stored).unwrap_or_default())
    }

    /// Store `limits`, stamped by `actor`, if the ConfigMap is still at
    /// `version` (`None`: it must not exist yet), then rotate the
    /// Deployments. The apiserver enforces the version.
    pub async fn replace(
        &self,
        limits: &str,
        version: Option<&str>,
        actor: &str,
    ) -> Result<StoredLimits, LimitsStoreError> {
        check_document(limits)?;
        // The apiserver parses resourceVersion as an integer and reads blank
        // or zero (`0`, `00`, ...) as no precondition, which would make this
        // an unconditional overwrite.
        if version.is_some_and(|version| version.trim().trim_start_matches('0').is_empty()) {
            return Err(LimitsStoreError::Invalid(
                "version must be the one the limits were loaded at".to_owned(),
            ));
        }
        let now = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .map_err(|error| LimitsStoreError::Kubernetes(error.to_string()))?;
        let metadata = ObjectMeta {
            name: Some(self.configmap.clone()),
            resource_version: version.map(str::to_owned),
            annotations: Some(BTreeMap::from([
                (UPDATED_BY_ANNOTATION.to_owned(), actor.to_owned()),
                (UPDATED_AT_ANNOTATION.to_owned(), now.clone()),
            ])),
            ..ObjectMeta::default()
        };
        let data = BTreeMap::from([(LIMITS_KEY.to_owned(), limits.to_owned())]);
        let written = match version {
            // A merge patch carrying a resourceVersion is refused (409) unless
            // it is current, and keeps the chart's labels.
            Some(_) => {
                let patch = json!({ "metadata": metadata, "data": data });
                self.configmaps
                    .patch(
                        &self.configmap,
                        &PatchParams::default(),
                        &Patch::Merge(&patch),
                    )
                    .await
            }
            None => {
                let configmap = ConfigMap {
                    metadata,
                    data: Some(data),
                    ..ConfigMap::default()
                };
                self.configmaps
                    .create(&PostParams::default(), &configmap)
                    .await
            }
        }
        .map_err(kube_error)?;
        tracing::info!(
            configmap = self.configmap,
            actor,
            limits,
            "request rate limits changed"
        );

        let rotation = json!({ "spec": { "template": { "metadata": { "annotations": {
            RESTARTED_AT_ANNOTATION: now,
        } } } } });
        for deployment in &self.rotated {
            self.deployments
                .patch(
                    deployment,
                    &PatchParams::default(),
                    &Patch::Merge(&rotation),
                )
                .await
                .map_err(|error| LimitsStoreError::RotationFailed {
                    deployment: deployment.clone(),
                    message: kube_message(&error),
                })?;
        }
        Ok(stored(written))
    }
}

/// The limits `document` sets, if the editor may store it. It is checked by
/// the same function space-api reads it with at startup
/// ([`RequestRateLimitConfig::limits_from`]), so a stored document never stops
/// space-api starting. The editor refuses two documents startup would accept:
/// a blank one, which startup reads as the default limits but an editor
/// sending nothing more likely means by mistake (`{}` says it), and one over
/// [`MAX_LIMITS_BYTES`].
pub(crate) fn check_document(document: &str) -> Result<RequestRateLimits, LimitsStoreError> {
    if document.trim().is_empty() {
        return Err(LimitsStoreError::Invalid(
            "the document is empty; send {} for the default limits".to_owned(),
        ));
    }
    // The pods read the document as one environment variable, which Linux
    // caps at 128 KiB; a bigger one would stop them starting.
    if document.len() > MAX_LIMITS_BYTES {
        return Err(LimitsStoreError::Invalid(format!(
            "the document is over {MAX_LIMITS_BYTES} bytes"
        )));
    }
    RequestRateLimitConfig::limits_from(document).map_err(LimitsStoreError::Invalid)
}

fn stored(configmap: ConfigMap) -> StoredLimits {
    let mut annotations = configmap.metadata.annotations.unwrap_or_default();
    StoredLimits {
        limits: configmap.data.and_then(|mut data| data.remove(LIMITS_KEY)),
        version: configmap.metadata.resource_version,
        updated_by: annotations.remove(UPDATED_BY_ANNOTATION),
        updated_at: annotations.remove(UPDATED_AT_ANNOTATION),
    }
}

/// The apiserver's own message rather than the client's rendering of the
/// whole status.
fn kube_message(error: &kube::Error) -> String {
    match error {
        kube::Error::Api(status) if !status.message.is_empty() => status.message.clone(),
        _ => error.to_string(),
    }
}

/// A stale version (409), a ConfigMap that appeared (409 AlreadyExists) or
/// disappeared (404) since it was loaded are all the editor's view being
/// out of date.
fn kube_error(error: kube::Error) -> LimitsStoreError {
    match &error {
        kube::Error::Api(status) if matches!(status.code, 404 | 409) => LimitsStoreError::Conflict,
        _ => LimitsStoreError::Kubernetes(kube_message(&error)),
    }
}

#[cfg(test)]
mod tests;
