//! One release-owned Secret, with an independent merge-patch key per SPACE
//! sandbox. No credentials are written to sandbox metadata or driver events.

use std::time::Duration;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::Secret;
use kube::api::{Api, Patch, PatchParams};
use pplx_space_public_api::PublicSandboxId;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use crate::binding::{Binding, BoundSandbox};

const API_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct SessionStore {
    pub(crate) api: Api<Secret>,
    pub(crate) name: String,
}

// Never forward a raw API error: it can include the response body.
#[derive(Debug, thiserror::Error)]
#[error("could not access driver session Secret")]
pub struct StoreError;

#[derive(Serialize, Deserialize)]
struct Entry {
    sandbox_id: String,
    name: String,
    workspace: String,
    template: String,
    token: String,
}

pub(crate) struct SavedSessions(Secret);

impl SavedSessions {
    pub(crate) fn token(&self, bound: &BoundSandbox) -> Option<String> {
        let key = bound.sandbox.id.to_string();
        let bytes = self.0.data.as_ref()?.get(&key)?;
        let entry: Entry = serde_json::from_slice(&bytes.0).ok()?;
        let binding = &bound.binding;
        (entry.sandbox_id == binding.sandbox_id.as_str()
            && entry.workspace == binding.workspace
            && entry.name == binding.name
            && entry.template == binding.template.to_string())
        .then_some(entry.token)
    }
}

impl SessionStore {
    pub fn in_cluster(name: String) -> Result<Self, StoreError> {
        let config = kube::Config::incluster_dns().map_err(|_| StoreError)?;
        let client = kube::Client::try_from(config).map_err(|_| StoreError)?;
        Ok(Self {
            api: Api::default_namespaced(client),
            name,
        })
    }

    pub(crate) async fn load(&self) -> Result<SavedSessions, StoreError> {
        timeout(API_TIMEOUT, self.api.get(&self.name))
            .await
            .map_err(|_| StoreError)?
            .map(SavedSessions)
            .map_err(|_| StoreError)
    }

    pub(crate) async fn patch(
        &self,
        id: PublicSandboxId,
        session: Option<(&Binding, &str)>,
    ) -> Result<(), StoreError> {
        let data = session
            .map(|(binding, token)| {
                serde_json::to_vec(&Entry {
                    sandbox_id: binding.sandbox_id.to_string(),
                    name: binding.name.clone(),
                    workspace: binding.workspace.clone(),
                    template: binding.template.to_string(),
                    token: token.to_owned(),
                })
                .map(ByteString)
            })
            .transpose()
            .map_err(|_| StoreError)?;
        let patch = Patch::Merge(serde_json::json!({"data": {(id.to_string()): data}}));
        timeout(
            API_TIMEOUT,
            self.api.patch(&self.name, &PatchParams::default(), &patch),
        )
        .await
        .map_err(|_| StoreError)?
        .map_err(|_| StoreError)?;
        Ok(())
    }
}
