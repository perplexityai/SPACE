//! Configuration admission and policy sync
//! on behalf of a SPACE sandbox.
//!
//! OpenShell Gateway v0.1.13 holds every new sandbox at `PROVISIONING` with
//! `Ready=False` / `ConfigurationPending` until the sandbox's supervisor
//! reports, through `ReportSandboxConfiguration`, that it accepted the
//! effective configuration. SPACE runs no in-guest supervisor, so the driver
//! makes that report itself, authenticated as the sandbox with the
//! gateway-minted JWT the gateway passes in `DriverSandboxSpec.sandbox_token`.
//!
//! [`ConfigurationSync`] plays the supervisor's part for one sandbox: it
//! registers one supervisor instance, then acknowledges each configuration
//! generation the caller has put in force. Like the upstream supervisor, a
//! generation that cannot be applied is rejected only before anything was
//! accepted; afterwards the last accepted policy stays in force and only the
//! policy load is reported as failed.
//!
//! Credentials stay in memory unless the operator enables recovery with
//! a dedicated session Secret.

use std::fmt;
use std::time::{Duration, SystemTime};

use pplx_space_openshell_protocol::openshell::datamodel::v1::{
    WorkspaceSelector, workspace_selector::Selection,
};
use pplx_space_openshell_protocol::openshell::sandbox::v1::{
    GetSandboxConfigRequest, GetSandboxConfigResponse,
};
use pplx_space_openshell_protocol::openshell::v1::{
    ConfigurationAdmissionState, PolicyStatus, RefreshSandboxTokenRequest,
    ReportPolicyStatusRequest, ReportSandboxConfigurationRequest, SandboxConfigurationAdmission,
    open_shell_client::OpenShellClient,
};
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use url::Url;

/// The policy capability the gateway itself requests when it re-reads the
/// configuration to check an accepted report, so both reads see one
/// generation.
const POLICY_CEDAR_V1: &str = "openshell.policy.cedar.v1";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Configure TLS before opening the driver socket.
pub fn gateway_endpoint(
    endpoint: &Url,
    tls: Option<GatewayTls>,
) -> Result<Endpoint, tonic::transport::Error> {
    let endpoint = Endpoint::from_shared(endpoint.as_str().to_owned())?
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT);
    match tls {
        Some(tls) => {
            let mut config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(tls.ca));
            if let Some((cert, key)) = tls.client {
                config = config.identity(Identity::from_pem(cert, key));
            }
            endpoint.tls_config(config)
        }
        None => Ok(endpoint),
    }
}

/// PEM bytes, read at startup and never formatted for diagnostics.
pub struct GatewayTls {
    pub ca: Vec<u8>,
    pub client: Option<(Vec<u8>, Vec<u8>)>,
}

/// One sandbox as the gateway knows it, with the bearer that identifies its
/// supervisor.
#[derive(Clone)]
pub struct SandboxPrincipal {
    sandbox_id: String,
    name: String,
    workspace: String,
    bearer: AsciiMetadataValue,
}

impl SandboxPrincipal {
    /// Returns `None` when the gateway minted no token or the token cannot be
    /// sent as a header.
    #[must_use]
    pub fn new(sandbox_id: &str, name: &str, workspace: &str, token: &str) -> Option<Self> {
        let token = token.trim();
        if token.is_empty() {
            return None;
        }
        let mut bearer: AsciiMetadataValue = format!("Bearer {token}").parse().ok()?;
        bearer.set_sensitive(true);
        Some(Self {
            sandbox_id: sandbox_id.to_owned(),
            name: name.to_owned(),
            workspace: workspace.to_owned(),
            bearer,
        })
    }
}

impl fmt::Debug for SandboxPrincipal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SandboxPrincipal")
            .field("sandbox_id", &self.sandbox_id)
            .field("name", &self.name)
            .field("workspace", &self.workspace)
            .finish_non_exhaustive()
    }
}

/// Gateway client that calls supervisor RPCs as one sandbox.
#[derive(Debug, Clone)]
pub struct SandboxPrincipalClient {
    client: OpenShellClient<Channel>,
    principal: SandboxPrincipal,
    refresh_at: Option<tokio::time::Instant>,
    recovery: Option<Recovery>,
}

#[derive(Clone, Debug)]
struct Recovery {
    store: crate::session_store::SessionStore,
    id: pplx_space_public_api::PublicSandboxId,
    binding: crate::binding::Binding,
    dirty: bool,
}

impl SandboxPrincipalClient {
    #[must_use]
    pub fn new(channel: Channel, principal: SandboxPrincipal) -> Self {
        Self {
            client: OpenShellClient::new(channel),
            principal,
            // The create RPC supplies no expiry. Renew early to learn the
            // gateway's actual lifetime without parsing the bearer.
            refresh_at: Some(tokio::time::Instant::now() + Duration::from_secs(30)),
            recovery: None,
        }
    }

    pub(crate) fn enable_recovery(
        &mut self,
        store: crate::session_store::SessionStore,
        bound: &crate::binding::BoundSandbox,
        restored: bool,
    ) {
        self.recovery = Some(Recovery {
            store,
            id: bound.sandbox.id,
            binding: bound.binding.clone(),
            dirty: !restored,
        });
        if restored {
            self.refresh_at = Some(tokio::time::Instant::now());
        }
    }

    pub(crate) async fn checkpoint(&mut self) -> Result<(), crate::session_store::StoreError> {
        if let Some(state) = &mut self.recovery
            && state.dirty
        {
            let token = self
                .principal
                .bearer
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix("Bearer "))
                .ok_or(crate::session_store::StoreError)?;
            state
                .store
                .patch(state.id, Some((&state.binding, token)))
                .await?;
            state.dirty = false;
        }
        Ok(())
    }

    fn request<T>(&self, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request
            .metadata_mut()
            .insert("authorization", self.principal.bearer.clone());
        request
    }

    async fn refresh_if_due(&mut self) {
        if !self
            .refresh_at
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return;
        }
        // Retry promptly on transport failure, including a lost response.
        // A failed renewal must not block use of a still-valid credential.
        self.refresh_at = Some(tokio::time::Instant::now() + Duration::from_secs(5));
        let request = self.request(RefreshSandboxTokenRequest::default());
        let response = match self.client.refresh_sandbox_token(request).await {
            Ok(response) => response.into_inner(),
            Err(status) => {
                tracing::warn!(openshell_sandbox_id = %self.principal.sandbox_id,
                    code = %status.code(), "sandbox credential renewal failed");
                return;
            }
        };
        let Some(next) = SandboxPrincipal::new(
            &self.principal.sandbox_id,
            &self.principal.name,
            &self.principal.workspace,
            &response.token,
        ) else {
            return;
        };
        self.principal = next;
        if let Some(state) = &mut self.recovery {
            state.dirty = true;
        }
        self.refresh_at = response.expiration_time.map(|expiry| {
            let remaining = SystemTime::try_from(expiry)
                .ok()
                .and_then(|end| end.duration_since(SystemTime::now()).ok())
                .unwrap_or_default();
            tokio::time::Instant::now()
                + remaining
                    .mul_f64(0.8)
                    .clamp(Duration::from_secs(2), Duration::from_secs(3600))
        });
        tracing::info!(openshell_sandbox_id = %self.principal.sandbox_id, "renewed sandbox gateway credential");
    }

    /// The sandbox's effective configuration and its generation.
    pub async fn get_config(&mut self) -> Result<GetSandboxConfigResponse, tonic::Status> {
        let request = self.request(GetSandboxConfigRequest {
            workspace_scope: Some(WorkspaceSelector {
                selection: Some(Selection::Workspace(self.principal.workspace.clone())),
            }),
            name: self.principal.name.clone(),
            supported_capabilities: vec![POLICY_CEDAR_V1.to_owned()],
        });
        Ok(self.client.get_sandbox_config(request).await?.into_inner())
    }

    /// Reports one admission state. `expected_instance_id` fences a pending
    /// registration against a concurrent one.
    pub async fn report(
        &mut self,
        admission: SandboxConfigurationAdmission,
        expected_instance_id: String,
    ) -> Result<(), tonic::Status> {
        let request = self.request(ReportSandboxConfigurationRequest {
            sandbox_id: self.principal.sandbox_id.clone(),
            admission: Some(admission),
            expected_instance_id,
        });
        self.client.report_sandbox_configuration(request).await?;
        Ok(())
    }

    /// Reports whether the sandbox loaded policy `version`.
    pub async fn report_policy_status(
        &mut self,
        version: u32,
        status: PolicyStatus,
        load_error: String,
    ) -> Result<(), tonic::Status> {
        let request = self.request(ReportPolicyStatusRequest {
            sandbox_id: self.principal.sandbox_id.clone(),
            version,
            status: status.into(),
            load_error,
        });
        self.client.report_policy_status(request).await?;
        Ok(())
    }
}

/// The configuration admission handshake failed.
#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    #[error("gateway call failed: {}", .0.code())]
    Rpc(#[from] tonic::Status),
    #[error("gateway has not admitted the effective configuration: {0}")]
    NotAdmitted(String),
}

/// One effective configuration as the gateway identifies it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation {
    pub policy_version: u32,
    pub policy_hash: String,
    pub config_revision: u64,
    pub provider_env_revision: u64,
}

impl Generation {
    #[must_use]
    pub fn of(snapshot: &GetSandboxConfigResponse) -> Self {
        Self {
            policy_version: snapshot.version,
            policy_hash: snapshot.policy_hash.clone(),
            config_revision: snapshot.config_revision,
            provider_env_revision: snapshot.provider_env_revision,
        }
    }
}

/// What the driver did with one configuration generation.
#[derive(Debug, Clone, PartialEq)]
pub enum Acknowledged {
    /// The generation is accepted and its policy is loaded.
    Accepted(SandboxConfigurationAdmission),
    /// The first generation could not be applied; the sandbox never became
    /// ready.
    Rejected(SandboxConfigurationAdmission),
    /// A later generation could not be applied; the previous one stays in
    /// force.
    LoadFailed { policy_version: u32 },
}

/// Supervisor-side configuration state for one sandbox.
#[derive(Debug)]
pub struct ConfigurationSync {
    client: SandboxPrincipalClient,
    instance_id: Option<String>,
    accepted_any: bool,
    acknowledged: Option<Generation>,
}

impl ConfigurationSync {
    #[must_use]
    pub fn new(client: SandboxPrincipalClient) -> Self {
        Self {
            client,
            instance_id: None,
            accepted_any: false,
            acknowledged: None,
        }
    }

    /// The admitted configuration, when its generation is not the one last
    /// acknowledged.
    pub async fn changed(&mut self) -> Result<Option<GetSandboxConfigResponse>, AdmissionError> {
        self.client.refresh_if_due().await;
        if self.client.checkpoint().await.is_err() {
            tracing::warn!(openshell_sandbox_id = %self.client.principal.sandbox_id,
                "could not save renewed gateway session; retrying");
        }
        let snapshot = admitted(self.client.get_config().await?)?;
        if self.acknowledged.as_ref() == Some(&Generation::of(&snapshot)) {
            return Ok(None);
        }
        Ok(Some(snapshot))
    }

    /// Accepts `snapshot`, whose policy the caller has put in force.
    pub async fn accept(
        &mut self,
        snapshot: &GetSandboxConfigResponse,
    ) -> Result<Acknowledged, AdmissionError> {
        let instance_id = self.register(snapshot).await?;
        let accepted = admission(
            &instance_id,
            ConfigurationAdmissionState::Accepted,
            snapshot,
            String::new(),
        );
        // The gateway reads `expected_instance_id` only for pending registrations.
        self.client.report(accepted.clone(), String::new()).await?;
        self.accepted_any = true;
        self.acknowledged = Some(Generation::of(snapshot));
        self.report_policy(snapshot.version, PolicyStatus::Loaded, String::new())
            .await;
        Ok(Acknowledged::Accepted(accepted))
    }

    /// Refuses `snapshot`, whose policy cannot be put in force.
    pub async fn refuse(
        &mut self,
        snapshot: &GetSandboxConfigResponse,
        error: String,
    ) -> Result<Acknowledged, AdmissionError> {
        let acknowledged = if self.accepted_any {
            Acknowledged::LoadFailed {
                policy_version: snapshot.version,
            }
        } else {
            let instance_id = self.register(snapshot).await?;
            let rejected = admission(
                &instance_id,
                ConfigurationAdmissionState::Rejected,
                snapshot,
                error.clone(),
            );
            self.client.report(rejected.clone(), String::new()).await?;
            Acknowledged::Rejected(rejected)
        };
        self.acknowledged = Some(Generation::of(snapshot));
        self.report_policy(snapshot.version, PolicyStatus::Failed, error)
            .await;
        Ok(acknowledged)
    }

    /// Registers this supervisor instance once, fenced against the instance
    /// the gateway knew when `snapshot` was read.
    async fn register(
        &mut self,
        snapshot: &GetSandboxConfigResponse,
    ) -> Result<String, AdmissionError> {
        if let Some(instance_id) = &self.instance_id {
            return Ok(instance_id.clone());
        }
        let instance_id = new_instance_id();
        self.client
            .report(
                admission(
                    &instance_id,
                    ConfigurationAdmissionState::Pending,
                    snapshot,
                    String::new(),
                ),
                snapshot.configuration_instance_id.clone(),
            )
            .await?;
        self.instance_id = Some(instance_id.clone());
        Ok(instance_id)
    }

    /// Policy load reports feed `openshell policy list`; admission does not
    /// depend on them, so a failed report is only logged.
    async fn report_policy(&mut self, version: u32, status: PolicyStatus, load_error: String) {
        if let Err(error) = self
            .client
            .report_policy_status(version, status, load_error)
            .await
        {
            tracing::warn!(
                openshell_sandbox_id = %self.client.principal.sandbox_id,
                policy_version = version,
                code = %error.code(),
                "ReportPolicyStatus failed"
            );
        }
    }
}

fn admitted(
    snapshot: GetSandboxConfigResponse,
) -> Result<GetSandboxConfigResponse, AdmissionError> {
    if snapshot.configuration_admitted {
        Ok(snapshot)
    } else if snapshot.configuration_error.is_empty() {
        Err(AdmissionError::NotAdmitted("no detail".to_owned()))
    } else {
        Err(AdmissionError::NotAdmitted(snapshot.configuration_error))
    }
}

fn admission(
    instance_id: &str,
    state: ConfigurationAdmissionState,
    snapshot: &GetSandboxConfigResponse,
    error: String,
) -> SandboxConfigurationAdmission {
    SandboxConfigurationAdmission {
        instance_id: instance_id.to_owned(),
        state: state.into(),
        policy_version: snapshot.version,
        policy_hash: snapshot.policy_hash.clone(),
        config_revision: snapshot.config_revision,
        provider_env_revision: snapshot.provider_env_revision,
        error,
    }
}

/// The gateway requires a UUID. Each sync is a new supervisor instance.
fn new_instance_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

#[cfg(test)]
mod tests;
