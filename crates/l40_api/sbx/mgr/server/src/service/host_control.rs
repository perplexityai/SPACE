use std::time::Duration;

use pplx_space_common_grpc::{
    DEFAULT_GRPC_CONNECT_RETRY_POLICY, DEFAULT_LOCAL_GRPC_RETRY_POLICY, GrpcRetryContext,
    GrpcRetryPolicy,
};
use pplx_space_credential_injection::proto::ResolvedNetworkCredential;
use pplx_space_credmgr_client::{
    NETWORK_CREDENTIAL_RESOLUTION_TIMEOUT, proto::ResolveNetworkCredentialsRequest,
};
use pplx_space_net_common::EffectiveNetworkPolicyRef;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_spaced_guest_protocol::{validate_duration, validate_optional_reason};
use pplx_space_spaced_protocol::proto::host_control::host_control_server::HostControl;
use pplx_space_spaced_protocol::proto::host_control::{
    ActivityState as HostControlActivityState, Denied as HostControlDenied,
    GetNetworkPolicyRequest as HostControlGetNetworkPolicyRequest,
    GetNetworkPolicyResponse as HostControlGetNetworkPolicyResponse,
    IssueGatewayIntermediateCertificateRequest, IssueGatewayIntermediateCertificateResponse,
    RequestActiveForRequest as HostControlRequestActiveForRequest,
    RequestActiveForResponse as HostControlRequestActiveForResponse,
    RequestShutdownRequest as HostControlShutdownRequest,
    RequestShutdownResponse as HostControlShutdownResponse,
    SetActivityStateRequest as HostControlSetActivityStateRequest,
    SetActivityStateResponse as HostControlSetActivityStateResponse,
    request_shutdown_response::Outcome as HostControlShutdownOutcome,
};
use tonic::{Request, Response, Status};

use super::SandboxManagerService;
use super::activation_support::grpc_timeout_budget;
use super::network_policy::{EffectiveNetworkPolicy, effective_network_policy_ref};

// Add local authorization and transport headroom to the owning downstream
// budgets. Shorter caller deadlines win.
const CREDENTIAL_INJECTION_TIMEOUT: Duration = DEFAULT_GRPC_CONNECT_RETRY_POLICY
    .max_elapsed
    .saturating_add(NETWORK_CREDENTIAL_RESOLUTION_TIMEOUT)
    .saturating_add(Duration::from_secs(5));

// Credential Manager owns a 15-second provider-resolution budget. The local
// call allows response-forwarding headroom while remaining inside the complete
// GetNetworkPolicy budget above. DEFAULT_LOCAL_GRPC_RETRY_POLICY still bounds
// retries of fast transport failures; it must not bound one in-flight RPC.
const NETWORK_CREDENTIAL_PULL_TIMEOUT: Duration =
    NETWORK_CREDENTIAL_RESOLUTION_TIMEOUT.saturating_add(Duration::from_secs(5));

// While the node credential agent cannot be reached at all, as while it hands
// its socket to a restarted copy, resolution keeps retrying for the standard
// connect budget that CREDENTIAL_INJECTION_TIMEOUT already reserves. Statuses
// the agent answers, UNAVAILABLE included, keep the local retry window. The
// pull timeout and the caller's deadline still end every retry.
const CREDENTIAL_AGENT_UNREACHABLE_RETRY_POLICY: GrpcRetryPolicy =
    DEFAULT_GRPC_CONNECT_RETRY_POLICY;

/// The client's own transport failed the call: its connect was refused, or
/// the connection carrying it was lost before an answer. Such a call may have
/// reached the agent, but ResolveNetworkCredentials only reads, so it is safe
/// to repeat.
fn credential_agent_unreachable(status: &Status) -> bool {
    pplx_space_common_grpc::is_client_connect_failure(status)
        || pplx_space_common_grpc::is_client_transport_failure(status)
}

fn credential_resolution_deadline<T>(request: &Request<T>) -> (tokio::time::Instant, bool) {
    let started = tokio::time::Instant::now();
    let caller_timeout =
        grpc_timeout_budget(request).filter(|timeout| *timeout <= CREDENTIAL_INJECTION_TIMEOUT);
    (
        started + caller_timeout.unwrap_or(CREDENTIAL_INJECTION_TIMEOUT),
        caller_timeout.is_some(),
    )
}

struct ResolvedGatewayNetworkPolicy {
    sandbox: crate::db::SandboxRow,
    effective_policy: EffectiveNetworkPolicy,
    policy_ref: EffectiveNetworkPolicyRef,
    network_credentials: Vec<ResolvedNetworkCredential>,
}

impl ResolvedGatewayNetworkPolicy {
    fn into_response(self) -> HostControlGetNetworkPolicyResponse {
        HostControlGetNetworkPolicyResponse {
            effective_policy: Some(super::network_policy::network_policy_to_proto(
                &self.effective_policy.policy,
            )),
            inherited: self.effective_policy.inherited,
            network_tx_bytes: self.sandbox.network_tx_bytes,
            network_rx_bytes: self.sandbox.network_rx_bytes,
            effective_policy_ref: self.policy_ref.to_string(),
            network_credentials: self.network_credentials,
        }
    }
}

impl SandboxManagerService {
    async fn authenticate_gateway_policy_request(
        &self,
        request: Request<HostControlGetNetworkPolicyRequest>,
    ) -> Result<crate::db::SandboxRow, Status> {
        let service = self.clone();
        tokio::task::spawn_blocking(move || {
            service.authenticated_net_gateway_host_control_sandbox(&request)
        })
        .await
        .map_err(|error| Status::internal(format!("gateway authorization task failed: {error}")))?
    }

    /// Pull credential material within Credential Manager's provider budget.
    /// The caller owns the larger end-to-end deadline, including connection
    /// establishment and policy lookup.
    async fn fetch_injection_rules(
        &self,
        sandbox: &crate::db::SandboxRow,
        policy_ref: &EffectiveNetworkPolicyRef,
    ) -> Result<Vec<ResolvedNetworkCredential>, Status> {
        if !self.network_credentials_enabled {
            return Ok(Vec::new());
        }

        let pull = crate::metrics::reconcile::network_credential_pull();
        let execution_generation = sandbox
            .space_api_route_identity
            .execution_generation
            .ok_or_else(|| Status::failed_precondition("sandbox has no current execution"))?;
        let sandbox_id: SandboxId = sandbox
            .id
            .parse()
            .map_err(|_| Status::internal("stored sandbox ID is malformed"))?;
        let client = self
            .credential_manager_client
            .get_or_try_init(|| self.credential_manager_endpoint.connect())
            .await
            .map_err(|_| Status::unavailable("node credential agent is unavailable"))?
            .clone();
        let request = ResolveNetworkCredentialsRequest {
            sandbox_id: sandbox_id.to_string(),
            execution_generation: execution_generation.get(),
            effective_network_policy_ref: policy_ref.to_string(),
        };
        let context = GrpcRetryContext::with_timeout(NETWORK_CREDENTIAL_PULL_TIMEOUT);
        let started = tokio::time::Instant::now();
        let mut unreachable_retries = 0;
        let credentials = loop {
            let attempt = pplx_space_common_grpc::retry_grpc_status_with_context(
                "credential-manager",
                "ResolveNetworkCredentials",
                DEFAULT_LOCAL_GRPC_RETRY_POLICY,
                context.clone(),
                || {
                    let mut client = client.clone();
                    let request = request.clone();
                    async move {
                        client
                            .resolve_network_credentials(request)
                            .await
                            .map(Response::into_inner)
                            .map(|mut response| std::mem::take(&mut response.credentials))
                    }
                },
            )
            .await;
            let status = match attempt {
                Ok(credentials) => break credentials,
                Err(status) if credential_agent_unreachable(&status) => status,
                Err(status) => return Err(status),
            };
            let budget = CREDENTIAL_AGENT_UNREACHABLE_RETRY_POLICY
                .max_elapsed
                .saturating_sub(started.elapsed())
                .min(context.remaining().unwrap_or(Duration::MAX));
            let Some(delay) = CREDENTIAL_AGENT_UNREACHABLE_RETRY_POLICY
                .backoff_delay(unreachable_retries)
                .filter(|delay| *delay < budget)
            else {
                return Err(status);
            };
            unreachable_retries += 1;
            tracing::debug!(
                sandbox_id = %sandbox.id,
                retry = unreachable_retries,
                retry_in = ?delay,
                error = %status,
                "node credential agent unreachable; retrying network credential resolution"
            );
            tokio::time::sleep(delay).await;
        };
        pull.finish(crate::metrics::reconcile::NetworkCredentialPullOutcome::Success);
        Ok(credentials)
    }

    async fn resolve_gateway_network_policy(
        &self,
        request: Request<HostControlGetNetworkPolicyRequest>,
    ) -> Result<ResolvedGatewayNetworkPolicy, Status> {
        let enforces_forward_rules = request.get_ref().enforces_egress_forward_rules;
        let sandbox = self.authenticate_gateway_policy_request(request).await?;
        if sandbox.pool_template.is_some() {
            return Err(Status::failed_precondition(
                "pool sandbox has no assigned network identity",
            ));
        }

        let effective_policy = self.effective_network_policy(&sandbox).await?;
        // Every gateway takes its policy from this pull, so this is the one
        // check no delivery path can skip. The refusal also withholds the
        // applied acknowledgement, and the gateway clears whatever policy it
        // had, which closes the sandbox's traffic until it can enforce them.
        if effective_policy.policy.has_egress_forward_rules() && !enforces_forward_rules {
            return Err(Status::failed_precondition(
                crate::gateway_capabilities::FORWARD_RULES_UNSUPPORTED,
            ));
        }
        let policy_ref = effective_network_policy_ref(&sandbox, &effective_policy)?;
        let network_credentials = if effective_policy.policy.network_credential_rules.is_empty() {
            Vec::new()
        } else {
            match self.fetch_injection_rules(&sandbox, &policy_ref).await {
                Ok(resolved) => resolved,
                Err(error) => {
                    tracing::warn!(
                        sandbox_id = %sandbox.id,
                        code = ?error.code(),
                        "network credential resolution failed; returning no material"
                    );
                    Vec::new()
                }
            }
        };

        Ok(ResolvedGatewayNetworkPolicy {
            sandbox,
            effective_policy,
            policy_ref,
            network_credentials,
        })
    }
}

#[tonic::async_trait]
impl HostControl for SandboxManagerService {
    async fn report_ssh_presence(&self, request: Request<()>) -> Result<Response<()>, Status> {
        let sandbox = self.authenticated_host_control_sandbox(&request)?;
        self.touch_runtime_state_for_stream_presence(
            &sandbox.id,
            super::activation_support::GuestActivityKind::Access,
        )
        .await?;
        Ok(Response::new(()))
    }

    async fn issue_gateway_intermediate_certificate(
        &self,
        request: Request<IssueGatewayIntermediateCertificateRequest>,
    ) -> Result<Response<IssueGatewayIntermediateCertificateResponse>, Status> {
        self.issue_gateway_authority(request)
            .await
            .map(Response::new)
    }

    async fn set_activity_state(
        &self,
        request: Request<HostControlSetActivityStateRequest>,
    ) -> Result<Response<HostControlSetActivityStateResponse>, Status> {
        let sandbox = self.authenticated_host_control_sandbox(&request)?;
        let _ = match HostControlActivityState::try_from(request.into_inner().state) {
            Ok(HostControlActivityState::Idle) => {
                self.set_guest_activity_state(&sandbox.id, true).await?
            }
            Ok(HostControlActivityState::Active) => {
                self.set_guest_activity_state(&sandbox.id, false).await?
            }
            Ok(HostControlActivityState::Unspecified) => {
                return Err(Status::invalid_argument("activity_state is required"));
            }
            Err(_) => return Err(Status::invalid_argument("unknown activity_state")),
        };
        Ok(Response::new(HostControlSetActivityStateResponse {
            outcome: None,
        }))
    }

    async fn request_active_for(
        &self,
        request: Request<HostControlRequestActiveForRequest>,
    ) -> Result<Response<HostControlRequestActiveForResponse>, Status> {
        let sandbox = self.authenticated_host_control_sandbox(&request)?;
        let hold_for = validate_duration("hold_for", request.into_inner().hold_for)?;
        let outcome = self.request_guest_active_for(&sandbox.id, hold_for).await?;
        Ok(Response::new(HostControlRequestActiveForResponse {
            outcome: Some(outcome),
        }))
    }

    async fn request_shutdown(
        &self,
        request: Request<HostControlShutdownRequest>,
    ) -> Result<Response<HostControlShutdownResponse>, Status> {
        let _ = self.authenticated_host_control_sandbox(&request)?;
        let _ = validate_optional_reason(request.into_inner().reason)?;
        Ok(Response::new(HostControlShutdownResponse {
            outcome: Some(HostControlShutdownOutcome::Denied(HostControlDenied {
                reason: "guest-requested shutdown is disabled".to_string(),
            })),
        }))
    }

    async fn get_network_policy(
        &self,
        request: Request<HostControlGetNetworkPolicyRequest>,
    ) -> Result<Response<HostControlGetNetworkPolicyResponse>, Status> {
        let (credential_deadline, has_caller_deadline) = credential_resolution_deadline(&request);
        let resolved = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(credential_deadline) => {
                return Err(if has_caller_deadline {
                    Status::cancelled("network credential caller deadline expired")
                } else {
                    Status::deadline_exceeded("network credential resolution timed out")
                });
            }
            result = self.resolve_gateway_network_policy(request) => result?,
        };
        // The gateway hasn't installed what it pulls yet, so a pull records
        // nothing. A policy not yet confirmed goes to the reconciler, which
        // asks the gateway to confirm it and records it for that gateway.
        let applied = resolved.sandbox.applied_network_policy_generation
            == resolved.effective_policy.generation
            && resolved.sandbox.applied_network_policy_source
                == Self::network_policy_applied_source(resolved.effective_policy.inherited);
        if !applied {
            self.network_policy_reconcile_queue
                .enqueue_keeping_backoff(resolved.sandbox.id.clone());
        }
        Ok(Response::new(resolved.into_response()))
    }
}

#[cfg(test)]
pub(in crate::service) mod tests;
