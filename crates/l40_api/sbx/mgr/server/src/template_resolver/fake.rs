//! A scripted template resolver for tests.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use pplx_space_template_mgr_client::proto::{
    GetTemplateNetworkPolicyRequest, GetTemplateNetworkPolicyResponse, GetTemplateRequest,
    GetTemplateResponse, TemplateRef,
};

use super::{TemplateLookupError, TemplateResolver};

type Answer = dyn Fn(&GetTemplateRequest) -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError>
    + Send
    + Sync;

/// Which [`TemplateResolver`] method a lookup used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LookupChannel {
    /// [`TemplateResolver::get_template`]: a client dialed for the call.
    Dialed,
    /// [`TemplateResolver::get_template_on_shared_channel`].
    Shared,
    /// [`TemplateResolver::get_template_network_policy`], recorded as a
    /// lookup of the template's name.
    PolicyRead,
}

/// One lookup as the resolver received it.
#[derive(Clone, Debug)]
pub(crate) struct Lookup {
    pub(crate) channel: LookupChannel,
    pub(crate) metadata: tonic::metadata::MetadataMap,
    pub(crate) request: GetTemplateRequest,
}

/// Answers every lookup with a scripted result and records each lookup in
/// arrival order. A scripted connect failure reaches a shared-channel lookup
/// or a policy read as `Unavailable`, as a lazy channel reports it. A policy
/// read answers with the scripted answer's policy fields and without the
/// delay, as template-manager reads them from settings without a build.
pub(crate) struct FakeTemplateResolver {
    answer: Box<Answer>,
    lookups: Mutex<Vec<Lookup>>,
    delay: std::time::Duration,
    policy_read_refusal: Option<tonic::Status>,
    policy_read_delay: std::time::Duration,
    policy_read_gate: Option<Arc<PolicyReadGate>>,
}

/// Holds each policy read until the test lets it go: a read signals
/// `started`, then waits for `release`.
#[derive(Default)]
pub(crate) struct PolicyReadGate {
    pub(crate) started: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

impl FakeTemplateResolver {
    pub(crate) fn new(
        answer: impl Fn() -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self::answering(move |_| answer())
    }

    /// Answer each lookup from its request, as template-manager answers a
    /// lookup's environment preference from the builds it holds.
    pub(crate) fn answering(
        answer: impl Fn(
            &GetTemplateRequest,
        ) -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            answer: Box::new(answer),
            lookups: Mutex::new(Vec::new()),
            delay: std::time::Duration::ZERO,
            policy_read_refusal: None,
            policy_read_delay: std::time::Duration::ZERO,
            policy_read_gate: None,
        }
    }

    /// Hold each policy read at `gate`.
    pub(crate) fn gating_policy_reads(mut self, gate: Arc<PolicyReadGate>) -> Self {
        self.policy_read_gate = Some(gate);
        self
    }

    /// Answer each policy read only after `delay`.
    pub(crate) fn delaying_policy_reads(mut self, delay: std::time::Duration) -> Self {
        self.policy_read_delay = delay;
        self
    }

    /// Refuse every policy read with `status`, as a template-manager that
    /// predates the read or holds no settings for the template does.
    pub(crate) fn refusing_policy_reads(mut self, status: tonic::Status) -> Self {
        self.policy_read_refusal = Some(status);
        self
    }

    /// Answer each lookup only after `delay`, as a slow template-manager does.
    pub(crate) fn delayed(mut self, delay: std::time::Duration) -> Self {
        self.delay = delay;
        self
    }

    async fn wait(&self) {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }

    /// Refuse every lookup with `status`.
    pub(crate) fn refusing(status: tonic::Status) -> Self {
        Self::new(move || Err(TemplateLookupError::Rpc(status.clone())))
    }

    pub(crate) fn lookups(&self) -> Vec<Lookup> {
        self.lookups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn requests(&self) -> Vec<GetTemplateRequest> {
        self.lookups()
            .into_iter()
            .map(|lookup| lookup.request)
            .collect()
    }

    fn answer(
        &self,
        channel: LookupChannel,
        request: tonic::Request<GetTemplateRequest>,
    ) -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError> {
        let (metadata, _, request) = request.into_parts();
        let answer = match (channel, &self.policy_read_refusal) {
            (LookupChannel::PolicyRead, Some(status)) => {
                Err(TemplateLookupError::Rpc(status.clone()))
            }
            _ => (self.answer)(&request),
        };
        self.lookups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Lookup {
                channel,
                metadata,
                request,
            });
        answer
    }
}

#[async_trait::async_trait]
impl TemplateResolver for FakeTemplateResolver {
    async fn get_template(
        &self,
        request: tonic::Request<GetTemplateRequest>,
    ) -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError> {
        self.wait().await;
        self.answer(LookupChannel::Dialed, request)
    }

    async fn get_template_on_shared_channel(
        &self,
        request: tonic::Request<GetTemplateRequest>,
    ) -> Result<tonic::Response<GetTemplateResponse>, tonic::Status> {
        self.wait().await;
        self.answer(LookupChannel::Shared, request)
            .map_err(shared_channel_status)
    }

    async fn get_template_network_policy(
        &self,
        request: tonic::Request<GetTemplateNetworkPolicyRequest>,
    ) -> Result<tonic::Response<GetTemplateNetworkPolicyResponse>, tonic::Status> {
        if !self.policy_read_delay.is_zero() {
            tokio::time::sleep(self.policy_read_delay).await;
        }
        if let Some(gate) = &self.policy_read_gate {
            gate.started.notify_one();
            gate.release.notified().await;
        }
        let (metadata, extensions, request) = request.into_parts();
        let lookup = GetTemplateRequest {
            template: Some(TemplateRef {
                name: request.template,
                content_hash: None,
                tag: None,
                environment: None,
            }),
            ..Default::default()
        };
        let response = self
            .answer(
                LookupChannel::PolicyRead,
                tonic::Request::from_parts(metadata, extensions, lookup),
            )
            .map_err(shared_channel_status)?
            .into_inner();
        Ok(tonic::Response::new(GetTemplateNetworkPolicyResponse {
            network_policy: response.network_policy,
            network_policy_generation: response.network_policy_generation,
            network_policy_authority: response.network_policy_authority,
            network_policy_ref: response.network_policy_ref,
        }))
    }
}

fn shared_channel_status(error: TemplateLookupError) -> tonic::Status {
    match error {
        TemplateLookupError::Rpc(status) => status,
        TemplateLookupError::Connect(error) => tonic::Status::unavailable(error.to_string()),
    }
}

/// A resolver whose lookups all dial `socket`, a test-owned path nothing
/// binds. As when template-manager is down, a dialed lookup fails with a
/// connect error and a shared-channel lookup with `Unavailable`. The dial is
/// made once, without the host client's connect-retry budget.
pub(crate) fn unbound(socket: &Path) -> Arc<dyn TemplateResolver> {
    Arc::new(Unbound(socket.to_owned()))
}

struct Unbound(PathBuf);

fn endpoint() -> tonic::transport::Endpoint {
    tonic::transport::Endpoint::from_static("http://[::]:50051")
}

fn client(
    channel: tonic::transport::Channel,
) -> pplx_space_template_mgr_client::TemplateManagerGrpcClient {
    pplx_space_template_mgr_client::proto::template_manager_client::TemplateManagerClient::new(
        pplx_space_common_grpc::trace_grpc_client_transport(channel),
    )
}

#[async_trait::async_trait]
impl TemplateResolver for Unbound {
    async fn get_template(
        &self,
        request: tonic::Request<GetTemplateRequest>,
    ) -> Result<tonic::Response<GetTemplateResponse>, TemplateLookupError> {
        let channel = pplx_space_common_grpc::connect_uds_channel_with_endpoint(
            "template-manager",
            &self.0,
            endpoint(),
        )
        .await
        .map_err(pplx_space_template_mgr_client::ConnectError::from)?;
        Ok(client(channel).get_template(request).await?)
    }

    async fn get_template_on_shared_channel(
        &self,
        request: tonic::Request<GetTemplateRequest>,
    ) -> Result<tonic::Response<GetTemplateResponse>, tonic::Status> {
        client(pplx_space_common_grpc::connect_uds_channel_lazy(
            &self.0,
            endpoint(),
        ))
        .get_template(request)
        .await
    }

    async fn get_template_network_policy(
        &self,
        request: tonic::Request<GetTemplateNetworkPolicyRequest>,
    ) -> Result<tonic::Response<GetTemplateNetworkPolicyResponse>, tonic::Status> {
        client(pplx_space_common_grpc::connect_uds_channel_lazy(
            &self.0,
            endpoint(),
        ))
        .get_template_network_policy(request)
        .await
    }
}
