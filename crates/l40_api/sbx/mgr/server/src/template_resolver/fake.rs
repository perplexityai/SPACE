//! A scripted template resolver for tests.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use pplx_space_template_mgr_client::proto::{GetTemplateRequest, GetTemplateResponse};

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
/// as `Unavailable`, as a lazy channel reports it.
pub(crate) struct FakeTemplateResolver {
    answer: Box<Answer>,
    lookups: Mutex<Vec<Lookup>>,
    delay: std::time::Duration,
    /// Each lookup's own delay in arrival order, replacing `delay` while any
    /// is left; later lookups answer at once.
    delays: Option<Vec<std::time::Duration>>,
    started: std::sync::atomic::AtomicUsize,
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
            delays: None,
            started: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Answer each lookup only after `delay`, as a slow template-manager does.
    pub(crate) fn delayed(mut self, delay: std::time::Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Answer each lookup after its own delay in `delays`, in arrival order,
    /// and later ones at once.
    pub(crate) fn delayed_each(mut self, delays: Vec<std::time::Duration>) -> Self {
        self.delays = Some(delays);
        self
    }

    async fn wait(&self) {
        let started = self
            .started
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(delays) = &self.delays {
            let delay = delays.get(started).copied().unwrap_or_default();
            tokio::time::sleep(delay).await;
            return;
        }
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
        let answer = (self.answer)(&request);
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
            .map_err(|error| match error {
                TemplateLookupError::Rpc(status) => status,
                TemplateLookupError::Connect(error) => {
                    tonic::Status::unavailable(error.to_string())
                }
            })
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
}
