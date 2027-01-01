//! node-ctl's report that this node can serve an S3-backed volume
//! (`NodeCtlStatus.serves_s3_volumes`). The node serves one only when every
//! process that holds a part of it says so and the node's device check passes,
//! each from its own answer: the processes roll out separately, so node-ctl's
//! version says nothing about them.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pplx_space_common_grpc::ExpectedGrpcStatus;
use pplx_space_node_api_client::proto::PublishedNodeStatus;
use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::proto::{
    GetVolumeCapabilitiesRequest as NodeQuestion, GetVolumeCapabilitiesResponse as NodeAnswer,
};
use pplx_space_sbx_mgr_client::SandboxManagerGrpcClient;
use pplx_space_sbx_mgr_client::proto::{
    GetVolumeCapabilitiesRequest as SandboxQuestion, GetVolumeCapabilitiesResponse as SandboxAnswer,
};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::{Request, Response, Status};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// Several of node-api's report intervals, so one lost report changes nothing.
const NODE_API_REPORT_LIFETIME: Duration = Duration::from_secs(60);

/// One reading of every input. `None` is not known: not asked, not answered,
/// or an answer that doesn't say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct VolumeParts {
    pub(crate) sandbox_manager: Option<bool>,
    pub(crate) node_manager: Option<bool>,
    pub(crate) node_api: Option<bool>,
    pub(crate) device_check: Option<bool>,
}

/// Where node-ctl reads [`VolumeParts`] from. A trait so a test can stand in
/// for the node's processes.
#[tonic::async_trait]
pub(crate) trait VolumePartSources: Send + Sync {
    async fn read(&self) -> VolumeParts;

    /// Whether node-api's newest report says it serves them and still counts.
    fn node_api_serves(&self) -> bool;
}

/// The calls node-ctl makes to the node's processes, apart from their answers.
#[tonic::async_trait]
pub(crate) trait VolumeCalls: Send + Sync {
    async fn sandbox_manager(&self) -> Result<Response<SandboxAnswer>, Status>;
    async fn node_manager(&self) -> Result<Response<NodeAnswer>, Status>;
}

/// [`VolumeCalls`] over the node-local sockets.
pub(crate) struct LocalVolumeCalls {
    pub(crate) sandbox_manager: SandboxManagerGrpcClient,
    pub(crate) node_manager: NodeManagerGrpcClient,
}

#[tonic::async_trait]
impl VolumeCalls for LocalVolumeCalls {
    async fn sandbox_manager(&self) -> Result<Response<SandboxAnswer>, Status> {
        self.sandbox_manager
            .clone()
            .get_volume_capabilities(question(SandboxQuestion {}))
            .await
    }

    async fn node_manager(&self) -> Result<Response<NodeAnswer>, Status> {
        self.node_manager
            .clone()
            .get_volume_capabilities(question(NodeQuestion {}))
            .await
    }
}

/// A process built before the call existed answers UNIMPLEMENTED until it is
/// rolled forward, which [`answered`] reads as not known: no error to log.
fn question<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    ExpectedGrpcStatus::new(tonic::Code::Unimplemented).mark(&mut request);
    request
}

/// node-api's last report. node-api dials node-ctl, so node-ctl holds what it
/// said, and only for [`NODE_API_REPORT_LIFETIME`]: a node-api that stopped, or
/// that was rolled back to a release which doesn't report, becomes not known.
#[derive(Default)]
pub(crate) struct NodeApiReport(Mutex<Option<(Instant, bool)>>);

impl NodeApiReport {
    pub(crate) fn record(&self, serves_s3_volumes: bool) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Instant::now(), serves_s3_volumes));
    }

    fn current(&self) -> Option<bool> {
        let report = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        report
            .filter(|(at, _)| at.elapsed() < NODE_API_REPORT_LIFETIME)
            .map(|(_, serves_s3_volumes)| serves_s3_volumes)
    }
}

/// Whether the node serves S3-backed volumes, and until when the read behind
/// that counts. The default doesn't.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct VolumeAbility(Option<Instant>);

impl VolumeAbility {
    /// Whether the node serves them now. node-api's newest report is asked, not
    /// the one the read saw: a later one keeps the answer, a lapsed one ends it.
    pub(crate) fn holds(self, sources: &dyn VolumePartSources) -> bool {
        self.0.is_some_and(|until| Instant::now() < until) && sources.node_api_serves()
    }

    /// Whether it did when this was taken, whatever the time is now.
    pub(crate) fn was_true(self) -> bool {
        self.0.is_some()
    }
}

/// A node status on its way to the cluster, with what its `serves_s3_volumes`
/// rests on. A publish collects its inventory first, and the answer can run out
/// meanwhile, so the status is only given out through [`Self::at_send`].
#[derive(Clone)]
pub(crate) struct OutboundNodeStatus {
    pub(crate) status: PublishedNodeStatus,
    pub(crate) ability: VolumeAbility,
    pub(crate) sources: Arc<dyn VolumePartSources>,
}

impl OutboundNodeStatus {
    /// The status to send now.
    pub(crate) fn at_send(mut self) -> PublishedNodeStatus {
        if !self.ability.holds(&*self.sources)
            && let Some(node_ctl) = &mut self.status.node_ctl
        {
            node_ctl.serves_s3_volumes = Some(false);
        }
        self.status
    }
}

/// The last answer about the node, and the read of [`VolumeParts`] still under
/// way, so that a pass never waits for a process that hangs.
#[derive(Default)]
pub(crate) struct VolumeAnswer {
    reading: Option<JoinHandle<(Instant, bool)>>,
    last: Option<(Instant, bool)>,
}

impl VolumeAnswer {
    /// Start a read, unless one is still under way.
    pub(crate) async fn start(&mut self, sources: &Arc<dyn VolumePartSources>) {
        self.take_finished().await;
        if self.reading.is_none() {
            let sources = Arc::clone(sources);
            self.reading = Some(tokio::spawn(async move {
                let serves = serves_s3_volumes(sources.read().await);
                (Instant::now(), serves)
            }));
        }
    }

    /// The newest answer there is now; `None` before the first. A true answer
    /// holds for one wait for a process plus one `pass_interval`, and only
    /// while node-api's newest report says the same.
    pub(crate) async fn current(
        &mut self,
        sources: &dyn VolumePartSources,
        pass_interval: Duration,
    ) -> Option<VolumeAbility> {
        // Lets a read whose processes have already answered finish.
        tokio::task::yield_now().await;
        self.take_finished().await;
        self.last.map(|(at, serves)| {
            let ability = VolumeAbility(serves.then_some(at + ANSWER_TIMEOUT + pass_interval));
            if ability.holds(sources) {
                ability
            } else {
                VolumeAbility::default()
            }
        })
    }

    async fn take_finished(&mut self) {
        if let Some(read) = self.reading.take_if(|read| read.is_finished())
            && let Ok(answer) = read.await
        {
            self.last = Some(answer);
        }
    }
}

/// Asks each process anew and adds what node-api last reported.
pub(crate) struct NodeProcessVolumeParts<C> {
    pub(crate) calls: C,
    pub(crate) node_api: Arc<NodeApiReport>,
}

#[tonic::async_trait]
impl<C: VolumeCalls> VolumePartSources for NodeProcessVolumeParts<C> {
    async fn read(&self) -> VolumeParts {
        let (sandbox_manager, node_manager) = tokio::join!(
            answered(self.calls.sandbox_manager()),
            answered(self.calls.node_manager()),
        );
        VolumeParts {
            sandbox_manager: sandbox_manager.map(|answer| answer.serves_s3_volumes),
            node_manager: node_manager.as_ref().map(|answer| answer.serves_s3_volumes),
            node_api: self.node_api.current(),
            device_check: node_manager.and_then(|answer| answer.device_check),
        }
    }

    fn node_api_serves(&self) -> bool {
        self.node_api.current() == Some(true)
    }
}

/// The answer, or `None` when the call fails (an older process has no such RPC)
/// or takes longer than [`ANSWER_TIMEOUT`].
async fn answered<T>(call: impl Future<Output = Result<Response<T>, Status>>) -> Option<T> {
    tokio::time::timeout(ANSWER_TIMEOUT, call)
        .await
        .ok()?
        .ok()
        .map(Response::into_inner)
}

/// Whether the node serves an S3-backed volume: every input is `Some(true)`.
pub(crate) fn serves_s3_volumes(parts: VolumeParts) -> bool {
    let VolumeParts {
        sandbox_manager,
        node_manager,
        node_api,
        device_check,
    } = parts;
    [sandbox_manager, node_manager, node_api, device_check]
        .into_iter()
        .all(|input| input == Some(true))
}

#[cfg(test)]
mod tests;
