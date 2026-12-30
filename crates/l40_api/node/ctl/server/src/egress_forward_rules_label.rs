//! Runs the Kubernetes controller's egress forward rules label task beside
//! the worker, with Sandbox Manager's health service as its source.

use std::path::PathBuf;
use std::time::Duration;

use futures_util::future::BoxFuture;
use pplx_space_env_vars::{Environment, ProcessEnvironment};
use pplx_space_node_ctl_kubernetes::egress_forward_rules::{
    self, DEFAULT_SHIM_PATH, KubeNodeLabel, ManagerAnswer, ManagerAssumption, ManagerServices,
    PUBLISH_LABEL_ENV, SHIM_PATH_ENV,
};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

/// Names one worker, by Kubernetes node name, whose label decision takes
/// Sandbox Manager's forward rules answers as served
/// ([`ManagerAssumption::ForwardRules`]), so a Kind scenario can see the
/// label set and removed on a real Node. Read only with `test-hooks`.
const ASSUME_FORWARD_RULES_HOOK: &str = "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED";

/// [`ManagerAssumption::ForwardRules`] when [`ASSUME_FORWARD_RULES_HOOK`]
/// names `node_name`; otherwise [`ManagerAssumption::None`].
fn assumption(env: &dyn Environment, node_name: &str) -> ManagerAssumption {
    let Some(named) = pplx_space_test_hooks::test_hook(env, ASSUME_FORWARD_RULES_HOOK) else {
        return ManagerAssumption::None;
    };
    let named = named.trim();
    // An empty hook names no worker, even one with an empty node name.
    if !named.is_empty() && named == node_name.trim() {
        ManagerAssumption::ForwardRules
    } else {
        ManagerAssumption::None
    }
}

/// The URI the channel is built with; every dial opens the socket instead.
const LOCAL_ENDPOINT_URI: &str = "http://[::]:50051";

/// Sandbox Manager's health service at `socket`: three checks on one
/// connection that is never redialed, so all three answers come from the
/// process that accepted it. A connection that closes between checks fails
/// the checks after it.
struct SandboxManagerHealth {
    socket: PathBuf,
}

impl SandboxManagerHealth {
    fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }
}

impl ManagerServices for SandboxManagerHealth {
    fn read(&self) -> BoxFuture<'_, ManagerAnswer> {
        Box::pin(async {
            use tonic_health::pb::health_check_response::ServingStatus;
            let Ok(endpoint) = tonic::transport::Endpoint::try_from(LOCAL_ENDPOINT_URI) else {
                return ManagerAnswer::default();
            };
            let Ok(channel) = pplx_space_common_grpc::connect_uds_single_connection_with_endpoint(
                "sandbox-manager",
                &self.socket,
                endpoint,
            )
            .await
            else {
                return ManagerAnswer::default();
            };
            let mut client = tonic_health::pb::health_client::HealthClient::new(
                pplx_space_common_grpc::trace_grpc_client_transport(channel),
            );
            let mut serving = async |service: &str| {
                client
                    .check(tonic_health::pb::HealthCheckRequest {
                        service: service.to_owned(),
                    })
                    .await
                    .is_ok_and(|response| {
                        response.into_inner().status == ServingStatus::Serving as i32
                    })
            };
            ManagerAnswer {
                guarded_lifecycle_v2: serving(
                    pplx_space_sbx_mgr_client::GUARDED_LIFECYCLE_V2_HEALTH_SERVICE,
                )
                .await,
                accepts_forward_rules: serving(
                    pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
                )
                .await,
                enforces_forward_rules: serving(
                    pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_HEALTH_SERVICE,
                )
                .await,
            }
        })
    }
}

/// The label task, if the Kubernetes controller runs, and the token that
/// stops it.
pub(crate) struct LabelTask(Option<(CancellationToken, AbortOnDropHandle<()>)>);

impl LabelTask {
    /// Reads [`PUBLISH_LABEL_ENV`] and [`SHIM_PATH_ENV`] once and logs them.
    pub(crate) fn start(
        node: Option<KubeNodeLabel>,
        poll_interval: Duration,
        shutdown: CancellationToken,
    ) -> Self {
        let Some(node) = node else {
            return Self(None);
        };
        let raw = std::env::var(PUBLISH_LABEL_ENV).ok();
        let publish = pplx_space_env_vars::env_flag(raw.as_deref(), false);
        let shim_path = std::env::var(SHIM_PATH_ENV)
            .ok()
            .filter(|path| !path.trim().is_empty())
            .map_or_else(|| PathBuf::from(DEFAULT_SHIM_PATH), PathBuf::from);
        let assumption = assumption(&ProcessEnvironment, node.node_name());
        tracing::info!(
            setting = PUBLISH_LABEL_ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            publish,
            shim_path = %shim_path.display(),
            ?assumption,
            poll_interval_secs = poll_interval.as_secs(),
            "egress forward rules node label"
        );
        let task = egress_forward_rules::spawn(
            publish,
            assumption,
            &shim_path,
            SandboxManagerHealth::new(pplx_space_sbx_mgr_client::SOCKET_PATH),
            node,
            poll_interval,
            shutdown.clone(),
        );
        Self(Some((shutdown, AbortOnDropHandle::new(task))))
    }

    /// Resolves once the task has ended other than by shutdown; never once
    /// shutdown has begun, or while there is no task.
    pub(crate) async fn ended(&mut self) -> Result<(), JoinError> {
        let Some((shutdown, task)) = &mut self.0 else {
            return std::future::pending().await;
        };
        let ended = task.await;
        if shutdown.is_cancelled() {
            return std::future::pending().await;
        }
        ended
    }
}

#[cfg(test)]
mod tests;
