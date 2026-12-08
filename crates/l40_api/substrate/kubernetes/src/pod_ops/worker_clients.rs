//! Clients and channels to the node services serving a sandbox pod, and the
//! builder node client.

use super::*;

impl KubernetesSubstrate {
    pub(crate) fn endpoint_for_pod_ip(
        pod_ip: PodIp,
        port: u16,
    ) -> Result<tonic::transport::Endpoint, SubstrateError> {
        let addr = pod_ip.socket_addr(port).to_string();
        Ok(node_api_endpoint(
            &addr,
            POD_WORKER_CONNECT_TIMEOUT,
            pplx_space_substrate::NODE_RPC_TIMEOUT,
        )?)
    }

    pub(crate) async fn pod_worker_client(
        pod_ip: PodIp,
        port: u16,
        connect_timeout: Duration,
    ) -> Option<pplx_space_substrate::RuntimeClient> {
        Self::worker_client_at(&pod_ip.socket_addr(port).to_string(), connect_timeout).await
    }

    /// [`Self::pod_worker_client`] for a node-api address resolved some other
    /// way, such as by node name.
    pub(crate) async fn worker_client_at(
        addr: &str,
        connect_timeout: Duration,
    ) -> Option<pplx_space_substrate::RuntimeClient> {
        let endpoint = pplx_space_common_grpc::internal_transport::qualify_endpoint(addr);
        Self::worker_channel_at(addr, connect_timeout)
            .await
            .map(|channel| pplx_space_substrate::RuntimeClient::new(channel, endpoint))
    }

    /// A client to the node-api on the Kubernetes worker `node_name`, and the
    /// address it was dialed at, or why there's none.
    pub(crate) async fn node_worker_client(
        &self,
        node_name: &str,
    ) -> Result<(String, pplx_space_substrate::RuntimeClient), String> {
        let target = NodeApiTarget {
            managed_by: pplx_space_node_model::NodeManagedBy::Kubernetes,
            role: pplx_space_node_model::NodeRole::Worker,
            direct_endpoint: None,
            substrate_node_id: Some(node_name),
        };
        let addr = self
            .try_resolve_node_api_endpoint(&target)
            .map_err(|error| format!("no node-api on node {node_name} ({error})"))?;
        let client = Self::worker_client_at(&addr, self.budgets.teardown_worker_connect)
            .await
            .ok_or_else(|| format!("node-api at {addr} unreachable"))?;
        Ok((addr, client))
    }

    pub(crate) async fn pod_worker_channel(
        pod_ip: PodIp,
        port: u16,
        connect_timeout: Duration,
    ) -> Option<Channel> {
        Self::worker_channel_at(&pod_ip.socket_addr(port).to_string(), connect_timeout).await
    }

    async fn worker_channel_at(addr: &str, connect_timeout: Duration) -> Option<Channel> {
        let endpoint = node_api_endpoint(
            addr,
            connect_timeout,
            pplx_space_substrate::NODE_RPC_TIMEOUT,
        )
        .ok()?;
        pplx_space_substrate::node_api_connect_endpoint(endpoint)
            .await
            .ok()?
            .connect()
            .await
            .ok()
    }

    pub(crate) async fn pod_worker_internal_client(
        pod_ip: PodIp,
        port: u16,
        connect_timeout: Duration,
        require_split_receipt_capability: bool,
    ) -> Result<Option<pplx_space_substrate::RuntimeInternalClient>, SubstrateError> {
        let Some(channel) = Self::pod_worker_channel(pod_ip, port, connect_timeout).await else {
            return Ok(None);
        };
        let policy_health_channel = pplx_space_substrate::node_api_channel(
            channel.clone(),
            pplx_space_bearer_token::SpaceBearerToken::NodeApiInternal,
        );
        pplx_space_substrate::require_activation_policy_support(
            policy_health_channel,
            connect_timeout,
        )
        .await
        .map_err(|error| SubstrateError::Unavailable {
            message: error.to_string(),
        })?;
        if !require_split_receipt_capability {
            return Ok(Some(WorkerApiInternalClient::new(
                pplx_space_substrate::node_api_channel(
                    channel,
                    pplx_space_bearer_token::SpaceBearerToken::NodeApiInternal,
                ),
            )));
        }
        let health_channel = pplx_space_substrate::node_api_channel(
            channel.clone(),
            pplx_space_bearer_token::SpaceBearerToken::NodeApiInternal,
        );
        // This is the producer's proof that it reached a node-api which can
        // preserve the separate operation owner. Bound the local probe by the
        // same short budget as connection establishment; the surrounding Wake
        // phase has a much larger deadline and must not be consumed by a hung
        // health service before the actual lifecycle RPC is attempted.
        let response = match timeout(
            connect_timeout,
            tonic_health::pb::health_client::HealthClient::new(health_channel).check(
                tonic_health::pb::HealthCheckRequest {
                    service: pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE
                        .to_string(),
                },
            ),
        )
        .await
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "worker node-api operation-receipt capability check failed: {error}"
                    ),
                });
            }
            Err(_) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "worker node-api operation-receipt capability check exceeded {connect_timeout:?}"
                    ),
                });
            }
        };
        if response.into_inner().status
            != tonic_health::pb::health_check_response::ServingStatus::Serving as i32
        {
            return Err(SubstrateError::Unavailable {
                message: "worker node-api does not advertise split operation-receipt support"
                    .to_string(),
            });
        }
        Ok(Some(WorkerApiInternalClient::new(
            pplx_space_substrate::node_api_channel(
                channel,
                pplx_space_bearer_token::SpaceBearerToken::NodeApiInternal,
            ),
        )))
    }

    pub(crate) async fn builder_node_client(&self) -> Result<BuilderClient, ControllerError> {
        self.builder_node_client_at("space-builder-node-api:9800")
            .await
    }

    pub(crate) async fn builder_node_client_at(
        &self,
        addr: &str,
    ) -> Result<BuilderClient, ControllerError> {
        let endpoint = node_api_endpoint(
            addr,
            POD_WORKER_CONNECT_TIMEOUT,
            pplx_space_substrate::NODE_RPC_TIMEOUT,
        )
        .map_err(ControllerError::from)?;
        let channel = pplx_space_substrate::node_api_connect_endpoint(endpoint)
            .await?
            .connect_with_retry(
                "builder-node-api",
                addr,
                pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY,
            )
            .await
            .map_err(|err| {
                ControllerError::service_unavailable(format!(
                    "builder node-api not available: {err}"
                ))
            })?;
        Ok(BuilderClient::new(pplx_space_substrate::node_api_channel(
            channel,
            pplx_space_bearer_token::SpaceBearerToken::NodeApi,
        )))
    }
}
