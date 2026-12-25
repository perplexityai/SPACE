use pplx_space_node_api_client::proto::{
    FacetSyncOverride, GetReconciliationStatusRequest, NodeCtlStatus, ReconciliationStatus,
    TriggerStateReconciliationRequest,
};
use tonic::{Request, Status};

#[cfg(test)]
tokio::task_local! {
    /// What node-ctl answers in a test: the client dials one fixed socket path.
    static TEST_ANSWER: Result<(Vec<ReconciliationStatus>, Vec<FacetSyncOverride>), Status>;
}

async fn client() -> Result<pplx_space_node_api_client::NodeCtlLazyClient, Status> {
    Ok(pplx_space_node_api_client::node_ctl_lazy())
}

pub async fn reconciliation_status()
-> Result<(Vec<ReconciliationStatus>, Vec<FacetSyncOverride>), Status> {
    #[cfg(test)]
    if let Ok(answer) = TEST_ANSWER.try_with(Clone::clone) {
        return answer;
    }
    let mut client = client().await?;
    let response = client
        .get_reconciliation_status(Request::new(GetReconciliationStatusRequest {}))
        .await?
        .into_inner();
    Ok((response.reconciliations, response.sync_overrides))
}

pub async fn node_ctl_status() -> NodeCtlStatus {
    match reconciliation_status().await {
        Ok((reconciliations, sync_overrides)) => NodeCtlStatus {
            reachable: true,
            error: None,
            reconciliations,
            sync_overrides,
            reads_twin_metadata: None,
            serves_s3_volumes: None,
        },
        Err(error) => NodeCtlStatus {
            reachable: false,
            error: Some(error.message().to_string()),
            reconciliations: Vec::new(),
            sync_overrides: Vec::new(),
            reads_twin_metadata: None,
            serves_s3_volumes: None,
        },
    }
}

pub async fn node_ctl_status_if_present() -> Option<NodeCtlStatus> {
    if !std::path::Path::new(pplx_space_host_layout::paths::NODE_CTL_SOCKET).exists() {
        return None;
    }
    Some(node_ctl_status().await)
}

pub async fn trigger_state_reconciliation(
    request: TriggerStateReconciliationRequest,
) -> Result<(), Status> {
    let mut client = client().await?;
    client
        .trigger_state_reconciliation(Request::new(request))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
