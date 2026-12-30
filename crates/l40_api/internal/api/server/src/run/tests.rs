use super::*;
use pplx_space_node_api_client::proto::{
    PublishNodeStateRequest, PublishedSandboxState, cluster_api_client::ClusterApiClient,
};
use prost::Message;
use tonic::Code;

#[tokio::test]
async fn cluster_api_decodes_a_large_full_sandbox_census() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://localhost/space")
        .unwrap();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(cluster_api_server(ClusterApiService::new(pool)))
            .serve_with_incoming(TcpIncoming::from(listener))
            .await
    });

    let request = PublishNodeStateRequest {
        node_id: "00000000-0000-7000-8000-000000000001".to_string(),
        sandbox_inventory_complete: true,
        sandboxes: (0..45_000)
            .map(|index| PublishedSandboxState {
                sandbox_id: format!("00000000-0000-7000-8000-{index:012x}"),
                present: true,
                status: Some("running".to_string()),
                content_hash: Some(format!("sha256:{:064x}", index)),
                ..PublishedSandboxState::default()
            })
            .collect(),
        // The handler validates this before any database access. Its error
        // confirms that the complete request reached application code.
        role: Some(i32::MAX),
        ..PublishNodeStateRequest::default()
    };
    assert!(request.encoded_len() > 4 * 1024 * 1024);

    let mut client = ClusterApiClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    let status = client.publish_node_state(request).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), format!("unknown node role {}", i32::MAX));
    // A receiver-first rollout must not acknowledge reports without an encoder.
    let disabled = client
        .report_sandbox_usage(crate::proto::ReportSandboxUsageRequest::default())
        .await
        .unwrap_err();
    assert_eq!(disabled.code(), Code::Unimplemented);
    server.abort();
}
