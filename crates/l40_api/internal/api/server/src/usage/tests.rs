use super::*;

#[derive(Default)]
struct Capture(std::sync::Mutex<Vec<(Report, Option<Owner>)>>);
impl UsageEncoder for Capture {
    fn try_enqueue(&self, report: Report, owner: Option<Owner>) -> Result<(), Full> {
        self.0.lock().map_err(|_| Full)?.push((report, owner));
        Ok(())
    }
}

#[tokio::test]
async fn registered_worker_can_relay_a_legacy_row() -> pplx_space_test_env::TestResult {
    use crate::proto::{
        cluster_api_client::ClusterApiClient, cluster_api_server::ClusterApiServer,
    };
    use crate::tests::{insert_data_plane_active_sandbox, insert_data_plane_worker_node};
    use tonic::transport::server::TcpIncoming;
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let node = crate::NodeId::new();
    let sandbox = SandboxId::new();
    insert_data_plane_worker_node(&db.pool, node, "127.0.0.1").await?;
    insert_data_plane_active_sandbox(&db.pool, sandbox, node).await?;
    let capture = Arc::new(Capture::default());
    let mut service = ClusterApiService::new(db.pool.clone());
    service.usage = Some(Arc::new(Receiver::new("local".into(), capture.clone())));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ClusterApiServer::new(service))
            .serve_with_incoming(TcpIncoming::from(socket))
            .await
    });
    let mut client = ClusterApiClient::connect(format!("http://{address}")).await?;
    let mut report = Report {
        node_id: node.to_string(),
        cluster_id: "local".into(),
        sandbox_id: sandbox.to_string(),
        event_id: Uuid::now_v7().to_string(),
        counter_epoch: Uuid::now_v7().to_string(),
        observed_at: Some(prost_types::Timestamp {
            seconds: 123,
            nanos: 45,
        }),
        is_final: true,
        segment_id: 1,
        running_ms: Some(99),
        ..Default::default()
    };
    client.report_sandbox_usage(report.clone()).await?;
    report.node_id = crate::NodeId::new().to_string();
    assert_eq!(
        client
            .report_sandbox_usage(report.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    report.node_id = node.to_string();
    report.event_id = Uuid::now_v7().to_string();
    report.usage_owner_json =
        Some(r#"{"tenant_id":null,"metadata":{"color":"blue","count":7,"enabled":true}}"#.into());
    client.report_sandbox_usage(report.clone()).await?;
    // An accepted node stops being accepted once its address moves.
    sqlx::query("UPDATE nodes SET address = '127.0.0.2'::inet WHERE id = $1")
        .bind(node.as_uuid())
        .execute(&db.pool)
        .await?;
    assert_eq!(
        client
            .report_sandbox_usage(report)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    server.abort();
    let seen = capture.0.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].1.as_ref().unwrap().metadata.len(), 3);
    assert!(seen[0].1.is_some());
    Ok(())
}

#[tokio::test]
async fn delayed_finals_and_nullable_counters_survive_replay() {
    let capture = Arc::new(Capture::default());
    let receiver = Receiver::new("local".into(), capture.clone());
    let id = SandboxId::new();
    let periodic = Report {
        cluster_id: "local".into(),
        node_id: Uuid::now_v7().to_string(),
        sandbox_id: id.to_string(),
        event_id: Uuid::now_v7().to_string(),
        counter_epoch: Uuid::now_v7().to_string(),
        segment_id: 2,
        observed_at: Some(prost_types::Timestamp {
            seconds: 301,
            nanos: 42,
        }),
        running_ms: Some(300000),
        allocated_vcpu_ms: Some(840000),
        allocated_memory_mib_ms: Some(614400000),
        cpu_usage_usec: Some(33),
        ..Default::default()
    };
    let prior = Report {
        segment_id: 1,
        is_final: true,
        event_id: Uuid::now_v7().to_string(),
        observed_at: Some(prost_types::Timestamp {
            seconds: 121,
            nanos: 1,
        }),
        running_ms: Some(120000),
        allocated_vcpu_ms: Some(360000),
        ..periodic.clone()
    };
    let old = Report {
        counter_epoch: Uuid::now_v7().to_string(),
        cpu_usage_usec: None,
        event_id: Uuid::now_v7().to_string(),
        ..prior.clone()
    };
    let mut reads = 0;
    let records = [periodic.clone(), prior.clone(), old, prior];
    for record in &records {
        let decoded = Report::decode(record.encode_to_vec().as_slice()).unwrap();
        let key = receiver.validate(&decoded).unwrap();
        receiver
            .accept(decoded, key, async {
                reads += 1;
                Ok(None)
            })
            .await
            .unwrap();
    }
    assert_eq!(reads, 2);
    let mut known = periodic.clone();
    known.usage_owner_json = Some(r#"{"tenant_id":null,"metadata":{"color":"blue"}}"#.into());
    receiver
        .accept(known.clone(), id, async { panic!("known owner queried") })
        .await
        .unwrap();
    // An unreadable snapshot is looked up (cached above), not refused.
    for json in ["{", "{}", r#"{"metadata":{}}"#] {
        let mut unreadable = periodic.clone();
        unreadable.usage_owner_json = Some(json.into());
        receiver
            .accept(unreadable, id, async { panic!("cached owner queried") })
            .await
            .unwrap();
    }
    known.usage_owner_json = Some("x".repeat(LIMIT));
    receiver.validate(&known).unwrap_err();
    let seen = capture.0.lock().unwrap();
    for ((actual, owner), expected) in seen.iter().zip(&records) {
        assert_eq!(actual, expected);
        assert!(owner.is_none());
    }
    assert_eq!(seen.len(), 8);
    assert!(seen[4].1.is_some());
    assert!(seen[5..].iter().all(|(_, owner)| owner.is_none()));
}
