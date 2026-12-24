//! Best-effort worker observations. Arrival order has no lifecycle meaning.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::SandboxMetadata;
use prost::Message;
use tokio::sync::{Mutex, OnceCell, Semaphore};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::{ReportSandboxUsageRequest as Report, ReportSandboxUsageResponse};
use crate::{ClusterApiService, SpaceNodeRole};

const LIMIT: usize = 64 * 1024;
const CACHE_SIZE: usize = 1024;

#[derive(Clone, serde::Deserialize)]
pub struct Owner {
    pub tenant_id: Option<Uuid>,
    pub metadata: SandboxMetadata,
}

/// Implementations must only try to enqueue. A refusal retries the same event.
/// None means ownership could not be established, never an exclusion.
pub trait UsageEncoder: Send + Sync {
    fn try_enqueue(&self, report: Report, owner: Option<Owner>) -> Result<(), Full>;
}

#[derive(Debug)]
pub struct Full;

type Cached = (Instant, Arc<OnceCell<Option<Owner>>>);

pub struct Receiver {
    cluster_id: String,
    encoder: Arc<dyn UsageEncoder>,
    slots: Semaphore,
    owners: Mutex<HashMap<(SandboxId, Uuid), Cached>>,
}

impl Receiver {
    pub fn new(cluster_id: String, encoder: Arc<dyn UsageEncoder>) -> Self {
        Self {
            cluster_id,
            encoder,
            slots: Semaphore::new(16),
            owners: Mutex::default(),
        }
    }

    async fn accept<F: Future<Output = Result<Option<Owner>, Status>>>(
        &self,
        mut report: Report,
        id: SandboxId,
        lookup: F,
    ) -> Result<(), Status> {
        // Never infer an epoch or segment from the currently running VM.
        // An unreadable snapshot must not cost the counters: look it up instead.
        let snapshot = report
            .usage_owner_json
            .take()
            .and_then(|json| serde_json::from_str::<Owner>(&json).ok())
            .filter(|owner| !owner.tenant_id.is_some_and(|id| id.is_nil()));
        let owner = match snapshot {
            Some(owner) => Some(owner),
            None => {
                // The same sandbox can start a new execution with new metadata.
                // Coalesce within an epoch only. Do not cache a lookup error.
                let key = (
                    id,
                    Uuid::parse_str(&report.counter_epoch)
                        .map_err(|_| Status::invalid_argument("invalid counter epoch"))?,
                );
                let cell = {
                    let mut cache = self.owners.lock().await;
                    if cache.len() >= CACHE_SIZE
                        && !cache.contains_key(&key)
                        && let Some(oldest) = cache
                            .iter()
                            .min_by_key(|(_, (at, _))| *at)
                            .map(|(id, _)| *id)
                    {
                        cache.remove(&oldest);
                    }
                    let entry = cache
                        .entry(key)
                        .or_insert_with(|| (Instant::now(), Arc::default()));
                    if entry.0.elapsed() > Duration::from_secs(900) {
                        *entry = (Instant::now(), Arc::default());
                    }
                    entry.1.clone()
                };
                cell.get_or_try_init(|| lookup).await?.clone()
            }
        };
        self.encoder
            .try_enqueue(report, owner)
            .map_err(|_| Status::resource_exhausted("usage encoder full"))
    }

    fn validate(&self, report: &Report) -> Result<SandboxId, Status> {
        if report.encoded_len() > LIMIT {
            return Err(Status::invalid_argument("usage report too large"));
        }
        let valid = |s: &str| Uuid::parse_str(s).is_ok_and(|id| !id.is_nil());
        if report.cluster_id.is_empty()
            || report.cluster_id != self.cluster_id
            || report.node_id.trim().is_empty()
            || !valid(&report.event_id)
            || !valid(&report.counter_epoch)
            || !valid(&report.sandbox_id)
            || !report.observed_at.as_ref().is_some_and(|at| {
                (0..1_000_000_000).contains(&at.nanos)
                    && (-62_135_596_800..=253_402_300_799).contains(&at.seconds)
            })
        {
            return Err(Status::invalid_argument(
                "invalid usage identity or timestamp",
            ));
        }
        report
            .sandbox_id
            .parse()
            .map_err(|_| Status::invalid_argument("invalid sandbox"))
    }
}

impl ClusterApiService {
    pub(super) async fn receive_usage(
        &self,
        request: Request<Report>,
    ) -> Result<Response<ReportSandboxUsageResponse>, Status> {
        let receiver = self
            .usage
            .as_ref()
            .ok_or_else(|| Status::unimplemented("usage disabled"))?;
        let _slot = receiver
            .slots
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("usage busy"))?;
        let id = receiver.validate(request.get_ref())?;
        tokio::time::timeout(Duration::from_millis(750), async {
            let node = &request.get_ref().node_id;
            let origin =
                Self::resolve_origin_node_id_on(&self.usage_db, node, Some(SpaceNodeRole::Worker))
                    .await?;
            crate::validate_origin_remote_addr(&origin, request.remote_addr())?;
            receiver
                .accept(request.into_inner(), id, async {
                    let row = pplx_space_sandbox_store::direct::sandbox_listing::usage_owner(
                        &self.usage_db,
                        id,
                    )
                    .await
                    .map_err(|_| Status::unavailable("usage owner lookup failed"))?;
                    Ok(row.map(|(tenant_id, metadata)| Owner {
                        tenant_id,
                        metadata,
                    }))
                })
                .await?;
            Ok(Response::new(ReportSandboxUsageResponse {}))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("usage admission timed out"))?
    }
}

#[cfg(test)]
mod tests {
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
        report.usage_owner_json = Some(
            r#"{"tenant_id":null,"metadata":{"color":"blue","count":7,"enabled":true}}"#.into(),
        );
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
        let mut unreadable = periodic.clone();
        unreadable.usage_owner_json = Some("{".into());
        receiver
            .accept(unreadable, id, async { panic!("cached owner queried") })
            .await
            .unwrap();
        known.usage_owner_json = Some("x".repeat(LIMIT));
        receiver.validate(&known).unwrap_err();
        let seen = capture.0.lock().unwrap();
        for ((actual, owner), expected) in seen.iter().zip(&records) {
            assert_eq!(actual, expected);
            assert!(owner.is_none());
        }
        assert_eq!(seen.len(), 6);
        assert!(seen[4].1.is_some());
        assert!(seen[5].1.is_none());
    }
}
