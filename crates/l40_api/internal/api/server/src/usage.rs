//! Best-effort worker observations. Arrival order has no lifecycle meaning.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::SandboxMetadata;
use prost::Message;
use serde::Deserialize;
use tokio::sync::{Mutex, OnceCell, Semaphore};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::proto::{ReportSandboxUsageRequest as Report, ReportSandboxUsageResponse};
use crate::{ClusterApiService, SpaceNodeRole};

#[cfg(test)]
mod tests;

const LIMIT: usize = 64 * 1024;
const CACHE_SIZE: usize = 1024;

#[derive(Clone, Deserialize)]
pub struct Owner {
    /// Null means no tenant. A missing field makes the snapshot unreadable.
    #[serde(deserialize_with = "Option::deserialize")]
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
            // Room for several workers stopping at once, each with 8 calls.
            slots: Semaphore::new(64),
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
