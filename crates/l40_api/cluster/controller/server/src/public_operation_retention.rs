use std::{
    num::{NonZeroU16, NonZeroU32},
    time::{Duration, Instant},
};

use pplx_space_api::public_operations::{
    FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES, PublicOperationGcReport, PublicOperationGcRequest,
    PublicOperationStore, PublicOperationStoreError, admit_archive,
};
use pplx_space_feature_flags::{FeatureFlagClient, JsonFlag};
use pplx_space_postgres_pool::CredentialsPool;
use pplx_space_public_api::OperationId;
use sqlx::PgPool;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

const DEFAULT_TICK: Duration = Duration::from_secs(300);
const ARCHIVE_SWEEP_CONFIG: JsonFlag = JsonFlag::new("space-archive-sweep-config");
const DEFAULT_ARCHIVE_IDLE_DAYS: NonZeroU16 = NonZeroU16::new(30).expect("30 is nonzero");

#[derive(serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ArchiveSweepConfig {
    enabled: bool,
    idle_days: NonZeroU16,
    global_active: NonZeroU32,
    per_org_active: NonZeroU32,
}

impl Default for ArchiveSweepConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            idle_days: DEFAULT_ARCHIVE_IDLE_DAYS,
            global_active: NonZeroU32::MIN,
            per_org_active: NonZeroU32::MIN,
        }
    }
}

pub(crate) struct ArchiveSweep {
    pub pool: CredentialsPool,
    pub flags: FeatureFlagClient,
    pub bucket: String,
    pub managed_by: &'static str,
    pub capacity: (usize, NonZeroU32),
}

impl ArchiveSweep {
    async fn tick(
        &self,
        subject: Option<&str>,
    ) -> Result<Option<OperationId>, PublicOperationStoreError> {
        let Some(config): Option<ArchiveSweepConfig> = subject
            .and_then(|id| {
                self.flags
                    .json_value(ARCHIVE_SWEEP_CONFIG, id, Default::default())
            })
            .and_then(|value| serde_json::from_value(value).ok())
        else {
            return Ok(None);
        };
        let (other, org) = self.capacity;
        if !config.enabled
            || config.global_active.get() as usize >= other
            || config.per_org_active >= org
        {
            return Ok(None);
        }
        admit_archive(
            &self.pool,
            self.managed_by,
            &self.bucket,
            i32::from(config.idle_days.get()),
            config.global_active,
            config.per_org_active,
        )
        .await
    }
}

const DEFAULT_MAX_RECORDS_PER_BATCH: u32 = 5_000;
/// Native file mutations take an idempotency record per request, so expired
/// records can arrive faster than one batch per tick removes them. A tick
/// keeps deleting while its batches come back full, up to this many, which
/// bounds a tick's work at 100,000 records of each kind.
const DEFAULT_MAX_BATCHES_PER_TICK: u32 = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub tick: Duration,
    pub max_records_per_batch: u32,
    pub max_batches_per_tick: u32,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            tick: DEFAULT_TICK,
            max_records_per_batch: DEFAULT_MAX_RECORDS_PER_BATCH,
            max_batches_per_tick: DEFAULT_MAX_BATCHES_PER_TICK,
        }
    }
}

impl ReconcilerConfig {
    pub fn from_env() -> Self {
        Self::default()
    }
}

pub trait RetentionSink: Send + Sync + 'static {
    fn gc_expired(
        &self,
        request: PublicOperationGcRequest,
    ) -> impl std::future::Future<
        Output = Result<PublicOperationGcReport, PublicOperationStoreError>,
    > + Send;
}

impl RetentionSink for PublicOperationStore {
    async fn gc_expired(
        &self,
        request: PublicOperationGcRequest,
    ) -> Result<PublicOperationGcReport, PublicOperationStoreError> {
        PublicOperationStore::gc_expired(self, request).await
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TickReport {
    pub operations_deleted: u64,
    pub idempotency_records_deleted: u64,
}

impl From<PublicOperationGcReport> for TickReport {
    fn from(value: PublicOperationGcReport) -> Self {
        Self {
            operations_deleted: value.operations_deleted,
            idempotency_records_deleted: value.idempotency_records_deleted,
        }
    }
}

impl TickReport {
    fn total(self) -> u64 {
        self.operations_deleted
            .saturating_add(self.idempotency_records_deleted)
    }

    fn add(&mut self, batch: Self) {
        self.operations_deleted = self
            .operations_deleted
            .saturating_add(batch.operations_deleted);
        self.idempotency_records_deleted = self
            .idempotency_records_deleted
            .saturating_add(batch.idempotency_records_deleted);
    }
}

pub struct Reconciler<S> {
    config: ReconcilerConfig,
    sink: S,
}

impl<S> Reconciler<S>
where
    S: RetentionSink,
{
    pub fn new(config: ReconcilerConfig, sink: S) -> Self {
        Self { config, sink }
    }

    /// Delete expired records one batch at a time, each in its own
    /// transaction, until a batch comes back short of
    /// `max_records_per_batch` or the tick has run `max_batches_per_tick`.
    /// Whatever is left waits for the next tick.
    pub async fn tick(&self) -> Result<TickReport, PublicOperationStoreError> {
        let batch_size = u64::from(self.config.max_records_per_batch);
        let mut report = TickReport::default();
        for _ in 0..self.config.max_batches_per_tick {
            let batch = TickReport::from(
                self.sink
                    .gc_expired(PublicOperationGcRequest {
                        max_records: self.config.max_records_per_batch,
                        payload_scrub_rules: FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES,
                    })
                    .await?,
            );
            report.add(batch);
            if batch.operations_deleted < batch_size
                && batch.idempotency_records_deleted < batch_size
            {
                break;
            }
        }
        if report.total() > 0 {
            tracing::info!(
                operations_deleted = report.operations_deleted,
                idempotency_records_deleted = report.idempotency_records_deleted,
                "public operation retention pruned expired records"
            );
        }
        Ok(report)
    }
}

pub(crate) async fn run<S>(
    config: ReconcilerConfig,
    sink: S,
    archive: Option<ArchiveSweep>,
    shutdown_token: CancellationToken,
) where
    S: RetentionSink,
{
    tracing::info!(
        tick_secs = config.tick.as_secs(),
        max_records_per_batch = config.max_records_per_batch,
        max_batches_per_tick = config.max_batches_per_tick,
        "starting public-operation-retention reconciler"
    );

    let reconciler = Reconciler::new(config.clone(), sink);
    let mut interval = tokio::time::interval(config.tick);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown_token.cancelled() => break,
            _ = interval.tick() => {
                let started = Instant::now();
                match reconciler.tick().await {
                    Ok(report) => {
                        tracing::debug!(
                            operations_deleted = report.operations_deleted,
                            idempotency_records_deleted = report.idempotency_records_deleted,
                            elapsed_ms = started.elapsed().as_millis(),
                            "public-operation-retention tick completed"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "public-operation-retention tick failed");
                    }
                }
                if let Some(archive) = &archive
                    && let Err(error) = archive.tick(pplx_space_cluster_id::process_cluster_id().map(|id| id.as_str())).await
                {
                    tracing::warn!(%error, "archive admission tick failed");
                }
            }
        }
    }
}

pub(crate) fn run_with_pool(
    config: ReconcilerConfig,
    pool: PgPool,
    archive: Option<ArchiveSweep>,
    shutdown_token: CancellationToken,
) -> impl std::future::Future<Output = ()> {
    run(
        config,
        PublicOperationStore::new(pool),
        archive,
        shutdown_token,
    )
}

#[cfg(test)]
mod tests;
