use std::time::{Duration, Instant};

use pplx_space_postgres_pool::Db;
use pplx_space_public_operation_engine::public_operations::{
    FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES, PublicOperationGcReport, PublicOperationGcRequest,
    PublicOperationPayloadScrubOutcome, PublicOperationPayloadScrubReport,
    PublicOperationPayloadScrubRequest, PublicOperationPayloadScrubRule, PublicOperationStore,
    PublicOperationStoreError,
};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::metrics::operations::{self as metrics, PayloadScrubOutcome, RetentionRunOutcome};

const DEFAULT_TICK: Duration = Duration::from_secs(300);
const DEFAULT_MAX_RECORDS_PER_BATCH: u32 = 5_000;
/// Native file mutations take an idempotency record per request, so expired
/// records can arrive faster than one batch per tick removes them. A tick
/// keeps deleting while its batches come back full, up to this many, which
/// bounds a tick's work at 300,000 records of each kind, about 1,000 a second.
const DEFAULT_MAX_BATCHES_PER_TICK: u32 = 60;
/// Batches of payload scrubs a tick runs per rule.
const DEFAULT_PAYLOAD_SCRUB_MAX_BATCHES_PER_TICK: u32 = 20;
const DEFAULT_PAYLOAD_SCRUB_MAX_RECORDS: u32 = 1_000;
/// Under the control-plane role's default `statement_timeout` (10 s): a
/// scrub that cannot finish is canceled by its own budget, and a tick spends
/// at most this long per rule on one that times out.
const DEFAULT_PAYLOAD_SCRUB_STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub tick: Duration,
    pub max_records_per_batch: u32,
    pub max_batches_per_tick: u32,
    pub payload_scrub_max_records: u32,
    pub payload_scrub_max_batches_per_tick: u32,
    pub payload_scrub_statement_timeout: Duration,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            tick: DEFAULT_TICK,
            max_records_per_batch: DEFAULT_MAX_RECORDS_PER_BATCH,
            max_batches_per_tick: DEFAULT_MAX_BATCHES_PER_TICK,
            payload_scrub_max_records: DEFAULT_PAYLOAD_SCRUB_MAX_RECORDS,
            payload_scrub_max_batches_per_tick: DEFAULT_PAYLOAD_SCRUB_MAX_BATCHES_PER_TICK,
            payload_scrub_statement_timeout: DEFAULT_PAYLOAD_SCRUB_STATEMENT_TIMEOUT,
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

    fn scrub_finished_payloads(
        &self,
        request: PublicOperationPayloadScrubRequest<'_>,
    ) -> impl std::future::Future<Output = Vec<PublicOperationPayloadScrubReport>> + Send;
}

impl RetentionSink for PublicOperationStore {
    async fn gc_expired(
        &self,
        request: PublicOperationGcRequest,
    ) -> Result<PublicOperationGcReport, PublicOperationStoreError> {
        PublicOperationStore::gc_expired(self, request).await
    }

    async fn scrub_finished_payloads(
        &self,
        request: PublicOperationPayloadScrubRequest<'_>,
    ) -> Vec<PublicOperationPayloadScrubReport> {
        PublicOperationStore::scrub_finished_payloads(self, request).await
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

    #[cfg(test)]
    pub async fn tick(&self) -> Result<TickReport, PublicOperationStoreError> {
        self.tick_until(&CancellationToken::new()).await
    }

    /// Delete expired records, then scrub sensitive payload paths from
    /// finished operations, and record the run's metrics. The two are
    /// independent: the scrubs run whether or not the deletes failed, and
    /// only the deletes fail the tick, so a scrub that cannot finish never
    /// holds retention back. Once `shutdown_token` is cancelled, neither
    /// starts another batch; one in flight finishes.
    pub async fn tick_until(
        &self,
        shutdown_token: &CancellationToken,
    ) -> Result<TickReport, PublicOperationStoreError> {
        let started_at = Instant::now();
        let mut report = TickReport::default();
        let deleted = self.delete_expired(&mut report, shutdown_token).await;
        self.scrub_payloads(shutdown_token).await;

        let outcome = match deleted {
            Ok(()) => RetentionRunOutcome::Ok,
            Err(_) => RetentionRunOutcome::Failed,
        };
        metrics::retention_run(
            outcome,
            report.operations_deleted,
            report.idempotency_records_deleted,
            started_at,
        );
        if report.total() > 0 {
            tracing::info!(
                operations_deleted = report.operations_deleted,
                idempotency_records_deleted = report.idempotency_records_deleted,
                "public operation retention pruned expired records"
            );
        }
        deleted.map(|()| report)
    }

    /// Delete expired records one batch at a time, each in its own
    /// transaction, until a batch comes back short of
    /// `max_records_per_batch`, the tick has run `max_batches_per_tick`, or
    /// shutdown is requested. Whatever is left waits for the next tick.
    /// `report` counts the batches that committed before any failure.
    async fn delete_expired(
        &self,
        report: &mut TickReport,
        shutdown_token: &CancellationToken,
    ) -> Result<(), PublicOperationStoreError> {
        let batch_size = u64::from(self.config.max_records_per_batch);
        for _ in 0..self.config.max_batches_per_tick {
            if shutdown_token.is_cancelled() {
                break;
            }
            let batch = TickReport::from(
                self.sink
                    .gc_expired(PublicOperationGcRequest {
                        max_records: self.config.max_records_per_batch,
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
        Ok(())
    }

    /// Scrub each rule's payload path, one batch per rule at a time, while
    /// the rule's batches come back full, up to
    /// `payload_scrub_max_batches_per_tick`, or until shutdown is requested. A
    /// rule whose scrub times out or fails is counted, logged and left for
    /// the next tick; the other rules carry on.
    async fn scrub_payloads(&self, shutdown_token: &CancellationToken) {
        let batch_size = u64::from(self.config.payload_scrub_max_records);
        let mut rules: Vec<PublicOperationPayloadScrubRule> =
            FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES.to_vec();
        for _ in 0..self.config.payload_scrub_max_batches_per_tick {
            if rules.is_empty() || shutdown_token.is_cancelled() {
                break;
            }
            let scrubs = self
                .sink
                .scrub_finished_payloads(PublicOperationPayloadScrubRequest {
                    rules: &rules,
                    max_records: self.config.payload_scrub_max_records,
                    statement_timeout: self.config.payload_scrub_statement_timeout,
                })
                .await;
            rules.clear();
            for scrub in scrubs {
                if record_payload_scrub(&scrub, self.config.payload_scrub_statement_timeout)
                    >= batch_size
                {
                    rules.push(scrub.rule);
                }
            }
        }
    }
}

/// Count and log one rule's scrub. Returns the operations it scrubbed, zero
/// when it timed out or failed.
fn record_payload_scrub(
    scrub: &PublicOperationPayloadScrubReport,
    statement_timeout: Duration,
) -> u64 {
    let kind = scrub.rule.kind.as_str();
    let (outcome, scrubbed) = match &scrub.outcome {
        PublicOperationPayloadScrubOutcome::Scrubbed(scrubbed) => {
            (PayloadScrubOutcome::Ok, *scrubbed)
        }
        PublicOperationPayloadScrubOutcome::TimedOut => {
            tracing::warn!(
                kind,
                statement_timeout_ms = statement_timeout.as_millis(),
                "public operation payload scrub timed out; retrying next tick"
            );
            (PayloadScrubOutcome::Timeout, 0)
        }
        PublicOperationPayloadScrubOutcome::Failed(error) => {
            tracing::warn!(
                kind,
                error = %error,
                "public operation payload scrub failed; retrying next tick"
            );
            (PayloadScrubOutcome::Error, 0)
        }
    };
    metrics::retention_payload_scrub(kind, outcome, scrubbed);
    scrubbed
}

pub async fn run<S>(config: ReconcilerConfig, sink: S, shutdown_token: CancellationToken)
where
    S: RetentionSink,
{
    tracing::info!(
        tick_secs = config.tick.as_secs(),
        max_records_per_batch = config.max_records_per_batch,
        max_batches_per_tick = config.max_batches_per_tick,
        payload_scrub_max_records = config.payload_scrub_max_records,
        payload_scrub_max_batches_per_tick = config.payload_scrub_max_batches_per_tick,
        payload_scrub_statement_timeout_ms = config.payload_scrub_statement_timeout.as_millis(),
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
                match reconciler.tick_until(&shutdown_token).await {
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
            }
        }
    }
}

pub fn run_with_pool(
    config: ReconcilerConfig,
    db: impl Into<Db>,
    shutdown_token: CancellationToken,
) -> impl std::future::Future<Output = ()> {
    run(config, PublicOperationStore::new(db), shutdown_token)
}

#[cfg(test)]
mod tests;
