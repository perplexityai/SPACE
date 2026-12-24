use std::time::{Duration, Instant};

use pplx_space_postgres_pool::{Db, DbError};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

const DEFAULT_TICK: Duration = Duration::from_secs(300);
const DEFAULT_GRACE: Duration = Duration::from_secs(3600);
const DEFAULT_MAX_RECORDS_PER_BATCH: u32 = 5_000;
/// Native API traffic creates a data-plane session per command/process, so
/// expired sessions can arrive faster than one batch per tick removes them.
/// A tick keeps deleting while its batches come back full, up to this many,
/// which bounds a tick's work at 300,000 sessions, about 1,000 a second.
const DEFAULT_MAX_BATCHES_PER_TICK: u32 = 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub tick: Duration,
    pub grace: Duration,
    pub max_records_per_batch: u32,
    pub max_batches_per_tick: u32,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            tick: DEFAULT_TICK,
            grace: DEFAULT_GRACE,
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

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TickReport {
    pub sessions_deleted: u64,
}

impl TickReport {
    fn add(&mut self, batch: Self) {
        self.sessions_deleted = self.sessions_deleted.saturating_add(batch.sessions_deleted);
    }
}

pub trait RetentionSink: Send + Sync + 'static {
    fn gc_expired_sessions(
        &self,
        grace: Duration,
        max_records: u32,
    ) -> impl std::future::Future<Output = Result<TickReport, DbError>> + Send;
}

#[derive(Clone)]
pub struct DataPlaneSessionRetentionStore {
    db: Db,
}

impl DataPlaneSessionRetentionStore {
    pub fn new(db: impl Into<Db>) -> Self {
        Self { db: db.into() }
    }
}

impl RetentionSink for DataPlaneSessionRetentionStore {
    async fn gc_expired_sessions(
        &self,
        grace: Duration,
        max_records: u32,
    ) -> Result<TickReport, DbError> {
        let grace_secs = i64::try_from(grace.as_secs()).unwrap_or(i64::MAX);
        let max_records = i64::from(max_records);
        let deleted = pplx_space_data_plane_session_store::delete_ended_sessions(
            &self.db,
            grace_secs,
            max_records,
        )
        .await?;

        Ok(TickReport {
            sessions_deleted: deleted as u64,
        })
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
    pub async fn tick(&self) -> Result<TickReport, DbError> {
        self.tick_until(&CancellationToken::new()).await
    }

    /// Delete expired sessions one batch at a time until a batch comes back
    /// short of `max_records_per_batch`, the tick has run
    /// `max_batches_per_tick`, or `shutdown_token` is cancelled (letting any
    /// in-flight batch finish). Committed deletions from earlier batches are
    /// reported even if a later batch fails or stalls past shutdown.
    pub async fn tick_until(
        &self,
        shutdown_token: &CancellationToken,
    ) -> Result<TickReport, DbError> {
        let batch_size = u64::from(self.config.max_records_per_batch);
        let mut report = TickReport::default();
        let mut batch_error = None;
        for _ in 0..self.config.max_batches_per_tick {
            if shutdown_token.is_cancelled() {
                break;
            }
            match self
                .sink
                .gc_expired_sessions(self.config.grace, self.config.max_records_per_batch)
                .await
            {
                Ok(batch) => {
                    if batch.sessions_deleted > 0 {
                        crate::metrics::data_plane::session_retention_deleted(
                            batch.sessions_deleted,
                        );
                    }
                    report.add(batch);
                    if batch.sessions_deleted < batch_size {
                        break;
                    }
                }
                Err(error) => {
                    batch_error = Some(error);
                    break;
                }
            }
        }
        if report.sessions_deleted > 0 {
            tracing::info!(
                sessions_deleted = report.sessions_deleted,
                "data-plane session retention pruned expired records"
            );
        }
        if let Some(error) = batch_error {
            return Err(error);
        }
        Ok(report)
    }
}

pub async fn run<S>(config: ReconcilerConfig, sink: S, shutdown_token: CancellationToken)
where
    S: RetentionSink,
{
    tracing::info!(
        tick_secs = config.tick.as_secs(),
        grace_secs = config.grace.as_secs(),
        max_records_per_batch = config.max_records_per_batch,
        max_batches_per_tick = config.max_batches_per_tick,
        "starting data-plane-session-retention reconciler"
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
                            sessions_deleted = report.sessions_deleted,
                            elapsed_ms = started.elapsed().as_millis(),
                            "data-plane-session-retention tick completed"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "data-plane-session-retention tick failed");
                    }
                }
            }
        }
    }
}

pub fn run_with_pool(
    config: ReconcilerConfig,
    pool: impl Into<Db>,
    shutdown_token: CancellationToken,
) -> impl std::future::Future<Output = ()> {
    run(
        config,
        DataPlaneSessionRetentionStore::new(pool),
        shutdown_token,
    )
}

#[cfg(test)]
mod tests;
