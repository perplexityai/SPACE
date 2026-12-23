//! Deletes the `volumes` rows that have outlived the volume lifetime.
//!
//! The volume store owns the rule: its statements decide which rows are
//! expired, by the database clock. This loop gives them a row maximum and
//! nothing else, so no retention setting of another loop can change which
//! volumes it deletes.

use std::time::{Duration, Instant};

use pplx_space_postgres_pool::{Db, DbError};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

const DEFAULT_TICK: Duration = Duration::from_secs(300);
const DEFAULT_MAX_RECORDS_PER_TICK: u32 = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub tick: Duration,
    pub max_records_per_tick: u32,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            tick: DEFAULT_TICK,
            max_records_per_tick: DEFAULT_MAX_RECORDS_PER_TICK,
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
    pub volumes_deleted: u64,
    /// Expired rows that the pass left for a later one.
    pub expired_volumes_pending: u64,
}

pub trait VolumeExpirySink: Send + Sync + 'static {
    fn prune_expired(
        &self,
        max_records: u32,
    ) -> impl std::future::Future<Output = Result<TickReport, DbError>> + Send;
}

#[derive(Clone)]
pub struct VolumeExpiryStore {
    db: Db,
}

impl VolumeExpiryStore {
    pub fn new(db: impl Into<Db>) -> Self {
        Self { db: db.into() }
    }
}

impl VolumeExpirySink for VolumeExpiryStore {
    /// Deletes at most `max_records` expired volumes, oldest first, and counts
    /// the expired ones left. Both statements run in one transaction, where
    /// `now()` is the transaction's start, so they judge expiry at the same
    /// instant.
    async fn prune_expired(&self, max_records: u32) -> Result<TickReport, DbError> {
        let mut tx = self.db.begin().await?;
        let volumes_deleted =
            pplx_space_volume_store::prune_expired_volumes(&mut tx, i64::from(max_records)).await?;
        let pending = pplx_space_volume_store::count_expired_volumes(&mut tx).await?;
        tx.commit().await?;

        Ok(TickReport {
            volumes_deleted,
            expired_volumes_pending: u64::try_from(pending).unwrap_or(0),
        })
    }
}

pub struct Reconciler<S> {
    config: ReconcilerConfig,
    sink: S,
}

impl<S> Reconciler<S>
where
    S: VolumeExpirySink,
{
    pub fn new(config: ReconcilerConfig, sink: S) -> Self {
        Self { config, sink }
    }

    pub async fn tick(&self) -> Result<TickReport, DbError> {
        let report = self
            .sink
            .prune_expired(self.config.max_records_per_tick)
            .await?;
        crate::metrics::volume::expiry_pending_rows(report.expired_volumes_pending);
        if report.volumes_deleted > 0 {
            crate::metrics::volume::expiry_deleted(report.volumes_deleted);
            tracing::info!(
                volumes_deleted = report.volumes_deleted,
                expired_volumes_pending = report.expired_volumes_pending,
                "volume expiry deleted expired rows"
            );
        }
        Ok(report)
    }
}

pub async fn run<S>(config: ReconcilerConfig, sink: S, shutdown_token: CancellationToken)
where
    S: VolumeExpirySink,
{
    tracing::info!(
        tick_secs = config.tick.as_secs(),
        max_records_per_tick = config.max_records_per_tick,
        "starting volume-expiry reconciler"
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
                            volumes_deleted = report.volumes_deleted,
                            expired_volumes_pending = report.expired_volumes_pending,
                            elapsed_ms = started.elapsed().as_millis(),
                            "volume-expiry tick completed"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "volume-expiry tick failed");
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
    run(config, VolumeExpiryStore::new(db), shutdown_token)
}

#[cfg(test)]
mod tests;
