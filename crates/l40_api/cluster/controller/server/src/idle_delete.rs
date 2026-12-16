//! Cluster-controller reconciler that enqueues guarded deletes for `suspended`
//! sandboxes whose stored `AutoLifecyclePolicy` has a due `Delete` stage.

use std::time::{Duration, Instant};

use pplx_space_accounts::OrgId;
use pplx_space_cluster_id::{ClusterId, process_cluster_id};
use pplx_space_control_plane::public_sandbox_operations::{
    DeleteIfIdle, SandboxLifecycleOperationPayload,
};
use pplx_space_feature_flags::{BoolFlag, FeatureFlagClient, JsonFlag};
use pplx_space_idempotency_key::IdempotencyKey;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::{
    OperationKind, OperationTargetType, PublicSandboxId, RequestFingerprint, SandboxLifecycleAction,
};
use pplx_space_public_operation_engine::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationIdempotency,
    CreatePublicOperationResult, HttpOperationMethod, OperationPathTemplate, PublicOperationStore,
    PublicOperationStoreError,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::idle_delete::{self, IdleDeleteCursor, SuspendedIdleDeleteCandidate};
use time::OffsetDateTime;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::env_config;
use crate::metrics;

const TICK: Duration = Duration::from_secs(60);
const DEFAULT_MAX_PER_TICK: u32 = 100;
const MAX_PER_TICK_CEILING: u32 = 10_000;
const PAGE_SIZE: u32 = 1_000;
const MAX_PAGES_PER_TICK: u32 = 10;
const PAGE_SIZE_CEILING: u32 = 10_000;
const MAX_PAGES_PER_TICK_CEILING: u32 = 100;

/// Enables the reconciler for the cluster id subject, read once per tick.
const ENABLED_FLAG: BoolFlag = BoolFlag::new("space-idle-delete-enabled", false);
/// Retunes the scan rate for the cluster id subject, read once per tick. An
/// absent field keeps its local value; an invalid field reverts all of them.
const CONFIG_FLAG: JsonFlag = JsonFlag::new("space-idle-delete-config");
const DRY_RUN_ENV: &str = "SPACE_IDLE_DELETE_DRY_RUN";
const MAX_PER_TICK_ENV: &str = "SPACE_IDLE_DELETE_MAX_PER_TICK";

const IDLE_DELETE_PATH_TEMPLATE: OperationPathTemplate =
    OperationPathTemplate::new("/internal/idle-delete");
const IDLE_DELETE_FINGERPRINT_HEX: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Deploy-time configuration for the idle-delete reconciler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub dry_run: bool,
    pub max_per_tick: u32,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            dry_run: false,
            max_per_tick: DEFAULT_MAX_PER_TICK,
        }
    }
}

impl ReconcilerConfig {
    pub fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let config = env_config::EnvConfig(env);
        let default = Self::default();
        Self {
            dry_run: config.safe_mode_flag(DRY_RUN_ENV, default.dry_run),
            max_per_tick: config.bounded_u32(
                MAX_PER_TICK_ENV,
                default.max_per_tick,
                MAX_PER_TICK_CEILING,
            ),
        }
    }
}

/// How much one tick may scan and enqueue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScanLimits {
    page_size: u32,
    max_pages_per_tick: u32,
    max_per_tick: u32,
}

// A flag provider may retune scan throughput, but never delete eligibility or loop timing.
fn effective_limits(fallback: ScanLimits, value: Option<serde_json::Value>) -> ScanLimits {
    let Some(value) = value else {
        return fallback;
    };
    let parsed = (|| {
        let object = value.as_object()?;
        let bounded = |key, default, ceiling: u32| match object.get(key) {
            None => Some(default),
            Some(value) => {
                let value = u32::try_from(value.as_u64()?).ok()?;
                (1..=ceiling).contains(&value).then_some(value)
            }
        };
        Some(ScanLimits {
            page_size: bounded("page_size", fallback.page_size, PAGE_SIZE_CEILING)?,
            max_pages_per_tick: bounded(
                "max_pages_per_tick",
                fallback.max_pages_per_tick,
                MAX_PAGES_PER_TICK_CEILING,
            )?,
            max_per_tick: bounded("max_per_tick", fallback.max_per_tick, MAX_PER_TICK_CEILING)?,
        })
    })();
    parsed.unwrap_or_else(|| {
        tracing::warn!(
            flag_key = CONFIG_FLAG.key(),
            ?fallback,
            "invalid idle-delete config; using local limits"
        );
        fallback
    })
}

/// Counts from a single reconciler tick.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TickReport {
    pub scanned: u64,
    pub due: u64,
    pub enqueued: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnqueueOutcome {
    Enqueued,
    AlreadyEnqueued,
    Rejected,
}

/// PostgreSQL store operations used by the idle-delete reconciler.
#[derive(Clone)]
pub struct IdleDeleteStore {
    db: Db,
    operations: PublicOperationStore,
}

impl IdleDeleteStore {
    pub fn new(db: impl Into<Db>) -> Self {
        let db = db.into();
        let operations = PublicOperationStore::new(db.clone());
        Self { db, operations }
    }

    async fn active_delete_backlog(&self) -> Result<u64, PublicOperationStoreError> {
        let groups = self.operations.backlog().await?;
        Ok(groups
            .into_iter()
            .filter(|group| group.kind == Some(OperationKind::DeleteSandbox))
            .map(|group| group.operations)
            .sum())
    }

    async fn scan_suspended_page(
        &self,
        cursor: IdleDeleteCursor,
        limit: u32,
    ) -> Result<Vec<SuspendedIdleDeleteCandidate>, PublicOperationStoreError> {
        // The guarded delete precondition only accepts Kubernetes sandboxes.
        Ok(
            idle_delete::candidates_page(&self.db, SubstrateKind::Kubernetes, cursor, limit)
                .await?,
        )
    }

    async fn load_scan_position(&self) -> Result<IdleDeleteCursor, PublicOperationStoreError> {
        Ok(
            idle_delete::load_scan_position(&self.db, SubstrateKind::Kubernetes)
                .await?
                .unwrap_or(IdleDeleteCursor::MIN),
        )
    }

    async fn save_scan_position(
        &self,
        cursor: IdleDeleteCursor,
    ) -> Result<(), PublicOperationStoreError> {
        Ok(idle_delete::save_scan_position(&self.db, SubstrateKind::Kubernetes, cursor).await?)
    }

    async fn enqueue_guarded_delete(
        &self,
        org_id: OrgId,
        sandbox_id: SandboxId,
        idle_since: OffsetDateTime,
    ) -> Result<EnqueueOutcome, PublicOperationStoreError> {
        let public_id = PublicSandboxId::from(sandbox_id);
        let target_id = public_id.to_string();
        let payload_json = SandboxLifecycleOperationPayload {
            sandbox_id: public_id,
            action: SandboxLifecycleAction::Delete,
            rollback: None,
            wake_activity: None,
            delete_if_idle: Some(DeleteIfIdle { idle_since }),
        }
        .into_json();
        let key = IdempotencyKey::parse(format!(
            "idle-delete:{sandbox_id}:{}",
            idle_since.unix_timestamp_nanos()
        ))
        .expect("idle-delete idempotency key is valid");
        let fingerprint = RequestFingerprint::parse(IDLE_DELETE_FINGERPRINT_HEX)
            .expect("constant hex fingerprint is valid");

        let result = self
            .operations
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: None,
                api_product: ApiProduct::Native,
                kind: OperationKind::DeleteSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&target_id),
                payload_json,
                idempotency: Some(CreatePublicOperationIdempotency {
                    method: HttpOperationMethod::Post,
                    path_template: IDLE_DELETE_PATH_TEMPLATE,
                    key: &key,
                    request_fingerprint: &fingerprint,
                }),
                traceparent: None,
            })
            .await?;

        match result {
            CreatePublicOperationResult::Created(_) => Ok(EnqueueOutcome::Enqueued),
            CreatePublicOperationResult::Existing(_) => Ok(EnqueueOutcome::AlreadyEnqueued),
            CreatePublicOperationResult::AdmissionDenied
            | CreatePublicOperationResult::IdempotencyConflict { .. } => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    org_id = %org_id,
                    outcome = ?result,
                    "idle-delete enqueue rejected"
                );
                Ok(EnqueueOutcome::Rejected)
            }
        }
    }
}

fn cursor_of(candidate: &SuspendedIdleDeleteCandidate) -> IdleDeleteCursor {
    IdleDeleteCursor {
        lifecycle_changed_at: candidate.lifecycle_changed_at,
        sandbox_id: candidate.sandbox_id,
    }
}

fn is_due(candidate: &SuspendedIdleDeleteCandidate) -> bool {
    candidate
        .auto_lifecycle
        .delete_stage_delay_secs()
        .is_some_and(|delay| candidate.suspended_for_secs >= delay)
}

/// Reconciler that resumes each tick from its stored scan position, or in dry-run from memory.
pub struct Reconciler {
    config: ReconcilerConfig,
    store: IdleDeleteStore,
    feature_flags: FeatureFlagClient,
    cluster_id: Option<&'static ClusterId>,
    dry_run_cursor: IdleDeleteCursor,
    page_size: u32,
    max_pages_per_tick: u32,
}

impl Reconciler {
    pub fn new(
        config: ReconcilerConfig,
        store: IdleDeleteStore,
        feature_flags: FeatureFlagClient,
        cluster_id: Option<&'static ClusterId>,
    ) -> Self {
        Self {
            config,
            store,
            feature_flags,
            cluster_id,
            dry_run_cursor: IdleDeleteCursor::MIN,
            page_size: PAGE_SIZE,
            max_pages_per_tick: MAX_PAGES_PER_TICK,
        }
    }

    #[cfg(test)]
    fn with_page_budget(mut self, page_size: u32, max_pages_per_tick: u32) -> Self {
        self.page_size = page_size;
        self.max_pages_per_tick = max_pages_per_tick;
        self
    }

    /// Run one bounded scan-and-enqueue tick, or nothing while the flag is off.
    pub async fn tick(&mut self) -> Result<TickReport, PublicOperationStoreError> {
        let enabled = self
            .cluster_id
            .is_some_and(|id| self.feature_flags.bool_value(ENABLED_FLAG, id.as_str()));
        if !enabled {
            return Ok(TickReport::default());
        }
        let limits = effective_limits(
            ScanLimits {
                page_size: self.page_size,
                max_pages_per_tick: self.max_pages_per_tick,
                max_per_tick: self.config.max_per_tick,
            },
            self.cluster_id.and_then(|id| {
                self.feature_flags
                    .json_value(CONFIG_FLAG, id.as_str(), Default::default())
            }),
        );
        let budget = if self.config.dry_run {
            u64::from(limits.max_per_tick)
        } else {
            let active_deletes = self.store.active_delete_backlog().await?;
            u64::from(limits.max_per_tick).saturating_sub(active_deletes)
        };
        if budget == 0 {
            return Ok(TickReport::default());
        }

        // Duplicates and failures don't spend the budget, so enqueue attempts
        // are bounded too, as the snapshot-retention sweeper bounds its candidates.
        let max_attempts = u64::from(limits.max_per_tick).saturating_mul(2);
        let mut cursor = if self.config.dry_run {
            self.dry_run_cursor
        } else {
            self.store.load_scan_position().await?
        };
        let mut report = TickReport::default();
        let mut handled_due: u64 = 0;

        for _ in 0..limits.max_pages_per_tick {
            let candidates = self
                .store
                .scan_suspended_page(cursor, limits.page_size)
                .await?;
            let page_len = candidates.len();
            let mut hit_cap = false;

            for candidate in &candidates {
                report.scanned += 1;
                cursor = cursor_of(candidate);

                if !is_due(candidate) {
                    continue;
                }
                report.due += 1;

                if self.config.dry_run {
                    handled_due += 1;
                } else {
                    match self
                        .store
                        .enqueue_guarded_delete(
                            candidate.org_id,
                            candidate.sandbox_id,
                            candidate.lifecycle_changed_at,
                        )
                        .await
                    {
                        Ok(EnqueueOutcome::Enqueued) => {
                            report.enqueued += 1;
                            handled_due += 1;
                        }
                        Ok(EnqueueOutcome::AlreadyEnqueued) => {}
                        Ok(EnqueueOutcome::Rejected) => {
                            report.errors += 1;
                        }
                        Err(err) => {
                            report.errors += 1;
                            tracing::warn!(
                                sandbox_id = %candidate.sandbox_id,
                                error = %err,
                                "failed to enqueue guarded idle delete"
                            );
                        }
                    }
                }

                if handled_due >= budget || report.due >= max_attempts {
                    hit_cap = true;
                    break;
                }
            }

            if hit_cap {
                break;
            }
            if page_len < limits.page_size as usize {
                cursor = IdleDeleteCursor::MIN;
                break;
            }
        }
        if self.config.dry_run {
            self.dry_run_cursor = cursor;
        } else {
            self.store.save_scan_position(cursor).await?;
        }

        Ok(report)
    }
}

/// Entry point spawned by `reconcilers.rs`.
pub async fn run_with_pool(
    config: ReconcilerConfig,
    db: impl Into<Db>,
    feature_flags: FeatureFlagClient,
    shutdown_token: CancellationToken,
) {
    let cluster_id = process_cluster_id();
    if cluster_id.is_none() {
        tracing::warn!(
            flag_key = ENABLED_FLAG.key(),
            "idle-delete reconciler requires SPACE_CLUSTER_ID to read its flag; staying off"
        );
    }
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let dry_run = config.dry_run;
    let mut reconciler =
        Reconciler::new(config, IdleDeleteStore::new(db), feature_flags, cluster_id);

    loop {
        tokio::select! {
            _ = shutdown_token.cancelled() => {
                tracing::info!("idle-delete reconciler shutting down");
                return;
            }
            _ = interval.tick() => {
                let start = Instant::now();
                match reconciler.tick().await {
                    Ok(report) => {
                        metrics::idle_delete::scanned(report.scanned);
                        metrics::idle_delete::due(report.due);
                        metrics::idle_delete::enqueued(report.enqueued);
                        metrics::idle_delete::errors(report.errors);
                        if report.due > 0 {
                            tracing::info!(
                                dry_run,
                                scanned = report.scanned,
                                due = report.due,
                                enqueued = report.enqueued,
                                errors = report.errors,
                                elapsed_ms = start.elapsed().as_millis() as u64,
                                "idle-delete tick completed"
                            );
                        }
                    }
                    Err(err) => {
                        metrics::idle_delete::errors(1);
                        tracing::error!(error = %err, "idle-delete tick failed");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
