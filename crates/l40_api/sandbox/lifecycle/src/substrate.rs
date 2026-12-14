#[cfg(feature = "kubernetes")]
pub use pplx_space_substrate_kubernetes as kubernetes;

pub use pplx_space_substrate::*;
pub use pplx_space_substrate_direct as direct;
pub use pplx_space_substrate_placement::environment_placement;
#[cfg(feature = "kubernetes")]
pub use pplx_space_substrate_placement::node_group_placement;

#[cfg(feature = "kubernetes")]
pub use kubernetes::ReflectorReady;

#[cfg(not(feature = "kubernetes"))]
mod readiness_stub {
    /// Substrate readiness handle used when no substrate has its own
    /// readiness cache wired in. Always reports ready so the direct
    /// substrate (local dev) does not need a readiness probe dance.
    #[derive(Clone, Default)]
    pub struct ReflectorReady;
    impl ReflectorReady {
        pub fn always_ready() -> Self {
            Self
        }
        pub fn is_ready(&self) -> bool {
            true
        }
    }
}

#[cfg(not(feature = "kubernetes"))]
pub use readiness_stub::ReflectorReady;

use std::{collections::HashMap, time::Duration};

use pplx_space_accounts::NodeId;
use pplx_space_api_route::wait_ready_lifecycle_request;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_k8s_ids::PodName;
use pplx_space_node_api_client::WorkerApiClient as RetryingWorkerApiClient;
use pplx_space_node_model::NodePoolName;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::SpacedWaitReadyRequest;
use pplx_space_snapshot_model::{ArtifactKind, BackupSource};
use pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::models::{
    ClusterPoolConfigRequest, ClusterPoolConfigResponse, PoolConfigDisableScope,
};

use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_store::create::{
    self as sbx_create, CreateRollbackClaimSlot, CreateRollbackDeleteClaim, CreateRollbackFence,
};

/// Compensate a create-rollback delete claim in `claimed` by restoring a
/// committed `deleting` transition back to `failed`.
pub async fn release_create_rollback_claim(
    db: &Db,
    id: SandboxId,
    f: CreateRollbackFence,
    claimed: &CreateRollbackClaimSlot,
) -> bool {
    use sbx_create::RestoreRollbackClaimOutcome as R;
    let candidates: Vec<_> = claimed.candidates().collect();
    if claimed.blocks_claim_release() || candidates.is_empty() {
        return true;
    }
    let res: Result<bool, pplx_space_postgres_pool::DbError> = async {
        let (mut tx, mut deferred) = (db.begin().await?, false);
        for c in candidates {
            let out =
                sbx_create::restore_failed_create_from_deleting(&mut tx, id, f, c, false, true)
                    .await?;
            match out {
                R::Restored => {
                    deferred = false;
                    break;
                }
                R::DeferredByRunningDelete => deferred = true,
                R::StillClaimed | R::Superseded => {}
            }
        }
        tx.commit().await?;
        Ok(!deferred)
    }
    .await;
    match res {
        Ok(ok) => {
            if ok {
                claimed.clear();
            }
            ok
        }
        Err(error) => {
            tracing::warn!(sandbox_id = %id, %error, "failed to restore sandbox lifecycle after create rollback release");
            false
        }
    }
}

type ClaimSlot = CreateRollbackClaimSlot;
type RollbackFence = CreateRollbackFence;

struct PendingRollbackClaim<'a> {
    ctx: (&'a Db, SandboxId, RollbackFence, &'a ClaimSlot),
    tx: pplx_space_postgres_pool::Tx<'a>,
    had_prior: bool,
    new_claim: CreateRollbackDeleteClaim,
}

impl<'a> PendingRollbackClaim<'a> {
    async fn begin(
        db: &'a Db,
        id: SandboxId,
        f: RollbackFence,
        c: &'a ClaimSlot,
    ) -> Result<Option<Self>, SubstrateError> {
        let prior = c.confirmed();
        let mut tx = db.begin().await.db_context("failed to begin claim")?;
        let claim = sbx_create::claim_failed_create_for_delete(&mut tx, id, f, prior)
            .await
            .db_context("failed to claim sandbox row for create rollback")?;
        Ok(claim.map(|new_claim| Self {
            ctx: (db, id, f, c),
            tx,
            had_prior: prior.is_some(),
            new_claim,
        }))
    }

    async fn finish<T>(self, verified: Option<T>) -> Result<Option<T>, SubstrateError> {
        let (db, id, f, c) = self.ctx;
        let Some(v) = verified else {
            self.tx.rollback().await.db_context("failed to roll back")?;
            if self.had_prior {
                release_create_rollback_claim(db, id, f, c).await;
            }
            return Ok(None);
        };
        c.set_tentative(self.new_claim);
        self.tx
            .commit()
            .await
            .db_context("failed to commit claim")?;
        c.confirm(self.new_claim);
        Ok(Some(v))
    }
}

/// Outcome of a non-recovering guest command-readiness probe.
///
/// A slow create that exceeded the API blocking budget is preserved as a
/// `started` row carrying `command_ready_pending = true` (see the create
/// preserve path). The access path clears the marker on the first successful
/// guest call. If no client ever retries, the marker sticks and the row sits
/// `started` forever — either a healthy-but-unaccessed guest, or a genuinely
/// wedged one. The cluster-controller's reaper distinguishes them with this
/// probe before deciding to heal (clear the marker), reap (flip to `failed`),
/// or defer.
///
/// The three outcomes deliberately separate *positive wedge evidence* from
/// *inability to reach the guest*: only a guest we actually talked to that
/// failed to report ready is reaped. A transport-level failure is
/// [`Unreachable`](Self::Unreachable) — never reaped on the strength of one
/// probe, so a transient Kube-API / pod-proxy / node-mgr blip can't destroy a
/// healthy-but-abandoned sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandReadyProbe {
    /// The guest answered `SpacedWaitReady` within the probe deadline — the
    /// command surface is live and the marker was a stale leftover. Heal it.
    Ready,
    /// We reached the guest's runtime but it did not report command-ready
    /// within the deadline (`SpacedWaitReady` errored or the probe timed out).
    /// This is positive evidence the guest is wedged — the transport works, the
    /// command surface never came up. Reap it.
    Wedged,
    /// We could not reach the guest's runtime at all (no resolvable execution,
    /// or a controller/RPC error connecting), or `SpacedWaitReady` returned a
    /// transient transport code. Inconclusive — could be a wedged pod *or* a
    /// transient control-plane/network blip. Defer: leave the row alone and
    /// re-probe on the next tick rather than reap on one bad sample.
    Unreachable,
}

/// Whether a `SpacedWaitReady` error code is a transient transport/overload
/// signal that should *defer* the reaper (re-probe next tick) rather than count
/// as positive wedge evidence. Mirrors the create-path readiness poll, which
/// treats `Unavailable` as retryable. `ResourceExhausted` / `Aborted` are
/// likewise "try again later" at the infra level. Every other code (including
/// `DeadlineExceeded` and `FailedPrecondition` — the guest reached but not
/// ready) is left to the caller as wedge evidence.
fn probe_status_is_transient(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unavailable | tonic::Code::ResourceExhausted | tonic::Code::Aborted
    )
}

/// The running substrate. Shared code asks it what it supports
/// ([`SubstrateAdapter::capabilities`]) and asks it to act (the
/// [`SubstrateAdapter`] and inherent methods) rather than branching on which
/// substrate it is; [`SubstrateAdapter::managed_by`] still names it, for SQL
/// row scope and wire labels. The variants live in the private `Inner`, so
/// only this module can match them; code outside it builds a `Substrate` with
/// `from_direct` or `from_kubernetes`.
#[derive(Clone)]
pub struct Substrate {
    inner: Inner,
}

#[derive(Clone)]
enum Inner {
    Direct(Box<direct::DirectSubstrate>),
    #[cfg(feature = "kubernetes")]
    Kubernetes(Box<kubernetes::KubernetesSubstrate>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmedRollbackPrep {
    Prepared,
    ClaimNotMatched,
    Superseded,
}

impl Substrate {
    /// The environment placement gate's mode
    /// (`SPACE_ENVIRONMENT_PLACEMENT_GATE`), for placement outside the
    /// adapter, such as warm-pool pods.
    pub fn environment_placement(&self) -> environment_placement::EnvironmentPlacementGate {
        match &self.inner {
            Inner::Direct(substrate) => substrate.environment_placement(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.k8s.environment_placement,
        }
    }

    /// Whether a create resolved to a template release's twin boots the twin's
    /// environment: the worker boots a create's required environment
    /// ([`SubstrateCapabilities::boots_required_environment`]) and the
    /// environment placement gate is `on`, the only mode in which a create
    /// carries one. Anywhere else it boots its build's legacy partition, as
    /// the original does.
    pub fn boots_template_twins(&self) -> bool {
        self.capabilities().boots_required_environment && self.environment_placement().refuses()
    }

    /// Attach the restore-time memory-drop executor when running on Kubernetes.
    pub fn with_memory_drop(
        self,
        memory_drop: Option<
            std::sync::Arc<dyn pplx_space_substrate::runtime_upgrade::RestoreMemoryDrop>,
        >,
    ) -> Self {
        match self.inner {
            Inner::Direct(substrate) => {
                drop(memory_drop);
                Self {
                    inner: Inner::Direct(substrate),
                }
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => Self {
                inner: Inner::Kubernetes(Box::new((*substrate).with_memory_drop(memory_drop))),
            },
        }
    }

    /// Rebind background substrate tasks and cooperative cancellation to
    /// `shutdown_token` and `task_tracker`.
    pub fn with_lifecycle(
        self,
        shutdown_token: CancellationToken,
        task_tracker: TaskTracker,
    ) -> Self {
        match self.inner {
            Inner::Direct(substrate) => {
                drop((shutdown_token, task_tracker));
                Self {
                    inner: Inner::Direct(substrate),
                }
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => Self {
                inner: Inner::Kubernetes(Box::new(
                    (*substrate).with_lifecycle(shutdown_token, task_tracker),
                )),
            },
        }
    }

    /// Clear any cached runtime environment policy after a local admin write.
    pub fn invalidate_runtime_policy_cache(&self) {
        match &self.inner {
            Inner::Direct(_) => {}
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.invalidate_runtime_policy_cache(),
        }
    }

    /// Run on the Direct substrate.
    pub fn from_direct(substrate: direct::DirectSubstrate) -> Self {
        Self {
            inner: Inner::Direct(Box::new(substrate)),
        }
    }

    /// Run on the Kubernetes substrate.
    #[cfg(feature = "kubernetes")]
    pub fn from_kubernetes(substrate: kubernetes::KubernetesSubstrate) -> Self {
        Self {
            inner: Inner::Kubernetes(Box::new(substrate)),
        }
    }

    /// Whether this substrate records activating clients (see
    /// [`ActivationClientAttribution`]).
    pub fn activation_client_attribution(&self) -> ActivationClientAttribution {
        match &self.inner {
            Inner::Direct(substrate) => substrate.activation_client_attribution(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.k8s.activation_client_attribution,
        }
    }

    /// The Kubernetes substrate, for code that needs Kubernetes-only state
    /// (its client, caches, or reconcilers typed on it). Behavior shared code
    /// asks a substrate to perform belongs on [`SubstrateAdapter`], and static
    /// facts on [`SubstrateCapabilities`].
    #[cfg(feature = "kubernetes")]
    pub fn as_kubernetes(&self) -> Option<&kubernetes::KubernetesSubstrate> {
        match &self.inner {
            Inner::Direct(_) => None,
            Inner::Kubernetes(substrate) => Some(substrate),
        }
    }

    pub fn live_node_names(&self) -> Option<std::collections::HashSet<String>> {
        match &self.inner {
            Inner::Direct(_) => None,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.live_node_names(),
        }
    }

    /// Whether each node is cordoned, keyed by substrate node id. `None` where
    /// the substrate has no cordon (Direct) or cannot answer yet.
    pub fn node_cordon_states(&self) -> Option<std::collections::HashMap<String, bool>> {
        match &self.inner {
            Inner::Direct(_) => None,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.node_cordon_states(),
        }
    }

    pub async fn try_resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.resolve_node_api_endpoint(target).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.try_resolve_node_api_endpoint(target),
        }
    }

    /// Ask the node behind `target` to back up one of its artifacts. Shared
    /// over any substrate: the adapter only says how to reach the node.
    pub async fn enqueue_artifact_backup(
        &self,
        sandbox_id: SandboxId,
        expected_kind: ArtifactKind,
        source: BackupSource,
        target: &NodeApiTarget<'_>,
    ) -> Result<EnqueuedArtifactBackup, SubstrateError> {
        let endpoint_addr = self.resolve_node_api_endpoint(target).await?;
        enqueue_artifact_backup_via_retrying_node_api(
            &endpoint_addr,
            sandbox_id,
            expected_kind,
            source,
        )
        .await
    }

    /// Copy a durable artifact into a new sandbox's snapshot on the node
    /// behind `target`. Shared over any substrate: the adapter only says how
    /// to reach the node.
    pub async fn create_snapshot_from_durable_artifact(
        &self,
        target: &NodeApiTarget<'_>,
        copy: CopyDurableArtifact,
    ) -> Result<PublishedDurableSnapshot, DurableSnapshotError> {
        use pplx_space_sbx_mgr_client::proto::{
            ArtifactOrigin, DurableArtifactSnapshotSource, create_snapshot_source::Source,
        };
        let artifact = DurableArtifactSnapshotSource {
            source_storage_uri: copy.source_storage_uri,
            destination_storage_uri: copy.destination_storage_uri,
            destination_sandbox_id: copy.target_sandbox_id.to_string(),
            destination_origin: ArtifactOrigin::Fork as i32,
        };
        let endpoint_addr = self.resolve_node_api_endpoint(target).await?;
        let mut node_api = retrying_worker_node_api(&endpoint_addr, Duration::from_secs(30))?;
        let mut client = RetryingWorkerApiClient::new(&mut node_api);
        let response = client
            .create_sandbox_snapshot(
                pplx_space_sbx_mgr_client::proto::CreateSnapshotRequest {
                    sandbox_id: copy.source_sandbox_id.to_string(),
                    r#type: pplx_space_sbx_mgr_client::proto::SnapshotType::Disk as i32,
                    label: None,
                    creation_identity: Some(
                        pplx_space_sbx_mgr_client::proto::SnapshotCreationIdentity {
                            request_id: copy.operation_id.as_uuid().to_string(),
                        },
                    ),
                    source: Some(pplx_space_sbx_mgr_client::proto::CreateSnapshotSource {
                        source: Some(Source::DurableArtifact(artifact)),
                    }),
                },
                Duration::from_secs(600),
            )
            .await
            .map_err(durable_snapshot_rpc_error)?
            .into_inner();
        let published =
            response
                .published_durable_artifact
                .ok_or_else(|| SubstrateError::Failed {
                    message: "durable snapshot response omitted its storage identity".to_string(),
                })?;
        Ok(PublishedDurableSnapshot {
            storage_uri: published.storage_uri,
            bytes_published: published.bytes_published,
        })
    }

    pub async fn from_env(pool: &Db) -> Result<Self, SubstrateError> {
        Self::from_env_with_lifecycle(pool, CancellationToken::new(), TaskTracker::new()).await
    }

    pub async fn from_env_with_lifecycle(
        pool: &Db,
        shutdown_token: CancellationToken,
        task_tracker: TaskTracker,
    ) -> Result<Self, SubstrateError> {
        // Parsed before either substrate starts, so a typo fails startup
        // wherever it's set; Kubernetes reads it again for its pods.
        let environment_placement =
            environment_placement::EnvironmentPlacementGate::from_environment(
                &pplx_space_env_vars::ProcessEnvironment,
            )
            .map_err(|error| SubstrateError::Failed {
                message: error.to_string(),
            })?;
        #[cfg(feature = "kubernetes")]
        {
            match kubernetes::KubernetesSubstrate::try_from_env(pool, shutdown_token, task_tracker)
                .await
            {
                Ok(Some(substrate)) => return Ok(Self::from_kubernetes(substrate)),
                Ok(None) => {}
                Err(err) => return Err(err),
            }
        }
        #[cfg(not(feature = "kubernetes"))]
        drop((shutdown_token, task_tracker));

        Ok(Self::from_direct(
            direct::DirectSubstrate::new(pool.clone())
                .with_environment_placement_gate(environment_placement)
                .with_activation_client_attribution(ActivationClientAttribution::from_env()),
        ))
    }

    pub async fn reserve_rollback_route_identity(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>, SubstrateError>
    {
        match &self.inner {
            Inner::Direct(substrate) => substrate
                .reserve_rollback_route_identity(sandbox_id)
                .await
                .map(Some),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(_) => Ok(None),
        }
    }

    pub async fn persist_rollback_route_identity(
        &self,
        sandbox_id: SandboxId,
        route_identity: Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
    ) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .persist_rollback_route_identity(sandbox_id, route_identity)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(_) => Ok(()),
        }
    }

    async fn delete_created_exec_direct(
        s: &direct::DirectSubstrate,
        db: &Db,
        id: SandboxId,
        f: RollbackFence,
        c: &ClaimSlot,
    ) -> Result<ConfirmedRollbackPrep, SubstrateError> {
        let Some(mut p) = PendingRollbackClaim::begin(db, id, f, c).await? else {
            return Ok(ConfirmedRollbackPrep::ClaimNotMatched);
        };
        let verified = s
            .verify_create_rollback_execution_in(&mut p.tx, id, f)
            .await?;
        if p.finish(verified).await?.is_none() {
            return Ok(ConfirmedRollbackPrep::Superseded);
        }
        match s
            .delete_created_execution(id, f.active_node_id, f.execution_generation, Some(c))
            .await
        {
            Ok(true) | Err(SubstrateError::NotFound { .. }) => {
                c.mark_teardown_confirmed();
                Ok(ConfirmedRollbackPrep::Prepared)
            }
            Ok(false) => {
                if !c.is_teardown_confirmed() {
                    release_create_rollback_claim(db, id, f, c).await;
                }
                Ok(ConfirmedRollbackPrep::Superseded)
            }
            Err(error) if c.is_teardown_confirmed() => {
                tracing::warn!(sandbox_id = %id, %error, "failed to clear direct route identity after confirmed create rollback");
                Ok(ConfirmedRollbackPrep::Prepared)
            }
            Err(error) => {
                if !c.blocks_claim_release() {
                    release_create_rollback_claim(db, id, f, c).await;
                }
                Err(error)
            }
        }
    }

    #[cfg(feature = "kubernetes")]
    async fn claim_k8s_rollback_fence(
        s: &kubernetes::KubernetesSubstrate,
        db: &Db,
        id: SandboxId,
        f: RollbackFence,
        c: &ClaimSlot,
        settle: bool,
    ) -> Result<Result<RetireFence, ConfirmedRollbackPrep>, SubstrateError> {
        use kubernetes::{CreateRollbackTeardownLock as Lock, ReleasedAttemptProof as Proof};
        let mut proof = Proof::Unconfirmed;
        for _ in 0..3 {
            let Some(mut p) = PendingRollbackClaim::begin(db, id, f, c).await? else {
                if !settle {
                    release_create_rollback_claim(db, id, f, c).await;
                }
                return Ok(Err(ConfirmedRollbackPrep::ClaimNotMatched));
            };
            let eff_proof = if p.had_prior {
                Proof::PriorClaim
            } else {
                proof
            };
            match s
                .lock_owned_create_rollback_teardown_in(&mut p.tx, id, f, eff_proof)
                .await?
            {
                Lock::Owned(rf) => {
                    return p
                        .finish(Some(rf))
                        .await?
                        .ok_or_else(|| SubstrateError::Failed {
                            message: "rollback claim missing".into(),
                        })
                        .map(Ok);
                }
                Lock::Disowned => {
                    p.finish::<RetireFence>(None).await?;
                    return Ok(Err(ConfirmedRollbackPrep::Superseded));
                }
                Lock::ConfirmReleasedAttempt(probe) => {
                    p.tx.rollback().await.db_context("failed to roll back")?;
                    if !s
                        .confirm_released_create_attempt_unreplaced(id, &probe)
                        .await?
                    {
                        if p.had_prior && !settle {
                            release_create_rollback_claim(db, id, f, c).await;
                        }
                        return Ok(Err(ConfirmedRollbackPrep::Superseded));
                    }
                    proof = Proof::WorkerReceiptAt(probe.observed_updated_at());
                }
            }
        }
        Err(SubstrateError::LockContention {
            message: format!(
                "sandbox {id} kubernetes execution kept changing during create rollback confirmation"
            ),
        })
    }

    #[cfg(feature = "kubernetes")]
    async fn delete_created_exec_k8s(
        s: &kubernetes::KubernetesSubstrate,
        db: &Db,
        id: SandboxId,
        f: RollbackFence,
        c: &ClaimSlot,
        settle: bool,
    ) -> Result<ConfirmedRollbackPrep, SubstrateError> {
        for pass in [0u8, 1] {
            let rf = match Self::claim_k8s_rollback_fence(s, db, id, f, c, settle).await? {
                Ok(rf) => rf,
                Err(prep) => return Ok(prep),
            };
            let outcome = match s.teardown_create_rollback_execution(id, &rf, Some(c)).await {
                Ok(out) => out,
                Err(err) => {
                    if !settle && !c.blocks_claim_release() {
                        release_create_rollback_claim(db, id, f, c).await;
                    }
                    return Err(err);
                }
            };
            let retry_unverified = matches!(rf, RetireFence::Pod(_));
            match outcome {
                RetireExecutionOutcome::Retired => {
                    c.mark_teardown_confirmed();
                    return Ok(ConfirmedRollbackPrep::Prepared);
                }
                RetireExecutionOutcome::PodIdentityChanged {
                    mismatch: m,
                    progress: pr,
                } if pass == 0
                    && (m == PodFenceMismatch::ActivationAttemptChanged
                        || (m == PodFenceMismatch::PodIdentityUnverified
                            && (settle
                                || (retry_unverified
                                    && pr == TeardownProgress::NothingMutated)))) => {}
                RetireExecutionOutcome::PodIdentityChanged {
                    mismatch: PodFenceMismatch::PodIdentityUnverified,
                    ..
                } => {
                    if !settle && !c.blocks_claim_release() {
                        release_create_rollback_claim(db, id, f, c).await;
                    }
                    let msg =
                        format!("sandbox {id} pod identity unverified during create rollback");
                    return Err(SubstrateError::Failed { message: msg });
                }
                RetireExecutionOutcome::PodIdentityChanged { .. } => break,
            }
        }
        if !settle {
            release_create_rollback_claim(db, id, f, c).await;
        }
        Ok(ConfirmedRollbackPrep::Superseded)
    }

    pub async fn delete_created_exec(
        &self,
        db: &Db,
        id: SandboxId,
        f: CreateRollbackFence,
        c: &CreateRollbackClaimSlot,
    ) -> Result<bool, SubstrateError> {
        let prep = match &self.inner {
            Inner::Direct(s) => Self::delete_created_exec_direct(s, db, id, f, c).await?,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(s) => Self::delete_created_exec_k8s(s, db, id, f, c, false).await?,
        };
        Ok(prep == ConfirmedRollbackPrep::Prepared)
    }

    /// Finish retiring substrate execution state after pod/worker deletion has
    /// already been confirmed, before deleting the `sandboxes` row.
    pub async fn prepare_confirmed_create_rollback(
        &self,
        db: &Db,
        id: SandboxId,
        f: CreateRollbackFence,
        c: &CreateRollbackClaimSlot,
    ) -> Result<ConfirmedRollbackPrep, SubstrateError> {
        if c.is_teardown_confirmed() {
            return Ok(ConfirmedRollbackPrep::Prepared);
        }
        match &self.inner {
            Inner::Direct(s) => Self::delete_created_exec_direct(s, db, id, f, c).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(s) => Self::delete_created_exec_k8s(s, db, id, f, c, true).await,
        }
    }

    /// Re-verify substrate-owned execution provenance inside the final
    /// settlement transaction before deleting `sandboxes`.
    pub async fn verify_create_rollback_settlement_in(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        id: SandboxId,
        f: CreateRollbackFence,
    ) -> Result<bool, SubstrateError> {
        match &self.inner {
            Inner::Direct(s) => Ok(s
                .verify_create_rollback_execution_in(tx, id, f)
                .await?
                .is_some()),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(s) => Ok(matches!(
                s.lock_owned_create_rollback_teardown_in(
                    tx,
                    id,
                    f,
                    kubernetes::ReleasedAttemptProof::Unconfirmed,
                )
                .await?,
                kubernetes::CreateRollbackTeardownLock::Owned(_)
            )),
        }
    }

    /// Probe a preserved `started` + `command_ready_pending` sandbox's guest
    /// readiness *without* recreating its execution or honoring auto-wake.
    ///
    /// Reuses [`SubstrateAdapter::reachable_runtime_client`] (non-recovering:
    /// it never recreates a pod or wakes a dormant sandbox) plus a single
    /// bounded `SpacedWaitReady`. The whole probe is wrapped in
    /// `tokio::time::timeout(probe_timeout, …)` so a wedged guest that blocks
    /// the RPC indefinitely still resolves rather than hanging the reaper tick.
    ///
    /// The classification is deliberately three-way so the reaper never reaps
    /// on the strength of one transport failure:
    /// - reached the runtime + `SpacedWaitReady` Ok -> [`Ready`](CommandReadyProbe::Ready)
    /// - reached the runtime + `SpacedWaitReady` returned a *non-transient*
    ///   error, or didn't answer within the deadline ->
    ///   [`Wedged`](CommandReadyProbe::Wedged) (positive evidence: the transport
    ///   works, the command surface isn't coming up)
    /// - couldn't reach the runtime, *or* `SpacedWaitReady` returned a
    ///   transient transport code (`Unavailable` / `ResourceExhausted` /
    ///   `Aborted`) -> [`Unreachable`](CommandReadyProbe::Unreachable)
    ///   (inconclusive — a node-mgr / proxy / Kube-API blip is
    ///   indistinguishable from a dead pod on one sample, so defer)
    ///
    /// Both phases are bounded by `probe_timeout`: client resolution can
    /// otherwise run TCP-connect retries / apiserver lookups unbounded, so a
    /// batch of blackholed runtimes would stall the reaper tick well past the
    /// configured per-row deadline. Worst case per row is therefore ~2×
    /// `probe_timeout` (resolution + RPC), which the batch cap bounds further.
    pub async fn probe_command_ready(
        &self,
        sandbox_id: SandboxId,
        probe_timeout: Duration,
    ) -> CommandReadyProbe {
        // Phase 1 — resolve a client, bounded. A timeout or any failure to
        // resolve is inconclusive (could be a dead pod or a transient blip).
        let mut client =
            match tokio::time::timeout(probe_timeout, self.reachable_runtime_client(sandbox_id))
                .await
            {
                Ok(Ok(Some(client))) => client,
                Ok(Ok(None)) | Ok(Err(_)) | Err(_) => return CommandReadyProbe::Unreachable,
            };
        let request = SpacedWaitReadyRequest {
            sandbox_id: sandbox_id.to_string(),
            // Hint the server to return by the probe deadline. The outer
            // `tokio::time::timeout` is the real bound; a `None` here (only
            // possible if the conversion ever overflowed) just lets the server
            // fall back to its own default, still capped by the outer timeout.
            timeout: prost_types::Duration::try_from(probe_timeout).ok(),
        };
        // Phase 2 — ask the guest, bounded. A transient transport code defers;
        // a non-transient error or no answer within the deadline is wedge
        // evidence (we reached the runtime and it isn't reporting ready).
        match tokio::time::timeout(
            probe_timeout,
            client.spaced_wait_ready(wait_ready_lifecycle_request(request)),
        )
        .await
        {
            Ok(Ok(_)) => CommandReadyProbe::Ready,
            Ok(Err(status)) if probe_status_is_transient(status.code()) => {
                CommandReadyProbe::Unreachable
            }
            Ok(Err(_)) | Err(_) => CommandReadyProbe::Wedged,
        }
    }

    /// Handle whose `is_ready()` flips to `true` once the substrate's
    /// execution-object cache has populated from its initial sync. The HTTP
    /// `/readyz` probe checks this so a fresh API replica does not get
    /// traffic before its cache is warm. The direct substrate has no such
    /// cache and is always ready.
    pub fn readiness(&self) -> ReflectorReady {
        match &self.inner {
            Inner::Direct(_) => ReflectorReady::always_ready(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.readiness(),
        }
    }

    /// How many sandboxes with a live runtime the client ids `ids` select
    /// hold, other than `activating` and the sandboxes in `already_pending`.
    /// A synchronous cache read, as
    /// [`AdmissionSignals::live_sandboxes_for_client`](pplx_space_sandbox_admission::AdmissionSignals::live_sandboxes_for_client)
    /// requires: Kubernetes counts from the sandbox-pod reflector, and Direct,
    /// with no in-memory inventory, answers
    /// [`LiveSandboxCountUnknown::Unsupported`], so the live cap admits.
    /// Without the `kubernetes` feature only Direct is built, so the
    /// parameters go unread.
    #[cfg_attr(
        not(feature = "kubernetes"),
        expect(
            unused_variables,
            reason = "Direct keeps no pod inventory; only the Kubernetes arm reads the parameters"
        )
    )]
    pub fn live_sandboxes_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &std::collections::HashSet<SandboxId>,
    ) -> LiveSandboxCount {
        match &self.inner {
            Inner::Direct(substrate) => substrate.live_sandboxes_for_client(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.live_sandboxes_for_client(ids, activating, already_pending)
            }
        }
    }

    #[cfg_attr(
        not(feature = "kubernetes"),
        expect(
            unused_variables,
            reason = "Direct keeps no pod inventory; only the Kubernetes arm reads the parameters"
        )
    )]
    pub fn live_sandbox_usage_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &std::collections::HashSet<SandboxId>,
        fallback_memory_mib: u64,
    ) -> LiveSandboxUsage {
        match &self.inner {
            Inner::Direct(_) => LiveSandboxUsage::Unknown(LiveSandboxCountUnknown::Unsupported),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.live_sandbox_usage_for_client(
                ids,
                activating,
                already_pending,
                fallback_memory_mib,
            ),
        }
    }

    /// Count worker nodes that can accept a new sandbox start before
    /// request-specific template/runtime constraints are applied.
    ///
    /// Each substrate must exclude nodes that its own placement path would not
    /// target for new create/start/restore work: deleted or tombstoned nodes,
    /// non-worker roles, non-registered nodes, stale or unreachable node-status
    /// snapshots, scheduler-disabled nodes, and substrate-specific
    /// placement-ineligible nodes such as Kubernetes nodes outside the sandbox
    /// pod selector or blocked by scheduling taints.
    ///
    /// Returns `None` when capacity can't be determined confidently, e.g. the
    /// Kubernetes node reflector cache hasn't completed its initial LIST.
    /// [`AdmissionSignals::eligible_start_node_count`](pplx_space_sandbox_admission::AdmissionSignals::eligible_start_node_count)
    /// states what admission does with `None` and `Some(0)`.
    pub async fn eligible_start_node_count(&self) -> Result<Option<u64>, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => Ok(Some(substrate.eligible_start_node_count().await?)),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => Ok(substrate.eligible_start_node_count()),
        }
    }

    /// Whether any node [`Self::eligible_start_node_count`] counts has a free
    /// network slot. A cache read, as
    /// [`AdmissionSignals::network_slot_headroom`](pplx_space_sandbox_admission::AdmissionSignals::network_slot_headroom)
    /// requires.
    pub fn network_slot_headroom(&self) -> NetworkSlotHeadroom {
        match &self.inner {
            Inner::Direct(_) => {
                NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::Unsupported)
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.network_slot_headroom(),
        }
    }

    /// Unscheduled sandbox pods (`spec.nodeName` unset, neither deleting nor
    /// terminal, and not already marked `PodScheduled=False,
    /// reason=Unschedulable`) waiting on `kube-scheduler` in the sandbox
    /// namespace. A cache read, as
    /// [`AdmissionSignals::unscheduled_pod_backlog`](pplx_space_sandbox_admission::AdmissionSignals::unscheduled_pod_backlog)
    /// requires.
    pub fn unscheduled_pod_backlog(&self) -> UnscheduledPodBacklog {
        match &self.inner {
            Inner::Direct(_) => {
                UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::Unsupported)
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.unscheduled_pod_backlog(),
        }
    }

    /// Configure the unscheduled-pod ceiling at or above which silent-watch
    /// background reconfirmation runs on the Kubernetes pod reflector (`None`
    /// disables background reconfirmation). The admission engines call it
    /// through
    /// [`AdmissionSignals::set_unscheduled_pod_reconfirm_threshold`](pplx_space_sandbox_admission::AdmissionSignals::set_unscheduled_pod_reconfirm_threshold).
    pub(crate) fn set_unscheduled_pod_reconfirm_threshold(
        &self,
        threshold: Option<std::num::NonZeroU64>,
    ) {
        match &self.inner {
            Inner::Direct(_) => {
                let _ = threshold;
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.set_unscheduled_pod_reconfirm_threshold(threshold);
            }
        }
    }

    /// Set the underlying scheduling primitive on the given node. The
    /// concrete substrate decides how (or whether) to honor this; substrates
    /// that have no scheduling primitive return `SubstrateError::Unsupported`.
    ///
    /// Keeping this on `Substrate` means admin handlers stay free of
    /// substrate-specific clients and the substrate boundary owns the
    /// scheduling primitive.
    ///
    /// Returns `Unsupported` exactly where
    /// [`SubstrateCapabilities::supports_node_drain`] is false, which the
    /// admin drain routes check before committing a phase; keep the two in
    /// step (`node_drain_capability_matches_set_node_schedulability` asserts
    /// it).
    pub async fn set_node_schedulability(
        &self,
        _request: NodeSchedulabilityRequest<'_>,
        _desired: NodeSchedulability,
    ) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(_) => Err(SubstrateError::Unsupported {
                message: "the active substrate does not support setting node schedulability"
                    .to_string(),
            }),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.set_node_schedulability(_request, _desired).await
            }
        }
    }
}

/// The admission engines read the substrate through these, each the inherent
/// method of the same name.
impl pplx_space_sandbox_admission::AdmissionSignals for Substrate {
    fn activation_client_attribution(&self) -> ActivationClientAttribution {
        Substrate::activation_client_attribution(self)
    }

    fn live_sandboxes_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &std::collections::HashSet<SandboxId>,
    ) -> LiveSandboxCount {
        Substrate::live_sandboxes_for_client(self, ids, activating, already_pending)
    }

    fn live_sandbox_usage_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &std::collections::HashSet<SandboxId>,
        fallback_memory_mib: u64,
    ) -> LiveSandboxUsage {
        Substrate::live_sandbox_usage_for_client(
            self,
            ids,
            activating,
            already_pending,
            fallback_memory_mib,
        )
    }

    fn eligible_start_node_count(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<Option<u64>, SubstrateError>> {
        Box::pin(Substrate::eligible_start_node_count(self))
    }

    fn network_slot_headroom(&self) -> NetworkSlotHeadroom {
        Substrate::network_slot_headroom(self)
    }

    fn unscheduled_pod_backlog(&self) -> UnscheduledPodBacklog {
        Substrate::unscheduled_pod_backlog(self)
    }

    fn set_unscheduled_pod_reconfirm_threshold(&self, threshold: Option<std::num::NonZeroU64>) {
        Substrate::set_unscheduled_pod_reconfirm_threshold(self, threshold);
    }
}

// A forwarding impl that omits a defaulted method silently gives both substrates the default.
#[deny(clippy::missing_trait_methods)]
impl SubstrateAdapter for Substrate {
    fn managed_by(&self) -> &'static str {
        match &self.inner {
            Inner::Direct(substrate) => substrate.managed_by(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.managed_by(),
        }
    }

    fn capabilities(&self) -> SubstrateCapabilities {
        match &self.inner {
            Inner::Direct(substrate) => substrate.capabilities(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.capabilities(),
        }
    }

    fn check_node_pool_placement(&self, node_pool: &NodePoolName) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.check_node_pool_placement(node_pool),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.check_node_pool_placement(node_pool),
        }
    }

    fn check_environment_memory_retirement(&self) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.check_environment_memory_retirement(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.check_environment_memory_retirement(),
        }
    }

    async fn create_execution(
        &self,
        request: CreateExecutionRequest<'_>,
    ) -> Result<CreateExecutionOutcome, SubstrateError> {
        // Box the concrete substrate state machine so controller operations
        // (`CreateSandbox`, `ForkSandbox`, HTTP creates) keep small stack
        // frames on Tokio's 2 MiB worker threads even at `opt-level = 0`.
        match &self.inner {
            Inner::Direct(substrate) => Box::pin(substrate.create_execution(request)).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => Box::pin(substrate.create_execution(request)).await,
        }
    }

    async fn complete_activation_lease(
        &self,
        sandbox_id: SandboxId,
        completion: Option<ActivationLeaseCompletion>,
    ) {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .complete_activation_lease(sandbox_id, completion)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .complete_activation_lease(sandbox_id, completion)
                    .await
            }
        }
    }

    async fn delete_execution(&self, sandbox_id: SandboxId) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.delete_execution(sandbox_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.delete_execution(sandbox_id).await,
        }
    }

    async fn retire_execution(
        &self,
        request: RetireExecutionRequest,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.retire_execution(request).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.retire_execution(request).await,
        }
    }

    async fn retire_fence_mismatch(
        &self,
        sandbox_id: SandboxId,
        fence: &RetireFence,
    ) -> Result<Option<PodFenceMismatch>, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.retire_fence_mismatch(sandbox_id, fence).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.retire_fence_mismatch(sandbox_id, fence).await
            }
        }
    }

    async fn observe_pod_identities(
        &self,
        pod_names: &[PodName],
    ) -> HashMap<PodName, ObservedPodIdentity> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.observe_pod_identities(pod_names).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.observe_pod_identities(pod_names).await,
        }
    }

    async fn delete_observed_execution(
        &self,
        sandbox_id: SandboxId,
        target: &NodeApiTarget<'_>,
    ) -> Result<(), SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .delete_observed_execution(sandbox_id, target)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .delete_observed_execution(sandbox_id, target)
                    .await
            }
        }
    }

    async fn start_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                Box::pin(substrate.start_execution(metric_identity, sandbox_id, options, charge))
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(substrate.start_execution(metric_identity, sandbox_id, options, charge))
                    .await
            }
        }
    }

    async fn upgrade_stopped_runtime(
        &self,
        sandbox_id: SandboxId,
        timeout: Duration,
    ) -> Result<runtime_upgrade::StoppedRuntimeUpgrade, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate.upgrade_stopped_runtime(sandbox_id, timeout).await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.upgrade_stopped_runtime(sandbox_id, timeout).await
            }
        }
    }

    async fn restore_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: RecoveryCharge,
    ) -> Result<ActivationCompletion, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                Box::pin(substrate.restore_execution(metric_identity, sandbox_id, options, charge))
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(substrate.restore_execution(metric_identity, sandbox_id, options, charge))
                    .await
            }
        }
    }

    async fn ensure_routable_execution(
        &self,
        sandbox_id: SandboxId,
        budget: Duration,
    ) -> Result<ExecutionRoutabilityCheck, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .ensure_routable_execution(sandbox_id, budget)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .ensure_routable_execution(sandbox_id, budget)
                    .await
            }
        }
    }

    async fn suspend_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublishedLocalArtifact>, SubstrateError> {
        // A path, not method syntax: `KubernetesSubstrate` has an inherent
        // `suspend_execution` that method resolution would pick instead.
        match &self.inner {
            Inner::Direct(substrate) => {
                Box::pin(SubstrateAdapter::suspend_execution(
                    substrate.as_ref(),
                    sandbox_id,
                ))
                .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(SubstrateAdapter::suspend_execution(
                    substrate.as_ref(),
                    sandbox_id,
                ))
                .await
            }
        }
    }

    async fn wake_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        timeout: Duration,
        wake_activity: Option<ExecutionActivityKind>,
        charge: RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                Box::pin(substrate.wake_execution(
                    metric_identity,
                    sandbox,
                    timeout,
                    wake_activity,
                    charge,
                ))
                .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(substrate.wake_execution(
                    metric_identity,
                    sandbox,
                    timeout,
                    wake_activity,
                    charge,
                ))
                .await
            }
        }
    }

    async fn runtime_client(
        &self,
        sandbox_id: SandboxId,
        charge: RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.runtime_client(sandbox_id, charge).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.runtime_client(sandbox_id, charge).await,
        }
    }

    async fn reachable_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.reachable_runtime_client(sandbox_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.reachable_runtime_client(sandbox_id).await,
        }
    }

    async fn probe_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.probe_runtime_client(sandbox_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.probe_runtime_client(sandbox_id).await,
        }
    }

    async fn access_runtime_client(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
        timeout: Duration,
        charge: RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .access_runtime_client(metric_identity, sandbox, activity, timeout, charge)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .access_runtime_client(metric_identity, sandbox, activity, timeout, charge)
                    .await
            }
        }
    }

    async fn builder_client(&self) -> Result<BuilderClient, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.builder_client().await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.builder_client().await,
        }
    }

    async fn builder_client_for_node(
        &self,
        node_id: NodeId,
    ) -> Result<BuilderClient, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.builder_client_for_node(node_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.builder_client_for_node(node_id).await,
        }
    }

    fn pool_eligible_for_request(
        &self,
        boot_mode: CreateBootMode,
        backend: &str,
        wait_until_ready: bool,
        disk_mib: Option<u32>,
        file_changes_enabled: bool,
        implicit_wake_enabled: bool,
    ) -> bool {
        match &self.inner {
            Inner::Direct(substrate) => substrate.pool_eligible_for_request(
                boot_mode,
                backend,
                wait_until_ready,
                disk_mib,
                file_changes_enabled,
                implicit_wake_enabled,
            ),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.pool_eligible_for_request(
                boot_mode,
                backend,
                wait_until_ready,
                disk_mib,
                file_changes_enabled,
                implicit_wake_enabled,
            ),
        }
    }

    fn pool_supports_request_env(&self) -> bool {
        match &self.inner {
            Inner::Direct(substrate) => substrate.pool_supports_request_env(),
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.pool_supports_request_env(),
        }
    }

    async fn claim_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
    ) -> Result<PooledExecutionClaimAttempt, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => Box::pin(substrate.claim_pooled_execution(request)).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(substrate.claim_pooled_execution(request)).await
            }
        }
    }

    async fn lookup_admitted_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
        admitted: AdmittedPoolClaim,
        sandbox_id: SandboxId,
    ) -> Result<AdmittedPoolClaimLookup, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .lookup_admitted_pooled_execution(request, admitted, sandbox_id)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .lookup_admitted_pooled_execution(request, admitted, sandbox_id)
                    .await
            }
        }
    }

    async fn skip_admitted_pool_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.skip_admitted_pool_generation(sandbox_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.skip_admitted_pool_generation(sandbox_id).await
            }
        }
    }

    async fn admitted_pool_cleanup_pending(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.admitted_pool_cleanup_pending(sandbox_id).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate.admitted_pool_cleanup_pending(sandbox_id).await
            }
        }
    }

    async fn claim_admission_pool_slot(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        template_release_id: Uuid,
    ) -> Result<Option<AdmissionPoolClaim>, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .claim_admission_pool_slot(tx, template_release_id)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .claim_admission_pool_slot(tx, template_release_id)
                    .await
            }
        }
    }

    async fn persist_pooled_execution_claim<C>(
        &self,
        tx: &mut C,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .persist_pooled_execution_claim(tx, request, claim)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .persist_pooled_execution_claim(tx, request, claim)
                    .await
            }
        }
    }

    async fn rollback_pooled_execution_claim(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.rollback_pooled_execution_claim(claim).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.rollback_pooled_execution_claim(claim).await,
        }
    }

    async fn label_adopted_execution(
        &self,
        claim: &PooledExecutionClaim,
        client_id: Option<&pplx_space_accounts::ClientId>,
        on_transient: AdoptionLabelTransient,
    ) -> Result<AdoptionLabelOutcome, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                substrate
                    .label_adopted_execution(claim, client_id, on_transient)
                    .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                substrate
                    .label_adopted_execution(claim, client_id, on_transient)
                    .await
            }
        }
    }

    async fn cleanup_failed_pooled_prepare(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<PooledPrepareFailureCleanup, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.cleanup_failed_pooled_prepare(claim).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.cleanup_failed_pooled_prepare(claim).await,
        }
    }

    async fn prepare_pooled_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
        wait_until_ready: bool,
        timeout: Duration,
    ) -> Result<(), ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => {
                Box::pin(substrate.prepare_pooled_execution(
                    metric_identity,
                    request,
                    claim,
                    policy,
                    wait_until_ready,
                    timeout,
                ))
                .await
            }
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => {
                Box::pin(substrate.prepare_pooled_execution(
                    metric_identity,
                    request,
                    claim,
                    policy,
                    wait_until_ready,
                    timeout,
                ))
                .await
            }
        }
    }

    async fn list_pool_configs(&self) -> Result<Vec<ClusterPoolConfigResponse>, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.list_pool_configs().await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.list_pool_configs().await,
        }
    }

    async fn upsert_pool_config(
        &self,
        request: ClusterPoolConfigRequest,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.upsert_pool_config(request).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.upsert_pool_config(request).await,
        }
    }

    async fn disable_pool_config(
        &self,
        id: Uuid,
        scope: PoolConfigDisableScope,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.disable_pool_config(id, scope).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.disable_pool_config(id, scope).await,
        }
    }

    async fn resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.resolve_node_api_endpoint(target).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.resolve_node_api_endpoint(target).await,
        }
    }

    async fn select_ready_worker_node_api_target(
        &self,
    ) -> Result<OwnedNodeApiTarget, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.select_ready_worker_node_api_target().await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.select_ready_worker_node_api_target().await,
        }
    }

    async fn list_inventory_nodes(
        &self,
        role_filter: Option<&str>,
    ) -> Result<Option<Vec<NodeInventoryEntry>>, SubstrateError> {
        match &self.inner {
            Inner::Direct(substrate) => substrate.list_inventory_nodes(role_filter).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(substrate) => substrate.list_inventory_nodes(role_filter).await,
        }
    }

    async fn observe_or_fence_runtime_upgrade(
        &self,
        req: pplx_space_substrate::ObserveRuntimeUpgradeRequest,
    ) -> Result<pplx_space_substrate::WorkerRuntimeUpgradeObservation, SubstrateError> {
        match &self.inner {
            Inner::Direct(s) => s.observe_or_fence_runtime_upgrade(req).await,
            #[cfg(feature = "kubernetes")]
            Inner::Kubernetes(s) => s.observe_or_fence_runtime_upgrade(req).await,
        }
    }
}

/// `RuntimeClient::call`'s tests, which run it against a Direct `Substrate`.
#[cfg(test)]
mod runtime_rpc {
    use tokio::time::Instant;

    use super::*;

    mod tests;
}

#[cfg(test)]
mod tests;
