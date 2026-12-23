use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::{FutureExt, TryStream, TryStreamExt};
use prost::Message;

use pplx_space_accounts::JobId;
use pplx_space_build_mgr::{
    BuildError, BuildOutcome, BuildPhase, BuildVmEgressPolicyError, NetworkPolicyV1, PublishError,
    SystemPublicationGrantId, TemplateBuildErrorKind, TemplateBuilder, TemplateOrg,
    TemplatePublication, TenantPublicationGrantId, blob, build_vm_egress_policy_from_env,
    publish_build,
    recipe::{CopyPayload, Recipe, Step},
    register_build_template,
};
use pplx_space_build_mgr_client::BLOB_UPLOAD_LIMIT_BYTES;
use pplx_space_build_mgr_client::proto::build_manager_server::BuildManager;
use pplx_space_build_mgr_client::proto::{
    BuildState, DrainStatus, GetBuildStatusRequest, GetBuildStatusResponse, GetDrainStatusRequest,
    SetDrainingRequest, StartBuildRequest, StartBuildResponse, UploadBlobChunk, UploadBlobPhase,
    UploadBlobResponse,
};
use pplx_space_build_mgr_store::database::{self, SharedConnection};
use pplx_space_build_mgr_store::jobs::{
    Job, JobCompletedResult, JobError, JobExecutor, JobWorker, LeaseConfig, WorkerConfig,
    drain_outstanding,
};
use pplx_space_build_mgr_store::{
    BUILD_JOB_KIND, BuildJobResult, BuildTerminalState, build_job_queue_counts,
    count_active_build_jobs, count_other_active_builds_for_subject,
    count_running_build_jobs_by_lease_owner, fail_expired_running_builds, get_build_result,
};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use tracing::Instrument as _;

mod admission;
pub mod jobs;
pub mod run;
use admission::Admission;
pub use admission::{DRAIN_MARKER_SUFFIX, SetDrainingError, drain_marker_path};
use jobs::BuildJobPayload;
pub use run::{
    BuildMgrRunConfig, DEFAULT_DRAIN_TIMEOUT_SECONDS, DEFAULT_LISTEN, RunBuildMgrError,
    SERVICE_NAME, run,
};

#[derive(Clone)]
pub struct BuildManagerDaemonService {
    db: SharedConnection,
    worker: JobWorker<BuildExecutor>,
    admission: Arc<Admission>,
    blob_store: blob::BlobStore,
}

const BUILD_JOB_TIMEOUT: Duration = Duration::from_secs(6 * 60 * 60);
const BUILD_JOB_MAX_ATTEMPTS: i32 = 1;
const BUILD_JOB_LEASE_TTL: Duration = Duration::from_secs(90);
const BUILD_JOB_LEASE_HEARTBEAT: Duration = Duration::from_secs(15);
const BUILD_JOB_POLL_INTERVAL: Duration = Duration::from_secs(1);
const EXPIRED_LEASE_REAPER_INTERVAL: Duration = Duration::from_secs(15);
const BLOB_REAPER_INTERVAL: Duration = Duration::from_secs(15 * 60);
const INTERRUPTED_BUILD_ERROR: &str =
    "build-manager exited while build was running; resubmit the build";

#[derive(Clone)]
struct BuildExecutor {
    db: SharedConnection,
    backend: Arc<dyn BuildBackend>,
    blob_store: blob::BlobStore,
}

impl BuildManagerDaemonService {
    pub fn new(db_path: &str, max_concurrent_builds: usize) -> Result<Self, NewServiceError> {
        #[cfg(feature = "aws-ecr")]
        pplx_space_build_mgr::oci::validate_registry_configuration()
            .map_err(NewServiceError::OciRegistryConfiguration)?;
        let conn = database::open(Path::new(db_path)).map_err(NewServiceError::OpenDb)?;
        let blob_store = blob::BlobStore::from_env().map_err(NewServiceError::BlobStore)?;
        let build_vm_network_policy =
            build_vm_egress_policy_from_env().map_err(NewServiceError::BuildVmEgressPolicy)?;
        let admission = Admission::persisted(drain_marker_path(Path::new(db_path)))
            .map_err(NewServiceError::ReadDrainMarker)?;
        Ok(Self::from_backend(
            SharedConnection::new(conn),
            max_concurrent_builds,
            Arc::new(RuntimeBuildBackend {
                build_vm_network_policy,
            }),
            blob_store,
            admission,
        ))
    }

    fn from_backend(
        db: SharedConnection,
        max_concurrent_builds: usize,
        backend: Arc<dyn BuildBackend>,
        blob_store: blob::BlobStore,
        admission: Admission,
    ) -> Self {
        let max_concurrent_builds = max_concurrent_builds.max(1);
        let executor = BuildExecutor {
            db: db.clone(),
            backend,
            blob_store: blob_store.clone(),
        };
        let worker = db.background_worker(
            executor,
            WorkerConfig::new(
                max_concurrent_builds,
                BUILD_JOB_TIMEOUT,
                BUILD_JOB_MAX_ATTEMPTS,
            )
            .with_lease(build_job_lease_config()),
        );
        Self {
            db,
            worker,
            admission: Arc::new(admission),
            blob_store,
        }
    }

    pub fn recover_jobs(&self) -> Vec<JobId> {
        self.mark_expired_build_leases_failed();
        self.worker.recover_and_log("build-manager.template_build")
    }

    pub async fn run_queue_driver(self, shutdown_token: CancellationToken) {
        self.worker.run_queue_driver(shutdown_token).await;
    }

    pub async fn run_queue_metrics(self, shutdown_token: CancellationToken) {
        self.worker.run_queue_metrics(shutdown_token).await;
    }

    pub async fn run_terminal_job_pruner(self, shutdown_token: CancellationToken) {
        self.worker
            .run_terminal_job_pruner("build-manager.template_build", shutdown_token)
            .await;
    }

    pub async fn run_expired_lease_reaper(self, shutdown_token: CancellationToken) {
        let mut interval = tokio::time::interval(EXPIRED_LEASE_REAPER_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    self.mark_expired_build_leases_failed();
                }
                _ = shutdown_token.cancelled() => return,
            }
        }
    }

    pub async fn run_blob_reaper(self, shutdown_token: CancellationToken) {
        let mut interval = tokio::time::interval(BLOB_REAPER_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let blob_store = self.blob_store.clone();
                    match tokio::task::spawn_blocking(move || blob_store.prune_local_blobs()).await {
                        Ok(Ok(pruned)) if pruned.files > 0 => tracing::info!(
                            files = pruned.files,
                            bytes = pruned.bytes,
                            "pruned expired local build input blobs"
                        ),
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => tracing::warn!(%error, "failed to prune local build input blobs"),
                        Err(error) => tracing::warn!(%error, "local build input blob reaper task failed"),
                    }
                }
                _ = shutdown_token.cancelled() => return,
            }
        }
    }

    pub fn mark_expired_build_leases_failed(&self) -> usize {
        let expired = {
            let conn = self.db.lock().expect("build-manager db mutex poisoned");
            fail_expired_running_builds(&conn, INTERRUPTED_BUILD_ERROR).unwrap_or_else(|error| {
                tracing::error!(%error, "failed to mark expired build leases failed");
                Vec::new()
            })
        };
        if !expired.is_empty() {
            tracing::warn!(
                count = expired.len(),
                "marked build jobs with expired leases failed"
            );
            // The owning process is gone; reap its staging output so the
            // multi-GB rootfs copy doesn't wait for the 24h startup backstop.
            for (job_id, subject_id) in &expired {
                if let Some(template_id) = subject_id.as_deref() {
                    pplx_space_build_mgr::remove_build_staging_dir(template_id, job_id);
                }
            }
        }
        expired.len()
    }

    /// Closes admission for process shutdown. Unlike the operator drain this
    /// cannot be undone, and the caller also stops queue pickup.
    pub fn start_draining(&self) {
        self.admission.begin_shutdown();
    }

    /// Operator drain for builder replacement: closes (or reopens) admission
    /// and persists the choice beside the job store. Accepted jobs keep
    /// running and the queue driver keeps claiming already-accepted pending
    /// jobs, so the node's queue empties on its own.
    pub fn set_operator_draining(&self, draining: bool) -> Result<(), SetDrainingError> {
        self.admission.set_operator_draining(draining)
    }

    /// Drain progress from one read of the node's job store. A failed read is
    /// an error, never a zero count, so automation cannot mistake it for drained.
    /// No admission guard is held across marker I/O or the store read, so a
    /// stalled disk or store can't hold a drain or shutdown behind a status
    /// read. The state is snapshotted before and after instead: `drained`
    /// needs both snapshots to be the same fenced drain (equal epochs), so the
    /// counts never pair with a drain that an undrain and redrain replaced.
    pub fn drain_status(&self) -> Result<DrainStatus, database::Error> {
        let before = self.admission.snapshot();
        // A peer sharing the store may have undrained, or left an unsynced
        // replacement marker, so the fence is reconfirmed on disk. A marker
        // that can't be confirmed never counts as present. It is checked
        // before the count, so a peer that reopens after the check has to
        // empty its queue again before the counts read zero.
        let marker_present = before.retirement_fenced()
            && self.admission.marker_present().unwrap_or_else(|error| {
                tracing::warn!(%error, "failed to check the build-manager drain marker");
                false
            });
        // Every StartBuild admitted before the drain finished its enqueue
        // before the drain's write lock was granted, so these counts include it.
        let counts = {
            let conn = jobs::db_lock(&self.db)?;
            build_job_queue_counts(&conn)?
        };
        let state = self.admission.snapshot();
        let same_drain = state.epoch == before.epoch;
        let draining = state.closed();
        Ok(DrainStatus {
            draining,
            pending_jobs: counts.pending as u64,
            running_jobs: counts.running as u64,
            // Only a persisted operator drain is a retirement fence: a SIGTERM
            // drain, or a drain whose marker write failed, ends with this
            // process, and the next one on the node would open admission
            // without anyone undraining it.
            drained: state.retirement_fenced()
                && same_drain
                && marker_present
                && counts.pending == 0
                && counts.running == 0,
            shutting_down: state.shutting_down,
        })
    }

    pub fn running_build_count(&self) -> usize {
        let conn = self.db.lock().expect("build-manager db mutex poisoned");
        count_active_build_jobs(&conn).unwrap_or_else(|error| {
            tracing::error!(%error, "failed to count active build jobs");
            0
        })
    }

    pub fn local_running_build_count(&self) -> usize {
        let conn = self.db.lock().expect("build-manager db mutex poisoned");
        count_running_build_jobs_by_lease_owner(&conn, self.worker_id()).unwrap_or_else(|error| {
            tracing::error!(%error, "failed to count local running build jobs");
            0
        })
    }

    pub async fn wait_for_running_builds(&self, timeout: Duration) -> bool {
        self.drain_local_running_builds(timeout).await;
        self.local_running_build_count() == 0
    }

    async fn drain_local_running_builds(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut last_log: Option<Instant> = None;

        loop {
            let active = self.local_running_build_count();
            drain_outstanding(active as u64);

            if active == 0 {
                return;
            }

            if Instant::now() >= deadline {
                tracing::error!(
                    active_jobs = active,
                    "SIGTERM drain timeout reached while local build jobs are still running"
                );
                return;
            }

            let should_log = last_log.is_none_or(|t| t.elapsed() >= Duration::from_secs(5));
            if should_log {
                tracing::warn!(
                    active_jobs = active,
                    "SIGTERM received; waiting for local build job(s) to complete before exiting"
                );
                last_log = Some(Instant::now());
            }

            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    fn worker_id(&self) -> &str {
        self.worker
            .lease_worker_id()
            .expect("build-manager worker is configured with leases")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NewServiceError {
    #[cfg(feature = "aws-ecr")]
    #[error("configure OCI registries: {0}")]
    OciRegistryConfiguration(#[source] pplx_space_build_mgr::oci::EcrConfigurationError),
    #[error("open build-manager db: {0}")]
    OpenDb(#[source] database::Error),
    #[error("configure build input storage: {0}")]
    BlobStore(#[source] blob::BlobError),
    #[error("configure build VM egress: {0}")]
    BuildVmEgressPolicy(#[source] BuildVmEgressPolicyError),
    #[error("read build-manager drain marker: {0}")]
    ReadDrainMarker(#[source] std::io::Error),
}

#[async_trait]
trait BuildBackend: Send + Sync {
    async fn ensure_cluster_template(
        &self,
        template_id: &str,
        publication: TemplatePublication,
    ) -> Result<(), PublishError>;

    async fn build(
        &self,
        recipe_label: &str,
        recipe: pplx_space_build_mgr::PreparedRecipe,
        template_id: &str,
        job_id: &JobId,
        template_org: Option<TemplateOrg>,
        environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    ) -> Result<BuildOutcome, BuildError>;

    async fn publish(
        &self,
        template_id: &str,
        content_hash: &str,
        environment: Option<pplx_space_execution_spec::EnvironmentReference>,
        publish_tags: &[String],
        publication: TemplatePublication,
    ) -> Result<(), PublishError>;

    /// Deletes the node's superseded local builds of the template, keeping
    /// `keep_hash`. Only called when no sibling job for the template is
    /// active (see the executor's prune gate).
    async fn prune_replaced_builds(&self, template_id: &str, keep_hash: &str);
}

struct RuntimeBuildBackend {
    build_vm_network_policy: NetworkPolicyV1,
}

#[async_trait]
impl BuildBackend for RuntimeBuildBackend {
    async fn ensure_cluster_template(
        &self,
        template_id: &str,
        publication: TemplatePublication,
    ) -> Result<(), PublishError> {
        register_build_template(template_id, publication).await
    }

    async fn build(
        &self,
        recipe_label: &str,
        recipe: pplx_space_build_mgr::PreparedRecipe,
        template_id: &str,
        job_id: &JobId,
        template_org: Option<TemplateOrg>,
        environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    ) -> Result<BuildOutcome, BuildError> {
        TemplateBuilder::new()
            .with_environment(environment)
            .with_caller_org(template_org.map(TemplateOrg::org_id))
            .with_network_policy(self.build_vm_network_policy.clone())
            .build_prepared(recipe_label, recipe, template_id, job_id)
            .await
    }

    async fn publish(
        &self,
        template_id: &str,
        content_hash: &str,
        environment: Option<pplx_space_execution_spec::EnvironmentReference>,
        publish_tags: &[String],
        publication: TemplatePublication,
    ) -> Result<(), PublishError> {
        publish_build(
            template_id,
            content_hash,
            environment,
            publish_tags,
            publication,
        )
        .await
    }

    async fn prune_replaced_builds(&self, template_id: &str, keep_hash: &str) {
        pplx_space_build_mgr::prune_replaced_template_builds(template_id, keep_hash).await;
    }
}

fn parse_template_org(org_id: Option<String>) -> Result<Option<TemplateOrg>, Status> {
    let Some(org_id) = org_id else {
        // Operator CLI/system recipe builds may use trusted local bases without an org.
        // Organization-owned HTTP builds must supply their authenticated org before this RPC.
        return Ok(None);
    };
    if org_id.trim().is_empty() {
        return Err(Status::invalid_argument("org_id must not be empty"));
    }
    TemplateOrg::parse(org_id.trim())
        .map(Some)
        .map_err(|error| Status::invalid_argument(format!("invalid template org_id: {error}")))
}

#[async_trait]
impl JobExecutor for BuildExecutor {
    async fn execute(
        &self,
        job: &Job,
        _cancellation: tokio_util::sync::CancellationToken,
    ) -> Result<i64, JobError> {
        let (payload, environment) = jobs::decode_payload(job)?;
        let proto_recipe =
            pplx_space_build_mgr_client::proto::Recipe::decode(payload.recipe_proto.as_slice())
                .map_err(|error| {
                    JobError::permanent(format!("malformed recipe payload: {error}"))
                })?;
        let recipe: Recipe = proto_recipe
            .try_into()
            .map_err(|error| JobError::permanent(format!("invalid recipe payload: {error}")))?;
        let recipe = pplx_space_build_mgr::PreparedRecipe::new(recipe)
            .map_err(|error| JobError::permanent(error.to_string()))?;
        let mut materialized = HashSet::new();
        for step in &recipe.recipe().steps {
            let Step::Copy {
                payload: CopyPayload::BlobSha256(sha256),
                ..
            } = &step.step
            else {
                continue;
            };
            if materialized.insert(sha256) {
                self.blob_store
                    .ensure_local(sha256)
                    .await
                    .map_err(|error| classify_blob_materialization_error(sha256, error))?;
            }
        }

        let job_id = job.job_id;
        let template_id = payload.template_id.clone();
        let terminal_template_id = template_id.clone();
        let recipe_label = payload.recipe_label.clone();
        let publish_tags = payload.publish_tags.clone();
        let template_org = payload.template_org;
        let publication = match template_org {
            Some(org) => TemplatePublication::Tenant {
                org,
                grant: payload.tenant_publication_grant_id,
            },
            None => TemplatePublication::System(payload.system_publication_grant_id),
        };
        let build_span = tracing::info_span!(
            "template.build.job",
            otel.kind = "internal",
            otel.name = "template.build.job",
            "operation.name" = "template.build.job",
            job_id = %job_id,
            template_id = %template_id,
            recipe = %recipe_label,
            publish_tags_count = publish_tags.len(),
        );

        let backend = Arc::clone(&self.backend);
        let build_result = async move {
            let started_at = Instant::now();
            tracing::info!(
                job_id = %job_id,
                template_id = %template_id,
                recipe = %recipe_label,
                "build job started"
            );

            // The failure's bounded cause, classified here while the error is
            // still typed: the stored result keeps only its message.
            let (build_result, error_kind) = if let Err(error) = backend
                .ensure_cluster_template(&template_id, publication)
                .await
            {
                (
                    BuildJobResult {
                        template_id: template_id.clone(),
                        state: BuildTerminalState::PublishFailed,
                        content_hash: None,
                        error: Some(error.to_string()),
                    },
                    Some(error.error_kind()),
                )
            } else {
                let build_backend = Arc::clone(&backend);
                let runtime = tokio::runtime::Handle::current();
                let build_template_id = template_id.clone();
                let build_recipe_label = recipe_label.clone();
                let build_job_id = job_id;
                let blocking_span = tracing::Span::current();
                let result = tokio::task::spawn_blocking(move || {
                    let build_future = build_backend
                        .build(
                            &build_recipe_label,
                            recipe,
                            &build_template_id,
                            &build_job_id,
                            template_org,
                            environment,
                        )
                        .instrument(blocking_span);
                    runtime.block_on(AssertUnwindSafe(build_future).catch_unwind())
                })
                .await;

                match result {
                Ok(Ok(Ok(outcome))) => match outcome.content_hash {
                    Some(hash) => {
                        let publish_started_at = Instant::now();
                        let publish_span = tracing::info_span!(
                            "template.build.phase",
                            otel.kind = "internal",
                            otel.name = "template.build.phase",
                            "operation.name" = "template.build.phase",
                            template_id = %template_id,
                            phase = %BuildPhase::Publish,
                        );
                        let publish_result = async {
                            tracing::info!(
                                template_id = %template_id,
                                phase = %BuildPhase::Publish,
                                "build phase started"
                            );
                            let result = backend
                                .publish(
                                    &template_id,
                                    &hash,
                                    outcome.environment,
                                    &publish_tags,
                                    publication,
                                )
                                .await;
                            let step_result = pplx_space_build_mgr::metrics::TemplateBuildStepResult::from_ok(result.is_ok());
                            let result_tag = step_result.as_str();
                            pplx_space_build_mgr::metrics::build_step_completed(
                                &template_id,
                                BuildPhase::Publish.as_str(),
                                step_result,
                                result.as_ref().err().map(PublishError::error_kind),
                                publish_started_at,
                            );
                            let duration_ms = publish_started_at.elapsed().as_millis() as u64;
                            match &result {
                                Ok(()) => tracing::info!(
                                    template_id = %template_id,
                                    phase = %BuildPhase::Publish,
                                    duration_ms,
                                    result = result_tag,
                                    "build phase completed"
                                ),
                                Err(error) => tracing::warn!(
                                    template_id = %template_id,
                                    phase = %BuildPhase::Publish,
                                    duration_ms,
                                    result = result_tag,
                                    error = %error,
                                    "build phase failed"
                                ),
                            }
                            result
                        }
                        .instrument(publish_span)
                        .await;
                        match publish_result {
                            Ok(()) => (
                                BuildJobResult {
                                    template_id: template_id.clone(),
                                    state: BuildTerminalState::Succeeded,
                                    content_hash: Some(hash),
                                    error: None,
                                },
                                None,
                            ),
                            Err(error) => (
                                BuildJobResult {
                                    template_id: template_id.clone(),
                                    state: BuildTerminalState::PublishFailed,
                                    content_hash: Some(hash),
                                    error: Some(error.to_string()),
                                },
                                Some(error.error_kind()),
                            ),
                        }
                    }
                    None => (
                        BuildJobResult {
                            template_id: template_id.clone(),
                            state: BuildTerminalState::Failed,
                            content_hash: None,
                            error: Some(String::from(
                                "build completed but template-manager registration did not return a content hash",
                            )),
                        },
                        Some(TemplateBuildErrorKind::Other),
                    ),
                },
                Ok(Ok(Err(error))) => (
                    BuildJobResult {
                        template_id: template_id.clone(),
                        state: BuildTerminalState::Failed,
                        content_hash: None,
                        error: Some(error.to_string()),
                    },
                    Some(error.error_kind()),
                ),
                Ok(Err(_)) => (
                    BuildJobResult {
                        template_id: template_id.clone(),
                        state: BuildTerminalState::Failed,
                        content_hash: None,
                        error: Some(String::from("build task panicked")),
                    },
                    Some(TemplateBuildErrorKind::Other),
                ),
                Err(error) => (
                    BuildJobResult {
                        template_id: template_id.clone(),
                        state: BuildTerminalState::Failed,
                        content_hash: None,
                        error: Some(format!("build task failed: {error}")),
                    },
                    Some(TemplateBuildErrorKind::Other),
                ),
                }
            };

            let result = jobs::metric_result(build_result.state);
            pplx_space_build_mgr::metrics::build_completed(
                &template_id,
                result,
                error_kind,
                started_at,
            );
            let result = result.as_str();
            let duration_ms = started_at.elapsed().as_millis() as u64;
            match &build_result.error {
                Some(error) => tracing::warn!(
                    job_id = %job_id,
                    template_id = %template_id,
                    duration_ms,
                    result,
                    error_kind = error_kind.map(TemplateBuildErrorKind::as_str),
                    error = %error,
                    "build job completed with failure"
                ),
                None => tracing::info!(
                    job_id = %job_id,
                    template_id = %template_id,
                    duration_ms,
                    result,
                    content_hash = build_result.content_hash.as_deref().unwrap_or(""),
                    "build job completed"
                ),
            }
            build_result
        }
        .instrument(build_span)
        .await;

        let stored_result = match job.lease_owner.as_deref() {
            Some(owner) => {
                jobs::store_build_result_if_lease_owner(&self.db, &job.job_id, owner, &build_result)
            }
            None => jobs::store_build_result(&self.db, &job.job_id, &build_result).map(|_| true),
        }
        .map_err(|error| JobError::permanent(format!("store build result: {error}")))?;
        if !stored_result {
            tracing::warn!(
                job_id = %job.job_id,
                template_id = %terminal_template_id,
                "skipped build result write because lease ownership was lost"
            );
            return Ok(0);
        }
        self.prune_replaced_builds_if_no_siblings(&job.job_id, &build_result)
            .await;
        Ok(0)
    }

    /// A failed build still completes its job, because callers read the
    /// failure from the stored result; this keeps it from counting as a
    /// successful job.
    fn completed_result(&self, job: &Job) -> JobCompletedResult {
        let stored = match self.db.lock() {
            Ok(conn) => get_build_result(&conn, &job.job_id).map_err(|error| error.to_string()),
            Err(error) => Err(error.to_string()),
        };
        match stored {
            Ok(Some(result)) if result.state != BuildTerminalState::Succeeded => {
                JobCompletedResult::Failed
            }
            Ok(_) => JobCompletedResult::Success,
            Err(error) => {
                tracing::warn!(
                    job_id = %job.job_id,
                    %error,
                    "build result unreadable after completion; counting the job as a success"
                );
                JobCompletedResult::Success
            }
        }
    }
}

fn classify_blob_materialization_error(sha256: &str, error: blob::BlobError) -> JobError {
    let message = format!("materialize build input {sha256}: {error}");
    if error.is_retriable() {
        JobError::retriable(message)
    } else {
        JobError::permanent(message)
    }
}

fn blob_upload_status(error: blob::BlobError) -> Status {
    let message = format!("store blob: {error}");
    match error {
        blob::BlobError::Storage(_) => Status::resource_exhausted(message),
        _ => Status::internal(message),
    }
}

impl BuildExecutor {
    /// Deletes this node's superseded local builds of the template after a
    /// fully successful build+publish. Skipped while any sibling job for the
    /// same template is pending or running: a sibling that registered its
    /// build but is still publishing would otherwise lose its artifacts to
    /// our prune. If template-manager has no cache budget, eviction cannot
    /// provide this cleanup for builder nodes.
    async fn prune_replaced_builds_if_no_siblings(&self, job_id: &JobId, result: &BuildJobResult) {
        if result.state != BuildTerminalState::Succeeded {
            return;
        }
        let Some(content_hash) = result.content_hash.as_deref() else {
            return;
        };
        let active_siblings = {
            let conn = self.db.lock().expect("build-manager db mutex poisoned");
            match count_other_active_builds_for_subject(&conn, &result.template_id, job_id) {
                Ok(count) => count,
                Err(error) => {
                    tracing::warn!(
                        job_id = %job_id,
                        template_id = %result.template_id,
                        %error,
                        "skipping local build prune; could not count sibling build jobs"
                    );
                    return;
                }
            }
        };
        if active_siblings > 0 {
            tracing::info!(
                job_id = %job_id,
                template_id = %result.template_id,
                active_siblings,
                "skipping local build prune while sibling builds are active"
            );
            return;
        }
        self.backend
            .prune_replaced_builds(&result.template_id, content_hash)
            .await;
    }
}

fn build_job_lease_config() -> LeaseConfig {
    LeaseConfig::new(format!(
        "space-build-manager-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default()
    ))
    .with_lease_ttl(BUILD_JOB_LEASE_TTL)
    .with_heartbeat_interval(BUILD_JOB_LEASE_HEARTBEAT)
    .with_poll_interval(BUILD_JOB_POLL_INTERVAL)
    .with_expired_lease_requeue(false)
}

#[async_trait::async_trait]
impl BuildManager for BuildManagerDaemonService {
    async fn get_execution_capabilities(
        &self,
        request: Request<pplx_space_build_mgr_client::proto::GetExecutionCapabilitiesRequest>,
    ) -> Result<
        Response<pplx_space_build_mgr_client::proto::GetExecutionCapabilitiesResponse>,
        Status,
    > {
        request
            .extensions()
            .get::<pplx_space_rpc_auth::build::BuildAuthenticatedCaller>()
            .ok_or_else(|| {
                Status::permission_denied("execution capabilities require authenticated authority")
            })?;
        Ok(Response::new(
            pplx_space_build_mgr_client::proto::GetExecutionCapabilitiesResponse {
                environment_selection: true,
            },
        ))
    }

    async fn start_build(
        &self,
        request: Request<StartBuildRequest>,
    ) -> Result<Response<StartBuildResponse>, Status> {
        pplx_space_rpc_auth::build::authorize_template_build(
            &request,
            request.get_ref().org_id.as_deref(),
        )?;
        let StartBuildRequest {
            environment,
            system_publication_grant_id,
            tenant_publication_grant_id,
            recipe,
            template_id,
            options,
            client,
            org_id,
        } = request.into_inner();
        let (inline, environment) = match (recipe, environment) {
            (Some(recipe), None) => (recipe, None),
            (None, Some(input)) => (
                input
                    .recipe
                    .ok_or_else(|| Status::invalid_argument("environment recipe is required"))?,
                Some(
                    input
                        .reference
                        .parse::<pplx_space_execution_spec::EnvironmentReference>()
                        .map_err(|error| Status::invalid_argument(error.to_string()))?,
                ),
            ),
            (None, None) => return Err(Status::invalid_argument("recipe is required")),
            (Some(_), Some(_)) => {
                return Err(Status::invalid_argument("provide exactly one recipe input"));
            }
        };
        let recipe_proto = inline.clone();
        let _: Recipe = inline
            .clone()
            .try_into()
            .map_err(|error| Status::invalid_argument(format!("invalid recipe: {error}")))?;
        let client = client.unwrap_or_default();
        let recipe_label = if client.source_path.is_empty() {
            format!("<inline:{template_id}>")
        } else {
            client.source_path
        };
        let options = options.unwrap_or_default();
        let template_org = parse_template_org(org_id)?;
        let system_publication_grant_id = system_publication_grant_id
            .as_deref()
            .map(str::parse::<SystemPublicationGrantId>)
            .transpose()
            .map_err(|_| Status::invalid_argument("invalid system publication grant ID"))?;
        if template_org.is_some() && system_publication_grant_id.is_some() {
            return Err(Status::invalid_argument(
                "tenant builds cannot carry a system publication grant",
            ));
        }
        let tenant_publication_grant_id = tenant_publication_grant_id
            .as_deref()
            .map(str::parse::<TenantPublicationGrantId>)
            .transpose()
            .map_err(|_| Status::invalid_argument("invalid tenant publication grant ID"))?;
        if template_org.is_none() && tenant_publication_grant_id.is_some() {
            return Err(Status::invalid_argument(
                "system builds cannot carry a tenant publication grant",
            ));
        }
        if template_id.is_empty() {
            return Err(Status::invalid_argument("template_id is required"));
        }

        // Held through the enqueue: once a drain call returns, no submission
        // that read the gate as open can still land in the queue.
        let admission = self.admission.read_gate();
        if admission.closed() {
            return Err(Status::unavailable(
                pplx_space_build_mgr_client::BUILD_MANAGER_DRAINING_MESSAGE,
            ));
        }
        let active_builds = {
            let conn = self.db.lock().expect("build-manager db mutex poisoned");
            count_active_build_jobs(&conn)
                .map_err(|error| Status::internal(format!("count active build jobs: {error}")))?
        };
        let payload = BuildJobPayload {
            recipe_proto: recipe_proto.encode_to_vec(),
            recipe_label,
            template_id: template_id.clone(),
            force: options.force,
            publish_tags: options.publish_tags,
            template_org,
            system_publication_grant_id,
            tenant_publication_grant_id,
        };
        // Both payload versions share the existing queue policy and accounting.
        // Every submission gets its own job; staging is isolated by job ID.
        let job_id = if let Some(environment) = environment {
            self.worker.submit_json(
                BUILD_JOB_KIND,
                &jobs::VersionedBuildJobPayload::Environment {
                    environment,
                    build: payload,
                },
                Some(&template_id),
                None,
            )?
        } else {
            self.worker
                .submit_json(BUILD_JOB_KIND, &payload, Some(&template_id), None)?
        };
        drop(admission);
        tracing::info!(
            job_id = %job_id,
            template_id = %template_id,
            active_builds = active_builds + 1,
            "build job submitted"
        );

        Ok(Response::new(StartBuildResponse {
            job_id: job_id.to_string(),
            environment: environment.map(|reference| reference.to_string()),
        }))
    }

    async fn get_build_status(
        &self,
        request: Request<GetBuildStatusRequest>,
    ) -> Result<Response<GetBuildStatusResponse>, Status> {
        let request = request.into_inner();
        let job_id = request
            .job_id
            .parse::<JobId>()
            .map_err(|error| Status::invalid_argument(format!("job_id: {error}")))?;
        let job = self
            .worker
            .get_job(&job_id)?
            .ok_or_else(|| Status::not_found("build job not found"))?;

        let (payload, _) = jobs::decode_payload(&job).map_err(|error| {
            Status::internal(format!(
                "malformed persisted build job: {}",
                error.message()
            ))
        })?;
        let result = {
            let conn = self.db.lock().expect("build-manager db mutex poisoned");
            get_build_result(&conn, &job_id)
                .map_err(|error| Status::internal(format!("read build result: {error}")))?
        };

        let (state, content_hash, error) = match (job.status.as_str(), result) {
            ("pending" | "running", _) => (BuildState::Running, String::new(), String::new()),
            ("completed", Some(result)) => (
                jobs::proto_build_state(result.state),
                result.content_hash.unwrap_or_default(),
                result.error.unwrap_or_default(),
            ),
            ("completed", None) => (
                BuildState::Failed,
                String::new(),
                "build job completed without persisted result".to_string(),
            ),
            ("failed", maybe_result) => {
                let result = maybe_result.unwrap_or(BuildJobResult {
                    template_id: payload.template_id.clone(),
                    state: BuildTerminalState::Failed,
                    content_hash: None,
                    error: job.error.clone(),
                });
                (
                    jobs::proto_build_state(result.state),
                    result.content_hash.unwrap_or_default(),
                    result
                        .error
                        .or(job.error.clone())
                        .unwrap_or_else(|| "build job failed".to_string()),
                )
            }
            (other, _) => {
                return Err(Status::internal(format!(
                    "unknown persisted build job status: {other}"
                )));
            }
        };

        Ok(Response::new(GetBuildStatusResponse {
            template_id: payload.template_id,
            state: state as i32,
            template_version: String::new(),
            content_hash,
            error,
        }))
    }

    async fn set_draining(
        &self,
        request: Request<SetDrainingRequest>,
    ) -> Result<Response<DrainStatus>, Status> {
        pplx_space_rpc_auth::build::authorize_build_manager_lifecycle(&request)?;
        let draining = request.into_inner().draining;
        self.set_operator_draining(draining)
            .map_err(|error| match error {
                SetDrainingError::ShuttingDown => Status::failed_precondition(error.to_string()),
                SetDrainingError::Persist { .. } => Status::internal(error.to_string()),
            })?;
        let status = self
            .drain_status()
            .map_err(|error| Status::internal(format!("read drain status: {error}")))?;
        tracing::warn!(
            draining = status.draining,
            pending_jobs = status.pending_jobs,
            running_jobs = status.running_jobs,
            "build-manager operator drain {}",
            if draining { "enabled" } else { "disabled" }
        );
        Ok(Response::new(status))
    }

    async fn get_drain_status(
        &self,
        request: Request<GetDrainStatusRequest>,
    ) -> Result<Response<DrainStatus>, Status> {
        request
            .extensions()
            .get::<pplx_space_rpc_auth::build::BuildAuthenticatedCaller>()
            .ok_or_else(|| {
                Status::permission_denied("drain status requires authenticated authority")
            })?;
        self.drain_status()
            .map(Response::new)
            .map_err(|error| Status::internal(format!("read drain status: {error}")))
    }

    async fn upload_blob(
        &self,
        request: Request<tonic::Streaming<UploadBlobChunk>>,
    ) -> Result<Response<UploadBlobResponse>, Status> {
        let stored = self.store_blob_stream(request.into_inner()).await?;
        Ok(Response::new(UploadBlobResponse {
            sha256: stored.sha256,
            size_bytes: stored.size_bytes,
        }))
    }
}

impl BuildManagerDaemonService {
    async fn store_blob_stream<S>(&self, mut stream: S) -> Result<blob::StoredBlob, Status>
    where
        S: TryStream<Ok = UploadBlobChunk, Error = Status> + Unpin,
    {
        let mut upload = None;
        let mut committed = false;
        while let Some(chunk) = stream
            .try_next()
            .await
            .map_err(|err| Status::invalid_argument(format!("read blob chunk: {err}")))?
        {
            if committed {
                return Err(Status::invalid_argument(
                    "blob upload continued after commit",
                ));
            }
            match UploadBlobPhase::try_from(chunk.phase) {
                Ok(UploadBlobPhase::Data) => {}
                Ok(UploadBlobPhase::Commit) => {
                    if !chunk.data.is_empty() {
                        return Err(Status::invalid_argument(
                            "blob upload commit must not contain data",
                        ));
                    }
                    committed = true;
                    continue;
                }
                Ok(UploadBlobPhase::Unspecified) => {
                    return Err(Status::invalid_argument(
                        "blob upload chunk must set an explicit DATA or COMMIT phase",
                    ));
                }
                Err(_) => return Err(Status::invalid_argument("unknown blob upload phase")),
            }
            if chunk.data.is_empty() {
                continue;
            }
            let next_size = upload
                .as_ref()
                .map_or(0, |upload: &blob::BlobUpload| upload.size_bytes())
                + chunk.data.len() as u64;
            if next_size > BLOB_UPLOAD_LIMIT_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "blob upload exceeds {} bytes",
                    BLOB_UPLOAD_LIMIT_BYTES
                )));
            }
            if upload.is_none() {
                upload = Some(
                    self.blob_store
                        .begin_reserved_upload(BLOB_UPLOAD_LIMIT_BYTES)
                        .map_err(blob_upload_status)?,
                );
            }
            let upload = upload.as_mut().expect("blob upload initialized");
            upload
                .write_chunk(&chunk.data)
                .map_err(blob_upload_status)?;
        }
        if !committed {
            return Err(Status::invalid_argument("blob upload ended before commit"));
        }
        let upload = match upload {
            Some(upload) => upload,
            None => self
                .blob_store
                .begin_reserved_upload(0)
                .map_err(blob_upload_status)?,
        };
        self.blob_store
            .finish_upload(upload)
            .await
            .map_err(|err| Status::internal(format!("store blob: {err}")))
    }
}

#[cfg(test)]
mod tests;
