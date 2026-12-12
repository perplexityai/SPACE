//! Submitting and tracking template builds from the API: base authorization,
//! publication grants, builder dispatch and status routing.

pub mod base;
pub mod metrics;

use std::{future::Future, time::Duration};

use pplx_space_accounts::{NodeId, OrgId, SystemPublicationGrantId, TenantPublicationGrantId};
use pplx_space_build_mgr_client::proto::{
    self as build_proto, BuildOptions, ClientContext, GetBuildStatusRequest,
    GetBuildStatusResponse, StartBuildRequest, StartBuildResponse, UploadBlobChunk,
    UploadBlobResponse,
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_api_client::proto::BuildTemplateResponse;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateName, TemplateReference};

use pplx_space_substrate::{
    BuilderClient, SubstrateAdapter,
    controller_error::{ControllerError, db_contention_error},
    models::{ClusterPoolConfigRequest, ClusterPoolConfigResponse, PoolConfigDisableScope},
};
use pplx_space_template_store::build_jobs_store::{
    BuildBaseGrantId, BuilderPinnedGrants, RecordedBuild, TemplateBuildJobsStore,
    TemplateBuildJobsStoreError,
};

fn internal_error(message: &'static str, error: impl std::fmt::Display) -> ControllerError {
    ControllerError::internal(format!("{message}: {error}"))
}

/// One job's status from a builder client the caller already resolved.
pub async fn template_build_status_with(
    client: &mut BuilderClient,
    job_id: String,
) -> Result<GetBuildStatusResponse, ControllerError> {
    Ok(client
        .get_build_template_status(GetBuildStatusRequest { job_id })
        .await?
        .into_inner())
}

/// The build-jobs store's errors at the controller boundary.
///
/// The statements behind `Storage` are an `INSERT ... ON CONFLICT` on
/// `(template_id, build_id)` and a read of the same row, so both can lose a
/// lock race and both succeed on retry. A malformed stored `daemon_job_id`
/// cannot, so it keeps the 500.
fn build_jobs_store_error(
    message: &'static str,
    error: TemplateBuildJobsStoreError,
) -> ControllerError {
    match error.as_db_error() {
        Some(sql) => db_contention_error(message, sql),
        None => internal_error(message, error),
    }
}

fn runtime_environment_policy_error(
    message: &'static str,
    error: pplx_space_runtime_environment_policy_store::GetPolicyError,
) -> ControllerError {
    match error {
        pplx_space_runtime_environment_policy_store::GetPolicyError::Database(sql) => {
            db_contention_error(message, &sql)
        }
        other => internal_error(message, other),
    }
}

const TEMPLATE_BUILD_SUBMIT_ATTEMPTS: usize = 3;
const TEMPLATE_BUILD_SUBMIT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// The longest the builder dispatch in [`TemplateController::submit_template_build`]
/// can take: every attempt running to the node-RPC timeout, plus the delays
/// between them. A caller that must outlast the dispatch sizes against it.
pub const TEMPLATE_BUILD_SUBMIT_BUDGET: Duration = Duration::from_secs(
    TEMPLATE_BUILD_SUBMIT_ATTEMPTS as u64 * pplx_space_substrate::NODE_RPC_TIMEOUT.as_secs()
        + (TEMPLATE_BUILD_SUBMIT_ATTEMPTS as u64 - 1) * TEMPLATE_BUILD_SUBMIT_RETRY_DELAY.as_secs(),
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateBuildStatusTransientReason {
    Rpc,
    Transport,
    /// A control-plane statement lost a lock race. Retried like the other two,
    /// but its own reason because no RPC and no connection failed — folding it
    /// into `Rpc` reports this service's database as the builder's fault, and
    /// hides one of the outcomes the `lock_timeout` rollout watches.
    Contention,
}

impl TemplateBuildStatusTransientReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rpc => "rpc",
            Self::Transport => "transport",
            Self::Contention => "lock_contention",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TemplateBuildStatusPollError {
    #[error("transient builder status error: {source}")]
    Transient {
        reason: TemplateBuildStatusTransientReason,
        #[source]
        source: ControllerError,
    },
    #[error("{0}")]
    Failed(#[source] ControllerError),
}

#[derive(Debug, Clone)]
pub enum TemplateBuildTarget {
    Organization(TemplateName),
    System(SystemTemplate),
}

impl TemplateBuildTarget {
    pub fn template_name(&self) -> TemplateName {
        match self {
            Self::Organization(name) => name.clone(),
            Self::System(template) => (*template).into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TemplateBuildSubmission {
    pub environment: Option<EnvironmentReference>,
    pub target: TemplateBuildTarget,
    pub client_build_id: Option<String>,
    pub recipe: build_proto::Recipe,
    pub force: bool,
    pub publish_tags: Vec<String>,
    pub client: ClientContext,
    /// Requesting organization for base access and job visibility.
    pub org_id: OrgId,
}

impl TemplateBuildSubmission {
    /// Authorize the recipe's base for the requesting organization and pin it
    /// to the resolved release digest. Returns the base template's name and
    /// release ID, or `None` for a recipe that builds from scratch.
    async fn authorize_base(
        &mut self,
        pool: &pplx_space_postgres_pool::Db,
    ) -> Result<Option<(TemplateName, uuid::Uuid)>, ControllerError> {
        use build_proto::recipe::origin::Kind;
        if let Some(base) =
            self.recipe
                .origin
                .as_mut()
                .and_then(|origin| match origin.kind.as_mut() {
                    Some(Kind::FromTemplate(origin)) => Some(&mut origin.base),
                    Some(Kind::FromOciImage(origin)) => Some(&mut origin.base),
                    _ => None,
                })
        {
            let reference = base
                .parse::<TemplateReference>()
                .map_err(|error| ControllerError::bad_request(error.to_string()))?;
            let (release_id, hash) =
                crate::base::resolve_base_release(pool, &reference, self.org_id)
                    .await
                    .map_err(|error| match error {
                        crate::base::ResolveBaseError::NotFound => {
                            tracing::warn!(
                                template = %reference,
                                caller_org = %self.org_id,
                                "build base unavailable or unauthorized; reporting not-found",
                            );
                            ControllerError::not_found("base template not found")
                        }
                        crate::base::ResolveBaseError::DigestPrefix => {
                            ControllerError::bad_request(error.to_string())
                        }
                        crate::base::ResolveBaseError::Database(error) => {
                            db_contention_error("failed to authorize base template", &error)
                        }
                        crate::base::ResolveBaseError::Digest(error) => {
                            internal_error("invalid stored base digest", error)
                        }
                    })?;
            *base = TemplateReference::with_artifact_digest(reference.name().clone(), hash.into())
                .to_string();
            return Ok(Some((reference.name().clone(), release_id)));
        }
        Ok(None)
    }

    fn into_start_build_request(self, grant: Option<PublicationGrant>) -> StartBuildRequest {
        let (recipe, environment) = match self.environment {
            Some(reference) => (
                None,
                Some(build_proto::EnvironmentBuildInput {
                    reference: reference.to_string(),
                    recipe: Some(self.recipe),
                }),
            ),
            None => (Some(self.recipe), None),
        };
        StartBuildRequest {
            environment,
            system_publication_grant_id: grant
                .and_then(PublicationGrant::system)
                .map(|grant| grant.to_string()),
            tenant_publication_grant_id: grant
                .and_then(PublicationGrant::tenant)
                .map(|grant| grant.to_string()),
            recipe,
            template_id: self.target.template_name().to_string(),
            options: Some(BuildOptions {
                force: self.force,
                publish_tags: self.publish_tags,
            }),
            client: Some(self.client),
            org_id: match self.target {
                TemplateBuildTarget::Organization(_) => Some(self.org_id.to_string()),
                TemplateBuildTarget::System(_) => None,
            },
        }
    }
}

/// The authorization one submission carries for publishing its output,
/// recorded before dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PublicationGrant {
    System(SystemPublicationGrantId),
    Tenant(TenantPublicationGrantId),
}

impl PublicationGrant {
    const fn system(self) -> Option<SystemPublicationGrantId> {
        match self {
            Self::System(grant) => Some(grant),
            Self::Tenant(_) => None,
        }
    }

    const fn tenant(self) -> Option<TenantPublicationGrantId> {
        match self {
            Self::System(_) => None,
            Self::Tenant(grant) => Some(grant),
        }
    }
}

#[derive(Clone)]
pub struct TemplateController<A> {
    substrate: A,
    build_jobs: TemplateBuildJobsStore,
    pool: pplx_space_postgres_pool::Db,
}

#[derive(Debug, thiserror::Error)]
enum TemplateBuildAttemptError {
    #[error("builder route: {0}")]
    Route(#[source] ControllerError),
    #[error("builder RPC: {0}")]
    Rpc(#[source] tonic::Status),
    /// The bearer token the builder client attaches could not be read, so
    /// the call was not made.
    #[error("builder credential: {0}")]
    Credential(#[source] pplx_space_bearer_token::BearerTokenError),
}

impl TemplateBuildAttemptError {
    fn into_controller_error(self) -> ControllerError {
        match self {
            Self::Route(error) => error,
            Self::Rpc(status) => status.into(),
            Self::Credential(error) => ControllerError::service_unavailable(format!(
                "failed to attach the builder's bearer token: {error}"
            )),
        }
    }

    /// Whether the builder may have taken the build despite this failure.
    /// Only these failures prove it did not: no builder to send to, no
    /// bearer token to send, a dial that failed before any request bytes left
    /// ([`pplx_space_common_grpc::is_client_connect_failure`]), and the
    /// draining refusal, which build-manager makes before it enqueues. A
    /// timeout, a transport error after sending, or any other status can
    /// follow an accepted build whose answer was lost.
    fn may_have_been_accepted(&self) -> bool {
        match self {
            Self::Route(_) | Self::Credential(_) => false,
            Self::Rpc(status) => {
                !(pplx_space_common_grpc::is_client_connect_failure(status)
                    || pplx_space_build_mgr_client::is_build_manager_draining_status(status))
            }
        }
    }
}

/// A [`TemplateController::submit_template_build`] that failed, by whether
/// the builder may have taken the build. A caller that offers a retry under
/// the same identity, such as an idempotency key, may only offer it after
/// [`Self::NotAccepted`].
#[derive(Debug, thiserror::Error)]
pub enum TemplateBuildSubmitError {
    /// The builder did not take the build: the submission failed before its
    /// request was sent, or the builder provably refused it.
    #[error("{0}")]
    NotAccepted(ControllerError),
    /// The builder may have taken the build, or took it and the API could
    /// not record its job. `job_id` is the job the builder named, when it
    /// answered. The publication grant is revoked on a best-effort basis
    /// only, so such a build may still publish.
    #[error("{error}")]
    MaybeAccepted {
        error: ControllerError,
        job_id: Option<BuildRunId>,
    },
}

impl TemplateBuildSubmitError {
    pub fn error(&self) -> &ControllerError {
        match self {
            Self::NotAccepted(error) | Self::MaybeAccepted { error, .. } => error,
        }
    }
}

impl From<TemplateBuildSubmitError> for ControllerError {
    fn from(error: TemplateBuildSubmitError) -> Self {
        match error {
            TemplateBuildSubmitError::NotAccepted(error)
            | TemplateBuildSubmitError::MaybeAccepted { error, .. } => error,
        }
    }
}

async fn start_template_build_with_retry<F, Fut>(
    request: StartBuildRequest,
    mut start: F,
) -> Result<BuildTemplateResponse, TemplateBuildAttemptError>
where
    F: FnMut(StartBuildRequest) -> Fut,
    Fut: Future<Output = Result<BuildTemplateResponse, TemplateBuildAttemptError>>,
{
    let mut attempt = 1;
    loop {
        match start(request.clone()).await {
            Ok(response) => return Ok(response),
            Err(TemplateBuildAttemptError::Rpc(status))
                if pplx_space_build_mgr_client::is_build_manager_draining_status(&status)
                    && attempt < TEMPLATE_BUILD_SUBMIT_ATTEMPTS =>
            {
                tracing::warn!(
                    attempt,
                    max_attempts = TEMPLATE_BUILD_SUBMIT_ATTEMPTS,
                    "builder rejected template build while draining; retrying on a fresh route"
                );
                attempt += 1;
                tokio::time::sleep(TEMPLATE_BUILD_SUBMIT_RETRY_DELAY).await;
            }
            Err(error) => return Err(error),
        }
    }
}

impl<A: SubstrateAdapter> TemplateController<A> {
    pub fn new(substrate: A, pool: impl Into<pplx_space_postgres_pool::Db>) -> Self {
        let pool = pool.into();
        Self {
            substrate,
            build_jobs: TemplateBuildJobsStore::new(pool.clone()),
            pool,
        }
    }

    pub async fn submit_template_build(
        &self,
        submission: TemplateBuildSubmission,
    ) -> Result<StartBuildResponse, TemplateBuildSubmitError> {
        self.submit_template_build_with(submission, |request| {
            self.start_template_build_request(request)
        })
        .await
    }

    async fn submit_template_build_with<F, Fut>(
        &self,
        mut submission: TemplateBuildSubmission,
        dispatch: F,
    ) -> Result<StartBuildResponse, TemplateBuildSubmitError>
    where
        F: FnOnce(StartBuildRequest) -> Fut,
        Fut: Future<Output = Result<BuildTemplateResponse, TemplateBuildAttemptError>>,
    {
        let org_id = submission.org_id;
        let policy_default = match submission.environment {
            Some(_) => None,
            None => pplx_space_runtime_environment_policy_store::get_default(&self.pool)
                .await
                .map_err(|error| {
                    TemplateBuildSubmitError::NotAccepted(runtime_environment_policy_error(
                        "failed to load cluster default runtime environment",
                        error,
                    ))
                })?,
        };
        let template_name = submission.target.template_name();
        let (base_grant, publication_grant) = self
            .authorize_submission(&mut submission, policy_default)
            .await
            .map_err(TemplateBuildSubmitError::NotAccepted)?;
        let environment = submission.environment;
        let client_build_id = submission.client_build_id.clone();
        let response = match dispatch(submission.into_start_build_request(Some(publication_grant)))
            .await
        {
            Ok(response) => response,
            Err(error) => {
                // An undispatched submission authorizes no publication. The
                // revocation is best effort: it can fail, and a build that
                // published before its answer was lost has already consumed
                // the grant. So it does not settle whether the build ran.
                if let Err(revoke_error) = self.revoke_publication_grant(publication_grant).await {
                    tracing::warn!(
                        error = %revoke_error,
                        %template_name,
                        "failed to withdraw an undispatched publication grant; it expires on its own"
                    );
                }
                let accepted = error.may_have_been_accepted();
                let error = error.into_controller_error();
                return Err(if accepted {
                    TemplateBuildSubmitError::MaybeAccepted {
                        error,
                        job_id: None,
                    }
                } else {
                    TemplateBuildSubmitError::NotAccepted(error)
                });
            }
        };
        let job_id = response.job_id.parse::<BuildRunId>().ok();
        let recorded = self
            .record_template_build_response(
                org_id,
                template_name,
                client_build_id.as_deref(),
                response,
                base_grant,
                Some(publication_grant),
            )
            .await
            .map_err(|error| TemplateBuildSubmitError::MaybeAccepted { error, job_id })?;
        if let Some(environment) = environment
            && recorded.environment.as_deref() != Some(environment.to_string().as_str())
        {
            return Err(TemplateBuildSubmitError::MaybeAccepted {
                error: ControllerError::internal(
                    "builder did not acknowledge the requested runtime/kernel pair; inspect the recorded job before retrying",
                ),
                job_id,
            });
        }
        Ok(recorded)
    }

    /// Decide whether an unbound submission can bind to `default`.
    ///
    /// Recipes that pin a custom guest kernel (`PinnedFromScratch`) or derive
    /// from a base release carrying a custom kernel incompatible with `default`
    /// (for example `seed` under an E0 cluster default) stay unbound so their
    /// custom kernel is neither rejected nor silently dropped.
    async fn resolve_default_environment_for_submission(
        &self,
        default: EnvironmentReference,
        recipe: &build_proto::Recipe,
        base_release_id: Option<uuid::Uuid>,
    ) -> Result<Option<EnvironmentReference>, ControllerError> {
        let Some(compiled_default) = compiled_environment_by_reference(default) else {
            // Non-compiled references keep the cluster default so the builder
            // validates them rather than silently falling back to unbound.
            return Ok(Some(default));
        };
        if compiled_default.definition().allows_pinned_guest_kernel() {
            return Ok(Some(default));
        }
        if recipe_pins_guest_kernel(recipe) {
            return Ok(None);
        }
        let Some(release_id) = base_release_id else {
            return Ok(Some(default));
        };
        let subject = pplx_space_template_release_store::release_subject(&self.pool, release_id)
            .await
            .map_err(|error| {
                db_contention_error("failed to load base template execution metadata", &error)
            })?;
        let Some(metadata_value) = subject.and_then(|row| row.execution_metadata) else {
            return Ok(Some(default));
        };
        let Ok(base_execution) =
            serde_json::from_value::<pplx_space_execution_spec::ExecutionMetadata>(metadata_value)
        else {
            return Ok(Some(default));
        };
        if compiled_default
            .cold_boot_execution(&base_execution)
            .is_err()
        {
            return Ok(None);
        }
        Ok(Some(default))
    }

    /// Everything a submission does before it is sent: the ownership check,
    /// default environment resolution against the recipe/base, and the grants
    /// dispatch needs. A failure here sent nothing.
    async fn authorize_submission(
        &self,
        submission: &mut TemplateBuildSubmission,
        policy_default: Option<EnvironmentReference>,
    ) -> Result<(Option<BuildBaseGrantId>, PublicationGrant), ControllerError> {
        let org_id = submission.org_id;
        let template_name = submission.target.template_name();
        if !self
            .build_jobs
            .template_owner_matches(&template_name, org_id)
            .await
            .map_err(|error| {
                ControllerError::internal(format!("failed to check template ownership: {error}"))
            })?
        {
            return Err(ControllerError::conflict(
                "template belongs to another organization",
            ));
        }
        let authorized_base = submission.authorize_base(&self.pool).await?;
        if submission.environment.is_none()
            && let Some(default) = policy_default
        {
            submission.environment = self
                .resolve_default_environment_for_submission(
                    default,
                    &submission.recipe,
                    authorized_base.as_ref().map(|(_, release_id)| *release_id),
                )
                .await?;
        }
        // The grant must land before dispatch: the builder pulls the base as
        // soon as it accepts the job, and ClusterApi only lets a builder node
        // resolve an org-specific base that a fresh grant names. The response
        // then pins this submission's grant to the accepting builder.
        let base_grant = match authorized_base {
            Some((base, _)) => Some(
                self.build_jobs
                    .record_base_grant(org_id, &template_name, &base)
                    .await
                    .map_err(|error| {
                        db_contention_error("failed to record build base grant", &error)
                    })?,
            ),
            None => None,
        };
        // Build-manager publishes the output, which ClusterApi accepts only
        // under this submission's grant: for a system build, the system
        // grant; for an organization's build, a grant naming the target and
        // the organization authorized above. It lands before dispatch for the
        // same reason as the base grant.
        let publication_grant = match &submission.target {
            TemplateBuildTarget::System(_) => PublicationGrant::System(
                self.build_jobs
                    .record_system_publication_grant(&template_name)
                    .await
                    .map_err(|error| {
                        build_jobs_store_error("failed to record system publication grant", error)
                    })?,
            ),
            TemplateBuildTarget::Organization(_) => PublicationGrant::Tenant(
                self.build_jobs
                    .record_tenant_publication_grant(org_id, &template_name)
                    .await
                    .map_err(|error| {
                        build_jobs_store_error("failed to record tenant publication grant", error)
                    })?,
            ),
        };
        Ok((base_grant, publication_grant))
    }

    async fn record_template_build_response(
        &self,
        org_id: OrgId,
        template_name: TemplateName,
        client_build_id: Option<&str>,
        response: BuildTemplateResponse,
        base_grant: Option<BuildBaseGrantId>,
        publication_grant: Option<PublicationGrant>,
    ) -> Result<StartBuildResponse, ControllerError> {
        let grants = BuilderPinnedGrants {
            base: base_grant,
            tenant_publication: publication_grant.and_then(PublicationGrant::tenant),
        };
        let result = self
            .persist_template_build_response(
                org_id,
                template_name,
                client_build_id,
                response,
                grants,
            )
            .await;
        // Job persistence and grant pinning share a transaction, but the
        // pre-dispatch grant was committed earlier and needs separate cleanup.
        if result.is_err()
            && let Some(grant) = publication_grant
            && let Err(error) = self.revoke_publication_grant(grant).await
        {
            tracing::warn!(
                %error,
                ?grant,
                "failed to revoke publication after build acceptance failed; grant remains until expiry"
            );
        }
        result
    }

    async fn revoke_publication_grant(
        &self,
        grant: PublicationGrant,
    ) -> Result<(), TemplateBuildJobsStoreError> {
        match grant {
            PublicationGrant::System(grant) => {
                self.build_jobs.revoke_system_publication_grant(grant).await
            }
            PublicationGrant::Tenant(grant) => {
                self.build_jobs.revoke_tenant_publication_grant(grant).await
            }
        }
    }

    async fn persist_template_build_response(
        &self,
        org_id: OrgId,
        template_name: TemplateName,
        client_build_id: Option<&str>,
        response: BuildTemplateResponse,
        grants: BuilderPinnedGrants,
    ) -> Result<StartBuildResponse, ControllerError> {
        let job_id = response.job_id.parse::<BuildRunId>().map_err(|error| {
            ControllerError::internal(format!("builder returned an invalid build job ID: {error}"))
        })?;
        let builder_node_id = if response.builder_node_id.is_empty() {
            if grants.tenant_publication.is_none() {
                crate::metrics::build_routing_fallback_missing_identity();
                tracing::warn!(
                    %job_id,
                    %template_name,
                    "builder response omitted node identity; using unpinned status routing"
                );
            }
            None
        } else {
            Some(
                response
                    .builder_node_id
                    .parse::<NodeId>()
                    .map_err(|error| {
                        ControllerError::internal(format!(
                            "builder returned an invalid node ID: {error}"
                        ))
                    })?,
            )
        };
        self.build_jobs
            .record_accepted_build(
                org_id,
                &template_name,
                client_build_id,
                job_id,
                builder_node_id,
                grants,
            )
            .await
            // Not classified, deliberately: build-manager has already
            // accepted the job by this point. The request carries no client
            // build ID and build-manager creates a distinct job per
            // submission, so a retry starts a second build and may overwrite
            // this mapping. A 500 after irreversible work is correct — see
            // `db_contention_error`'s exception.
            .map_err(|error| {
                ControllerError::internal(format!("failed to record template build job: {error}"))
            })?;

        Ok(StartBuildResponse {
            environment: response.environment,
            job_id: job_id.to_string(),
        })
    }

    async fn start_template_build_request(
        &self,
        request: StartBuildRequest,
    ) -> Result<BuildTemplateResponse, TemplateBuildAttemptError> {
        start_template_build_with_retry(request, |request| async move {
            let mut client = self
                .substrate
                .builder_client()
                .await
                .map_err(TemplateBuildAttemptError::Route)?;
            // The client's interceptor reads this token on every call, and one
            // it cannot read fails the call with a bare UNAVAILABLE that reads
            // like the wire's. Reading it here first makes that failure one
            // that provably sent nothing. A token that goes missing between
            // the two reads still fails as UNAVAILABLE, possibly accepted.
            pplx_space_bearer_token::space_bearer_token(pplx_space_substrate::BUILDER_BEARER_TOKEN)
                .map_err(TemplateBuildAttemptError::Credential)?;
            client
                .build_template(request)
                .await
                .map(tonic::Response::into_inner)
                .map_err(TemplateBuildAttemptError::Rpc)
        })
        .await
    }

    pub async fn get_template_build_status_by_job_id(
        &self,
        job_id: impl Into<String>,
    ) -> Result<GetBuildStatusResponse, ControllerError> {
        let job_id = job_id.into();
        let parsed_job_id = job_id.parse::<BuildRunId>().map_err(|error| {
            ControllerError::bad_request(format!("invalid template build job ID: {error}"))
        })?;
        let builder_node_id = self
            .build_jobs
            .find_builder_node(parsed_job_id)
            .await
            .map_err(|error| build_jobs_store_error("failed to load template build job", error))?;
        let mut client = self.builder_client_for_job(builder_node_id).await?;
        template_build_status_with(&mut client, job_id).await
    }

    pub async fn recent_template_builds(
        &self,
        template_name: &TemplateName,
        limit: u32,
    ) -> Result<Vec<RecordedBuild>, ControllerError> {
        self.build_jobs
            .recent_builds(template_name, limit)
            .await
            .map_err(|error| build_jobs_store_error("failed to list template build jobs", error))
    }

    /// A client for the builder that answers for a job with this recorded
    /// routing: the pinned builder when `builder_node_id` is set, unpinned
    /// discovery otherwise. The client can be cloned for several jobs on the
    /// same builder.
    pub async fn builder_client_for_job(
        &self,
        builder_node_id: Option<NodeId>,
    ) -> Result<BuilderClient, ControllerError> {
        match builder_node_id {
            Some(builder_node_id) => {
                self.substrate
                    .builder_client_for_node(builder_node_id)
                    .await
            }
            // Jobs without routing ownership use unpinned discovery.
            None => self.substrate.builder_client().await,
        }
    }

    pub async fn poll_template_build_status(
        &self,
        job_id: impl Into<String>,
    ) -> Result<GetBuildStatusResponse, TemplateBuildStatusPollError> {
        self.get_template_build_status_by_job_id(job_id)
            .await
            .map_err(
                |error| match template_build_status_transient_reason(&error) {
                    Some(reason) => TemplateBuildStatusPollError::Transient {
                        reason,
                        source: error,
                    },
                    None => TemplateBuildStatusPollError::Failed(error),
                },
            )
    }

    pub async fn upload_template_build_blob<S>(
        &self,
        stream: S,
    ) -> Result<UploadBlobResponse, ControllerError>
    where
        S: tonic::IntoStreamingRequest<Message = UploadBlobChunk>,
    {
        let mut client = self.substrate.builder_client().await?;
        Ok(client.upload_build_blob(stream).await?.into_inner())
    }

    pub async fn list_cluster_pool_configs(
        &self,
    ) -> Result<Vec<ClusterPoolConfigResponse>, ControllerError> {
        self.substrate.list_pool_configs().await
    }

    pub async fn upsert_cluster_pool_config(
        &self,
        request: ClusterPoolConfigRequest,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        self.substrate.upsert_pool_config(request).await
    }

    pub async fn disable_cluster_pool_config(
        &self,
        id: uuid::Uuid,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        self.substrate
            .disable_pool_config(id, PoolConfigDisableScope::CascadeTwins)
            .await
    }

    pub async fn retire_cluster_pool_config(
        &self,
        id: uuid::Uuid,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        self.substrate
            .disable_pool_config(id, PoolConfigDisableScope::SingleConfig)
            .await
    }
}

fn template_build_status_transient_reason(
    error: &ControllerError,
) -> Option<TemplateBuildStatusTransientReason> {
    if error.status() == axum::http::StatusCode::GATEWAY_TIMEOUT {
        return Some(TemplateBuildStatusTransientReason::Rpc);
    }
    // Ahead of the status check as well as the fragment match: a contention
    // 503 matches none of the transport fragments below and would fall through
    // to the `Rpc` catch-all.
    if error.is_lock_contention() {
        return Some(TemplateBuildStatusTransientReason::Contention);
    }
    if error.status() != axum::http::StatusCode::SERVICE_UNAVAILABLE {
        return None;
    }
    let message = error.to_string().to_ascii_lowercase();
    if [
        "transport error",
        "h2 protocol error",
        "broken pipe",
        "connection reset",
        "stream closed",
    ]
    .iter()
    .any(|needle| message.contains(needle))
    {
        Some(TemplateBuildStatusTransientReason::Transport)
    } else {
        Some(TemplateBuildStatusTransientReason::Rpc)
    }
}

fn recipe_pins_guest_kernel(recipe: &build_proto::Recipe) -> bool {
    matches!(
        recipe
            .origin
            .as_ref()
            .and_then(|origin| origin.kind.as_ref()),
        Some(build_proto::recipe::origin::Kind::PinnedFromScratch(_))
    )
}

fn compiled_environment_by_reference(
    reference: EnvironmentReference,
) -> Option<&'static pplx_space_execution_catalog::catalog::CompiledEnvironment> {
    use pplx_space_cpu_arch::Arch::{Aarch64, X86_64};
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    for architecture in [X86_64, Aarch64] {
        let Ok(catalog) = CompiledEnvironment::cached_for_architecture(architecture) else {
            continue;
        };
        if let Some(entry) = catalog
            .iter()
            .find(|entry| entry.definition().reference() == reference)
        {
            return Some(entry);
        }
    }
    None
}

#[cfg(test)]
mod tests;
