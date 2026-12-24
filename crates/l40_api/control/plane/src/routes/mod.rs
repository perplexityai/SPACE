// For routes outside the native operation manifest, declare the method and
// path once for both Axum and the rate-limit editor. Each group keeps its
// own authentication layers and fallbacks.
macro_rules! catalog_routes {
    ($router:ident, $operations:ident; $($path:literal => $($method:ident($handler:path)),+;)+) => {
        pub(super) const $operations: &[(&str, &str)] = &[
            $($( (stringify!($method), $path), )+)+
        ];

        fn $router() -> Router<AppState> {
            Router::new()
                $(.route($path, axum::routing::MethodRouter::new()
                    $(.on(axum::routing::MethodFilter::$method, $handler))+))+
        }
    };
}

pub use pplx_space_accounts_auth::authz;
pub mod e2b;
mod ecw_credential_epoch;
pub mod hidden_operations;
pub mod metrics;
pub mod mirror;
pub mod public;
pub mod public_docs;
pub mod rate_limit;
pub mod session_auth;

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    middleware,
    response::IntoResponse,
};
use pplx_space_http_server::{HttpServerMakeSpan, HttpSpanMetadata, http_trace_layer};
use pplx_space_postgres_pool::Db;
use std::borrow::Cow;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower_http::cors::CorsLayer;

pub fn validate_public_cursor_secret() -> Result<(), String> {
    public::validate_public_cursor_secret().map_err(|error| error.to_string())
}

#[derive(Clone)]
pub struct AppState {
    /// General-purpose pool connected as `space_user`, which holds no grants
    /// on the credential-fenced tables.
    pub pool: Db,
    /// Pool pinned to `space_creds`, the login holding grants on the
    /// credential-fenced tables (such as `org_master_keys` and the
    /// `*_encrypted_fields` sidecars). Fenced statements — and any
    /// transaction that mixes them with unfenced ones — must run here
    /// instead of `pool`.
    pub credentials_pool: pplx_space_postgres_pool::CredentialsPool,
    pub sandbox_controller: crate::controllers::sandbox::SandboxController,
    pub template_controller: crate::controllers::template::TemplateController,
    pub client_classification: crate::client_classification::ClientClassification,
    /// Per-client concurrency limiter for control-plane-touching create and
    /// reconnect operations. Guardrail against a single client saturating the
    /// Kubernetes control-plane API. See [`crate::client_concurrency`].
    pub client_concurrency: crate::client_concurrency::ClientConcurrencyLimiter,
    /// Cluster-wide request-rate limits, checked by middleware in front of
    /// every public route before auth. See [`rate_limit`].
    pub request_rate_limiter: rate_limit::ApiRateLimiter,
    /// Where the admin API edits the request-rate limits, if anywhere.
    pub rate_limit_settings: rate_limit::RateLimitSettings,
    /// Per-org and per-user live-sandbox limits for native creates. See
    /// [`crate::native_sandbox_limits`].
    pub native_sandbox_limits: crate::native_sandbox_limits::NativeSandboxLimits,
    /// The deployment's bounds on requested sandbox resources, checked by
    /// native, ECW and admin creates and native updates. See
    /// [`crate::sandbox_resource_limits`].
    pub sandbox_resource_limits: pplx_space_public_api::limits::ResourceLimits,
    /// Flipped to `true` once the sandbox pod reflector has completed its
    /// initial `LIST`. `/readyz` gates the Service endpoint on this so a
    /// fresh replica does not receive traffic with a cold cache.
    pub readiness: crate::controllers::substrate::ReflectorReady,
    pub drain_signal: pplx_space_service_lifecycle::DrainSignal,
    /// The API's task tracker: graceful shutdown waits for request work
    /// spawned on it to finish, after its request is gone.
    pub task_tracker: TaskTracker,
    /// Claimed operations this process executes itself instead of leaving
    /// them to the dispatcher. See [`crate::inline_operations`].
    pub inline_operations: crate::inline_operations::InlineOperations,
    /// Cold creates, wakes, resumes and starts offered to
    /// [`Self::inline_operations`].
    pub inline_lifecycle: crate::inline_operations::InlineLifecycle,
    /// Bookkeeping for the e2b-compat template build endpoints.
    /// See `routes::e2b::template_build` for the persisted keys.
    pub template_build_state: std::sync::Arc<crate::routes::e2b::TemplateBuildState>,
    pub federated_identity: crate::federated_identity::FederatedIdentityConfig,
    /// External console identity; `None` keeps password sessions. See
    /// [`crate::external_console`] and [`Self::session_user`].
    pub external_console: Option<crate::external_console::ExternalConsole>,
    /// With no store configured the native volume routes are not mounted.
    pub volume_store: Option<std::sync::Arc<dyn public::volumes::VolumeStore>>,
    /// With no admission configured the native route that mounts a volume
    /// answers as an unknown route.
    pub volume_mounts:
        Option<crate::public_volume_mount_operations::admission::VolumeMountAdmission>,
    pub data_plane_base_url: String,
    /// Relays a new command's event stream from `POST .../commands` when the
    /// caller accepts `text/event-stream`; `None` keeps the JSON-only answer.
    pub command_stream: Option<crate::command_stream::CommandStreamProxy>,
    pub feature_flags: pplx_space_feature_flags::FeatureFlagClient,
    /// Orgs the environment enables for hidden native operations; see
    /// [`hidden_operations`].
    pub native_hidden_operations: hidden_operations::HiddenOperationsGate,
    pub ecw_credential_keyring: std::sync::Arc<pplx_space_ecw_credential::EcwCredentialKeyring>,
    /// Campaign kinds the admin API starts runtime upgrade campaigns for:
    /// those a cluster-controller driver moves.
    pub runtime_upgrade_driven_kinds:
        &'static [pplx_space_runtime_upgrade_campaign_store::CampaignKind],
    /// Whether `:drain` may start a v2 drain (`SPACE_DRAIN_V2_ENABLED`, read
    /// once at startup).
    pub drain_v2_enabled: bool,
    /// How many nodes v2 drains may evacuate at once, which `:drain` counts
    /// when it starts one (`SPACE_DRAIN_V2_MAX_EVACUATING_NODES`, read once
    /// at startup).
    pub drain_v2_max_evacuating: usize,
    /// The node call the admin API makes of a v2 node: the `PreviewDrainNode`
    /// call `GET /nodes/{node_id}/drain-v2-preview` and `:drain`'s up-front
    /// stopped-sandbox check make.
    pub v2_drain_probe: std::sync::Arc<dyn crate::drain_probe::V2DrainProbe>,
    /// Whether `:drop-memory` and `PUT .../memory` (`action: retire`) are enabled.
    /// Read from the same switch the cluster controller's executor
    /// reads; see [`crate::controllers::sandbox::memory_drop`].
    pub memory_drop_enabled: bool,
    /// Endpoint policy for checkpoint memory-drop coverage checks (read once at startup).
    pub memory_drop_endpoint_policy:
        pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy,
    /// Whether worker cold-boot restore from a `disk`-pinned `suspended` sandbox is supported.
    pub disk_pinned_restore_supported: bool,
    /// Which workers `POST /firewall-rollouts` and its rollback target
    /// (`SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED`, read once at startup).
    pub firewall_enrollment: pplx_space_firewall_rules_model::Enrollment,
}

#[derive(Debug, thiserror::Error)]
pub enum AppStateError {
    #[error(transparent)]
    EgressProfiles(#[from] crate::egress_profiles::EgressProfilesConfigError),
    #[error("federated identity configuration failed: {0}")]
    FederatedIdentity(#[from] crate::federated_identity::FederatedIdentityPolicyError),
    #[error("sandbox controller initialization failed: {0}")]
    SandboxController(#[from] crate::controllers::substrate::SubstrateError),
    #[error("route-token authority initialization failed: {0}")]
    RouteTokenAuthority(#[from] pplx_space_api_route::ed25519::SpaceApiRouteEd25519Error),
    #[error("ECW credential keyring initialization failed: {0}")]
    EcwCredentialKeyring(#[from] pplx_space_ecw_credential::EcwCredentialError),
    #[error("client classification configuration failed: {0}")]
    ClientClassification(#[from] crate::client_classification::ClientClassificationError),
    #[error(transparent)]
    NativeSandboxLimits(#[from] crate::native_sandbox_limits::NativeSandboxLimitsConfigError),
    #[error(transparent)]
    SandboxResourceLimits(#[from] crate::sandbox_resource_limits::SandboxResourceLimitsConfigError),
    #[error(transparent)]
    CommandStream(#[from] crate::command_stream::CommandStreamConfigError),
    #[error(transparent)]
    NativeHiddenOperations(#[from] hidden_operations::HiddenOperationsConfigError),
    #[error("{0}")]
    DrainV2MaxEvacuatingNodes(String),
    #[error("request rate limit configuration failed: {0}")]
    RequestRateLimit(String),
}

/// A failed [`AppState::session_user`] lookup, for this crate's database
/// error classification. It displays as the [`AuthLookupError`] it wraps.
///
/// [`AuthLookupError`]: crate::auth::AuthLookupError
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct AuthLookupFailure(#[from] pub crate::auth::AuthLookupError);

/// Classified by the [`AuthLookupError`]'s own methods.
///
/// [`AuthLookupError`]: crate::auth::AuthLookupError
impl crate::controllers::DbErrorLike for AuthLookupFailure {
    fn is_lock_contention(&self) -> bool {
        self.0.is_lock_contention()
    }

    fn is_lock_not_available(&self) -> bool {
        self.0.is_lock_not_available()
    }
}

impl AppState {
    /// Whether any password session can authenticate a request without the
    /// console request header: always in password mode, and in external
    /// console mode only when some account is listed for password sessions.
    pub fn password_sessions_possible(&self) -> bool {
        self.external_console
            .as_ref()
            .is_none_or(|external_console| {
                !external_console
                    .settings()
                    .password_session_emails()
                    .is_empty()
            })
    }

    /// Whether `email` may log in with a password and use its password
    /// sessions on requests without the console request header: any account
    /// in password mode, and only listed accounts in external console mode.
    pub fn password_session_allowed(&self, email: &str) -> bool {
        self.external_console
            .as_ref()
            .is_none_or(|external_console| {
                external_console.settings().allows_password_session(email)
            })
    }

    /// The user and organization of a live password session, or `None` when
    /// the session is unknown, expired, or belongs to an account no longer
    /// allowed password sessions. The list is checked here, on every request,
    /// so removing an account from it ends that account's sessions.
    pub async fn session_user(
        &self,
        raw_token: &str,
    ) -> Result<Option<(crate::models::User, crate::models::Organization)>, AuthLookupFailure> {
        let Some((user, organization)) =
            crate::auth::get_session_user(&self.pool, raw_token).await?
        else {
            return Ok(None);
        };
        if self.external_console.is_none() {
            return Ok(Some((user, organization)));
        }
        if self.password_session_allowed(&user.email) {
            crate::metrics::auth::external_console_password_session("session_accepted");
            Ok(Some((user, organization)))
        } else {
            crate::metrics::auth::external_console_password_session("session_refused");
            Ok(None)
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn from_shared_credentials_pool(
        credentials_pool: pplx_space_postgres_pool::CredentialsPool,
    ) -> Result<Self, AppStateError> {
        let route_ed25519_authority =
            pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority::load_from_env()?
                .map(std::sync::Arc::new);
        let db = credentials_pool.db();
        Self::from_pools_with_lifecycle(
            db,
            credentials_pool,
            pplx_space_service_lifecycle::DrainSignal::new(),
            CancellationToken::new(),
            TaskTracker::new(),
            route_ed25519_authority,
            None,
        )
        .await
    }

    pub async fn from_pools_with_lifecycle(
        pool: impl Into<Db>,
        credentials_pool: pplx_space_postgres_pool::CredentialsPool,
        drain_signal: pplx_space_service_lifecycle::DrainSignal,
        shutdown_token: CancellationToken,
        task_tracker: TaskTracker,
        route_ed25519_authority: Option<
            std::sync::Arc<pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority>,
        >,
        tls_interception_exemptions: Option<
            crate::tls_interception_exemptions::TlsInterceptionExemptions,
        >,
    ) -> Result<Self, AppStateError> {
        Self::from_pools_with_lifecycle_and_feature_flags(
            pool,
            credentials_pool,
            drain_signal,
            shutdown_token,
            task_tracker,
            route_ed25519_authority,
            tls_interception_exemptions,
            None,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal startup constructor mirrors from_pools_with_lifecycle with an optional feature_flags override instead of introducing a one-off parameter struct"
    )]
    pub async fn from_pools_with_lifecycle_and_feature_flags(
        pool: impl Into<Db>,
        credentials_pool: pplx_space_postgres_pool::CredentialsPool,
        drain_signal: pplx_space_service_lifecycle::DrainSignal,
        shutdown_token: CancellationToken,
        task_tracker: TaskTracker,
        route_ed25519_authority: Option<
            std::sync::Arc<pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority>,
        >,
        tls_interception_exemptions: Option<
            crate::tls_interception_exemptions::TlsInterceptionExemptions,
        >,
        feature_flags: Option<pplx_space_feature_flags::FeatureFlagClient>,
    ) -> Result<Self, AppStateError> {
        let route_signing = route_ed25519_authority.is_some();
        let federated_identity = crate::federated_identity::FederatedIdentityConfig::from_env(
            cfg!(feature = "federated-identity"),
        )?;
        let egress_profiles = crate::egress_profiles::from_env()?;
        let feature_flags =
            feature_flags.unwrap_or_else(pplx_space_feature_flags::FeatureFlagClient::from_env);
        let native_hidden_operations = hidden_operations::HiddenOperationsGate::from_env()?;
        let client_classification = crate::client_classification::ClientClassification::from_env()?;
        let native_sandbox_limits = crate::native_sandbox_limits::NativeSandboxLimits::from_env()?;
        let sandbox_resource_limits = crate::sandbox_resource_limits::from_env()?;
        // Every holder of the app pool, the substrate first, gets this `Db`,
        // which wraps that same pool.
        let pool: Db = pool.into();
        // Cloned into the substrate, which consumes both, so the limiter
        // heartbeats below can still be spawned from the originals.
        let substrate = crate::controllers::substrate::Substrate::from_env_with_lifecycle(
            &pool,
            shutdown_token.clone(),
            task_tracker.clone(),
        )
        .await?
        .with_memory_drop(crate::controllers::sandbox::memory_drop::MemoryDrop::restore_from_env());
        let readiness = substrate.readiness();
        let cluster_admission = crate::cluster_admission::ClusterSandboxAdmission::new(
            substrate.clone(),
            feature_flags.clone(),
        );
        task_tracker.spawn(cluster_admission.liveness_heartbeat(shutdown_token.child_token()));
        let sandbox_controller =
            crate::controllers::sandbox::SandboxController::with_cluster_admission(
                substrate.clone(),
                cluster_admission,
            )
            .with_route_ed25519_authority(route_ed25519_authority)
            .with_federated_grant_audience(federated_identity.policy.grant_audience.clone())
            .with_egress_profiles(egress_profiles)
            .with_fork_egress_profile_additions(
                crate::egress_profiles::fork_additions_enabled_from_env(),
            )
            .with_tls_interception_exemptions(tls_interception_exemptions);
        let template_controller =
            crate::controllers::template::TemplateController::new(substrate.clone(), pool.clone());
        let client_concurrency =
            crate::client_concurrency::ClientConcurrencyLimiter::from_env(feature_flags.clone());
        // Both limiters are built here, above the `--surface` branch in
        // `space-api-svc`, so every space-api deployment reports its own
        // limiter liveness — including the dedicated admin host, which mounts
        // none of the ECW routes that gate on the per-client limiter. More than
        // one deployment emits each heartbeat (the cluster controller runs a
        // second copy of the cluster limiter), so a liveness query has to group
        // by `service`: per-cluster alone, a surviving deployment covers for a
        // dead one's silence.
        task_tracker.spawn(client_concurrency.liveness_heartbeat(shutdown_token.child_token()));

        let template_build_state = crate::routes::e2b::TemplateBuildState::new(pool.clone());
        let data_plane_base_url = crate::public_sessions::data_plane_base_url_from_env();
        let command_stream =
            crate::command_stream::CommandStreamProxy::from_env(shutdown_token.child_token())?;
        // Startup check: without a route-signing authority, nothing runs
        // inline.
        let inline_operations = crate::inline_operations::InlineOperations::new(
            crate::inline_operations::InlineOperationsConfig::from_env(),
            task_tracker.clone(),
            drain_signal.clone(),
            crate::public_operation_driver::OperationExecutionConfig::from_env(),
            route_signing,
        );
        crate::routes::public::sandboxes::log_inline_configuration(&inline_operations);
        task_tracker.spawn(inline_operations.report_slots(shutdown_token.child_token()));
        let inline_lifecycle = crate::public_sandbox_operations::inline::with_native_executors(
            inline_operations.clone(),
            crate::public_sandbox_operations::CreateSandboxOperationExecutor::new(
                pool.clone(),
                sandbox_controller.clone(),
            ),
            crate::public_sandbox_operations::SandboxLifecycleOperationExecutor::new(
                pool.clone(),
                sandbox_controller.clone(),
            ),
            feature_flags.clone(),
        );
        let ecw_credential_keyring =
            std::sync::Arc::new(pplx_space_ecw_credential::EcwCredentialKeyring::load_from_env()?);

        let drain_v2_enabled =
            pplx_space_env_vars::env_flag_var(crate::drain_probe::DRAIN_V2_ENABLED_ENV, false);
        let drain_v2_max_evacuating = crate::drain_probe::drain_v2_max_evacuating_nodes(
            drain_v2_enabled,
            std::env::var(crate::drain_probe::DRAIN_V2_MAX_EVACUATING_NODES_ENV)
                .ok()
                .as_deref(),
        )
        .map_err(AppStateError::DrainV2MaxEvacuatingNodes)?;
        let firewall_enrollment = pplx_space_firewall_rules_model::Enrollment::from_env();
        Ok(Self {
            pool,
            credentials_pool,
            sandbox_controller,
            template_controller,
            client_classification,
            client_concurrency,
            request_rate_limiter: rate_limit::ApiRateLimiter::from_config(
                pplx_space_request_rate_limits::RequestRateLimitConfig::from_env()
                    .map_err(|error| AppStateError::RequestRateLimit(error.to_string()))?,
            )
            .map_err(AppStateError::RequestRateLimit)?,
            rate_limit_settings: rate_limit::RateLimitSettings::from_env()
                .await
                .map_err(AppStateError::RequestRateLimit)?,
            native_sandbox_limits,
            sandbox_resource_limits,
            readiness,
            drain_signal,
            task_tracker,
            inline_operations,
            inline_lifecycle,
            template_build_state,
            federated_identity,
            external_console: None,
            volume_store: None,
            volume_mounts: None,
            data_plane_base_url,
            command_stream,
            feature_flags,
            native_hidden_operations,
            ecw_credential_keyring,
            runtime_upgrade_driven_kinds:
                pplx_space_runtime_upgrade_campaign_store::RUNTIME_UPGRADE_DRIVEN_KINDS,
            drain_v2_enabled,
            drain_v2_max_evacuating,
            v2_drain_probe: std::sync::Arc::new(crate::drain_probe::NodeApiV2DrainProbe),
            memory_drop_enabled: pplx_space_env_vars::env_flag_var(
                crate::controllers::sandbox::memory_drop::MEMORY_DROP_ENABLED_VAR,
                false,
            ),
            memory_drop_endpoint_policy:
                crate::controllers::sandbox::memory_drop::MemoryDrop::endpoint_policy_from_env(),
            disk_pinned_restore_supported: crate::drain_probe::DISK_PINNED_RESTORE_SUPPORTED,
            firewall_enrollment,
        })
    }

    pub fn public_session_store(&self) -> crate::public_sessions::PublicSessionStore {
        crate::public_sessions::PublicSessionStore::with_data_plane_base_url(
            self.pool.clone(),
            self.data_plane_base_url.clone(),
        )
    }
}

// Deliberately pod-local; never probes Postgres, which is shared by every
// replica and would empty the Service during a database outage.
async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    readyz_response(state.readiness.is_ready(), state.drain_signal.is_draining())
}

fn readyz_response(reflector_ready: bool, draining: bool) -> (StatusCode, &'static str) {
    match (draining, reflector_ready) {
        (true, _) => (StatusCode::SERVICE_UNAVAILABLE, "draining"),
        (false, true) => (StatusCode::OK, "ok"),
        (false, false) => (StatusCode::SERVICE_UNAVAILABLE, "pod reflector warming"),
    }
}

pub fn service_router() -> Router<AppState> {
    Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route("/readyz", axum::routing::get(readyz))
}

pub fn internal_router() -> Router<AppState> {
    Router::new().route(
        "/internal/v1/sandboxes/{sandbox_id}/ecw-credential-epoch",
        axum::routing::post(ecw_credential_epoch::advance_sandbox_ecw_credential_epoch),
    )
}

const PUBLIC_API_ROOT: &str = "/v1";
pub const PUBLIC_API_SHARED_ROOT: &str = "/api/v1";
pub const E2B_API_PATH_ROOT: &str = "/e2b/api";

/// Returns the same stable OpenAPI document served at `/openapi-stable.json`.
pub fn stable_openapi_document() -> serde_json::Value {
    public_docs::stable_openapi_value()
}

/// Native public API route tree.
///
/// Public SDK contracts live under `/v1`; E2B compatibility stays on its own
/// adapter routes so it cannot shape the native API.
pub fn public_v1_router(state: AppState) -> Router<AppState> {
    public::v1_router(state)
}

const DOC_ROOTS: [&str; 2] = ["", "/api"];
type DocumentRoute = (
    &'static str,
    fn(&AppState) -> axum::routing::MethodRouter<AppState>,
);
const DOCUMENTS: &[DocumentRoute] = &[
    ("/openapi.json", |_| {
        axum::routing::get(public_docs::openapi_json)
    }),
    ("/openapi-stable.json", |_| {
        axum::routing::get(public_docs::stable_openapi_json)
    }),
    ("/openapi-full.json", |state| {
        public::with_native_auth(
            state.clone(),
            axum::routing::get(public_docs::full_openapi_json),
        )
    }),
    ("/llms.txt", |_| axum::routing::get(public_docs::llms_txt)),
];

pub fn public_api_router(state: AppState) -> Router<AppState> {
    let mut router = Router::new();
    for root in DOC_ROOTS {
        for (path, get) in DOCUMENTS {
            router = router.route(&format!("{root}{path}"), get(&state));
        }
    }
    router
        .nest(PUBLIC_API_ROOT, public_v1_router(state.clone()))
        .nest(PUBLIC_API_SHARED_ROOT, public_v1_router(state))
}

pub fn session_auth_router(state: AppState) -> Router<AppState> {
    session_auth::router(state)
}

pub fn e2b_dedicated_host_router(state: AppState) -> Router<AppState> {
    e2b::dedicated_host_router(state)
}

pub fn e2b_path_router(state: AppState) -> Router<AppState> {
    e2b::path_root_router(state)
}

/// Wrap `routes` in the request-rate limit middleware. It sits outside every
/// layer the routes carry, so a refused request does no auth or handler work.
/// Health, readiness, internal and admin routes stay outside it.
pub fn rate_limited(state: &AppState, routes: Router<AppState>) -> Router<AppState> {
    routes.layer(middleware::from_fn_with_state(
        state.request_rate_limiter.clone(),
        rate_limit::limit_request_rate,
    ))
}

fn public_routes(state: &AppState) -> Router<AppState> {
    public_api_router(state.clone())
        .merge(session_auth_router(state.clone()))
        .merge(e2b_dedicated_host_router(state.clone()))
}

/// Shared hosts also serve ECW under its path prefix.
pub fn shared_host_public_router(state: &AppState) -> Router<AppState> {
    rate_limited(
        state,
        public_routes(state).nest(E2B_API_PATH_ROOT, e2b_path_router(state.clone())),
    )
}

pub fn router(state: AppState) -> Router {
    let public = rate_limited(&state, public_routes(&state));
    service_router()
        .merge(internal_router())
        .merge(public)
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(
            state,
            metrics::record_sandbox_route_metrics,
        ))
        .layer(http_trace_layer(HttpServerMakeSpan::new(
            ApiHttpSpanMetadata,
        )))
        .layer(CorsLayer::permissive())
}

/// space-api customization of the shared SPACE `http.server` trace layer.
///
/// The span construction, response/failure status recording, and traceparent
/// extraction all live in `pplx_space_http_server::http_trace_layer`.
#[derive(Clone)]
pub struct ApiHttpSpanMetadata;

impl HttpSpanMetadata for ApiHttpSpanMetadata {
    /// Returns the `(url.path, http.route)` to record on the `http.server` span.
    fn span_path_and_route<'a>(
        &self,
        method: &axum::http::Method,
        _headers: &HeaderMap,
        raw_path: &'a str,
        matched_route: Option<&'a str>,
    ) -> (Cow<'a, str>, Cow<'a, str>) {
        let route = matched_route.unwrap_or(raw_path);
        let route =
            native_action_route(method, route, raw_path).map_or(Cow::Borrowed(route), Cow::Owned);
        (Cow::Borrowed(raw_path), route)
    }

    /// Records the sandbox a request's path names as the canonical
    /// `sandbox_id`, its bare UUID: native routes spell it `sbx_<uuid>`.
    fn record_extra_fields(
        &self,
        _headers: &HeaderMap,
        raw_path: &str,
        _matched_route: Option<&str>,
        span: &tracing::Span,
    ) {
        if let Some(sandbox_id) = sandbox_path_segment(raw_path) {
            pplx_space_sandbox_grpc::record_sandbox_id(span, sandbox_id);
        }
    }
}

/// The path segment after `/sandboxes/`, without a native `:action` suffix.
fn sandbox_path_segment(raw_path: &str) -> Option<&str> {
    let (_, rest) = raw_path.split_once("/sandboxes/")?;
    let segment = rest.split('/').next()?;
    Some(
        segment
            .split_once(':')
            .map_or(segment, |(sandbox_id, _)| sandbox_id),
    )
}

/// The declared route of a native `:action` request, such as
/// `/v1/sandboxes/{sandbox_id}:stop`.
///
/// Axum cannot match an `:action` suffix inside a path segment, so every
/// action on a resource is mounted at the resource's own path and dispatched
/// on the suffix. Left alone, stop, start, suspend, wake and pause would share
/// one span name and `http.route`. A request whose method or action the
/// manifest does not declare keeps the mounted route, so the set of names
/// stays bounded and never names a route that does not exist. The suffix is
/// read from the segment decoded as the handler's path extractor decodes it,
/// so `sbx_1%3Awake` names the wake route the handler dispatches it to.
fn native_action_route(
    method: &axum::http::Method,
    matched_route: &str,
    raw_path: &str,
) -> Option<String> {
    let segment = raw_path.rsplit_once('/')?.1;
    let segment = percent_encoding::percent_decode_str(segment)
        .decode_utf8()
        .ok()?;
    let (_, action) = segment.rsplit_once(':')?;
    pplx_space_public_api::routes::NATIVE_V1_OPERATIONS
        .iter()
        .find_map(|operation| {
            let prefix = matched_route.strip_suffix(operation.relative_runtime_path())?;
            (prefix.ends_with("/v1")
                && method
                    .as_str()
                    .eq_ignore_ascii_case(operation.method().openapi_name())
                && operation.path() != operation.runtime_path()
                && operation.path().strip_suffix(action)?.ends_with(':'))
            .then(|| format!("{prefix}{}", operation.relative_path()))
        })
}

#[cfg(test)]
impl AppState {
    pub async fn from_pool(pool: sqlx::PgPool) -> Result<Self, AppStateError> {
        Self::from_shared_credentials_pool(pplx_space_postgres_pool::CredentialsPool::shared(pool))
            .await
    }
}

#[cfg(test)]
mod tests;
