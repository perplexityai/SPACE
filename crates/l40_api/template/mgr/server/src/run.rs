//! The template manager service: the node-local daemon that owns the template
//! catalog, the rootfs cache, warm pools, and the durable background jobs that
//! materialize templates onto the node.
//!
//! This module is the whole service. The `space-tmplmgr-svc` binary is a thin
//! `main` that parses flags, initializes telemetry, and calls [`run`], so a
//! deployment that needs private wiring can supply its own `main` against this
//! library without copying any of the service.

use std::path::PathBuf;
use std::time::Duration;

use pplx_space_host_layout::identities::group_names;
use pplx_space_local_health::LocalHealthServer;
use pplx_space_service_lifecycle::DEFAULT_DRAIN_TIMEOUT;
use pplx_space_service_mutex::{AcquireOutcome, ServiceMutex};
use tokio_util::sync::CancellationToken;

use crate::db::DB_PATH;
use crate::proto::template_manager_server::TemplateManagerServer;
use crate::service::TemplateManagerService;

/// The service name the template manager reports to telemetry and names its
/// health and rate-limit surfaces with.
pub const SERVICE_NAME: &str = "space-template-manager";
const SOCKET_GROUP: &str = group_names::SPACE_TMPLCLIENTS;
const BACKGROUND_WORKER_DRAIN_TIMEOUT: Duration = Duration::from_secs(20);
// Hard-coded so two instances on the same host cannot be configured to use
// different mutex files and both acquire concurrently.
const SERVICE_MUTEX_PATH: &str = "/space/run/template-manager/service.mutex";

/// Everything [`run`] needs from the process that hosts it: the binary's
/// flags, already parsed. Environment-driven tuning (cache budget, prefetch
/// tags, node endpoints) stays with the code that reads it.
#[derive(Debug, Clone)]
pub struct TemplateMgrRunConfig {
    /// Production template-manager Unix socket, bound only after the service
    /// mutex is acquired.
    pub socket_path: PathBuf,
    /// Instance-local health Unix socket, bound from startup so readiness can
    /// pass while this instance is still passive.
    pub health_socket_path: Option<PathBuf>,
    /// How long the passive instance waits for the predecessor to release the
    /// service mutex before exiting non-zero.
    pub service_mutex_timeout: Duration,
}

/// Why [`run`] returned without a clean shutdown. Every variant is a startup
/// failure: once the production socket is bound the service only logs, so
/// there is no type-erased I/O variant here.
#[derive(Debug, thiserror::Error)]
pub enum RunTemplateMgrError {
    #[error("invalid template hash configuration: {0}")]
    TemplateHash(#[source] crate::TemplateHashConfigError),
    #[error("invalid template rootfs backing policy: {0}")]
    RootfsBacking(#[source] crate::RootfsBackingConfigError),
    #[error("template cache cannot honor the rootfs backing policy: {0}")]
    RootfsBackingFilesystem(#[source] std::io::Error),
    #[error("failed to start the template-manager health server: {0}")]
    HealthSocket(#[source] pplx_space_local_health::LocalHealthServerError),
    #[error("failed to acquire the template-manager service mutex: {0}")]
    ServiceMutex(#[source] pplx_space_service_mutex::AcquireError),
    #[error("failed to migrate the template-manager SQLite database: {0}")]
    Migrate(#[source] pplx_space_template_mgr_store::database::SqliteError),
    #[error("failed to open the template-manager SQLite database: {0}")]
    OpenDatabase(#[source] pplx_space_template_mgr_store::database::SqliteError),
    #[error("failed to initialize template-manager service state: {0}")]
    InitializeService(#[source] crate::db::Error),
    #[error("failed to bind the template-manager socket: {0}")]
    BindSocket(#[source] pplx_space_unix_socket_bind::BindUnixSocketError),
}

struct ServiceRuntime {
    // Fields drop in declaration order: stop runtime-owned work before a
    // successor can acquire ownership, including on errors and unwinding.
    runtime: tokio::runtime::Runtime,
    service_mutex: Option<ServiceMutex>,
}

/// Optional integrations a private `main` installs at startup. Each is off by
/// default, so [`run`] — which uses [`TemplateMgrExtensions::default`] —
/// behaves exactly as a process with none installed.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct TemplateMgrExtensions {
    feature_flags: Option<pplx_space_feature_flags::FeatureFlagClient>,
}

impl TemplateMgrExtensions {
    /// Use `feature_flags` instead of constructing the default client from the
    /// environment via [`pplx_space_feature_flags::FeatureFlagClient::from_env`].
    pub fn with_feature_flags(
        mut self,
        feature_flags: pplx_space_feature_flags::FeatureFlagClient,
    ) -> Self {
        self.feature_flags = Some(feature_flags);
        self
    }
}

impl std::fmt::Debug for TemplateMgrExtensions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TemplateMgrExtensions")
            .field("feature_flags", &self.feature_flags.is_some())
            .finish()
    }
}

/// Run from a synchronous host until `shutdown_token` fires or startup fails.
/// Telemetry must already be initialized by the caller. Flushes telemetry before
/// destroying the runtime, then releases service ownership, so detached recovery
/// work cannot outlive ownership on return or unwind.
pub fn run(
    config: TemplateMgrRunConfig,
    shutdown_token: CancellationToken,
    runtime: tokio::runtime::Runtime,
    telemetry: pplx_space_service_host::TelemetryGuard,
) -> Result<(), RunTemplateMgrError> {
    run_with(
        config,
        TemplateMgrExtensions::default(),
        shutdown_token,
        runtime,
        telemetry,
    )
}

/// [`run`] with optional integrations installed.
pub fn run_with(
    config: TemplateMgrRunConfig,
    extensions: TemplateMgrExtensions,
    shutdown_token: CancellationToken,
    runtime: tokio::runtime::Runtime,
    telemetry: pplx_space_service_host::TelemetryGuard,
) -> Result<(), RunTemplateMgrError> {
    let mut service = ServiceRuntime {
        runtime,
        service_mutex: None,
    };
    service.runtime.block_on(async {
        let result = run_service(
            config,
            extensions.feature_flags,
            shutdown_token,
            &mut service.service_mutex,
        )
        .await;
        pplx_space_service_host::shutdown_telemetry(telemetry).await;
        result
    })
}

async fn run_service(
    config: TemplateMgrRunConfig,
    feature_flags: Option<pplx_space_feature_flags::FeatureFlagClient>,
    shutdown_token: CancellationToken,
    service_mutex: &mut Option<ServiceMutex>,
) -> Result<(), RunTemplateMgrError> {
    let health_server = LocalHealthServer::spawn_optional(
        config.health_socket_path.as_deref(),
        pplx_space_unix_socket_bind::UnixSocketOptions::new(0o660),
        SERVICE_NAME,
        shutdown_token.clone(),
    )
    .map_err(RunTemplateMgrError::HealthSocket)?;
    let health_socket = config
        .health_socket_path
        .as_ref()
        .map_or_else(|| "disabled".to_string(), |path| path.display().to_string());

    tracing::info!(
        health_socket = %health_socket,
        service_mutex = SERVICE_MUTEX_PATH,
        "space-tmplmgr passive; waiting for service mutex"
    );

    let acquired_mutex = match ServiceMutex::acquire_with_timeout(
        SERVICE_MUTEX_PATH,
        &shutdown_token,
        config.service_mutex_timeout,
    )
    .await
    .map_err(RunTemplateMgrError::ServiceMutex)?
    {
        AcquireOutcome::Acquired(mutex) => mutex,
        AcquireOutcome::PassiveExit => {
            tracing::warn!("terminated while passive; exiting cleanly");
            health_server.join().await;
            return Ok(());
        }
    };

    let acquired_mutex = service_mutex.insert(acquired_mutex);
    tracing::info!(
        service_mutex = %acquired_mutex.path().display(),
        "acquired service mutex; transitioning to active"
    );
    health_server.mark_starting();

    let production_hash_algorithm = crate::content_hash::production_algorithm_from_environment(
        &pplx_space_env_vars::ProcessEnvironment,
    )
    .map_err(RunTemplateMgrError::TemplateHash)?;
    let backing_policy = crate::rootfs_backing::RootfsBackingPolicy::from_env()
        .map_err(RunTemplateMgrError::RootfsBacking)?;
    if backing_policy == crate::rootfs_backing::RootfsBackingPolicy::NoCow {
        let root = std::path::Path::new(pplx_space_host_layout::paths::TEMPLATE_DIR);
        tokio::fs::create_dir_all(root)
            .await
            .map_err(RunTemplateMgrError::RootfsBackingFilesystem)?;
        backing_policy
            .validate_cache(root)
            .map_err(RunTemplateMgrError::RootfsBackingFilesystem)?;
    }

    pplx_space_template_mgr_store::database::migrate(std::path::Path::new(DB_PATH))
        .await
        .map_err(RunTemplateMgrError::Migrate)?;

    let conn = crate::db::open().map_err(RunTemplateMgrError::OpenDatabase)?;

    tracing::info!(%backing_policy,
        "template rootfs backing policy applies to new materializations only; existing cache entries remain unchanged");
    tracing::info!(%production_hash_algorithm, "template rootfs algorithm for new registrations");
    let service = TemplateManagerService::new(conn)
        .map_err(RunTemplateMgrError::InitializeService)?
        .with_rootfs_backing_policy(backing_policy)
        .with_production_hash_algorithm(production_hash_algorithm)
        .with_feature_flags(
            feature_flags.unwrap_or_else(pplx_space_feature_flags::FeatureFlagClient::from_env),
        );

    // Before any background job resumes and before the socket binds, so
    // nothing in this process can own a staging dir yet. Build-manager's
    // staging dirs outlive restarts; the cleanup reaps only stale ones.
    {
        let service = service.clone();
        if let Err(error) =
            tokio::task::spawn_blocking(move || service.clean_transient_dirs_before_serving()).await
        {
            tracing::warn!(%error, "pre-serving transient dir cleanup panicked");
        }
    }
    // Re-arm any durable background jobs that were in flight (i.e.
    // `status='running'`) when the previous tmplmgr exited. Without
    // this, a tmplmgr restart mid-job would leave the row stuck in
    // `running` forever (the worker won't pick up its own previous
    // run; only `recover_and_log` flips them back to `pending` for a
    // new attempt).
    let background_worker = service.background_worker();
    background_worker.recover_and_log("template-mgr.background_worker");

    let listener = pplx_space_unix_socket_bind::bind_unix_socket(
        &config.socket_path,
        pplx_space_unix_socket_bind::UnixSocketOptions::new(0o770).with_group(
            pplx_space_unix_socket_bind::SocketGroup::Required(SOCKET_GROUP),
        ),
    )
    .map_err(RunTemplateMgrError::BindSocket)?;

    tracing::info!(
        socket_path = %config.socket_path.display(),
        "space-tmplmgr active; listening on production socket"
    );

    health_server.activate(config.socket_path.clone());

    // Background recovery work (prefetch loop, dirty-outbox syncer, startup
    // base-snapshot reconcile) starts only after the instance is active.
    // The eviction loop is wired to the daemon's shutdown token so it
    // exits cooperatively on SIGTERM; the prefetch loop and outbox
    // syncers don't yet accept a token and are dropped at process exit.
    service.spawn_startup_recovery(shutdown_token.clone());

    // The production server stops on its own token, which the drain below
    // cancels; its listener closes then, so connects are refused rather than
    // queued until the drain ends.
    let production_shutdown_token = CancellationToken::new();

    let (health_reporter, health_service) = pplx_space_grpc_server::grpc_health_service();
    advertise_capabilities(&health_reporter).await;
    let server_handle = tokio::spawn(
        pplx_space_grpc_server::grpc_server_builder()
            .timeout(crate::GRPC_REQUEST_TIMEOUT)
            .layer(
                pplx_space_grpc_rate_limiter::conservative_uds_grpc_rate_limiter_layer(
                    SERVICE_NAME,
                ),
            )
            .layer(pplx_space_grpc_server::grpc_trace_layer())
            .add_service(health_service)
            .add_service(TemplateManagerServer::new(service))
            .serve_with_incoming_shutdown(
                pplx_space_grpc_server::unix_incoming_until_shutdown(
                    listener,
                    production_shutdown_token.clone(),
                ),
                std::future::pending(),
            ),
    );

    shutdown_token.cancelled().await;

    production_shutdown_token.cancel();
    // Jobs do not need the serving RPC surface to finish. Keep their durable
    // completion writes inside the drain before joining the server.
    let worker_drain = background_worker.shutdown(BACKGROUND_WORKER_DRAIN_TIMEOUT);
    let finish_drain = async {
        let server_result = server_handle.await;
        health_server.join().await;
        if let Err(error) = server_result {
            tracing::warn!(%error, "template-manager gRPC server task ended unexpectedly");
        }
    };

    if !drain_service(worker_drain, finish_drain, DEFAULT_DRAIN_TIMEOUT).await {
        service_mutex
            .take()
            .expect("active template-manager holds service ownership")
            .hard_exit(1, "template-manager drain did not prove quiescence");
    }

    Ok(())
}

async fn drain_service(
    worker_drain: impl Future<Output = bool>,
    finish_drain: impl Future<Output = ()>,
    timeout: Duration,
) -> bool {
    let drain = async {
        if !worker_drain.await {
            tracing::error!("background worker drain did not prove executor quiescence");
            return false;
        }
        finish_drain.await;
        true
    };
    match tokio::time::timeout(timeout, drain).await {
        Ok(quiescent) => quiescent,
        Err(_) => {
            tracing::error!(
                drain_timeout_secs = timeout.as_secs(),
                "drain budget exhausted; exiting while retaining service ownership"
            );
            false
        }
    }
}

/// Advertise what this Template Manager can store, for node-controller to
/// check before handing it a template policy that needs it.
pub(crate) async fn advertise_capabilities(reporter: &tonic_health::server::HealthReporter) {
    reporter
        .set_service_status(
            pplx_space_template_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
            if crate::service::STORES_EGRESS_FORWARD_RULES {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            },
        )
        .await;
}

#[cfg(test)]
mod tests;
