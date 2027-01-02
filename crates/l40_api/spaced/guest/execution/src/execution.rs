//! Process and filesystem state shared by the guest daemon adapters.
use super::*;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{WriteRequest, WriteResponse};

pub(crate) const DEFAULT_NATIVE_UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Shared admission check for process, filesystem and environment operations.
pub(crate) fn require_running(shutdown: &CancellationToken) -> Result<(), Status> {
    if shutdown.is_cancelled() {
        return Err(crate::refused(Status::unavailable("guest shutting down")));
    }
    Ok(())
}

/// Lifetime of bounded output after exit. Neither option extends the lifetime
/// of the process environment, idempotency key or exit record.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OutputRetention {
    #[default]
    StartReplay,
    ExitRecord,
}

/// Configuration for process execution and the filesystem backend.
///
/// # Defaults
///
/// Linux defaults to restricted identity workers. Callers must supply
/// [`Self::worker_executable`] and a root launcher with effective CAP_SETUID and
/// CAP_SETGID; otherwise construction returns
/// [`CreateExecutionServiceError::MissingWorkerExecutable`] or
/// [`CreateExecutionServiceError::RestrictedRequiresPrivilege`], respectively.
/// Other platforms default to Direct filesystem execution with the guest policy.
#[derive(Clone, Debug)]
pub struct ExecutionServiceConfig {
    /// The only allowed account when confinement is configured.
    pub default_operation_user: GuestUserName,
    /// Image WORKDIR for commands without an explicit cwd; None uses the account home.
    pub default_working_dir: Option<std::path::PathBuf>,
    pub filesystem_execution: FilesystemExecutionMode,
    pub identity_policy: IdentityPolicy,
    /// Fixed and host-managed profiles require restricted identity workers.
    #[cfg(target_os = "linux")]
    pub confinement: crate::ConfinementMode,
    /// Required on Linux when using identity workers. Never inferred from the host.
    pub worker_executable: Option<crate::WorkerExecutable>,
    /// Grace for supervised filesystem work after request cancellation. Service
    /// cancellation can terminate identity workers immediately, without this grace.
    pub cancellation_grace: Duration,
    /// Maximum wait for each native upload message, including the initial `Open`.
    /// Defaults to 30 seconds. Applies only to native `write_file`; the gRPC
    /// stream retains its existing transport behavior. Does not bound cleanup,
    /// execution backpressure or the total upload duration. Zero gives pending
    /// input no grace period; it does not disable the timeout.
    pub native_upload_idle_timeout: Duration,
    /// Guest memory used to size retained process output; None uses the fallback budget.
    pub guest_memory_bytes: Option<u64>,
    /// Applies to every launch in this service, subject to the same byte limits.
    pub output_retention: OutputRetention,
}

impl Default for ExecutionServiceConfig {
    fn default() -> Self {
        Self {
            default_working_dir: None,
            default_operation_user: GuestUserName::parse(DEFAULT_GUEST_USER)
                .expect("default guest user constant is valid"),
            filesystem_execution: if cfg!(target_os = "linux") {
                FilesystemExecutionMode::IdentityWorkers
            } else {
                FilesystemExecutionMode::Direct
            },
            cancellation_grace: filesystem::router::DEFAULT_CANCELLATION_GRACE,
            native_upload_idle_timeout: DEFAULT_NATIVE_UPLOAD_IDLE_TIMEOUT,
            guest_memory_bytes: None,
            output_retention: OutputRetention::default(),
            worker_executable: None,
            #[cfg(target_os = "linux")]
            confinement: crate::ConfinementMode::Disabled,
            identity_policy: if cfg!(target_os = "linux") {
                IdentityPolicy::Restricted
            } else {
                IdentityPolicy::Guest
            },
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CreateExecutionServiceError {
    #[cfg(target_os = "linux")]
    #[error("confinement requires restricted identities")]
    UnrestrictedConfinement,
    #[cfg(target_os = "linux")]
    #[error("cannot prepare guest confinement: {0}")]
    Confinement(#[source] std::io::Error),
    #[error("identity workers require an explicit worker executable")]
    MissingWorkerExecutable,
    #[error("identity workers require Linux")]
    UnsupportedIdentityWorkers,
    #[error("restricted identities require identity workers, not Direct filesystem execution")]
    RestrictedRequiresIdentityWorkers,
    #[error("restricted identities require a root launcher with CAP_SETUID and CAP_SETGID")]
    RestrictedRequiresPrivilege,
    #[error("cannot inspect launcher capabilities: {0}")]
    InspectPrivileges(#[source] std::io::Error),
}

#[derive(Clone)]
pub struct ExecutionService {
    pub(super) inner: Arc<ExecutionServiceInner>,
    #[cfg(target_os = "macos")]
    pub(super) launcher: Option<Arc<dyn MacProcessLauncher>>,
}

/// Trusted, process-only confinement for an embedded macOS service.
#[cfg(target_os = "macos")]
pub trait MacProcessLauncher: Send + Sync {
    /// Validate the request and return a wrapper without spawning or blocking.
    /// The service appends the original argv and sets credentials, cwd and stdio.
    /// This may run on retries. Do not consume grants or perform side effects.
    ///
    /// # Errors
    /// Reject unsupported requests before spawn. There is no direct fallback.
    fn prepare(&self, request: &StartRequest) -> Result<Command, Status>;
}

/// Account defaults, not a grant to use the paths or launch a command.
pub struct LaunchDefaults {
    pub home: std::path::PathBuf,
    pub working_directory: std::path::PathBuf,
    pub login_shell: std::path::PathBuf,
}

pub(super) struct ExecutionServiceInner {
    account_lookups: Arc<Semaphore>,
    pub(super) shutdown: CancellationToken,
    pub(super) lifecycle: crate::lifecycle::Lifecycle,
    drain_gate: Mutex<()>,
    pub(super) process_tasks: tokio_util::task::TaskTracker,
    // Serializes process identity reservations without holding the gate across
    // a spawn that could stall unrelated starts. Lifecycle guards own admission.
    pub(super) start_gate: std::sync::Mutex<crate::process::StartGate>,
    // Closure must not wait for the profile writer or require admission readiness.
    #[cfg(target_os = "linux")]
    pub(super) dispatch_daemon: std::sync::OnceLock<String>,
    pub(super) process_payload_slots: Arc<Semaphore>,
    pub(super) start_admission: process::StartAdmissionBound,
    pub(super) default_operation_user: GuestUserName,
    pub(super) default_working_dir: Option<std::path::PathBuf>,
    pub(super) identity_policy: IdentityPolicy,
    #[cfg(target_os = "linux")]
    pub(super) confinement: Option<Arc<crate::confinement::SandboxPolicy>>,
    pub(super) process_env: RwLock<EnvMap>,
    pub(super) processes: ProcessRegistry,
    pub(super) idempotency: IdempotencyStore,
    pub(super) filesystem: filesystem::FilesystemHandle,
    pub(super) guest_cgroups: Option<Arc<ExecutionCgroups>>,
}

impl ExecutionService {
    /// Bind a launcher before sharing any service handles. Only foreground
    /// starts with explicit cwd and a clean login environment are supported.
    /// File operations still run with the embedding process's authority.
    ///
    /// # Errors
    /// Returns the same configuration errors as [Self::with_config].
    #[cfg(target_os = "macos")]
    pub fn with_mac_launcher(
        shutdown: CancellationToken,
        config: ExecutionServiceConfig,
        launcher: Arc<dyn MacProcessLauncher>,
    ) -> Result<Self, CreateExecutionServiceError> {
        let mut service = Self::with_config(shutdown, config)?;
        service.launcher = Some(launcher);
        Ok(service)
    }

    /// Return launch facts without executing a probe. The server supplies its
    /// negotiated platform descriptor.
    pub async fn discover(
        &self,
        user: Option<String>,
    ) -> Result<pplx_space_spaced_guest_protocol::proto::bridge_guest::DiscoverResponse, Status>
    {
        use pplx_space_spaced_guest_protocol::proto::bridge_guest::DiscoverResponse;
        let user = user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        let defaults = self.launch_defaults(user).await?;
        let path = |p: std::path::PathBuf| {
            p.into_os_string()
                .into_string()
                .map_err(|_| Status::failed_precondition("account path is not UTF-8"))
        };
        Ok(DiscoverResponse {
            output_retention: Some(pplx_space_spaced_guest_protocol::duration_to_proto(
                self.inner.processes.output_retention(),
            )?),
            architecture: std::env::consts::ARCH.to_owned(),
            home_directory: path(defaults.home)?,
            default_working_directory: path(defaults.working_directory)?,
            login_shell: Some(path(defaults.login_shell)?),
            platform: None,
        })
    }

    /// Read defaults for an account authorized by the embedding caller.
    /// Does not spawn a process, inspect the environment or scan executables.
    ///
    /// # Errors
    /// Returns a status if closed, at capacity, or unable to resolve the account.
    pub async fn launch_defaults(
        &self,
        user: Option<GuestUserName>,
    ) -> Result<LaunchDefaults, Status> {
        let admission = self.inner.lifecycle.admit()?;
        // A slow account provider must not consume the entire blocking pool.
        let slot = self
            .inner
            .account_lookups
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("account lookup capacity exhausted"))?;
        let user = user.unwrap_or_else(|| self.inner.default_operation_user.clone());
        let configured = self.inner.default_working_dir.clone();
        #[cfg(target_os = "linux")]
        let policy = self.inner.identity_policy;
        tokio::task::spawn_blocking(move || {
            let _held = (admission, slot);
            let account =
                crate::identity::GuestAccount::resolve(user).map_err(|e| e.into_status())?;
            #[cfg(target_os = "linux")]
            account.validate_policy(policy)?;
            let cwd = crate::guest_path::launch_directory(None, configured.as_deref(), &account)?;
            Ok(LaunchDefaults {
                home: account.home().to_owned(),
                working_directory: cwd
                    .as_ref()
                    .map(|path| std::path::Path::new(path.expose()))
                    .unwrap_or(account.home())
                    .to_owned(),
                login_shell: account.login_shell().to_owned(),
            })
        })
        .await
        .map_err(|_| Status::internal("account lookup task failed"))?
    }

    /// Extend the same admission lifetime to daemon-owned forwarding operations.
    pub fn admit_external_operation(
        &self,
    ) -> Result<tokio_util::task::task_tracker::TaskTrackerToken, Status> {
        self.inner.lifecycle.admit()
    }
    pub fn hold_for_update(&self, owner: uuid::Uuid) -> Result<crate::MaintenanceHold, Status> {
        self.inner.lifecycle.hold(owner)
    }

    /// Advisory until called under the reversible admission hold. Retained
    /// receipts are distinct from running work so eligibility studies can
    /// distinguish retention policy from continuous customer execution.
    pub async fn update_defer_reasons(
        &self,
    ) -> Vec<pplx_space_spaced_guest_protocol::proto::update::DeferReason> {
        use pplx_space_spaced_guest_protocol::proto::update::DeferReason;
        let mut reasons = Vec::new();
        if self.inner.lifecycle.admitted_count() != 0 {
            reasons.push(DeferReason::Operations);
        }
        if self.inner.processes.has_records() {
            reasons.push(DeferReason::RetainedProcesses);
        }
        if self.inner.idempotency.has_live_records() {
            reasons.push(DeferReason::RetryRecords);
        }
        if self.inner.filesystem.has_update_obligations().await {
            reasons.push(DeferReason::Filesystem);
        }
        reasons
    }

    pub async fn configure_process_env_for_update(
        &self,
        hold: &crate::MaintenanceHold,
        env: EnvMap,
    ) -> Result<(), Status> {
        let _operation = self.inner.lifecycle.admit_maintenance(hold)?;
        *self.inner.process_env.write().await = env;
        Ok(())
    }

    /// Construct a service with the caller's filesystem execution configuration.
    ///
    /// Caller cancellation closes the service. Closing or draining the service
    /// does not cancel the caller's token.
    ///
    /// # Errors
    ///
    /// Identity workers require an explicit executable on Linux. Selecting them
    /// on another platform returns an unsupported-mode error. No worker is
    /// launched during construction; protocol and account checks occur at worker startup.
    /// Restricted identities require identity workers and a root launcher with
    /// effective CAP_SETUID and CAP_SETGID. This checks the calling thread's
    /// current authority, not what the worker retains across exec: securebits,
    /// capability bounding sets and executable attributes can still cause worker
    /// startup to fail closed. Restricted requests must resolve to a nonzero UID.
    pub fn with_config(
        shutdown: CancellationToken,
        config: ExecutionServiceConfig,
    ) -> Result<Self, CreateExecutionServiceError> {
        Self::with_cgroups(shutdown, config, None)
    }

    /// Construct a service with optional caller-provided workload placement.
    ///
    /// Cancellation has the same scope as [`Self::with_config`].
    ///
    /// # Errors
    ///
    /// Returns the same configuration errors as [`Self::with_config`].
    pub fn with_cgroups(
        shutdown: CancellationToken,
        config: ExecutionServiceConfig,
        guest_cgroups: Option<Arc<ExecutionCgroups>>,
    ) -> Result<Self, CreateExecutionServiceError> {
        let shutdown = shutdown.child_token();
        let filesystem = filesystem::FilesystemHandle::new(
            config.filesystem_execution,
            config.worker_executable,
            config.identity_policy,
            config.default_operation_user.clone(),
            shutdown.clone(),
            config.cancellation_grace,
            guest_cgroups.clone(),
        )?
        .with_native_upload_idle_timeout(config.native_upload_idle_timeout);
        config
            .identity_policy
            .validate(config.filesystem_execution)?;
        #[cfg(target_os = "linux")]
        let (filesystem, confinement) = {
            use crate::{ConfinementMode, confinement::SandboxPolicy};
            let policy = match config.confinement {
                ConfinementMode::Disabled => None,
                _ if config.identity_policy != IdentityPolicy::Restricted => {
                    return Err(CreateExecutionServiceError::UnrestrictedConfinement);
                }
                ConfinementMode::Fixed(profile) => Some(SandboxPolicy::Fixed(
                    profile
                        .compile(config.default_operation_user.clone())
                        .map_err(CreateExecutionServiceError::Confinement)?,
                )),
                ConfinementMode::HostManaged => Some(SandboxPolicy::Managed(Default::default())),
            };
            if let Some(policy) = policy {
                let rules = Arc::new(policy);
                (
                    filesystem.with_confinement(Arc::clone(&rules))?,
                    Some(rules),
                )
            } else {
                (filesystem, None)
            }
        };
        Ok(Self {
            #[cfg(target_os = "macos")]
            launcher: None,
            inner: Arc::new(ExecutionServiceInner {
                account_lookups: Arc::new(Semaphore::new(4)),
                lifecycle: filesystem.lifecycle.clone(),
                drain_gate: Mutex::new(()),
                shutdown,
                process_tasks: tokio_util::task::TaskTracker::new(),
                start_gate: Default::default(),
                #[cfg(target_os = "linux")]
                dispatch_daemon: Default::default(),
                process_payload_slots: Arc::new(Semaphore::new(
                    pplx_space_spaced_guest_protocol::process_limits::PAYLOAD_SLOTS,
                )),
                start_admission: process::StartAdmissionBound::default(),
                default_operation_user: config.default_operation_user,
                default_working_dir: config.default_working_dir,
                identity_policy: config.identity_policy,
                #[cfg(target_os = "linux")]
                confinement,
                process_env: RwLock::new(EnvMap::empty()),
                processes: ProcessRegistry::new(
                    process::ProcessOutputBudget::for_guest_memory(config.guest_memory_bytes),
                    config.output_retention,
                ),
                idempotency: IdempotencyStore::new("process"),
                filesystem,
                guest_cgroups,
            }),
        })
    }

    /// Close admission through every existing handle without cancelling admitted
    /// work. This is idempotent; admitted operations other than worker watches
    /// can finish, including uploads and filesystem mutations.
    /// Long-lived filesystem `watch` streams have no natural completion. Worker
    /// streams retire with recoverable `Unavailable` at close; Direct streams
    /// retire quietly during drain or cancellation. Send required process input,
    /// close stdin and send signals before closing admission: control calls are
    /// refused afterward. Use [`Self::cancel`] to request abortive shutdown.
    pub fn close(&self) {
        self.inner.lifecycle.close();
    }

    /// Close admission and request cancellation of owned work. This does not wait,
    /// cancel the caller's token or roll back effects. Identity workers can be
    /// terminated immediately; the request cancellation grace does not apply.
    /// Cleanup can outlast this call.
    pub fn cancel(&self) {
        self.inner.lifecycle.cancel();
    }

    /// Close admission and wait up to ten seconds for owned work and cleanup.
    /// See [`Self::drain_with_timeout`] for deadline and runtime requirements.
    pub async fn drain(&self) -> Result<(), crate::IncompleteExecutionDrain> {
        self.drain_with_timeout(Duration::from_secs(10)).await
    }

    /// Close admission and wait for admitted operations, process supervisors,
    /// filesystem I/O and worker cleanup. The deadline includes concurrent drain
    /// waiters. On expiry, request cancellation and report incomplete cleanup;
    /// keep the runtime alive and call again to observe completion. Dropping this
    /// future leaves admission closed and retains ownership of outstanding work.
    /// Success does not imply persistence or termination of detached descendants;
    /// the caller still owns teardown of the surrounding isolation boundary.
    pub async fn drain_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<(), crate::IncompleteExecutionDrain> {
        self.close();
        let settle = async {
            let _drain = self.inner.drain_gate.lock().await;
            self.inner.lifecycle.wait().await;
            self.inner.process_tasks.close();
            tokio::join!(
                self.inner.filesystem.drain(),
                self.inner.process_tasks.wait()
            );
            self.inner.processes.retention.close();
            self.inner.processes.retention.wait().await;
        };
        if tokio::time::timeout(timeout, settle).await.is_err() {
            self.cancel();
            return Err(crate::IncompleteExecutionDrain);
        }
        Ok(())
    }

    /// Replace the environment defaults used by future process starts.
    ///
    /// [`EnvMap`] enforces the shared entry-count, key, value and aggregate byte
    /// limits at construction. Request environment entries override these defaults;
    /// `clean_env` skips them. Already-started processes keep their environment.
    /// Returns a refused `Unavailable` status when operation admission is closed.
    /// Uses `Status` deliberately to share the generated operation methods' error
    /// codes and `is_refused_before_start` classification, including in the daemon
    /// adapter; callers do not need a second shutdown-error representation.
    pub async fn configure_process_env(&self, env: EnvMap) -> Result<(), Status> {
        let _operation = self.inner.lifecycle.admit()?;
        *self.inner.process_env.write().await = env;
        Ok(())
    }

    /// Owned, nameable filesystem handle for both native and generated-trait calls.
    pub fn filesystem_service(&self) -> crate::FilesystemHandle {
        self.inner.filesystem.clone()
    }

    /// Upload a file using the same messages and execution path as `Filesystem.Write`.
    ///
    /// The stream starts with `Open`, followed by `Data` messages. Payload capacity
    /// is acquired before polling input, each message has the filesystem size limit,
    /// and the relay applies backpressure. EOF completes the write; an input error or
    /// dropped future cancels it with the same partial-write and retry semantics as
    /// gRPC. Admission remains held until owned execution and cleanup settle.
    /// Caller-owned buffers and allocations before yielding input are not bounded
    /// by the service. The stream may borrow from the caller and need not be `Unpin`.
    /// Each wait for input has the configured native upload idle timeout (30
    /// seconds by default), including before `Open`. Timeout cancels the upload
    /// and returns `DeadlineExceeded`; cleanup can retain capacity. Backpressure
    /// from execution is not input idle time. Callers can also bound total upload
    /// duration, for example with `tokio::time::timeout`.
    /// After an upload reserves its idempotency key, a stalled upload also blocks
    /// retries for the same user and key. Each admitted retry holds its own payload
    /// slot while waiting, for up to the retention window.
    pub async fn write_file<S>(
        &self,
        request: Request<S>,
    ) -> Result<Response<WriteResponse>, Status>
    where
        S: futures_util::Stream<Item = Result<WriteRequest, Status>> + Send,
    {
        self.inner.filesystem.write_file(request).await
    }

    pub fn filesystem_grpc_service(
        &self,
    ) -> pplx_space_common_grpc::RequestAdmission<
        pplx_space_common_grpc::PreserveInputErrors<
            pplx_space_spaced_guest_protocol::proto::bridge_guest::filesystem_server::FilesystemServer<
                impl pplx_space_spaced_guest_protocol::proto::bridge_guest::filesystem_server::Filesystem
                + Clone,
            >,
        >,
    >{
        self.inner.filesystem.grpc_service()
    }
}

#[cfg(test)]
mod tests;
