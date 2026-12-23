//! Process and filesystem state shared by the guest daemon adapters.
use super::*;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    DiscoverResponse, PathStyle, Shell, WriteRequest, WriteResponse,
};

const MAX_DISCOVERED_SHELLS: usize = 32;

pub(crate) const DEFAULT_NATIVE_UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Shared admission check for process, filesystem and environment operations.
pub(crate) fn require_running(shutdown: &CancellationToken) -> Result<(), Status> {
    if shutdown.is_cancelled() {
        return Err(crate::refused(Status::unavailable("guest shutting down")));
    }
    Ok(())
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
    pub default_operation_user: GuestUserName,
    /// Image WORKDIR for commands without an explicit cwd; None uses the account home.
    pub default_working_dir: Option<std::path::PathBuf>,
    pub filesystem_execution: FilesystemExecutionMode,
    pub identity_policy: IdentityPolicy,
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
            worker_executable: None,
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
}

/// Discoveries that run at once; the rest wait. Each blocks a thread on the
/// account lookup, which must not take every thread that starts need.
const MAX_CONCURRENT_DISCOVERIES: usize = 4;

pub(super) struct ExecutionServiceInner {
    pub(super) instance_id: Arc<str>,
    pub(super) shutdown: CancellationToken,
    pub(super) lifecycle: crate::lifecycle::Lifecycle,
    drain_gate: Mutex<()>,
    pub(super) process_tasks: tokio_util::task::TaskTracker,
    // Serializes process identity reservations without holding the gate across
    // a spawn that could stall unrelated starts. Lifecycle guards own admission.
    pub(super) start_gate: std::sync::Mutex<()>,
    pub(super) process_payload_slots: Arc<Semaphore>,
    pub(super) start_admission: process::StartAdmissionBound,
    discover_slots: Arc<Semaphore>,
    pub(super) default_operation_user: GuestUserName,
    pub(super) default_working_dir: Option<std::path::PathBuf>,
    pub(super) identity_policy: IdentityPolicy,
    pub(super) process_env: RwLock<EnvMap>,
    pub(super) processes: ProcessRegistry,
    pub(super) idempotency: IdempotencyStore,
    pub(super) filesystem: filesystem::FilesystemHandle,
    pub(super) guest_cgroups: Option<Arc<ExecutionCgroups>>,
}

/// The account's shell first, then the others `/etc/shells` lists that exist.
fn shells(account_shell: &str) -> Vec<Shell> {
    let listed = std::fs::read_to_string("/etc/shells").unwrap_or_default();
    let mut shells = Vec::<Shell>::new();
    for path in std::iter::once(account_shell).chain(listed.lines().map(str::trim)) {
        if path.starts_with('/')
            && shells.len() < MAX_DISCOVERED_SHELLS
            && !shells.iter().any(|shell| shell.path == path)
            && std::path::Path::new(path).is_file()
        {
            shells.push(Shell {
                path: path.to_owned(),
                is_default: path == account_shell,
            });
        }
    }
    shells
}

impl ExecutionService {
    /// Names this service's lifetime. Retry records and processes do not
    /// outlive it, so a caller fences a retry with it. It lives in the guest's
    /// memory: sandboxes cloned from one memory snapshot share it, so it does
    /// not say which of them answered.
    pub fn instance_id(&self) -> &str {
        &self.inner.instance_id
    }

    /// Facts a caller needs to build commands and paths for `user`, or for the
    /// default user. The adapter adds the platform descriptor it advertises.
    pub async fn discover(&self, user: Option<String>) -> Result<DiscoverResponse, Status> {
        let operation = self.inner.lifecycle.admit()?;
        let user = crate::guest_path::effective_user(user, &self.inner.default_operation_user)?;
        let default_working_dir = self.inner.default_working_dir.clone();
        let instance_id = self.inner.instance_id.to_string();
        let slot = Arc::clone(&self.inner.discover_slots)
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("guest is shutting down"))?;
        tokio::task::spawn_blocking(move || {
            // Drain waits for this work even if the caller has gone.
            let _held = (operation, slot);
            let account = crate::identity::GuestAccount::resolve(user)
                .map_err(|error| error.into_status())?;
            let utf8 = |path: &std::path::Path| {
                path.to_str()
                    .map(str::to_owned)
                    .ok_or_else(|| Status::internal("guest path is not UTF-8"))
            };
            Ok(DiscoverResponse {
                instance_id,
                architecture: std::env::consts::ARCH.to_owned(),
                path_style: PathStyle::Posix as i32,
                home_directory: utf8(account.home())?,
                default_working_directory: utf8(
                    default_working_dir.as_deref().unwrap_or(account.home()),
                )?,
                shells: shells(&utf8(account.shell())?),
                default_output_retention: Some(
                    pplx_space_spaced_guest_protocol::duration_to_proto(
                        crate::process::COMPLETED_PROCESS_OUTPUT_RETENTION,
                    )?,
                ),
                max_output_retention: Some(pplx_space_spaced_guest_protocol::duration_to_proto(
                    crate::process::COMPLETED_PROCESS_RETENTION,
                )?),
                platform: None,
                confinement_available: false,
            })
        })
        .await
        .map_err(|error| Status::internal(format!("guest discovery failed: {error}")))?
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
        Ok(Self {
            inner: Arc::new(ExecutionServiceInner {
                instance_id: filesystem.instance_id.clone(),
                lifecycle: filesystem.lifecycle.clone(),
                drain_gate: Mutex::new(()),
                shutdown,
                process_tasks: tokio_util::task::TaskTracker::new(),
                start_gate: std::sync::Mutex::new(()),
                process_payload_slots: Arc::new(Semaphore::new(
                    pplx_space_spaced_guest_protocol::process_limits::PAYLOAD_SLOTS,
                )),
                start_admission: process::StartAdmissionBound::default(),
                discover_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_DISCOVERIES)),
                default_operation_user: config.default_operation_user,
                default_working_dir: config.default_working_dir,
                identity_policy: config.identity_policy,
                process_env: RwLock::new(EnvMap::empty()),
                processes: ProcessRegistry::new(process::ProcessOutputBudget::for_guest_memory(
                    config.guest_memory_bytes,
                )),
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
