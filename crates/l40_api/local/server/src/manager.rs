//! Single-deployment controller: record Native operation intent, then converge
//! it through a worker. The worker uses spaced's existing process service.
use crate::launchd::{Job, State as JobState};
use crate::{LocalRunConfig, LocalRuntime, api::LocalApi, proto, runtimes::Runtimes};
use pplx_space_local_store::{
    ActivationMode, CreateIntent, Execution, Operation, Sandbox, Store, StoreError,
};
use pplx_space_public_api::{
    IdempotencyKey, OperationId, OperationKind, OperationState, PublicSandboxId,
    SandboxLifecycleState,
};
use pplx_space_service_mutex::ServiceMutex;
use pplx_space_unix_socket_path::UnixSocketPath;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tonic::{Status, transport::Channel};
pub(crate) type ProcessClient =
    pplx_space_spaced_guest_protocol::proto::bridge_guest::process_client::ProcessClient<Channel>;

pub(super) async fn wait_for_worker_endpoint(runtime: LocalRuntime, socket: &Path) {
    loop {
        let probe = async {
            let Ok(channel) =
                pplx_space_common_grpc::connect_uds_channel("space-local-worker", socket).await
            else {
                return false;
            };
            runtime == LocalRuntime::Seatbelt
                || ProcessClient::new(channel)
                    .list_processes(
                        pplx_space_spaced_guest_protocol::proto::operations::ListProcessesRequest::default(),
                    )
                    .await
                    .is_ok()
        };
        // A vsock bridge can accept a connection before the guest is listening.
        // Bound the handshake and RPC together; retry on an entirely new channel.
        if tokio::time::timeout(Duration::from_secs(1), probe).await == Ok(true) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub(crate) struct Create {
    pub runtime: LocalRuntime,
    pub mode: ActivationMode,
    pub managed: bool,
    pub policy: Option<String>,
}
pub(crate) enum Request {
    ResolveSsh {
        id: PublicSandboxId,
        reply: oneshot::Sender<Result<proto::ResolveSshEndpointResponse, Status>>,
    },
    Mutate {
        kind: OperationKind,
        id: PublicSandboxId,
        create: Option<Create>,
        autostart: bool,
        key: IdempotencyKey,
        fingerprint: String,
        reply: oneshot::Sender<Result<proto::SandboxOperation, Status>>,
    },
    Inspect {
        id: PublicSandboxId,
        include_processes: bool,
        reply: oneshot::Sender<Result<proto::Sandbox, Status>>,
    },
    Connect {
        id: PublicSandboxId,
        start: bool,
        reply: oneshot::Sender<Result<Route, Status>>,
    },
}

pub(crate) struct Route {
    pub client: ProcessClient,
    pub workspace: PathBuf,
    pub runtime: LocalRuntime,
    pub dispatch: Option<std::fs::File>,
}

fn ready_workspace(record: &Sandbox) -> bool {
    record.activation_mode == ActivationMode::ExecOnDemand && record.state.as_str() == "ready"
}

struct Controller {
    store: Store,
    state: PathBuf,
    controls: PathBuf,
    executable: PathBuf,
    grace: Duration,
    leases: crate::grace::Host,
    recheck: std::collections::VecDeque<PublicSandboxId>,
    runtimes: Arc<Runtimes>,
    shutdown: CancellationToken,
    _ownership: Arc<crate::DeploymentLocks>,
}

pub(crate) fn store_error(error: StoreError) -> Status {
    match error {
        StoreError::KeyConflict => Status::already_exists(error.to_string()),
        StoreError::NotFound => Status::not_found(error.to_string()),
        StoreError::UnsupportedKind => Status::invalid_argument(error.to_string()),
        _ => {
            tracing::error!(%error, "local store failure");
            Status::internal("local state could not be read or persisted")
        }
    }
}
pub(super) fn io_error(error: std::io::Error) -> Status {
    Status::internal(format!("local workspace I/O failed: {error}"))
}

pub(crate) async fn private_directory(path: &Path, create: bool) -> Result<(), Status> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    if create {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            match std::fs::DirBuilder::new().mode(0o700).create(path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(|_| Status::internal("directory preparation task failed"))?
        .map_err(io_error)?;
    }
    let m = tokio::fs::symlink_metadata(path).await.map_err(io_error)?;
    if !m.is_dir()
        || m.uid() != nix::unistd::geteuid().as_raw()
        || m.permissions().mode() & 0o077 != 0
    {
        return Err(Status::failed_precondition(
            "workspace must be a real, owner-only directory",
        ));
    }
    Ok(())
}

pub(crate) fn sandbox(
    record: Sandbox,
    worker: Option<&crate::grace::Attached>,
    detail: bool,
) -> proto::Sandbox {
    let runtime = record.runtime.parse().ok();
    let host_runtime_pid = match (&record.state, worker, runtime) {
        (SandboxLifecycleState::Running, Some(worker), Some(runtime)) => {
            worker.peer.runtime_pid(runtime)
        }
        _ => None,
    };
    let mut view = proto::Sandbox {
        activation_mode: match record.activation_mode {
            ActivationMode::ExplicitStart => proto::ActivationMode::ExplicitStart,
            ActivationMode::ExecOnDemand => proto::ActivationMode::ExecOnDemand,
        }
        .into(),
        running_processes: None,
        sandbox_id: record.id.to_string(),
        runtime: record.runtime,
        state: record.state.as_str().into(),
        host_path: None,
        host_runtime_pid,
        ..Default::default()
    };
    crate::health::observe(&mut view, &record.state, runtime, worker, detail);
    view
}

pub(crate) fn operation(op: Operation) -> proto::Operation {
    proto::Operation {
        operation_id: op.id.to_string(),
        sandbox_id: op.sandbox_id.to_string(),
        kind: op.kind.as_str().into(),
        state: op.state.as_str().into(),
        error: op.error.map(|message| proto::OperationError {
            code: "operation_failed".into(),
            message,
        }),
    }
}
fn operation_response(op: Operation) -> proto::SandboxOperation {
    proto::SandboxOperation {
        sandbox_id: op.sandbox_id.to_string(),
        operation: Some(operation(op)),
    }
}

pub(crate) async fn open(
    config: LocalRunConfig,
    ownership: Arc<crate::DeploymentLocks>,
    shutdown: CancellationToken,
) -> Result<(LocalApi, tokio::task::JoinHandle<Result<(), Status>>), Status> {
    let grace = config
        .controller_grace
        .unwrap_or(crate::DEFAULT_CONTROLLER_GRACE);
    if grace.is_zero() || grace.subsec_nanos() != 0 {
        return Err(Status::invalid_argument(
            "controller grace must be a positive whole number of seconds",
        ));
    }
    let state = tokio::fs::canonicalize(config.state_directory())
        .await
        .map_err(io_error)?;
    let controls = config
        .socket
        .as_path()
        .parent()
        .expect("absolute socket has a parent")
        .join("workers");
    for dir in [
        state.join("workspaces"),
        state.join("locks"),
        state.join("probe"),
        state.join("jobs"),
        controls.clone(),
    ] {
        private_directory(&dir, true).await?;
    }
    // Treat aliases such as /tmp and /private/tmp as the same socket directory.
    let controls = tokio::fs::canonicalize(controls).await.map_err(io_error)?;
    let runtimes =
        Arc::new(Runtimes::discover(config.runtimes, config.libkrun_bundle, &state).await?);
    let store = Store::open(&state.join("local.sqlite"))
        .await
        .map_err(store_error)?;
    let mut controller = Controller {
        grace,
        recheck: Default::default(),
        leases: crate::grace::Host::open(&controls, ownership.clone(), shutdown.clone())?,
        store: store.clone(),
        state,
        controls,
        executable: std::env::current_exe().map_err(io_error)?,
        runtimes: runtimes.clone(),
        shutdown: shutdown.clone(),
        _ownership: ownership,
    };
    // Recovery repeats only admitted lifecycle operations, never commands.
    // Reject an incompatible service configuration before changing any saved state.
    let saved = store.sandboxes().await.map_err(store_error)?;
    for record in &saved {
        controller.binding(record)?;
    }
    // Authorize all verified assignments before replaying any slow operation;
    // unrelated VM startup must not starve workers waiting for adoption.
    for record in &saved {
        if (ready_workspace(record)
            || matches!(
                record.state,
                SandboxLifecycleState::Running
                    | SandboxLifecycleState::Creating
                    | SandboxLifecycleState::Starting
            ))
            && let Some(job) = controller.assigned(record.id).await?
        {
            controller.leases.allow(record.id, job.generation).await;
        }
    }
    for op in store.pending().await.map_err(store_error)? {
        controller.converge(&op).await?;
    }
    // A controller restart may observe a live execution but never creates one.
    for sandbox in store.sandboxes().await.map_err(store_error)? {
        if ready_workspace(&sandbox)
            || matches!(
                sandbox.state,
                SandboxLifecycleState::Running | SandboxLifecycleState::Failed
            )
        {
            match controller
                .inspect(sandbox.id, Duration::from_millis(150))
                .await
            {
                Err(e) if e.code() == tonic::Code::Unavailable => {
                    tracing::info!(id=%sandbox.id,%e,"deferring unconfirmed worker; other sandboxes may serve");
                    controller.recheck.push_back(sandbox.id);
                }
                result => {
                    result?;
                }
            }
        }
    }
    let (sender, receiver) = mpsc::channel(32);
    let tasks = tokio_util::task::TaskTracker::new();
    let api = LocalApi {
        inventory: controller.leases.inventory(),
        sender,
        store,
        runtimes,
        tasks: tasks.clone(),
        shutdown: shutdown.clone(),
    };
    let task = tokio::spawn(async move {
        let result = controller.serve(receiver).await;
        shutdown.cancel();
        tasks.close();
        tasks.wait().await;
        result
    });
    Ok((api, task))
}

impl Controller {
    fn binding(&self, record: &pplx_space_local_store::Sandbox) -> Result<LocalRuntime, Status> {
        // Only wire requests may omit a runtime. Never default a persisted binding.
        if record.runtime.is_empty() {
            return Err(Status::failed_precondition(
                "missing persisted sandbox runtime",
            ));
        }
        let runtime = self
            .runtimes
            .select(&record.runtime, &record.template)
            .map_err(|e| {
                Status::failed_precondition(format!(
                    "cannot recover sandbox {}: {}",
                    record.id,
                    e.message()
                ))
            })?;
        if record.activation_mode == ActivationMode::ExecOnDemand && !runtime.supports_on_demand() {
            return Err(Status::failed_precondition(
                "stored activation mode is incompatible with sandbox runtime",
            ));
        }
        Ok(runtime)
    }
    fn workspace(&self, id: PublicSandboxId) -> PathBuf {
        self.state.join("workspaces").join(id.to_string())
    }
    fn lock(&self, id: PublicSandboxId) -> PathBuf {
        self.state.join("locks").join(id.to_string())
    }

    fn job(&self, execution: Execution) -> Result<Job, Status> {
        let expected = self
            .controls
            .join(format!("{}.sock", execution.generation.as_uuid().simple()));
        if expected != Path::new(&execution.socket) {
            return Err(Status::failed_precondition(
                "execution socket does not match deployment; use the original socket directory",
            ));
        }
        Ok(Job::new(
            execution.generation,
            expected,
            &self.state.join("jobs"),
        ))
    }

    async fn assigned(&self, id: PublicSandboxId) -> Result<Option<Job>, Status> {
        self.store
            .execution(id)
            .await
            .map_err(store_error)?
            .map(|e| self.job(e))
            .transpose()
    }

    async fn prepare(&self, id: PublicSandboxId, runtime: LocalRuntime) -> Result<(), Status> {
        self.runtimes.ready(runtime)?;
        let workspace = self.workspace(id);
        private_directory(&workspace, true).await?;
        match runtime {
            LocalRuntime::Seatbelt => private_directory(&workspace.join(".tmp"), true).await,
            LocalRuntime::Libkrun => {
                crate::libkrun::prepare_disk(self.runtimes.bundle()?, &workspace)
                    .await
                    .map_err(io_error)
            }
        }
    }

    /// A live PID can be a worker already draining after its deadline. Only
    /// the worker's final acknowledgment authorizes use of a guarded job.
    async fn observed_state(&self, job: &Job, budget: Duration) -> Result<JobState, Status> {
        let state = job.state().await?;
        if state != JobState::Running || !job.has_grace().await? {
            return Ok(state);
        }
        let mut adopted = self.leases.subscription(job.generation).await?;
        tokio::time::timeout(budget,async{
            loop {
                if adopted.borrow_and_update().is_some(){return Ok(JobState::Running);}
                tokio::select! {
                    ()=self.shutdown.cancelled()=>return Err(Status::unavailable("controller shutting down")),
                    result=adopted.changed()=>result.map_err(|_|Status::unavailable("adoption listener closed"))?,
                    ()=tokio::time::sleep(Duration::from_millis(100))=>{
                        let state=job.state().await?;
                        if state!=JobState::Running {return Ok(state);}
                    }
                }
            }
        }).await.map_err(|_|Status::unavailable("live worker has not acknowledged controller; not routing to it"))?
    }
    async fn ready(
        &self,
        id: PublicSandboxId,
        runtime: LocalRuntime,
        job: &Job,
    ) -> Result<(), Status> {
        self.leases.allow(id, job.generation).await;
        if self.observed_state(job, Duration::from_secs(22)).await? != JobState::Running {
            return Err(Status::failed_precondition(
                "worker exited before acknowledging controller",
            ));
        }
        let budget = Duration::from_secs(if runtime == LocalRuntime::Libkrun {
            25
        } else {
            8
        });
        tokio::select! {
            () = self.shutdown.cancelled() => Err(Status::unavailable("deployment shutting down")),
            result = tokio::time::timeout(budget, wait_for_worker_endpoint(runtime,&job.socket)) =>
                result.map_err(|_| Status::deadline_exceeded("sandbox worker readiness timed out; execution was not replaced")),
        }
    }

    async fn activate(
        &self,
        id: PublicSandboxId,
        runtime: LocalRuntime,
        op: OperationId,
        on_demand: bool,
    ) -> Result<(), Status> {
        let mut reserved = None;
        if let Some(job) = self.assigned(id).await? {
            // Idle retirement was fenced before a new exec acquired its dispatch guard.
            if on_demand
                && tokio::fs::try_exists(job.socket.with_extension("idle"))
                    .await
                    .map_err(io_error)?
            {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while job.state().await? == JobState::Running {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Ok::<(), Status>(())
                })
                .await
                .map_err(|_| Status::unavailable("idle worker is still draining"))??;
            }
            if job.generation == op && job.expired_cleanly().await? {
                return Err(Status::failed_precondition(
                    "activation expired before start completed",
                ));
            }
            match job.state().await? {
                JobState::Running => return self.ready(id, runtime, &job).await,
                JobState::Absent if job.generation == op => reserved = Some(job),
                JobState::Inactive if job.generation == op => {
                    return Err(Status::failed_precondition(
                        "worker exited before readiness",
                    ));
                }
                _ => self.retire(id).await?,
            }
        }
        self.runtimes.ready(runtime)?;
        let workspace = self.workspace(id);
        private_directory(&workspace, false).await?;
        if runtime == LocalRuntime::Libkrun && !workspace.join(crate::libkrun::ROOT_DISK).is_file()
        {
            return Err(Status::failed_precondition("instance root disk is missing"));
        }
        if runtime == LocalRuntime::Libkrun
            && self.runtimes.bundle()?.join("guest-ssh-tcp-v1").is_file()
                != workspace.join(crate::libkrun::SSH_AUTH).is_dir()
        {
            return Err(Status::failed_precondition(
                "disk and bundle have different guest lifecycle protocols; use the disk's original bundle or create a new sandbox",
            ));
        }
        let job = match reserved {
            Some(job) => job,
            None => {
                let endpoint = UnixSocketPath::parse(
                    self.controls
                        .join(format!("{}.sock", op.as_uuid().simple())),
                )
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let execution = Execution {
                    generation: op,
                    socket: endpoint
                        .as_path()
                        .to_str()
                        .ok_or_else(|| Status::invalid_argument("worker socket must be UTF-8"))?
                        .to_owned(),
                };
                self.store
                    .reserve_execution(id, &execution)
                    .await
                    .map_err(store_error)?;
                self.job(execution)?
            }
        };
        let lock = self.lock(id);
        let grace = format!("{}s", self.grace.as_secs());
        let db = self.state.join("local.sqlite");
        let mut args = vec![
            Path::new("--socket"),
            &job.socket,
            Path::new("--worker-workspace"),
            &workspace,
            Path::new("--worker-lock"),
            &lock,
            Path::new("--controller-grace"),
            Path::new(&grace),
        ];
        if runtime == LocalRuntime::Libkrun {
            args.extend([Path::new("--libkrun-bundle"), self.runtimes.bundle()?]);
            if self
                .store
                .network_policy(pplx_space_local_store::policy::Target::Sandbox(id))
                .await
                .map_err(store_error)?
                .is_some()
            {
                args.extend([Path::new("--worker-policy-store"), db.as_path()]);
            }
        }
        if on_demand {
            args.push(Path::new("--worker-on-demand"));
        }
        self.leases.allow(id, job.generation).await;
        job.launch(&self.executable, &args).await?;
        self.ready(id, runtime, &job).await
    }

    async fn released(&self, id: PublicSandboxId) -> Result<(), Status> {
        let _guard = ServiceMutex::acquire(
            self.lock(id),
            self.shutdown.child_token(),
            Duration::from_millis(25),
            Some(Duration::from_secs(5)),
        )
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
        Ok(())
    }

    async fn retire(&self, id: PublicSandboxId) -> Result<(), Status> {
        let Some(job) = self.assigned(id).await? else {
            return self.released(id).await;
        };
        let running = job.state().await? == JobState::Running;
        if running {
            job.terminate().await?;
            tokio::time::timeout(Duration::from_secs(20), async {
                while job.state().await? == JobState::Running {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok::<(), Status>(())
            })
            .await
            .map_err(|_| Status::deadline_exceeded("worker has not finished shutting down"))??;
        }
        let clean = tokio::fs::try_exists(job.socket.with_extension("clean"))
            .await
            .map_err(io_error)?;
        job.unregister().await?;
        self.released(id).await?;
        crate::libkrun::unlink_sockets(&job.socket)
            .await
            .map_err(io_error)?;
        job.remove_files().await?;
        self.store
            .retire_execution(id, job.generation)
            .await
            .map_err(store_error)?;
        self.leases.forget(job.generation).await;
        if running && !clean {
            return Err(Status::failed_precondition(
                "worker exited without confirming a clean shutdown",
            ));
        }
        Ok(())
    }

    async fn converge(&mut self, op: &Operation) -> Result<(), Status> {
        let result = match op.kind {
            OperationKind::CreateSandbox | OperationKind::StartSandbox => {
                let record = self
                    .store
                    .sandbox(op.sandbox_id)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| Status::internal("operation has no sandbox record"))?;
                let runtime = self.binding(&record)?;
                async {
                    if op.kind == OperationKind::CreateSandbox {
                        self.prepare(op.sandbox_id, runtime).await?;
                        if record.activation_mode == ActivationMode::ExecOnDemand {
                            return Ok(SandboxLifecycleState::Other("ready".into()));
                        }
                        if !op.autostart {
                            return Ok(SandboxLifecycleState::Other("created".into()));
                        }
                    }
                    self.activate(op.sandbox_id, runtime, op.id, false).await?;
                    Ok(SandboxLifecycleState::Running)
                }
                .await
            }
            OperationKind::StopSandbox => self
                .retire(op.sandbox_id)
                .await
                .map(|_| SandboxLifecycleState::Stopped),
            OperationKind::DeleteSandbox => match self.retire(op.sandbox_id).await {
                Err(error) => Err(error),
                Ok(()) => {
                    let path = self.workspace(op.sandbox_id);
                    match tokio::fs::symlink_metadata(&path).await {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            Ok(SandboxLifecycleState::Deleted)
                        }
                        Err(e) => Err(io_error(e)),
                        Ok(_) => match private_directory(&path, false).await {
                            Err(e) => Err(e),
                            Ok(()) => tokio::fs::remove_dir_all(path)
                                .await
                                .map(|_| SandboxLifecycleState::Deleted)
                                .map_err(io_error),
                        },
                    }
                }
            },
            _ => Err(Status::invalid_argument("unsupported local operation")),
        };
        if self.shutdown.is_cancelled() {
            return Ok(());
        } // replay durable intent on next startup
        match result {
            Ok(state) => self.store.finish(op, state, None).await,
            Err(error) => {
                self.store
                    .finish(op, SandboxLifecycleState::Failed, Some(error.message()))
                    .await
            }
        }
        .map_err(store_error)
    }

    async fn inspect(
        &mut self,
        id: PublicSandboxId,
        adoption_budget: Duration,
    ) -> Result<Sandbox, Status> {
        let mut record = self
            .store
            .sandbox(id)
            .await
            .map_err(store_error)?
            .filter(|s| s.state != SandboxLifecycleState::Deleted)
            .ok_or_else(|| Status::not_found("sandbox does not exist"))?;
        if ready_workspace(&record) {
            // Only the supervisor is transient. Losing it never stops its workspace.
            if let Some(job) = self.assigned(id).await?
                && job.state().await? != JobState::Running
            {
                self.retire(id).await?;
            }
            return Ok(record);
        }
        if matches!(
            record.state,
            SandboxLifecycleState::Running | SandboxLifecycleState::Failed
        ) {
            let job = self.assigned(id).await?;
            let alive = match &job {
                Some(job) if record.state == SandboxLifecycleState::Running => {
                    self.observed_state(job, adoption_budget).await? == JobState::Running
                }
                Some(job) => job.state().await? == JobState::Running,
                None => false,
            };
            if !alive
                && let Some(job) = job
                && job.expired_cleanly().await?
            {
                // Admit before consuming the receipt. A controller crash during
                // cleanup replays this normal stop rather than losing its reason.
                let key = IdempotencyKey::parse_header(uuid::Uuid::now_v7().to_string().as_bytes())
                    .map_err(|e| Status::internal(e.to_string()))?;
                let op = self
                    .store
                    .admit(
                        OperationKind::StopSandbox,
                        id,
                        None,
                        &key,
                        &format!("controller_grace_expired:{}", job.generation),
                    )
                    .await
                    .map_err(store_error)?;
                tracing::info!(%id,generation=%job.generation,"reconciling confirmed controller-grace stop");
                self.converge(&op).await?;
                record = self
                    .store
                    .sandbox(id)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| Status::internal("sandbox missing after stop"))?;
            } else if !alive && record.state == SandboxLifecycleState::Running {
                self.store
                    .record_worker_failure(id)
                    .await
                    .map_err(store_error)?;
                record.state = SandboxLifecycleState::Failed;
            }
        }
        Ok(record)
    }

    async fn get_sandbox(
        &mut self,
        id: PublicSandboxId,
        include_processes: bool,
    ) -> Result<proto::Sandbox, Status> {
        let (record, confirmed) = match self.inspect(id, Duration::from_secs(1)).await {
            Ok(record) => (record, true),
            Err(e) if e.code() == tonic::Code::Unavailable => (
                self.store
                    .sandbox(id)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| Status::not_found("sandbox does not exist"))?,
                false,
            ),
            Err(e) => return Err(e),
        };
        let workspace = self.workspace(id);
        let path = match self.binding(&record)? {
            LocalRuntime::Seatbelt => workspace,
            LocalRuntime::Libkrun => workspace.join(crate::libkrun::ROOT_DISK),
        };
        let running_processes = if include_processes && confirmed {
            match self.process_snapshot(&record).await {
                Ok(snapshot) => Some(snapshot),
                Err(e) => {
                    tracing::debug!(%id,%e,"process snapshot unavailable");
                    None
                }
            }
        } else {
            None
        };
        let worker = self.leases.worker(id).await;
        Ok(proto::Sandbox {
            host_path: path.into_os_string().into_string().ok(),
            running_processes,
            ..sandbox(record, worker.as_deref(), true)
        })
    }

    async fn process_snapshot(&self, record: &Sandbox) -> Result<proto::ProcessSnapshot, Status> {
        let mut processes = Vec::new();
        if let Some(job) = self.assigned(record.id).await? {
            if self
                .observed_state(&job, Duration::from_millis(150))
                .await?
                != JobState::Running
            {
                return Err(Status::unavailable("assigned worker not live"));
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                let mut stream = Self::connect(&job).await?.list_processes(
                    pplx_space_spaced_guest_protocol::proto::operations::ListProcessesRequest::default()
                ).await?.into_inner();
                while let Some(p) = stream.message().await? {
                    processes.push(proto::RunningProcess {process_id:p.process_id, pid:(p.pid!=0).then_some(p.pid), argv:p.command});
                }
                Ok::<(),Status>(())
            }).await.map_err(|_| Status::unavailable("process snapshot timed out"))??;
        } else if !ready_workspace(record)
            && !matches!(record.state.as_str(), "created" | "stopped")
        {
            return Err(Status::unavailable("no verified process endpoint"));
        }
        processes.sort_unstable_by(|a, b| a.process_id.cmp(&b.process_id));
        Ok(proto::ProcessSnapshot { processes })
    }

    async fn connect(job: &Job) -> Result<ProcessClient, Status> {
        let channel = tokio::time::timeout(
            Duration::from_secs(2),
            pplx_space_common_grpc::connect_uds_channel("space-local-worker", &job.socket),
        )
        .await
        .map_err(|_| Status::unavailable("worker connection timed out"))?
        .map_err(|e| Status::unavailable(e.to_string()))?;
        Ok(ProcessClient::new(channel))
    }

    async fn route(&mut self, id: PublicSandboxId, start: bool) -> Result<Route, Status> {
        let record = self.inspect(id, Duration::from_secs(1)).await?;
        let runtime = self.binding(&record)?;
        let dispatch = if ready_workspace(&record) && start {
            let guard = crate::idle::dispatch(&self.lock(id)).await?;
            self.activate(id, runtime, OperationId::new(), true).await?;
            Some(guard)
        } else {
            if !ready_workspace(&record) && record.state != SandboxLifecycleState::Running {
                return Err(Status::failed_precondition(
                    "sandbox is not running; start it before exec",
                ));
            }
            None
        };
        let job = self
            .assigned(id)
            .await?
            .ok_or_else(|| Status::not_found("no worker retains this execution"))?;
        if self.observed_state(&job, Duration::from_secs(1)).await? != JobState::Running {
            return Err(Status::unavailable("assigned worker is not live"));
        }
        Ok(Route {
            client: Self::connect(&job).await?,
            workspace: self.workspace(id),
            runtime,
            dispatch,
        })
    }

    async fn resolve_ssh(
        &mut self,
        id: PublicSandboxId,
    ) -> Result<proto::ResolveSshEndpointResponse, Status> {
        use std::os::unix::fs::FileTypeExt;
        let record = self.inspect(id, Duration::from_secs(1)).await?;
        if self.binding(&record)? != LocalRuntime::Libkrun {
            return Err(Status::failed_precondition(
                "SSH requires a libkrun guest; Seatbelt has no SSH server",
            ));
        }
        if record.state != SandboxLifecycleState::Running {
            return Err(Status::failed_precondition(
                "sandbox is not running; start it before SSH",
            ));
        }
        let job = self
            .assigned(id)
            .await?
            .ok_or_else(|| Status::unavailable("no current activation"))?;
        let endpoint = job.socket.with_extension("ssh");
        if !tokio::fs::try_exists(self.workspace(id).join(crate::libkrun::SSH_AUTH))
            .await
            .map_err(io_error)?
        {
            return Err(Status::failed_precondition(
                "disk has no SSH provisioning; create a sandbox from an SSH-capable bundle",
            ));
        }
        if !tokio::fs::symlink_metadata(&endpoint)
            .await
            .is_ok_and(|m| m.file_type().is_socket())
        {
            return Err(Status::unavailable(
                "current VM activation has no SSH socket; check its runtime bundle",
            ));
        }
        Ok(proto::ResolveSshEndpointResponse {
            unix_socket: endpoint
                .into_os_string()
                .into_string()
                .map_err(|_| Status::internal("non-UTF-8 SSH socket"))?,
        })
    }

    async fn serve(&mut self, mut receiver: mpsc::Receiver<Request>) -> Result<(), Status> {
        let mut retry = tokio::time::interval(Duration::from_millis(500));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let request = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = retry.tick(), if !self.recheck.is_empty() => {
                    if let Some(id)=self.recheck.pop_front() {
                        match self.inspect(id,Duration::ZERO).await {
                            Err(e) if e.code()==tonic::Code::Unavailable=>self.recheck.push_back(id),
                            Err(e) if e.code()!=tonic::Code::NotFound=>tracing::warn!(%id,%e,"could not reconcile worker"),
                            _=>{}
                        }
                    }
                    retry.reset(); // Always leave time to serve requests between probes.
                    continue;
                }
                request = receiver.recv() => match request { Some(request) => request, None => break },
            };
            match request {
                Request::Mutate {
                    kind,
                    id,
                    create,
                    autostart,
                    key,
                    fingerprint,
                    reply,
                } => {
                    if matches!(
                        kind,
                        OperationKind::StartSandbox | OperationKind::StopSandbox
                    ) {
                        match self.store.sandbox(id).await {
                            Err(e) => {
                                let _ = reply.send(Err(store_error(e)));
                                continue;
                            }
                            Ok(Some(r))
                                if r.activation_mode == ActivationMode::ExecOnDemand
                                    && r.state != SandboxLifecycleState::Deleted =>
                            {
                                let _ = reply.send(Err(Status::failed_precondition("start and stop are unsupported for an exec-on-demand workspace; use exec or delete")));
                                continue;
                            }
                            _ => {}
                        }
                    }
                    match self
                        .store
                        .admit(
                            kind,
                            id,
                            create.as_ref().map(|spec| CreateIntent {
                                activation_mode: spec.mode,
                                network: match (spec.managed, spec.policy.as_deref()) {
                                    (true, Some(p)) => {
                                        pplx_space_local_store::NetworkIntent::Override(p)
                                    }
                                    (true, None) => pplx_space_local_store::NetworkIntent::Inherit,
                                    (false, _) => pplx_space_local_store::NetworkIntent::Offline,
                                },
                                runtime: spec.runtime.as_str(),
                                template: spec.runtime.template(),
                                autostart,
                            }),
                            &key,
                            &fingerprint,
                        )
                        .await
                    {
                        Ok(op) => {
                            let _ = reply.send(Ok(operation_response(op.clone())));
                            if op.state == OperationState::Running {
                                self.converge(&op).await?;
                            }
                        }
                        Err(error) => {
                            let _ = reply.send(Err(store_error(error)));
                        }
                    }
                }
                Request::Inspect {
                    id,
                    include_processes,
                    reply,
                } => {
                    let result = self.get_sandbox(id, include_processes).await;
                    let _ = reply.send(result);
                }
                Request::ResolveSsh { id, reply } => {
                    let _ = reply.send(self.resolve_ssh(id).await);
                }
                Request::Connect { id, start, reply } => {
                    let result = self.route(id, start).await;
                    let _ = reply.send(result);
                }
            }
        }
        Ok(())
    }
}
