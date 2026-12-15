use std::pin::Pin;

use crate::proto::{self, local_service_server::LocalService};
use crate::{LocalRuntime, manager, runtimes::Runtimes};
use pplx_space_common_core::types::{ProcessCommand, ProcessId};
use pplx_space_local_store::Store;
use pplx_space_public_api::{IdempotencyKey, OperationId, OperationKind, PublicSandboxId};
use pplx_space_spaced_guest_protocol::proto::operations as process;
use sha2::{Digest, Sha256};
use std::{path::Component, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::Stream;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub(crate) struct LocalApi {
    pub(crate) inventory: crate::grace::Inventory,
    pub(crate) sender: mpsc::Sender<manager::Request>,
    pub(crate) store: Store,
    pub(crate) runtimes: std::sync::Arc<Runtimes>,
    pub(crate) tasks: TaskTracker,
    pub(crate) shutdown: CancellationToken,
}

fn invalid(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}
fn disconnected() -> Status {
    Status::unavailable("local controller is not available")
}

impl LocalApi {
    async fn create(
        &self,
        request: proto::CreateSandboxRequest,
        policy: Option<String>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        let runtime = self.runtimes.select(&request.runtime, &request.template)?;
        use pplx_space_local_store::ActivationMode;
        let mode = match proto::ActivationMode::try_from(request.activation_mode) {
            Ok(proto::ActivationMode::Unspecified | proto::ActivationMode::ExplicitStart) => {
                ActivationMode::ExplicitStart
            }
            Ok(proto::ActivationMode::ExecOnDemand) if runtime.supports_on_demand() => {
                ActivationMode::ExecOnDemand
            }
            _ => {
                return Err(Status::invalid_argument(
                    "unsupported activation mode for selected runtime",
                ));
            }
        };
        let autostart = request
            .autostart
            .unwrap_or(mode == ActivationMode::ExplicitStart);
        if autostart && mode == ActivationMode::ExecOnDemand {
            return Err(Status::invalid_argument(
                "on-demand workspaces do not support autostart",
            ));
        }
        let mut identity = format!("{runtime}:{}", runtime.template());
        if !autostart {
            identity.push_str(":prepare");
        }
        if mode == ActivationMode::ExecOnDemand {
            identity.push_str(":exec_on_demand");
        }
        let managed = runtime == LocalRuntime::Libkrun && self.runtimes.has_packet_gateway();
        if let Some(value) = &policy {
            identity.push_str(":network:");
            identity.push_str(value);
        }
        self.mutate(
            OperationKind::CreateSandbox,
            PublicSandboxId::new(),
            Some(manager::Create {
                runtime,
                mode,
                managed,
                policy,
            }),
            autostart,
            request.idempotency_key,
            &identity,
        )
        .await
    }
    async fn mutate(
        &self,
        kind: OperationKind,
        id: PublicSandboxId,
        create: Option<manager::Create>,
        autostart: bool,
        key: String,
        identity: &str,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        let key = IdempotencyKey::parse_header(key.as_bytes()).map_err(invalid)?;
        let fingerprint: String = Sha256::digest(identity.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        if let Some(spec) = &create
            && let Err(unavailable) = self.runtimes.ready(spec.runtime).and_then(|()| {
                if spec.policy.is_some() && !spec.managed {
                    Err(Status::failed_precondition(
                        "selected runtime bundle cannot enforce a sandbox network policy",
                    ))
                } else {
                    Ok(())
                }
            })
        {
            if let Some(op) = self
                .store
                .replay(kind, &key, &fingerprint)
                .await
                .map_err(manager::store_error)?
            {
                return Ok(Response::new(proto::SandboxOperation {
                    sandbox_id: op.sandbox_id.to_string(),
                    operation: Some(manager::operation(op)),
                }));
            }
            return Err(unavailable);
        }
        let (reply, received) = oneshot::channel();
        self.sender
            .send(manager::Request::Mutate {
                kind,
                id,
                create,
                autostart,
                key,
                fingerprint,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        Ok(Response::new(received.await.map_err(|_| disconnected())??))
    }
    async fn lifecycle(
        &self,
        kind: OperationKind,
        request: proto::SandboxMutationRequest,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        let id: PublicSandboxId = request.sandbox_id.parse().map_err(invalid)?;
        self.mutate(
            kind,
            id,
            None,
            false,
            request.idempotency_key,
            &id.to_string(),
        )
        .await
    }
}

#[tonic::async_trait]
impl LocalService for LocalApi {
    async fn resolve_ssh_endpoint(
        &self,
        request: Request<proto::ResolveSshEndpointRequest>,
    ) -> Result<Response<proto::ResolveSshEndpointResponse>, Status> {
        let id = request.into_inner().sandbox_id.parse().map_err(invalid)?;
        let (reply, received) = oneshot::channel();
        self.sender
            .send(manager::Request::ResolveSsh { id, reply })
            .await
            .map_err(|_| disconnected())?;
        Ok(Response::new(received.await.map_err(|_| disconnected())??))
    }

    async fn list_sandboxes(
        &self,
        _: Request<proto::ListSandboxesRequest>,
    ) -> Result<Response<proto::ListSandboxesResponse>, Status> {
        let records = self.store.sandboxes().await.map_err(manager::store_error)?;
        let workers = self.inventory.snapshot().await;
        let mut sandboxes: Vec<_> = records
            .into_iter()
            .map(|record| {
                let worker = workers.get(&record.id).map(std::sync::Arc::as_ref);
                manager::sandbox(record, worker, false)
            })
            .collect();
        sandboxes.sort_unstable_by(|a, b| a.sandbox_id.cmp(&b.sandbox_id));
        Ok(Response::new(proto::ListSandboxesResponse { sandboxes }))
    }

    async fn create_sandbox(
        &self,
        request: Request<proto::CreateSandboxRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        self.create(request.into_inner(), None).await
    }
    async fn create_sandbox_with_network_policy(
        &self,
        request: Request<proto::CreateSandboxWithNetworkPolicyRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        let r = request.into_inner();
        let policy =
            crate::policy::encode(r.policy.as_ref().ok_or_else(|| invalid("missing policy"))?)?;
        self.create(
            r.create.ok_or_else(|| invalid("missing create request"))?,
            Some(policy),
        )
        .await
    }
    async fn get_network_policy(
        &self,
        request: Request<proto::NetworkPolicyTarget>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        self.policy_view(crate::policy::target(request.get_ref())?)
            .await
            .map(Response::new)
    }
    async fn set_network_policy(
        &self,
        request: Request<proto::SetNetworkPolicyRequest>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        self.change_policy(request.into_inner())
            .await
            .map(Response::new)
    }
    async fn get_sandbox(
        &self,
        request: Request<proto::GetSandboxRequest>,
    ) -> Result<Response<proto::Sandbox>, Status> {
        let req = request.into_inner();
        let id = req.sandbox_id.parse().map_err(invalid)?;
        let (reply, received) = oneshot::channel();
        self.sender
            .send(manager::Request::Inspect {
                id,
                include_processes: req.include_processes,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        Ok(Response::new(received.await.map_err(|_| disconnected())??))
    }
    async fn delete_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        self.lifecycle(OperationKind::DeleteSandbox, request.into_inner())
            .await
    }
    async fn start_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        self.lifecycle(OperationKind::StartSandbox, request.into_inner())
            .await
    }
    async fn stop_sandbox(
        &self,
        request: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        self.lifecycle(OperationKind::StopSandbox, request.into_inner())
            .await
    }
    async fn get_operation(
        &self,
        request: Request<proto::GetOperationRequest>,
    ) -> Result<Response<proto::Operation>, Status> {
        let id: OperationId = request.into_inner().operation_id.parse().map_err(invalid)?;
        let op = self
            .store
            .operation(id)
            .await
            .map_err(manager::store_error)?
            .ok_or_else(|| Status::not_found("operation does not exist"))?;
        Ok(Response::new(manager::operation(op)))
    }
    async fn list_runtimes(
        &self,
        _: Request<proto::ListRuntimesRequest>,
    ) -> Result<Response<proto::ListRuntimesResponse>, Status> {
        Ok(Response::new(proto::ListRuntimesResponse {
            runtimes: self.runtimes.inventory(),
            complete: true,
        }))
    }
    type ExecStream = Pin<Box<dyn Stream<Item = Result<proto::ExecEvent, Status>> + Send>>;
    async fn exec(
        &self,
        request: Request<proto::ExecRequest>,
    ) -> Result<Response<Self::ExecStream>, Status> {
        let request = request.into_inner();
        let id: PublicSandboxId = request.sandbox_id.parse().map_err(invalid)?;
        let command = ProcessCommand::new(request.argv).map_err(invalid)?;
        let timeout = request.timeout_ms.unwrap_or(30_000);
        if timeout == 0 || timeout > 30_000 || request.stdin.len() > 128 * 1024 {
            return Err(Status::invalid_argument(
                "exec requires a 1–30000 ms timeout and at most 128 KiB stdin",
            ));
        }
        let mut env = request.env;
        if env.keys().any(|key| {
            matches!(
                key.as_str(),
                "HOME" | "TMPDIR" | "PATH" | "USER" | "LOGNAME" | "SHELL"
            ) || key.starts_with("DYLD_")
                || key.starts_with("LD_")
        }) {
            return Err(Status::invalid_argument(
                "reserved execution environment variable",
            ));
        }
        let (reply, received) = oneshot::channel();
        self.sender
            .send(manager::Request::Connect {
                id,
                start: true,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        let manager::Route {
            client,
            workspace,
            runtime,
            dispatch,
        } = received.await.map_err(|_| disconnected())??;
        let cwd = request.cwd.unwrap_or_else(|| ".".into());
        let relative = std::path::Path::new(&cwd);
        if relative.is_absolute()
            || relative
                .components()
                .any(|c| matches!(c, Component::ParentDir))
        {
            return Err(Status::invalid_argument(
                "cwd must be relative to the workspace",
            ));
        }
        let vm = runtime == LocalRuntime::Libkrun;
        if vm
            && relative
                .components()
                .any(|part| matches!(part, Component::Normal(_)))
        {
            return Err(Status::invalid_argument(
                "local VM exec supports the guest workspace root only",
            ));
        }
        let workspace = if vm {
            std::path::PathBuf::from("/workspace")
        } else {
            workspace
        };
        let cwd = if vm {
            workspace.join(relative)
        } else {
            tokio::fs::canonicalize(workspace.join(relative))
                .await
                .map_err(invalid)?
        };
        if !cwd.starts_with(&workspace) {
            return Err(Status::invalid_argument("cwd escapes the workspace"));
        }
        env.insert("HOME".into(), workspace.to_string_lossy().into_owned());
        env.insert(
            "TMPDIR".into(),
            workspace.join(".tmp").to_string_lossy().into_owned(),
        );
        env.insert(
            "PATH".into(),
            if vm {
                "/usr/local/bin:/usr/bin:/bin"
            } else {
                "/Library/Developer/CommandLineTools/usr/bin:/usr/bin:/bin:/usr/sbin:/sbin"
            }
            .into(),
        );
        env.insert("LANG".into(), "en_US.UTF-8".into());
        env.insert("PYTHONUNBUFFERED".into(), "1".into());
        let reconnectable = request.process_id.is_some();
        let process_id = request
            .process_id
            .map(ProcessId::parse)
            .transpose()
            .map_err(invalid)?
            .unwrap_or_default()
            .to_string();
        let start = process::StartRequest {
            command: command.argv().to_vec(),
            cwd: Some(cwd.to_string_lossy().into_owned()),
            env,
            timeout: Some(prost_types::Duration {
                seconds: (timeout / 1000) as i64,
                nanos: ((timeout % 1000) * 1_000_000) as i32,
            }),
            process_id: Some(process_id.clone()),
            idempotency_key: Some(uuid::Uuid::now_v7().to_string()),
            stdin: !request.stdin.is_empty(),
            clean_env: true,
            ..Default::default()
        };
        let (sender, receiver) = mpsc::channel(8);
        let shutdown = self.shutdown.clone();
        self.tasks.spawn(async move {
            let _dispatch = dispatch;
            forward_exec(
                client,
                process_id,
                ExecAction::Start {
                    start: Box::new(start),
                    input: request.stdin,
                    reconnectable,
                },
                sender,
                shutdown,
            )
            .await
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
        )))
    }
    type ConnectExecStream = Self::ExecStream;
    async fn connect_exec(
        &self,
        request: Request<proto::ConnectExecRequest>,
    ) -> Result<Response<Self::ConnectExecStream>, Status> {
        let req = request.into_inner();
        let id = req.sandbox_id.parse().map_err(invalid)?;
        let process_id = ProcessId::parse(req.process_id)
            .map_err(invalid)?
            .to_string();
        let (reply, received) = oneshot::channel();
        self.sender
            .send(manager::Request::Connect {
                id,
                start: false,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        let client = received.await.map_err(|_| disconnected())??.client;
        let (sender, receiver) = mpsc::channel(8);
        self.tasks.spawn(forward_exec(
            client,
            process_id,
            ExecAction::Connect(req.output_cursor.unwrap_or(0)),
            sender,
            self.shutdown.clone(),
        ));
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
        )))
    }
}

enum ExecAction {
    Start {
        start: Box<process::StartRequest>,
        input: Vec<u8>,
        reconnectable: bool,
    },
    Connect(u64),
}

async fn forward_exec(
    mut client: manager::ProcessClient,
    process_id: String,
    action: ExecAction,
    sender: mpsc::Sender<Result<proto::ExecEvent, Status>>,
    shutdown: CancellationToken,
) {
    let mut cursor = 0;
    let mut cancel_on_disconnect = false;
    let mut input = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        match action {
            ExecAction::Start {
                start,
                input: bytes,
                reconnectable,
            } => {
                input = bytes;
                let response = client.start(*start).await?;
                cancel_on_disconnect = !reconnectable;
                Ok(response)
            }
            ExecAction::Connect(from) => {
                cursor = from;
                client
                    .connect_process(process::ConnectProcessRequest {
                        process_id: process_id.clone(),
                        output_cursor: Some(from),
                        ..Default::default()
                    })
                    .await
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        Err(Status::deadline_exceeded(
            "worker did not acknowledge exec; outcome unknown",
        ))
    });
    let result = match result {
        Err(error) => Err(error),
        Ok(response) => {
            let mut stream = response.into_inner();
            let mut stdin_client = client.clone();
            let feed = async {
                if input.is_empty() {
                    return Ok(());
                }
                {
                    stdin_client
                        .send_input(process::SendInputRequest {
                            process_id: process_id.clone(),
                            data: input,
                        })
                        .await?;
                }
                match stdin_client
                    .close_stdin(process::CloseStdinRequest {
                        process_id: process_id.clone(),
                    })
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(e) if e.code() == tonic::Code::NotFound => Ok(()),
                    Err(e) => Err(e),
                }
            };
            let pump = async {
                let mut retained = [0usize; 2];
                let mut truncated = false;
                while let Some(event) = stream.message().await? {
                    use process::process_event::Event;
                    if matches!(&event.event, Some(Event::Stdout(_) | Event::Stderr(_))) {
                        cursor += 1;
                    }
                    let event = match event.event {
                        Some(Event::Stdout(output)) => {
                            clip_output(output.data, &mut retained[0], &mut truncated)
                                .map(proto::exec_event::Event::Stdout)
                        }
                        Some(Event::Stderr(output)) => {
                            clip_output(output.data, &mut retained[1], &mut truncated)
                                .map(proto::exec_event::Event::Stderr)
                        }
                        Some(Event::Exit(exit)) => {
                            use process::process_exit::Outcome;
                            let outcome = match exit.outcome {
                                Some(Outcome::Exited(e)) => {
                                    proto::exec_exit::Outcome::ExitCode(e.exit_code)
                                }
                                Some(Outcome::Signaled(e)) => proto::exec_exit::Outcome::Signal(
                                    e.signal.ok_or_else(|| {
                                        Status::internal("process termination signal is unknown")
                                    })?,
                                ),
                                Some(Outcome::TimedOut(_)) => {
                                    proto::exec_exit::Outcome::TimedOut(proto::ExecTimeout {})
                                }
                                _ => {
                                    return Err(Status::internal(
                                        "process exit outcome is unknown",
                                    ));
                                }
                            };
                            return Ok(proto::ExecExit {
                                outcome: Some(outcome),
                                output_truncated: truncated,
                            });
                        }
                        _ => None,
                    };
                    if let Some(event) = event {
                        sender
                            .send(Ok(proto::ExecEvent {
                                event: Some(event),
                                next_output_cursor: Some(cursor),
                            }))
                            .await
                            .map_err(|_| Status::cancelled("exec client disconnected"))?;
                    }
                }
                Err(Status::internal(
                    "process stream ended without an exit result",
                ))
            };
            tokio::select! {
                result = async {
                    let (_, exit) = tokio::try_join!(feed, pump)?;
                    sender.send(Ok(proto::ExecEvent {
                        event: Some(proto::exec_event::Event::Exit(exit)),
                        next_output_cursor: None,
                    })).await.map_err(|_| Status::cancelled("exec client disconnected"))
                } => result,
                _ = sender.closed() => Err(Status::cancelled("exec client disconnected")),
                _ = shutdown.cancelled() => Err(Status::unavailable("deployment shutting down")),
            }
        }
    };
    if let Err(error) = result {
        // The existing spaced supervisor owns group termination and reaping.
        if cancel_on_disconnect && !shutdown.is_cancelled() {
            let _ = tokio::time::timeout(
                Duration::from_secs(3),
                client.send_signal(process::SendSignalRequest {
                    process_id,
                    signal: 9,
                }),
            )
            .await;
        }
        tokio::select! {
            _ = sender.send(Err(error)) => {},
            _ = shutdown.cancelled() => {},
        }
    }
}

fn clip_output(mut data: Vec<u8>, retained: &mut usize, truncated: &mut bool) -> Option<Vec<u8>> {
    let keep = data.len().min((32 * 1024usize).saturating_sub(*retained));
    *truncated |= keep < data.len();
    data.truncate(keep);
    *retained += keep;
    if keep == 0 { None } else { Some(data) }
}

/// The process host has no implicit execution backend. In particular, host
/// process spawning is never a fallback for a missing isolation adapter.
#[cfg(test)]
pub(crate) struct UnconfiguredLocalApi;

#[cfg(test)]
fn sandbox_backend_unavailable() -> Status {
    Status::failed_precondition("no local sandbox backend is configured")
}

#[cfg(test)]
#[tonic::async_trait]
impl LocalService for UnconfiguredLocalApi {
    async fn resolve_ssh_endpoint(
        &self,
        _: Request<proto::ResolveSshEndpointRequest>,
    ) -> Result<Response<proto::ResolveSshEndpointResponse>, Status> {
        Err(sandbox_backend_unavailable())
    }
    async fn create_sandbox_with_network_policy(
        &self,
        _: Request<proto::CreateSandboxWithNetworkPolicyRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    async fn get_network_policy(
        &self,
        _: Request<proto::NetworkPolicyTarget>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    async fn set_network_policy(
        &self,
        _: Request<proto::SetNetworkPolicyRequest>,
    ) -> Result<Response<proto::NetworkPolicyView>, Status> {
        Err(Status::unimplemented("sandbox policy is not configured"))
    }
    type ConnectExecStream = Self::ExecStream;
    async fn connect_exec(
        &self,
        _: Request<proto::ConnectExecRequest>,
    ) -> Result<Response<Self::ConnectExecStream>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn list_sandboxes(
        &self,
        _: Request<proto::ListSandboxesRequest>,
    ) -> Result<Response<proto::ListSandboxesResponse>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn create_sandbox(
        &self,
        _: Request<proto::CreateSandboxRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn get_sandbox(
        &self,
        _: Request<proto::GetSandboxRequest>,
    ) -> Result<Response<proto::Sandbox>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn delete_sandbox(
        &self,
        _: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn start_sandbox(
        &self,
        _: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn stop_sandbox(
        &self,
        _: Request<proto::SandboxMutationRequest>,
    ) -> Result<Response<proto::SandboxOperation>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn get_operation(
        &self,
        _: Request<proto::GetOperationRequest>,
    ) -> Result<Response<proto::Operation>, Status> {
        Err(sandbox_backend_unavailable())
    }

    type ExecStream = Pin<Box<dyn Stream<Item = Result<proto::ExecEvent, Status>> + Send>>;

    async fn exec(
        &self,
        _: Request<proto::ExecRequest>,
    ) -> Result<Response<Self::ExecStream>, Status> {
        Err(sandbox_backend_unavailable())
    }

    async fn list_runtimes(
        &self,
        _: Request<proto::ListRuntimesRequest>,
    ) -> Result<Response<proto::ListRuntimesResponse>, Status> {
        Err(Status::failed_precondition(
            "local runtime discovery is not configured",
        ))
    }
}
