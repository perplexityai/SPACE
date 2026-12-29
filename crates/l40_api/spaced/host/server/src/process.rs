use super::*;
use crate::bridge::BridgeGuestOperationBudget;
use crate::protocol::*;
use pplx_space_guest_process::ProcessId;

const MAX_GUEST_PROCESS_INFO_ARGUMENTS: usize = 4_096;
const MAX_GUEST_PROCESS_INFO_ENVIRONMENT: usize = 4_096;
const MAX_GUEST_PROCESS_OUTPUT_BYTES: usize = 64 * 1024;

#[cfg(test)]
mod tests;

impl SpacedHostService {
    pub(super) fn process_grpc_service(
        &self,
    ) -> pplx_space_common_grpc::RequestAdmission<ProcessServer<Self>> {
        use pplx_space_spaced_guest_protocol::process_limits;
        pplx_space_common_grpc::RequestAdmission::new(
            ProcessServer::new(self.clone())
                .max_decoding_message_size(process_limits::MAX_MESSAGE_BYTES),
            self.inner.process_admission.clone(),
            process_limits::PAYLOAD_METHODS,
        )
    }
}

fn map_process_event(event: ProcessEvent) -> Result<ProcessEvent, Status> {
    ProcessId::parse(&event.process_id).map_err(invalid_argument_status)?;
    if matches!(
        &event.event,
        Some(proto::process_event::Event::Stdout(output)
            | proto::process_event::Event::Stderr(output))
            if output.data.len() > MAX_GUEST_PROCESS_OUTPUT_BYTES
    ) {
        return Err(Status::resource_exhausted(
            "guest process output chunk is too large",
        ));
    }
    if let Some(proto::process_event::Event::Exit(exit)) = &event.event
        && exit.outcome.is_none()
    {
        return Err(Status::internal("bridge process exit had no outcome"));
    }
    Ok(event)
}

/// What a guest must offer for the created-process calls.
const CREATED: Requirement =
    Requirement::Operations(&[GuestOperation::Process, GuestOperation::ProcessCreate]);

fn launch_requirement(request: &StartRequest, created: bool) -> Result<Requirement, Status> {
    if let Some(policy) = &request.confinement {
        if policy.expected.is_none() {
            return Err(Status::invalid_argument("expected confinement is required"));
        }
        if let Some(limits) = &policy.limits {
            limits.validate()?;
        }
    }
    Ok(Requirement::Features(
        GuestOperation::Process,
        [
            created.then_some(GuestOperation::ProcessCreate),
            request
                .confinement
                .as_ref()
                .map(|_| GuestOperation::ProcessConfinement),
        ],
    ))
}

#[tonic::async_trait]
impl Process for SpacedHostService {
    type StartStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>>;
    type StartCreatedProcessStream = Self::StartStream;
    type ConnectProcessStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>>;
    type ListProcessesStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessInfo, Status>> + Send>>;

    async fn create_process(
        &self,
        request: Request<CreateProcessRequest>,
    ) -> Result<Response<CreateProcessResponse>, Status> {
        let process = request
            .into_inner()
            .process
            .ok_or_else(|| Status::invalid_argument("process is required"))?;
        let process = bridge_process_start_request(process, self.inner.guest_agent)?;
        let required = launch_requirement(&process, true)?;
        let request = CreateProcessRequest {
            process: Some(process),
        };
        // Sent once: the guest names the record, so a repeat of a create
        // whose answer was lost would leave a second one waiting.
        let response = self
            .call_bridge_guest_process_once(
                "bridge_guest_process_create",
                required,
                BridgeGuestOperationBudget::ProcessControl,
                move |mut client| {
                    let request = request.clone();
                    async move { client.create_process(request).await }
                },
            )
            .await?;
        Ok(Response::new(response))
    }

    async fn start_created_process(
        &self,
        request: Request<StartCreatedProcessRequest>,
    ) -> Result<Response<Self::StartCreatedProcessStream>, Status> {
        let request = request.into_inner();
        ProcessId::parse(&request.process_id).map_err(invalid_argument_status)?;
        // Sent once: a record starts once, so a repeat of a start that
        // reached the guest would report the first attempt's process as
        // already existing.
        let guest_stream = self
            .call_bridge_guest_process_once(
                "bridge_guest_process_start_created",
                CREATED,
                BridgeGuestOperationBudget::ProcessStreamOpen,
                move |mut client| {
                    let request = request.clone();
                    async move {
                        client
                            .start_created_process(request)
                            .await
                            .map_err(pplx_space_rpc_status_protocol::mark_guest_process_error)
                    }
                },
            )
            .await?;
        Ok(Response::new(relay_stream(guest_stream, map_process_event)))
    }

    async fn inspect_process(
        &self,
        request: Request<InspectProcessRequest>,
    ) -> Result<Response<InspectProcessResponse>, Status> {
        let request = request.into_inner();
        ProcessId::parse(&request.process_id).map_err(invalid_argument_status)?;
        let response = self
            .call_bridge_guest_process(
                "bridge_guest_process_inspect",
                CREATED,
                BridgeGuestOperationBudget::ProcessMetadata,
                move |mut client| {
                    let request = request.clone();
                    async move { client.inspect_process(request).await }
                },
            )
            .await?;
        Ok(Response::new(response))
    }

    async fn start(
        &self,
        request: Request<StartRequest>,
    ) -> Result<Response<Self::StartStream>, Status> {
        let request = bridge_process_start_request(request.into_inner(), self.inner.guest_agent)
            .map_err(pplx_space_rpc_status_protocol::mark_guest_process_error)?;
        let required = launch_requirement(&request, false)?;
        let guest_stream = self
            .call_bridge_guest_process(
                "bridge_guest_process_start",
                required,
                BridgeGuestOperationBudget::ProcessStreamOpen,
                move |mut client| {
                    let request = request.clone();
                    async move {
                        client
                            .start(request)
                            .await
                            .map_err(pplx_space_rpc_status_protocol::mark_guest_process_error)
                    }
                },
            )
            .await?;
        Ok(Response::new(relay_stream(guest_stream, map_process_event)))
    }

    async fn connect_process(
        &self,
        request: Request<ConnectProcessRequest>,
    ) -> Result<Response<Self::ConnectProcessStream>, Status> {
        let request = bridge_process_connect_request(request.into_inner())
            .map_err(pplx_space_rpc_status_protocol::mark_guest_process_error)?;
        let guest_stream = self
            .call_bridge_guest_process(
                "bridge_guest_process_connect",
                Requirement::Operations(&[GuestOperation::Process]),
                BridgeGuestOperationBudget::ProcessStreamOpen,
                move |mut client| {
                    let request = request.clone();
                    async move {
                        client
                            .connect_process(request)
                            .await
                            .map_err(pplx_space_rpc_status_protocol::mark_guest_process_error)
                    }
                },
            )
            .await?;
        Ok(Response::new(relay_stream(guest_stream, map_process_event)))
    }

    async fn list_processes(
        &self,
        request: Request<ListProcessesRequest>,
    ) -> Result<Response<Self::ListProcessesStream>, Status> {
        let ListProcessesRequest {
            include_exited,
            process_id,
        } = request.into_inner();
        let guest_stream = self
            .call_bridge_guest_process(
                "bridge_guest_process_list",
            Requirement::Operations(&[GuestOperation::Process]),
                BridgeGuestOperationBudget::ProcessMetadata,
                |mut client| {
                    let process_id = process_id.clone();
                    async move {
                        client
                            .list_processes(
                                pplx_space_spaced_guest_protocol::proto::bridge_guest::ListProcessesRequest {
                                    include_exited,
                                    process_id,
                                },
                            )
                            .await
                    }
                },
            )
            .await?;
        Ok(Response::new(relay_stream(guest_stream, |info| {
            let process_id = ProcessId::parse(info.process_id).map_err(invalid_argument_status)?;
            if info.command.len() > MAX_GUEST_PROCESS_INFO_ARGUMENTS
                || info.env.len() > MAX_GUEST_PROCESS_INFO_ENVIRONMENT
            {
                return Err(Status::resource_exhausted(
                    "guest process metadata has too many elements",
                ));
            }
            Ok(ProcessInfo {
                process_id: process_id.as_str().to_owned(),
                ..info
            })
        })))
    }

    async fn send_signal(
        &self,
        request: Request<SendSignalRequest>,
    ) -> Result<Response<SendSignalResponse>, Status> {
        let request = bridge_process_send_signal_request(request.into_inner())?;
        self.call_bridge_guest_process_once(
            "bridge_guest_process_send_signal",
            Requirement::Operations(&[GuestOperation::Process]),
            BridgeGuestOperationBudget::ProcessControl,
            |mut client| {
                let request = request.clone();
                async move { client.send_signal(request).await }
            },
        )
        .await?;
        Ok(Response::new(SendSignalResponse {}))
    }

    async fn send_input(
        &self,
        request: Request<SendInputRequest>,
    ) -> Result<Response<SendInputResponse>, Status> {
        let request = bridge_process_send_input_request(request.into_inner())?;
        self.call_bridge_guest_process_once(
            "bridge_guest_process_send_input",
            Requirement::InteractiveProcessControl("SendInput"),
            BridgeGuestOperationBudget::ProcessControl,
            |mut client| {
                let request = request.clone();
                async move { client.send_input(request).await }
            },
        )
        .await?;
        Ok(Response::new(SendInputResponse {}))
    }

    async fn close_stdin(
        &self,
        request: Request<CloseStdinRequest>,
    ) -> Result<Response<CloseStdinResponse>, Status> {
        let request = bridge_process_close_stdin_request(request.into_inner())?;
        self.call_bridge_guest_process_once(
            "bridge_guest_process_close_stdin",
            Requirement::InteractiveProcessControl("CloseStdin"),
            BridgeGuestOperationBudget::ProcessControl,
            |mut client| {
                let request = request.clone();
                async move { client.close_stdin(request).await }
            },
        )
        .await?;
        Ok(Response::new(CloseStdinResponse {}))
    }

    async fn resize_pty(
        &self,
        request: Request<ResizePtyRequest>,
    ) -> Result<Response<ResizePtyResponse>, Status> {
        let request = bridge_process_resize_pty_request(request.into_inner())?;
        self.call_bridge_guest_process_once(
            "bridge_guest_process_resize_pty",
            Requirement::InteractiveProcessControl("ResizePty"),
            BridgeGuestOperationBudget::ProcessControl,
            |mut client| {
                let request = request.clone();
                async move { client.resize_pty(request).await }
            },
        )
        .await?;
        Ok(Response::new(ResizePtyResponse {}))
    }

    async fn kill(&self, request: Request<KillRequest>) -> Result<Response<KillResponse>, Status> {
        let request = bridge_process_kill_request(request.into_inner())?;
        self.call_bridge_guest_process_once(
            "bridge_guest_process_kill",
            Requirement::Operations(&[GuestOperation::Process]),
            BridgeGuestOperationBudget::ProcessControl,
            |mut client| {
                let request = request.clone();
                async move { client.send_signal(request).await }
            },
        )
        .await?;
        Ok(Response::new(KillResponse {}))
    }
}
