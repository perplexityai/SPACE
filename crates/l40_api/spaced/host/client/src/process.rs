//! Process calls: start, reconnect, list, signals, input, PTY resize and kill.

use super::*;

pub(super) const PROCESS_LIST_MAX_RECORDS: usize = 128;

pub(super) const PROCESS_LIST_MAX_ENCODED_BYTES: usize = 4 * 1024 * 1024;

pub(super) const PROCESS_LIST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub(super) fn connect_process_request(
    process_id: &ProcessId,
    timeout: Option<ReadyTimeout>,
    output_cursor: Option<u64>,
    resume_from_oldest_retained: bool,
) -> ConnectProcessRequest {
    ConnectProcessRequest {
        process_id: process_id.as_str().to_string(),
        timeout: timeout.map(proto_duration),
        output_cursor,
        resume_from_oldest_retained,
    }
}

/// The request that launches what `options` describe.
fn start_request(options: StartProcessOptions) -> Result<StartRequest, tonic::Status> {
    if let Some(limits) = options
        .confinement
        .as_ref()
        .and_then(|policy| policy.limits.as_ref())
    {
        limits.validate()?;
    }
    let timeout = options
        .timeout
        .map(ReadyTimeout::new)
        .transpose()
        .map_err(invalid_argument_status)?;
    Ok(StartRequest {
        confinement: options.confinement,
        command: Pii::new(&options.command).expose_pii().argv().to_vec(),
        cwd: options.cwd.map(|cwd| cwd.expose().to_string()),
        env: proto_env(&options.env),
        user: options.user.map(|user| user.as_str().to_string()),
        timeout: timeout.map(proto_duration),
        background: options.background,
        idempotency_key: proto_idempotency_key(options.idempotency_key),
        tag: options.tag,
        stdin: options.stdin,
        pty: options.pty,
        clean_env: options.clean_env,
        process_id: options.process_id.map(|process_id| process_id.to_string()),
    })
}

impl SpacedHostClient {
    /// Records a process without launching it and returns the ID the guest
    /// gave it. `options` name neither a process ID nor an idempotency key:
    /// the ID is the record's only name. Sent once, because a repeat would
    /// leave a second record; a create whose answer is lost is created again,
    /// and the record nobody starts expires.
    pub async fn create_process(
        &self,
        options: StartProcessOptions,
    ) -> Result<ProcessId, tonic::Status> {
        let request = proto::CreateProcessRequest {
            process: Some(start_request(options)?),
        };
        let created = self.process.clone().create_process(request).await?;
        ProcessId::parse(created.into_inner().process_id).map_err(invalid_argument_status)
    }

    /// Launches the process `create_process` recorded and streams its events.
    /// Sent once. A failure does not say whether the command ran:
    /// `inspect_process` does. ALREADY_EXISTS means it was launched: connect
    /// to it. UNAVAILABLE says neither whether the request reached the guest
    /// nor whether the command ran: inspect the same ID before deciding.
    /// FAILED_PRECONDITION means the record is closed, or only its ID is kept.
    pub async fn start_created_process_stream(
        &self,
        process_id: &ProcessId,
    ) -> Result<tonic::Streaming<proto::ProcessEvent>, tonic::Status> {
        let request = proto::StartCreatedProcessRequest {
            process_id: process_id.to_string(),
        };
        self.process
            .clone()
            .start_created_process(request)
            .await
            .map(Response::into_inner)
    }

    /// Where a created process stands, without changing it.
    pub async fn inspect_process(
        &self,
        process_id: &ProcessId,
    ) -> Result<proto::InspectProcessResponse, tonic::Status> {
        pplx_space_spaced_client::retry_status(
            "spaced host",
            "process_inspect",
            self.config.command_retry_policy,
            || {
                let mut client = self.process.clone();
                let request = proto::InspectProcessRequest {
                    process_id: process_id.to_string(),
                };
                async move {
                    client
                        .inspect_process(request)
                        .await
                        .map(Response::into_inner)
                }
            },
        )
        .await
    }

    pub async fn start_process_stream_with_options(
        &self,
        mut options: StartProcessOptions,
    ) -> Result<tonic::Streaming<proto::ProcessEvent>, tonic::Status> {
        if options.idempotency_key.is_none() {
            options.idempotency_key = Some(
                IdempotencyKey::parse(uuid::Uuid::now_v7().to_string())
                    .map_err(invalid_argument_status)?,
            );
        }
        let request = start_request(options)?;
        pplx_space_spaced_client::retry_status(
            "spaced host",
            "process_start",
            self.config.command_retry_policy,
            || {
                let mut client = self.process.clone();
                let request = request.clone();
                async move { client.start(request).await.map(Response::into_inner) }
            },
        )
        .await
    }

    pub async fn connect_process_stream_with_cursor(
        &self,
        process_id: String,
        timeout: Option<std::time::Duration>,
        output_cursor: Option<u64>,
        resume_from_oldest_retained: bool,
    ) -> Result<tonic::Streaming<proto::ProcessEvent>, tonic::Status> {
        let process_id = ProcessId::parse(process_id).map_err(invalid_argument_status)?;
        let timeout = timeout
            .map(ReadyTimeout::new)
            .transpose()
            .map_err(invalid_argument_status)?;
        pplx_space_spaced_client::retry_status(
            "spaced host",
            "process_connect",
            self.config.command_retry_policy,
            || {
                let mut client = self.process.clone();
                let process_id = process_id.clone();
                async move {
                    client
                        .connect_process(connect_process_request(
                            &process_id,
                            timeout,
                            output_cursor,
                            resume_from_oldest_retained,
                        ))
                        .await
                        .map(Response::into_inner)
                }
            },
        )
        .await
    }

    /// Running processes, and with `include_exited` also those that have
    /// exited but are still retained. With `process_id`, a guest that
    /// supports the filter lists only that process; an older one lists all.
    pub async fn list_processes(
        &self,
        include_exited: bool,
        process_id: Option<&str>,
    ) -> Result<Vec<proto::ProcessInfo>, tonic::Status> {
        tokio::time::timeout(
            PROCESS_LIST_TIMEOUT,
            pplx_space_spaced_client::retry_status(
                "spaced host",
                "process_list",
                self.config.command_retry_policy,
                || {
                    let mut client = self.process.clone();
                    async move {
                        let mut stream = client
                            .list_processes(ListProcessesRequest {
                                include_exited,
                                process_id: process_id.map(str::to_owned),
                            })
                            .await?
                            .into_inner();
                        let mut processes = Vec::new();
                        let mut encoded_bytes = 0usize;
                        while let Some(process) = stream.message().await? {
                            if processes.len() == PROCESS_LIST_MAX_RECORDS {
                                return Err(tonic::Status::resource_exhausted(
                                    "spaced host returned too many process records",
                                ));
                            }
                            encoded_bytes = encoded_bytes
                                .checked_add(process.encoded_len())
                                .filter(|size| *size <= PROCESS_LIST_MAX_ENCODED_BYTES)
                                .ok_or_else(|| {
                                    tonic::Status::resource_exhausted(
                                        "spaced host process metadata is too large",
                                    )
                                })?;
                            processes.push(process);
                        }
                        Ok(processes)
                    }
                },
            ),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("spaced host process list timed out"))?
    }

    /// Attempts a process signal without automatic replay.
    ///
    /// Use this for security-sensitive control paths where an ambiguous
    /// transport failure must not replay a state-changing request.
    pub async fn send_signal(
        &self,
        process_id: String,
        signal: i32,
    ) -> Result<proto::SendSignalResponse, tonic::Status> {
        let process_id = ProcessId::parse(process_id).map_err(invalid_argument_status)?;
        let signal = ProcessSignal::try_from_i32(signal).map_err(invalid_argument_status)?;
        let mut client = self.process.clone();
        client
            .send_signal(SendSignalRequest {
                process_id: process_id.as_str().to_string(),
                signal: signal.as_i32(),
            })
            .await
            .map(Response::into_inner)
    }

    /// Attempts a process stdin write without replay so an ambiguous failure cannot
    /// duplicate secret input.
    pub async fn send_input(
        &self,
        process_id: String,
        data: Vec<u8>,
    ) -> Result<proto::SendInputResponse, tonic::Status> {
        let mut request = proto::SendInputRequest { process_id, data };
        let process_id = ProcessId::parse(std::mem::take(&mut request.process_id))
            .map_err(invalid_argument_status)?;
        request.process_id = process_id.as_str().to_string();
        let mut client = self.process.clone();
        client.send_input(request).await.map(Response::into_inner)
    }

    /// Attempts to close process stdin without replay so an ambiguous failure cannot
    /// replay process state transitions.
    pub async fn close_stdin(
        &self,
        process_id: String,
    ) -> Result<proto::CloseStdinResponse, tonic::Status> {
        let process_id = ProcessId::parse(process_id).map_err(invalid_argument_status)?;
        let mut client = self.process.clone();
        client
            .close_stdin(proto::CloseStdinRequest {
                process_id: process_id.as_str().to_string(),
            })
            .await
            .map(Response::into_inner)
    }

    pub async fn resize_pty(
        &self,
        process_id: String,
        size: proto::PtySize,
    ) -> Result<proto::ResizePtyResponse, tonic::Status> {
        let process_id = ProcessId::parse(process_id).map_err(invalid_argument_status)?;
        self.call_process("process_resize_pty", |mut client| {
            let process_id = process_id.clone();
            async move {
                client
                    .resize_pty(proto::ResizePtyRequest {
                        process_id: process_id.as_str().to_string(),
                        size: Some(size),
                    })
                    .await
            }
        })
        .await
    }

    /// Attempts to force-stop a process without replay. This is intended for bounded
    /// cleanup after an earlier control request had an ambiguous outcome.
    pub async fn kill_process(
        &self,
        process_id: String,
    ) -> Result<proto::KillResponse, tonic::Status> {
        let process_id = ProcessId::parse(process_id).map_err(invalid_argument_status)?;
        let mut client = self.process.clone();
        client
            .kill(KillRequest {
                process_id: process_id.as_str().to_string(),
            })
            .await
            .map(Response::into_inner)
    }
}
