use super::*;
use futures_util::StreamExt;
use pplx_space_guest_process::{GuestUserName, ProcessId};
use pplx_space_policy_decision::{Action, Decision};
use pplx_space_spaced_guest_execution::{ExecutionService, ExecutionServiceConfig};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    ConnectProcessRequest, SendSignalRequest, StartRequest, process_event::Event,
    process_exit::Outcome, process_server::Process as ProcessApi,
};
use tokio_util::sync::CancellationToken;
use tonic::Request;

// Never hand the direct service, filesystem or attached command builder to callers.
pub(super) struct Engine {
    gateway: Option<network::Gateway>,
    service: ExecutionService,
    pub(super) shutdown: CancellationToken,
}

impl Engine {
    pub(super) async fn open(record: &Record) -> Result<Self> {
        if !cfg!(target_os = "macos") {
            return Err(Error::Unsupported);
        }
        tokio::fs::metadata("/usr/bin/sandbox-exec").await?;
        for path in &record.context.programs {
            if !path.is_absolute()
                || path.to_str().is_none()
                || tokio::fs::canonicalize(path).await? != *path
                || !tokio::fs::metadata(path).await?.is_file()
                || path.starts_with(&record.path)
            {
                return Err(Error::Denied);
            }
        }
        let user = tokio::task::spawn_blocking(|| {
            nix::unistd::User::from_uid(nix::unistd::Uid::current())
                .ok()
                .flatten()
                .and_then(|user| GuestUserName::parse(user.name).ok())
        })
        .await
        .map_err(|_| Error::Interrupted)?
        .ok_or(Error::Denied)?;
        record.context.check()?;
        let shutdown = CancellationToken::new();
        let cancel_on_error = shutdown.clone().drop_guard();
        let gateway = match &record.context.network {
            None => None,
            Some(route) => Some(network::Gateway::open(route, shutdown.clone()).await?),
        };
        record.context.check()?;
        let service = ExecutionService::with_config(
            shutdown.clone(),
            ExecutionServiceConfig {
                default_operation_user: user,
                #[cfg(target_os = "macos")]
                own_process_groups: true,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Execution)?;
        cancel_on_error.disarm();
        let timer = shutdown.clone();
        let expires = record.context.expires;
        tokio::spawn(async move {
            loop {
                let Ok(left) = expires.duration_since(SystemTime::now()) else {
                    timer.cancel();
                    break;
                };
                tokio::select! {
                    () = timer.cancelled() => break,
                    () = tokio::time::sleep(left.min(std::time::Duration::from_secs(1))) => (),
                }
            }
        });
        Ok(Self {
            service,
            shutdown,
            gateway,
        })
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        self.shutdown.cancel();
        if let Some(gateway) = &self.gateway {
            gateway.drain().await;
        }
        self.service.drain().await.map_err(|_| Error::Cleanup)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl Record {
    fn service(&self) -> Result<&ExecutionService> {
        self.context.check()?;
        if self.state != State::Running {
            return Err(Error::State(self.state));
        }
        self.engine
            .as_ref()
            .map(|e| &e.service)
            .ok_or(Error::Unsupported)
    }

    fn seatbelt(&self, argv: Vec<String>, helper: Option<&str>) -> Result<Vec<String>> {
        if helper.is_none()
            && self
                .paths()?
                .evaluate(Action::Execute, argv.first().ok_or(Error::Denied)?)
                != Decision::Allow
        {
            return Err(Error::Denied);
        }
        let mut profile = String::from(
            r#"(version 1)
(deny default)
(import "dyld-support.sb")
(allow mach-bootstrap syscall* process-fork sysctl-read)
(deny syscall-unix (syscall-number SYS_setsid) (syscall-number SYS_setpgid))
(allow file-read* file-map-executable (subpath "/usr/lib") (subpath "/System/Library"))
(allow file-read* file-write-data (literal "/dev/null"))
(allow file-read* file-write* (subpath (param "WORK")))
"#,
        );
        let mut command = vec![
            "/usr/bin/sandbox-exec".into(),
            "-D".into(),
            format!("WORK={}", self.path.display()),
        ];
        let helpers = helper.map(PathBuf::from);
        let programs = match &helpers {
            Some(tool) => std::slice::from_ref(tool),
            None => self.context.programs.as_slice(),
        };
        for (i, program) in programs.iter().enumerate() {
            command.extend(["-D".into(), format!("P{i}={}", program.display())]);
            profile.push_str(&format!(
                "(allow process-exec file-read* file-map-executable (literal (param \"P{i}\")))\n"
            ));
        }
        self.profile_paths(&mut command, &mut profile);
        if helper.is_none()
            && let Some(socket) = self.gateway_socket()
        {
            command.extend(["-D".into(), format!("GATEWAY={socket}")]);
            profile.push_str("(allow network-outbound (literal (param \"GATEWAY\")))\n");
        }
        command.extend(["-p".into(), profile]);
        command.extend(argv);
        Ok(command)
    }
}

#[derive(Default)]
pub struct ExecOptions {
    pub cwd: Option<PathBuf>,
    pub timeout: Option<std::time::Duration>,
}

impl Sandbox {
    /// Spawn one command. Wait for the terminal result: a start only confirms wrapper spawn.
    pub async fn exec(&self, argv: impl IntoIterator<Item = impl Into<String>>) -> Result<Process> {
        self.exec_with(argv, ExecOptions::default()).await
    }

    pub async fn exec_with(
        &self,
        argv: impl IntoIterator<Item = impl Into<String>>,
        options: ExecOptions,
    ) -> Result<Process> {
        let mut argv: Vec<String> = argv.into_iter().map(Into::into).collect();
        let record = self.record.lock().await;
        let tool = argv.first_mut().ok_or(Error::Denied)?;
        if !tool.contains('/') {
            let mut paths = record
                .context
                .programs
                .iter()
                .filter(|p| p.file_name().and_then(|n| n.to_str()) == Some(tool.as_str()));
            let path = paths.next().ok_or(Error::Denied)?;
            if paths.next().is_some() {
                return Err(Error::Denied);
            }
            *tool = path.to_str().ok_or(Error::Denied)?.into();
        }
        record.spawn(argv, None, false, options).await
    }

    pub async fn read_file(&self, path: &std::path::Path) -> Result<Vec<u8>> {
        self.file_operation(path, None).await
    }

    pub async fn write_file(&self, path: &std::path::Path, data: Vec<u8>) -> Result<()> {
        if data.len() > 64 * 1024 {
            return Err(Error::Unsupported);
        }
        self.file_operation(path, Some(data)).await.map(drop)
    }

    // Use a fixed, confined helper rather than the parent's unrestricted file
    // API. Seatbelt checks the actual open, including symlinks and renames.
    async fn file_operation(
        &self,
        path: &std::path::Path,
        data: Option<Vec<u8>>,
    ) -> Result<Vec<u8>> {
        use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
            CloseStdinRequest, SendInputRequest,
        };
        let record = self.record.lock().await;
        let (action, helper) = if data.is_some() {
            (Action::Write, "/usr/bin/tee")
        } else {
            (Action::Read, "/bin/cat")
        };
        if record.paths()?.evaluate(action, path) != Decision::Allow {
            return Err(Error::Denied);
        }
        let process = record
            .spawn(
                vec![helper.into(), path.to_str().ok_or(Error::Denied)?.into()],
                Some(helper),
                data.is_some(),
                ExecOptions::default(),
            )
            .await?;
        drop(record);
        if let Some(data) = data {
            let process_id = process.id.as_str().to_owned();
            if !data.is_empty() {
                process
                    .service
                    .send_input(Request::new(SendInputRequest {
                        process_id: process_id.clone(),
                        data,
                    }))
                    .await
                    .map_err(|_| Error::Execution)?;
            }
            process
                .service
                .close_stdin(Request::new(CloseStdinRequest { process_id }))
                .await
                .map_err(|_| Error::Execution)?;
        }
        let output = process.wait_with_output().await?;
        if output.exit != Exit::Code(0) {
            return Err(Error::Denied);
        }
        if output.truncated {
            return Err(Error::Unsupported);
        }
        Ok(output.stdout)
    }
}

impl Record {
    fn gateway_socket(&self) -> Option<&str> {
        self.engine
            .as_ref()?
            .gateway
            .as_ref()
            .map(|gateway| gateway.socket.as_str())
    }

    async fn spawn(
        &self,
        argv: Vec<String>,
        helper: Option<&str>,
        stdin: bool,
        options: ExecOptions,
    ) -> Result<Process> {
        let cwd = options.cwd.as_ref().unwrap_or(&self.path);
        if options.cwd.is_some()
            && (self.paths()?.evaluate(Action::Read, cwd) != Decision::Allow
                || tokio::fs::canonicalize(cwd).await? != *cwd
                || !tokio::fs::metadata(cwd).await?.is_dir())
        {
            return Err(Error::Denied);
        }
        let home = self.path.to_str().ok_or(Error::Denied)?;
        let path = std::env::join_paths(self.context.programs.iter().filter_map(|p| p.parent()))
            .map_err(|_| Error::Denied)?
            .into_string()
            .map_err(|_| Error::Denied)?;
        let service = self.service()?;
        let id = ProcessId::new();
        let mut request = StartRequest {
            command: self.seatbelt(argv, helper)?,
            cwd: Some(cwd.to_str().ok_or(Error::Denied)?.to_owned()),
            env: [
                ("HOME".into(), home.into()),
                ("TMPDIR".into(), home.into()),
                ("PATH".into(), path),
            ]
            .into_iter()
            .collect(),
            timeout: options
                .timeout
                .map(TryInto::try_into)
                .transpose()
                .map_err(|_| Error::Denied)?,
            stdin,
            process_id: Some(id.as_str().to_owned()),
            idempotency_key: Some(Uuid::now_v7().to_string()),
            clean_env: true,
            ..Default::default()
        };
        if helper.is_none()
            && let Some(socket) = self.gateway_socket()
        {
            request
                .env
                .insert("SPACE_EGRESS_SOCKET".into(), socket.into());
        }
        let stream = service
            .start(Request::new(request))
            .await
            .map_err(|_| Error::Execution)?
            .into_inner();
        Ok(Process {
            id,
            service: service.clone(),
            stream,
        })
    }
}

impl Sandbox {
    /// Resume at the original journal cursor; never substitute another launch.
    pub async fn reconnect(&self, id: ProcessId, cursor: u64) -> Result<Process> {
        let record = self.record.lock().await;
        let service = record.service()?;
        let stream = service
            .connect_process(Request::new(ConnectProcessRequest {
                process_id: id.as_str().to_owned(),
                output_cursor: Some(cursor),
                ..Default::default()
            }))
            .await
            .map_err(|_| Error::Execution)?
            .into_inner();
        Ok(Process {
            id,
            service: service.clone(),
            stream,
        })
    }
}

pub struct Process {
    id: ProcessId,
    service: ExecutionService,
    stream: <ExecutionService as ProcessApi>::StartStream,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Exit {
    Code(i32),
    Signaled,
    TimedOut,
    Unknown,
}

#[derive(Debug)]
pub struct Output {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit: Exit,
    pub truncated: bool,
}

impl Process {
    pub fn id(&self) -> &ProcessId {
        &self.id
    }

    pub async fn kill(&self) -> Result<()> {
        self.service
            .send_signal(Request::new(SendSignalRequest {
                process_id: self.id.as_str().to_owned(),
                signal: 9,
            }))
            .await
            .map_err(|_| Error::Execution)?;
        Ok(())
    }

    /// Drain both streams through exit, retaining up to 1 MiB per stream.
    pub async fn wait_with_output(mut self) -> Result<Output> {
        let mut output = Output {
            stdout: vec![],
            stderr: vec![],
            exit: Exit::Unknown,
            truncated: false,
        };
        while let Some(event) = self.stream.next().await {
            let (dest, data) = match event.map_err(|_| Error::Execution)?.event {
                Some(Event::Stdout(chunk)) => (&mut output.stdout, chunk.data),
                Some(Event::Stderr(chunk)) => (&mut output.stderr, chunk.data),
                Some(Event::Exit(exit)) => {
                    output.exit = match exit.outcome {
                        Some(Outcome::Exited(e)) => Exit::Code(e.exit_code),
                        Some(Outcome::Signaled(_)) => Exit::Signaled,
                        Some(Outcome::TimedOut(_)) => Exit::TimedOut,
                        _ => Exit::Unknown,
                    };
                    return Ok(output);
                }
                _ => continue,
            };
            let keep = data.len().min(1024 * 1024 - dest.len());
            output.truncated |= keep != data.len();
            dest.extend(data.into_iter().take(keep));
        }
        Err(Error::Interrupted)
    }
}
