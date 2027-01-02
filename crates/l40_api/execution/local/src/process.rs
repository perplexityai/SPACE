use super::*;
use futures_util::StreamExt;
use pplx_space_guest_process::{GuestUserName, ProcessId};
use pplx_space_spaced_guest_execution::{ExecutionService, ExecutionServiceConfig};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    ConnectProcessRequest, SendSignalRequest, StartRequest, process_event::Event,
    process_exit::Outcome, process_server::Process as ProcessApi,
};
use tokio_util::sync::CancellationToken;
use tonic::Request;

// Never hand the direct service, filesystem or attached command builder to callers.
pub(super) struct Engine {
    service: ExecutionService,
    shutdown: CancellationToken,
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
        let service = ExecutionService::with_config(
            shutdown.clone(),
            ExecutionServiceConfig {
                default_operation_user: user,
                ..Default::default()
            },
        )
        .map_err(|_| Error::Execution)?;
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
        Ok(Self { service, shutdown })
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        self.shutdown.cancel();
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

    fn seatbelt(&self, argv: Vec<String>) -> Result<Vec<String>> {
        if !self
            .context
            .programs
            .iter()
            .any(|p| p.to_str() == argv.first().map(String::as_str))
        {
            return Err(Error::Denied);
        }
        let mut profile = String::from(
            r#"(version 1)
(deny default)
(import "dyld-support.sb")
(allow mach-bootstrap syscall* process-fork sysctl-read)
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
        for (i, program) in self.context.programs.iter().enumerate() {
            command.extend(["-D".into(), format!("P{i}={}", program.display())]);
            profile.push_str(&format!(
                "(allow process-exec file-read* file-map-executable (literal (param \"P{i}\")))\n"
            ));
        }
        command.extend(["-p".into(), profile]);
        command.extend(argv);
        Ok(command)
    }
}

impl Sandbox {
    /// Spawn one command. Wait for the terminal result: a start only confirms wrapper spawn.
    pub async fn exec(&self, argv: impl IntoIterator<Item = impl Into<String>>) -> Result<Process> {
        let record = self.record.lock().await;
        let service = record.service()?;
        let id = ProcessId::new();
        let request = StartRequest {
            command: record.seatbelt(argv.into_iter().map(Into::into).collect())?,
            cwd: Some(record.path.to_str().ok_or(Error::Denied)?.to_owned()),
            process_id: Some(id.as_str().to_owned()),
            idempotency_key: Some(Uuid::now_v7().to_string()),
            clean_env: true,
            ..Default::default()
        };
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
