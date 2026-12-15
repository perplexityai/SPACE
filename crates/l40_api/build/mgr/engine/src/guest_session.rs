use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use pplx_space_guest_process::{EnvMap, GuestUserName, ProcessCommand};
use pplx_space_host_layout::paths::spaced_host_socket;
use pplx_space_spaced_host_client::{
    SpacedHostClient, SpacedHostClientConfig, StartProcessOptions, proto,
};
use tokio::sync::{OnceCell, mpsc};

use crate::{
    BuildError, GUEST_FLUSH_CMD,
    environment::StepEnvironment,
    ssh::{SshError, SshSession, copy_unpack_command, pack_copy_archive},
};

pub(crate) const BUILDER_TRANSPORT_ENV: &str = "SPACE_BUILDER_TRANSPORT";

const STDIN_CHUNK_SIZE: usize = 64 * 1024;
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(90);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(60);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BuilderTransport {
    Ssh,
    Spaced,
}

pub(crate) fn builder_transport_from_env() -> Result<BuilderTransport, BuildError> {
    parse_builder_transport_with(|name| std::env::var(name).ok())
}

pub(crate) fn parse_builder_transport_with<F>(lookup: F) -> Result<BuilderTransport, BuildError>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(raw) = lookup(BUILDER_TRANSPORT_ENV)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    else {
        return Ok(BuilderTransport::Ssh);
    };

    match raw.to_ascii_lowercase().as_str() {
        "ssh" => Ok(BuilderTransport::Ssh),
        "spaced" => Ok(BuilderTransport::Spaced),
        _ => Err(BuildError::message(format!(
            "invalid {BUILDER_TRANSPORT_ENV} value '{raw}': expected 'ssh' or 'spaced'"
        ))),
    }
}

pub(crate) struct SpacedSession {
    socket_path: PathBuf,
    client: OnceCell<SpacedHostClient>,
}

impl SpacedSession {
    pub(crate) fn new(sandbox_id: &str) -> Self {
        Self {
            socket_path: PathBuf::from(spaced_host_socket(sandbox_id)),
            client: OnceCell::new(),
        }
    }

    async fn connect(&self) -> Result<&SpacedHostClient, SshError> {
        self.client
            .get_or_try_init(|| async {
                let config = SpacedHostClientConfig::new().with_socket_path(&self.socket_path);
                SpacedHostClient::new_with_config(config)
                    .await
                    .map_err(|error| SshError::SpacedConnect(error.to_string()))
            })
            .await
    }

    pub(crate) async fn wait_ready(&self, timeout: Duration) -> Result<(), SshError> {
        println!(
            "Waiting for spaced guest agent on {}...",
            self.socket_path.display()
        );
        let not_ready = || SshError::NotReady {
            host: self.socket_path.display().to_string(),
            timeout_secs: timeout.as_secs(),
        };
        let deadline = tokio::time::Instant::now() + timeout;
        let operation = async {
            let client = loop {
                match self.connect().await {
                    Ok(client) => break client,
                    Err(_) => {
                        let Some(remaining) =
                            deadline.checked_duration_since(tokio::time::Instant::now())
                        else {
                            return Err(not_ready());
                        };
                        tokio::time::sleep(remaining.min(Duration::from_millis(500))).await;
                    }
                }
            };

            let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now())
            else {
                return Err(not_ready());
            };
            client
                .wait_ready(remaining.max(Duration::from_millis(1)))
                .await
                .map_err(|_| not_ready())
        };
        tokio::time::timeout_at(deadline, operation)
            .await
            .map_err(|_| not_ready())??;
        println!("spaced ready.");
        Ok(())
    }

    pub(crate) async fn exec(
        &self,
        command: &str,
        user: &str,
        env: &StepEnvironment<'_>,
    ) -> Result<(), SshError> {
        let client = self.connect().await?;
        let process_command =
            ProcessCommand::new(vec!["/bin/bash".into(), "-c".into(), command.to_string()])
                .map_err(|error| SshError::SpacedRpc(format!("invalid guest command: {error}")))?;
        let guest_user = GuestUserName::parse(user).map_err(|error| {
            SshError::SpacedRpc(format!("invalid guest user '{user}': {error}"))
        })?;
        let env_map = step_env_to_env_map(env)?;

        let mut options = StartProcessOptions::new(process_command);
        options.user = Some(guest_user);
        options.env = env_map;
        options.stdin = false;

        let mut stream = client
            .start_process_stream_with_options(options)
            .await
            .map_err(|status| SshError::SpacedRpc(format!("process start failed: {status}")))?;

        while let Some(event) = stream
            .message()
            .await
            .map_err(|status| SshError::SpacedRpc(format!("process stream failed: {status}")))?
        {
            match event.event {
                Some(proto::process_event::Event::Stdout(output)) => {
                    let mut stdout = std::io::stdout().lock();
                    let _ = stdout.write_all(&output.data);
                    let _ = stdout.flush();
                }
                Some(proto::process_event::Event::Stderr(output)) => {
                    let mut stderr = std::io::stderr().lock();
                    let _ = stderr.write_all(&output.data);
                    let _ = stderr.flush();
                }
                Some(proto::process_event::Event::Exit(exit)) => {
                    return interpret_process_exit(exit);
                }
                Some(
                    proto::process_event::Event::Started(_)
                    | proto::process_event::Event::Connected(_),
                )
                | None => {}
            }
        }

        Err(SshError::SpacedRpc(
            "guest process stream ended without exit event".into(),
        ))
    }

    pub(crate) async fn exchange(
        &self,
        command: &str,
        input: &[u8],
        limit: usize,
    ) -> Result<Vec<u8>, SshError> {
        let client = self.connect().await?;
        let process_command =
            ProcessCommand::new(vec!["/bin/sh".into(), "-c".into(), command.to_string()])
                .map_err(|error| SshError::SpacedRpc(format!("invalid guest command: {error}")))?;
        let guest_user = GuestUserName::parse("root")
            .map_err(|error| SshError::SpacedRpc(format!("invalid guest user 'root': {error}")))?;

        let mut options = StartProcessOptions::new(process_command);
        options.user = Some(guest_user);
        options.stdin = !input.is_empty();
        options.timeout = Some(EXCHANGE_TIMEOUT);

        let operation = async {
            let mut stream = client
                .start_process_stream_with_options(options)
                .await
                .map_err(|status| SshError::SpacedRpc(format!("process start failed: {status}")))?;

            let mut stdout_bytes = Vec::new();
            let mut first_process_id = None;
            if !input.is_empty() {
                let first = stream
                    .message()
                    .await
                    .map_err(|status| {
                        SshError::SpacedRpc(format!("process stream failed: {status}"))
                    })?
                    .ok_or_else(|| {
                        SshError::SpacedRpc(
                            "guest process stream ended before process start".into(),
                        )
                    })?;
                first_process_id = Some(first.process_id);
                if let Some(result) = handle_exchange_event(first.event, &mut stdout_bytes, limit)?
                {
                    return result.map(|()| stdout_bytes);
                }
            }

            let receive = async {
                while let Some(event) = stream.message().await.map_err(|status| {
                    SshError::SpacedRpc(format!("process stream failed: {status}"))
                })? {
                    if let Some(result) =
                        handle_exchange_event(event.event, &mut stdout_bytes, limit)?
                    {
                        result?;
                        return Ok(stdout_bytes);
                    }
                }
                Err(SshError::SpacedRpc(
                    "guest process stream ended without exit event".into(),
                ))
            };

            let Some(process_id) = first_process_id else {
                return receive.await;
            };
            let send_process_id = process_id.clone();
            let send = async move {
                for chunk in input.chunks(STDIN_CHUNK_SIZE) {
                    client
                        .send_input(send_process_id.clone(), chunk.to_vec())
                        .await
                        .map_err(|status| {
                            SshError::SpacedRpc(format!("send_input failed: {status}"))
                        })?;
                }
                client
                    .close_stdin(send_process_id)
                    .await
                    .map_err(|status| {
                        SshError::SpacedRpc(format!("close_stdin failed: {status}"))
                    })?;
                Ok::<(), SshError>(())
            };

            tokio::pin!(send);
            tokio::pin!(receive);
            tokio::select! {
                send_res = &mut send => {
                    match send_res {
                        Ok(()) => receive.await,
                        Err(send_err) => {
                            cleanup_guest_process(client, &process_id).await;
                            Err(send_err)
                        }
                    }
                }
                receive_res = &mut receive => {
                    if receive_res.is_err() {
                        cleanup_guest_process(client, &process_id).await;
                    }
                    receive_res
                }
            }
        };

        tokio::time::timeout(EXCHANGE_TIMEOUT, operation)
            .await
            .map_err(|_| SshError::BoundedOperation)?
    }

    pub(crate) async fn copy(&self, source: &str, dest: &str, user: &str) -> Result<(), SshError> {
        let client = self.connect().await?;
        let unpack = copy_unpack_command(dest);
        let process_command = ProcessCommand::new(vec!["/bin/sh".into(), "-c".into(), unpack])
            .map_err(|error| {
                SshError::SpacedRpc(format!("invalid copy unpack command: {error}"))
            })?;
        let guest_user = GuestUserName::parse(user).map_err(|error| {
            SshError::SpacedRpc(format!("invalid guest user '{user}': {error}"))
        })?;

        let mut options = StartProcessOptions::new(process_command);
        options.user = Some(guest_user);
        options.stdin = true;

        let mut stream = client
            .start_process_stream_with_options(options)
            .await
            .map_err(|status| {
                SshError::SpacedRpc(format!("copy process start failed: {status}"))
            })?;

        let first = stream
            .message()
            .await
            .map_err(|status| SshError::SpacedRpc(format!("copy stream failed: {status}")))?
            .ok_or_else(|| {
                SshError::SpacedRpc("copy process stream ended before process start".into())
            })?;
        let process_id = first.process_id;
        if let Some(proto::process_event::Event::Exit(exit)) = first.event {
            return interpret_process_exit(exit);
        }
        if let Some(proto::process_event::Event::Stderr(output)) = first.event {
            let mut stderr = std::io::stderr().lock();
            let _ = stderr.write_all(&output.data);
            let _ = stderr.flush();
        }

        let (tx, rx) = mpsc::channel::<Vec<u8>>(8);
        let source_path = PathBuf::from(source);
        let pack_handle = tokio::task::spawn_blocking(move || {
            let mut writer = ChannelChunkWriter::new(tx);
            pack_copy_archive(&source_path, &mut writer)?;
            writer.flush()
        });

        let (transfer_result, send_failed) = {
            let send_process_id = process_id.clone();
            let send = async move {
                let mut rx = rx;
                while let Some(chunk) = rx.recv().await {
                    if let Err(status) = client.send_input(send_process_id.clone(), chunk).await {
                        rx.close();
                        drop(rx);
                        return Err(SshError::SpacedRpc(format!(
                            "copy send_input failed: {status}"
                        )));
                    }
                }
                drop(rx);
                client
                    .close_stdin(send_process_id)
                    .await
                    .map_err(|status| {
                        SshError::SpacedRpc(format!("copy close_stdin failed: {status}"))
                    })?;
                Ok::<(), SshError>(())
            };

            let receive = async {
                while let Some(event) = stream.message().await.map_err(|status| {
                    SshError::SpacedRpc(format!("copy stream failed: {status}"))
                })? {
                    match event.event {
                        Some(proto::process_event::Event::Stderr(output)) => {
                            let mut stderr = std::io::stderr().lock();
                            let _ = stderr.write_all(&output.data);
                            let _ = stderr.flush();
                        }
                        Some(proto::process_event::Event::Exit(exit)) => {
                            return interpret_process_exit(exit);
                        }
                        _ => {}
                    }
                }
                Err(SshError::SpacedRpc(
                    "copy process stream ended without exit event".into(),
                ))
            };

            tokio::pin!(send);
            tokio::pin!(receive);
            tokio::select! {
                send_res = &mut send => {
                    match send_res {
                        Ok(()) => (receive.await, false),
                        Err(send_err) => {
                            cleanup_guest_process(client, &process_id).await;
                            (Err(send_err), true)
                        }
                    }
                }
                receive_res = &mut receive => {
                    if receive_res.is_err() {
                        cleanup_guest_process(client, &process_id).await;
                    }
                    (receive_res, false)
                }
            }
        };

        let pack_result = pack_handle
            .await
            .map_err(|error| SshError::CopyPayload(format!("copy packer task failed: {error}")))?;
        if send_failed {
            return transfer_result;
        }
        if let Err(pack_err) = pack_result {
            if pack_err.kind() != std::io::ErrorKind::BrokenPipe {
                return Err(SshError::CopyIo(pack_err));
            }
            return match transfer_result {
                Err(transfer_err) => Err(transfer_err),
                Ok(()) => Err(SshError::CopyIo(pack_err)),
            };
        }
        transfer_result
    }

    pub(crate) async fn flush(&self) -> Result<(), SshError> {
        let client = self.connect().await?;
        client
            .flush_guest_filesystems(FLUSH_TIMEOUT)
            .await
            .map_err(|status| {
                SshError::SpacedRpc(format!("flush_guest_filesystems failed: {status}"))
            })
    }
}

async fn cleanup_guest_process(client: &SpacedHostClient, process_id: &str) {
    let _ = tokio::time::timeout(CLEANUP_TIMEOUT, async {
        let _ = client.close_stdin(process_id.to_string()).await;
        let _ = client.kill_process(process_id.to_string()).await;
    })
    .await;
}

pub(crate) enum GuestSession {
    Ssh(SshSession),
    Spaced(Box<SpacedSession>),
}

impl GuestSession {
    pub(crate) async fn wait_ready(&self, timeout: Duration) -> Result<(), SshError> {
        match self {
            Self::Ssh(ssh) => ssh.wait_ready(timeout),
            Self::Spaced(spaced) => spaced.wait_ready(timeout).await,
        }
    }

    pub(crate) async fn exec(
        &self,
        command: &str,
        user: &str,
        env: &StepEnvironment<'_>,
    ) -> Result<(), SshError> {
        match self {
            Self::Ssh(ssh) => ssh.exec(command, user, env),
            Self::Spaced(spaced) => spaced.exec(command, user, env).await,
        }
    }

    pub(crate) async fn exchange(
        &self,
        command: &str,
        input: &[u8],
        limit: usize,
    ) -> Result<Vec<u8>, SshError> {
        match self {
            Self::Ssh(ssh) => ssh.exchange(command, input, limit).await,
            Self::Spaced(spaced) => spaced.exchange(command, input, limit).await,
        }
    }

    pub(crate) async fn copy(&self, source: &str, dest: &str, user: &str) -> Result<(), SshError> {
        match self {
            Self::Ssh(ssh) => ssh.copy(source, dest, user),
            Self::Spaced(spaced) => spaced.copy(source, dest, user).await,
        }
    }

    pub(crate) async fn flush(&self) -> Result<(), SshError> {
        match self {
            Self::Ssh(ssh) => ssh.exchange(GUEST_FLUSH_CMD, &[], 0).await.map(|_| ()),
            Self::Spaced(spaced) => spaced.flush().await,
        }
    }
}

fn step_env_to_env_map(env: &StepEnvironment<'_>) -> Result<EnvMap, SshError> {
    if env.is_empty() {
        return Ok(EnvMap::default());
    }
    let map: BTreeMap<_, _> = env.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    EnvMap::new(map).map_err(|error| SshError::SpacedRpc(format!("invalid step env: {error}")))
}

fn handle_exchange_event(
    event: Option<proto::process_event::Event>,
    stdout_bytes: &mut Vec<u8>,
    limit: usize,
) -> Result<Option<Result<(), SshError>>, SshError> {
    match event {
        Some(proto::process_event::Event::Stdout(output)) => {
            if stdout_bytes.len().saturating_add(output.data.len()) > limit {
                return Err(SshError::BoundedOperation);
            }
            stdout_bytes.extend_from_slice(&output.data);
            Ok(None)
        }
        Some(proto::process_event::Event::Stderr(output)) => {
            let mut stderr = std::io::stderr().lock();
            let _ = stderr.write_all(&output.data);
            let _ = stderr.flush();
            Ok(None)
        }
        Some(proto::process_event::Event::Exit(exit)) => Ok(Some(interpret_process_exit(exit))),
        Some(
            proto::process_event::Event::Started(_) | proto::process_event::Event::Connected(_),
        )
        | None => Ok(None),
    }
}

fn interpret_process_exit(exit: proto::ProcessExit) -> Result<(), SshError> {
    match exit.outcome {
        Some(proto::process_exit::Outcome::Exited(exited)) if exited.exit_code == 0 => Ok(()),
        Some(proto::process_exit::Outcome::Exited(exited)) => Err(SshError::SpacedCommandExit {
            exit_code: exited.exit_code,
        }),
        Some(proto::process_exit::Outcome::Signaled(signaled)) => {
            Err(SshError::SpacedCommandSignaled {
                signal: signaled.signal,
            })
        }
        Some(proto::process_exit::Outcome::TimedOut(_)) => Err(SshError::SpacedCommandTimedOut),
        Some(proto::process_exit::Outcome::Unknown(_)) | None => Err(SshError::SpacedRpc(
            "guest process exited with unknown outcome".into(),
        )),
    }
}

struct ChannelChunkWriter {
    tx: mpsc::Sender<Vec<u8>>,
    buf: Vec<u8>,
}

impl ChannelChunkWriter {
    fn new(tx: mpsc::Sender<Vec<u8>>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(STDIN_CHUNK_SIZE),
        }
    }

    fn send_buf(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(STDIN_CHUNK_SIZE));
        self.tx.blocking_send(chunk).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "copy stdin channel closed")
        })
    }
}

impl Write for ChannelChunkWriter {
    fn write(&mut self, mut data: &[u8]) -> std::io::Result<usize> {
        let total = data.len();
        while !data.is_empty() {
            let space = STDIN_CHUNK_SIZE.saturating_sub(self.buf.len());
            let take = space.min(data.len());
            let Some((head, tail)) = data.split_at_checked(take) else {
                break;
            };
            self.buf.extend_from_slice(head);
            data = tail;
            if self.buf.len() == STDIN_CHUNK_SIZE {
                self.send_buf()?;
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.send_buf()
    }
}
