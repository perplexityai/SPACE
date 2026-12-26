//! The protocol on a Unix stream socket: the calling side and the serving
//! side.

use std::fs::Permissions;
use std::io;
use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;

use crate::{after, within};

use super::{
    Answer, Control, ControlError, DEFAULT_MAX_PEERS, DEFAULT_REQUEST_LIMIT, Health,
    MAX_MESSAGE_BYTES, Refusal, Request, RestAnswer, SOCKET_MODE, SealGoOn, SealGoingOn, SealHeld,
    SealHold, SealRefusal, SealSwitch, SealSwitched, decode_answer, decode_request, encode_answer,
    encode_request,
};

/// What came from a peer in the place of one line.
enum Line {
    Whole(Vec<u8>),
    TooLarge,
    Closed,
}

/// Reads one line and never more than one byte past the limit.
async fn read_line(stream: &mut UnixStream) -> io::Result<Line> {
    let mut line = Vec::new();
    let mut limited = BufReader::new(stream).take(MAX_MESSAGE_BYTES as u64 + 1);
    limited.read_until(b'\n', &mut line).await?;
    Ok(if line.len() > MAX_MESSAGE_BYTES {
        Line::TooLarge
    } else if line.last() == Some(&b'\n') {
        Line::Whole(line)
    } else {
        Line::Closed
    })
}

/// The calling side: one connection for each call.
#[derive(Debug, Clone, Copy, Default)]
pub struct SocketControl;

impl SocketControl {
    async fn call(
        socket: &Path,
        request: Request,
        limit: Duration,
    ) -> Result<Answer, ControlError> {
        let exchange = async {
            let mut stream = UnixStream::connect(socket)
                .await
                .map_err(ControlError::Connect)?;
            let line = encode_request(request).map_err(ControlError::Io)?;
            stream.write_all(&line).await.map_err(ControlError::Io)?;
            match read_line(&mut stream).await.map_err(ControlError::Io)? {
                Line::Whole(line) => decode_answer(&line),
                Line::TooLarge => Err(ControlError::TooLarge),
                Line::Closed => Err(ControlError::Closed),
            }
        };
        match within(after(limit), exchange).await {
            Some(Ok(Answer::Refused(refusal))) => Err(ControlError::Refused(refusal)),
            Some(answer) => answer,
            None => Err(ControlError::TimedOut),
        }
    }
}

#[async_trait]
impl Control for SocketControl {
    async fn health(&self, socket: &Path, limit: Duration) -> Result<Health, ControlError> {
        match Self::call(socket, Request::Health, limit).await? {
            Answer::Health(health) => Ok(health),
            _ => Err(ControlError::OtherAnswer),
        }
    }

    async fn stop(&self, socket: &Path, limit: Duration) -> Result<(), ControlError> {
        match Self::call(socket, Request::Stop, limit).await? {
            Answer::Stopped => Ok(()),
            _ => Err(ControlError::OtherAnswer),
        }
    }

    async fn rest(&self, socket: &Path, limit: Duration) -> Result<RestAnswer, ControlError> {
        match Self::call(socket, Request::Rest, limit).await? {
            Answer::Resting { write } => Ok(RestAnswer::Resting { write }),
            Answer::HoldsWrites => Ok(RestAnswer::HoldsWrites),
            _ => Err(ControlError::OtherAnswer),
        }
    }

    async fn seal_hold(
        &self,
        socket: &Path,
        ask: SealHold,
        limit: Duration,
    ) -> Result<Result<SealHeld, SealRefusal>, ControlError> {
        match Self::call(socket, Request::SealHold(ask), limit).await? {
            Answer::SealHeld(held) => Ok(Ok(held)),
            Answer::SealRefused(refusal) => Ok(Err(refusal)),
            _ => Err(ControlError::OtherAnswer),
        }
    }

    async fn seal_switch(
        &self,
        socket: &Path,
        ask: SealSwitch,
        limit: Duration,
    ) -> Result<Result<SealSwitched, SealRefusal>, ControlError> {
        match Self::call(socket, Request::SealSwitch(ask), limit).await? {
            Answer::SealSwitched(switched) => Ok(Ok(switched)),
            Answer::SealRefused(refusal) => Ok(Err(refusal)),
            _ => Err(ControlError::OtherAnswer),
        }
    }

    async fn seal_go_on(
        &self,
        socket: &Path,
        ask: SealGoOn,
        limit: Duration,
    ) -> Result<Result<SealGoingOn, SealRefusal>, ControlError> {
        match Self::call(socket, Request::SealGoOn(ask), limit).await? {
            Answer::SealGoingOn(going) => Ok(Ok(going)),
            Answer::SealRefused(refusal) => Ok(Err(refusal)),
            _ => Err(ControlError::OtherAnswer),
        }
    }
}

/// What the program does with a request. A verb that it does not know is
/// answered with [`Refusal::UnknownVerb`].
#[async_trait]
pub trait ControlHandler: Send + Sync + 'static {
    /// The answer to one request.
    async fn handle(&self, request: Request) -> Answer;
}

/// The settings of [`serve_control`].
#[derive(Debug, Clone, Copy)]
pub struct ServeOptions {
    /// The only user ID whose peers are served.
    pub allowed_uid: u32,
    /// How long a peer has to send its request.
    pub request_limit: Duration,
    /// How many peers are served at once; at least one is.
    pub max_peers: usize,
}

impl ServeOptions {
    /// The settings with the default limits.
    pub fn new(allowed_uid: u32) -> Self {
        Self {
            allowed_uid,
            request_limit: DEFAULT_REQUEST_LIMIT,
            max_peers: DEFAULT_MAX_PEERS,
        }
    }
}

/// Binds the control socket at `path`, with mode [`SOCKET_MODE`] before the
/// call returns. Call it inside a tokio runtime.
///
/// The parent directory must exist. Any socket at the path is removed:
/// the call cannot tell the socket of a program that still runs from a
/// stale one. One program for each path is the caller's to keep. Anything
/// else at the path, such as a file, a directory or a symlink, is an error
/// and stays as it is.
pub fn bind_control(path: &Path) -> io::Result<UnixListener> {
    match std::fs::symlink_metadata(path) {
        Ok(found) if found.file_type().is_socket() => std::fs::remove_file(path)?,
        Ok(_) => {
            let text = "the path holds something that is not a socket";
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, text));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, Permissions::from_mode(SOCKET_MODE))?;
    Ok(listener)
}

/// Serves the protocol on `listener` until the answer to a stop is
/// written; then it returns `Ok`. Dropping the future ends the serving at
/// once, with every peer. An error of the accept ends the serving with
/// that error; what the program does then is the program's matter.
///
/// A peer of another user than [`ServeOptions::allowed_uid`] gets no
/// answer: its connection is closed. So is a peer that sends no whole line
/// within [`ServeOptions::request_limit`].
pub async fn serve_control(
    listener: UnixListener,
    handler: Arc<dyn ControlHandler>,
    options: ServeOptions,
) -> io::Result<()> {
    let max_peers = options.max_peers.max(1);
    let mut peers = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept(), if peers.len() < max_peers => {
                let (stream, _) = accepted?;
                peers.spawn(serve_peer(stream, Arc::clone(&handler), options));
            }
            Some(served) = peers.join_next() => {
                if matches!(served, Ok(true)) {
                    return Ok(());
                }
            }
        }
    }
}

/// Serves one peer. `true` means that the answer to a stop was written.
async fn serve_peer(
    mut stream: UnixStream,
    handler: Arc<dyn ControlHandler>,
    options: ServeOptions,
) -> bool {
    if !stream
        .peer_cred()
        .is_ok_and(|peer| peer.uid() == options.allowed_uid)
    {
        return false;
    }
    let request = match within(after(options.request_limit), read_line(&mut stream)).await {
        Some(Ok(Line::Whole(line))) => decode_request(&line),
        Some(Ok(Line::TooLarge)) => Err(Refusal::TooLarge),
        _ => return false,
    };
    let answer = match request {
        Ok(request) => handler.handle(request).await,
        Err(refusal) => Answer::Refused(refusal),
    };
    let Ok(line) = encode_answer(&answer) else {
        return false;
    };
    stream.write_all(&line).await.is_ok() && answer == Answer::Stopped
}
