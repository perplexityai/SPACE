//! The protocol on a Unix stream socket: the calling side and the serving
//! side.

use crate::control::StopAnswer;
use std::io;
use std::os::fd::{AsFd, AsRawFd as _};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixSocket, UnixStream};
use tokio::task::JoinSet;

use crate::{after, expired, within};

use super::WritesHeld;
use super::{
    Answer, Control, ControlError, DEFAULT_MAX_PEERS, DEFAULT_REQUEST_LIMIT, Health,
    MAX_MESSAGE_BYTES, Refusal, Request, RestAnswer, SOCKET_MODE, SealGoOn, SealGoingOn, SealHeld,
    SealHold, SealRefusal, SealSwitch, SealSwitched, StoreReadsWaiting, Witnessed, decode_answer,
    decode_request, encode_answer, encode_request, fits,
};

/// What came from a peer in the place of one line.
pub(super) enum Line {
    Whole(Vec<u8>),
    TooLarge,
    Closed,
}

/// Reads one line and never more than one byte past the limit.
pub(super) async fn read_line(stream: &mut UnixStream) -> io::Result<Line> {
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

/// `SO_PASSRIGHTS`, of Linux 6.16 and newer: the number that x86-64 and arm64
/// give it.
const SO_PASSRIGHTS: nix::libc::c_int = 83;

/// Has the kernel refuse any file that a peer sends to `socket`. A file that
/// came with an answer is dropped on the thread that reads it, even by a plain
/// read, and that drop can wait for a disk that never answers.
pub fn refuse_passed_files(socket: impl AsFd) -> io::Result<()> {
    let off: nix::libc::c_int = 0;
    // SAFETY: the descriptor is open for the whole call, and the value is an
    // int of the length that is passed.
    let done = unsafe {
        nix::libc::setsockopt(
            socket.as_fd().as_raw_fd(),
            nix::libc::SOL_SOCKET,
            SO_PASSRIGHTS,
            std::ptr::from_ref(&off).cast(),
            size_of_val(&off) as nix::libc::socklen_t,
        )
    };
    match done {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

/// What a failure to refuse passed files means. An older kernel does not know
/// the option: that ends the call only where the files of a server's peer
/// `must` be refused.
fn refusal(set: io::Result<()>, must: bool) -> Result<(), ControlError> {
    match set {
        Err(error) if must || error.raw_os_error() != Some(nix::libc::ENOPROTOOPT) => {
            Err(ControlError::PassRights(error))
        }
        _ => Ok(()),
    }
}

/// Whether user `peer` is the one of the server whose socket is in a folder of
/// this owner, group and mode. A sticky folder of root's is one that the node
/// manager made for a server with a user of its own, and its group names that
/// user. Only root can make such a folder.
pub(super) fn is_the_folders_server(peer: u32, owner: u32, group: u32, mode: u32) -> bool {
    peer == owner || (owner == 0 && mode & nix::libc::S_ISVTX != 0 && peer == group)
}

/// Connects to the program at `socket`. The peer must be the server of the
/// folder that the socket is in, and can pass no file.
pub(super) async fn connect(
    socket: &Path,
    is_server: Option<&IsServer>,
    must_refuse: bool,
) -> Result<UnixStream, ControlError> {
    let unbound = UnixSocket::new_stream().map_err(ControlError::Connect)?;
    // Set before the connect: the peer can send as soon as it accepts.
    refusal(refuse_passed_files(&unbound), must_refuse)?;
    let stream = unbound
        .connect(socket)
        .await
        .map_err(ControlError::Connect)?;
    let peer = stream.peer_cred().map_err(ControlError::Io)?;
    let folder = folder_of(socket);
    // Followed: the server of a sandbox has the folders of its volumes in one of
    // its own, and each is named by a link that the node manager made.
    let found = std::fs::metadata(folder).map_err(ControlError::Io)?;
    let owner = found.uid();
    if !is_the_folders_server(peer.uid(), owner, found.gid(), found.mode()) {
        return Err(ControlError::PeerUser {
            peer: peer.uid(),
            owner,
        });
    }
    let pid = peer.pid();
    if let Some(is_server) = is_server
        && !pid.is_some_and(|pid| is_server(socket, pid))
    {
        return Err(ControlError::OtherProcess { pid });
    }
    Ok(stream)
}

/// Whether process `pid` is the server that listens at `socket`. It never
/// waits, and it says `false` when it could not look.
pub type IsServer = dyn Fn(&Path, i32) -> bool + Send + Sync;

/// One request and its answer, on a connection of its own.
async fn exchange(
    socket: &Path,
    is_server: Option<&IsServer>,
    must_refuse: bool,
    request: Request,
    limit: Duration,
) -> Result<Answer, ControlError> {
    let deadline = after(limit);
    let line = encode_request(request.clone()).map_err(|error| match error.kind() {
        io::ErrorKind::FileTooLarge => ControlError::TooLarge,
        _ => ControlError::Io(error),
    })?;
    let exchange = async {
        let mut stream = connect(socket, is_server, must_refuse).await?;
        // The connect and its checks can take all of the limit in one poll.
        if expired(deadline) {
            return Err(ControlError::TimedOut);
        }
        stream.write_all(&line).await.map_err(ControlError::Io)?;
        match read_line(&mut stream).await.map_err(ControlError::Io)? {
            Line::Whole(line) => decode_answer(&line),
            Line::TooLarge => Err(ControlError::TooLarge),
            Line::Closed => Err(ControlError::Closed),
        }
    };
    match within(deadline, exchange).await {
        Some(Ok(Answer::Refused(refusal))) => Err(ControlError::Refused(refusal)),
        Some(Ok(answer)) if !fits(&request, &answer) => Err(ControlError::OtherAnswer),
        Some(answer) => answer,
        None => Err(ControlError::TimedOut),
    }
}

/// The calling side: one connection for each call.
#[derive(Debug, Clone, Copy, Default)]
pub struct SocketControl;

impl SocketControl {
    /// Whether this kernel can refuse a file that a peer sends. Without that,
    /// a program that was taken over can hang its caller.
    pub fn can_refuse_passed_files() -> io::Result<()> {
        refuse_passed_files(std::os::unix::net::UnixDatagram::unbound()?)
    }

    async fn call(
        socket: &Path,
        request: Request,
        limit: Duration,
    ) -> Result<Answer, ControlError> {
        exchange(socket, None, false, request, limit).await
    }

    async fn call_on(
        &self,
        socket: &Path,
        request: Request,
        limit: Duration,
    ) -> Result<Answer, ControlError> {
        Self::call(socket, request, limit).await
    }
}

/// [`SocketControl`] that also believes only the process that `is_server`
/// knows as the socket's server, for every answer.
#[derive(Clone)]
pub struct ServerControl {
    is_server: Arc<IsServer>,
    must_refuse: bool,
}

impl ServerControl {
    pub fn new(is_server: Arc<IsServer>) -> Self {
        Self {
            is_server,
            must_refuse: false,
        }
    }

    /// Also speaks to no server where the kernel cannot refuse passed files:
    /// for servers that are not trusted with this process.
    #[must_use]
    pub fn refusing_passed_files(self) -> Self {
        Self {
            must_refuse: true,
            ..self
        }
    }

    async fn call_on(
        &self,
        socket: &Path,
        request: Request,
        limit: Duration,
    ) -> Result<Answer, ControlError> {
        exchange(
            socket,
            Some(&*self.is_server),
            self.must_refuse,
            request,
            limit,
        )
        .await
    }
}

/// The verbs, the same for both callers.
macro_rules! verbs {
    ($caller:ty) => {
        #[async_trait]
        impl Control for $caller {
            async fn health(&self, socket: &Path, limit: Duration) -> Result<Health, ControlError> {
                match self.call_on(socket, Request::Health, limit).await? {
                    Answer::Health(health) => Ok(health),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn stop(
                &self,
                socket: &Path,
                limit: Duration,
            ) -> Result<StopAnswer, ControlError> {
                match self.call_on(socket, Request::Stop, limit).await? {
                    Answer::Stopped => Ok(StopAnswer::Stopped),
                    Answer::Drained(drained) => Ok(StopAnswer::Drained(drained)),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn rest(
                &self,
                socket: &Path,
                limit: Duration,
            ) -> Result<RestAnswer, ControlError> {
                match self.call_on(socket, Request::Rest, limit).await? {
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
                match self.call_on(socket, Request::SealHold(ask), limit).await? {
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
                match self
                    .call_on(socket, Request::SealSwitch(ask), limit)
                    .await?
                {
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
                match self.call_on(socket, Request::SealGoOn(ask), limit).await? {
                    Answer::SealGoingOn(going) => Ok(Ok(going)),
                    Answer::SealRefused(refusal) => Ok(Err(refusal)),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn witness(
                &self,
                socket: &Path,
                limit: Duration,
            ) -> Result<Witnessed, ControlError> {
                match self.call_on(socket, Request::Witness, limit).await? {
                    Answer::Witness(witnessed) => Ok(witnessed),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn end_reads(&self, socket: &Path, limit: Duration) -> Result<(), ControlError> {
                match self.call_on(socket, Request::EndReads, limit).await? {
                    Answer::ReadsEnded => Ok(()),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn hold_writes(
                &self,
                socket: &Path,
                limit_bytes: Option<u64>,
                limit: Duration,
            ) -> Result<WritesHeld, ControlError> {
                let ask = Request::HoldWrites { limit_bytes };
                match self.call_on(socket, ask, limit).await? {
                    Answer::WritesHeld(held) => Ok(held),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn fail_waiting_reads(
                &self,
                socket: &Path,
                limit: Duration,
            ) -> Result<u64, ControlError> {
                match self
                    .call_on(socket, Request::FailWaitingReads, limit)
                    .await?
                {
                    Answer::ReadsFailed(count) => Ok(count),
                    Answer::Refused(refusal) => Err(ControlError::Refused(refusal)),
                    _ => Err(ControlError::OtherAnswer),
                }
            }

            async fn store_reads_waiting(
                &self,
                socket: &Path,
                limit: Duration,
            ) -> Result<StoreReadsWaiting, ControlError> {
                match self
                    .call_on(socket, Request::StoreReadsWaiting, limit)
                    .await?
                {
                    Answer::StoreReadsWaiting(waiting) => Ok(waiting),
                    Answer::Refused(refusal) => Err(ControlError::Refused(refusal)),
                    _ => Err(ControlError::OtherAnswer),
                }
            }
        }
    };
}

verbs!(SocketControl);
verbs!(ServerControl);

/// What the program does with a request. A verb that it does not know is
/// answered with [`Refusal::UnknownVerb`].
#[async_trait]
pub trait ControlHandler: Send + Sync + 'static {
    /// The answer to one request.
    async fn handle(&self, request: Request) -> Answer;

    /// The answer to send, or `None` to close the connection with none: the
    /// caller then takes the request as not known.
    async fn answer(&self, request: Request) -> Option<Answer> {
        Some(self.handle(request).await)
    }
}

/// The settings of [`serve_control`].
#[derive(Debug, Clone, Copy)]
pub struct ServeOptions {
    /// The only user ID whose peers are served.
    pub allowed_uid: u32,
    /// One more, for a server that is not of the user who manages it.
    pub also_allowed_uid: Option<u32>,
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
            also_allowed_uid: None,
            request_limit: DEFAULT_REQUEST_LIMIT,
            max_peers: DEFAULT_MAX_PEERS,
        }
    }
}

/// The folder that `socket` is in.
fn folder_of(socket: &Path) -> &Path {
    // The parent of a bare name is empty, and stands for the current directory.
    match socket.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        parent => parent.unwrap_or(socket),
    }
}

/// Fails unless only this user and root can take an entry of this user out
/// of the folder of `socket`: else another user can put something else at
/// the path at any moment.
fn check_folder(socket: &Path) -> io::Result<()> {
    let found = std::fs::metadata(folder_of(socket))?;
    let owner = found.uid();
    let of_mine = owner == 0 || owner == rustix::process::geteuid().as_raw();
    let kept = found.mode() & 0o022 == 0 || found.mode() & nix::libc::S_ISVTX != 0;
    if of_mine && kept {
        return Ok(());
    }
    let text = "the socket's folder can be changed by another user";
    Err(io::Error::new(io::ErrorKind::PermissionDenied, text))
}

/// Binds the control socket at `path`, with mode [`SOCKET_MODE`] before the
/// call returns. Call it inside a tokio runtime.
///
/// The parent directory must exist. It must be of this user or of root, and
/// be sticky if its group or others can write to it; the folders above it
/// are trusted as they are. A umask that takes a bit of [`SOCKET_MODE`] away
/// is an error.
///
/// Any socket at the path is removed:
/// the call cannot tell the socket of a program that still runs from a
/// stale one. One program for each path is the caller's to keep. Anything
/// else at the path, such as a file, a directory or a symlink, is an error
/// and stays as it is.
pub fn bind_control(path: &Path) -> io::Result<UnixListener> {
    check_folder(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(found) if found.file_type().is_socket() => std::fs::remove_file(path)?,
        Ok(_) => {
            let text = "the path holds something that is not a socket";
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, text));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let socket = UnixSocket::new_stream()?;
    // The bind gives the file the mode of the socket, less the umask. A
    // change by the path after it could follow a link that took its place.
    rustix::fs::fchmod(&socket, rustix::fs::Mode::from_raw_mode(SOCKET_MODE))?;
    socket.bind(path)?;
    if std::fs::symlink_metadata(path)?.mode() & 0o7777 != SOCKET_MODE {
        let text = "the socket did not get its mode; see the umask";
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, text));
    }
    // The kernel cuts this to the most that it allows.
    socket.listen(i32::MAX.unsigned_abs())
}

/// The shortest and the longest wait before an accept is tried again.
const ACCEPT_WAITS: (Duration, Duration) = (Duration::from_millis(10), Duration::from_secs(1));

/// Whether a failed accept says nothing of the listener: the process or the
/// system is out of something for now, or the peer has gone.
fn passes(error: &io::Error) -> bool {
    use nix::libc::{ECONNABORTED, EMFILE, ENFILE, ENOBUFS, ENOMEM};

    matches!(
        error.raw_os_error(),
        Some(ECONNABORTED | EMFILE | ENFILE | ENOBUFS | ENOMEM)
    )
}

/// The next peer of `listener`. After a failure that [`passes`] it waits and
/// tries again, for longer each time. `wait` is the last wait; it stays with
/// the caller, so that dropping the future does not start over.
pub(super) async fn accept(listener: &UnixListener, wait: &mut Duration) -> io::Result<UnixStream> {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                *wait = Duration::ZERO;
                return Ok(stream);
            }
            Err(error) if passes(&error) => {
                *wait = (*wait * 2).clamp(ACCEPT_WAITS.0, ACCEPT_WAITS.1);
                tracing::warn!(%error, ?wait, "no peer was taken; trying again");
                tokio::time::sleep(*wait).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Serves the protocol on `listener` until the answer to a stop is
/// written; then it returns `Ok`. Dropping the future ends the serving at
/// once, with every peer. An accept that fails for lack of descriptors or
/// memory, or for a peer that has gone, is tried again after a wait of at
/// most a second. Any other error of the accept ends the serving with that
/// error; what the program does then is the program's matter.
///
/// A peer of another user than [`ServeOptions::allowed_uid`] and
/// [`ServeOptions::also_allowed_uid`] gets no answer: its connection is
/// closed. So is a peer that sends no whole line within
/// [`ServeOptions::request_limit`]. That limit is also for when the line is
/// read here: a request that is read after it is not handled.
pub async fn serve_control(
    listener: UnixListener,
    handler: Arc<dyn ControlHandler>,
    options: ServeOptions,
) -> io::Result<()> {
    let max_peers = options.max_peers.max(1);
    let mut peers = JoinSet::new();
    let mut wait = Duration::ZERO;
    loop {
        tokio::select! {
            accepted = accept(&listener, &mut wait), if peers.len() < max_peers => {
                peers.spawn(serve_peer(accepted?, Arc::clone(&handler), options));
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
    if !stream.peer_cred().is_ok_and(|peer| {
        let uid = peer.uid();
        uid == options.allowed_uid || options.also_allowed_uid == Some(uid)
    }) {
        return false;
    }
    let request = match within(after(options.request_limit), read_line(&mut stream)).await {
        Some(Ok(Line::Whole(line))) => decode_request(&line),
        Some(Ok(Line::TooLarge)) => Err(Refusal::TooLarge),
        _ => return false,
    };
    let answer = match request {
        Ok(request) => match handler.answer(request).await {
            Some(answer) => answer,
            None => return false,
        },
        Err(refusal) => Answer::Refused(refusal),
    };
    let Ok(line) = encode_answer(&answer) else {
        return false;
    };
    stream.write_all(&line).await.is_ok() && matches!(answer, Answer::Stopped | Answer::Drained(_))
}
