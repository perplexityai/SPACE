//! One line of the control protocol with the files that go with it.
//!
//! The files travel as `SCM_RIGHTS`, at most [`MAX_FILES_PER_SEND`] with one
//! `sendmsg`, and each `sendmsg` with files carries at least one byte of the
//! line. The newline is in the last one. The sender then shuts down its
//! sending side, and the receiver acts only once it has seen that end.
//!
//! A file that is received is closed again when its owner here is dropped, so
//! every error below also closes what had arrived. Neither function has a time
//! limit of its own: the caller puts one limit on the whole call, and dropping
//! the future closes the files.

use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{BorrowedFd, OwnedFd};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use rustix::process::{Resource, getrlimit};
use tokio::io::{AsyncWriteExt as _, Interest};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;

use super::socket::{self, Line};
use super::{ControlError, DEFAULT_MAX_PEERS, IsServer, MAX_MESSAGE_BYTES};
use crate::{after, expired, within};

#[cfg(test)]
mod tests;

/// The most files that the kernel takes with one `sendmsg`.
pub const MAX_FILES_PER_SEND: usize = 253;
/// The most files of one call: a device, 9 files of the write file and the
/// record, a socket, and two for each of 255 layers.
pub const MAX_FILES: usize = 521;

/// The descriptors of the process's limit that [`serve_files`] leaves to the
/// rest of the process.
const SPARE_FILES: usize = 64;

/// Held from the count of the open files to the receive that opens more.
static RECEIVING: Mutex<()> = Mutex::new(());

/// How many files a receive may open now. None where the open files cannot
/// be counted.
fn room() -> usize {
    let limit = getrlimit(Resource::Nofile)
        .current
        .map_or(usize::MAX, |limit| {
            usize::try_from(limit).unwrap_or(usize::MAX)
        });
    let open = std::fs::read_dir("/proc/self/fd").map_or(usize::MAX, Iterator::count);
    limit.saturating_sub(open).saturating_sub(SPARE_FILES)
}

/// Why a line with files was not sent or not taken.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FilesError {
    /// The socket failed.
    #[error("the control socket failed: {0}")]
    Io(#[from] io::Error),
    /// The kernel cut the files of a message short, so some are lost: there
    /// was no room for them.
    #[error("files of the message were lost")]
    Truncated,
    /// More files than [`MAX_FILES`].
    #[error("more than {MAX_FILES} files")]
    TooManyFiles,
    /// The line is longer than [`MAX_MESSAGE_BYTES`].
    #[error("the line is too long")]
    TooLong,
    /// The sender ended before the newline.
    #[error("the sender ended before the end of the line")]
    Unfinished,
    /// Bytes or files came after the newline.
    #[error("something came after the line")]
    AfterLine,
    /// The line to send does not end in its only newline, or has fewer bytes
    /// than the files need messages.
    #[error("the line cannot carry the files")]
    BadLine,
}

/// A line and the files that arrived with it.
#[derive(Debug, Default)]
pub struct Received {
    /// The line, with its newline.
    pub line: Vec<u8>,
    /// The files, in the order in which they were sent; each is closed on
    /// `exec`.
    pub files: Vec<OwnedFd>,
}

/// Sends `line`, which ends in its only newline, and `files` with it, then
/// shuts down the sending side. The files stay open here; the caller closes
/// them.
pub async fn send_with_files(
    stream: &mut UnixStream,
    line: &[u8],
    files: &[BorrowedFd<'_>],
) -> Result<(), FilesError> {
    if files.len() > MAX_FILES {
        return Err(FilesError::TooManyFiles);
    }
    if line.len() > MAX_MESSAGE_BYTES {
        return Err(FilesError::TooLong);
    }
    let messages = files.len().div_ceil(MAX_FILES_PER_SEND);
    let one_newline = line.iter().position(|byte| *byte == b'\n') == line.len().checked_sub(1);
    if line.is_empty() || !one_newline || line.len() < messages {
        return Err(FilesError::BadLine);
    }
    let mut rest = line;
    for (index, batch) in files.chunks(MAX_FILES_PER_SEND).enumerate() {
        // One byte with each message of files but the last, which takes all.
        let take = if index + 1 < messages { 1 } else { rest.len() };
        let (now, later) = rest.split_at_checked(take).ok_or(FilesError::BadLine)?;
        let sent = stream
            .async_io(Interest::WRITABLE, || send_once(stream, now, batch))
            .await?;
        // After a short send the files have gone; only bytes are left.
        stream
            .write_all(now.get(sent..).unwrap_or_default())
            .await?;
        rest = later;
    }
    stream.write_all(rest).await?;
    stream.shutdown().await?;
    Ok(())
}

fn send_once(stream: &UnixStream, bytes: &[u8], files: &[BorrowedFd<'_>]) -> io::Result<usize> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_FILES_PER_SEND))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    if !control.push(SendAncillaryMessage::ScmRights(files)) {
        return Err(io::Error::other("no room for the files of one message"));
    }
    let slices = [IoSlice::new(bytes)];
    Ok(sendmsg(stream, &slices, &mut control, SendFlags::NOSIGNAL)?)
}

/// Reads up to the newline and takes the files that come on the way. Nothing
/// is to be done with them before [`receive_end`] has seen the sender's end.
pub async fn receive_line(stream: &UnixStream) -> Result<Received, FilesError> {
    read_line(stream, false).await
}

/// [`receive_line`], with the files held to [`room`] when `spare` is set.
async fn read_line(stream: &UnixStream, spare: bool) -> Result<Received, FilesError> {
    let mut received = Received::default();
    let mut buffer = [0u8; 4096];
    loop {
        let count = receive_some(stream, &mut buffer, &mut received.files, spare).await?;
        if count == 0 {
            return Err(FilesError::Unfinished);
        }
        let bytes = buffer.get(..count).unwrap_or_default();
        received.line.extend_from_slice(bytes);
        if received.line.len() > MAX_MESSAGE_BYTES {
            return Err(FilesError::TooLong);
        }
        if let Some(at) = bytes.iter().position(|byte| *byte == b'\n') {
            if at + 1 != bytes.len() {
                return Err(FilesError::AfterLine);
            }
            return Ok(received);
        }
    }
}

/// Waits for the sender to shut down its sending side after the line.
pub async fn receive_end(stream: &UnixStream) -> Result<(), FilesError> {
    read_end(stream, false).await
}

/// [`receive_end`], as [`read_line`].
async fn read_end(stream: &UnixStream, spare: bool) -> Result<(), FilesError> {
    let mut buffer = [0u8; 1];
    let mut late = Vec::new();
    match receive_some(stream, &mut buffer, &mut late, spare).await? {
        0 if late.is_empty() => Ok(()),
        _ => Err(FilesError::AfterLine),
    }
}

/// One `recvmsg`. The files go to the end of `files`. With `spare` the
/// kernel is given room for no more than [`room`] says, and drops the rest.
async fn receive_some(
    stream: &UnixStream,
    buffer: &mut [u8],
    files: &mut Vec<OwnedFd>,
    spare: bool,
) -> Result<usize, FilesError> {
    let (count, cut) = stream
        .async_io(Interest::READABLE, || {
            let mut space =
                [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_FILES_PER_SEND))];
            let receiving = spare.then(|| RECEIVING.lock().unwrap_or_else(PoisonError::into_inner));
            let most = receiving.as_ref().map_or(MAX_FILES_PER_SEND, |_| room());
            let bytes = match most.min(MAX_FILES_PER_SEND) {
                0 => 0,
                most => rustix::cmsg_space!(ScmRights(most)),
            };
            let space = space.get_mut(..bytes).unwrap_or_default();
            let mut control = RecvAncillaryBuffer::new(space);
            let mut slices = [IoSliceMut::new(&mut *buffer)];
            let message = recvmsg(stream, &mut slices, &mut control, RecvFlags::CMSG_CLOEXEC)?;
            // Taken before anything is checked: what is not taken here would
            // stay open.
            for part in control.drain() {
                if let RecvAncillaryMessage::ScmRights(received) = part {
                    files.extend(received);
                }
            }
            Ok((message.bytes, message.flags.contains(ReturnFlags::CTRUNC)))
        })
        .await?;
    if cut {
        return Err(FilesError::Truncated);
    }
    if files.len() > MAX_FILES {
        return Err(FilesError::TooManyFiles);
    }
    Ok(count)
}

/// What a program does with one call: the line and its files, or why they were
/// not taken. It returns the answer's line.
pub type TakeFiles = dyn Fn(Result<Received, FilesError>) -> Vec<u8> + Send + Sync;

/// Serves calls with files on `listener` until the future is dropped, or an
/// accept fails as [`super::serve_control`] says. The files of all peers leave
/// 64 descriptors of the process's limit free: a call whose files
/// do not fit there is [`FilesError::Truncated`]. A peer
/// of another user than `allowed_uid` is closed with nothing read. `limit` is
/// for the whole of what a peer sends, and again for the answer. `take` runs
/// only once the sender has ended; it must not wait for a disk.
pub async fn serve_files(
    listener: UnixListener,
    allowed_uid: u32,
    limit: Duration,
    take: Arc<TakeFiles>,
) -> io::Result<()> {
    let mut peers = JoinSet::new();
    let mut wait = Duration::ZERO;
    loop {
        tokio::select! {
            accepted = socket::accept(&listener, &mut wait), if peers.len() < DEFAULT_MAX_PEERS => {
                let stream = accepted?;
                peers.spawn(serve_peer(stream, allowed_uid, limit, Arc::clone(&take)));
            }
            Some(_) = peers.join_next() => {}
        }
    }
}

async fn serve_peer(
    mut stream: UnixStream,
    allowed_uid: u32,
    limit: Duration,
    take: Arc<TakeFiles>,
) {
    if !stream
        .peer_cred()
        .is_ok_and(|peer| peer.uid() == allowed_uid)
    {
        return;
    }
    let call = async {
        let received = read_line(&stream, true).await?;
        read_end(&stream, true).await?;
        Ok(received)
    };
    // Past the limit the future is dropped, and its files with it.
    let Some(received) = within(after(limit), call).await else {
        return;
    };
    let answer = take(received);
    let write = stream.write_all(&answer);
    // A peer that is gone needs no answer.
    if let Some(Err(error)) = within(after(limit), write).await {
        tracing::debug!(%error, "the answer to a call with files was not written");
    }
}

/// One call with files on a connection of its own; returns the answer's line.
/// The server at `socket` is checked as for [`super::SocketControl`]. After
/// [`ControlError::TimedOut`] it is not known whether the server took the call.
pub async fn call_with_files(
    socket: &Path,
    is_server: Option<&IsServer>,
    line: &[u8],
    files: &[BorrowedFd<'_>],
    limit: Duration,
) -> Result<Vec<u8>, ControlError> {
    let deadline = after(limit);
    let call = async {
        let mut stream = socket::connect(socket, is_server, false).await?;
        // The connect and its checks can take all of the limit in one poll.
        if expired(deadline) {
            return Err(ControlError::TimedOut);
        }
        // A refusal can be written while the rest is still being sent, so a
        // send that found the peer gone does not stand in the answer's way.
        // After another failure both sides could wait for each other.
        let sent = match send_with_files(&mut stream, line, files).await {
            Ok(()) => Ok(()),
            Err(FilesError::Io(error))
                if matches!(
                    error.kind(),
                    io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                ) =>
            {
                Err(error)
            }
            Err(FilesError::Io(error)) => return Err(ControlError::Io(error)),
            // Refused here with nothing sent, so no answer comes.
            Err(error) => return Err(ControlError::Io(io::Error::other(error))),
        };
        match (socket::read_line(&mut stream).await, sent) {
            (Ok(Line::Whole(answer)), _) => Ok(answer),
            (_, Err(error)) | (Err(error), _) => Err(ControlError::Io(error)),
            (Ok(Line::TooLarge), Ok(())) => Err(ControlError::TooLarge),
            (Ok(Line::Closed), Ok(())) => Err(ControlError::Closed),
        }
    };
    within(deadline, call)
        .await
        .unwrap_or(Err(ControlError::TimedOut))
}
