use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

// A terminal is a readiness-driven device. tokio::fs would leave a blocking
// read or write running after its future was cancelled, retaining the master.
/// An async reader and writer over a PTY master. A read that fails with
/// `EIO`, as a master's read does on Linux once the last slave descriptor
/// closes, returns end of file; shutdown is unsupported. Clones share the
/// descriptor.
#[derive(Clone)]
pub struct PtyIo(Arc<AsyncFd<std::fs::File>>);

impl PtyIo {
    /// Takes ownership of `fd`, sets `O_NONBLOCK` on its open file description
    /// (and so on any duplicate of it), and registers it with the current tokio
    /// runtime's reactor. Panics outside a runtime, as `AsyncFd::register` does.
    pub fn new(fd: OwnedFd) -> io::Result<Self> {
        use nix::fcntl::{FcntlArg, OFlag, fcntl};
        let flags = OFlag::from_bits_retain(fcntl(&fd, FcntlArg::F_GETFL)?);
        fcntl(&fd, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK))?;
        // SAFETY: File takes ownership of the open descriptor. PtyIo exposes
        // only shared borrows, so it cannot be closed or replaced before the
        // final Arc drops AsyncFd and deregisters it.
        let registered = unsafe { AsyncFd::register(std::fs::File::from(fd))? };
        Ok(Self(Arc::new(registered)))
    }
}

impl AsFd for PtyIo {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.get_ref().as_fd()
    }
}

impl AsRawFd for PtyIo {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

impl AsyncRead for PtyIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            let mut ready = ready!(self.0.poll_read_ready(cx))?;
            match ready.try_io(|fd| io::Read::read(&mut fd.get_ref(), buf.initialize_unfilled())) {
                Ok(Ok(len)) => {
                    buf.advance(len);
                    return Poll::Ready(Ok(()));
                }
                // Linux reports the final slave closing as EIO, not EOF.
                Ok(Err(error)) if error.raw_os_error() == Some(libc::EIO) => {
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_) => continue,
            }
        }
    }
}

impl AsyncWrite for PtyIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut ready = ready!(self.0.poll_write_ready(cx))?;
            match ready.try_io(|fd| io::Write::write(&mut fd.get_ref(), buf)) {
                Ok(result) => return Poll::Ready(result),
                Err(_) => continue,
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "PTY input cannot be half-closed",
        )))
    }
}
