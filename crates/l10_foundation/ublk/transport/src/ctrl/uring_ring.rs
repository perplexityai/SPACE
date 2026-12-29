// Ported from AgentENV storage/util/src/io_ring/worker.rs L106-157 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/util/src/io_ring/uring.rs L278-297 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
//! The ring of the control commands: a thread of its own with a current-thread
//! runtime, which takes commands from a channel, submits them and reads their
//! completions when the ring file is readable. No caller waits in the kernel.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::task::Poll;
use std::time::Duration;

use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::mpsc;

use super::port::sealed;
use super::ring_port::{EndCommand, UringCmdRing};
use crate::in_flight::Done;
use crate::uring::{Entry, OP_ASYNC_CANCEL, OP_URING_CMD, Ring};

/// The size of the submission ring. An entry is submitted as soon as it is
/// queued, so this does not limit the commands in flight.
const ENTRIES: u32 = 8;
/// Marks the `user_data` of the entry that ends the command of the ticket.
const CANCEL: u64 = 1 << 63;

enum Message {
    Send {
        ticket: u64,
        fd: RawFd,
        op: u32,
        cmd: [u8; 80],
        done: Done,
    },
    End {
        ticket: u64,
    },
}

/// The ring of the control commands. A clone shares the ring and its thread.
/// The thread ends when the last clone is gone and no command is in flight.
#[derive(Clone)]
pub struct CtrlRing {
    messages: mpsc::UnboundedSender<Message>,
    tickets: Arc<AtomicU64>,
}

impl CtrlRing {
    /// A new ring with its thread. An error of the ring or of the runtime is
    /// returned here. The call blocks until the thread has set both up, for at
    /// most `setup_limit`. After that limit it is an error of kind
    /// `TimedOut`: it is not known what the thread does, and a thread that is
    /// set up later drops its ring and serves nothing.
    pub fn new(setup_limit: Duration) -> io::Result<Self> {
        Self::new_within(setup_limit, || Ring::new(ENTRIES))
    }

    /// [`Self::new`] with the ring that `make` gives on the thread.
    fn new_within<R: Submit + AsRawFd + 'static>(
        limit: Duration,
        make: impl FnOnce() -> io::Result<R> + Send + 'static,
    ) -> io::Result<Self> {
        let (messages, receiver) = mpsc::unbounded_channel();
        // No buffer: the send succeeds only when the caller takes it, so a thread
        // whose caller gave up does not serve.
        let (ready, setup) = std::sync::mpsc::sync_channel(0);
        std::thread::Builder::new()
            .name("ublk-ctrl-ring".to_owned())
            .spawn(move || worker(receiver, ready, make))?;
        match setup.recv_timeout(limit) {
            Ok(set_up) => set_up?,
            Err(RecvTimeoutError::Disconnected) => {
                return Err(io::Error::other("the thread of the control ring ended"));
            }
            Err(RecvTimeoutError::Timeout) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the thread of the control ring is not set up in time: not known",
                ));
            }
        }
        Ok(Self {
            messages,
            tickets: Arc::new(AtomicU64::new(1)),
        })
    }

    /// Gives the thread one command and returns its ticket.
    fn give(&self, fd: RawFd, op: u32, cmd: [u8; 80], done: Done) -> u64 {
        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);
        let message = Message::Send {
            ticket,
            fd,
            op,
            cmd,
            done,
        };
        if let Err(mpsc::error::SendError(message)) = self.messages.send(message) {
            refuse(message);
        }
        ticket
    }
}

/// Ends a command that never got into the ring.
fn refuse(message: Message) {
    if let Message::Send { done, .. } = message {
        done(Err(io::Error::other("the control ring is closed")));
    }
}

impl sealed::Sealed for CtrlRing {}

impl UringCmdRing for CtrlRing {
    unsafe fn send_uring_cmd(
        &self,
        fd: BorrowedFd<'_>,
        op: u32,
        cmd: [u8; 80],
        done: Box<dyn FnOnce(io::Result<i32>) + Send>,
    ) {
        self.give(fd.as_raw_fd(), op, cmd, done);
    }

    unsafe fn send_endable_uring_cmd(
        &self,
        fd: BorrowedFd<'_>,
        op: u32,
        cmd: [u8; 80],
        done: Box<dyn FnOnce(io::Result<i32>) + Send>,
    ) -> EndCommand {
        let ticket = self.give(fd.as_raw_fd(), op, cmd, done);
        let messages = self.messages.clone();
        EndCommand::new(move || {
            // A thread that is gone has no command to end.
            drop(messages.send(Message::End { ticket }));
        })
    }
}

/// The steps of a ring that one submit needs. A test stands in for the ring.
trait Submit {
    fn unsubmitted(&self) -> io::Result<u32>;
    /// # Safety
    ///
    /// The contract of [`Ring::push`].
    unsafe fn push(&mut self, entry: &Entry) -> io::Result<()>;
    fn unpush(&mut self) -> io::Result<()>;
    fn submit(&mut self) -> io::Result<()>;
    /// The `user_data` and the result of the next completion.
    fn pop(&mut self) -> io::Result<Option<(u64, i32)>>;
}

impl Submit for Ring {
    fn pop(&mut self) -> io::Result<Option<(u64, i32)>> {
        Ring::pop(self)
    }

    fn unsubmitted(&self) -> io::Result<u32> {
        Ring::unsubmitted(self)
    }

    unsafe fn push(&mut self, entry: &Entry) -> io::Result<()> {
        // SAFETY: the contract of this method.
        unsafe { Ring::push(self, entry) }
    }

    fn unpush(&mut self) -> io::Result<()> {
        Ring::unpush(self)
    }

    fn submit(&mut self) -> io::Result<()> {
        Ring::submit(self)
    }
}

/// Why an entry has no completion to wait for.
#[derive(Debug)]
enum Refusal {
    /// The kernel certainly did not take the entry, and the ring is as before.
    NotSent(io::Error),
    /// The state of the ring is unknown: the kernel may have the entry.
    Unknown(io::Error),
}

/// Queues `entry` and submits it. `Ok` means that the kernel took it, so that
/// its completion comes.
///
/// # Safety
///
/// The contract of [`Ring::push`].
unsafe fn submit_one(ring: &mut impl Submit, entry: &Entry) -> Result<(), Refusal> {
    // Every entry is submitted or taken back before the next one.
    if ring.unsubmitted().map_err(Refusal::Unknown)? != 0 {
        return Err(Refusal::Unknown(io::Error::other(
            "the submission ring is not empty",
        )));
    }
    // SAFETY: the contract of this function.
    unsafe { ring.push(entry) }.map_err(Refusal::NotSent)?;
    loop {
        let entered = ring.submit();
        if ring.unsubmitted().map_err(Refusal::Unknown)? == 0 {
            return Ok(());
        }
        let why = match entered {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => error,
            Ok(()) => io::Error::other("the entry was not submitted"),
        };
        ring.unpush().map_err(Refusal::Unknown)?;
        return Err(Refusal::NotSent(why));
    }
}

/// The commands that the kernel holds, by ticket.
type Pending = HashMap<u64, Done>;

/// Acts on one message. An error means that the ring cannot go on.
fn take(ring: &mut impl Submit, pending: &mut Pending, message: Message) -> io::Result<()> {
    match message {
        Message::Send {
            ticket,
            fd,
            op,
            cmd,
            done,
        } => {
            let entry = Entry {
                opcode: OP_URING_CMD,
                flags: 0,
                fd,
                cmd_op: op,
                addr: 0,
                len: 0,
                user_data: ticket,
                cmd,
            };
            // SAFETY: the contract of `send_uring_cmd`: the descriptor and the
            // memory that `cmd` names stay valid until `done` runs, and for
            // ever when it is dropped without a call. `done` runs only for a
            // completion, or for an entry that the kernel did not take.
            match unsafe { submit_one(ring, &entry) } {
                Ok(()) => {
                    pending.insert(ticket, done);
                }
                Err(Refusal::NotSent(error)) => done(Err(error)),
                // `done` is dropped without a call.
                Err(Refusal::Unknown(error)) => return Err(error),
            }
        }
        Message::End { ticket } => {
            if !pending.contains_key(&ticket) {
                return Ok(());
            }
            let entry = Entry {
                opcode: OP_ASYNC_CANCEL,
                flags: 0,
                fd: -1,
                cmd_op: 0,
                // The `user_data` of the entry to end.
                addr: ticket,
                len: 0,
                user_data: CANCEL | ticket,
                cmd: [0; 80],
            };
            // SAFETY: a cancel entry names no descriptor and no memory.
            match unsafe { submit_one(ring, &entry) } {
                Ok(()) => {}
                Err(Refusal::NotSent(error)) => {
                    tracing::error!(?error, "a waiting control command was not ended");
                }
                Err(Refusal::Unknown(error)) => return Err(error),
            }
        }
    }
    Ok(())
}

/// Calls the closure of each completion that is there.
fn reap(ring: &mut impl Submit, pending: &mut Pending) -> io::Result<()> {
    while let Some((user_data, res)) = ring.pop()? {
        // The result of a cancel says nothing about the command: the command
        // has its own completion.
        if user_data & CANCEL != 0 {
            continue;
        }
        let done = pending
            .remove(&user_data)
            .ok_or_else(|| io::Error::other("a completion with no command"))?;
        done(Ok(res));
    }
    Ok(())
}

/// Serves the channel and the ring until the channel is closed and no command
/// is in flight, or until the ring fails.
async fn serve<R: Submit + AsRawFd>(
    ring: &mut AsyncFd<R>,
    messages: &mut mpsc::UnboundedReceiver<Message>,
    pending: &mut Pending,
) -> io::Result<()> {
    std::future::poll_fn(|cx| {
        loop {
            if let Poll::Ready(ready) = ring.poll_read_ready(cx) {
                // Cleared before the read: a later completion sets it again.
                ready?.clear_ready();
                reap(ring.get_mut(), pending)?;
                continue;
            }
            match messages.poll_recv(cx) {
                Poll::Ready(Some(message)) => take(ring.get_mut(), pending, message)?,
                Poll::Ready(None) if pending.is_empty() => return Poll::Ready(Ok(())),
                Poll::Ready(None) | Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

fn worker<R: Submit + AsRawFd>(
    mut messages: mpsc::UnboundedReceiver<Message>,
    ready: std::sync::mpsc::SyncSender<io::Result<()>>,
    make: impl FnOnce() -> io::Result<R>,
) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            // `new` waits for this; nothing else can be done with an error.
            drop(ready.send(Err(error)));
            return;
        }
    };
    runtime.block_on(async move {
        let ring = make().and_then(|ring| {
            // SAFETY: a ring owns its file, which stays open and keeps its
            // number until the `AsyncFd` drops the ring.
            let registered = unsafe { AsyncFd::register_with_interest(ring, Interest::READABLE) };
            registered.map_err(io::Error::from)
        });
        let mut ring = match ring {
            Ok(ring) => ring,
            Err(error) => {
                drop(ready.send(Err(error)));
                return;
            }
        };
        if ready.send(Ok(())).is_err() {
            return;
        }
        let mut pending = Pending::new();
        if let Err(error) = serve(&mut ring, &mut messages, &mut pending).await {
            tracing::error!(?error, commands = pending.len(), "the control ring failed");
            // Closed first, so that no message comes behind the last one read.
            messages.close();
            while let Ok(message) = messages.try_recv() {
                refuse(message);
            }
            // The kernel may still have these: their closures are dropped
            // uncalled, which keeps their memory for ever.
            pending.clear();
        }
    });
}
