//! The ring of a queue thread. The thread that polls the slots also reads the
//! completions and submits, so each command is sent by that thread: the driver
//! binds a slot to the task that fetched it. Not from upstream.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::io;
use std::os::fd::{AsFd, AsRawFd, RawFd};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::time::{Instant, Sleep, sleep};

use crate::uring::{Entry, OP_URING_CMD, Ring};

/// The pause before a refused submit is made again.
const SUBMIT_PAUSE: Duration = Duration::from_millis(1);

/// Takes the result of one command. Dropped uncalled when none will come.
pub(crate) type Done = Box<dyn FnOnce(io::Result<i32>) + Send>;

/// The steps of a ring that a queue needs. A test stands in for the ring.
pub(crate) trait Submit: AsRawFd + 'static {
    /// # Safety
    ///
    /// The contract of [`Ring::push`].
    unsafe fn push(&mut self, entry: &Entry) -> io::Result<()>;
    fn unsubmitted(&self) -> io::Result<u32>;
    fn submit(&mut self) -> io::Result<()>;
    /// The `user_data` and the result of the next completion.
    fn pop(&mut self) -> io::Result<Option<(u64, i32)>>;
}

impl Submit for Ring {
    unsafe fn push(&mut self, entry: &Entry) -> io::Result<()> {
        // SAFETY: the contract of this method.
        unsafe { Ring::push(self, entry) }
    }

    fn unsubmitted(&self) -> io::Result<u32> {
        Ring::unsubmitted(self)
    }

    fn submit(&mut self) -> io::Result<()> {
        Ring::submit(self)
    }

    fn pop(&mut self) -> io::Result<Option<(u64, i32)>> {
        Ring::pop(self)
    }
}

struct State<S> {
    ring: S,
    /// The file that each command goes to.
    file: Arc<dyn AsFd + Send + Sync>,
    submit_limit: Duration,
    /// The commands with no completion yet, by their `user_data`.
    pending: HashMap<u64, Done>,
    next: u64,
    /// Nothing is submitted or read any more.
    failed: bool,
}

/// One ring with the file of its commands. The copies share both.
pub(crate) struct Driver<S>(Rc<RefCell<State<S>>>);

impl<S> Clone for Driver<S> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<S: Submit> Driver<S> {
    /// `submit_limit` is how long the ring may refuse to submit with an error
    /// that passes.
    pub(crate) fn new(ring: S, file: Arc<dyn AsFd + Send + Sync>, submit_limit: Duration) -> Self {
        Self(Rc::new(RefCell::new(State {
            ring,
            file,
            submit_limit,
            pending: HashMap::new(),
            next: 0,
            failed: false,
        })))
    }

    /// Queues one `URING_CMD` for the file. The next turn of [`Watched::drive`]
    /// submits it. `done` gets `Err` only when the entry was not queued, so the
    /// kernel cannot have it.
    ///
    /// # Safety
    ///
    /// Every address in `cmd` stays valid for what `op` makes the kernel do
    /// with it until `done` runs, and for ever when `done` is dropped uncalled.
    pub(crate) unsafe fn send(&self, op: u32, cmd: [u8; 16], done: Done) {
        let refused = {
            let mut state = self.0.borrow_mut();
            if state.failed {
                Some((done, io::Error::other("the ring of the queue failed")))
            } else {
                let mut area = [0; 80];
                for (to, from) in area.iter_mut().zip(cmd) {
                    *to = from;
                }
                let entry = Entry {
                    opcode: OP_URING_CMD,
                    flags: 0,
                    fd: state.file.as_fd().as_raw_fd(),
                    cmd_op: op,
                    addr: 0,
                    len: 0,
                    user_data: state.next,
                    cmd: area,
                };
                // SAFETY: the contract of this function; the state holds the
                // file as long as it holds the ring.
                match unsafe { state.ring.push(&entry) } {
                    Ok(()) => {
                        state.pending.insert(entry.user_data, done);
                        state.next += 1;
                        None
                    }
                    Err(error) => Some((done, error)),
                }
            }
        };
        // Outside the borrow: `done` may send again.
        if let Some((done, error)) = refused {
            done(Err(error));
        }
    }

    /// Registers the ring with the runtime of the caller.
    pub(crate) fn watch(&self) -> io::Result<Watched<S>> {
        let fd = self.0.borrow().ring.as_raw_fd();
        // SAFETY: the ring owns the descriptor, and `Watched` holds the ring
        // longer than the registration: its fields drop in their order.
        let ready = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }
            .map_err(io::Error::from)?;
        Ok(Watched {
            ready,
            driver: self.clone(),
        })
    }

    /// The next completion with its closure.
    fn pop(&self) -> io::Result<Option<(Option<Done>, i32)>> {
        let mut state = self.0.borrow_mut();
        let next = state.ring.pop()?;
        Ok(next.map(|(user_data, res)| (state.pending.remove(&user_data), res)))
    }

    /// Submits all that is queued. `Some` holds an `EAGAIN` or an `EBUSY`,
    /// which pass: the entries stay queued.
    fn submit(&self) -> io::Result<Option<io::Error>> {
        let mut state = self.0.borrow_mut();
        loop {
            let before = state.ring.unsubmitted()?;
            if before == 0 {
                return Ok(None);
            }
            let entered = state.ring.submit();
            if state.ring.unsubmitted()? < before {
                continue;
            }
            match entered {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy
                    ) =>
                {
                    return Ok(Some(error));
                }
                Err(error) => return Err(error),
                Ok(()) => return Err(io::Error::other("the kernel took no entry")),
            }
        }
    }

    /// The ring failure rule: no closure that waits is called. Its slot ends
    /// with a lost completion and its buffer stays allocated, because the
    /// kernel may still have the command.
    fn fail(&self, error: &io::Error) {
        let waiting = {
            let mut state = self.0.borrow_mut();
            state.failed = true;
            std::mem::take(&mut state.pending)
        };
        tracing::error!(
            ?error,
            waiting = waiting.len(),
            "the ring of a queue failed"
        );
        drop(waiting);
    }
}

/// A [`Driver`] that the runtime watches.
pub(crate) struct Watched<S> {
    ready: AsyncFd<RawFd>,
    driver: Driver<S>,
}

impl<S: Submit> Watched<S> {
    /// Calls the closures of the completions that are there, and leaves the
    /// waker of `cx` for the next one.
    fn reap(&self, cx: &mut Context<'_>) -> io::Result<()> {
        while let Poll::Ready(ready) = self.ready.poll_read_ready(cx) {
            ready?.clear_ready();
        }
        while let Some((done, res)) = self.driver.pop()? {
            if let Some(done) = done {
                done(Ok(res));
            }
        }
        Ok(())
    }

    /// Polls `work` to its end and serves the ring around each poll. The
    /// thread sleeps in the runtime, so a completion, a timer and a wake from
    /// another thread all end the sleep. A ring that fails is not used again,
    /// and `work` is still polled to its end.
    pub(crate) async fn drive<F: Future>(&self, work: F) -> F::Output {
        let mut work = pin!(work);
        // Kept while the last submit is not done yet.
        let mut out = None;
        // Since when the ring refuses, and the pause that wakes this.
        let mut refused: Option<(Instant, Pin<Box<Sleep>>)> = None;
        poll_fn(|cx| {
            let failed = || self.driver.0.borrow().failed;
            if !failed()
                && let Err(error) = self.reap(cx)
            {
                self.driver.fail(&error);
            }
            if out.is_none()
                && let Poll::Ready(value) = work.as_mut().poll(cx)
            {
                out = Some(value);
            }
            if !failed() {
                match self.driver.submit() {
                    Ok(None) => refused = None,
                    // The next turn takes the completions off the ring, which
                    // can be what the kernel waits for, and submits again.
                    Ok(Some(error)) => {
                        let (since, pause) = refused
                            .get_or_insert_with(|| (Instant::now(), Box::pin(sleep(SUBMIT_PAUSE))));
                        let limit = self.driver.0.borrow().submit_limit;
                        if since.elapsed() < limit {
                            while pause.as_mut().poll(cx).is_ready() {
                                pause.as_mut().reset(Instant::now() + SUBMIT_PAUSE);
                            }
                            return Poll::Pending;
                        }
                        let text = format!("submit refused for {limit:?}: {error}");
                        self.driver.fail(&io::Error::new(error.kind(), text));
                    }
                    Err(error) => self.driver.fail(&error),
                }
            }
            out.take().map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }
}
