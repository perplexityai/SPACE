// Ported from AgentENV storage/util/src/io_ring/uring.rs L1-14, L25-454, L502-509 at
// 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.

use io_uring::{IoUring, cqueue, opcode, squeue::EntryMarker as SQEMarker};
use std::cell::{Ref, RefCell};
use std::io;
use std::marker::PhantomData;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use tokio::io::unix::AsyncFd;

use crate::io_ring::error::Error;
use crate::io_ring::future_store::FutureStore;
use crate::io_ring::sparse_table::{BUFFERS, FILES, SparseTable};

/// The completion of one entry that [send](AsyncIoRing::send) queued. Its
/// value is the result field of the completion, as the kernel gave it: a
/// negative value is a negated errno.
///
/// A drop before the completion does not take the entry back: the kernel
/// still works on it, and nothing tells the caller when it is over. See the
/// `# Safety` section of [send](AsyncIoRing::send).
pub struct RingFuture {
    /// The `user_data` of the entry: the index of its slot in the table and
    /// the generation of that slot.
    user_data: u64,
    store: Rc<RefCell<FutureStore>>,
}

impl RingFuture {
    /// The `user_data` that [send](AsyncIoRing::send) gave to the entry.
    pub fn as_user_data(&self) -> u64 {
        self.user_data
    }
}

impl Future for RingFuture {
    type Output = i32;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // The waker is cloned before the table is borrowed, and the waker
        // that the table does not keep is dropped after the borrow has
        // ended: the code of a waker never runs under the borrow.
        let waker = cx.waker().clone();
        let (poll, unused) = self.store.borrow_mut().poll(self.user_data, waker);
        drop(unused);
        poll
    }
}

impl Drop for RingFuture {
    fn drop(&mut self) {
        let waker = self.store.borrow_mut().drop_future(self.user_data);
        drop(waker);
    }
}

/// The error of a call that found the ring borrowed by a caller. Nothing was
/// queued and nothing was submitted.
fn ring_is_borrowed() -> io::Error {
    io::Error::new(io::ErrorKind::ResourceBusy, "the ring is borrowed")
}

const SKIP_SUCCESS_REFUSED: &str =
    "IOSQE_CQE_SKIP_SUCCESS is refused: a success of the entry would post no completion";

/// The 4 bytes at offset `4 * N` of the `io_uring_sqe` of `entry`. The
/// `io-uring` package has no getter for them.
fn sqe_word<const N: usize, S: AsyncIoRingSQE>(entry: &S) -> [u8; 4] {
    const { assert!(N < 16, "an io_uring_sqe has 64 bytes") };
    // `S` can only be `squeue::Entry` or `squeue::Entry128`: `AsyncIoRingSQE`
    // needs `EntryMarker` of the `io-uring` package, which is sealed there.
    // Both are `repr(C)`. `Entry` holds only the `io_uring_sqe` of the kernel,
    // and `Entry128` starts with an `Entry`.
    let start = std::ptr::from_ref(entry).cast::<[u8; 4]>();
    // SAFETY: an entry has at least 64 bytes and `N` is below 16, so the
    // word is inside `entry`.
    let word = unsafe { start.add(N) };
    // SAFETY: `word` points at 4 initialized bytes of `entry`, which is
    // borrowed for this call, and an array of bytes needs no alignment.
    unsafe { word.read() }
}

/// Whether `entry` asks the kernel to post no completion when it succeeds.
/// The request of such an entry would never end.
fn posts_no_success_completion<S: AsyncIoRingSQE>(entry: &S) -> bool {
    // `io_uring_sqe` begins with `opcode` and `flags`, one byte each.
    let [_opcode, flags, ..] = sqe_word::<0, S>(entry);
    flags & io_uring::squeue::Flags::SKIP_SUCCESS.bits() != 0
}

const LINK_REFUSED: &str =
    "IOSQE_IO_LINK and IOSQE_IO_HARDLINK are refused: a submit can split a chain of entries";

const BUFFER_SELECT_REFUSED: &str =
    "IOSQE_BUFFER_SELECT is refused: the number of the buffer that the kernel picks would be lost";

const DRAIN_REFUSED: &str =
    "IOSQE_IO_DRAIN is refused: it holds later entries, a cancel too, behind all earlier ones";

const OPCODE_REFUSED: &str = "the opcode of the entry is refused: send does not take it";

const MULTISHOT_REFUSED: &str =
    "a multishot poll is refused: its events before the last one would be lost";

/// The opcodes that [send](AsyncIoRing::send) takes. The result of each is a
/// plain number: none returns a new descriptor that a dropped future would leak.
const ALLOWED_OPCODES: [u8; 10] = [
    opcode::Nop::CODE,
    opcode::Read::CODE,
    opcode::Write::CODE,
    opcode::ReadFixed::CODE,
    opcode::WriteFixed::CODE,
    opcode::Fsync::CODE,
    opcode::PollAdd::CODE,
    opcode::AsyncCancel::CODE,
    opcode::Splice::CODE,
    opcode::Tee::CODE,
];

/// Why [send](AsyncIoRing::send) does not take `entry` for its flags or its
/// opcode. `None`: it takes both.
fn unsupported<S: AsyncIoRingSQE>(entry: &S) -> Option<&'static str> {
    use io_uring::squeue::Flags;

    let [code, flags, ..] = sqe_word::<0, S>(entry);
    if flags & (Flags::IO_LINK | Flags::IO_HARDLINK).bits() != 0 {
        Some(LINK_REFUSED)
    } else if flags & Flags::IO_DRAIN.bits() != 0 {
        Some(DRAIN_REFUSED)
    } else if flags & Flags::BUFFER_SELECT.bits() != 0 {
        Some(BUFFER_SELECT_REFUSED)
    } else if !ALLOWED_OPCODES.contains(&code) {
        Some(OPCODE_REFUSED)
    } else if code == opcode::PollAdd::CODE && sqe_word::<6, S>(entry) != [0; 4] {
        // The `len` of a poll holds its multishot flag.
        Some(MULTISHOT_REFUSED)
    } else {
        None
    }
}

/// Whether `entry` is an `AsyncCancel`, of either form.
pub(crate) fn is_cancel<S: AsyncIoRingSQE>(entry: &S) -> bool {
    let [code, ..] = sqe_word::<0, S>(entry);
    code == opcode::AsyncCancel::CODE
}

/// `SPLICE_F_FD_IN_FIXED`: the input of a splice or tee is a slot.
const SPLICE_FD_IN_FIXED: u32 = 1 << 31;

/// `IORING_ASYNC_CANCEL_FD_FIXED`: a cancel names its file by a slot.
const CANCEL_FD_FIXED: u32 = 1 << 3;

/// The slots of the ring's file table whose files `entry` uses: the one in
/// `fd` (`IOSQE_FIXED_FILE`, or a cancel by slot), and the input of a splice
/// or tee.
fn named_files<S: AsyncIoRingSQE>(entry: &S) -> [Option<u32>; 2] {
    // The words of `io_uring_sqe`: 1 is `fd`, 7 the flags of the operation,
    // 11 `splice_fd_in`.
    let [code, flags, ..] = sqe_word::<0, S>(entry);
    let op_flags = u32::from_ne_bytes(sqe_word::<7, S>(entry));
    let fixed = flags & io_uring::squeue::Flags::FIXED_FILE.bits() != 0;
    let cancel = code == opcode::AsyncCancel::CODE && op_flags & CANCEL_FD_FIXED != 0;
    let splice = code == opcode::Splice::CODE || code == opcode::Tee::CODE;
    let fd = (fixed || cancel).then(|| u32::from_ne_bytes(sqe_word::<1, S>(entry)));
    let input = (splice && op_flags & SPLICE_FD_IN_FIXED != 0)
        .then(|| u32::from_ne_bytes(sqe_word::<11, S>(entry)));
    [fd, input]
}

const FILE_IN_USE: &str = "a request in flight names the file with id";

/// `IORING_ENTER_GETEVENTS`.
const ENTER_GETEVENTS: u32 = 1;

/// Enters the kernel to take no entry and to wait for nothing. The kernel
/// then moves the completions that did not fit into the completion queue, as
/// far as there is room.
fn flush_overflow<S: AsyncIoRingSQE>(ring: &IoUring<S>) -> io::Result<usize> {
    let submitter = ring.submitter();
    // SAFETY: the call submits nothing and passes no argument, so the kernel
    // reads and writes no memory of this process but the ring's mappings.
    unsafe { submitter.enter::<libc::sigset_t>(0, 0, ENTER_GETEVENTS, None) }
}

/// Calls `call` until its error is not EINTR.
fn retry_on_eintr<T>(mut call: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match call() {
            // if EINTR, just retry
            Err(err) if err.raw_os_error() == Some(libc::EINTR) => {}
            other => return other,
        }
    }
}

/// Queues one entry. `push` tries to put it in the queue and says if it is
/// there. When the queue is full, `submit` gives the queue to the kernel and
/// the push is tried again. The two calls are closures, so the rule has
/// tests with no ring.
///
/// `Err`: the entry is not in the queue. A submit that takes nothing from a
/// full queue is such an error, because a new try would loop for ever.
fn push_or_submit<R>(
    ring: &mut R,
    mut push: impl FnMut(&mut R) -> bool,
    mut submit: impl FnMut(&mut R) -> io::Result<usize>,
) -> io::Result<()> {
    loop {
        if push(ring) {
            return Ok(());
        }
        if retry_on_eintr(|| submit(ring))? == 0 {
            let text = "the kernel took no entry from a full submission queue";
            return Err(io::Error::other(text));
        }
    }
}

/// A second descriptor of the ring, registered with the reactor of the
/// tokio runtime of this thread.
///
/// # Safety
///
/// `ring_fd` must be an open descriptor for the whole of this call.
unsafe fn watch_ring_fd(ring_fd: RawFd) -> Result<AsyncFd<OwnedFd>, Error> {
    // SAFETY: the contract of this function: `ring_fd` is open for the whole
    // of this call, and the borrowed descriptor does not leave it.
    let borrowed = unsafe { BorrowedFd::borrow_raw(ring_fd) };
    let copied = borrowed.try_clone_to_owned();
    let owned = copied.map_err(Error::kernel("dup ring fd"))?;
    // SAFETY: `owned` is an open descriptor that only the `AsyncFd` has, so
    // it stays open, and it names the same open file description, until the
    // `AsyncFd` is dropped. The drop takes it out of the reactor first.
    let registered = unsafe { AsyncFd::register(owned) };
    registered
        .map_err(io::Error::from)
        .map_err(Error::kernel("create tokio asyncfd for data ring"))
}

pub trait AsyncIoRingSQE: SQEMarker + Send + Sync + Sized + 'static {
    fn user_data(self, user_data: u64) -> Self;
}

impl AsyncIoRingSQE for io_uring::squeue::Entry {
    fn user_data(self, user_data: u64) -> Self {
        self.user_data(user_data)
    }
}

impl AsyncIoRingSQE for io_uring::squeue::Entry128 {
    fn user_data(self, user_data: u64) -> Self {
        self.user_data(user_data)
    }
}

/// generic type `S`: [io_uring::squeue::Entry] or [io_uring::squeue::Entry128].
pub struct AsyncIoRingBuilder<'a, S> {
    nr_sparse_buffer: Option<usize>,
    nr_sparse_file: Option<usize>,
    fds: Option<&'a [BorrowedFd<'a>]>,
    sqe_entries: usize,
    cqe_entries: usize,
    _marker: PhantomData<S>,
}

impl<'a, S: AsyncIoRingSQE> Default for AsyncIoRingBuilder<'a, S> {
    fn default() -> Self {
        Self {
            nr_sparse_buffer: None,
            nr_sparse_file: None,
            fds: None,
            sqe_entries: 128,
            cqe_entries: 128,
            _marker: Default::default(),
        }
    }
}

impl<'a, S: AsyncIoRingSQE> AsyncIoRingBuilder<'a, S> {
    pub fn new() -> Self {
        Default::default()
    }

    /// Register a sparse buffer (i.e., IORING_REGISTER_BUFFERS2)
    /// during [build()](Self::build).
    /// - `nr`: The number of the empty sparse buffer.
    pub fn nr_sparse_buffer(mut self, nr: usize) -> Self {
        self.nr_sparse_buffer = Some(nr);
        self
    }

    /// Register these number of sparse file during [build()](Self::build).
    /// - `nr`: The number of the empty sparse files.
    ///
    /// [build()](Self::build) accepts at most 8192. The kernel has a bound of
    /// its own, which no test of this crate holds: Linux v6.12 refuses a table
    /// over the soft open-files limit with EMFILE (io_uring/rsrc.c:700).
    pub fn nr_sparse_file(mut self, nr: usize) -> Self {
        self.nr_sparse_file = Some(nr);
        self
    }

    /// The `fds` will be register to io uring (i.e., IORING_REGISTER_FILES)
    /// during [build()](Self::build).
    ///
    /// This is conflict with [nr_sparse_file](Self::nr_sparse_file). If you
    /// set both, during build, it will failed.
    ///
    /// The fds are borrowed, so each of them is open: the kernel takes an fd
    /// of -1 as an empty slot, and a raw number could not tell the two apart.
    /// The ring keeps a reference of its own to each file, so the caller may
    /// close the fds after [build()](Self::build).
    pub fn set_fds(mut self, fds: &'a [BorrowedFd<'a>]) -> Self {
        self.fds = Some(fds);
        self
    }

    /// [build()](Self::build) accepts at most 4096. Linux v6.12 has a bound of
    /// its own, 32768 (IORING_MAX_ENTRIES, io_uring/io_uring.c:107). It also
    /// refuses, with EINVAL, a completion queue that is smaller than the
    /// submission queue, each rounded up to a power of two
    /// (io_uring/io_uring.c:3549): with the default of 128
    /// [cqe_entries](Self::cqe_entries), a value over 128 builds no ring.
    pub fn sqe_entries(mut self, num: usize) -> Self {
        self.sqe_entries = num;
        self
    }

    /// [build()](Self::build) accepts at most 8192. Linux v6.12 has a bound of
    /// its own, 65536 (IORING_MAX_CQ_ENTRIES, io_uring/io_uring.c:108).
    pub fn cqe_entries(mut self, num: usize) -> Self {
        self.cqe_entries = num;
        self
    }

    /// Checks each value against its limit. It asks the kernel for nothing.
    fn check(&self) -> Result<(), Error> {
        let refused = if self.sqe_entries > 4096 {
            "too much sqe entries"
        } else if self.cqe_entries > 8192 {
            "too much cqe entries"
        } else if self.fds.is_some_and(|fds| fds.len() > 64) {
            "try to register too much fds"
        } else if self.nr_sparse_buffer.is_some_and(|nr| nr > 4096) {
            "too large nr_sparse_buffer"
        } else if self.nr_sparse_file.is_some_and(|nr| nr > 8192) {
            "too large nr_sparse_file"
        } else if self.nr_sparse_file.is_some() && self.fds.is_some() {
            "cannot set both fds and nr_sparse_file"
        } else {
            return Ok(());
        };
        Err(Error::InvalidConfig(refused))
    }

    /// Create the io uring.
    pub fn build(self) -> Result<AsyncIoRing<S>, Error> {
        self.check()?;
        // `check` has bounded each value, so no cast below loses a bit.
        let (buffers, files) = (
            self.nr_sparse_buffer.map(|nr| nr as u32),
            self.nr_sparse_file.map(|nr| nr as u32),
        );
        let ring = IoUring::builder()
            .setup_coop_taskrun()
            .setup_single_issuer()
            // An entry that the kernel refuses does not stop the submit, so
            // the entries behind it do not wait for another one.
            .setup_submit_all()
            .setup_cqsize(self.cqe_entries as u32)
            .build(self.sqe_entries as u32)
            .map_err(Error::kernel("create io uring"))?;
        let submitter = ring.submitter();
        if let Some(fds) = self.fds {
            let fds: Vec<RawFd> = fds.iter().map(AsRawFd::as_raw_fd).collect();
            submitter
                .register_files(&fds)
                .map_err(Error::kernel("register_files"))?;
        }
        if let Some(nr) = buffers {
            let registered = submitter.register_buffers_sparse(nr);
            registered.map_err(Error::kernel("register_buffers_sparse"))?;
        }
        if let Some(nr) = files {
            let registered = submitter.register_files_sparse(nr);
            registered.map_err(Error::kernel("register_files_sparse"))?;
        }
        Ok(AsyncIoRing {
            ring: Rc::new(RefCell::new(ring)),
            future_data_store: Rc::new(RefCell::new(FutureStore::new())),
            inner: Rc::new(AsyncIoRingInner {
                buffers: SparseTable::new(buffers, &BUFFERS),
                files: SparseTable::new(files, &FILES),
            }),
        })
    }
}

/// A wrapper for io uring, to be used in tokio async runtime.
/// Currently, only one thread can hold this io uring.
///
/// [borrow](Self::borrow) gives a shared borrow of the ring, for the calls of
/// `IoUring` that take `&self`.
///
/// The indexes that [register_buffer](Self::register_buffer) and
/// [register_fd](Self::register_fd) give are kept in a table of this value, not
/// read from the kernel. A call that changes the kernel's tables through the
/// submitter of that borrow (for example `unregister_buffers`,
/// `unregister_files`, `register_files_update` or `register_buffers_clone`) is
/// not seen by that table: after it, an index of this value and the kernel's
/// slot of the same number can differ.
///
/// The ring belongs to its index tables: no code outside this crate can take
/// it out or put another ring in its place.
///
/// ```
/// use pplx_space_disk_engine::io_ring::AsyncIoRing;
/// fn read(a: &AsyncIoRing) -> u32 {
///     a.borrow().params().sq_entries()
/// }
/// ```
///
/// ```compile_fail
/// use pplx_space_disk_engine::io_ring::AsyncIoRing;
/// fn swap(a: &AsyncIoRing, b: &AsyncIoRing) {
///     std::mem::swap(&mut *a.borrow_mut(), &mut *b.borrow_mut());
/// }
/// ```
///
/// ```compile_fail
/// use pplx_space_disk_engine::io_ring::AsyncIoRing;
/// fn swap(a: &AsyncIoRing, b: &AsyncIoRing) {
///     std::mem::swap(&mut *a.borrow(), &mut *b.borrow());
/// }
/// ```
///
/// ```compile_fail
/// use pplx_space_disk_engine::io_ring::AsyncIoRing;
/// fn replace(a: &mut AsyncIoRing, b: &AsyncIoRing) {
///     a.ring = b.ring.clone();
/// }
/// ```
#[derive(Clone)]
pub struct AsyncIoRing<S: AsyncIoRingSQE = io_uring::squeue::Entry> {
    /// Not public: see the type. The tests of the worker hold a mutable
    /// borrow of it.
    pub(in crate::io_ring) ring: Rc<RefCell<IoUring<S>>>,
    /// The requests in flight. No borrow of it in this file is held over a
    /// call that leaves the file, and the table calls no code of a caller,
    /// so no borrow of it can meet another one.
    future_data_store: Rc<RefCell<FutureStore>>,
    inner: Rc<AsyncIoRingInner>,
}

struct AsyncIoRingInner {
    buffers: SparseTable,
    files: SparseTable,
}

impl<S: AsyncIoRingSQE> AsyncIoRing<S> {
    /// A shared borrow of the ring. It gives `&IoUring` and no `&mut IoUring`,
    /// so the ring stays the one that the index tables belong to.
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed, which no code outside this
    /// crate can do.
    ///
    /// An entry that a caller pushes through `submission_shared` of this
    /// borrow, and a message that any ring sends to this ring's descriptor,
    /// must post a `user_data` below `1 << 32`. A higher one can end a request
    /// of [send](Self::send) while the kernel still uses its memory.
    pub fn borrow(&self) -> Ref<'_, IoUring<S>> {
        self.ring.borrow()
    }

    /// Takes each completion from the queue and gives it to its request.
    /// Returns `false` when the ring is borrowed: then nothing was taken.
    ///
    /// One completion is taken for each borrow of the ring, and its waker is
    /// called after the borrows of the ring and of the table have ended.
    pub(crate) fn reap_cqe(&self) -> bool {
        loop {
            let cqe = {
                let Ok(mut ring) = self.ring.try_borrow_mut() else {
                    return false;
                };
                let mut next = ring.completion().next();
                // What did not fit into the completion queue stays in the
                // kernel until the ring is entered. A caller that only waits
                // enters it no more, so it is done here.
                if next.is_none() && ring.submission().cq_overflow() {
                    match retry_on_eintr(|| flush_overflow(&ring)) {
                        Ok(_) => next = ring.completion().next(),
                        Err(err) => tracing::error!(?err, "the overflow flush failed"),
                    }
                }
                next
            };
            let Some(cqe) = cqe else {
                return true;
            };
            let (user_data, result) = (cqe.user_data(), cqe.result());
            let more = cqueue::more(cqe.flags());
            let mut store = self.future_data_store.borrow_mut();
            let waker = store.complete(user_data, result, more);
            drop(store);
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Calls [reap_cqe](Self::reap_cqe) until the ring is free for it.
    async fn reap_cqe_when_free(&self) {
        while !self.reap_cqe() {
            tokio::task::yield_now().await;
        }
    }

    /// Reads the completion queue for ever, and returns only with an error.
    /// After an error no future of this ring completes any more.
    ///
    /// This typically should be spawned as a background task. Its future is
    /// not `Send`: it runs on the thread of the ring, in a tokio runtime with
    /// the I/O driver on. It does not submit: see
    /// [submit_queued](Self::submit_queued). While a caller holds a
    /// [borrow](Self::borrow) of the ring, this task yields and tries again.
    ///
    /// It takes every completion of the ring, also that of an entry that a
    /// caller pushed itself through a borrow: such a completion is counted in
    /// [stray_completions](Self::stray_completions) and its result is lost.
    /// Work past [send](Self::send) needs a ring of its own. Do not read the
    /// completion queue through a borrow while this runs: a completion that is
    /// taken there never reaches its request.
    ///
    /// # Panics
    ///
    /// tokio panics when the runtime of this thread has no I/O driver.
    pub async fn handle_completion(&self) -> Result<(), Error> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::NoRuntime("handle_completion needs a tokio runtime"));
        }
        let ring_fd = self.watch_completions().await?;
        self.reap_completions(ring_fd).await
    }

    /// The setup of [handle_completion](Self::handle_completion): all that
    /// can be refused before the first wait. Needs what that function needs.
    pub(crate) async fn watch_completions(&self) -> Result<AsyncFd<OwnedFd>, Error> {
        loop {
            if let Ok(ring) = self.ring.try_borrow() {
                // SAFETY: `ring` is a borrow of the ring, and the ring owns
                // its descriptor: it is open until this borrow ends, which
                // is after the call.
                let watched = unsafe { watch_ring_fd(ring.as_raw_fd()) };
                return watched;
            }
            tokio::task::yield_now().await;
        }
    }

    /// The loop of [handle_completion](Self::handle_completion), on the
    /// descriptor that [watch_completions](Self::watch_completions) gave.
    pub(crate) async fn reap_completions(&self, ring_fd: AsyncFd<OwnedFd>) -> Result<(), Error> {
        // there might be entries in cqe before we are epoll on uring, so try reap first
        self.reap_cqe_when_free().await;
        loop {
            let readable = ring_fd.readable().await;
            let readable = readable.map_err(Error::kernel("wait for ring to be readable"));
            let mut res = readable?;
            // reap the completion queue
            self.reap_cqe_when_free().await;
            res.clear_ready();
        }
    }

    /// Takes a slot of the table for a new request. `None`: the table is full.
    fn prepare_fut(&self) -> Option<RingFuture> {
        let user_data = self.future_data_store.borrow_mut().insert()?;
        Some(RingFuture {
            user_data,
            store: self.future_data_store.clone(),
        })
    }

    /// # Safety
    ///
    /// As [send](Self::send).
    unsafe fn send_entry_(&self, entry: &S) -> io::Result<()> {
        let Ok(mut ring) = self.ring.try_borrow_mut() else {
            return Err(ring_is_borrowed());
        };
        push_or_submit(
            &mut *ring,
            |ring| {
                // each submission() call will try to sync the sqe head
                let mut submission = ring.submission();
                // SAFETY: the push copies `entry` into the submission queue,
                // which is a mapping that the ring owns. The contract of
                // this function puts on the caller that every address in
                // `entry` stays valid until the completion of the entry.
                let pushed = unsafe { submission.push(entry) };
                pushed.is_ok()
            },
            |ring| ring.submit_and_wait(0),
        )
    }

    /// The number of requests that [send](Self::send) queued and whose
    /// completion has not been taken from the ring. It counts a request
    /// whose future was dropped.
    pub fn inflight_req(&self) -> usize {
        self.future_data_store.borrow().in_flight()
    }

    /// The number of completions whose `user_data` named no request in
    /// flight. Each of them was dropped.
    pub fn stray_completions(&self) -> u64 {
        self.future_data_store.borrow().strays()
    }

    /// Gives the queued entries to the kernel, and tries again on EINTR.
    /// Returns the number that the kernel took.
    ///
    /// [send](Self::send) only queues. A thread that sends must call this
    /// before it sleeps: without a submit no future completes.
    pub fn submit_queued(&self) -> io::Result<usize> {
        self.submit_queued_by(IoUring::submit)
    }

    /// [submit_queued](Self::submit_queued) with the call that enters the
    /// kernel given, so that a test can interrupt it.
    fn submit_queued_by(
        &self,
        mut submit: impl FnMut(&IoUring<S>) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let Ok(ring) = self.ring.try_borrow() else {
            return Err(ring_is_borrowed());
        };
        retry_on_eintr(|| submit(&ring))
    }

    /// Says if the submission queue holds an entry that the kernel has not
    /// taken. `true` also while the ring is borrowed: then nothing is known.
    pub(crate) fn has_queued(&self) -> bool {
        let Ok(mut ring) = self.ring.try_borrow_mut() else {
            return true;
        };
        !ring.submission().is_empty()
    }

    /// Register a buffer into the ring at runtime, returned the corresponding index.
    ///
    /// # Safety
    ///
    /// The kernel keeps the pages of `buf` after this call returns, for I/O that names
    /// the returned index, and the borrow of `buf` ends with the call. The caller must
    /// keep the memory of `buf` valid, and must not move or free it, until
    /// [unregister_buffer](Self::unregister_buffer) succeeds for the returned index,
    /// or until the ring is destroyed. Dropping this value does not destroy the ring
    /// while a clone of it is alive. A call that
    /// returns an error registers nothing, and asks nothing of the caller.
    ///
    /// Three cases make that time longer. A request that names the index and is
    /// not complete keeps the buffer in the kernel after the unregister: the
    /// memory must stay valid until each such request has completed. A ring that
    /// got the buffers of this one (`register_buffers_clone` of the submitter)
    /// keeps them until they are removed from it too, or until it is destroyed.
    /// A copy of the ring's fd (`dup`, `fork`, an fd sent to another process)
    /// keeps the ring, so the ring is not destroyed while a copy is open.
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed when the call gets to its kernel
    /// call, which no code outside this crate can do. The index that the call
    /// took is then free again. A call that the index table refuses does not
    /// get there, and does not panic.
    pub unsafe fn register_buffer(&self, buf: &mut [u8]) -> Result<u32, Error> {
        let bufs = [libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        }];
        self.inner.buffers.register(|idx| {
            let ring = self.ring.borrow();
            // SAFETY: the iovec describes `buf`. The dependency asks that this
            // memory stays valid until the buffer is unregistered or the ring is
            // destroyed; the contract of this function puts that on the caller.
            // The kernel does not read the iovec after the call.
            unsafe { ring.submitter().register_buffers_update(idx, &bufs, None) }
        })
    }

    /// Similar to [register_buffer](Self::register_buffer), but instead of actually
    /// register the buffer, just occupy an index of the sparse buffer table. So futher
    /// buffer register will not use the returned index.
    /// Typically used by `UBLK_F_AUTO_BUF_REG`.
    pub fn occupy_sparse_buffer_index(&self) -> Result<u32, Error> {
        self.inner.buffers.occupy()
    }

    /// Give back an index that
    /// [occupy_sparse_buffer_index](Self::occupy_sparse_buffer_index) returned.
    /// It makes no kernel call.
    ///
    /// It does not tell an occupied index from a registered one. With the index
    /// of a buffer that [register_buffer](Self::register_buffer) registered, it
    /// frees the index and the kernel keeps the buffer: the next registration
    /// gets the same index and replaces the buffer in the kernel. Use
    /// [unregister_buffer](Self::unregister_buffer) for a registered buffer.
    pub fn release_sparse_buffer_index(&self, idx: u32) -> Result<(), Error> {
        self.inner.buffers.release(idx)
    }

    /// Unregister a single buffer registered by [register_buffer][Self::register_buffer].
    ///
    /// The arguments is the index returned by [register_buffer][Self::register_buffer].
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed when the call gets to its kernel
    /// call. The index stays in use. A call that the index table refuses does
    /// not get there, and does not panic.
    pub fn unregister_buffer(&self, idx: u32) -> Result<(), Error> {
        let bufs = [libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        }];
        self.inner.buffers.unregister(idx, || {
            let ring = self.ring.borrow();
            // SAFETY: a null iovec of length 0 removes the entry at `idx`; the
            // kernel reads no memory through it.
            unsafe { ring.submitter().register_buffers_update(idx, &bufs, None) }
        })
    }

    /// Puts `entry` in the submission queue, and returns the future of its
    /// completion. It does not enter the kernel, but to make room when the
    /// queue is full: see [submit_queued](Self::submit_queued).
    ///
    /// Caller should not pass any user data in the entry. It will be overwritten
    /// by this function.
    ///
    /// A slot of the file table that the entry uses (`IOSQE_FIXED_FILE`, the
    /// fixed input of a splice or tee, a cancel by slot) stays bound until
    /// the request ends:
    /// [register_fd](Self::register_fd) and
    /// [unregister_fd_sync](Self::unregister_fd_sync) refuse its index, also
    /// after the future was dropped. Not held: the slot that a message to
    /// another ring fills there, the slot whose file it sends, and what
    /// is changed through the submitter of a [borrow](Self::borrow). A
    /// registered buffer needs no such hold: fixed I/O checks its address
    /// against the buffer that is then in the slot, so it reaches the same
    /// memory or fails.
    ///
    /// `Err`: the entry was not queued, and no completion will come for it.
    /// The kind is `ResourceBusy` while a caller holds a
    /// [borrow](Self::borrow) of the ring. It is `InvalidInput` for an entry
    /// with the flag `IOSQE_CQE_SKIP_SUCCESS`, which posts no completion when
    /// it succeeds.
    ///
    /// The kind is `InvalidInput` too, and the error names the reason, for
    /// what this function does not support:
    ///
    /// - `IOSQE_IO_LINK` and `IOSQE_IO_HARDLINK`: a chain cannot cross a
    ///   submit, and a submit can come between two entries of this function.
    /// - `IOSQE_IO_DRAIN`: the entry, and each one queued after it, would wait
    ///   for every entry before it, also a cancel of one that never ends.
    /// - `IOSQE_BUFFER_SELECT`: the future does not give the number of the
    ///   buffer that the kernel picks.
    /// - An opcode that is not one of: no-op, read, write, fixed read and
    ///   write, fsync, poll add, async cancel, splice and tee. A message to a
    ///   ring is not one of them: its target would not receive what it carries.
    /// - A multishot poll: the one result of the future would not show its
    ///   earlier events.
    ///
    /// An entry that a caller pushes itself, through `submission_shared` of a
    /// borrow, must have a `user_data` below `1 << 32`: such a value names no
    /// request of this function. Its result is lost on a ring where
    /// [handle_completion](Self::handle_completion) runs: see there.
    ///
    /// Each opcode above answers with a plain number: no request of this
    /// function returns a new descriptor.
    ///
    /// # Safety
    ///
    /// Nothing but the entries of this function may post a completion on this
    /// ring with a `user_data` of `1 << 32` or more, also not a raw push or a
    /// message from a ring that does not use this function.
    ///
    /// For every range of memory that `entry` names, directly or through an
    /// array that it points to:
    ///
    /// - The whole range, from its address over its whole length, lies in one
    ///   live allocation or mapping (for fixed I/O, also in the registered
    ///   buffer that the entry names). A stable address is not enough.
    /// - It is readable where the kernel reads it (a write) and writable
    ///   where the kernel writes it (a read).
    /// - Every byte that the kernel reads is initialized.
    /// - While the kernel may write it, nothing else reads or writes it, no
    ///   Rust reference to it exists, and no other request names it.
    /// - While the kernel may read it, nothing writes it, also not through
    ///   another owner of shared memory or through interior mutability.
    ///
    /// All of this holds from this call until the completion of this entry
    /// is seen: the returned future gives a value. A dropped future, a
    /// cancel (its own completion is not the one of this entry), a time
    /// limit, a dropped ring and a stopped
    /// [handle_completion](Self::handle_completion) do not end it. If the
    /// completion can no longer be seen, it holds for as long as the process
    /// runs.
    ///
    /// Each file that `entry` names by descriptor stays open, and the same
    /// file, for the same time.
    ///
    /// A call that returns an error asks nothing of the caller.
    pub unsafe fn send(&self, entry: S) -> io::Result<RingFuture> {
        if posts_no_success_completion(&entry) {
            let refused = io::Error::new(io::ErrorKind::InvalidInput, SKIP_SUCCESS_REFUSED);
            return Err(refused);
        }
        if let Some(reason) = unsupported(&entry) {
            let refused = io::Error::new(io::ErrorKind::InvalidInput, reason);
            return Err(refused);
        }
        let files = named_files(&entry);
        let Some(fut) = self.prepare_fut() else {
            return Err(io::Error::other("no user data is left for a new entry"));
        };
        let mut store = self.future_data_store.borrow_mut();
        store.name_files(fut.as_user_data(), files);
        drop(store);
        let entry = entry.user_data(fut.as_user_data());
        // SAFETY: the contract of this function is the one of `send_entry_`.
        let sent = unsafe { self.send_entry_(&entry) };
        if let Err(err) = sent {
            // No completion will come for the entry: free the slot now.
            let mut store = self.future_data_store.borrow_mut();
            let waker = store.give_back(fut.as_user_data());
            drop(store);
            drop(waker);
            return Err(err);
        }
        Ok(fut)
    }

    /// Refuses the index of a slot that a request in flight names.
    fn file_is_free(&self, idx: u32) -> Result<(), Error> {
        if self.future_data_store.borrow().names_file(idx) {
            return Err(Error::IndexInUse(FILE_IN_USE, idx));
        }
        Ok(())
    }

    /// Register a fd into the ring at runtime, returned the correspdoning index.
    ///
    /// You should set [nr_sparse_file](AsyncIoRingBuilder::nr_sparse_file) when build io uring.
    ///
    /// The fd is borrowed, so it is open: the kernel takes an fd of -1 as "empty
    /// this slot" and an fd of -2 as "leave this slot", and answers success for
    /// both, so a raw number could give an index with no file behind it. The
    /// ring keeps a reference of its own to the file: the caller may close the
    /// fd after the call.
    ///
    /// [Error::IndexInUse]: a request that [send](Self::send) queued names
    /// the slot that this call would fill. It can succeed after that request
    /// has ended.
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed when the call gets to its kernel
    /// call, which no code outside this crate can do. The index that the call
    /// took is then free again. A call that the index table refuses does not
    /// get there, and does not panic. A panic in the drop of the caller's own
    /// `fd` comes after the kernel call: the kernel then holds the file, and the
    /// index stays in use.
    pub fn register_fd<R>(&self, fd: R) -> Result<u32, Error>
    where
        R: AsFd,
    {
        let raw = fd.as_fd().as_raw_fd();
        self.inner.files.register_if(
            |idx| self.file_is_free(idx),
            |idx| {
                let ring = self.ring.borrow();
                let updated = ring.submitter().register_files_update(idx, &[raw]);
                updated.map(drop)
            },
        )
    }

    /// Unregister a single fd registered by [register_fd][Self::register_fd].
    ///
    /// The arguments is the index returned by [register_fd][Self::register_fd].
    ///
    /// [Error::IndexInUse]: a request that [send](Self::send) queued still
    /// names the slot. The index stays in use: call again after that request
    /// has ended.
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed when the call gets to its kernel
    /// call. The index stays in use. A call that the index table refuses does
    /// not get there, and does not panic.
    pub fn unregister_fd_sync(&self, idx: u32) -> Result<(), Error> {
        self.file_is_free(idx)?;
        self.inner.files.unregister(idx, || {
            let ring = self.ring.borrow();
            ring.submitter().register_files_update(idx, &[-1]).map(drop)
        })
    }
}

#[cfg(test)]
mod tests;
