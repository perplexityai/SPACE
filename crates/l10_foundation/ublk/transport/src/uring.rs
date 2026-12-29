//! An io_uring ring on the raw system calls: its setup, its mappings, and the
//! four steps of an entry (queue, take back, submit, read the completion). Not
//! from upstream, which uses the `io-uring` crate.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU32, Ordering};

pub(crate) const OP_ASYNC_CANCEL: u8 = 14;
pub(crate) const OP_URING_CMD: u8 = 46;
const SETUP_SQE128: u32 = 1 << 10;
const FEAT_NODROP: u32 = 1 << 1;
const SQ_CQ_OVERFLOW: u32 = 1 << 1;
const ENTER_GETEVENTS: libc::c_uint = 1;
const OFF_SQ_RING: libc::off_t = 0;
const OFF_CQ_RING: libc::off_t = 0x800_0000;
const OFF_SQES: libc::off_t = 0x1000_0000;
/// The size of an entry of a ring of `IORING_SETUP_SQE128`.
const SQE_BYTES: usize = 128;
/// The command area of an entry begins at this byte.
const CMD_AT: usize = 48;

/// What one submission entry says. Every other byte of the entry is 0.
pub(crate) struct Entry {
    pub(crate) opcode: u8,
    /// The `IOSQE_*` flags.
    pub(crate) flags: u8,
    pub(crate) fd: RawFd,
    /// The command number of a `URING_CMD`.
    pub(crate) cmd_op: u32,
    pub(crate) addr: u64,
    pub(crate) len: u32,
    pub(crate) user_data: u64,
    /// The command area of a `URING_CMD`.
    pub(crate) cmd: [u8; 80],
}

/// `struct io_sqring_offsets`.
#[repr(C)]
#[derive(Default, Clone, Copy)]
struct SqOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    flags: u32,
    dropped: u32,
    array: u32,
    resv1: u32,
    user_addr: u64,
}

/// `struct io_cqring_offsets`.
#[repr(C)]
#[derive(Default, Clone, Copy)]
struct CqOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    overflow: u32,
    cqes: u32,
    flags: u32,
    resv1: u32,
    user_addr: u64,
}

/// `struct io_uring_params`.
#[repr(C)]
#[derive(Default, Clone, Copy)]
struct Params {
    sq_entries: u32,
    cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    features: u32,
    wq_fd: u32,
    resv: [u32; 3],
    sq_off: SqOffsets,
    cq_off: CqOffsets,
}

/// The first 48 bytes of `struct io_uring_sqe`.
#[repr(C)]
struct SqeHead {
    opcode: u8,
    flags: u8,
    ioprio: u16,
    fd: i32,
    cmd_op: u32,
    pad1: u32,
    addr: u64,
    len: u32,
    op_flags: u32,
    user_data: u64,
    buf_index: u16,
    personality: u16,
    file_index: u32,
}

/// `struct io_uring_cqe` without `IORING_SETUP_CQE32`.
#[repr(C)]
#[derive(Clone, Copy)]
struct Cqe {
    user_data: u64,
    res: i32,
    flags: u32,
}

const _: () = {
    assert!(size_of::<Params>() == 120);
    assert!(std::mem::offset_of!(Params, sq_off) == 40);
    assert!(std::mem::offset_of!(Params, cq_off) == 80);
    assert!(size_of::<SqeHead>() == CMD_AT);
    assert!(CMD_AT + 80 == SQE_BYTES);
    assert!(size_of::<Cqe>() == 16);
};

/// One shared mapping of the ring file.
struct Map {
    ptr: *mut u8,
    len: usize,
}

impl Map {
    fn new(fd: RawFd, len: usize, offset: libc::off_t) -> io::Result<Self> {
        // SAFETY: a new shared mapping at an address that the kernel chooses;
        // no memory of this process is replaced.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd,
                offset,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            ptr: ptr.cast(),
            len,
        })
    }

    /// The address of `size` bytes at byte `offset` of the mapping.
    fn at(&self, offset: usize, size: usize) -> io::Result<*mut u8> {
        if offset.checked_add(size).is_none_or(|end| end > self.len) {
            return Err(io::Error::other("an offset outside a ring mapping"));
        }
        // SAFETY: `offset` is inside the mapping, as checked above.
        Ok(unsafe { self.ptr.add(offset) })
    }

    /// The 32-bit word at byte `offset`, which the kernel reads and writes too.
    fn word(&self, offset: u32) -> io::Result<&AtomicU32> {
        let at = self.at(offset as usize, 4)?.cast::<AtomicU32>();
        if !at.is_aligned() {
            return Err(io::Error::other("a ring word that is not aligned"));
        }
        // SAFETY: inside the mapping and aligned, as checked above; the mapping
        // lives as long as `self`, and an atomic allows the kernel's writes.
        Ok(unsafe { &*at })
    }
}

impl Drop for Map {
    fn drop(&mut self) {
        // SAFETY: the mapping that `new` made, which nothing uses after this.
        unsafe { libc::munmap(self.ptr.cast(), self.len) };
    }
}

/// A ring of 128-byte entries. It has one user at a time: every step that
/// changes it takes `&mut self`.
pub(crate) struct Ring {
    sq: Map,
    cq: Map,
    sqes: Map,
    params: Params,
    /// Closed last: the mappings above are dropped first.
    fd: OwnedFd,
}

// SAFETY: the value owns its three mappings, and nothing in it is tied to the
// thread that made it.
unsafe impl Send for Ring {}

impl AsRawFd for Ring {
    /// The ring file, which is readable while a completion waits.
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

impl Ring {
    /// A ring of at least `entries` entries. A kernel that can lose a
    /// completion when the completion ring is full is refused.
    pub(crate) fn new(entries: u32) -> io::Result<Self> {
        let mut params = Params {
            flags: SETUP_SQE128,
            ..Default::default()
        };
        // SAFETY: `params` is the `io_uring_params` that the call reads and writes.
        let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, entries, &raw mut params) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = RawFd::try_from(fd).map_err(io::Error::other)?;
        // SAFETY: a new descriptor of the call above, which nothing else owns.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        if params.features & FEAT_NODROP == 0 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the kernel can lose completions",
            ));
        }
        let sq_len = params.sq_off.array as usize + params.sq_entries as usize * size_of::<u32>();
        let cq_len = params.cq_off.cqes as usize + params.cq_entries as usize * size_of::<Cqe>();
        let sqes_len = params.sq_entries as usize * SQE_BYTES;
        Ok(Self {
            sq: Map::new(fd.as_raw_fd(), sq_len, OFF_SQ_RING)?,
            cq: Map::new(fd.as_raw_fd(), cq_len, OFF_CQ_RING)?,
            sqes: Map::new(fd.as_raw_fd(), sqes_len, OFF_SQES)?,
            params,
            fd,
        })
    }

    /// The entries that are queued and that the kernel has not taken.
    pub(crate) fn unsubmitted(&self) -> io::Result<u32> {
        let head = self
            .sq
            .word(self.params.sq_off.head)?
            .load(Ordering::Acquire);
        let tail = self
            .sq
            .word(self.params.sq_off.tail)?
            .load(Ordering::Relaxed);
        Ok(tail.wrapping_sub(head))
    }

    /// Queues one entry. An error leaves nothing queued.
    ///
    /// # Safety
    ///
    /// The kernel acts on the entry at the next [`Self::submit`]: every
    /// descriptor and every address that the entry names, also inside `cmd`,
    /// must be valid for what `opcode` and `cmd_op` make the kernel do with
    /// it, until the completion of the entry.
    pub(crate) unsafe fn push(&mut self, entry: &Entry) -> io::Result<()> {
        if self.unsubmitted()? >= self.params.sq_entries {
            return Err(io::Error::other("the submission ring is full"));
        }
        let sq_off = self.params.sq_off;
        let mask = self.sq.word(sq_off.ring_mask)?.load(Ordering::Relaxed);
        let tail_word = self.sq.word(sq_off.tail)?;
        let tail = tail_word.load(Ordering::Relaxed);
        let index = tail & mask;
        let at = self.sqes.at(index as usize * SQE_BYTES, SQE_BYTES)?;
        let slot = self.sq.word(sq_off.array + index * 4)?;
        let head = SqeHead {
            opcode: entry.opcode,
            flags: entry.flags,
            ioprio: 0,
            fd: entry.fd,
            cmd_op: entry.cmd_op,
            pad1: 0,
            addr: entry.addr,
            len: entry.len,
            op_flags: 0,
            user_data: entry.user_data,
            buf_index: 0,
            personality: 0,
            file_index: 0,
        };
        // SAFETY: `at` has `SQE_BYTES` bytes, and the kernel reads them only
        // after the tail moves past them.
        unsafe { std::ptr::write_bytes(at, 0, SQE_BYTES) };
        // SAFETY: the 48-byte head fits; the entry array is page aligned and
        // the entry size is a multiple of 8.
        unsafe { at.cast::<SqeHead>().write(head) };
        // SAFETY: `CMD_AT` is inside the entry.
        let area = unsafe { at.add(CMD_AT) };
        // SAFETY: the 80 bytes fit behind `CMD_AT` (the assertion above), and
        // the two ranges are different memory.
        unsafe { std::ptr::copy_nonoverlapping(entry.cmd.as_ptr(), area, entry.cmd.len()) };
        slot.store(index, Ordering::Relaxed);
        tail_word.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Takes back the last queued entry. Only for one that the kernel did not
    /// take: without `IORING_SETUP_SQPOLL` it reads the ring only inside a
    /// submit.
    pub(crate) fn unpush(&mut self) -> io::Result<()> {
        let tail = self.sq.word(self.params.sq_off.tail)?;
        tail.store(
            tail.load(Ordering::Relaxed).wrapping_sub(1),
            Ordering::Release,
        );
        Ok(())
    }

    /// Submits what is queued, with no wait for a completion. An error does not
    /// say whether the kernel took the entries: [`Self::unsubmitted`] does.
    pub(crate) fn submit(&mut self) -> io::Result<()> {
        let to_submit = self.unsubmitted()?;
        self.enter(to_submit)
    }

    fn enter(&mut self, to_submit: u32) -> io::Result<()> {
        // SAFETY: the descriptor is open; the signal mask is null with size 0.
        // The entries that the call submits were queued under the contract of
        // `push`.
        let ret = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                self.fd.as_raw_fd(),
                to_submit,
                0_u32,
                ENTER_GETEVENTS,
                std::ptr::null::<libc::sigset_t>(),
                0_usize,
            )
        };
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// The next completion that is there: its `user_data` and its result.
    pub(crate) fn pop(&mut self) -> io::Result<Option<(u64, i32)>> {
        let cq_off = self.params.cq_off;
        let head = self.cq.word(cq_off.head)?.load(Ordering::Relaxed);
        if head == self.cq.word(cq_off.tail)?.load(Ordering::Acquire) {
            // The kernel keeps the completions that did not fit and moves them
            // into the ring at an enter.
            let flags = self.sq.word(self.params.sq_off.flags)?;
            if flags.load(Ordering::Acquire) & SQ_CQ_OVERFLOW == 0 {
                return Ok(None);
            }
            self.enter(0)?;
            if head == self.cq.word(cq_off.tail)?.load(Ordering::Acquire) {
                return Ok(None);
            }
        }
        let index = head & self.cq.word(cq_off.ring_mask)?.load(Ordering::Relaxed);
        let at = cq_off.cqes as usize + index as usize * size_of::<Cqe>();
        let at = self.cq.at(at, size_of::<Cqe>())?;
        // SAFETY: the entry is inside the mapping, and the kernel does not
        // write it again before the head moves past it.
        let cqe = unsafe { at.cast::<Cqe>().read_unaligned() };
        self.cq
            .word(cq_off.head)?
            .store(head.wrapping_add(1), Ordering::Release);
        Ok(Some((cqe.user_data, cqe.res)))
    }
}
