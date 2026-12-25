// Ported from AgentENV storage/util/src/io_ring/uring.rs L1-14, L83-250, L339-431, L440-454,
// L502-509 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.

use io_uring::{IoUring, squeue::EntryMarker as SQEMarker};
use std::cell::{Ref, RefCell};
use std::marker::PhantomData;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::rc::Rc;

use crate::io_ring::error::Error;
use crate::io_ring::sparse_table::{BUFFERS, FILES, SparseTable};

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
    ring: Rc<RefCell<IoUring<S>>>,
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
    pub fn borrow(&self) -> Ref<'_, IoUring<S>> {
        self.ring.borrow()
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
        self.inner.files.register(|idx| {
            let ring = self.ring.borrow();
            let updated = ring.submitter().register_files_update(idx, &[raw]);
            updated.map(drop)
        })
    }

    /// Unregister a single fd registered by [register_fd][Self::register_fd].
    ///
    /// The arguments is the index returned by [register_fd][Self::register_fd].
    ///
    /// # Panics
    ///
    /// Panics if the ring is mutably borrowed when the call gets to its kernel
    /// call. The index stays in use. A call that the index table refuses does
    /// not get there, and does not panic.
    pub fn unregister_fd_sync(&self, idx: u32) -> Result<(), Error> {
        self.inner.files.unregister(idx, || {
            let ring = self.ring.borrow();
            ring.submitter().register_files_update(idx, &[-1]).map(drop)
        })
    }
}

#[cfg(test)]
mod tests;
