// Ported from AgentENV storage/overlaybd/src/backend/local.rs L1-14 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L17-17 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L20-197 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L202-209 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L237-291 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L302-397 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L586-642 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L687-847 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/backend/local.rs L869-871 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use crate::lsmt_file::error::{Context, FileError, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use nix::errno::Errno;
use nix::fcntl::{FcntlArg, fcntl};
use std::cmp::min;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::lsmt_file::aligned_buffer::AlignedBuffer;
use crate::lsmt_file::io::virtual_file::{BlockingRead, VirtualFile};
use crate::lsmt_file::sys;
use tokio::sync::Notify;

const DIRECT_IO_ALIGNMENT: usize = 512;
#[cfg(test)]
const BUFFERED_PWRITE_FAST_PATH_MAX: usize = 4096;

/// Builder for constructing a [`LocalFile`] with a fluent API.
///
/// # Example
/// ```ignore
/// let file = LocalFile::builder()
///     .read(true)
///     .write(true)
///     .create(true)
///     .open(path)?;
/// ```
pub struct LocalFileBuilder {
    read: bool,
    write: bool,
    create: bool,
    truncate: bool,
    mode: u32,
    direct_io: bool,
}

impl Default for LocalFileBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalFileBuilder {
    pub fn new() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            truncate: false,
            mode: 0o644,
            direct_io: false,
        }
    }

    /// Set whether reading is enabled (default: `true`).
    pub fn read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Set whether writing is enabled (default: `true`).
    pub fn write(mut self, write: bool) -> Self {
        self.write = write;
        self
    }

    /// Set whether the file should be created if it doesn't exist (default: `true`).
    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Set whether the file should be truncated on open (default: `false`).
    pub fn truncate(mut self, truncate: bool) -> Self {
        self.truncate = truncate;
        self
    }

    /// Set the file permission mode (default: `0o644`).
    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }

    /// Enable O_DIRECT for aligned I/O (default: `false`).
    pub fn direct_io(mut self, direct_io: bool) -> Self {
        self.direct_io = direct_io;
        self
    }

    /// Open the file at the given path with the configured options.
    pub fn open(self, path: impl AsRef<Path>) -> Result<LocalFile> {
        self.open_asking(path.as_ref(), sys::direct_io_alignment)
    }

    /// [`Self::open`], where `ask` gives the alignment that direct I/O on the opened file
    /// needs, if the system reports it.
    pub(crate) fn open_asking(
        self,
        path: &Path,
        ask: impl FnOnce(&File) -> Option<(u32, u32)>,
    ) -> Result<LocalFile> {
        let path = path.to_path_buf();
        if self.truncate && !self.write {
            let refused = std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "truncate needs write access",
            );
            return Err(refused).with_context(|| format!("open {}", path.display()));
        }
        let mut options = OpenOptions::new();
        options
            .read(self.read)
            .write(self.write)
            .create(self.create)
            .truncate(self.truncate)
            .mode(self.mode);

        if self.direct_io
            && let Some(flag) = sys::direct_io_open_flag()
        {
            options.custom_flags(flag);
        }

        // With direct I/O the open can still be refused once the file is open, and a file must
        // not be emptied by an open that returns an error. So there the open call does not
        // truncate, and the cut to length 0 comes after the checks.
        let truncate_after_setup = truncate_after_direct_io_setup(self.truncate, self.direct_io);
        if truncate_after_setup {
            options.truncate(false);
        }

        let file = options.open(&path)?;
        if self.direct_io {
            check_direct_io_alignment(&path, ask(&file))?;
            // Platforms with no open-time flag finish the job here (macOS
            // `fcntl(F_NOCACHE)`). Propagating the failure rather than quietly
            // handing back a cached file keeps `direct_io(true)` meaning one
            // thing everywhere, including the alignment rules enforced in
            // `write_at_sync`.
            sys::enable_direct_io(&file)
                .with_context(|| format!("enable direct io on {}", path.display()))?;
        }
        // Only a regular file is cut, as with `O_TRUNC`.
        if truncate_after_setup
            && file
                .metadata()
                .with_context(|| format!("stat {}", path.display()))?
                .is_file()
        {
            file.set_len(0)
                .with_context(|| format!("truncate {} after direct io setup", path.display()))?;
        }

        Ok(LocalFile::holding(path, file, self.direct_io, self.write))
    }
}

/// Refuses direct I/O on a file that needs more than [`DIRECT_IO_ALIGNMENT`]. `reported` is
/// the alignment of memory and of offsets that the system reports for the file, if it does.
pub(crate) fn check_direct_io_alignment(path: &Path, reported: Option<(u32, u32)>) -> Result<()> {
    let Some((memory, offset)) = reported else {
        return Ok(());
    };
    ensure!(
        memory.max(offset) as usize <= DIRECT_IO_ALIGNMENT,
        "direct I/O on {} needs an alignment of {memory} bytes for memory and {offset} for \
         offsets; only {DIRECT_IO_ALIGNMENT} is supported",
        path.display()
    );
    Ok(())
}

/// Whether [`LocalFileBuilder::open`] cuts the file to length 0 after the checks and the
/// setup of direct I/O, and not in the open call.
fn truncate_after_direct_io_setup(truncate: bool, direct_io: bool) -> bool {
    truncate && direct_io
}

/// Read into `buf` with `pread`, from `offset` on, and return the count of bytes read. The
/// read ends when `buf` is full, when `pread` gives 0, and after a count that is not a
/// multiple of `unit`. A direct read gives the sector as `unit`: the next `pread` would
/// start inside a sector, which direct I/O can refuse with `EINVAL`. A buffered read gives 1.
pub(crate) fn read_in_units(
    offset: u64,
    buf: &mut [u8],
    unit: usize,
    mut pread: impl FnMut(&mut [u8], u64) -> std::io::Result<usize>,
) -> Result<usize> {
    let mut read = 0;
    while read < buf.len() {
        let read_offset = offset
            .checked_add(read as u64)
            .context("read_up_to_at offset overflow")?;
        let (_, rest) = buf.split_at_mut(read);
        match pread(rest, read_offset) {
            Ok(0) => break,
            Ok(n) => {
                read += n;
                if !n.is_multiple_of(unit) {
                    break;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                continue;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(read)
}

/// The pool tasks of one [`LocalFile`] that change the file and have not ended.
#[derive(Default)]
struct PoolWrites {
    running: AtomicUsize,
    none: Notify,
}

/// Counts one such task until it is dropped. The closure of the task owns it, so it is
/// dropped when the closure returns or panics, and also when the runtime drops a closure
/// that it never ran.
struct PoolWrite(Arc<LocalFileInner>);

impl Drop for PoolWrite {
    fn drop(&mut self) {
        let writes = &self.0.pool_writes;
        if writes.running.fetch_sub(1, Ordering::SeqCst) == 1 {
            writes.none.notify_waiters();
        }
    }
}

/// Shared state of a [`LocalFile`], held behind an `Arc`.
///
/// Split out from `LocalFile` so that the `'static` closures handed to
/// [`tokio::task::spawn_blocking`] can own a cheap `Arc` clone. A closure that
/// borrowed `&self` instead would not outlive the async method's frame, which
/// `spawn_blocking`'s `'static` bound rejects.
struct LocalFileInner {
    path: PathBuf,
    file: File,
    direct_io: bool,
    /// Whether the file was opened with `write`. The descriptor is not asked: on macOS an
    /// open of `/dev/fd/N` duplicates the descriptor `N` with the access that it has.
    writable: bool,
    pool_writes: PoolWrites,
    /// Test-only probe counting synchronous positional-write submissions (the
    /// buffered small-write fast path plus explicit sync-pwrite calls).
    #[cfg(test)]
    write_calls: std::sync::atomic::AtomicU64,
}

/// A started write, discard or preallocation runs to its end even if the caller stops waiting
/// for it, so a caller that repairs the same range must wait for it.
pub struct LocalFile {
    inner: Arc<LocalFileInner>,
}

impl fmt::Debug for LocalFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFile")
            .field("path", &self.inner.path)
            .finish_non_exhaustive()
    }
}

impl LocalFile {
    /// Create a [`LocalFileBuilder`].
    ///
    /// The builder defaults to read+write+create, mode 0o644, no truncate, no
    /// direct I/O – the same defaults the old `LocalFileOpenOptions::default()`
    /// had.
    pub fn builder() -> LocalFileBuilder {
        LocalFileBuilder::new()
    }

    /// A [`LocalFile`] over a file that is already open. The call opens, makes and cuts
    /// nothing. `path` is only what errors and [`Self::path`] give. Direct I/O, with its
    /// alignment rules, is on where the descriptor has the `O_DIRECT` flag; on a platform
    /// without that open flag the file is buffered. A descriptor with `O_APPEND` is
    /// refused, and so is one with direct I/O on a file for which the system reports a need
    /// of more than 512 bytes of alignment, as [`LocalFileBuilder::open`] refuses it. Where
    /// it reports none (no `STATX_DIOALIGN`), nothing is refused here.
    ///
    /// The flags are read once, in this call: no other holder of the descriptor, or of a
    /// copy of it, may change them after the file is handed over. `O_APPEND` set later
    /// makes a positioned write go to the end of the file without an error. Give regular
    /// files only: the call does not look at the kind of the file, so a folder, a pipe or
    /// a device is taken. A read-only or write-only descriptor is taken too; a change
    /// through the first is refused by name, and a read of the second fails at use
    /// with `EBADF`.
    pub fn from_file(file: File, path: PathBuf) -> Result<Self> {
        let flags = fcntl(&file, FcntlArg::F_GETFL)
            .with_context(|| format!("read the flags of {}", path.display()))?;
        // Linux writes at the end of such a file, whatever offset the write names.
        ensure!(
            flags & libc::O_APPEND == 0,
            "{} is open for append: a write would not go to its offset",
            path.display()
        );
        let direct_io = sys::direct_io_open_flag().is_some_and(|flag| flags & flag != 0);
        let writable = flags & libc::O_ACCMODE != libc::O_RDONLY;
        if direct_io {
            check_direct_io_alignment(&path, sys::direct_io_alignment(&file))?;
        }
        Ok(Self::holding(path, file, direct_io, writable))
    }

    fn holding(path: PathBuf, file: File, direct_io: bool, writable: bool) -> Self {
        Self {
            inner: Arc::new(LocalFileInner {
                path,
                file,
                direct_io,
                writable,
                pool_writes: PoolWrites::default(),
                #[cfg(test)]
                write_calls: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    /// Convenience: create-and-truncate (equivalent to the old `LocalFile::new`).
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        Self::builder().truncate(true).open(path)
    }

    /// Convenience: open read-only (equivalent to the old `LocalFile::open_ro`).
    pub fn open_ro(path: impl AsRef<Path>) -> Result<Self> {
        Self::builder().write(false).create(false).open(path)
    }

    /// Convenience: open read-write with optional create (equivalent to the old
    /// `LocalFile::open_rw`).
    pub fn open_rw(path: impl AsRef<Path>, create: bool) -> Result<Self> {
        Self::builder().create(create).open(path)
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Test-only probe: number of synchronous positional-write submissions issued
    /// through the buffered small-write fast path and
    /// [`Self::write_at_sync_pwrite`].
    #[cfg(test)]
    pub fn write_calls(&self) -> u64 {
        self.inner.write_calls()
    }

    /// Run one blocking file operation on the Tokio blocking pool.
    ///
    /// The closure receives an owned `Arc<LocalFileInner>` clone rather than a
    /// borrow of `self`, which is what lets it satisfy `spawn_blocking`'s
    /// `'static` bound.
    ///
    /// On the ublk queue threads (`current_thread` runtime driving a
    /// `LocalSet`) awaiting the join handle parks the runtime, which runs the
    /// `on_thread_park` io_uring submit and lets the other queue tasks make
    /// progress — the whole point of not running these syscalls inline.
    async fn offload<F, T>(&self, op: &'static str, f: F) -> Result<T>
    where
        F: FnOnce(&LocalFileInner) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || f(&inner))
            .await
            .map_err(|e| FileError::msg(format!("LocalFile {op} join blocking task failed: {e:?}")))
            .flatten()
    }

    /// [`Self::offload`] for an operation that changes the bytes or the size of the file:
    /// the pool task is counted until it ends.
    async fn offload_write<F, T>(&self, op: &'static str, f: F) -> Result<T>
    where
        F: FnOnce(&LocalFileInner) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.inner
            .pool_writes
            .running
            .fetch_add(1, Ordering::SeqCst);
        let counted = PoolWrite(self.inner.clone());
        self.offload(op, move |inner| {
            let _counted = counted;
            f(inner)
        })
        .await
    }
}

impl LocalFileInner {
    /// Test-only probe, see [`LocalFile::write_calls`].
    #[cfg(test)]
    fn write_calls(&self) -> u64 {
        self.write_calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Refuses a change of a file that was not opened for writing, by the name of the call.
    fn require_write(&self, op: &str) -> Result<()> {
        if self.writable {
            return Ok(());
        }
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)).with_context(|| {
            format!(
                "LocalFile {op} refused: {} was not opened for writing",
                self.path.display()
            )
        })
    }

    fn to_off_t(offset: u64) -> Result<libc::off_t> {
        libc::off_t::try_from(offset).context(format!("offset {offset} does not fit in off_t"))
    }

    /// Read as most `buf.len()` bytes into `buf`.
    ///
    /// Return the number of read bytes.
    fn read_into_at(file: &impl FileExt, offset: u64, buf: &mut [u8]) -> Result<usize> {
        read_in_units(offset, buf, 1, |rest, at| file.read_at(rest, at))
    }

    fn align_down(value: u64, alignment: u64) -> u64 {
        debug_assert!(alignment.is_power_of_two());
        value & !(alignment - 1)
    }

    fn align_up(value: u64, alignment: u64) -> u64 {
        debug_assert!(alignment.is_power_of_two());
        value.saturating_add(alignment - 1) & !(alignment - 1)
    }

    /// Read at most `len` bytes (as much as possible) started at `offset`.
    ///
    /// Note the returned Bytes might be shorter than `len`.
    fn read_buffered_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let mut buf = vec![0u8; len];
        let n = Self::read_into_at(&self.file, offset, &mut buf)?;
        buf.truncate(n);
        Ok(Bytes::from(buf))
    }

    fn read_direct_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let size = self.file.metadata()?.len();
        if offset >= size {
            return Ok(Bytes::new());
        }

        let expected = min((size - offset) as usize, len);
        let alignment = DIRECT_IO_ALIGNMENT as u64;
        let aligned_offset = Self::align_down(offset, alignment);
        let head =
            usize::try_from(offset - aligned_offset).context("read offset delta overflow")?;
        let aligned_end = Self::align_up(offset + expected as u64, alignment);
        let aligned_len = usize::try_from(aligned_end.saturating_sub(aligned_offset))
            .context("aligned read length overflow")?;
        let mut buffer = AlignedBuffer::new(aligned_len, DIRECT_IO_ALIGNMENT)?;
        let got = read_in_units(
            aligned_offset,
            buffer.as_mut(),
            DIRECT_IO_ALIGNMENT,
            |rest, at| self.file.read_at(rest, at),
        )?;
        if got <= head {
            return Ok(Bytes::new());
        }
        let tail = (head + expected).min(got);
        let buffer = buffer.into_sub_range(head..tail)?;
        Ok(Bytes::from_owner(buffer))
    }

    fn read_at_sync(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        if self.direct_io {
            return self.read_direct_at(offset, len);
        }
        self.read_buffered_at(offset, len)
    }

    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            let data = self.read_direct_at(offset, dst.len())?;
            let n = data.len();
            let (dst, _) = dst.split_at_mut(n);
            dst.copy_from_slice(&data);
            return Ok(n);
        }
        Self::read_into_at(&self.file, offset, dst)
    }

    /// The two rules of a direct write: the offset and the length are multiples of the
    /// sector. `write_at_sync` calls this before its write, and `write_at` calls it on the
    /// calling thread before it copies the bytes.
    fn check_direct_write(offset: u64, len: usize) -> Result<()> {
        ensure!(
            offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64),
            "write_at_sync: offset {offset} is not aligned to {DIRECT_IO_ALIGNMENT}"
        );
        ensure!(
            len.is_multiple_of(DIRECT_IO_ALIGNMENT),
            "write_at_sync: buf len {len} is not aligned to {DIRECT_IO_ALIGNMENT}"
        );
        Ok(())
    }

    fn write_at_sync(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.direct_io {
            Self::check_direct_write(offset, buf.len())?;
        }
        #[cfg(test)]
        self.write_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.direct_io && !(buf.as_ptr() as usize).is_multiple_of(DIRECT_IO_ALIGNMENT) {
            let mut aligned = AlignedBuffer::new(buf.len(), DIRECT_IO_ALIGNMENT)?;
            aligned.as_mut().copy_from_slice(buf);
            self.file.write_all_at(aligned.as_ref(), offset)?;
            return Ok(buf.len());
        }
        self.file.write_all_at(buf, offset)?;
        Ok(buf.len())
    }
}

impl BlockingRead for LocalFile {
    /// Synchronous positional read into `dst` for callers already executing on
    /// a dedicated blocking pool thread.
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.inner.read_at_into_sync(offset, dst)
    }
}

#[async_trait]
impl VirtualFile for LocalFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.offload("read_at", move |inner| inner.read_at_sync(offset, len))
            .await
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        Some(self)
    }

    async fn wait_for_pool_writes(&self) {
        let writes = &self.inner.pool_writes;
        loop {
            // Made before the count is read, so that the last task cannot end unseen.
            let none = writes.none.notified();
            if writes.running.load(Ordering::SeqCst) == 0 {
                return;
            }
            none.await;
        }
    }

    /// Offloaded: the `pread` runs on the blocking pool, into memory that the
    /// pool task owns, and the bytes are then copied to `dst` on the calling
    /// thread. That is one copy, for a buffered file and for direct I/O alike:
    /// a direct read fills an aligned buffer in any case. The borrowed `dst`
    /// cannot go to the pool itself: the closure of
    /// [`tokio::task::spawn_blocking`] must be `'static`, and a pool task
    /// cannot be cancelled, so it could write to `dst` after the future was
    /// dropped. When the future is dropped, the read runs to its end on the
    /// pool and `dst` is not written. Where no runtime is entered the call
    /// panics in [`tokio::task::spawn_blocking`]; on a runtime that is shut
    /// down it returns an error that names the call.
    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let len = dst.len();
        let data = self
            .offload("read_at_into", move |inner| inner.read_at_sync(offset, len))
            .await?;
        let n = data.len();
        let (dst, _) = dst.split_at_mut(n);
        dst.copy_from_slice(&data);
        Ok(n)
    }

    /// Offloaded: the `pwrite` runs on the blocking pool. The bytes of `buf`
    /// are first copied, on the calling thread, to memory that the pool task
    /// owns, because the borrowed `buf` cannot go to the pool (see
    /// [`Self::read_at_into`]). That is the one copy of the call. With direct
    /// I/O the copy is made into an aligned buffer, so the write on the pool
    /// makes no second copy, and the offset and the length are checked before
    /// the copy: a refused write copies nothing and starts no pool task.
    ///
    /// Dropping the future of a `write_at` that was polled and is `Pending`
    /// is not a cancel: while the runtime lives, the pool task writes its own
    /// copy. A future that was never polled starts no pool task and writes
    /// nothing. When the runtime shuts down while the write waits for the
    /// pool, the write may or may not be made: a caller that awaits gets the
    /// result of the write or the join error, and a caller that dropped the
    /// future gets nothing. So a caller that drops the future (a timeout,
    /// `select!`) does not know whether or when the bytes land, and where the
    /// pool has more than one thread the dropped write can overwrite a later
    /// write of the same range; that last case is by reasoning, and no test
    /// shows it. [`Self::write_bytes_at`] has the same property, in the
    /// source too.
    ///
    /// The panic where no runtime is entered and the error on a runtime that
    /// is shut down are those of [`Self::read_at_into`]. A caller that owns
    /// its payload should prefer [`Self::write_bytes_at`], which copies it
    /// only for direct I/O from a buffer that is not aligned.
    async fn write_at(&self, offset: u64, buf: &[u8]) -> Result<usize> {
        self.inner.require_write("write_at")?;
        if buf.is_empty() {
            return Ok(0);
        }
        let data = if self.inner.direct_io {
            LocalFileInner::check_direct_write(offset, buf.len())?;
            let mut aligned = AlignedBuffer::new(buf.len(), DIRECT_IO_ALIGNMENT)?;
            aligned.as_mut().copy_from_slice(buf);
            Bytes::from_owner(aligned)
        } else {
            Bytes::copy_from_slice(buf)
        };
        self.offload_write("write_at", move |inner| inner.write_at_sync(offset, &data))
            .await
    }

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        self.inner.require_write("write_bytes_at")?;
        if data.is_empty() {
            return Ok(0);
        }
        self.offload_write("write_bytes_at", move |inner| {
            inner.write_at_sync(offset, &data)
        })
        .await
    }

    /// Deliberately inline: this is a bare `fstat`, served from the cached
    /// inode with no I/O, and callers hit it often enough (LSMT stack open,
    /// cache-store size refresh) that a `spawn_blocking` round trip would cost
    /// more than the syscall it offloads.
    async fn size(&self) -> Result<u64> {
        Ok(self.inner.file.metadata()?.len())
    }

    /// Offloaded: `ftruncate` is cheap when growing a sparse file, but a shrink
    /// has to invalidate page cache and free extents while holding the inode
    /// lock exclusively, so it can queue behind in-flight writeback or a
    /// journal commit. It is never on the per-I/O path here (only LSMT
    /// create/resize), so the offload is free.
    ///
    /// Dropping the future after it was polled does not cancel the pool task, which may
    /// still cut or extend the file later.
    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.require_write("truncate")?;
        self.offload_write("truncate", move |inner| {
            inner.file.set_len(size)?;
            Ok(())
        })
        .await
    }

    /// Offloaded: `fsync` has unbounded latency — it waits for writeback of
    /// every dirty page plus a device flush.
    async fn sync(&self) -> Result<()> {
        self.offload("sync", |inner| {
            inner.file.sync_all()?;
            Ok(())
        })
        .await
    }

    /// Offloaded: `lseek` searches the extents of the file. It needs a Tokio runtime, as
    /// every call on the blocking pool does.
    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        let off = LocalFileInner::to_off_t(offset)?;
        self.offload("seek_data", move |inner| {
            let fd = inner.file.as_raw_fd();
            // SAFETY: `fd` is the descriptor of the file that `inner` keeps open, and
            // `lseek` only reads its scalar arguments.
            let result = unsafe { libc::lseek(fd, off, libc::SEEK_DATA) };
            if result < 0 {
                let err = Errno::last();
                if err == Errno::ENXIO {
                    return Ok(None);
                }
                return Err(err.into());
            }
            let val = u64::try_from(result)
                .context(format!("seek_data returned negative offset {result}"))?;
            Ok(Some(val))
        })
        .await
    }

    /// Offloaded, and needs a Tokio runtime, as [`Self::seek_data`].
    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        let off = LocalFileInner::to_off_t(offset)?;
        self.offload("seek_hole", move |inner| {
            let fd = inner.file.as_raw_fd();
            // SAFETY: `fd` is the descriptor of the file that `inner` keeps open, and
            // `lseek` only reads its scalar arguments.
            let result = unsafe { libc::lseek(fd, off, libc::SEEK_HOLE) };
            if result < 0 {
                let err = Errno::last();
                if err == Errno::ENXIO {
                    return Ok(None);
                }
                return Err(err.into());
            }
            let val = u64::try_from(result)
                .context(format!("seek_hole returned negative offset {result}"))?;
            Ok(Some(val))
        })
        .await
    }

    /// Offloaded: releasing space is real filesystem work — on Linux, freeing
    /// extents plus a journal commit — not a hint, and it sits on a
    /// guest-triggerable path: a guest `fstrim` reaches here in a loop from
    /// `LSMTFile::discard_range`. Inline it would stall every in-flight I/O on
    /// the ublk queue thread.
    ///
    /// The yield point this adds only widens an existing window:
    /// `discard_range` takes the index write lock *after* this call returns, so
    /// a concurrent read can already resolve through the pre-discard mapping.
    /// What it finds there is unspecified — Linux's punch zeroes the range,
    /// macOS's `F_PUNCHHOLE` does not — but a read racing an in-flight discard
    /// has no defined result either way.
    async fn discard(&self, offset: u64, len: u64) -> Result<()> {
        self.inner.require_write("discard")?;
        if len == 0 {
            return Ok(());
        }
        // A hint about space only: it makes no promise that the range reads back
        // as zeros, and a range too small to cover a block releases nothing and
        // still succeeds. Real syscall failures are still propagated, unlike the
        // eviction hints below.
        self.offload_write("discard", move |inner| {
            sys::release_space_hint(inner.file.as_fd(), offset, len)
                .with_context(|| format!("discard {len} bytes at offset {offset}"))
        })
        .await
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.inner.require_write("preallocate")?;
        if len == 0 {
            return Ok(true);
        }
        self.offload_write(
            "preallocate",
            move |inner| match sys::preallocate_extending(inner.file.as_fd(), offset, len) {
                Ok(()) => Ok(true),
                Err(err) if err.is_unsupported() => Ok(false),
                Err(err) => {
                    Err(err).with_context(|| format!("preallocate {len} bytes at offset {offset}"))
                }
            },
        )
        .await
    }

    async fn reserve(&self, offset: u64, len: u64) -> Result<bool> {
        self.inner.require_write("reserve")?;
        if len == 0 {
            return Ok(true);
        }
        self.offload_write("reserve", move |inner| {
            reserved(sys::reserve_space(inner.file.as_fd(), offset, len))
                .with_context(|| format!("reserve {len} bytes at offset {offset}"))
        })
        .await
    }

    async fn start_writeback(&self, offset: u64, len: u64) -> Result<bool> {
        if len == 0 {
            return Ok(true);
        }
        if self.inner.direct_io {
            return Ok(false);
        }
        self.offload("start_writeback", move |inner| {
            match sys::start_writeback(inner.file.as_fd(), offset, len) {
                Ok(()) => Ok(true),
                Err(err) if err.is_unsupported() => Ok(false),
                Err(err) => Err(err)
                    .with_context(|| format!("start_writeback {len} bytes at offset {offset}")),
            }
        })
        .await
    }

    /// Offloaded: dropping page-cache residency is advisory, but servicing it
    /// still walks the cache over the range and can queue behind writeback of
    /// any dirty page it finds. No caller is on a hot path — the only in-tree
    /// ones are the ZFile checksum/decompress retry branches — so the offload
    /// costs nothing. Awaiting it keeps the ordering those retries rely on: the
    /// eviction completes before the range is re-read.
    async fn evict_range(&self, offset: u64, len: u64) -> Result<()> {
        self.offload("evict_range", move |inner| {
            match sys::evict_page_cache(inner.file.as_fd(), offset, len) {
                // Advisory, so an unsupported platform is not a failure: dropping
                // cache residency never changes what a read returns. It has to be
                // swallowed rather than propagated because `zfile` calls
                // `evict_range`/`evict_all` with `?` while writing, so turning "this
                // platform has no posix_fadvise" into an error would break ZFile
                // writes on macOS outright. Real errno failures still propagate.
                Err(err) if err.is_unsupported() => Ok(()),
                other => other.map_err(Into::into),
            }
        })
        .await
    }

    /// Offloaded for the same reason as [`Self::evict_range`], and more so:
    /// `len == 0` means "to end of file", so this walks the page cache of an
    /// entire layer file.
    async fn evict_all(&self) -> Result<()> {
        // A zero length means "through end of file". Unsupported is swallowed for
        // the same reason as in `evict_range`.
        self.offload("evict_all", |inner| {
            match sys::evict_page_cache(inner.file.as_fd(), 0, 0) {
                Err(err) if err.is_unsupported() => Ok(()),
                other => other.map_err(Into::into),
            }
        })
        .await
    }
}

/// Whether the space was reserved. A jailed server's filter refuses the call
/// with `EPERM`, which counts as not supported. It then has no room set aside
/// for what it reserved it for, so a full disk can fail a later write or flush.
fn reserved(outcome: sys::SysResult<()>) -> sys::SysResult<bool> {
    match outcome {
        Ok(()) => Ok(true),
        Err(sys::SysError::Errno(Errno::EPERM)) => Ok(false),
        Err(err) if err.is_unsupported() => Ok(false),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod port_tests;
#[cfg(test)]
mod tests;
