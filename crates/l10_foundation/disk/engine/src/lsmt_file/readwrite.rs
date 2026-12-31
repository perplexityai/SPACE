// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1-255 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L267-579 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L606-766 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L812-860 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L895-909 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L951-1073 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1189-1418 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1435-1553 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1558-1798 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1809-1839 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1844-1846 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1853-1861 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/readwrite.rs L1909-1909 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::helper::*;
use super::read_plan::{Part, read_mappings};
use super::readonly::read_step;
use super::types::*;
use crate::lsmt_file::error::FileErrorKind;
use crate::lsmt_file::error::SealError;
use crate::lsmt_file::error::{Context, FileError, Result, SparseMappingError, bail, ensure};
use crate::lsmt_file::helper::check_version;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::stream::{FuturesOrdered, StreamExt};
use std::cmp::min;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, MutexGuard, Notify, RwLock, RwLockWriteGuard, watch};
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

use crate::lsmt_file::io::vfile_io::{
    DirectRead, DirectWrite, FileReader, FileWriter, write_exact, write_exact_bytes,
};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::read_back::check_sealed_layer;
use crate::lsmt_file::readonly::LSMTReadOnlyFile;
use crate::lsmt_file::stack::verify_layer_order;
use crate::lsmt_file::stand_ins::StandIns;
use crate::lsmt_file::types::MAX_SEALED_INDEX_MAPPINGS;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{
    ComboIndex, LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping, push_merged,
};

/// Not in the ported source: the largest `max_io_size`, in bytes. One piece of a write is
/// one mapping of the index, and a mapping holds at most `Segment::MAX_LENGTH` sectors, so
/// this is the largest multiple of 4096 that is at most that many sectors.
const MAX_IO_SIZE_LIMIT: usize =
    Segment::MAX_LENGTH as usize * ALIGNMENT_USIZE / ALIGNMENT_4K * ALIGNMENT_4K;

/// Not in the ported source, which reads one mapping at a time: the most reads of layers
/// that one step of a read waits for at the same time.
const MAX_CONCURRENT_STEP_READS: usize = 8;

// The size that `open` and `create` start with is inside the limit.
const _: () = assert!(MAX_IO_SIZE <= MAX_IO_SIZE_LIMIT);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InflightKind {
    Write,
    UpperRead,
}

#[derive(Clone, Copy, Debug)]
struct InflightEntry {
    id: u64,
    start: u64,
    end: u64,
    kind: InflightKind,
}

#[derive(Default)]
struct InflightState {
    next_id: u64,
    entries: Vec<InflightEntry>,
    exclusive_waiters: usize,
    exclusive_active: bool,
    frozen: bool,
}

impl InflightState {
    fn has_conflict(&self, start: u64, end: u64, kind: InflightKind) -> bool {
        self.exclusive_active
            || (self.exclusive_waiters > 0 && !self.frozen)
            || (self.frozen && kind == InflightKind::Write)
            || self.entries.iter().any(|e| {
                (kind == InflightKind::Write || e.kind == InflightKind::Write)
                    && e.start < end
                    && start < e.end
            })
    }

    fn insert(&mut self, start: u64, end: u64, kind: InflightKind) -> Option<u64> {
        if self.has_conflict(start, end, kind) {
            return None;
        }
        self.next_id = self.next_id.wrapping_add(1);
        let id = self.next_id;
        self.entries.push(InflightEntry {
            id,
            start,
            end,
            kind,
        });
        Some(id)
    }
}

/// Per-range concurrency controller for `HybridReadWrite` and `SparseReadWrite`
/// uppers so disjoint writes run I/O concurrently without holding `LSMTFile::index`.
/// Lock order: awaiting `InflightRanges` -> `LSMTFile::index` -> `InflightRanges::state`.
///
/// Not in the ported source: a seal freezes the writes instead of taking every range. The
/// whole order with `LSMTFile::sync_lock` is: the freeze or every range of
/// `InflightRanges` -> `sync_lock` -> `index`. No holder of `sync_lock` waits for a range,
/// for every range or for the freeze.
struct InflightRanges {
    state: parking_lot::Mutex<InflightState>,
    notify: Notify,
    /// The times that a call has found a range or the index taken and gone to wait, so
    /// that a test can tell that a call waits.
    #[cfg(test)]
    waits: AtomicUsize,
}

impl InflightRanges {
    fn new() -> Self {
        Self {
            state: parking_lot::Mutex::new(InflightState::default()),
            notify: Notify::new(),
            #[cfg(test)]
            waits: AtomicUsize::new(0),
        }
    }

    async fn acquire_write(self: &Arc<Self>, start: u64, end: u64) -> InflightRangeGuard {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(id) = self.state.lock().insert(start, end, InflightKind::Write) {
                return InflightRangeGuard {
                    ranges: Arc::clone(self),
                    id,
                };
            }
            #[cfg(test)]
            self.waits.fetch_add(1, Ordering::Release);
            notified.await;
        }
    }

    fn try_acquire_read_if(
        self: &Arc<Self>,
        start: u64,
        end: u64,
        keep_guard: bool,
    ) -> Result<Option<InflightRangeGuard>, ()> {
        let mut state = self.state.lock();
        if state.has_conflict(start, end, InflightKind::UpperRead) {
            return Err(());
        }
        if !keep_guard {
            return Ok(None);
        }
        let id = state
            .insert(start, end, InflightKind::UpperRead)
            .ok_or(())?;
        Ok(Some(InflightRangeGuard {
            ranges: Arc::clone(self),
            id,
        }))
    }

    async fn acquire_upper_read(self: &Arc<Self>, start: u64, end: u64) -> InflightRangeGuard {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Ok(Some(guard)) = self.try_acquire_read_if(start, end, true) {
                return guard;
            }
            #[cfg(test)]
            self.waits.fetch_add(1, Ordering::Release);
            notified.await;
        }
    }

    async fn acquire_exclusive(self: &Arc<Self>) -> InflightExclusiveGuard {
        self.state.lock().exclusive_waiters += 1;
        let mut guard = InflightExclusiveGuard {
            ranges: Arc::clone(self),
            active: false,
        };
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if !state.exclusive_active && !state.frozen && state.entries.is_empty() {
                    state.exclusive_waiters -= 1;
                    state.exclusive_active = true;
                    guard.active = true;
                    return guard;
                }
            }
            notified.await;
        }
    }
}

impl InflightRanges {
    /// Not in the ported source: refuses new writes a range, and gives every exclusive
    /// caller a wait, until the answer is dropped; then waits until no write holds a
    /// range. Reads do not wait for it and it does not wait for reads.
    async fn freeze_writes(self: &Arc<Self>) -> InflightFreezeGuard {
        let guard = loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if !state.exclusive_active && !state.frozen {
                    state.frozen = true;
                    break InflightFreezeGuard {
                        ranges: Arc::clone(self),
                    };
                }
            }
            notified.await;
        };
        // A read that waited behind an exclusive caller goes on now.
        self.notify.notify_waiters();
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let written = !self
                .state
                .lock()
                .entries
                .iter()
                .any(|e| e.kind == InflightKind::Write);
            if written {
                return guard;
            }
            notified.await;
        }
    }
}

struct InflightFreezeGuard {
    ranges: Arc<InflightRanges>,
}

impl Drop for InflightFreezeGuard {
    fn drop(&mut self) {
        self.ranges.state.lock().frozen = false;
        self.ranges.notify.notify_waiters();
    }
}

struct InflightRangeGuard {
    ranges: Arc<InflightRanges>,
    id: u64,
}

impl Drop for InflightRangeGuard {
    fn drop(&mut self) {
        {
            let mut state = self.ranges.state.lock();
            if let Some(pos) = state.entries.iter().position(|e| e.id == self.id) {
                state.entries.swap_remove(pos);
            }
        }
        self.ranges.notify.notify_waiters();
    }
}

struct InflightExclusiveGuard {
    ranges: Arc<InflightRanges>,
    active: bool,
}

impl Drop for InflightExclusiveGuard {
    fn drop(&mut self) {
        {
            let mut state = self.ranges.state.lock();
            if self.active {
                state.exclusive_active = false;
            } else {
                state.exclusive_waiters -= 1;
            }
        }
        self.ranges.notify.notify_waiters();
    }
}

/// The count of the write tasks of one write file that have not ended, under its uuid, so
/// that an open of the same files can wait for them. An open counts itself too, and its cut
/// of a torn index tail. An open, an undo and a `sync_for_undo` are counted alone: no other
/// task is counted beside one. It holds in this process only.
/// Two opens of one uuid in one process break the count.
static WRITE_TASKS: parking_lot::Mutex<BTreeMap<Uuid, Weak<watch::Sender<usize>>>> =
    parking_lot::Mutex::new(BTreeMap::new());

fn write_tasks(uuid: Uuid) -> Arc<watch::Sender<usize>> {
    let mut all = WRITE_TASKS.lock();
    all.retain(|_, tasks| tasks.strong_count() > 0);
    if let Some(tasks) = all.get(&uuid).and_then(Weak::upgrade) {
        return tasks;
    }
    let tasks = Arc::new(watch::Sender::new(0));
    all.insert(uuid, Arc::downgrade(&tasks));
    tasks
}

/// The value of the count while a task is counted alone.
const ALONE: usize = usize::MAX;

/// One write task, counted until it is dropped.
struct WriteTask(Arc<watch::Sender<usize>>);

impl WriteTask {
    /// Waits while a task is counted alone and counts one more, in one step.
    async fn count(tasks: &Arc<watch::Sender<usize>>) -> Result<Self> {
        Self::claim(tasks, |count| (count != ALONE).then(|| count + 1)).await
    }

    /// As [`Self::count`] without a wait: `None` while a task is counted alone.
    fn try_count(tasks: &Arc<watch::Sender<usize>>) -> Option<Self> {
        let claimed = tasks.send_if_modified(|count| {
            let claimed = *count != ALONE;
            if claimed {
                *count += 1;
            }
            claimed
        });
        claimed.then(|| Self(Arc::clone(tasks)))
    }

    /// Waits until no task is counted and counts one alone, in one step, so that two
    /// callers cannot both get past the wait.
    async fn alone(tasks: &Arc<watch::Sender<usize>>) -> Result<Self> {
        Self::claim(tasks, |count| (count == 0).then_some(ALONE)).await
    }

    /// `next` gives the count with this task in it, or `None` while the task must wait.
    async fn claim(
        tasks: &Arc<watch::Sender<usize>>,
        next: fn(usize) -> Option<usize>,
    ) -> Result<Self> {
        let mut seen = tasks.subscribe();
        loop {
            seen.wait_for(|count| next(*count).is_some())
                .await
                .context("wait for the write tasks")?;
            let claimed = tasks.send_if_modified(|count| {
                let claimed = next(*count);
                if let Some(claimed) = claimed {
                    *count = claimed;
                }
                claimed.is_some()
            });
            if claimed {
                return Ok(Self(Arc::clone(tasks)));
            }
        }
    }
}

impl Drop for WriteTask {
    fn drop(&mut self) {
        self.0.send_modify(|count| {
            *count = if *count == ALONE { 0 } else { *count - 1 };
        });
    }
}

/// The uuids whose undo began to change a file and did not reach the `Ok` of its last
/// `sync`. Nothing takes one out again but that `Ok`. It holds in this process only.
static UNFINISHED_UNDOS: parking_lot::Mutex<BTreeSet<Uuid>> =
    parking_lot::Mutex::new(BTreeSet::new());

/// Takes the mark of `uuid` away, as the end of the process does.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn forget_undo_mark(uuid: Uuid) {
    UNFINISHED_UNDOS.lock().remove(&uuid);
}

/// An error where an undo of `uuid` did not end well.
fn check_undo_mark(uuid: Uuid) -> Result<()> {
    if !UNFINISHED_UNDOS.lock().contains(&uuid) {
        return Ok(());
    }
    let what =
        "an earlier undo_unfinished_seal did not end well: its change may not be on the disk";
    let source = FileError::msg("the earlier call failed, panicked or was cut off").into_cause();
    Err(UndoSyncError { what, source }).context(format!("the upper is not taken: {what}"))
}

/// The answer of the task of a write or of a seal. A panic of the task goes on in the
/// caller.
async fn joined<T>(task: tokio::task::JoinHandle<Result<T>>) -> Result<T> {
    match task.await {
        Ok(answer) => answer,
        Err(err) => match err.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(err) => Err(FileError::msg(format!("the write task did not end: {err}"))),
        },
    }
}

/// The count of mappings that the seal takes from the index under one lock.
const SEAL_WINDOW: usize = 4096;

/// The count of records that the seal encodes and writes in one piece: 1 MiB of them.
const SEAL_PIECE_RECORDS: usize = (1 << 20) / size_of::<DiskSegmentMapping>();

/// The most pieces of records that the seal writes at the same time.
const SEAL_WRITES_IN_FLIGHT: usize = 4;

/// The largest chunk of one preallocation, in bytes.
const MAX_PREALLOC_CHUNK: u64 = 1 << 30;

const HYBRID_WRITEBACK_LAG_BYTES: u64 = 32 * 1024 * 1024;
const HYBRID_WRITEBACK_WINDOW_BYTES: u64 = 16 * 1024 * 1024;

/// Lagging-window async writeback state (`flushed_end == u64::MAX` disables it).
struct AsyncWriteback {
    flushed_end: AtomicU64,
    inflight: AtomicBool,
}

impl AsyncWriteback {
    fn new(enabled: bool, initial_end: u64) -> Self {
        let start = if enabled {
            initial_end & !(ALIGNMENT_4K as u64 - 1)
        } else {
            u64::MAX
        };
        Self {
            flushed_end: AtomicU64::new(start),
            inflight: AtomicBool::new(false),
        }
    }

    fn disable(&self) {
        self.flushed_end.store(u64::MAX, Ordering::Release);
    }

    fn maybe_trigger(self: &Arc<Self>, file: &Arc<dyn VirtualFile>, append_end: u64) {
        let flushed = self.flushed_end.load(Ordering::Relaxed);
        let safe_end =
            append_end.saturating_sub(HYBRID_WRITEBACK_LAG_BYTES) & !(ALIGNMENT_4K as u64 - 1);
        if safe_end.saturating_sub(flushed) < HYBRID_WRITEBACK_WINDOW_BYTES
            || self.inflight.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.inflight.store(false, Ordering::Release);
            return;
        };
        let state = Arc::clone(self);
        let file = Arc::clone(file);
        handle.spawn(async move {
            match file.start_writeback(flushed, safe_end - flushed).await {
                Ok(true) => {
                    state.flushed_end.fetch_max(safe_end, Ordering::Release);
                }
                Ok(false) => state.disable(),
                // Not in the ported source, which turns it off with no word.
                Err(error) => {
                    tracing::warn!(%error, "early write-out failed, and is off for this file");
                    state.disable();
                }
            }
            state.inflight.store(false, Ordering::Release);
        });
    }
}

/// A backed record of a sparse upper names the place of its own sector, after the header
/// block, and ends inside the image of `image` sectors. The extents that stand for the
/// records of an upper without an index file give such places by their construction.
fn check_sparse_mapping(m: &SegmentMapping, image: u64) -> Result<(), SparseMappingError> {
    let logical = m.offset();
    if logical
        .checked_add(u64::from(m.length()))
        .is_none_or(|end| end > image)
    {
        return Err(SparseMappingError::PastImage {
            logical,
            sectors: m.length(),
            image,
        });
    }
    // No overflow: `logical` is inside the image, whose sectors are bytes of a `u64`.
    let expected = HEADER_SIZE / ALIGNMENT + logical;
    if m.moffset != expected {
        return Err(SparseMappingError::Displaced {
            logical,
            physical: m.moffset,
            expected,
        });
    }
    Ok(())
}

struct PlannedHybridOp {
    logical_offset: u64,
    data_offset: usize,
    len: usize,
    phys_offset: u64,
    needs_index_update: bool,
}

/// The `mark_at` of an index file without a sync mark.
const NO_MARK: u64 = u64::MAX;

/// The length of one record of an index file.
const RECORD_SIZE: u64 = size_of::<DiskSegmentMapping>() as u64;

/// Not in the ported source: the id and the virtual size that the header of a write file
/// gives. It reads the header of the data file and nothing else: it takes no index file,
/// recovers nothing and writes nothing, so it can run beside another process that has the
/// write file open. It does not look for the trailer of a seal.
pub async fn read_rw_header(data_file: &Arc<dyn VirtualFile>) -> Result<(Uuid, u64)> {
    let size = data_file.size().await?;
    ensure!(
        size >= HEADER_SIZE,
        "data file is smaller than its header: {size} bytes"
    );
    let header = verify_ht(data_file, false, size).await?;
    ensure!(
        header.is_data_file(),
        "the data file has the header of an index file"
    );
    LSMTFile::rw_layout_from_header(&header)?.ensure_supported()?;
    let virtual_size = header.virtual_size.get();
    ensure_whole_sectors(virtual_size)?;
    let id = parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil);
    Ok((id, virtual_size))
}

/// The size of the data file that a create leaves: its header block.
pub const NEW_DATA_SIZE: u64 = HEADER_SIZE;

/// The size of the index file that a create leaves: its header and the mark of no record.
/// An index file of this size or less has no record of a write.
pub const NEW_INDEX_SIZE: u64 = HEADER_SIZE + RECORD_SIZE;

/// The space of the index file is reserved up to a multiple of this.
const INDEX_RESERVE_STEP: u64 = 4096;

/// The most bytes of one write of [`mend_index`]: a whole number of records.
const MEND_CHUNK: usize = 1 << 20;
const _: () = assert!(MEND_CHUNK.is_multiple_of(RECORD_SIZE as usize));

/// Not in the ported source: writes `records`, the records of an index file with the ones
/// to cut replaced by padding, back at their places, then cuts its torn tail. A record to
/// cut is written over, not cut off, so that the sync marks behind it stay.
///
/// All records are written, not only those past what a mark covers: after a sync that
/// failed, records and marks can be in the page cache only, and the kernel does not write
/// them again. The mark of that sync covers them, so no mark says which are on the disk.
/// The file is synced after the write, before the open takes a write.
///
/// A file can copy the buffer of a write, and the index has no bound before a seal, so
/// the records are written in chunks of [`MEND_CHUNK`] bytes.
async fn mend_index(index: &Arc<dyn VirtualFile>, records: &[u8]) -> Result<()> {
    let offsets = (HEADER_SIZE..).step_by(MEND_CHUNK);
    for (offset, chunk) in offsets.zip(records.chunks(MEND_CHUNK)) {
        write_exact(&DirectWrite, index.as_ref(), offset, chunk).await?;
    }
    LSMTFile::truncate_torn_index_tail(index).await?;
    if !records.is_empty() {
        index.sync().await?;
    }
    Ok(())
}

/// Marks a file as failed when it is dropped while `armed`: a sync of its two files that
/// returns an error or is dropped leaves the mark.
struct SyncMark<'a> {
    failed: &'a AtomicBool,
    armed: bool,
}

impl Drop for SyncMark<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.failed.store(true, Ordering::Release);
        }
    }
}

/// A refusal of [`undo_unfinished_seal`] that a second call does not change. Every other
/// error of it is that of a call on a file, or has [`UndoSyncError`] in its cause chain.
/// The call can be made again after an error from before its first change. After a later
/// one it is refused in this process, as the comment on that function says.
fn undo_refusal(what: impl std::fmt::Display) -> FileError {
    FileError::msg(format!("undo_unfinished_seal refused: {what}"))
}

/// Not in the ported source: the change of an [`undo_unfinished_seal`] may not be on the
/// disk. It is the cause of the error of a call one of whose `sync`s failed, and of the error
/// of every later undo and open of that uuid in the same process after a call that did not
/// end well once it had begun to change the files.
///
/// It is not the top error of the call but its cause, so a caller looks through the cause
/// chain. An `anyhow` error that was made from the error of the call has it in `chain()`:
/// `error.chain().find_map(|cause| cause.downcast_ref::<UndoSyncError>())`. Its own
/// `downcast_ref` does not find it. With the standard library alone, `source()` is followed
/// in the same way. Where the `sync` itself failed, `source()` of this error is the error
/// of the `sync`: an `io::Error` for a `LocalFile`.
#[derive(Debug, thiserror::Error)]
#[error("{what}")]
pub struct UndoSyncError {
    what: &'static str,
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
}

/// Not in the ported source: a `sync` of a seal, or one beside it, failed, so the seal,
/// and data that was written before it, may not be on the disk. The caller stops the use of the files: it
/// makes no undo and records no layer. The object is marked as after a failed `sync`.
///
/// It is not the top error of the call but its cause, as [`UndoSyncError`] is, and is
/// found in the same way. Where the `sync` itself failed, `source()` of this error is the
/// error of the `sync`: an `io::Error` for a `LocalFile`.
#[derive(Debug, thiserror::Error)]
#[error("{what}")]
pub struct SealSyncError {
    what: &'static str,
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
}

fn has_seal_sync_error(error: &FileError) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(error) = cause {
        if error.is::<SealSyncError>() {
            return true;
        }
        cause = error.source();
    }
    false
}

/// The header block of a file of [`undo_unfinished_seal`], where a failed read and a
/// block that is no header are told apart.
async fn undo_header(file: &Arc<dyn VirtualFile>, name: &str) -> Result<HeaderTrailer> {
    let block = file.read_at(0, HEADER_SIZE as usize).await?;
    header_of(&block, name)
}

/// The header that `block`, read from the start of the `name` file, holds.
fn header_of(block: &[u8], name: &str) -> Result<HeaderTrailer> {
    let header = block
        .get(..size_of::<HeaderTrailer>())
        .and_then(|bytes| HeaderTrailer::read_from_bytes(bytes).ok())
        .filter(|header| header.verify_magic() && header.is_header())
        .ok_or_else(|| undo_refusal(format_args!("the header of the {name} file is not valid")))?;
    // The prefix of a refusal: a second call does not change the version.
    check_version(&header, "header").context(format_args!(
        "undo_unfinished_seal refused: the header of the {name} file is of a format version \
         that is not read"
    ))?;
    Ok(header)
}

/// The header of the data file of [`undo_unfinished_seal`], and whether it was built from
/// the header of the index file because the block in the data file is no header. A seal
/// that was cut off in the write of the header can leave such a block. A read that fails
/// is an error of its own, after which nothing is made again. Nothing is written.
async fn undo_data_header(
    data_file: &Arc<dyn VirtualFile>,
    index_file: Option<&Arc<dyn VirtualFile>>,
) -> Result<(HeaderTrailer, bool)> {
    let block = data_file.read_at(0, HEADER_SIZE as usize).await?;
    let refusal = match header_of(&block, "data") {
        Ok(header) => return Ok((header, false)),
        Err(error) => error,
    };
    // A header of another format version is not written over.
    if refusal.kind() == FileErrorKind::UnknownVersion {
        return Err(refusal);
    }
    let Some(index_file) = index_file else {
        return Err(refusal);
    };
    let block = index_file.read_at(0, HEADER_SIZE as usize).await?;
    data_header_of_index_block(&block)
        .map(|header| (header, true))
        .ok_or(refusal)
}

/// A `sync` of [`undo_unfinished_seal`], whose failure has [`UndoSyncError`] as its cause.
async fn undo_sync(data_file: &Arc<dyn VirtualFile>, what: &'static str) -> Result<()> {
    let Err(error) = data_file.sync().await else {
        return Ok(());
    };
    // The message stays that of the failed call; the type is its cause.
    let message = error.to_string();
    let source = error.into_cause();
    Err(UndoSyncError { what, source }).context(message)
}

/// Takes an unfinished seal, or a finished one, off the files of a write file, so that
/// `LSMTFile::open` takes them again. `data_len` and `index_len` are the pair that
/// [`LSMTFile::sync_for_undo`] gave before the seal began. The answer is whether the data
/// file was changed. A write file that had lower layers is put back on them with
/// [`crate::lsmt_file::stack_files`], as the doc of [`LSMTFile::close_seal_onto_lowers`]
/// says.
///
/// The caller makes sure that no write of the file was let in after that call. The index
/// file is only read, and no byte that a mapping of it names is changed. It may be `None`,
/// with `None` for its length, for a sparse upper only.
///
/// With an index file, the first change is a write of the header of the data file with the
/// parent id that the header of the index file has, which is the one that the file had
/// before the seal. It is made also where the header reads that way already, and a `sync`
/// follows it before the file is cut: so no power loss leaves a file that takes writes and
/// names the parent of the seal. A block of the data file that is no header is made again
/// from the header of the index file, only where the file ends in a trailer of this upper.
///
/// A call first waits for the writes, seals, undos and opens of the uuid that still run;
/// one that is dropped there changes nothing. The checks and the change then run in a task of
/// their own, which goes on when the call is dropped. A later undo and a later
/// `LSMTFile::open` of the uuid wait for it, so they wait as long as a call on a file
/// that hangs. A refused call changes no file.
///
/// Where a call did not end well once it had begun to change the files (a call on a file
/// failed or panicked, or the runtime was shut down), every later undo and open of the uuid
/// returns an error with [`UndoSyncError`] in its cause chain until the process ends. The
/// comment on that type says how a caller finds it. A second call cannot mend a failed
/// sync: in a new process it can find nothing to change and answer `Ok(false)` while the
/// change is not on the disk.
///
/// The wait and the mark are in this process only. Copies of an upper have the same uuid,
/// so a copy waits and shares the mark.
///
/// The wait for the files covers blocking write calls. It does not cover writes submitted
/// through an io_uring ring, nor work still under way in the kernel when the file under the
/// upper is on a network or ublk device.
///
/// A block at the end of the data file is taken for its trailer only when it holds the uuid
/// of the data file header. This rests on two conditions: the uuid of a write file is never
/// nil, and it is never handed to the guest.
pub async fn undo_unfinished_seal(
    data_file: Arc<dyn VirtualFile>,
    index_file: Option<Arc<dyn VirtualFile>>,
    data_len: u64,
    index_len: Option<u64>,
) -> Result<bool> {
    ensure!(
        index_file.is_some() == index_len.is_some(),
        "undo_unfinished_seal refused: an index file and its recorded length go together"
    );
    let (header, _) = undo_data_header(&data_file, index_file.as_ref()).await?;
    // An index file has a header that reads too, and the cut would take its records.
    ensure!(
        header.is_data_file(),
        "undo_unfinished_seal refused: the data file is not a data file"
    );
    // A write or a seal that was dropped still runs in its task, and it can cut the file
    // or write its header: it ends before what is read here is used.
    let uuid = parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil);
    let alone = WriteTask::alone(&write_tasks(uuid)).await?;
    check_undo_mark(uuid)?;
    // A task of its own, which a dropped caller does not stop, holds the count to its end.
    joined(tokio::spawn(async move {
        let _alone = alone;
        undo_counted(data_file, index_file, data_len, index_len, uuid).await
    }))
    .await
}

/// The part of [`undo_unfinished_seal`] from the first look at a size to the end.
async fn undo_counted(
    data_file: Arc<dyn VirtualFile>,
    index_file: Option<Arc<dyn VirtualFile>>,
    data_len: u64,
    index_len: Option<u64>,
    uuid: Uuid,
) -> Result<bool> {
    data_file.wait_for_pool_writes().await;
    if let Some(ref file) = index_file {
        file.wait_for_pool_writes().await;
    }
    // Again: a call that was waited for can have written the header.
    let (header, rebuilt) = undo_data_header(&data_file, index_file.as_ref()).await?;
    ensure!(
        parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil) == uuid,
        "undo_unfinished_seal refused: the data file got another uuid while the call waited"
    );
    let size = data_file.size().await?;
    let layout = LSMTFile::rw_layout_from_header(&header)
        .and_then(RwLayout::ensure_supported)
        .map_err(|error| undo_refusal(format_args!("{error:#}")))?;

    // No byte below this offset is changed. It comes from the index file alone.
    let mut data_end = if layout == RwLayout::Sparse {
        HEADER_SIZE
            .checked_add(header.virtual_size.get())
            .ok_or_else(|| undo_refusal("sparse RW virtual size overflow"))?
    } else {
        HEADER_SIZE
    };
    // The parent id that the data file had before the seal.
    let mut old_parent = None;
    if let (Some(file), Some(recorded)) = (index_file.as_ref(), index_len) {
        let record = size_of::<DiskSegmentMapping>() as u64;
        ensure!(
            recorded >= HEADER_SIZE && (recorded - HEADER_SIZE).is_multiple_of(record),
            "undo_unfinished_seal refused: the recorded index length {recorded} is not a header and \
             whole records"
        );
        let index_size = file.size().await?;
        ensure!(
            index_size == recorded,
            "undo_unfinished_seal refused: the index file has {index_size} bytes and not the recorded \
             {recorded}: it is not as it was when the lengths were recorded"
        );
        let index_header = undo_header(file, "index").await?;
        ensure!(
            !index_header.is_data_file() && index_header.uuid == header.uuid,
            "undo_unfinished_seal refused: the index file is not the one of this data file"
        );
        old_parent = Some(index_header.parent_uuid);
        let count = (recorded - HEADER_SIZE) / record;
        if count > 0 {
            let count = usize::try_from(count).context("index size does not fit usize")?;
            let size = count
                .checked_mul(size_of::<DiskSegmentMapping>())
                .context("index size overflow")?;
            let records = file.read_at(HEADER_SIZE, size).await?;
            ensure!(
                records.len() == size,
                "undo_unfinished_seal: the index file was not read to its end"
            );
            // One record at a time: no list of the mappings beside the bytes.
            let (each, _) = records.as_chunks::<{ size_of::<DiskSegmentMapping>() }>();
            for bytes in each {
                let mapping = mapping_of(bytes, true).map_err(|error| {
                    undo_refusal(format_args!("the index does not read: {error:#}"))
                })?;
                if let Some(m) = mapping
                    && m.has_physical_range()
                {
                    // An end past every offset saturates, and is then past the recorded length.
                    let end = m
                        .moffset
                        .saturating_add(u64::from(m.length()))
                        .saturating_mul(ALIGNMENT);
                    data_end = data_end.max(end);
                }
            }
        }
    } else {
        ensure!(
            layout == RwLayout::Sparse,
            "undo_unfinished_seal refused: missing index file"
        );
    }
    ensure!(
        data_end <= data_len,
        "undo_unfinished_seal refused: the data of the file ends at byte {data_end}, past the \
         recorded length {data_len}"
    );

    // A trailer of another format version is neither cut off nor blanked: it is looked for
    // where the file ends now and where it will end, before the first change.
    trailer_at_end(&data_file, size, data_end, &header).await?;
    if data_len < size {
        trailer_at_end(&data_file, data_len, data_end, &header).await?;
    }

    // A header that was built from the index file says nothing of the data file: an older
    // copy of the upper has the same one. The trailer of the seal that left the block says
    // that the file is the one.
    if rebuilt {
        let ends_in_its_seal = trailer_at_end(&data_file, size, data_end, &header)
            .await?
            .is_some_and(|trailer| {
                is_trailer_of(&trailer, &header, size, data_end, data_len)
                    && LSMTFile::rw_layout_from_header(&trailer).is_ok_and(|found| found == layout)
            });
        ensure!(
            ends_in_its_seal,
            "undo_unfinished_seal refused: the header of the data file is not valid"
        );
    }
    if size < data_len {
        // The last step of a seal of a hybrid upper cuts preallocated space off.
        let seal = if layout == RwLayout::HybridLogStructured {
            trailer_at_end(&data_file, size, data_end, &header).await?
        } else {
            None
        };
        let Some(seal) =
            seal.filter(|trailer| is_trailer_of(trailer, &header, size, data_end, data_len))
        else {
            bail!(
                "undo_unfinished_seal refused: the data file has {size} bytes, less than the \
                 recorded length {data_len}, and no seal of this upper cut it; it is not made \
                 longer"
            );
        };
        let longest = longest_before_seal(seal.index_offset.get(), header.virtual_size.get());
        ensure!(
            data_len <= longest,
            "undo_unfinished_seal refused: the recorded length {data_len} is more than the \
             data file can have had before its seal, at most {longest} bytes"
        );
    }

    // The header before the cut: a file that is cut takes writes, and must not then name
    // the parent of the seal.
    let mut changed = false;
    if let Some(parent_uuid) = old_parent {
        let mut old = header;
        old.parent_uuid = parent_uuid;
        changed = rebuilt || old.parent_uuid != header.parent_uuid;
        UNFINISHED_UNDOS.lock().insert(uuid);
        // Also where the header reads that way: after a failed `sync` the cache can show
        // bytes that the disk does not have.
        write_header_block(&data_file, &old).await?;
        undo_sync(
            &data_file,
            "the sync of the header in undo_unfinished_seal failed: the change may not be on the disk",
        )
        .await?;
    }
    if size != data_len {
        UNFINISHED_UNDOS.lock().insert(uuid);
        data_file.truncate(data_len).await?;
        changed = true;
    }
    // A seal that ended within the recorded length left its trailer at the end.
    let trailer = trailer_at_end(&data_file, data_len, data_end, &header).await?;
    // Also before a `sync` with no change: the caller takes its `Ok` as the upper on disk.
    UNFINISHED_UNDOS.lock().insert(uuid);
    if trailer.is_some() {
        let zeros = vec![0u8; HEADER_SIZE as usize];
        write_whole(&data_file, data_len - HEADER_SIZE, &zeros).await?;
        changed = true;
    }
    undo_sync(
        &data_file,
        "the sync at the end of undo_unfinished_seal failed: the change may not be on the disk",
    )
    .await?;
    UNFINISHED_UNDOS.lock().remove(&uuid);
    Ok(changed)
}

/// The trailer in the last block of the first `len` bytes of `file`, where that block lies
/// at or past `data_end`. A seal ends at a sector, so no other length ends in one. A read
/// that fails is an error, not the answer "no trailer".
async fn trailer_at_end(
    file: &Arc<dyn VirtualFile>,
    len: u64,
    data_end: u64,
    header: &HeaderTrailer,
) -> Result<Option<HeaderTrailer>> {
    let Some(offset) = len
        .checked_sub(HEADER_SIZE)
        .filter(|at| *at >= data_end && len.is_multiple_of(ALIGNMENT))
    else {
        return Ok(None);
    };
    let block = file.read_at(offset, HEADER_SIZE as usize).await?;
    ensure!(
        block.len() >= size_of::<HeaderTrailer>(),
        "undo_unfinished_seal: the last block of the data file was not read"
    );
    match parse_trailer(&block) {
        // The uuid first, the version second: a block of another file is data.
        Ok(trailer) => Ok(Some(trailer).filter(|trailer| trailer.uuid == header.uuid)),
        Err(error) if error.kind() == FileErrorKind::UnknownVersion => {
            match HeaderTrailer::read_from_prefix(block.as_ref()) {
                Ok((other, _)) if other.uuid != header.uuid => Ok(None),
                _ => Err(error).context(
                    "undo_unfinished_seal refused: the last block of the data file is a \
                     trailer of a format version that is not read",
                ),
            }
        }
        Err(_) => Ok(None),
    }
}

/// The longest that the data file of a hybrid upper can have been before a seal that wrote
/// its index at `index_offset`, the append end at that time. Past the append end lie at most:
///
/// - one preallocation: [`MAX_PREALLOC_CHUNK`], rounded up to 4096 bytes;
/// - data with no record from before the last open, which takes the append end back to the
///   last mapped one. A sector is appended once while the file is open, and the padding
///   before a piece is shorter than the piece: twice the virtual size.
///
/// Appends that failed keep their places too, and any number of them can lie behind several
/// opens. [`LSMTFile::sync_for_undo`] cuts a file that is longer than this for them, so it
/// gives no length that an undo refuses.
fn longest_before_seal(index_offset: u64, virtual_size: u64) -> u64 {
    index_offset
        .saturating_add(virtual_size.saturating_mul(2))
        .saturating_add(MAX_PREALLOC_CHUNK + ALIGNMENT_4K as u64)
}

/// Whether `trailer`, the last block of the first `size` bytes, is one that a seal of the
/// upper of `header` wrote there, with no data byte of the upper at or past its index.
fn is_trailer_of(
    trailer: &HeaderTrailer,
    header: &HeaderTrailer,
    size: u64,
    data_end: u64,
    data_len: u64,
) -> bool {
    // A seal of a log-structured upper writes its index at the first sector from the end
    // of the file, and a failed write can have left that end inside a sector. No record
    // names a byte of the gap: a record follows a data write of whole sectors that ended
    // well, and `open` takes no record that ends past the file.
    let last_index_offset = data_len
        .checked_next_multiple_of(ALIGNMENT)
        .unwrap_or(data_len);
    trailer.uuid == header.uuid
        && trailer.virtual_size.get() == header.virtual_size.get()
        && (data_end..=last_index_offset).contains(&trailer.index_offset.get())
        && layer_end(trailer) == Some(size)
}

/// Where a file ends whose last block is `trailer`, as `write_layer_tail` lays it out.
fn layer_end(trailer: &HeaderTrailer) -> Option<u64> {
    let records = trailer
        .index_size
        .get()
        .checked_mul(size_of::<DiskSegmentMapping>() as u64)?;
    trailer
        .index_offset
        .get()
        .checked_add(records)?
        .checked_next_multiple_of(HEADER_SIZE)?
        .checked_add(HEADER_SIZE)
}

/// Not in the ported source, where the fields are those of [`Self`]'s owner: they are
/// behind an `Arc`, so that the task of a write holds them until it ends.
pub struct LSMTFile {
    state: Arc<LsmtState>,
}

impl std::ops::Deref for LSMTFile {
    type Target = LsmtState;

    fn deref(&self) -> &LsmtState {
        &self.state
    }
}

/// What `LSMTFile::hold_for_stack` holds.
pub(super) struct StackHold<'a> {
    _ranges: InflightExclusiveGuard,
    _sync: MutexGuard<'a, ()>,
}

/// The fields of an [`LSMTFile`].
pub struct LsmtState {
    pub(super) index: Arc<RwLock<ComboIndex>>,
    /// the layers order is as following:
    /// [top layer, top - 1 layer, ... , bottom layer, rw (i.e., upper) layer].
    /// Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer)
    pub(super) layers: Vec<Arc<dyn VirtualFile>>,
    pub(super) rw_data_file: Arc<dyn VirtualFile>,
    pub(super) rw_index_file: Option<Arc<dyn VirtualFile>>,
    pub(super) virtual_size: AtomicU64,
    rw_tag: usize,
    sealed: AtomicBool,
    /// A write call passed its checks on this object.
    pub(super) wrote: AtomicBool,
    /// [`LSMTFile::took_write`]: unlike `wrote` it counts what the files held at the open.
    pub(super) took_write: AtomicBool,
    /// [`LSMTFile::stop_writes_if_unwritten`] found the write file empty; `sealed` is set too.
    stopped_unwritten: AtomicBool,
    /// Set when a sync of this file fails or is dropped; never cleared. `sync` says why.
    sync_failed: AtomicBool,
    /// Set by `stack_files` when a second object has the files; never cleared.
    replaced: AtomicBool,
    /// Held over a `sync` and over `stack_files`, and by `close_seal` while it decides
    /// whether it may seal.
    sync_lock: Mutex<()>,
    pub(super) max_io_size: AtomicUsize,
    /// The order of uuids is similar to [layers][Self::layers]
    pub(super) uuids: Vec<Uuid>,
    /// In the order of `uuids`, the ids that each lower layer stands in for. It can be
    /// shorter, where no layer stands in: a layer without an entry stands in for none.
    stand_ins: Vec<Option<StandIns>>,
    file_type: LSMTFileType,
    pub(super) group_commit_size: AtomicUsize,
    group_commit_buf: Arc<Mutex<Vec<DiskSegmentMapping>>>,
    /// In-memory append cursor for the RW data file. This avoids expensive
    /// `size()` metadata calls in log/hybrid write hot paths.
    ///
    /// Log/Hybrid: tracks the committed logical data high-water mark (excluding
    /// any preallocated tail). Sparse: initialized to `virtual_size + HEADER_SIZE`
    /// so resize/seal paths can still reason about the physical EOF, but sparse
    /// writes use logical offsets instead of this cursor.
    rw_data_append_offset: AtomicU64,
    /// Chunk size in bytes for `fallocate` preallocation of `O_DIRECT` hybrid
    /// RW data files (`0` disables preallocation and 4 KiB append alignment).
    prealloc_chunk_size: AtomicU64,
    /// Known physical preallocated EOF of `rw_data_file`.
    rw_data_preallocated_end: AtomicU64,
    /// Serializes chunked `fallocate` calls so concurrent appends crossing the
    /// same watermark only invoke preallocation once.
    prealloc_lock: Arc<Mutex<()>>,
    /// In-memory append cursor for the RW index file. Index appends are
    /// serialized by the same index write lock that protects mapping updates.
    ///
    /// Invariant: after completed index writes, this matches the RW index EOF.
    rw_index_append_offset: AtomicU64,
    /// Not in the ported source: the count of records that the newest sync mark of the
    /// index file covers, and the place of that mark (`NO_MARK` without one).
    covered: AtomicU64,
    mark_at: AtomicU64,
    append_digest: Arc<Mutex<Option<AppendDigestTracker>>>,
    /// Tracks active writes, upper reads, and exclusive maintenance operations
    /// so disjoint writes execute physical I/O concurrently without holding
    /// `self.index`.
    inflight: Arc<InflightRanges>,
    /// Set when an append to the index file failed: no later write of this object is taken.
    index_append_failed: AtomicBool,
    /// The end of the space of the index file that is reserved, as far as this object
    /// knows: `u64::MAX` where the file cannot reserve.
    index_reserved: AtomicU64,
    write_tasks: Arc<watch::Sender<usize>>,
    /// Lagging-window async writeback tracker for buffered `HybridReadWrite` uppers.
    writeback: Arc<AsyncWriteback>,
}

const SPARSE_WITHOUT_INDEX: &str = "a sparse upper without an index file takes no lower layer: an open \
takes every sector of an allocated block as written, and those would hide the lower layers";

impl LSMTFile {
    /// The times that a call has gone to wait for a range or for the index.
    #[cfg(test)]
    pub(crate) fn waits(&self) -> usize {
        self.state.inflight.waits.load(Ordering::Acquire)
    }

    /// The opens that wait for the count of `uuid`.
    #[cfg(test)]
    pub(crate) fn waiting_opens(uuid: Uuid) -> usize {
        write_tasks(uuid).receiver_count()
    }

    fn holding(state: LsmtState) -> Self {
        Self {
            state: Arc::new(state),
        }
    }

    /// Puts a write file without layers on `lower`, with what [`Self::open`] does to the
    /// lower index that it is given. Refused where anything else holds the object or its
    /// index; a refusal changes nothing.
    pub(super) fn put_on(
        &mut self,
        lower: Arc<ReadOnlyIndex>,
        layers: &[Arc<dyn VirtualFile>],
        uuids: &[Uuid],
        stand_ins: &[Option<StandIns>],
    ) -> Result<()> {
        let state = Arc::get_mut(&mut self.state).context("the file is already shared")?;
        let own = state.uuids.first().copied().unwrap_or_else(Uuid::nil);
        check_undo_mark(own)?;
        // Such a writer takes no write until its files are opened again.
        ensure!(
            !state.index_append_failed.load(Ordering::Acquire),
            "stack_files: an append to the index file has failed: open the file again"
        );
        ensure!(
            state.file_type != LSMTFileType::SparseReadWrite
                || state.rw_index_file.is_some()
                || layers.is_empty(),
            "{SPARSE_WITHOUT_INDEX}"
        );
        let index = Arc::get_mut(&mut state.index)
            .context("the index is already shared")?
            .get_mut();
        let size = state.virtual_size.load(Ordering::Acquire) / ALIGNMENT;
        // A write file without layers has no lower index, and its tags are 0. So the
        // check of the lower tags is all that can refuse, and it comes before the take.
        ComboIndex::new(MutableIndex::new(), Some(Arc::clone(&lower)), layers.len())?;
        let upper = std::mem::replace(&mut index.upper, MutableIndex::new());
        *index = ComboIndex::new(upper, Some(lower.shared_with_size(size)), layers.len())?;
        state.rw_tag = layers.len();
        state.layers = layers.to_vec();
        state.layers.push(state.rw_data_file.clone());
        state.uuids = uuids.to_vec();
        state.uuids.push(own);
        state.stand_ins = stand_ins.to_vec();
        Ok(())
    }

    /// The uuids of a file that no write task holds yet.
    pub(super) fn set_ids(
        &mut self,
        uuids: Vec<Uuid>,
        stand_ins: Vec<Option<StandIns>>,
    ) -> Result<()> {
        let state = Arc::get_mut(&mut self.state).context("the file is already shared")?;
        state.uuids = uuids;
        state.stand_ins = stand_ins;
        Ok(())
    }

    pub fn index(&self) -> Arc<RwLock<ComboIndex>> {
        self.index.clone()
    }

    fn rw_layout_from_header(header: &HeaderTrailer) -> Result<RwLayout> {
        let is_sparse_rw = header.is_sparse_rw();
        let is_hybrid_rw = header.is_hybrid_rw();
        match (is_sparse_rw, is_hybrid_rw) {
            (false, false) => Ok(RwLayout::LogStructured),
            (true, false) => Ok(RwLayout::Sparse),
            (false, true) => Ok(RwLayout::HybridLogStructured),
            (true, true) => bail!("invalid RW header: sparse and hybrid flags are both set"),
        }
    }

    /// Cuts a partial mapping from the index file of a log-structured upper.
    /// Returns whether anything was cut.
    pub async fn truncate_torn_index_tail(index_file: &Arc<dyn VirtualFile>) -> Result<bool> {
        let size = index_file.size().await?;
        ensure!(
            size >= HEADER_SIZE,
            "index file is smaller than its header: {size} bytes"
        );
        let torn = (size - HEADER_SIZE) % size_of::<DiskSegmentMapping>() as u64;
        if torn == 0 {
            return Ok(false);
        }
        index_file.truncate(size - torn).await?;
        Ok(true)
    }

    /// Not in the ported source: refuses an index in which two mappings share a sector of
    /// the data file. A sort of the ranges by their place, then one pass.
    fn check_physical_ranges_disjoint(index: &MutableIndex) -> Result<()> {
        let mut ranges: Vec<(u64, u64)> = Vec::with_capacity(index.len());
        ranges.extend(
            index
                .iter()
                .filter(|m| m.has_physical_range())
                .map(|m| (m.moffset, m.mend())),
        );
        ranges.sort_unstable();
        for pair in ranges.windows(2) {
            if let [(_, end), (next, _)] = pair {
                ensure!(
                    next >= end,
                    "the index file maps two sectors of the disk to sector {next} of the data \
                     file"
                );
            }
        }
        Ok(())
    }

    // NOTE: the lower_layers order is as following:
    // [top layer, top - 1 layer, ... , bottom layer].
    // Top means the newest (the direct parent of upper) and the bottom means the oldest (base layer).
    /// Do not write an older file object of the same two files after this call, and have no write of
    /// it waiting: a write that this file has acknowledged could be lost.
    /// A block at the end of the data file is taken for its trailer only when it holds the uuid
    /// of the data file header. This rests on two conditions: the uuid of a write file is never
    /// nil, and it is never handed to the guest.
    ///
    /// The call changes the index file: it cuts a torn record from its end and writes over
    /// the records that no sync covers and whose data is not there, as a power cut leaves
    /// them. It writes the records that stay back too, and syncs the file.
    ///
    /// It takes lower layers without a look at any parent, so only this module calls it with
    /// some: [`stack_files`](super::stack_files) checks them.
    pub(super) async fn open(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        lower_index: Option<Arc<ReadOnlyIndex>>,
        mut lower_layers: Vec<Arc<dyn VirtualFile>>,
    ) -> Result<Self> {
        let size_before = rw_data_file.size().await?;

        let header = verify_ht(&rw_data_file, false, size_before).await?;
        // Not in the ported source, which takes the header of any file of this format.
        ensure!(
            header.is_data_file(),
            "the data file has the header of an index file"
        );
        ensure!(
            !header.is_sealed(),
            "the header of the data file has the sealed flag"
        );
        // Not in the ported source: a write task of this write file, of a file object that
        // is dropped or still lives, ends before its files are read. So does another open
        // of it and the cut of that open: this one is counted until it ends.
        let write_tasks = write_tasks(parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil));
        let counted = WriteTask::alone(&write_tasks).await?;
        // No undo can begin while this open is counted, so a mark that is seen here is of
        // an undo that did not end well.
        check_undo_mark(parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil))?;
        // Not in the ported source: the records of the index file are read before the
        // size of the data file. A write puts its bytes in the data file before it adds
        // its record, so no record that is read here ends past the size that is read
        // next only because a write came between the two reads.
        let early_index = match rw_index_file {
            Some(ref idx_file) => {
                let size = idx_file.size().await?;
                let count = size.saturating_sub(HEADER_SIZE) / RECORD_SIZE;
                let records = match count {
                    0 => Vec::new(),
                    _ => read_records(idx_file, HEADER_SIZE, count as usize).await?,
                };
                Some((size, records))
            }
            None => None,
        };
        let data_file_size = rw_data_file.size().await?;
        // Not in the ported source: a shorter file has lost a part of its header block,
        // and a write at its end would land inside that block.
        ensure!(
            data_file_size >= HEADER_SIZE,
            "data file is smaller than its header: {data_file_size} bytes"
        );
        let rw_layout = Self::rw_layout_from_header(&header)?.ensure_supported()?;
        ensure_whole_sectors(header.virtual_size.get())?;
        // Not in the ported source, which takes a sparse data file of any length: one that
        // is cut short reads zeros where bytes were written. A longer one can hold what a
        // seal that did not finish left past the image.
        if rw_layout == RwLayout::Sparse {
            let image_end = header
                .virtual_size
                .get()
                .checked_add(HEADER_SIZE)
                .context("sparse RW virtual size overflow")?;
            ensure!(
                data_file_size >= image_end,
                "sparse RW data file is cut short: {data_file_size} bytes, at least {image_end} \
                 expected"
            );
        }
        // Not in the ported source: without an index file the mappings of a sparse upper
        // are its extents, which the file system gives in blocks of its own size. A block
        // with one written sector would hide the other sectors of the lower layers.
        ensure!(
            rw_layout != RwLayout::Sparse
                || rw_index_file.is_some()
                || (lower_index.is_none() && lower_layers.is_empty()),
            "{SPARSE_WITHOUT_INDEX}"
        );

        // Not in the ported source, which takes any trailer in the last block for that of
        // a sealed file. The last block of an unsealed file can be a block of the guest:
        // for a sparse upper it lies inside the virtual size, and for the others a
        // mapping of the index file names a sector of it. The trailer of this file has
        // the uuid of its header. That holds only while the uuid of a write file is not
        // nil and is not handed to the guest.
        let sparse_end = header.virtual_size.get().saturating_add(HEADER_SIZE);
        let last_block = if data_file_size >= HEADER_SIZE + 4096
            && (rw_layout != RwLayout::Sparse || data_file_size > sparse_end)
        {
            // Not in the ported source, which takes a failed or short read for no trailer
            // and opens a sealed file for writes: only a block that was read whole is judged.
            let at = data_file_size - HEADER_SIZE;
            let block = rw_data_file.read_at(at, HEADER_SIZE as usize).await?;
            ensure!(
                block.len() >= HEADER_SIZE as usize,
                "failed to read the last block of the data file: {} of {HEADER_SIZE} bytes",
                block.len()
            );
            Some(block)
        } else {
            None
        };
        // Not in the ported source: the uuid first, the version second. A block without the
        // uuid of the header is data of the guest, which no record may name yet.
        let last_block = last_block.and_then(|block| match parse_trailer(&block) {
            Ok(trailer) if trailer.uuid != header.uuid => None,
            Err(error) if error.kind() == FileErrorKind::UnknownVersion => {
                match HeaderTrailer::read_from_prefix(block.as_ref()) {
                    Ok((other, _)) if other.uuid != header.uuid => None,
                    _ => Some(Err(error)),
                }
            }
            parsed => Some(parsed),
        });
        let ends_in_trailer = matches!(last_block, Some(Ok(_)));
        // A trailer of another format version is that of a sealed file too. It is refused
        // below, unless the block is one of the guest.
        let other_version = last_block
            .and_then(Result::err)
            .filter(|error| error.kind() == FileErrorKind::UnknownVersion);
        let last_block_start = data_file_size.saturating_sub(HEADER_SIZE);
        let mut trailer_is_mapped = false;

        let rw_tag = lower_layers.len();
        lower_layers.push(rw_data_file.clone());
        let mut uuids = vec![Uuid::nil(); rw_tag];
        let rw_uuid = parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil);
        uuids.push(rw_uuid);

        let mut mutable_index = MutableIndex::new();
        let mut rw_index_append_offset = HEADER_SIZE;
        let mut max_mapped_data_end = HEADER_SIZE;
        // Not in the ported source: the newest sync mark, the records that are no mark,
        // and the places of the records to cut.
        let mut newest_mark: Option<(u64, u64)> = None;
        let mut data_records = 0u64;
        let mut cut_records: Vec<u64> = Vec::new();
        // The records that the open writes back to the index file.
        let mut rewritten: Vec<u8> = Vec::new();

        if rw_layout == RwLayout::Sparse && rw_index_file.is_none() {
            // Redundant with the `ensure_supported` above, and kept anyway: the
            // hazard is not "this layout is Sparse", it is "we are about to let
            // an extent map tell us which blocks this layer owns". Guarding the
            // point where that trust is actually placed keeps the check attached
            // to the reason it exists, so a future refactor of the layout
            // plumbing cannot quietly drop it. See
            // `create_mappings_from_sparse` for why its other caller
            // (raw-image packaging) is deliberately not gated.
            ensure!(
                crate::lsmt_file::sys::sparse_extents_are_reliable(),
                "cannot recover a sparse upper's index on this platform: it does \
                 not guarantee that unwritten regions are reported as holes, so \
                 the extent map cannot tell us which blocks the upper owns, and \
                 over-reported blocks would mask the lower layers with zeros"
            );
            // Not in the ported source, which scans to the end of the file. No write of
            // the guest ends past the virtual size. What lies there is left of a seal,
            // and a part of one can end off a sector. A whole trailer there still ends
            // the open below, since no record maps it.
            let mappings =
                create_mappings_from_sparse_below(&rw_data_file, HEADER_SIZE, sparse_end).await?;
            for m in mappings {
                mutable_index.insert(m)?;
            }
        } else if let (Some(idx_file), Some((idx_file_size, mut records))) =
            (&rw_index_file, early_index)
        {
            ensure!(
                idx_file_size >= HEADER_SIZE,
                "index file is smaller than its header: {idx_file_size} bytes"
            );
            // Not in the ported source, which reads the records of any file.
            let idx_header = verify_ht(idx_file, false, idx_file_size)
                .await
                .context("the header of the index file")?;
            ensure!(
                !idx_header.is_data_file(),
                "the index file has the header of a data file"
            );
            let (data_uuid, index_uuid) = (header.uuid, idx_header.uuid);
            ensure!(
                index_uuid == data_uuid,
                "the index file has another uuid than the data file"
            );
            ensure!(
                !idx_header.is_sealed(),
                "the header of the index file has the sealed flag"
            );
            check_rw_index_header(&header, &idx_header)?;
            let stride = size_of::<DiskSegmentMapping>() as u64;
            rw_index_append_offset = idx_file_size - (idx_file_size - HEADER_SIZE) % stride;
            if rw_index_append_offset > HEADER_SIZE {
                // Not in the ported source, which parses on the runtime thread: an index of
                // millions of records would hold the thread for as long.
                let parsed = tokio::task::spawn_blocking(move || -> Result<_> {
                    let mut newest_mark: Option<(u64, u64)> = None;
                    let mut data_records = 0u64;
                    let mut cut_records: Vec<u64> = Vec::new();
                    let each = || {
                        let (chunks, _) = records.as_chunks::<{ RECORD_SIZE as usize }>();
                        (0u64..).zip(chunks)
                    };
                    for (at, bytes) in each() {
                        match sync_mark_count(bytes) {
                            // A mark covers records that lie before it only.
                            Some(covered) if covered <= at => {
                                if newest_mark.is_none_or(|(newest, _)| covered >= newest) {
                                    newest_mark = Some((covered, at));
                                }
                            }
                            Some(_) => {}
                            None => data_records += 1,
                        }
                    }
                    // A record that no sync covers can name data that a power cut lost, or
                    // be zeros. Without a mark in the file every record counts as covered.
                    let not_covered =
                        |at: u64| newest_mark.is_some_and(|(covered, _)| at >= covered);
                    // Every record is decoded before the first one goes into the index, so
                    // that one that cannot be is refused first. No mapping is kept: the
                    // index takes them from the bytes, one at a time.
                    for (at, bytes) in each() {
                        if not_covered(at) && bytes.iter().all(|byte| *byte == 0) {
                            cut_records.push(at);
                            continue;
                        }
                        mapping_of(bytes, true)?;
                    }
                    Ok((records, newest_mark, data_records, cut_records))
                });
                (records, newest_mark, data_records, cut_records) =
                    parsed.await.context("parse the index")??;
                let not_covered = |at: u64| newest_mark.is_some_and(|(covered, _)| at >= covered);

                let (chunks, _) = records.as_chunks::<{ RECORD_SIZE as usize }>();
                for (at, bytes) in (0u64..).zip(chunks) {
                    // Cut above.
                    if not_covered(at) && bytes.iter().all(|byte| *byte == 0) {
                        continue;
                    }
                    let Some(m) = mapping_of(bytes, true)? else {
                        continue;
                    };
                    let physical_end = m
                        .moffset
                        .checked_add(u64::from(m.length()))
                        .and_then(|blk| blk.checked_mul(ALIGNMENT))
                        .filter(|end| *end <= data_file_size);
                    // Before the insert: a record to cut is not in the index.
                    if m.has_physical_range()
                        && m.moffset >= HEADER_SIZE / ALIGNMENT
                        && physical_end.is_none()
                        && not_covered(at)
                    {
                        cut_records.push(at);
                        continue;
                    }
                    // Not in the ported source. After the cuts above, so that a record that
                    // is cut is not held to it, and before the insert. A record inside the
                    // header block or past the data file is refused below, by its own check.
                    if rw_layout == RwLayout::Sparse
                        && m.has_physical_range()
                        && m.moffset >= HEADER_SIZE / ALIGNMENT
                        && physical_end.is_some()
                    {
                        check_sparse_mapping(&m, header.virtual_size.get() / ALIGNMENT)?;
                    }
                    // Of the other refusals the index refuses first, as in the ported source.
                    mutable_index.insert(m)?;
                    if m.has_physical_range() {
                        // Not in the ported source: a mapping that ends past the data
                        // file is refused.
                        ensure!(
                            m.moffset >= HEADER_SIZE / ALIGNMENT,
                            "the index file has a mapping inside the header block of the data \
                             file: {} sectors at sector {}",
                            m.length(),
                            m.moffset
                        );
                        let Some(phys_end) = physical_end else {
                            bail!(
                                "the index file has a mapping that ends past the data file: \
                                 {} sectors at sector {} of a file of {data_file_size} bytes",
                                m.length(),
                                m.moffset
                            );
                        };
                        max_mapped_data_end = max_mapped_data_end.max(phys_end);
                        trailer_is_mapped |= phys_end > last_block_start;
                    }
                }
                let padding = padding_record()?;
                let (chunks, _) = records.as_chunks_mut::<{ RECORD_SIZE as usize }>();
                for at in &cut_records {
                    chunks
                        .get_mut(*at as usize)
                        .context("a record to cut is not in the index")?
                        .copy_from_slice(padding.as_bytes());
                }
                // The mark of a create is on the disk when the create returns. A file
                // that has nothing else is not written.
                if records != sync_mark(0)?.as_bytes() {
                    rewritten = records;
                }
            }
        } else {
            bail!("missing index file for non-sparse LSMT open");
        }

        // Not in the ported source: a hybrid upper writes a mapped sector in place, a
        // backed zero too, so no two sectors of the disk may name one sector of the file.
        if rw_layout == RwLayout::HybridLogStructured {
            Self::check_physical_ranges_disjoint(&mutable_index)?;
        }

        if ends_in_trailer && !trailer_is_mapped {
            bail!("Cannot open a Sealed LSMT file in RW mode.");
        }
        if let Some(error) = other_version.filter(|_| !trailer_is_mapped) {
            return Err(error);
        }

        // Not in the ported source: what lies past the size of this layer stays hidden,
        // also from a layer of a larger size that is put on the merge of these.
        let size = header.virtual_size.get() / ALIGNMENT;
        let lower_index = lower_index.map(|lower| lower.shared_with_size(size));
        let combo_index = ComboIndex::new(mutable_index, lower_index, rw_tag)?;
        let file_type = rw_layout.file_type();
        let initial_append_offset = match rw_layout {
            RwLayout::HybridLogStructured => {
                max_mapped_data_end.min(data_file_size).max(HEADER_SIZE)
            }
            RwLayout::Sparse => data_file_size,
            // Not in the ported source, which takes the size as it is, so a file that a
            // cut-off write left off a sector takes no write. Nothing is cut and no
            // record names the gap. The checks of the records keep the real size.
            RwLayout::LogStructured => data_file_size
                .checked_next_multiple_of(ALIGNMENT)
                .context("the data file size does not round up to a sector")?,
        };
        let append_digest = Self::initial_append_digest(&rw_data_file, file_type, data_file_size)
            .await
            .with_context(|| {
                format!("initialize append digest tracker for rw data size {data_file_size}")
            })?;
        // After every refusal, so that an open that is refused changes no file.
        // The count is held to the end of the open: the data file can be read below.
        cut_records.sort_unstable();
        let (covered, mark_at) = newest_mark.unwrap_or((0, NO_MARK));
        let _counted = match rw_index_file {
            Some(ref idx_file) => {
                // The cut can go on in the blocking pool after the caller has given up. It
                // runs in a task of its own that keeps the count until it has ended, so that
                // a later open cannot take records that the old length would cut off.
                let idx_file = Arc::clone(idx_file);
                let cut = tokio::spawn(async move {
                    let done = mend_index(&idx_file, &rewritten).await;
                    (counted, done)
                });
                let (counted, done) = cut.await.context("the cut of the torn index tail")?;
                done?;
                counted
            }
            None => counted,
        };
        if let Some(first) = cut_records.first() {
            tracing::warn!(
                records = cut_records.len(),
                covered,
                first,
                "cut index records that no sync covers and whose data is not there"
            );
        }
        // A sparse upper writes in place and has no record of it until a seal.
        let took_write =
            rw_layout == RwLayout::Sparse || data_records > 0 || data_file_size > HEADER_SIZE;

        Ok(Self::holding(LsmtState {
            index: Arc::new(RwLock::new(combo_index)),
            layers: lower_layers,
            rw_data_file,
            rw_index_file,
            virtual_size: AtomicU64::new(header.virtual_size.get()),
            rw_tag,
            sealed: AtomicBool::new(false),
            wrote: AtomicBool::new(false),
            took_write: AtomicBool::new(took_write),
            stopped_unwritten: AtomicBool::new(false),
            sync_failed: AtomicBool::new(false),
            replaced: AtomicBool::new(false),
            sync_lock: Mutex::new(()),
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            uuids,
            // Files that are given to `open` have no proof, so none stands in for a layer.
            stand_ins: vec![None; rw_tag],
            file_type,
            group_commit_size: AtomicUsize::new(0),
            group_commit_buf: Arc::new(Mutex::new(Vec::new())),
            rw_data_append_offset: AtomicU64::new(initial_append_offset),
            prealloc_chunk_size: AtomicU64::new(0),
            rw_data_preallocated_end: AtomicU64::new(data_file_size),
            prealloc_lock: Arc::new(Mutex::new(())),
            rw_index_append_offset: AtomicU64::new(rw_index_append_offset),
            covered: AtomicU64::new(covered),
            mark_at: AtomicU64::new(mark_at),
            append_digest: Arc::new(Mutex::new(append_digest)),
            inflight: Arc::new(InflightRanges::new()),
            index_append_failed: AtomicBool::new(false),
            index_reserved: AtomicU64::new(0),
            write_tasks,
            writeback: Arc::new(AsyncWriteback::new(
                file_type == LSMTFileType::HybridReadWrite,
                initial_append_offset,
            )),
        }))
    }

    /// The caller gives two fresh files that nobody else holds, and gets this by creating each
    /// of them exclusively (as `std::fs::File::create_new` does). This function cannot check it:
    /// `VirtualFile` does not say which file is behind it, and `LocalFile::open_rw` also opens a
    /// file that is there. A call that shares a file with another can write over its header. A
    /// refused call may leave a header; the caller throws the pair away.
    pub async fn create(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        virtual_size: u64,
        sparse_rw: bool,
    ) -> Result<Self> {
        let uuid = Uuid::now_v7();
        // Legacy helper retained for existing tests/callers. Hybrid creation
        // must use create_file_rw/LayerInfo so the full RwLayout is explicit.
        Self::create_with_metadata(
            rw_data_file,
            rw_index_file,
            virtual_size,
            if sparse_rw {
                RwLayout::Sparse
            } else {
                RwLayout::LogStructured
            },
            uuid,
            None,
            None,
        )
        .await
    }

    pub(super) async fn create_with_metadata(
        rw_data_file: Arc<dyn VirtualFile>,
        rw_index_file: Option<Arc<dyn VirtualFile>>,
        virtual_size: u64,
        rw_layout: RwLayout,
        uuid: Uuid,
        parent_uuid: Option<Uuid>,
        user_tag: Option<&[u8]>,
    ) -> Result<Self> {
        let rw_layout = rw_layout.ensure_supported()?;
        // Not in the ported source, whose sum is unchecked: the size of the data file of
        // a sparse upper is refused past `u64::MAX`, before a byte is written.
        let sparse_data_size = if rw_layout == RwLayout::Sparse {
            let size = virtual_size.checked_add(HEADER_SIZE);
            Some(size.context("sparse RW virtual size overflow")?)
        } else {
            None
        };
        // Not in the ported source, which makes a file that no open here takes.
        ensure_whole_sectors(virtual_size)?;
        let header = rw_header(virtual_size, rw_layout, uuid, parent_uuid, user_tag)?;
        // Not in the ported source, which writes the headers over whatever the files
        // hold, so that the old mappings of the index file come back at the next open.
        let data_size = rw_data_file.size().await?;
        ensure!(
            data_size == 0,
            "create: the data file is not empty: {data_size} bytes"
        );
        if let Some(ref idx_file) = rw_index_file {
            let index_size = idx_file.size().await?;
            ensure!(
                index_size == 0,
                "create: the index file is not empty: {index_size} bytes"
            );
        }
        // Not in the ported source, which looks for the index file after it has written the
        // header block: a refused call leaves the files as they are.
        ensure!(
            rw_index_file.is_some() || sparse_data_size.is_some(),
            "missing index file for non-sparse LSMT create"
        );
        write_header_block(&rw_data_file, &header).await?;
        // Not in the ported source: two handles of one file both look empty above, and the
        // header of the index file would replace that of the data file. So would another
        // call that makes the same pair. An index file that is no longer empty is refused.
        if let Some(ref idx_file) = rw_index_file
            && idx_file.size().await? != 0
        {
            return Err(refuse_taken_index(&rw_data_file, idx_file, &header).await);
        }

        if let Some(size) = sparse_data_size {
            rw_data_file.truncate(size).await?;
        }
        if let Some(ref idx_file) = rw_index_file {
            let mut idx_header = header;
            idx_header.set_index_file();
            idx_header.set_unsealed_index_offset();
            write_header_block(idx_file, &idx_header).await?;
            // Not in the ported source: a mark that covers no record, so that a new
            // file can be opened after a power cut before its first sync.
            let mark = sync_mark(0)?;
            write_exact(
                &DirectWrite,
                idx_file.as_ref(),
                HEADER_SIZE,
                mark.as_bytes(),
            )
            .await?;
        }
        let (index_end, mark_at) = match rw_index_file {
            Some(_) => (HEADER_SIZE + RECORD_SIZE, 0),
            None => (HEADER_SIZE, NO_MARK),
        };

        let mutable_index = MutableIndex::new();
        let rw_tag = 0;
        let combo_index = ComboIndex::new(mutable_index, None, 0)?;

        let file_type = rw_layout.file_type();
        let append_digest = Self::initial_append_digest(&rw_data_file, file_type, HEADER_SIZE)
            .await
            .context("initialize append digest tracker for created rw data")?;

        let initial_data_end = sparse_data_size.unwrap_or(HEADER_SIZE);

        Ok(Self::holding(LsmtState {
            index: Arc::new(RwLock::new(combo_index)),
            layers: vec![rw_data_file.clone()],
            rw_data_file,
            rw_index_file,
            virtual_size: AtomicU64::new(virtual_size),
            rw_tag,
            sealed: AtomicBool::new(false),
            wrote: AtomicBool::new(false),
            took_write: AtomicBool::new(false),
            stopped_unwritten: AtomicBool::new(false),
            sync_failed: AtomicBool::new(false),
            replaced: AtomicBool::new(false),
            sync_lock: Mutex::new(()),
            max_io_size: AtomicUsize::new(MAX_IO_SIZE),
            uuids: vec![uuid],
            stand_ins: Vec::new(),
            file_type,
            group_commit_size: AtomicUsize::new(0),
            group_commit_buf: Arc::new(Mutex::new(Vec::new())),
            rw_data_append_offset: AtomicU64::new(initial_data_end),
            prealloc_chunk_size: AtomicU64::new(0),
            rw_data_preallocated_end: AtomicU64::new(initial_data_end),
            prealloc_lock: Arc::new(Mutex::new(())),
            rw_index_append_offset: AtomicU64::new(index_end),
            covered: AtomicU64::new(0),
            mark_at: AtomicU64::new(mark_at),
            append_digest: Arc::new(Mutex::new(append_digest)),
            inflight: Arc::new(InflightRanges::new()),
            index_append_failed: AtomicBool::new(false),
            index_reserved: AtomicU64::new(0),
            write_tasks: write_tasks(uuid),
            writeback: Arc::new(AsyncWriteback::new(
                file_type == LSMTFileType::HybridReadWrite,
                initial_data_end,
            )),
        }))
    }

    async fn initial_append_digest(
        rw_data_file: &Arc<dyn VirtualFile>,
        file_type: LSMTFileType,
        data_file_size: u64,
    ) -> Result<Option<AppendDigestTracker>> {
        if file_type != LSMTFileType::ReadWrite {
            return Ok(None);
        }
        if data_file_size != HEADER_SIZE {
            return Ok(None);
        }
        AppendDigestTracker::from_header(rw_data_file)
            .await
            .map(Some)
    }

    /// Not in the ported source: the offset and the digest of the tracker, for the tests.
    #[cfg(test)]
    pub(super) async fn append_digest(&self) -> Option<(u64, [u8; 32])> {
        let tracker = self.append_digest.lock().await;
        tracker.as_ref().map(|state| (state.offset, state.digest()))
    }

    pub fn file_type(&self) -> LSMTFileType {
        self.file_type
    }

    pub fn set_max_io_size(&self, size: usize) -> Result<()> {
        ensure!(
            size != 0 && size.is_multiple_of(ALIGNMENT_4K),
            "size {size} must be non-zero and aligned to 4K"
        );
        // Not in the ported source: a larger piece of a write does not fit one mapping.
        ensure!(
            size <= MAX_IO_SIZE_LIMIT,
            "size {size} is above {MAX_IO_SIZE_LIMIT}, the largest size of one I/O"
        );
        self.max_io_size.store(size, Ordering::Release);
        Ok(())
    }

    pub fn get_max_io_size(&self) -> usize {
        self.max_io_size.load(Ordering::Acquire)
    }

    pub fn set_index_group_commit(&self, buffer_size: usize) -> Result<()> {
        // Not in the ported source, which takes every size: with a size above 0 the
        // records of a write wait in memory.
        ensure!(
            buffer_size == 0,
            "index group commit size {buffer_size} is not 0: with a size above 0 a write \
             returns before its record is in the index file"
        );
        self.group_commit_size.store(buffer_size, Ordering::Release);
        Ok(())
    }

    /// Enable chunked `fallocate` preallocation and 4 KiB append alignment for
    /// `O_DIRECT` `HybridReadWrite` uppers (`0` disables both).
    pub fn set_prealloc_chunk_size(&self, chunk_bytes: u64) {
        // Not in the ported source, where a chunk near `u64::MAX` overflows the end of
        // the preallocation: a chunk above the top is cut to it.
        self.prealloc_chunk_size
            .store(chunk_bytes.min(MAX_PREALLOC_CHUNK), Ordering::Release);
    }

    pub fn get_prealloc_chunk_size(&self) -> u64 {
        self.prealloc_chunk_size.load(Ordering::Acquire)
    }

    async fn ensure_preallocated(&self, needed_end: u64) {
        let chunk = self.prealloc_chunk_size.load(Ordering::Acquire);
        if chunk == 0 || needed_end <= self.rw_data_preallocated_end.load(Ordering::Acquire) {
            return;
        }
        let _guard = self.prealloc_lock.lock().await;
        let chunk = self.prealloc_chunk_size.load(Ordering::Acquire);
        if chunk == 0 {
            return;
        }
        let current = self.rw_data_preallocated_end.load(Ordering::Acquire);
        if needed_end <= current {
            return;
        }
        let raw_target = needed_end.max(current.saturating_add(chunk));
        let target = raw_target.next_multiple_of(ALIGNMENT_4K as u64);
        let len = target.saturating_sub(current);
        if len == 0 {
            return;
        }
        match self.rw_data_file.preallocate(current, len).await {
            Ok(true) => {
                self.rw_data_preallocated_end
                    .store(target, Ordering::Release);
            }
            Ok(false) => {
                // Backend or filesystem does not support fallocate; stop retrying.
                self.prealloc_chunk_size.store(0, Ordering::Release);
            }
            Err(err) => {
                // Do not fail a small write just because a larger chunk hit ENOSPC;
                // let the subsequent physical write attempt its true length.
                tracing::debug!(
                    ?err,
                    current,
                    len,
                    "hybrid upper preallocate failed; continuing without preallocation"
                );
            }
        }
    }

    pub fn get_uuid(&self, layer_idx: usize) -> Result<Uuid> {
        self.uuids
            .get(layer_idx)
            .copied()
            .context(format!("layer_idx {layer_idx} out of range"))
    }

    /// The count of the mappings of the write file, without those of the lower layers.
    pub async fn mapping_count(&self) -> usize {
        self.index.read().await.upper_len()
    }

    pub fn get_lower_files(&self) -> Vec<Arc<dyn VirtualFile>> {
        self.layers.clone()
    }

    fn data_append_offset(&self) -> Result<u64> {
        let offset = self.rw_data_append_offset.load(Ordering::Acquire);
        ensure!(
            offset.is_multiple_of(ALIGNMENT),
            "Underlying RW data file is not aligned"
        );
        Ok(offset)
    }

    fn advance_data_append_offset(&self, start: u64, len: usize) -> Result<()> {
        let next = start
            .checked_add(len as u64)
            .context("rw data append offset overflow")?;
        // Data appends are structurally serialized by the LSMT index write
        // lock. The CAS is a defensive invariant check: failure means a future
        // code change introduced an unsynchronized append path. Return an
        // error instead of panicking so production callers fail the write
        // without aborting the process.
        self.rw_data_append_offset
            .compare_exchange(start, next, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|actual| {
                FileError::msg(format!(
                    "rw data append cursor race: expected {start}, got {actual}; append serialization is broken"
                ))
            })?;
        Ok(())
    }

    fn index_append_offset(&self, _idx: &RwLockWriteGuard<'_, ComboIndex>) -> Result<u64> {
        let offset = self.rw_index_append_offset.load(Ordering::Acquire);
        ensure!(
            offset.is_multiple_of(size_of::<DiskSegmentMapping>() as u64),
            "Underlying RW index file is not mapping-aligned"
        );
        Ok(offset)
    }

    /// Not in the ported source, which writes on after an append that failed. Such an
    /// append can have left whole mappings behind the append cursor, which a shorter
    /// append at the same place would not cover.
    fn check_index_appends(&self) -> Result<()> {
        ensure!(
            !self.index_append_failed.load(Ordering::Acquire),
            "an earlier append to the index file failed: no write is taken until the file \
             is opened again"
        );
        Ok(())
    }

    /// What `sync` refuses before it calls a file. `sync_for_undo` asks it before its cut
    /// too, so that a refused call changes nothing.
    fn check_can_sync(&self) -> Result<()> {
        ensure!(
            !self.sync_failed.load(Ordering::Acquire),
            "An earlier sync of this file failed."
        );
        // Not in the ported source: after a failed append to the index file the file is
        // to be opened again, as for a write.
        self.check_index_appends()
    }

    fn advance_index_append_offset(
        &self,
        _idx: &RwLockWriteGuard<'_, ComboIndex>,
        start: u64,
        len: usize,
    ) -> Result<()> {
        let next = start
            .checked_add(len as u64)
            .context("rw index append offset overflow")?;
        // Index appends are serialized by the LSMT index write lock. The CAS
        // is a defensive invariant check mirroring the data cursor.
        self.rw_index_append_offset
            .compare_exchange(start, next, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|actual| {
                FileError::msg(format!(
                    "rw index append cursor race: expected {start}, got {actual}; append serialization is broken"
                ))
            })?;
        Ok(())
    }

    async fn write_index(&self) -> RwLockWriteGuard<'_, ComboIndex> {
        #[cfg(test)]
        if self.index.try_write().is_err() {
            self.inflight.waits.fetch_add(1, Ordering::Release);
        }
        self.index.write().await
    }

    async fn append_index_bytes<W: FileWriter>(
        &self,
        idx: &RwLockWriteGuard<'_, ComboIndex>,
        writer: &W,
        bytes: &[u8],
    ) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if let Some(ref idx_file) = self.rw_index_file {
            // Here too, under the index lock: an append of another write can have failed
            // while this one wrote its data.
            self.check_index_appends()?;
            let offset = self.index_append_offset(idx)?;
            // The room for the mark that will cover these records goes with them, so
            // that a `sync` on a full disk has no new block to take. A failure here has
            // written nothing and does not end the writes.
            if sync_mark_count(bytes).is_none() {
                let end = offset.saturating_add(bytes.len() as u64 + RECORD_SIZE);
                self.reserve_index(idx_file, end).await?;
            }
            if let Err(err) = write_exact(writer, idx_file.as_ref(), offset, bytes).await {
                self.index_append_failed.store(true, Ordering::Release);
                return Err(err);
            }
            self.advance_index_append_offset(idx, offset, bytes.len())?;
        }
        Ok(())
    }

    /// Not in the ported source. Reserves the space of the index file up to `end`: in
    /// steps of [`INDEX_RESERVE_STEP`], and up to `end` alone where no step fits.
    async fn reserve_index(&self, file: &Arc<dyn VirtualFile>, end: u64) -> Result<()> {
        let reserved = self.index_reserved.load(Ordering::Acquire);
        if end <= reserved {
            return Ok(());
        }
        let step = end
            .checked_next_multiple_of(INDEX_RESERVE_STEP)
            .unwrap_or(end);
        // From the last end that is known, so that no block before `end` is missed.
        let from = reserved.max(HEADER_SIZE).min(end - RECORD_SIZE);
        let (done, to) = match file.reserve(from, step - from).await {
            Ok(done) => (done, step),
            Err(_) => (file.reserve(from, end - from).await?, end),
        };
        let to = if done { to } else { u64::MAX };
        self.index_reserved.store(to, Ordering::Release);
        Ok(())
    }

    /// Not in the ported source. Whether a record that is no mark lies between those that
    /// the newest mark covers and the first `records`. No mark is added after a seal: the
    /// length that `sync_for_undo` gave has to stay.
    fn needs_mark(&self, records: u64) -> bool {
        let covered = self.covered.load(Ordering::Acquire);
        let mark_at = self.mark_at.load(Ordering::Acquire);
        let marks = u64::from((covered..records).contains(&mark_at));
        !self.sealed.load(Ordering::Acquire) && records.saturating_sub(covered) > marks
    }

    /// Appends the mark that covers the first `covered` records. It runs in a task of its
    /// own, counted like that of a write where no open or undo runs: a dropped `sync`
    /// does not leave the append to land after a later open of the files.
    async fn append_sync_mark(&self, covered: u64) -> Result<()> {
        let counted = WriteTask::try_count(&self.write_tasks);
        let file = Self {
            state: Arc::clone(&self.state),
        };
        joined(tokio::spawn(async move {
            let _counted = counted;
            let idx = file.index.write().await;
            // Asked again under the lock: another sync can have added a mark since, and
            // no second one may land behind the length that `sync_for_undo` gave.
            if !file.needs_mark(covered) {
                return Ok(());
            }
            let at = (file.index_append_offset(&idx)? - HEADER_SIZE) / RECORD_SIZE;
            // A record of this object has its room already. Where there is none, as
            // after an open on a full disk, the mark is left out and the `sync` goes on:
            // the records stay as no sync mark covers them.
            if let Some(ref idx_file) = file.rw_index_file {
                let end = file.index_append_offset(&idx)?.saturating_add(RECORD_SIZE);
                if let Err(error) = file.reserve_index(idx_file, end).await {
                    tracing::warn!(?error, "no room for a sync mark: none is added");
                    return Ok(());
                }
            }
            let mark = sync_mark(covered)?;
            file.append_index_bytes(&idx, &DirectWrite, mark.as_bytes())
                .await?;
            file.covered.store(covered, Ordering::Release);
            file.mark_at.store(at, Ordering::Release);
            Ok(())
        }))
        .await
    }

    /// Not in the ported source, which makes one query and cuts its count of sectors to
    /// 32 bits: the mappings of the sectors from `begin_blk` to `end_blk`, from queries
    /// whose count fits 32 bits.
    async fn lookup_sectors(&self, begin_blk: u64, end_blk: u64) -> Vec<SegmentMapping> {
        Self::lookup_sectors_in(&*self.index.read().await, begin_blk, end_blk)
    }

    fn lookup_sectors_in(idx: &ComboIndex, begin_blk: u64, end_blk: u64) -> Vec<SegmentMapping> {
        let mut mappings = Vec::new();
        let mut blk = begin_blk;
        while blk < end_blk {
            let count = u32::try_from(end_blk - blk).unwrap_or(u32::MAX);
            idx.lookup(Segment::new(blk, count), &mut mappings);
            blk += u64::from(count);
        }
        mappings
    }

    pub async fn data_stat(&self) -> Result<DataStat> {
        self.ensure_reads_not_moved()?;
        // Not in the ported source, which reads the size first: a write that ends between
        // the two is then in the valid size and not in the total size. One guard is held
        // over both, and a second one is not taken: behind a waiting writer it would hang.
        let idx = self.index.read().await;
        let total = if self.file_type == LSMTFileType::HybridReadWrite {
            self.rw_data_append_offset
                .load(Ordering::Acquire)
                .saturating_sub(HEADER_SIZE)
        } else {
            self.rw_data_file.size().await?.saturating_sub(HEADER_SIZE)
        };
        let virtual_size = self.virtual_size.load(Ordering::Acquire);
        let mappings = Self::lookup_sectors_in(&idx, 0, virtual_size.div_ceil(ALIGNMENT));
        drop(idx);
        let valid_blocks: u64 = mappings
            .iter()
            .map(|m| m.length() as u64 * (!m.zeroed as u64))
            .sum();
        // Again after the waits: the count of the data file can hold what the file that
        // `stack_files` returned has written.
        self.ensure_reads_not_moved()?;
        Ok(DataStat {
            total_data_size: total,
            valid_data_size: valid_blocks * ALIGNMENT,
        })
    }

    pub async fn seek_data(&self, begin: u64, end: u64, segs: &mut Vec<Segment>) -> Result<usize> {
        self.ensure_reads_not_moved()?;
        // Not in the ported source, which looks up to `end`: past the virtual size there is
        // nothing to read, and a large `end` takes many queries under the index lock.
        let end = end.min(self.virtual_size.load(Ordering::Acquire));
        if end <= begin {
            return Ok(segs.len());
        }
        let begin_blk = begin / ALIGNMENT;
        let end_blk = end.div_ceil(ALIGNMENT);
        if end_blk <= begin_blk {
            return Ok(segs.len());
        }
        let mappings = self.lookup_sectors(begin_blk, end_blk).await;
        self.ensure_reads_not_moved()?;
        for m in mappings {
            if m.zeroed {
                continue;
            }
            segs.push(Segment::new(m.offset(), m.length()));
        }
        Ok(segs.len())
    }

    pub(crate) async fn flush_group_commit(&self) -> Result<()> {
        let idx = self.index.write().await;
        let mut buf = self.group_commit_buf.lock().await;
        if buf.is_empty() {
            return Ok(());
        }
        let mut bytes = Vec::with_capacity(buf.len() * size_of::<DiskSegmentMapping>());
        for m in buf.iter() {
            bytes.extend_from_slice(m.as_bytes());
        }
        self.append_index_bytes(&idx, &DirectWrite, &bytes).await?;
        buf.clear();
        Ok(())
    }

    /// Adds mappings to the index file, or to the group-commit buffer when one is
    /// set; the write to the index file goes through `writer`.
    async fn append_index_mappings_generic<W: FileWriter>(
        &self,
        idx: &RwLockWriteGuard<'_, ComboIndex>,
        writer: &W,
        mappings: &[DiskSegmentMapping],
    ) -> Result<()> {
        if mappings.is_empty() {
            return Ok(());
        }
        let buffer_size = self.group_commit_size.load(Ordering::Acquire);
        if buffer_size == 0 {
            if let [mapping] = mappings {
                self.append_index_bytes(idx, writer, mapping.as_bytes())
                    .await?;
            } else {
                let mut bytes = Vec::with_capacity(std::mem::size_of_val(mappings));
                for m in mappings {
                    bytes.extend_from_slice(m.as_bytes());
                }
                self.append_index_bytes(idx, writer, &bytes).await?;
            }
            return Ok(());
        }

        let capacity = (buffer_size / size_of::<DiskSegmentMapping>()).max(1);
        let mut buf = self.group_commit_buf.lock().await;
        buf.extend_from_slice(mappings);
        if buf.len() >= capacity {
            let mut bytes = Vec::with_capacity(buf.len() * size_of::<DiskSegmentMapping>());
            for x in buf.iter() {
                bytes.extend_from_slice(x.as_bytes());
            }
            self.append_index_bytes(idx, writer, &bytes).await?;
            buf.clear();
        }
        Ok(())
    }

    fn plan_hybrid_write(
        upper: &MutableIndex,
        logical_offset: u64,
        data_len: usize,
    ) -> Result<Vec<WriteFragment>> {
        let start_blk = logical_offset / ALIGNMENT;
        let block_count = (data_len / ALIGNMENT_USIZE) as u32;
        let end_blk = start_blk + u64::from(block_count);
        let mut upper_results = Vec::new();
        upper.lookup(Segment::new(start_blk, block_count), &mut upper_results);

        let mut fragments = Vec::new();
        let mut current_blk = start_blk;

        for m in upper_results {
            if m.offset() > current_blk {
                let gap_blocks = m.offset() - current_blk;
                fragments.push(WriteFragment::Append {
                    logical_offset: current_blk * ALIGNMENT,
                    data_offset: ((current_blk - start_blk) * ALIGNMENT) as usize,
                    len: (gap_blocks * ALIGNMENT) as usize,
                });
                current_blk = m.offset();
            }

            if current_blk >= end_blk {
                break;
            }

            let fragment_end = m.end().min(end_blk);
            if fragment_end <= current_blk {
                continue;
            }

            let fragment_blocks = fragment_end - current_blk;
            let data_offset = ((current_blk - start_blk) * ALIGNMENT) as usize;
            let len = (fragment_blocks * ALIGNMENT) as usize;
            if m.zeroed && !m.has_physical_range() {
                // meet a zeroed segment without physical allocation, overwrite data
                // can only be appended
                fragments.push(WriteFragment::Append {
                    logical_offset: current_blk * ALIGNMENT,
                    data_offset,
                    len,
                });
            } else {
                let phys_offset = m
                    .moffset
                    .checked_add(current_blk - m.offset())
                    .context("hybrid write physical offset overflow")?
                    * ALIGNMENT;
                if m.zeroed {
                    // meet a zeroed segment with physical allocation, reuse its physical range
                    fragments.push(WriteFragment::ReuseZero {
                        logical_offset: current_blk * ALIGNMENT,
                        data_offset,
                        len,
                        phys_offset,
                    });
                } else {
                    fragments.push(WriteFragment::InPlace {
                        data_offset,
                        len,
                        phys_offset,
                    });
                }
            }
            current_blk = fragment_end;
        }

        if current_blk < end_blk {
            let gap_blocks = end_blk - current_blk;
            fragments.push(WriteFragment::Append {
                logical_offset: current_blk * ALIGNMENT,
                data_offset: ((current_blk - start_blk) * ALIGNMENT) as usize,
                len: (gap_blocks * ALIGNMENT) as usize,
            });
        }

        Ok(fragments)
    }

    /// Not in the ported source, which looks at this in the write itself: the refusals
    /// of a write, before a byte is copied.
    fn check_write(&self, offset: u64, total_len: usize) -> Result<()> {
        self.ensure_not_replaced()?;
        self.ensure_not_stopped()?;
        ensure!(!self.sealed.load(Ordering::Acquire), "File is sealed.");
        ensure!(
            !self.sync_failed.load(Ordering::Acquire),
            "A sync of this file has failed; it takes no write."
        );

        if total_len == 0 {
            return Ok(());
        }
        check_alignment(offset, total_len)?;
        // Not in the ported source: a write that ends past the virtual size is refused
        // here, before the first byte is written and before the index has a mapping of
        // it. The end of the write is a checked sum.
        let virtual_size = self.virtual_size.load(Ordering::Acquire);
        let end = offset
            .checked_add(total_len as u64)
            .filter(|end| *end <= virtual_size);
        let Some(end) = end else {
            bail!(
                "write of {total_len} bytes at offset {offset} ends past the virtual size {virtual_size}"
            );
        };
        // Not in the ported source: a record of the index holds an offset of 50 bits, in
        // sectors. A write whose last sector is past that is refused here, where the
        // source cuts the offset in the record of the index file.
        let last_sector = (end - ALIGNMENT) / ALIGNMENT;
        ensure!(
            DiskSegmentMapping::check_fields(&SegmentMapping::new(last_sector, 1, 0, false, 0))
                .is_ok(),
            "write of {total_len} bytes at offset {offset} ends past the largest offset of a mapping"
        );
        Ok(())
    }

    async fn write_internal_generic<W: FileWriter>(
        &self,
        writer: &W,
        offset: u64,
        data: Bytes,
    ) -> Result<usize> {
        let mut remaining_data = data.clone();
        let mut current_offset = offset;
        let mut total_written = 0;
        let max_io_size = self.max_io_size.load(Ordering::Acquire);

        while !remaining_data.is_empty() {
            let chunk_len = std::cmp::min(remaining_data.len(), max_io_size);
            let chunk = remaining_data.split_to(chunk_len);
            let start_blk = current_offset / ALIGNMENT;
            // The first piece was looked at when the write was let in.
            ensure!(
                current_offset == offset || !self.sync_failed.load(Ordering::Acquire),
                "A sync of this file has failed; it takes no write."
            );

            if self.file_type == LSMTFileType::HybridReadWrite {
                // Phase 1 (short index lock): plan fragments and reserve append
                // offsets up front. Overlapping readers/writers/discards on
                // `[start_blk, end_blk)` are serialized by the range of the write task, so
                // disjoint writes run physical I/O concurrently without holding
                // `self.index`.
                let (ops, max_append_end, needs_index_update) = {
                    let idx = self.write_index().await;
                    let fragments = Self::plan_hybrid_write(&idx.upper, current_offset, chunk_len)?;
                    let mut ops = Vec::with_capacity(fragments.len());
                    let mut max_append_end = 0u64;
                    let mut needs_index_update = false;
                    for fragment in fragments {
                        match fragment {
                            WriteFragment::InPlace {
                                data_offset,
                                len,
                                phys_offset,
                            } => {
                                ops.push(PlannedHybridOp {
                                    logical_offset: 0,
                                    data_offset,
                                    len,
                                    phys_offset,
                                    needs_index_update: false,
                                });
                            }
                            WriteFragment::ReuseZero {
                                logical_offset,
                                data_offset,
                                len,
                                phys_offset,
                            } => {
                                needs_index_update = true;
                                ops.push(PlannedHybridOp {
                                    logical_offset,
                                    data_offset,
                                    len,
                                    phys_offset,
                                    needs_index_update: true,
                                });
                            }
                            WriteFragment::Append {
                                logical_offset,
                                data_offset,
                                len,
                            } => {
                                let raw_offset = self.data_append_offset()?;
                                let phys_offset =
                                    if self.prealloc_chunk_size.load(Ordering::Acquire) > 0
                                        && (len as u64).is_multiple_of(ALIGNMENT_4K as u64)
                                    {
                                        raw_offset.next_multiple_of(ALIGNMENT_4K as u64)
                                    } else {
                                        raw_offset
                                    };
                                let padding = usize::try_from(phys_offset - raw_offset)
                                    .context("hybrid append alignment padding overflow")?;
                                let advance_len = padding
                                    .checked_add(len)
                                    .context("hybrid append advance len overflow")?;
                                self.advance_data_append_offset(raw_offset, advance_len)?;
                                let phys_end = phys_offset
                                    .checked_add(len as u64)
                                    .context("hybrid append offset overflow")?;
                                max_append_end = max_append_end.max(phys_end);
                                needs_index_update = true;
                                ops.push(PlannedHybridOp {
                                    logical_offset,
                                    data_offset,
                                    len,
                                    phys_offset,
                                    needs_index_update: true,
                                });
                            }
                        }
                    }
                    (ops, max_append_end, needs_index_update)
                };

                // Phase 2 (no index lock): extend preallocation if enabled,
                // then execute all physical writes concurrently.
                if max_append_end > 0 {
                    self.ensure_preallocated(max_append_end).await;
                }
                for op in &ops {
                    let end = op.data_offset + op.len;
                    ensure!(
                        end <= chunk.len(),
                        "hybrid write fragment is outside its chunk"
                    );
                    write_exact_bytes(
                        writer,
                        self.rw_data_file.as_ref(),
                        op.phys_offset,
                        chunk.slice(op.data_offset..end),
                    )
                    .await?;
                }
                if max_append_end > 0 && self.prealloc_chunk_size.load(Ordering::Relaxed) == 0 {
                    self.writeback
                        .maybe_trigger(&self.rw_data_file, max_append_end);
                }

                // Phase 3 (short index lock, skipped for pure InPlace overwrites):
                // persist the batch of new/reactivated mappings and publish them.
                if needs_index_update {
                    let mut mem_mappings = Vec::with_capacity(ops.len());
                    let mut disk_mappings = Vec::with_capacity(ops.len());
                    for op in &ops {
                        if op.needs_index_update {
                            let m_mem = SegmentMapping::new(
                                op.logical_offset / ALIGNMENT,
                                (op.len / ALIGNMENT_USIZE) as u32,
                                op.phys_offset / ALIGNMENT,
                                false,
                                self.rw_tag as u8,
                            );
                            let mut m_disk = m_mem;
                            m_disk.tag = 0;
                            mem_mappings.push(m_mem);
                            disk_mappings.push(DiskSegmentMapping::from_memory(&m_disk)?);
                        }
                    }
                    let mut idx = self.write_index().await;
                    self.append_index_mappings_generic(&idx, writer, &disk_mappings)
                        .await?;
                    for m_mem in mem_mappings {
                        idx.insert(m_mem)?;
                    }
                }

                current_offset += chunk_len as u64;
                total_written += chunk_len;
                continue;
            }

            if self.file_type == LSMTFileType::SparseReadWrite {
                let phys_offset = HEADER_SIZE + current_offset;
                write_exact_bytes(writer, self.rw_data_file.as_ref(), phys_offset, chunk).await?;
                let m_mem = SegmentMapping::new(
                    start_blk,
                    (chunk_len / ALIGNMENT_USIZE) as u32,
                    phys_offset / ALIGNMENT,
                    false,
                    self.rw_tag as u8,
                );
                let mut idx = self.write_index().await;
                if self.rw_index_file.is_some() {
                    let mut m_disk = m_mem;
                    m_disk.tag = 0;
                    let disk_m = DiskSegmentMapping::from_memory(&m_disk)?;
                    self.append_index_mappings_generic(&idx, writer, std::slice::from_ref(&disk_m))
                        .await?;
                }
                idx.insert(m_mem)?;

                current_offset += chunk_len as u64;
                total_written += chunk_len;
                continue;
            }

            let mut idx = self.write_index().await;
            let phys_offset = self.data_append_offset()?;
            // Not in the ported source, which moves the cursor after the write: a place
            // is taken before anything is written to it, and never given back.
            self.advance_data_append_offset(phys_offset, chunk_len)?;
            let data_file = self.rw_data_file.as_ref();
            // Not in the ported source, which leaves the tracker in place when the write
            // fails: the file can hold a part of the chunk, which the tracker has not seen.
            if let Err(err) = write_exact_bytes(writer, data_file, phys_offset, chunk.clone()).await
            {
                *self.append_digest.lock().await = None;
                return Err(err);
            }
            let mut tracker = self.append_digest.lock().await;
            if let Some(state) = tracker.as_mut()
                && state.absorb(phys_offset, &chunk).is_err()
            {
                *tracker = None;
            }
            let m_mem = SegmentMapping::new(
                start_blk,
                (chunk_len / ALIGNMENT_USIZE) as u32,
                phys_offset / ALIGNMENT,
                false,
                self.rw_tag as u8,
            );
            let mut m_disk = m_mem;
            m_disk.tag = 0;

            if self.rw_index_file.is_some() {
                let disk_m = DiskSegmentMapping::from_memory(&m_disk)?;
                self.append_index_mappings_generic(&idx, writer, std::slice::from_ref(&disk_m))
                    .await?;
            }
            idx.insert(m_mem)?;

            current_offset += chunk_len as u64;
            total_written += chunk_len;
        }

        Ok(total_written)
    }

    /// Not in the ported source, where the caller's future writes: the write runs in a
    /// task of its own, which holds a copy of the bytes and the range of the write until
    /// the data, the mapping in the index file and the mapping in memory are done. A
    /// caller that drops its future after the task has started stops none of it, so no
    /// later write of a sector that it covers passes it.
    async fn write_internal(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.check_write(offset, data.len())?;
        if data.is_empty() {
            return Ok(0);
        }
        // One range for all pieces, taken before the task, so that a later write of a
        // later piece waits too.
        let start_blk = offset / ALIGNMENT;
        let end_blk = start_blk + data.len() as u64 / ALIGNMENT;
        let range = self.inflight.acquire_write(start_blk, end_blk).await;
        // Before the checks and the marks of a write that was let in: an undo of these
        // files through another object ends first, and a drop in this wait leaves no mark.
        let counted = WriteTask::count(&self.write_tasks).await?;
        self.ensure_not_replaced()?;
        self.ensure_not_stopped()?;
        ensure!(!self.sealed.load(Ordering::Acquire), "File is sealed.");
        ensure!(
            !self.sync_failed.load(Ordering::Acquire),
            "A sync of this file has failed; it takes no write."
        );
        // After the wait for the range: the write that held it can have failed its append,
        // and a write in place adds no mapping that would be refused.
        self.check_index_appends()?;
        self.wrote.store(true, Ordering::SeqCst);
        self.took_write.store(true, Ordering::SeqCst);
        let file = Self {
            state: Arc::clone(&self.state),
        };
        let data = Bytes::copy_from_slice(data);
        let task = tokio::spawn(async move {
            let _counted = counted;
            let _range = range;
            file.write_internal_generic(&DirectWrite, offset, data)
                .await
        });
        joined(task).await
    }

    fn absorb_seal_bytes(tracker: &mut Option<AppendDigestTracker>, offset: u64, data: &[u8]) {
        if let Some(state) = tracker.as_mut()
            && state.absorb(offset, data).is_err()
        {
            *tracker = None;
        }
    }

    /// Makes the data file of this upper a sealed layer file: the index of the upper and
    /// a trailer block go after the data. `Ok` means that the data file is on the disk: the
    /// seal syncs it. Reads go on while it runs.
    ///
    /// A failed `sync` of the seal, or one beside it that fails before the seal has ended,
    /// gives an error with [`SealSyncError`] in its cause chain; see there. A `sync` that
    /// fails later, also while [`Self::close_seal_and_reopen`] or a `close_seal_onto` call
    /// still runs, returns its own error and marks the object; the seal call can still
    /// answer `Ok` or that the sealed file was not reopened. After any other error the
    /// caller takes the seal off with
    /// [`undo_unfinished_seal`]. The caller takes the layer as made only after it has
    /// recorded it durably, after an `Ok`.
    ///
    /// The caller calls it after [`Self::sync_for_undo`] with a time limit has succeeded,
    /// and lets no write in from that call until the seal has ended. This call has no time
    /// limit of its own: it waits without limit for a write in flight and for a call on a
    /// file that hangs.
    ///
    /// The call first waits for the writes in flight, for a `sync` that runs and for an
    /// open, an undo or a `sync_for_undo` of the same write file through another object; a
    /// write that comes then waits too. A drop of the call in these waits changes nothing: the
    /// waiting writes go on, and the call can be made again. After them the call is refused
    /// where a sync of this file has failed or the file is sealed already, with nothing
    /// written. Otherwise the file is sealed from there on: it takes no write, also when
    /// the call fails, and the seal runs in a task of its own, which a drop of the call
    /// does not stop. A caller that has dropped the call learns which of the two it was
    /// from [`Self::sync_for_undo`] on this object: it waits for the task and then answers
    /// that the file is sealed, or it succeeds and nothing was changed. That the file is
    /// sealed does not say whether a `sync` of the seal failed: the caller then calls `sync`
    /// on this object. Where that fails, the rule of [`SealSyncError`] holds: the caller
    /// makes no undo and records no layer. After a seal that
    /// ran, [`open_file_ro`](super::stack::open_file_ro) on the data file opens a layer only
    /// where the whole end of the file is there; the digest of a dropped call is lost.
    /// Where the process dies during the seal, the data file can hold nothing of it, a part
    /// or all of it: [`undo_unfinished_seal`] with the lengths of `sync_for_undo` takes it
    /// off.
    ///
    /// Gives `Ok` only after the sealed data file has opened as a layer: its header, its
    /// trailer and its index are read back. A call that fails there leaves the file as
    /// every failed seal does, and it is no layer to use. The same holds where a `sync`
    /// that ran beside the seal has failed; the call waits for such a sync to end.
    ///
    /// Gives the digest and the size of the sealed data file where the upper has kept a
    /// digest of all of it (a log-structured upper that held no data when it was made or
    /// opened), and `None` elsewhere.
    ///
    /// Where the power is cut during the seal, the trailer and the index can be on the disk
    /// without all of the data: the file then opens as a sealed layer with missing or wrong
    /// bytes. Use a sealed file only after its seal gave `Ok`.
    pub async fn close_seal(&self) -> Result<Option<LayerDescriptor>> {
        self.seal_at_most(MAX_SEALED_INDEX_MAPPINGS).await
    }

    /// [`Self::close_seal`], which also gives the proof that opens the sealed file while
    /// no record names it yet: see [`SealedNow`].
    pub async fn close_seal_proven(&self) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        self.seal(MAX_SEALED_INDEX_MAPPINGS, None).await
    }

    /// As [`Self::close_seal_proven`], and the sealed layer names `parent`, the layer
    /// that its caller stacks it on. `None` keeps the parent of the header.
    pub async fn close_seal_proven_on(
        &self,
        parent: Option<Uuid>,
    ) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        self.seal(MAX_SEALED_INDEX_MAPPINGS, parent).await
    }

    /// For tests: a seal has frozen the writes.
    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn writes_are_frozen(&self) -> bool {
        self.inflight.state.lock().frozen
    }

    /// Syncs the file and gives the length of its data file and of its index file, for
    /// [`undo_unfinished_seal`]. Before that it cuts a hybrid data file that is longer than that
    /// call takes back to the append end. `None` stands for the index file that a sparse upper does
    /// not have. A seal job calls it before [`Self::close_seal`].
    ///
    /// The call waits for every write, also one whose caller has dropped it, and holds back
    /// the writes of this object until it has read both lengths. It does not hold back
    /// writes after it has answered: the caller lets none in until its seal has ended.
    ///
    /// When `limit` ends first the answer is an error and no length is known. A sync that
    /// had started goes on to its end in its own task, with the writes held back until
    /// then; only its own failure marks the file. It needs a runtime with a timer.
    ///
    /// The caller must hold one write open per upper, in any process, or bytes are lost: the
    /// cut goes by the append end of this object, and nothing here stops a second open of the
    /// same files. A new process opens them only when the old one is gone, not only killed.
    pub async fn sync_for_undo(&self, limit: Duration) -> Result<(u64, Option<u64>)> {
        let file = Self {
            state: Arc::clone(&self.state),
        };
        let measured = async move {
            let exclusive = file.inflight.acquire_exclusive().await;
            // Before the wait for the count: the file that `stack_files` returned can
            // write without end, and this object is refused whatever it does.
            file.ensure_not_replaced()?;
            ensure!(
                !file.sealed.load(Ordering::Acquire),
                "sync_for_undo: the file is sealed"
            );
            // Alone, so that no undo and no seal of these files runs beside the reading of
            // the lengths.
            let alone = WriteTask::alone(&file.write_tasks).await?;
            file.rw_data_file.wait_for_pool_writes().await;
            if let Some(ref index) = file.rw_index_file {
                index.wait_for_pool_writes().await;
            }
            joined(tokio::spawn(async move {
                let _alone = alone;
                let _exclusive = exclusive;
                file.check_can_sync()?;
                file.cut_tail_past_the_bound().await?;
                file.sync().await?;
                let data_len = file.rw_data_file.size().await?;
                let index_len = match file.rw_index_file {
                    Some(ref index) => Some(index.size().await?),
                    None => None,
                };
                Ok((data_len, index_len))
            }))
            .await
        };
        tokio::time::timeout(limit, measured)
            .await
            .unwrap_or_else(|_| {
                Err(FileError::msg(format!(
                    "sync_for_undo: the lengths are not known: the time limit of {limit:?} ended"
                )))
            })
    }

    /// Cuts a hybrid data file that is longer than [`undo_unfinished_seal`] takes, back to
    /// the append end. Appends that failed before the last open can leave such a file: the
    /// open took the append end back to the last mapped one, so no mapping names a byte past
    /// it. The caller holds every range of the file.
    ///
    /// The caller must hold one write open per upper, in any process, or bytes are lost: this
    /// object knows only its own mappings, so the cut removes what another open wrote past its
    /// append end.
    async fn cut_tail_past_the_bound(&self) -> Result<()> {
        if self.file_type != LSMTFileType::HybridReadWrite {
            return Ok(());
        }
        // A replaced object has an old append end, and the files are no longer its own.
        self.ensure_not_replaced()?;
        let append_end = self.rw_data_append_offset.load(Ordering::Acquire);
        let longest = longest_before_seal(append_end, self.virtual_size.load(Ordering::Acquire));
        if self.rw_data_file.size().await? > longest {
            self.rw_data_file.truncate(append_end).await?;
            self.rw_data_preallocated_end
                .store(append_end, Ordering::Release);
        }
        Ok(())
    }

    /// [`Self::close_seal`] for an index of at most `limit` records.
    pub(super) async fn seal_at_most(&self, limit: u64) -> Result<Option<LayerDescriptor>> {
        let (_, descriptor) = self.seal(limit, None).await?;
        Ok(descriptor)
    }

    /// The seal of [`Self::seal_at_most`]. `parent` is the parent id that the seal names in
    /// the trailer and in the header; `None` leaves the one of the header.
    async fn seal(
        &self,
        limit: u64,
        parent: Option<Uuid>,
    ) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        // Not in the ported source, which sets the flag first and then takes every range:
        // here the writes are frozen first, so that a drop in a wait changes nothing, and
        // reads go on. Then the lock of `sync`, with no await from there to the task of
        // the seal.
        let frozen = self.inflight.freeze_writes().await;
        // An undo of these files through another object would cut off what this seal
        // writes: it ends first. Before the flag, so that a drop here changes nothing too.
        let counted = WriteTask::count(&self.write_tasks).await?;
        {
            let _no_sync = self.sync_lock.lock().await;
            self.ensure_not_replaced()?;
            ensure!(
                !self.stopped_unwritten.load(Ordering::SeqCst),
                "the file was stopped while it held nothing: it must not become a layer"
            );
            ensure!(
                !self.sync_failed.load(Ordering::Acquire),
                "A sync of this file has failed; it cannot be sealed."
            );
            ensure!(
                !self.sealed.swap(true, Ordering::SeqCst),
                "File has already been sealed."
            );
        }
        self.writeback.disable();
        // Not in the ported source: after a failed append to the index file the file is
        // to be opened again, as for a write.
        self.check_index_appends()?;
        // Not in the ported source, where the caller's future writes: the seal writes in a
        // task that is counted like that of a write and keeps the writes frozen to its end,
        // so an open of the same files waits for a seal that was dropped.
        let file = Self {
            state: Arc::clone(&self.state),
        };
        let sealed = joined(tokio::spawn(async move {
            let _counted = counted;
            let _frozen = frozen;
            file.write_seal(limit, parent).await
        }))
        .await;
        // Not in the ported source: the task has let the lock of `sync` go, so one can
        // have failed since its last look.
        self.unless_a_sync_failed(sealed).await
    }

    /// A `sync` of the data file in a seal. A failure marks the file, as one of
    /// [`VirtualFile::sync`] does, and has [`SealSyncError`] as its cause.
    async fn seal_sync(&self, what: &'static str) -> Result<()> {
        let _one_at_a_time = self.sync_lock.lock().await;
        let mut mark = SyncMark {
            failed: &self.sync_failed,
            armed: true,
        };
        // A `sync` that failed beside this seal has taken the one report of the kernel.
        let synced = if self.sync_failed.load(Ordering::Acquire) {
            Err(FileError::msg("An earlier sync of this file failed."))
        } else {
            self.rw_data_file.sync().await
        };
        let Err(error) = synced else {
            mark.armed = false;
            return Ok(());
        };
        let message = error.to_string();
        let source = error.into_cause();
        Err(SealSyncError { what, source }).context(message)
    }

    /// The digest of the first `len` bytes of the data file, read back from it.
    async fn digest_of_data_file(&self, len: u64) -> Result<AppendDigestTracker> {
        let mut digest = AppendDigestTracker::from_header(&self.rw_data_file).await?;
        let mut buffer = vec![0u8; 1 << 20];
        while digest.offset < len {
            let wanted = (len - digest.offset).min(buffer.len() as u64) as usize;
            let (chunk, _) = buffer.split_at_mut(wanted);
            let read = self.rw_data_file.read_at_into(digest.offset, chunk).await?;
            ensure!(
                read == wanted,
                "the sealed file was not read back for its digest"
            );
            digest.absorb(digest.offset, chunk)?;
        }
        Ok(digest)
    }

    /// The writes of [`Self::close_seal`], which calls it from a task of its own. Every
    /// exit, `Ok` or not, waits for a `sync` that runs, and gives [`SealSyncError`] where
    /// one of this file has failed.
    async fn write_seal(
        &self,
        limit: u64,
        parent: Option<Uuid>,
    ) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        let sealed = self.write_sealed_layer(limit, parent).await;
        self.unless_a_sync_failed(sealed).await
    }

    /// Gives `sealed`, or an error with [`SealSyncError`] where a `sync` of this file has
    /// failed. It waits for a `sync` that runs.
    async fn unless_a_sync_failed(
        &self,
        sealed: Result<(SealedNow, Option<LayerDescriptor>)>,
    ) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        // Not in the ported source: a `sync` can run beside the seal, and one that fails
        // may have lost data that the trailer and the digest name, which a later sync of
        // the data file does not report. The lock first: a sync that still runs ends.
        let _no_sync = self.sync_lock.lock().await;
        if !self.sync_failed.load(Ordering::Acquire) {
            return sealed;
        }
        const WHAT: &str =
            "A sync of this file failed while it was sealed; the sealed file is no layer to use.";
        let message = match sealed {
            Err(error) if has_seal_sync_error(&error) => return Err(error),
            Err(error) => format!("{WHAT} The seal failed too: {error:#}"),
            Ok(_) => WHAT.to_string(),
        };
        // No undo, as after a failed sync of the seal itself: the header can name the
        // new parent already.
        let source = FileError::msg("An earlier sync of this file failed.").into_cause();
        Err(SealSyncError { what: WHAT, source }).context(message)
    }

    async fn write_sealed_layer(
        &self,
        limit: u64,
        parent: Option<Uuid>,
    ) -> Result<(SealedNow, Option<LayerDescriptor>)> {
        // Not in the ported source: a call on the data file whose future was
        // dropped can still run on the pool. A write of this file holds its range
        // until it ends, but a task that was cancelled leaves a call with no range.
        self.rw_data_file.wait_for_pool_writes().await;

        self.flush_group_commit().await?;

        let virtual_size = self.virtual_size.load(Ordering::Acquire);
        let end_blk = virtual_size.div_ceil(ALIGNMENT);
        // Not in the ported source: the records go out while the index is walked, so a
        // refusal of the index or of a record has to be known before the first write. No
        // write runs, so the mappings stay as they are. Where their count and the size of
        // the disk do not rule a refusal out, a first walk looks and writes nothing.
        let mappings = self.index.read().await.upper.len();
        if !no_refusal(mappings, end_blk, limit) {
            let mut walk = SealWalk::new(self, end_blk);
            let mut count = 0;
            loop {
                let records = walk.piece().await?;
                if records.is_empty() {
                    break;
                }
                count += records.len();
            }
            ensure_index_fits(count, limit)?;
        }

        // Append the sealed index right after committed data. For hybrid uppers
        // that may have preallocated beyond committed writes, use the logical
        // append cursor and trim any leftover preallocated tail after the
        // trailer is written.
        let index_offset = if self.file_type == LSMTFileType::HybridReadWrite {
            self.rw_data_append_offset.load(Ordering::Acquire)
        } else {
            // Not in the ported source: a write that failed can have left a part of a
            // sector at the end of the file.
            self.rw_data_file.size().await?.next_multiple_of(ALIGNMENT)
        };

        // Read before the first write of the seal, so that a header that cannot be
        // read leaves the data file as it was.
        let header_bytes = self.rw_data_file.read_at(0, HEADER_SIZE as usize).await?;
        ensure!(
            header_bytes.len() >= size_of::<HeaderTrailer>(),
            "failed to read rw data header when sealing"
        );
        let mut header = header_bytes
            .get(..size_of::<HeaderTrailer>())
            .and_then(|bytes| HeaderTrailer::read_from_bytes(bytes).ok())
            .context("invalid rw data header")?;
        // The trailer is a copy of this header.
        check_version(&header, "header")?;
        let old_parent = header.parent_uuid;
        if parent.is_some() {
            fill_uuid_field(&mut header.parent_uuid, parent);
        }
        let new_parent = header.parent_uuid != old_parent;

        // close_seal flips `sealed` before reaching this point, so this lock
        // only protects digest state while the final seal bytes are appended.
        let mut tracker = self.append_digest.lock().await;
        let final_size = write_layer_tail(
            &self.rw_data_file,
            &header,
            virtual_size,
            index_offset,
            TailRecords::Walk(SealWalk::new(self, end_blk)),
            &mut tracker,
        )
        .await?;
        // Not in the ported source, which syncs nothing. The order is the point: the cut
        // below and the header write after it go to a disk that holds the whole trailer,
        // so a power cut leaves a file that [`undo_unfinished_seal`] takes.
        self.seal_sync(
            "the sync of the trailer in the seal failed: the seal may not be on the disk",
        )
        .await?;
        if self.file_type == LSMTFileType::HybridReadWrite
            && self.rw_data_file.size().await? > final_size
        {
            self.rw_data_file.truncate(final_size).await?;
            self.seal_sync(
                "the sync of the cut in the seal failed: the seal may not be on the disk",
            )
            .await?;
        }
        // The header last: it names the new parent only in a file that ends in the whole
        // trailer. The index file keeps the old parent, for an undo.
        if new_parent {
            write_header_block(&self.rw_data_file, &header).await?;
            self.seal_sync(
                "the sync of the header in the seal failed: the seal may not be on the disk",
            )
            .await?;
        }

        // Not in the ported source, which reads nothing back: the answer is `Ok` only
        // for a file that opens as a layer, with the length and the uuid that this seal wrote.
        let found = self.rw_data_file.size().await?;
        if found != final_size {
            return Err(SealError::FileSize {
                sealed: final_size,
                found,
            }
            .into());
        }
        let read_uuid = check_sealed_layer(&self.rw_data_file)
            .await
            .context("the sealed file does not open as a layer")?;
        if let Some(sealed) = parse_uuid_field(&header.uuid).filter(|&uuid| uuid != read_uuid) {
            return Err(SealError::OtherLayer { sealed }.into());
        }

        // The digest that was kept is of the file with the old header.
        if new_parent && tracker.is_some() {
            *tracker = Some(self.digest_of_data_file(final_size).await?);
        }
        let descriptor = tracker.as_ref().map(AppendDigestTracker::descriptor);
        drop(tracker);

        let sealed = SealedNow {
            uuid: parse_uuid_field(&header.uuid).unwrap_or_else(Uuid::nil),
            file_size: final_size,
        };
        Ok((sealed, descriptor))
    }

    /// Not in the ported source. Whether this write file has taken a write, also before it
    /// was opened. A write counts from when it is accepted, before any call on a file, so
    /// one that fails or whose future is dropped counts too; a refused or an empty call
    /// does not. Today [`VirtualFile::write_at`], and `write_bytes_at` through it, are the
    /// calls that change the content; `discard` and `truncate` are refused.
    ///
    /// A new file answers `false` until its first write. An opened file answers from its
    /// files: `true` when the index file has a record, when the data file of a
    /// log-structured or hybrid upper is longer than its header block, and for every
    /// sparse upper, whose files cannot tell. `stack_files` keeps a `true`. The limit:
    /// after a new open, a write that left nothing in the files, because it failed, or was
    /// not synced before the power was cut, can read `false`.
    pub fn took_write(&self) -> bool {
        self.took_write.load(Ordering::SeqCst)
    }

    /// Stops the file from taking writes if it took none: no write call was let in by
    /// this object, the write file has no mapping, and its data append end is where
    /// `create` leaves it. Then every later write and [`Self::close_seal`] are refused
    /// and the answer is `true`; otherwise nothing changes and the answer is `false`.
    /// The call waits for every write in flight. The flag is in memory, in this object.
    pub async fn stop_writes_if_unwritten(&self) -> Result<bool> {
        let _exclusive = self.inflight.acquire_exclusive().await;
        self.ensure_not_replaced()?;
        self.rw_data_file.wait_for_pool_writes().await;

        let created_end = if self.file_type == LSMTFileType::SparseReadWrite {
            let size = self.virtual_size.load(Ordering::Acquire);
            size.checked_add(HEADER_SIZE)
                .context("sparse RW virtual size overflow")?
        } else {
            HEADER_SIZE
        };
        let unwritten = !self.wrote.load(Ordering::SeqCst)
            && self.mapping_count().await == 0
            && self.rw_data_append_offset.load(Ordering::Acquire) == created_end;
        // A seal that claimed the file first keeps it.
        if unwritten && !self.sealed.swap(true, Ordering::SeqCst) {
            self.stopped_unwritten.store(true, Ordering::SeqCst);
        }
        Ok(unwritten && self.stopped_unwritten.load(Ordering::SeqCst))
    }

    fn ensure_not_stopped(&self) -> Result<()> {
        ensure!(
            !self.stopped_unwritten.load(Ordering::SeqCst),
            "File takes no write: it held nothing when it was stopped."
        );
        Ok(())
    }

    /// Not in the ported source: holds back the writes, seals and syncs of this object,
    /// and the reads of a hybrid or sparse upper, after those in flight have ended, while
    /// `stack_files` opens its files again. A drop of the answer lets them go on.
    pub(super) async fn hold_for_stack(&self) -> StackHold<'_> {
        // The ranges first, as `sync_for_undo`, which syncs while it holds them.
        let ranges = self.inflight.acquire_exclusive().await;
        let sync = self.sync_lock.lock().await;
        StackHold {
            _ranges: ranges,
            _sync: sync,
        }
    }

    /// For `stack_files`, once the second object is open and while it holds this one.
    pub(super) fn mark_replaced(&self) {
        self.replaced.store(true, Ordering::SeqCst);
    }

    fn ensure_not_replaced(&self) -> Result<()> {
        ensure!(
            !self.replaced.load(Ordering::SeqCst),
            "the file was stacked: the object that stack_files returned has its files"
        );
        Ok(())
    }

    /// Not in the ported source: the refusal of a read of a replaced file, which a caller
    /// can tell from a fault of a file. See `stack_files`.
    fn ensure_reads_not_moved(&self) -> Result<()> {
        if self.replaced.load(Ordering::SeqCst) {
            return Err(FileError::moved());
        }
        Ok(())
    }

    /// Not in the ported source: what this object refuses and a second object over its
    /// files would not know.
    pub(super) fn ensure_can_be_stacked(&self) -> Result<()> {
        self.ensure_not_replaced()?;
        ensure!(
            !self.sync_failed.load(Ordering::Acquire),
            "stack_files: a sync of the write file has failed"
        );
        ensure!(
            !self.stopped_unwritten.load(Ordering::SeqCst),
            "stack_files: the write file was stopped while it held nothing"
        );
        ensure!(
            !self.sealed.load(Ordering::Acquire),
            "stack_files: the write file is sealed"
        );
        Ok(())
    }

    /// [`Self::close_seal`], then the sealed data file opened as a layer of its own,
    /// without the lower layers, with the `max_io_size` of this file. A failure after the
    /// seal has begun leaves this file as `close_seal` says.
    ///
    /// An error of the kind [`SealedNotReopened`](crate::lsmt_file::error::FileErrorKind::SealedNotReopened) says that the seal ended
    /// well and only the open after it failed. After a dropped call, see
    /// [`Self::close_seal_onto_lowers`].
    pub async fn close_seal_and_reopen(
        &self,
    ) -> Result<(LSMTReadOnlyFile, Option<LayerDescriptor>)> {
        self.seal_and_reopen(None).await
    }

    /// [`Self::close_seal_and_reopen`] with the parent id of [`Self::seal`].
    async fn seal_and_reopen(
        &self,
        parent: Option<Uuid>,
    ) -> Result<(LSMTReadOnlyFile, Option<LayerDescriptor>)> {
        let (sealed, descriptor) = self.seal(MAX_SEALED_INDEX_MAPPINGS, parent).await?;
        match self.reopen_sealed(sealed).await {
            Ok(reopened) => Ok((reopened, descriptor)),
            Err(cause) => Err(FileError::sealed_not_reopened(descriptor, cause)),
        }
    }

    /// The sealed data file of this file, opened as a layer of its own.
    async fn reopen_sealed(&self, sealed: SealedNow) -> Result<LSMTReadOnlyFile> {
        let reopened = LSMTReadOnlyFile::open(sealed.layer(self.rw_data_file.clone())?).await?;
        reopened.set_max_io_size(self.get_max_io_size())?;
        Ok(reopened)
    }

    pub fn lower_count(&self) -> usize {
        self.rw_tag
    }

    /// Seals the write file and returns it on top of the lower layers of this file: the
    /// stack that a new write file goes on, with [`crate::lsmt_file::create_file_rw`] and
    /// [`crate::lsmt_file::stack_files`]. The lower layers are not read again, since their
    /// files, uuids and merged index are in memory: a failed read after the seal could not
    /// leave the write file as it was.
    ///
    /// Refused with nothing changed, so that this file goes on as before: more lower
    /// layers than leave room for one more in [`MAX_STACK_LAYERS`]; lower layers without
    /// their merged index; a lower layer without a uuid, or one that `Self::open` was
    /// given whose trailer cannot be read; and each refusal of [`Self::close_seal`].
    ///
    /// Once the seal has begun this file takes no write, also when the call fails or is
    /// dropped. The data file can then hold no seal, a part of one or all of it.
    /// [`undo_unfinished_seal`], with the lengths that [`Self::sync_for_undo`] gave before
    /// this call, takes the seal off. The
    /// files are then taken up again as after any drop of the objects:
    /// [`crate::lsmt_file::open_file_rw`] opens the write file with no lower layers,
    /// [`crate::lsmt_file::open_files_ro`] the lower files, bottom to top, and
    /// [`crate::lsmt_file::stack_files`] puts the one on the other. It checks the parent
    /// that each layer names, from the write file down. So the caller creates each write file
    /// with `parent_uuid` set to the uuid of the top lower file: a write file that names no
    /// parent or another one is refused. A stack that was made with
    /// [`crate::lsmt_file::stack_files_unchecked`] is made again with that call, its lower
    /// files opened with [`crate::lsmt_file::open_files_ro_unchecked`], and only where the
    /// caller knows by its own record that the layers belong together.
    ///
    /// An error of the kind [`SealedNotReopened`](crate::lsmt_file::error::FileErrorKind::SealedNotReopened) says that the seal ended
    /// well: the data file is a whole layer, and only what came after the seal failed.
    ///
    /// A dropped call gives no answer. A drop while it waits, for the merged index, the
    /// writes in flight or a `sync`, changes nothing, and the call can be made again.
    /// After those waits the seal runs in its own task, which a drop does not stop.
    /// [`Self::sync_for_undo`] on this object tells which of the two it was, as for
    /// [`Self::close_seal`], and where the file is sealed, `sync` on this object comes next,
    /// as there: where it fails, make no undo. With no record that says that the file is
    /// sealed, do not use it as a layer: take the seal off as above.
    ///
    /// The data file is on the disk when the call gives `Ok`, as for `close_seal`. This
    /// object still answers reads after the call.
    pub async fn close_seal_onto_lowers(
        &self,
    ) -> Result<(LSMTReadOnlyFile, Option<LayerDescriptor>)> {
        ensure!(
            self.rw_tag < MAX_STACK_LAYERS,
            "close_seal_onto_lowers: no room for one more layer on {} lower layers",
            self.rw_tag
        );
        let lower_index = self.index.read().await.lower.clone();
        ensure!(
            self.rw_tag == 0 || lower_index.is_some(),
            "close_seal_onto_lowers: the lower layers have no merged index"
        );
        // Not in the ported source: `open` has no ids of the lower layers that it is
        // given. They are read before the seal, or the order check of the next
        // `stack_files` would refuse the returned stack.
        let mut lower_uuids: Vec<Uuid> = self.uuids.iter().take(self.rw_tag).copied().collect();
        for (layer, uuid) in self.layers.iter().zip(&mut lower_uuids) {
            if uuid.is_nil() {
                let size = layer.size().await?;
                let trailer = verify_ht(layer, true, size).await?;
                *uuid = parse_uuid_field(&trailer.uuid).unwrap_or_else(Uuid::nil);
            }
        }
        // Nor does the source look at them. A lower layer without a uuid cannot be named
        // as a parent, so that order check would refuse the returned stack. A second wall:
        // the opens refuse such a layer, so no public call reaches this today.
        if let Some(layer) = lower_uuids.iter().position(Uuid::is_nil) {
            bail!(
                "close_seal_onto_lowers: lower layer {layer}, counted from the top, has no \
                 uuid: its uuid field is empty, no uuid or the nil uuid"
            );
        }
        let (sealed, descriptor) = self.close_seal_and_reopen().await?;
        let lowers = self.layers.iter().take(self.rw_tag);
        let lower_stand_ins = self.stand_ins.iter().take(self.rw_tag).copied();
        // This file keeps no size of its lower layers.
        let lower_sizes = std::iter::repeat_n(None, lower_uuids.len());
        match self.put_on_lowers(
            sealed,
            lower_index,
            lowers,
            lower_uuids.iter(),
            lower_stand_ins,
            lower_sizes,
        ) {
            Ok(stack) => Ok((stack, descriptor)),
            Err(cause) => Err(FileError::sealed_not_reopened(descriptor, cause)),
        }
    }

    /// Seals the write file and returns it on top of `lowers`, which take the place of its
    /// own lower layers: for example a stack in which one merged layer stands for several
    /// old ones. `parent` is the uuid of the top of `lowers`. The seal writes it as the
    /// parent in the trailer of the sealed layer and then in the header of the data file,
    /// with a `sync` before and after the header write. The header of the index file keeps
    /// the parent that the file was made with, and [`undo_unfinished_seal`] puts that one
    /// back. So the caller needs no record of the old parent.
    ///
    /// The caller makes sure that `lowers` read as the lower layers that this file has:
    /// the call does not compare them. A write file without lower layers can be sealed
    /// onto `lowers` too; it then reads them wherever it holds nothing itself.
    ///
    /// Refused with nothing changed, so that this file goes on as before: `lowers` with no
    /// room for one more layer in [`MAX_STACK_LAYERS`], or without their merged index; a
    /// top of `lowers` without a uuid; a `parent` that is another one; a virtual size of
    /// this file that is 0 or under that of `lowers`; `lowers` whose layers do not each name
    /// the one under them, down to an oldest one that names none, or whose blocks cannot be
    /// read for that check; and each refusal of [`Self::close_seal`].
    ///
    /// Once the seal has begun, a failure or a drop is as for
    /// [`Self::close_seal_onto_lowers`], and so is the road back with
    /// [`undo_unfinished_seal`]. The data file is on the disk when the call gives `Ok`.
    pub async fn close_seal_onto(
        &self,
        lowers: &LSMTReadOnlyFile,
        parent: Uuid,
    ) -> Result<(LSMTReadOnlyFile, Option<LayerDescriptor>)> {
        // As `open`: the sealed layer would hide what its extents cover.
        ensure!(
            self.file_type != LSMTFileType::SparseReadWrite || self.rw_index_file.is_some(),
            "{SPARSE_WITHOUT_INDEX}"
        );
        ensure!(
            lowers.layers.len() < MAX_STACK_LAYERS,
            "close_seal_onto: no room for one more layer on {} lower layers",
            lowers.layers.len()
        );
        let Some(lower_index) = lowers.index_view.clone() else {
            return Err(FileError::msg(
                "close_seal_onto: the lower layers have no merged index",
            ));
        };
        let top = lowers.uuids.first().copied().unwrap_or_else(Uuid::nil);
        ensure!(
            !top.is_nil(),
            "close_seal_onto: the top of the lower layers has no uuid"
        );
        ensure!(
            parent == top,
            "close_seal_onto: the parent {parent} is not the uuid {top} of the top of the lower \
             layers"
        );
        let virtual_size = self.virtual_size.load(Ordering::Acquire);
        ensure!(
            virtual_size != 0 && lowers.virtual_size <= virtual_size,
            "close_seal_onto: the virtual size {virtual_size} of the write file is 0 or under \
             the {} of the lower layers",
            lowers.virtual_size
        );
        // Before the seal: a layer that fails this check would fail it again in the
        // `stack_files` of the next write file.
        verify_layer_order(&lowers.layers, &lowers.uuids, &lowers.stand_ins, 0).await?;
        let (sealed, descriptor) = self.seal_and_reopen(Some(parent)).await?;
        let layers = lowers.layers.iter();
        let lower_stand_ins = lowers.stand_ins.iter().copied();
        let lower_sizes = lowers.layer_virtual_sizes.iter().copied();
        match self.put_on_lowers(
            sealed,
            Some(lower_index),
            layers,
            lowers.uuids.iter(),
            lower_stand_ins,
            lower_sizes,
        ) {
            Ok(stack) => Ok((stack, descriptor)),
            Err(cause) => Err(FileError::sealed_not_reopened(descriptor, cause)),
        }
    }

    /// The layer `sealed` on `lowers`, newest first, whose uuids are `lower_uuids` and
    /// whose merged index is `lower_index`.
    fn put_on_lowers<'a>(
        &self,
        sealed: LSMTReadOnlyFile,
        lower_index: Option<Arc<ReadOnlyIndex>>,
        lowers: impl Iterator<Item = &'a Arc<dyn VirtualFile>>,
        lower_uuids: impl Iterator<Item = &'a Uuid>,
        lower_stand_ins: impl Iterator<Item = Option<StandIns>>,
        lower_sizes: impl Iterator<Item = Option<u64>>,
    ) -> Result<LSMTReadOnlyFile> {
        let sealed_index = sealed
            .index_view
            .clone()
            .context("sealed upper has no readonly index")?;
        let index = match lower_index {
            Some(lower) => Arc::new(sealed_index.stack_onto(&lower)?),
            None => sealed_index,
        };
        let layers = sealed
            .layers
            .iter()
            .cloned()
            .chain(lowers.cloned())
            .collect();
        let uuids = sealed
            .uuids
            .iter()
            .copied()
            .chain(lower_uuids.copied())
            .collect();
        // The seal that has just been made stands in for no id.
        let stand_ins = sealed
            .stand_ins
            .iter()
            .copied()
            .chain(lower_stand_ins)
            .collect();
        let sizes = sealed
            .layer_virtual_sizes
            .iter()
            .copied()
            .chain(lower_sizes)
            .collect();
        let stack = LSMTReadOnlyFile::from_merged_layers(
            layers,
            index,
            sealed.virtual_size,
            uuids,
            stand_ins,
            sizes,
            LSMTFileType::ReadOnly,
        );
        stack.set_max_io_size(self.get_max_io_size())?;
        Ok(stack)
    }

    pub fn get_index_group_commit_size(&self) -> usize {
        self.group_commit_size.load(Ordering::Acquire)
    }

    /// Core read logic that reads directly into the caller-provided buffer,
    /// avoiding intermediate allocations. Each layer segment is read via
    /// `read_at_into` so that data flows directly into `dst`.
    async fn read_internal_into_generic<R: FileReader>(
        &self,
        reader: &R,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<usize> {
        check_alignment(offset, dst.len())?;
        let virtual_size = self.virtual_size.load(Ordering::Acquire);

        if offset >= virtual_size {
            return Ok(0);
        }
        let read_len = min(dst.len() as u64, virtual_size - offset) as usize;
        if read_len == 0 {
            return Ok(0);
        }

        let buf = dst
            .get_mut(..read_len)
            .context("read length is past the buffer")?;
        // Slice the read into MAX_IO_SIZE chunks (aligned with the C++ implementation).
        let mut remaining = read_len;
        let mut curr_offset = offset;
        let mut buf_pos = 0;
        let max_io_size = self.max_io_size.load(Ordering::Acquire);

        while remaining > 0 {
            let (step, sectors) = read_step(remaining, max_io_size);

            let begin_blk = curr_offset / ALIGNMENT;
            let count_blk = u64::from(sectors);
            let query = Segment::new(begin_blk, sectors);

            let mut mappings: Vec<SegmentMapping> = Vec::new();
            if matches!(
                self.file_type,
                LSMTFileType::HybridReadWrite | LSMTFileType::SparseReadWrite
            ) {
                let end_blk = begin_blk + count_blk;
                let upper_guard = {
                    let idx = self.index.read().await;
                    idx.lookup(query, &mut mappings);
                    let reads_upper = mappings
                        .iter()
                        .any(|m| !m.zeroed && m.tag as usize == self.rw_tag);
                    match self
                        .inflight
                        .try_acquire_read_if(begin_blk, end_blk, reads_upper)
                    {
                        Ok(guard) => guard,
                        Err(()) => {
                            drop(idx);
                            let g = self.inflight.acquire_upper_read(begin_blk, end_blk).await;
                            mappings.clear();
                            self.index.read().await.lookup(query, &mut mappings);
                            Some(g)
                        }
                    }
                };
                // After the wait for the range, which `stack_files` holds while it runs.
                self.ensure_reads_not_moved()?;
                let window = buf
                    .get_mut(buf_pos..buf_pos + step)
                    .context("read step is past the buffer")?;
                // The range keeps writes and a seal away from the bytes of the
                // write file only. A lower layer never changes, and a read of it
                // can take long, so the range is given back before those reads.
                let lower = |m: &SegmentMapping| !m.zeroed && m.tag as usize != self.rw_tag;
                if upper_guard.is_some() && mappings.iter().any(lower) {
                    read_mappings(
                        reader,
                        &self.layers,
                        mappings.clone(),
                        begin_blk,
                        MAX_CONCURRENT_STEP_READS,
                        window,
                        Part::Upper(self.rw_tag),
                    )
                    .await?;
                    drop(upper_guard);
                    read_mappings(
                        reader,
                        &self.layers,
                        mappings,
                        begin_blk,
                        MAX_CONCURRENT_STEP_READS,
                        window,
                        Part::Lower(self.rw_tag),
                    )
                    .await?;
                } else {
                    read_mappings(
                        reader,
                        &self.layers,
                        mappings,
                        begin_blk,
                        MAX_CONCURRENT_STEP_READS,
                        window,
                        Part::All,
                    )
                    .await?;
                }
            } else {
                {
                    let idx = self.index.read().await;
                    idx.lookup(query, &mut mappings);
                }
                // A read that passes here and is still in flight at the switch gives the
                // old bytes: the returned file only appends to the data file.
                self.ensure_reads_not_moved()?;
                let window = buf
                    .get_mut(buf_pos..buf_pos + step)
                    .context("read step is past the buffer")?;
                read_mappings(
                    reader,
                    &self.layers,
                    mappings,
                    begin_blk,
                    MAX_CONCURRENT_STEP_READS,
                    window,
                    Part::All,
                )
                .await?;
            }

            remaining -= step;
            curr_offset += step as u64;
            buf_pos += step;
        }

        Ok(read_len)
    }

    async fn read_internal_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.read_internal_into_generic(&DirectRead, offset, dst)
            .await
    }
}

/// The records of the sealed index of an upper, taken from its index in windows of
/// [`SEAL_WINDOW`] mappings, so that neither the lock nor the thread is held for the whole
/// walk. A window ends where a mapping starts, or at a multiple of 4,294,967,295 sectors,
/// the largest query. No write may run while a walk does.
pub(super) struct SealWalk {
    file: LSMTFile,
    blk: u64,
    end_blk: u64,
    window: Vec<SegmentMapping>,
    /// The records that are not given out yet. A later mapping can still join the last.
    records: Vec<SegmentMapping>,
}

impl SealWalk {
    fn new(file: &LSMTFile, end_blk: u64) -> Self {
        Self {
            file: LSMTFile {
                state: Arc::clone(&file.state),
            },
            blk: 0,
            end_blk,
            window: Vec::new(),
            records: Vec::new(),
        }
    }

    /// The next records, [`SEAL_PIECE_RECORDS`] of them until the last piece; none at
    /// the end.
    async fn piece(&mut self) -> Result<Vec<SegmentMapping>> {
        while self.blk < self.end_blk && self.records.len() <= SEAL_PIECE_RECORDS {
            let query_max = u64::from(u32::MAX);
            let mut end = self.end_blk.min((self.blk / query_max + 1) * query_max);
            {
                let idx = self.file.index.read().await;
                if let Some(next) = idx.upper.offset_after(self.blk, SEAL_WINDOW) {
                    end = end.min(next);
                }
                let count = u32::try_from(end - self.blk).unwrap_or(u32::MAX);
                idx.upper
                    .lookup(Segment::new(self.blk, count), &mut self.window);
            }
            for mut m in self.window.drain(..) {
                m.tag = 0;
                if m.zeroed {
                    m.moffset = NO_PHYSICAL_OFFSET;
                }
                // Not in the ported source: each mapping is checked before it is joined.
                DiskSegmentMapping::from_memory(&m)?;
                // Not in the ported source: mappings that are adjacent become one record.
                push_merged(&mut self.records, m);
            }
            self.blk = end;
            tokio::task::yield_now().await;
        }
        let count = self.records.len().min(SEAL_PIECE_RECORDS);
        Ok(self.records.drain(..count).collect())
    }
}

/// Where the records of a layer tail come from.
pub(super) enum TailRecords<'a> {
    /// The index of a write file that is sealed.
    Walk(SealWalk),
    /// Records that the caller already has, in pieces of [`SEAL_PIECE_RECORDS`].
    Listed(std::slice::Chunks<'a, SegmentMapping>),
}

impl<'a> TailRecords<'a> {
    pub(super) fn listed(records: &'a [SegmentMapping]) -> Self {
        Self::Listed(records.chunks(SEAL_PIECE_RECORDS))
    }

    /// The next piece of records; none at the end.
    async fn piece(&mut self) -> Result<Vec<SegmentMapping>> {
        match self {
            Self::Walk(walk) => walk.piece().await,
            Self::Listed(pieces) => Ok(pieces.next().map(<[_]>::to_vec).unwrap_or_default()),
        }
    }
}

/// Whether the seal of `mappings` mappings, on a disk of `end_blk` sectors, cannot be
/// refused for its index. A mapping gives at most one record, so the records are at most
/// `limit`. Each record lies below `end_blk`, so its offset fits its field. Its length
/// and its physical range are those of a mapping that the index took, or a part or a
/// join of such, which fit theirs.
pub(super) fn no_refusal(mappings: usize, end_blk: u64, limit: u64) -> bool {
    u64::try_from(mappings).is_ok_and(|mappings| mappings <= limit) && end_blk <= 1 << 50
}

/// Writes the end of a layer file from `index_offset` of `file`: the records of `source`,
/// bytes 0xff to a multiple of 512, zero bytes to a multiple of 4096 and the trailer
/// block, which is `header` with the given virtual size, the place and the count of the
/// records and the flags of a sealed data file. Returns the size of the layer file.
/// `tracker` takes each byte that is written. A write that takes fewer bytes than it is
/// given is an error. There is no sync. At most [`SEAL_WRITES_IN_FLIGHT`] pieces of the
/// records are written at a time; no byte after them is written before all of them are,
/// and none of their writes runs when this function returns.
pub(super) async fn write_layer_tail(
    file: &Arc<dyn VirtualFile>,
    header: &HeaderTrailer,
    virtual_size: u64,
    index_offset: u64,
    source: TailRecords<'_>,
    tracker: &mut Option<AppendDigestTracker>,
) -> Result<u64> {
    // Not in the ported source, which encodes all records and writes them in one call:
    // the records go out in pieces, so that no encode or write is as long as the index.
    let mut source = source;
    let mut records_len = 0u64;
    let mut count = 0u64;
    let mut writes = FuturesOrdered::new();
    let mut failed = None;
    while failed.is_none() {
        let piece = source
            .piece()
            .await
            .and_then(|records| Ok((records.len(), encode_records(&records)?)));
        let (records, bytes) = match piece {
            Ok((0, _)) => break,
            Ok(piece) => piece,
            Err(err) => {
                failed = Some(err);
                break;
            }
        };
        if writes.len() == SEAL_WRITES_IN_FLIGHT
            && let Some(written) = writes.next().await
        {
            take_write(written, tracker, &mut failed);
            if failed.is_some() {
                break;
            }
        }
        let offset = index_offset + records_len;
        records_len += bytes.len() as u64;
        count += records as u64;
        writes.push_back(async move {
            write_whole(file, offset, &bytes).await?;
            Ok((offset, bytes))
        });
        // Starts the write, so that it goes on while the walk makes the next piece.
        if let Some(Some(written)) = writes.next().now_or_never() {
            take_write(written, tracker, &mut failed);
        }
    }
    // Every write that has started is waited for, also after one has failed.
    while let Some(written) = writes.next().await {
        take_write(written, tracker, &mut failed);
    }
    if let Some(err) = failed {
        return Err(err);
    }

    let mut trailer_offset = index_offset + records_len;
    if !trailer_offset.is_multiple_of(4096) {
        let pad_len = 4096 - (trailer_offset % 4096);
        let pad = vec![0u8; pad_len as usize];
        write_whole(file, trailer_offset, &pad).await?;
        LSMTFile::absorb_seal_bytes(tracker, trailer_offset, &pad);
        trailer_offset += pad_len;
    }

    let mut trailer = *header;
    trailer.virtual_size = U64::new(virtual_size);
    trailer.index_offset = U64::new(index_offset);
    trailer.index_size = U64::new(count);

    trailer.set_sealed();
    trailer.set_data_file();
    trailer.set_trailer();

    let mut trailer_buf = vec![0u8; 4096];
    let trailer_bytes_enc = trailer.as_bytes();
    let (head, _) = trailer_buf.split_at_mut(trailer_bytes_enc.len());
    head.copy_from_slice(trailer_bytes_enc);

    write_whole(file, trailer_offset, &trailer_buf).await?;
    LSMTFile::absorb_seal_bytes(tracker, trailer_offset, &trailer_buf);

    Ok(trailer_offset + 4096)
}

/// Takes the answer of a write of records, in the order of their places in the file.
/// `tracker` takes the bytes until a write has failed; `failed` keeps the first error.
fn take_write(
    written: Result<(u64, Vec<u8>)>,
    tracker: &mut Option<AppendDigestTracker>,
    failed: &mut Option<FileError>,
) {
    match written {
        Ok((offset, bytes)) if failed.is_none() => {
            LSMTFile::absorb_seal_bytes(tracker, offset, &bytes);
        }
        Ok(_) => {}
        Err(err) => {
            failed.get_or_insert(err);
        }
    }
}

/// The bytes of a piece of the records, with the bytes 0xff to a multiple of 512, which
/// only the last piece has.
fn encode_records(records: &[SegmentMapping]) -> Result<Vec<u8>> {
    let len = std::mem::size_of_val(records).next_multiple_of(ALIGNMENT_USIZE);
    let mut bytes = Vec::with_capacity(len);
    for m in records {
        bytes.extend_from_slice(DiskSegmentMapping::from_memory(m)?.as_bytes());
    }
    bytes.resize(bytes.len().next_multiple_of(ALIGNMENT_USIZE), 0xff);
    Ok(bytes)
}

/// Not in the ported source: refuses an index of more than `limit` records.
fn ensure_index_fits(count: usize, limit: u64) -> Result<()> {
    ensure!(
        u64::try_from(count).is_ok_and(|count| count <= limit),
        "the index of the seal has {count} records, more than {limit}"
    );
    Ok(())
}

/// Not in the ported source, which does not look at the count of a write of the seal.
async fn write_whole(file: &Arc<dyn VirtualFile>, offset: u64, bytes: &[u8]) -> Result<()> {
    let written = file.write_at(offset, bytes).await?;
    ensure!(
        written == bytes.len(),
        "short write of the seal at offset {offset}: {written} of {} bytes",
        bytes.len()
    );
    Ok(())
}

#[async_trait]
impl VirtualFile for LSMTFile {
    async fn needs_new_blocks(&self, offset: u64, len: u64) -> Result<bool> {
        // The plan counts sectors in 32 bits.
        if self.file_type != LSMTFileType::HybridReadWrite || len / ALIGNMENT > u64::from(u32::MAX)
        {
            return Ok(true);
        }
        let len = usize::try_from(len).context("the length of a write")?;
        let idx = self.index.read().await;
        let fragments = Self::plan_hybrid_write(&idx.upper, offset, len)?;
        // A zeroed range that is reused was given back to the disk.
        let held = |fragment: &WriteFragment| matches!(fragment, WriteFragment::InPlace { .. });
        Ok(!fragments.iter().all(held))
    }

    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.ensure_reads_not_moved()?;
        let virtual_size = self.virtual_size.load(Ordering::Acquire);
        if len == 0 {
            return Ok(Bytes::new());
        }
        // The length asked for, as `read_at_into` checks it: the cut below can leave
        // whole sectors of a length that has a part of one.
        check_alignment(offset, len)?;
        if offset >= virtual_size {
            return Ok(Bytes::new());
        }
        let read_len = min(len as u64, virtual_size - offset) as usize;
        // NOTE: hole regions are zeroed twice (once here, once in
        // read_internal_into). This is acceptable because read_at is not the hot
        // path in ublk — that uses read_at_into which avoids this allocation
        // entirely.
        let mut buffer = zeroed_buffer(read_len)?;
        let n = self.read_internal_into(offset, &mut buffer).await?;
        buffer.truncate(n);
        Ok(Bytes::from(buffer))
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        self.ensure_reads_not_moved()?;
        if dst.is_empty() {
            return Ok(0);
        }
        self.read_internal_into(offset, dst).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.write_internal(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.virtual_size.load(Ordering::Acquire))
    }

    /// It does not wait for the writes in flight: a write that returns while this call
    /// runs is not promised to be on the disk after it, and so is one whose future was
    /// dropped and that runs on. After a failed append to the index file the call is
    /// refused.
    ///
    /// Between the sync of the data file and that of the index file it appends a sync
    /// mark, which tells a later open which records this call covers, unless no record is
    /// new or the file is sealed. A failed append fails the call.
    ///
    /// A failed sync stays failed. When writing out the records that wait, or a sync of
    /// one of the two files, returns an error here, every later `sync`, write and
    /// `close_seal` of this file is refused; reads go on. The kernel reports a failed
    /// `fsync` once for an open file and may drop the pages that did not reach the disk,
    /// so a second `fsync` can succeed though those bytes are gone. A `sync` that is
    /// dropped after the sync of its first file has started leaves the file failed too,
    /// also when that sync would have ended well. The mark is in this object only: a
    /// file that is opened again does not know of it.
    async fn sync(&self) -> Result<()> {
        let _one_at_a_time = self.sync_lock.lock().await;
        self.ensure_not_replaced()?;
        self.check_can_sync()?;
        self.flush_group_commit()
            .await
            .inspect_err(|_| self.sync_failed.store(true, Ordering::Release))?;
        // Not in the ported source: read before the sync of the data file, so that the
        // mark does not cover a record that is added while it runs.
        let records =
            (self.rw_index_append_offset.load(Ordering::Acquire) - HEADER_SIZE) / RECORD_SIZE;
        let mut mark = SyncMark {
            failed: &self.sync_failed,
            armed: true,
        };
        self.rw_data_file.sync().await?;
        if let Some(ref idx_file) = self.rw_index_file {
            if self.needs_mark(records) {
                self.append_sync_mark(records).await?;
            }
            idx_file.sync().await?;
        }
        mark.armed = false;
        Ok(())
    }
}
