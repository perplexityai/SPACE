//! The helper's three steps on the sealed layer files of the node. See "The
//! layer files" in `README.md`.

#[cfg(test)]
mod tests;

use std::any::Any;
use std::fs::{File, OpenOptions};
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
#[cfg(target_os = "linux")]
use nix::errno::Errno;
use nix::fcntl::OFlag;
#[cfg(target_os = "linux")]
use nix::fcntl::{FallocateFlags, fallocate};
#[cfg(target_os = "linux")]
use nix::fcntl::{PosixFadviseAdvice, posix_fadvise};
use nix::sys::statvfs::fstatvfs;
use pplx_space_disk_engine::lsmt_file::error::{FileError, Result as FileResult};
use pplx_space_disk_engine::lsmt_file::io::virtual_file::VirtualFile;
use pplx_space_disk_engine::lsmt_file::merge::copy::CopyReads;
use pplx_space_disk_engine::lsmt_file::merge::plan_merge;
use pplx_space_disk_engine::lsmt_file::merge::write::write_merged_layer_in_flight;
use pplx_space_disk_engine::lsmt_file::{
    LSMTReadOnlyFile, SealProof, SealedLayer, StandInError, StandIns, meta_sha256, open_file_ro,
    open_files_ro_unchecked, read_seal_proof, read_sealed_parent_uuid, read_stand_ins,
    stand_in_tag,
};
use pplx_space_disk_engine::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use pplx_space_disk_engine::lsmt_index::index::ReadOnlyIndex;
use pplx_space_disk_pieces::{Builder as ListBuilder, PieceList};
use sha2::{Digest as _, Sha256};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::Semaphore;
use uuid::Uuid;
use zerocopy::FromBytes as _;

use crate::helper::{HeldBuild, LayerFiles, MergedIds};
use crate::pace::{Pace, PaceError, Pacer};
use crate::ports::SourceLayer;

/// The record and the file of the newest layer of a run do not name the same
/// ids that the layer answers to.
const OTHER_STAND_INS: &str =
    "the newest layer of the run answers to other ids than the record names";

/// The first bytes of a stand-in tag, of any version of it.
const STAND_IN_NAME: &[u8] = b"SPSTAND";

/// Bytes of one read of a digest or a compare.
const CHUNK: usize = 1024 * 1024;
/// The bytes written between two syncs of the data, so that the disk does not
/// get the writes of the whole file at once, and no sync is so long that the
/// helper looks stalled.
const SYNC_EVERY: usize = 8 * 1024 * 1024;
/// The sector after the header block of a layer file, where its data starts.
const DATA_START_SECTOR: u64 = 8;
/// The reads of a build or a compare that are out at once, unless set.
const READS_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(8).unwrap();
const NO_STORE: &str =
    "the node has no file of it, and there is no store client, so this run cannot be merged";

/// The virtual size of the sealed layer file at `path`, in bytes. `id` and
/// `size` are what the caller's record says of the layer and of its file. It
/// reads the header, the trailer and the index of the file. The calls block the thread,
/// and no task of a runtime may make this call.
///
/// # Errors
///
/// The reason as text: no regular file, no sealed layer, or not the layer of
/// the record.
pub fn layer_virtual_size(path: &Path, id: Uuid, size: u64) -> Result<u64, String> {
    let file = open_regular(path).map_err(|error| format!("cannot open the file: {error}"))?;
    let runtime = Builder::new_current_thread()
        .build()
        .map_err(|error| format!("cannot start a runtime: {error}"))?;
    runtime.block_on(async {
        let file: Arc<dyn VirtualFile> = Arc::new(NodeFile {
            file,
            pacer: None,
            unsynced: AtomicUsize::new(0),
        });
        let layer = open_layer(recorded_layer(file, id, size)?).await?;
        layer.size().await.map_err(text)
    })
}

/// `file` with the proof of its seal that a record holds: the id of the layer
/// and the bytes of its file. Neither is read from the file, which the engine
/// compares with them.
fn recorded_layer(file: Arc<dyn VirtualFile>, id: Uuid, size: u64) -> Result<SealedLayer, String> {
    let proof = SealProof::new(id, size)
        .map_err(|error| format!("its record proves no sealed layer: {error}"))?;
    Ok(SealedLayer { file, proof })
}

async fn open_layer(layer: SealedLayer) -> Result<LSMTReadOnlyFile, String> {
    open_file_ro(layer).await.map_err(text)
}

/// The `meta_sha256` of the sealed layer file at `path`, which a record must
/// name before a disk opens the layer. The call blocks, as
/// [`layer_virtual_size`] does.
///
/// # Errors
///
/// No regular file, or no sealed layer.
pub fn layer_meta_sha256(path: &Path) -> io::Result<String> {
    let file = open_regular(path)?;
    let runtime = Builder::new_current_thread().build()?;
    runtime.block_on(async {
        let file: Arc<dyn VirtualFile> = Arc::new(NodeFile {
            file,
            pacer: None,
            unsynced: AtomicUsize::new(0),
        });
        meta_sha256(&file).await.map_err(io::Error::other)
    })
}

/// The SHA-256 of the piece list of the sealed layer file at `path`. The call
/// reads the whole file.
///
/// Nothing writes this as a layer's digest yet: the upload of a layer checks
/// the file against that digest as the SHA-256 of the whole file.
///
/// # Errors
///
/// No regular file, or a file that cannot be read or has no piece list.
pub fn layer_list_sha256(path: &Path) -> io::Result<String> {
    Ok(hex::encode(
        PieceList::read_layer(open_regular(path)?)?.root(),
    ))
}

/// The [`LayerFiles`] of the helper over the files of the node.
pub struct EngineFiles {
    /// A current-thread runtime of its own, made at the first step.
    runtime: OnceLock<Runtime>,
    read_ahead_bytes: u64,
    reads_in_flight: NonZeroUsize,
    pacer: Option<Arc<Pacer>>,
    /// A setting of the environment that was refused: no layer is opened.
    refused_pace: Option<PaceError>,
    /// The merged file that was written last, and its proof: the id it was
    /// written with and the bytes that the writer gave.
    built: Mutex<Option<(PathBuf, SealProof)>>,
}

impl EngineFiles {
    /// The calls of the engine, which are async, run on a current-thread
    /// runtime that these files make for themselves, and not on the given one.
    /// In a runtime with workers the pool holds them, and they never come
    /// back: when the system then refuses the pool one more thread, a read
    /// waits for ever. The methods of [`LayerFiles`] block, so no task of a
    /// runtime may call them.
    ///
    /// The reads in flight and the cap are what [`Pace::from_env`] gives, so a
    /// helper process takes what its starter set with no code of its own. With
    /// a value that it refuses, no layer is opened and the error names the
    /// variable.
    pub fn new(_runtime: Handle) -> Self {
        let files = Self {
            runtime: OnceLock::new(),
            read_ahead_bytes: 0,
            reads_in_flight: READS_IN_FLIGHT,
            pacer: None,
            refused_pace: None,
            built: Mutex::new(None),
        };
        match Pace::from_env() {
            Ok(pace) => files.with_pace(pace),
            Err(error) => {
                let mut files = files;
                files.refused_pace = Some(error);
                files
            }
        }
    }

    /// Lets a build ask the kernel to read ahead in the files of the run, for
    /// each piece that starts less than `bytes` of the new file after the
    /// read of the copy. A piece is asked for whole, so `bytes` bounds where a
    /// piece starts and not how much is asked for. It is 0 unless set, and
    /// then a build asks for nothing. Reads ahead make a build faster and
    /// take time of the disk from others who use it, so measure on the kind
    /// of disk of the node before setting a value.
    #[must_use]
    pub fn with_read_ahead(mut self, bytes: u64) -> Self {
        self.read_ahead_bytes = bytes;
        self
    }

    /// How many reads a build and a compare each have out at once: 8 unless
    /// set, and with 1 they read on the caller's thread. Each read that is out
    /// has a thread of the runtime's blocking pool. A build also has this many
    /// copy buffers of 1 MiB.
    #[must_use]
    pub fn with_reads_in_flight(mut self, reads: NonZeroUsize) -> Self {
        self.reads_in_flight = reads;
        self
    }

    /// Caps the bytes a second that are read and written in the layer files,
    /// reads and writes together. There is no cap unless set.
    #[must_use]
    pub fn with_rate_cap(mut self, bytes_per_sec: NonZeroU64) -> Self {
        self.pacer = Some(Arc::new(Pacer::new(bytes_per_sec)));
        self
    }

    /// Sets the reads in flight and the cap, in place of what was set before,
    /// the environment's too.
    #[must_use]
    pub fn with_pace(mut self, pace: Pace) -> Self {
        self.reads_in_flight = pace.reads_in_flight();
        self.pacer = pace.bytes_per_second().map(|cap| Arc::new(Pacer::new(cap)));
        self.refused_pace = None;
        self
    }

    fn file(&self, file: File) -> Arc<dyn VirtualFile> {
        Arc::new(NodeFile {
            file,
            pacer: self.pacer.clone(),
            unsynced: AtomicUsize::new(0),
        })
    }
}

impl EngineFiles {
    /// Keeps what proves the merged file at `target`, for its compare.
    fn keep_proof(&self, target: &Path, id: Uuid, size: u64) -> Result<(), String> {
        let proof = SealProof::new(id, size).map_err(text)?;
        let mut built = self.built.lock().unwrap_or_else(PoisonError::into_inner);
        *built = Some((target.to_path_buf(), proof));
        Ok(())
    }

    /// The compare then opens the kept file as one that stands in for `ids`,
    /// and refuses it when the tag of its trailer names others.
    fn keep_stand_ins(&self, ids: StandIns) -> Result<(), String> {
        let mut built = self.built.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, proof)) = built.as_mut() {
            *proof = proof.with_stand_ins(ids).map_err(text)?;
        }
        Ok(())
    }

    fn proof_of(&self, target: &Path) -> Result<SealProof, String> {
        let built = self.built.lock().unwrap_or_else(PoisonError::into_inner);
        built
            .as_ref()
            .filter(|(path, _)| path == target)
            .map(|(_, proof)| *proof)
            .ok_or_else(|| {
                "these files did not write the merged file, so nothing proves it".to_owned()
            })
    }

    fn block_on<T>(&self, work: impl Future<Output = Result<T, String>>) -> Result<T, String> {
        let runtime = match self.runtime.get() {
            Some(runtime) => runtime,
            None => {
                let built = Builder::new_current_thread()
                    .build()
                    .map_err(|error| format!("cannot start a runtime: {error}"))?;
                self.runtime.get_or_init(|| built)
            }
        };
        runtime.block_on(work)
    }
}

impl Drop for EngineFiles {
    fn drop(&mut self) {
        // The drop of a runtime panics in a task; this does not.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A file of the node as the engine reads and writes it. The calls block the
/// thread: the helper is its own process and does one thing at a time.
pub(crate) struct NodeFile {
    pub(crate) file: File,
    pub(crate) pacer: Option<Arc<Pacer>>,
    /// The bytes written since the last sync.
    pub(crate) unsynced: AtomicUsize,
}

impl NodeFile {
    /// Asks the kernel to start to read the range, and does not wait for it.
    /// It is a hint: after an error the read that follows does all of it.
    fn will_read(&self, offset: u64, len: u64) {
        let (Ok(offset), Ok(len)) = (i64::try_from(offset), i64::try_from(len)) else {
            return;
        };
        #[cfg(test)]
        tests::asked_ahead(offset, len);
        #[cfg(target_os = "linux")]
        let _ = posix_fadvise(
            &self.file,
            offset,
            len,
            PosixFadviseAdvice::POSIX_FADV_WILLNEED,
        );
        #[cfg(not(target_os = "linux"))]
        let _ = (offset, len);
    }
}

/// Passes on the result of a sync of the data, which the tests count.
fn data_synced(result: io::Result<()>) -> io::Result<()> {
    #[cfg(test)]
    if result.is_ok() {
        tests::synced();
    }
    result
}

#[async_trait]
impl VirtualFile for NodeFile {
    async fn read_at(&self, offset: u64, len: usize) -> FileResult<Bytes> {
        let mut bytes = vec![0; len];
        self.pace(len);
        let read = read_up_to(&self.file, offset, &mut bytes)?;
        bytes.truncate(read);
        Ok(bytes.into())
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> FileResult<usize> {
        self.pace(dst.len());
        Ok(read_up_to(&self.file, offset, dst)?)
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> FileResult<usize> {
        #[cfg(test)]
        tests::before_write()?;
        self.pace(data.len());
        self.file.write_all_at(data, offset)?;
        let unsynced = self.unsynced.fetch_add(data.len(), Ordering::Relaxed) + data.len();
        #[cfg(test)]
        tests::wrote(data.len());
        if unsynced >= SYNC_EVERY {
            self.unsynced.store(0, Ordering::Relaxed);
            data_synced(self.file.sync_data())?;
        }
        #[cfg(test)]
        tests::left_unsynced(self.unsynced.load(Ordering::Relaxed));
        Ok(data.len())
    }

    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }

    async fn size(&self) -> FileResult<u64> {
        Ok(self.file.metadata()?.len())
    }

    async fn sync(&self) -> FileResult<()> {
        Ok(self.file.sync_all()?)
    }
}

impl NodeFile {
    fn pace(&self, bytes: usize) {
        if let Some(pacer) = &self.pacer {
            pacer.wait(bytes);
        }
    }
}

/// A file whose reads run on the blocking pool of the runtime, so that reads
/// that the engine has out at once are at the disk at once. The calls of a
/// [`NodeFile`] block the thread, so without this they are one after another.
struct Pooled {
    file: Arc<dyn VirtualFile>,
    /// One for all files of a step: how many reads may be out.
    permits: Arc<Semaphore>,
}

impl Pooled {
    /// The layers as a step with `depth` reads out reads them: with 1, the
    /// layers themselves.
    fn all(layers: &[SealedLayer], depth: usize) -> Vec<SealedLayer> {
        if depth == 1 {
            return layers.to_vec();
        }
        let permits = Arc::new(Semaphore::new(depth));
        let pooled = |layer: &SealedLayer| SealedLayer {
            file: Arc::new(Self {
                file: Arc::clone(&layer.file),
                permits: Arc::clone(&permits),
            }),
            proof: layer.proof,
        };
        layers.iter().map(pooled).collect()
    }
}

#[async_trait]
impl VirtualFile for Pooled {
    async fn read_at(&self, offset: u64, len: usize) -> FileResult<Bytes> {
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|error| FileError::from(io::Error::other(error)))?;
        let file = Arc::clone(&self.file);
        let runtime = Handle::current();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            runtime.block_on(file.read_at(offset, len))
        })
        .await
        .map_err(|error| {
            FileError::from(io::Error::other(format!("a read did not end: {error}")))
        })?
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> FileResult<usize> {
        let bytes = self.read_at(offset, dst.len()).await?;
        dst.get_mut(..bytes.len())
            .ok_or_else(|| FileError::from(io::Error::other("a read gave more than was asked")))?
            .copy_from_slice(&bytes);
        Ok(bytes.len())
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> FileResult<usize> {
        self.file.write_at(offset, data).await
    }

    fn as_any(&self) -> Option<&dyn Any> {
        self.file.as_any()
    }

    async fn size(&self) -> FileResult<u64> {
        self.file.size().await
    }

    async fn sync(&self) -> FileResult<()> {
        self.file.sync().await
    }
}

/// Reads until `dst` is full or the file ends.
fn read_up_to(file: &File, offset: u64, dst: &mut [u8]) -> io::Result<usize> {
    let mut read = 0;
    while let Some(rest) = dst.get_mut(read..).filter(|rest| !rest.is_empty()) {
        match file.read_at(rest, offset + read as u64) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(read)
}

/// Opens a regular file to read it. A symbolic link is not followed, and a
/// pipe does not make the open wait.
pub(crate) fn open_regular(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK).bits())
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("not a regular file"));
    }
    Ok(file)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// Adds to `ranges` the sectors below `end` that have a record in `index`, and
/// leaves them in order with no two that meet.
fn add_sectors(ranges: &mut Vec<(u64, u64)>, index: &ReadOnlyIndex, end: u64) {
    let below = index.iter().filter(|m| m.offset() < end);
    ranges.extend(below.map(|m| (m.offset(), m.end().min(end))));
    ranges.sort_unstable();
    ranges.dedup_by(|next, kept| {
        let meet = next.0 <= kept.1;
        if meet {
            kept.1 = kept.1.max(next.1);
        }
        meet
    });
}

/// The ranges of sectors that an index covers, and whether each reads as zero
/// by a record. Neighbors of one kind are one range. Sectors from `end` on are
/// left out.
fn covered(index: &ReadOnlyIndex, end: u64) -> Vec<(u64, u64, bool)> {
    let mut ranges: Vec<(u64, u64, bool)> = Vec::new();
    for mapping in index.iter().filter(|m| m.offset() < end) {
        let to = mapping.end().min(end);
        match ranges.last_mut() {
            Some((_, last, zeroed)) if *last == mapping.offset() && *zeroed == mapping.zeroed => {
                *last = to;
            }
            _ => ranges.push((mapping.offset(), to, mapping.zeroed)),
        }
    }
    ranges
}

/// Whether each record in the index of the sealed layer in `file`, as it lies
/// on the disk, ends at or before the sector `end`. An open cuts the index at
/// the virtual size, so an opened layer cannot tell. Only for a file that has
/// opened.
async fn records_end_by(file: &Arc<dyn VirtualFile>, end: u64) -> Result<bool, String> {
    const RECORD: usize = size_of::<DiskSegmentMapping>();
    let trailer = read_trailer(file).await?;
    let mut offset = trailer.index_offset.get();
    let mut left = trailer
        .index_size
        .get()
        .checked_mul(RECORD as u64)
        .ok_or("the index is too long")?;
    while left > 0 {
        let len = usize::try_from(left).map_or(CHUNK, |left| left.min(CHUNK));
        let bytes = file.read_at(offset, len).await.map_err(text)?;
        if bytes.len() != len {
            return Err("a read of the index ended early".to_owned());
        }
        for record in bytes.as_chunks::<RECORD>().0 {
            let record = DiskSegmentMapping::read_from_bytes(record)
                .map_err(|_| "a record of the index is short")?;
            let mapping = record.to_memory().map_err(text)?;
            // A record of length 0 only fills the index to a block.
            if mapping.length() > 0 && mapping.end() > end {
                return Ok(false);
            }
        }
        offset += len as u64;
        left -= len as u64;
    }
    Ok(true)
}

/// The trailer of the file as it is, with no check of it.
async fn read_trailer(file: &Arc<dyn VirtualFile>) -> Result<HeaderTrailer, String> {
    let size = file.size().await.map_err(text)?;
    let at = size
        .checked_sub(HeaderTrailer::SPACE)
        .ok_or("the file has no trailer")?;
    let block = file
        .read_at(at, size_of::<HeaderTrailer>())
        .await
        .map_err(text)?;
    HeaderTrailer::read_from_bytes(&block).map_err(|_| "the trailer is short".to_owned())
}

/// [`read_stand_ins`], but a user tag that is not one of stand-ins names none.
/// A tag that starts as one and does not parse is still an error.
pub(crate) async fn stand_ins_of(file: &Arc<dyn VirtualFile>) -> Result<Option<StandIns>, String> {
    match read_stand_ins(file).await {
        Err(error @ StandInError::Malformed { .. }) => {
            if read_trailer(file)
                .await?
                .user_tag
                .starts_with(STAND_IN_NAME)
            {
                Err(text(error))
            } else {
                Ok(None)
            }
        }
        read => read.map_err(text),
    }
}

/// Holds `bytes` of the disk for `file` and leaves its length.
fn hold(file: &File, bytes: u64) -> io::Result<HeldBuild> {
    let found = fstatvfs(file)?;
    // Asked first: a file system may take all it has before it says no.
    // The width of the two counts differs by platform; each widens to `u128`.
    let free =
        u128::from(found.blocks_available()).saturating_mul(u128::from(found.fragment_size()));
    let Ok(length) = i64::try_from(bytes) else {
        return Ok(HeldBuild::NoRoom);
    };
    if u128::from(bytes) > free {
        return Ok(HeldBuild::NoRoom);
    }
    #[cfg(target_os = "linux")]
    match fallocate(file, FallocateFlags::FALLOC_FL_KEEP_SIZE, 0, length) {
        Ok(()) => {}
        Err(Errno::ENOSPC | Errno::EDQUOT) => return Ok(HeldBuild::NoRoom),
        // A file system that cannot hold space: the build goes on without.
        Err(Errno::EOPNOTSUPP | Errno::ENOSYS) => {}
        Err(error) => return Err(error.into()),
    }
    #[cfg(not(target_os = "linux"))]
    let _ = length;
    Ok(HeldBuild::Built)
}

impl EngineFiles {
    /// [`LayerFiles::build`], with `bytes` held for the new file if given.
    fn write(
        &self,
        run: &[SealedLayer],
        target: &Path,
        named: &MergedIds<'_>,
        bytes: Option<u64>,
    ) -> Result<HeldBuild, String> {
        let Some(oldest) = run.first() else {
            return Err("the run has no layer".to_owned());
        };
        self.block_on(async {
            let parent = read_sealed_parent_uuid(&oldest.file).await.map_err(text)?;
            let lies_on_it = parent == named.under
                || parent.is_some_and(|parent| {
                    named.under.is_some() && named.under_stands_for.contains(&parent)
                });
            if !lies_on_it {
                return Err(format!(
                    "the oldest layer of the run names the parent {parent:?}, \
                     and the layer under the run is {:?}",
                    named.under
                ));
            }
            // Each layer above the oldest must lie on the one before it in the
            // run, by the rule that the engine opens a stack with.
            for (lower, upper) in run.iter().zip(run.iter().skip(1)) {
                let parent = read_sealed_parent_uuid(&upper.file).await.map_err(text)?;
                // The id of the file: whether it is the one of its record is
                // the engine's check, with its own error.
                let id = read_seal_proof(&lower.file).await.map_err(text)?.uuid();
                // The tag is read only for another id: the user tag of a
                // layer may hold other things than stand-ins.
                let lies_on_it = match parent {
                    Some(parent) if parent != id => stand_ins_of(&lower.file)
                        .await?
                        .is_some_and(|ids| ids.contains(parent)),
                    parent => parent.is_some(),
                };
                if !lies_on_it {
                    return Err(format!(
                        "a layer of the run names the parent {parent:?}, \
                         and the one before it in the run is {id}"
                    ));
                }
            }
            // The record's ids for the newest layer of the run must be the ones
            // that its own file names: with fewer, a layer above the merged one
            // would not open. The record has none of a layer fetched from the
            // store.
            let newest = run.last().ok_or("the run has no layer")?;
            if named.stands_for.first() != Some(&newest.proof.uuid()) {
                return Err(OTHER_STAND_INS.to_owned());
            }
            let written = stand_ins_of(&newest.file).await?;
            let rest = named.stands_for.get(1..).unwrap_or_default();
            let recorded = (!rest.is_empty()).then(|| StandIns::new(rest));
            if written != recorded.transpose().map_err(text)? {
                return Err(OTHER_STAND_INS.to_owned());
            }
            // Refused before the file is made: a set over the engine's most ids
            // cannot be written short, a layer above would not open.
            let ids = StandIns::new(named.stands_for).map_err(text)?;
            let tag = stand_in_tag(named.merged, &ids).map_err(text)?;
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(target)
                .map_err(text)?;
            if let Some(bytes) = bytes
                && hold(&file, bytes).map_err(text)? == HeldBuild::NoRoom
            {
                return Ok(HeldBuild::NoRoom);
            }
            let kept = file.try_clone().map_err(text)?;
            let file = self.file(file);
            // The copy reads the layers in the order of the new file, one
            // piece a call. Told ahead, the kernel reads many at once. With
            // a window of 0 the copy does not call this.
            let will_read = |layer: usize, offset: u64, len: u64| {
                let file = run.get(layer).and_then(|layer| layer.file.as_any());
                if let Some(file) = file.and_then(|file| file.downcast_ref::<NodeFile>()) {
                    file.will_read(offset, len);
                }
            };
            let ahead = self.read_ahead_bytes;
            let reads = CopyReads {
                in_flight: self.reads_in_flight,
                ahead_bytes: ahead,
                will_read: &will_read,
            };
            let run = Pooled::all(run, self.reads_in_flight.get());
            let written = write_merged_layer_in_flight(
                &run,
                &file,
                named.merged,
                named.under,
                Some(&tag),
                &reads,
            )
            .await
            .map_err(text)?;
            // Gives back what was held past the end of the file.
            if bytes.is_some() {
                let length = kept.metadata().map_err(text)?.len();
                kept.set_len(length).map_err(text)?;
            }
            self.keep_proof(target, named.merged, written)?;
            self.keep_stand_ins(ids)?;
            Ok(HeldBuild::Built)
        })
    }
}

impl EngineFiles {
    /// The piece list of the layer of `source`, made by reading all of it.
    fn list_of(&self, source: &SealedLayer) -> Result<PieceList, String> {
        self.block_on(async {
            let mut list = ListBuilder::default();
            let mut buffer = vec![0; CHUNK];
            let mut offset = 0;
            loop {
                let read = source
                    .file
                    .read_at_into(offset, &mut buffer)
                    .await
                    .map_err(text)?;
                if read == 0 {
                    let list = list.finish().map_err(text)?;
                    return Ok(list);
                }
                list.update(buffer.get(..read).unwrap_or_default())
                    .map_err(text)?;
                offset += read as u64;
            }
        })
    }
}

impl LayerFiles for EngineFiles {
    type Source = SealedLayer;

    fn open(&self, directory: &Path, layer: &SourceLayer) -> Result<Self::Source, String> {
        if let Some(error) = &self.refused_pace {
            return Err(error.to_string());
        }
        let name = layer.file.as_deref().ok_or(NO_STORE)?;
        let mut parts = Path::new(name).components();
        if !matches!(
            (parts.next(), parts.next()),
            (Some(Component::Normal(part)), None) if part == name
        ) {
            return Err("the name of its file is not a plain name".to_owned());
        }
        let source = open_regular(&directory.join(name)).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                NO_STORE.to_owned()
            } else {
                format!("cannot open its file: {error}")
            }
        })?;
        recorded_layer(self.file(source), layer.id, layer.size)
    }

    fn pace_read(&self, bytes: usize) {
        if let Some(pacer) = &self.pacer {
            pacer.wait(bytes);
        }
    }

    fn digest(&self, source: &Self::Source) -> Result<String, String> {
        self.block_on(async {
            let mut hasher = Sha256::new();
            let mut buffer = vec![0; CHUNK];
            let mut offset = 0;
            loop {
                let read = source
                    .file
                    .read_at_into(offset, &mut buffer)
                    .await
                    .map_err(text)?;
                if read == 0 {
                    return Ok(hex::encode(hasher.finalize()));
                }
                hasher.update(buffer.get(..read).unwrap_or_default());
                offset += read as u64;
            }
        })
    }

    fn list_sha256(&self, source: &Self::Source) -> Result<Option<String>, String> {
        Ok(Some(hex::encode(self.list_of(source)?.root())))
    }

    fn old_list_sha256(&self, source: &Self::Source) -> Result<Option<String>, String> {
        Ok(self.list_of(source)?.old_root().map(hex::encode))
    }

    fn virtual_size(&self, source: &Self::Source) -> Result<Option<u64>, String> {
        // A layer that cannot be read gives no size: the step that reads it
        // next says what is wrong with it.
        self.block_on(async {
            let Ok(layer) = open_layer(source.clone()).await else {
                return Ok(None);
            };
            Ok(layer.size().await.ok())
        })
    }

    fn plan(&self, run: &[Self::Source]) -> Result<u64, String> {
        self.block_on(async {
            let mut indexes = Vec::with_capacity(run.len());
            let mut first = None;
            for source in run {
                let layer = open_layer(source.clone()).await?;
                let size = layer.size().await.map_err(text)?;
                if size != *first.get_or_insert(size) {
                    return Err("the layers have different virtual sizes".to_owned());
                }
                indexes.push(layer.index_view().ok_or("a layer has no index")?);
            }
            let indexes: Vec<&ReadOnlyIndex> = indexes.iter().map(AsRef::as_ref).collect();
            let plan = plan_merge(&indexes, DATA_START_SECTOR).map_err(text)?;
            Ok(plan.mappings.len() as u64)
        })
    }

    /// The header and the trailer of the new file name it `merged`, and its
    /// parent `under`. The trailer of the run's oldest layer must name `under`
    /// as its parent, or the run does not lie on that layer and nothing is
    /// written. Its header is not asked: a layer sealed after a merge keeps the
    /// old parent there.
    fn build(
        &self,
        run: &[Self::Source],
        target: &Path,
        named: &MergedIds<'_>,
    ) -> Result<(), String> {
        self.write(run, target, named, None).map(drop)
    }

    fn build_held(
        &self,
        run: &[Self::Source],
        target: &Path,
        named: &MergedIds<'_>,
        bytes: u64,
    ) -> Result<HeldBuild, String> {
        self.write(run, target, named, Some(bytes))
    }

    /// Refuses first what no merge may give, from the index of each layer by
    /// itself: a virtual size of 0, a layer of the run or a merged layer of
    /// another virtual size, and a merged layer that does not have a record for
    /// exactly the sectors that have one in some layer of the run. Then it
    /// compares which sectors have a record, and of which kind, and then every
    /// byte of the virtual disk. The first is needed because a hole and a
    /// zeroed range read the same here, but not with layers under them.
    fn equals_run(&self, run: &[Self::Source], target: &Path) -> Result<bool, String> {
        let merged = SealedLayer {
            file: self.file(open_regular(target).map_err(text)?),
            proof: self.proof_of(target)?,
        };
        let depth = self.reads_in_flight.get();
        let files: Vec<_> = run.iter().cloned().chain([merged]).collect();
        let mut files = Pooled::all(&files, depth);
        self.block_on(async {
            let merged = files.pop().ok_or("no merged file")?;
            let mut size = None;
            let mut recorded = Vec::new();
            for source in &files {
                let layer = open_layer(source.clone()).await?;
                let own = layer.size().await.map_err(text)?;
                if own == 0 || own != *size.get_or_insert(own) {
                    return Ok(false);
                }
                let index = layer.index_view().ok_or("a layer has no index")?;
                add_sectors(&mut recorded, &index, own.div_ceil(512));
            }
            let size = size.ok_or("the run has no layer")?;
            // The oldest of a run names the layer under it, which is not here.
            let through_run = open_files_ro_unchecked(&files).await.map_err(text)?;
            let merged_file = Arc::clone(&merged.file);
            let merged = open_layer(merged).await?;
            // A source layer may hold records past the virtual size, which the
            // merge leaves out. The merged layer must hold none.
            if !records_end_by(&merged_file, size.div_ceil(512)).await? {
                return Ok(false);
            }
            // The engine reads the records of one call this many at a time.
            for file in [&through_run, &merged] {
                file.set_max_concurrent_segment_reads(depth).map_err(text)?;
            }
            if through_run.size().await.map_err(text)? != size
                || merged.size().await.map_err(text)? != size
            {
                return Ok(false);
            }
            let (Some(expected), Some(found)) = (through_run.index_view(), merged.index_view())
            else {
                return Err("a layer has no index".to_owned());
            };
            let mut merged_records = Vec::new();
            add_sectors(&mut merged_records, &found, u64::MAX);
            if merged_records != recorded {
                return Ok(false);
            }
            if covered(&expected, size.div_ceil(512)) != covered(&found, u64::MAX) {
                return Ok(false);
            }
            let mut expected = vec![0; CHUNK];
            let mut found = vec![0; CHUNK];
            let mut offset = 0;
            while offset < size {
                let len = usize::try_from(size - offset).map_or(CHUNK, |left| left.min(CHUNK));
                let (Some(expected), Some(found)) = (expected.get_mut(..len), found.get_mut(..len))
                else {
                    return Err("a read is longer than its buffer".to_owned());
                };
                let (read, other) = tokio::join!(
                    through_run.read_at_into(offset, expected),
                    merged.read_at_into(offset, found)
                );
                if read.map_err(text)? != len || other.map_err(text)? != len {
                    return Err("a read of the virtual disk ended early".to_owned());
                }
                if expected != found {
                    return Ok(false);
                }
                offset += len as u64;
            }
            Ok(true)
        })
    }
}
