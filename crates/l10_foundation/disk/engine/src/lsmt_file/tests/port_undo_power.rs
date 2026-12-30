//! Power cuts in `undo_unfinished_seal`, which is not in the source.
//!
//! The data file of these tests is two images: what the process reads (the cache, a real
//! file) and what the disk has. A write or a truncate changes the cache and waits in a
//! list. A `sync` moves the list to the disk. A power cut leaves the disk with any part of
//! the list, in pieces of 512 bytes; the end of the process leaves the cache.
//!
//! `port_seal_power.rs` cuts the power in a seal on the same model.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, assert_message, refused};
use super::port_readwrite_write::pattern;
use super::port_undo::undo_sync_error;
use super::sealed::layers_of;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::readwrite::forget_undo_mark;
use crate::lsmt_file::{
    LSMTFile, RwLayout, create_file_rw, open_files_ro, read_rw_parent_uuid, undo_unfinished_seal,
};
use crate::lsmt_index::format::HeaderTrailer;
use async_trait::async_trait;
use bytes::Bytes;
use std::fs;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes, IntoBytes};

const SIZE: usize = MIB as usize;
const LIMIT: Duration = Duration::from_secs(30);
const PIECE: usize = 512;
pub(super) const OLD: Uuid = Uuid::from_u128(1);
pub(super) const NEW: Uuid = Uuid::from_u128(2);
/// Where the block of the lower layers lies, which the upper never writes.
const LOWER_AT: u64 = 65536;

enum Op {
    Write(u64, Vec<u8>),
    Truncate(u64),
}

/// Which of the pieces that are not synced reach the disk.
#[derive(Clone, Copy, Debug)]
pub(super) enum Keep {
    Nothing,
    All,
    Only(usize),
    AllBut(usize),
}

impl Keep {
    fn keeps(self, piece: usize) -> bool {
        match self {
            Keep::Nothing => false,
            Keep::All => true,
            Keep::Only(one) => piece == one,
            Keep::AllBut(one) => piece != one,
        }
    }

    pub(super) fn all_of(pieces: usize) -> Vec<Keep> {
        let mut keeps = vec![Keep::Nothing, Keep::All];
        keeps.extend((0..pieces).flat_map(|one| [Keep::Only(one), Keep::AllBut(one)]));
        keeps
    }
}

fn put_piece(disk: &mut Vec<u8>, at: u64, bytes: &[u8]) {
    let at = usize::try_from(at).unwrap();
    if disk.len() < at + bytes.len() {
        disk.resize(at + bytes.len(), 0);
    }
    disk[at..at + bytes.len()].copy_from_slice(bytes);
}

/// The disk with the pieces of `pending` that `keep` names, in the order of the calls.
fn landed(disk: &[u8], pending: &[Op], keep: Keep) -> Vec<u8> {
    let mut disk = disk.to_vec();
    let mut piece = 0;
    for op in pending {
        match op {
            Op::Write(offset, data) => {
                for (number, part) in data.chunks(PIECE).enumerate() {
                    if keep.keeps(piece) {
                        put_piece(&mut disk, offset + (number * PIECE) as u64, part);
                    }
                    piece += 1;
                }
            }
            Op::Truncate(len) => {
                if keep.keeps(piece) {
                    disk.resize(usize::try_from(*len).unwrap(), 0);
                }
                piece += 1;
            }
        }
    }
    disk
}

pub(super) struct PowerCutFile {
    cache: Arc<LocalFile>,
    disk: parking_lot::Mutex<Vec<u8>>,
    pending: parking_lot::Mutex<Vec<Op>>,
    /// The writes, truncates and syncs so far, and the first one that is not made: the
    /// process stops there.
    calls: AtomicUsize,
    dies_at: AtomicUsize,
    /// The syncs so far, the one that fails, and what of the list it still puts on the
    /// disk.
    syncs: AtomicUsize,
    failing_sync: AtomicUsize,
    kept_by_failure: parking_lot::Mutex<Keep>,
}

impl PowerCutFile {
    /// Over `cache`, whose bytes are on the disk.
    pub(super) fn new(cache: Arc<LocalFile>, path: &std::path::Path) -> Arc<Self> {
        Arc::new(Self {
            cache,
            disk: parking_lot::Mutex::new(fs::read(path).unwrap()),
            pending: parking_lot::Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
            dies_at: AtomicUsize::new(usize::MAX),
            syncs: AtomicUsize::new(0),
            failing_sync: AtomicUsize::new(usize::MAX),
            kept_by_failure: parking_lot::Mutex::new(Keep::Nothing),
        })
    }

    /// The `call`th write, truncate or sync from now on and all after it are not made.
    pub(super) fn dies_at(&self, call: usize) {
        self.calls.store(0, Ordering::SeqCst);
        self.dies_at.store(call, Ordering::SeqCst);
    }

    /// The `sync`th sync from now on fails, with `keep` of the list on the disk.
    pub(super) fn fail_sync(&self, sync: usize, keep: Keep) {
        self.syncs.store(0, Ordering::SeqCst);
        self.failing_sync.store(sync, Ordering::SeqCst);
        *self.kept_by_failure.lock() = keep;
    }

    fn lives(&self) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) >= self.dies_at.load(Ordering::SeqCst) {
            bail!("the process stopped");
        }
        Ok(())
    }

    /// The writes, truncates and syncs since `dies_at`.
    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// The number of pieces that are not synced.
    pub(super) fn pieces(&self) -> usize {
        self.pending
            .lock()
            .iter()
            .map(|op| match op {
                Op::Write(_, data) => data.len().div_ceil(PIECE),
                Op::Truncate(_) => 1,
            })
            .sum()
    }

    /// The bytes of the disk after a power cut that keeps `keep`.
    pub(super) fn power_cut(&self, keep: Keep) -> Vec<u8> {
        landed(&self.disk.lock(), &self.pending.lock(), keep)
    }
}

#[async_trait]
impl VirtualFile for PowerCutFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.cache.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.lives()?;
        let written = self.cache.write_at(offset, data).await?;
        self.pending
            .lock()
            .push(Op::Write(offset, data[..written].to_vec()));
        Ok(written)
    }

    async fn size(&self) -> Result<u64> {
        self.cache.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.lives()?;
        self.cache.truncate(size).await?;
        self.pending.lock().push(Op::Truncate(size));
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        self.lives()?;
        let fails =
            self.syncs.fetch_add(1, Ordering::SeqCst) == self.failing_sync.load(Ordering::SeqCst);
        let keep = if fails {
            *self.kept_by_failure.lock()
        } else {
            Keep::All
        };
        let after = self.power_cut(keep);
        *self.disk.lock() = after;
        self.pending.lock().clear();
        if fails {
            bail!("the sync failed");
        }
        Ok(())
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.cache.preallocate(offset, len).await
    }

    async fn wait_for_pool_writes(&self) {
        self.cache.wait_for_pool_writes().await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    Plain(RwLayout),
    /// A hybrid upper whose data file is preallocated to this many bytes.
    Preallocated(u64),
}

/// More than the sealed layer has: the seal cuts a tail, and the undo makes the file long
/// again.
pub(super) const LONG_TAIL: Shape = Shape::Preallocated(65536);
/// Where the sealed layer ends: the seal cuts nothing, and the undo blanks its trailer.
pub(super) const EXACT_TAIL: Shape = Shape::Preallocated(20480);

pub(super) const SHAPES: [Shape; 5] = [
    Shape::Plain(RwLayout::LogStructured),
    Shape::Plain(RwLayout::HybridLogStructured),
    Shape::Plain(RwLayout::Sparse),
    LONG_TAIL,
    EXACT_TAIL,
];

/// A write file over `OLD` with two written blocks, after its `sync_for_undo`.
pub(super) struct Written {
    pub(super) upper: Upper,
    pub(super) data: Arc<PowerCutFile>,
    pub(super) file: LSMTFile,
    pub(super) data_len: u64,
    pub(super) index_len: Option<u64>,
    pub(super) image: Vec<u8>,
}

pub(super) async fn written(shape: Shape) -> Written {
    let layout = match shape {
        Shape::Plain(layout) => layout,
        Shape::Preallocated(_) => RwLayout::HybridLogStructured,
    };
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.parent_uuid = Some(OLD);
    create_file_rw(info).await.unwrap();
    let data = PowerCutFile::new(upper.data.clone(), &upper.data_path());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    if let Shape::Preallocated(end) = shape {
        file.set_prealloc_chunk_size(end - 4096);
    }
    let mut image = vec![0; SIZE];
    for (at, seed) in [(0, 1), (8192, 2)] {
        let block = pattern(4096, seed);
        file.write_at(at as u64, &block).await.unwrap();
        image[at..at + 4096].copy_from_slice(&block);
    }
    let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
    // The writes above went to the file before its last sync.
    let synced = fs::read(upper.data_path()).unwrap();
    *data.disk.lock() = synced;
    data.pending.lock().clear();
    Written {
        upper,
        data,
        file,
        data_len,
        index_len,
        image,
    }
}

/// A lower layer of one block, which reads the same under either uuid.
pub(super) fn lower(dir: &tempfile::TempDir, uuid: Uuid) -> Arc<LocalFile> {
    write_layer(dir, &uuid.to_string(), MIB, &[(LOWER_AT, 9)], uuid, None)
}

pub(super) async fn parent_of(upper: &Upper) -> Option<Uuid> {
    let data: Arc<dyn VirtualFile> = upper.data.clone();
    read_rw_parent_uuid(&data).await.unwrap()
}

/// Whether the file at `upper` opens as a layer over `lower`, and then reads as the whole
/// layer.
pub(super) async fn opens_sealed_over(upper: &Upper, parent: Uuid, image: &[u8]) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let files: [Arc<dyn VirtualFile>; 2] = [lower(&dir, parent), upper.data.clone()];
    let Ok(stack) = open_files_ro(&layers_of(&files).await).await else {
        return false;
    };
    let mut expected = image.to_vec();
    let at = usize::try_from(LOWER_AT).unwrap();
    expected[at..at + 4096].fill(9);
    assert!(stack.read_at(0, SIZE).await.unwrap() == expected);
    true
}

/// The write file takes writes: it names the old parent and has every write.
async fn assert_written_file(upper: &Upper, image: &[u8], about: &str) {
    assert_eq!(parent_of(upper).await, Some(OLD), "{about}");
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.read_at(0, SIZE).await.unwrap() == image, "{about}");
}

pub(super) async fn undo(w: &Written, data: Arc<dyn VirtualFile>) -> Result<bool> {
    let index = Some(w.upper.index.clone() as Arc<dyn VirtualFile>);
    undo_unfinished_seal(data, index, w.data_len, w.index_len).await
}

/// What a new process finds in `state`, and what it gets from an undo.
pub(super) async fn check_state(w: &Written, state: &[u8], new: Uuid, about: &str) {
    forget_undo_mark(w.upper.uuid);
    fs::write(w.upper.data_path(), state).unwrap();
    // A writable open refuses, or gives the old parent with all writes.
    if w.upper.open(vec![]).await.is_ok() {
        assert_written_file(&w.upper, &w.image, about).await;
    }
    fs::write(w.upper.data_path(), state).unwrap();
    // A sealed open refuses, or gives the whole new layer.
    opens_sealed_over(&w.upper, new, &w.image).await;

    undo(w, w.upper.data.clone())
        .await
        .unwrap_or_else(|error| panic!("{about}: {error:#}"));
    assert_written_file(&w.upper, &w.image, about).await;
    // The file seals again, onto the old layers.
    let file = w.upper.open(vec![]).await.unwrap();
    file.close_seal().await.unwrap();
    drop(file);
    assert!(
        opens_sealed_over(&w.upper, OLD, &w.image).await,
        "{about}: the file does not seal again"
    );
}

/// Every power cut at this moment.
pub(super) async fn check_power_cuts(w: &Written, new: Uuid, about: &str) {
    for keep in Keep::all_of(w.data.pieces()) {
        let state = w.data.power_cut(keep);
        check_state(w, &state, new, &format!("{about} {keep:?}")).await;
    }
}

/// Seals the write file onto one lower layer with the uuid `parent`.
pub(super) async fn seal_onto(w: &Written, parent: Uuid) -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let files: [Arc<dyn VirtualFile>; 1] = [lower(&dir, parent)];
    let lowers = open_files_ro(&layers_of(&files).await).await.unwrap();
    w.file.close_seal_onto(&lowers, parent).await.map(drop)
}

fn patched_parent(block: &mut [u8], parent: Uuid) {
    let (mut header, _) = HeaderTrailer::read_from_prefix(block).unwrap();
    header.parent_uuid = [0; 37];
    header.parent_uuid[..36].copy_from_slice(parent.hyphenated().to_string().as_bytes());
    block[..size_of::<HeaderTrailer>()].copy_from_slice(header.as_bytes());
}

/// A sealed write file whose header and trailer name `NEW`, all of it on the disk.
async fn sealed_onto_new(shape: Shape) -> Written {
    let w = written(shape).await;
    seal_onto(&w, NEW).await.unwrap();
    assert_eq!(parent_of(&w.upper).await, Some(NEW));
    w
}

/// The calls of an undo on the data file that change something, before the one that its
/// process does not make.
async fn stopped_undo(shape: Shape, call: usize) -> Option<Written> {
    let w = sealed_onto_new(shape).await;
    w.data.dies_at(call);
    let answer = undo(&w, w.data.clone()).await;
    answer.is_err().then_some(w)
}

/// The header block of `state` with a parent of which a part is old and a part new, and
/// with no header at all.
pub(super) fn torn_headers(state: &[u8]) -> [(&'static str, Vec<u8>); 2] {
    let mut mixed = state.to_vec();
    // The last digit of the old parent over the new one: a third uuid.
    patched_parent(&mut mixed[..4096], Uuid::from_u128(3));
    let mut unreadable = state.to_vec();
    unreadable[..PIECE].fill(0xa5);
    [("mixed", mixed), ("unreadable", unreadable)]
}

/// Cuts 9 to 11: at every call of an undo of a file whose header names the new parent.
#[tokio::test]
async fn a_power_cut_at_any_call_of_an_undo_leaves_the_old_parent_or_a_refusal() {
    for shape in SHAPES {
        let mut calls = 0;
        while let Some(w) = stopped_undo(shape, calls).await {
            let about = format!("{shape:?}, stopped at call {calls}");
            check_power_cuts(&w, NEW, &about).await;
            calls += 1;
        }
        // The header, its sync, the cut or the blank, and the sync at the end.
        assert!(calls >= 4, "{shape:?}: {calls}");
    }
}

/// Cut 9, with the header torn inside its sector: the trailer of the seal is still there.
#[tokio::test]
async fn an_undo_mends_a_torn_header() {
    for shape in SHAPES {
        // The process stops at the sync of the header.
        let w = stopped_undo(shape, 1).await.unwrap();
        for (name, state) in torn_headers(&w.data.power_cut(Keep::Nothing)) {
            check_state(&w, &state, NEW, &format!("{shape:?} {name}")).await;
        }
    }
}

/// Cut 12: the undo ended, its owner drops the record, and the file takes writes.
#[tokio::test]
async fn after_an_undo_a_power_cut_leaves_a_file_that_takes_writes() {
    for shape in SHAPES {
        let w = sealed_onto_new(shape).await;
        assert!(undo(&w, w.data.clone()).await.unwrap(), "{shape:?}");
        let state = w.data.power_cut(Keep::Nothing);
        fs::write(w.upper.data_path(), &state).unwrap();
        assert!(!undo(&w, w.upper.data.clone()).await.unwrap(), "{shape:?}");
        // This open must succeed: the owner has dropped the record.
        assert_written_file(&w.upper, &w.image, &format!("{shape:?}")).await;
    }
}

/// The sync of the header fails and the disk has the header of the seal all the same, while
/// the cache reads the old parent: the next undo writes the header although it reads right.
#[tokio::test]
async fn an_undo_writes_a_header_that_already_reads_as_the_old_one() {
    for shape in SHAPES {
        let w = sealed_onto_new(shape).await;
        w.data.fail_sync(0, Keep::Nothing);
        let error = refused(undo(&w, w.data.clone()).await);
        assert_eq!(
            undo_sync_error(&error).unwrap().to_string(),
            "the sync of the header in undo_unfinished_seal failed: the change may not be on \
             the disk",
            "{shape:?}"
        );
        assert!(undo_sync_error(&refused(undo(&w, w.data.clone()).await)).is_some());
        // The process ends; the cache stays.
        forget_undo_mark(w.upper.uuid);
        assert_eq!(parent_of(&w.upper).await, Some(OLD), "{shape:?}");
        assert!(undo(&w, w.data.clone()).await.is_ok(), "{shape:?}");
        let state = w.data.power_cut(Keep::Nothing);
        fs::write(w.upper.data_path(), &state).unwrap();
        assert_written_file(&w.upper, &w.image, &format!("{shape:?}")).await;
    }
}

#[tokio::test]
async fn a_failed_write_of_the_header_is_undone_in_a_new_process() {
    let w = sealed_onto_new(Shape::Plain(RwLayout::LogStructured)).await;
    w.data.dies_at(0);
    let error = refused(undo(&w, w.data.clone()).await);
    assert!(undo_sync_error(&error).is_none());
    assert!(undo_sync_error(&refused(undo(&w, w.upper.data.clone()).await)).is_some());
    forget_undo_mark(w.upper.uuid);
    assert!(undo(&w, w.upper.data.clone()).await.unwrap());
    assert_written_file(&w.upper, &w.image, "after a failed write").await;
}

/// A header that is no header is made again from the index file only where the file ends
/// in a trailer of this upper: an older copy of the upper has the same index header.
#[tokio::test]
async fn a_header_is_made_again_only_under_a_trailer_of_this_upper() {
    type Change = fn(&mut HeaderTrailer);
    let changes: [(&str, Option<Change>); 6] = [
        (
            "an index before the data",
            Some(|t| t.index_offset = U64::new(4096)),
        ),
        (
            "an index past the length",
            Some(|t| t.index_offset = U64::new(1 << 30)),
        ),
        ("another layout", Some(HeaderTrailer::set_hybrid_rw)),
        (
            "another virtual size",
            Some(|t| t.virtual_size = U64::new(MIB * 2)),
        ),
        ("another uuid", Some(|t| t.uuid[0] ^= 1)),
        ("no trailer", None),
    ];
    for (name, change) in changes {
        let w = sealed_onto_new(Shape::Plain(RwLayout::LogStructured)).await;
        let mut bytes = fs::read(w.upper.data_path()).unwrap();
        let end = bytes.len() - 4096;
        match change {
            Some(change) => {
                let (mut trailer, _) = HeaderTrailer::read_from_prefix(&bytes[end..]).unwrap();
                change(&mut trailer);
                bytes[end..end + size_of::<HeaderTrailer>()].copy_from_slice(trailer.as_bytes());
            }
            None => bytes[end..].fill(0),
        }
        refused_with_no_header(&w, bytes, name).await;
    }
    // A file with a block after its trailer, as no seal leaves it.
    let w = sealed_onto_new(Shape::Plain(RwLayout::LogStructured)).await;
    let mut bytes = fs::read(w.upper.data_path()).unwrap();
    let end = bytes.len();
    bytes.extend_from_within(end - 4096..);
    bytes[end - 4096..end].fill(0);
    refused_with_no_header(&w, bytes, "a trailer that does not end its layer").await;
}

async fn refused_with_no_header(w: &Written, mut bytes: Vec<u8>, name: &str) {
    bytes[..PIECE].fill(0);
    fs::write(w.upper.data_path(), &bytes).unwrap();
    let error = refused(undo(w, w.upper.data.clone()).await);
    assert_message(
        &error,
        "undo_unfinished_seal refused: the header of the data file is not valid",
    );
    assert!(fs::read(w.upper.data_path()).unwrap() == bytes, "{name}");
}
