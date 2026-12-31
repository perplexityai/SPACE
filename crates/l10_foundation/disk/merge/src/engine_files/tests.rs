//! The real steps on layer files. Every source layer is made by the seal of a
//! write file, and the helper's own steps run around them.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::os::unix::fs::{FileExt as _, symlink};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;

use nix::errno::Errno;
use nix::sys::signal::{Signal, raise};
use pplx_space_disk_engine::lsmt_file::backend::local::LocalFile;
use pplx_space_disk_engine::lsmt_file::error::{FileError, Result as FileResult};
use pplx_space_disk_engine::lsmt_file::io::virtual_file::VirtualFile;
use pplx_space_disk_engine::lsmt_file::merge::plan_merge;
use pplx_space_disk_engine::lsmt_file::{
    LSMTReadOnlyFile, LayerInfo, SealedLayer, StandIns, create_file_rw, open_file_rw,
    open_files_ro_unchecked, read_seal_proof, read_sealed_parent_uuid, stack_files, stand_in_tag,
};
use pplx_space_disk_engine::lsmt_index::format::{
    DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET,
};
use pplx_space_disk_engine::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use tempfile::TempDir;
use tokio::runtime::Runtime;
use uuid::Uuid;
use zerocopy::little_endian::U64;
use zerocopy::{FromBytes as _, IntoBytes as _};

use super::{EngineFiles, open_layer};
use crate::HeldBuild;
use crate::act::Outcome;
use crate::helper::sync_and_drop_cache;
use crate::pace::{MIB_PER_SECOND_VAR, Pace, READS_IN_FLIGHT_VAR};
use crate::{
    Act as JobAct, ActKind, BuildOutcome, BuildRequest, Config, Decision, Done, HelperGate,
    LayerFiles, LayerIds, LeastGain, ListLayer, MergedIds, RegisterOutcome, Settings, SourceLayer,
    TakeUp, UploadOutcome, VolumeMerge, build_outcome, merged_file_name, merged_temporary_name,
    run_helper,
};

#[derive(Clone, Copy)]
enum Stop {
    Error(Errno),
    Kill,
}

thread_local! {
    /// Stops the write of the merged file that comes after this many.
    static WRITE_STOP: Cell<Option<(u32, Stop)>> = const { Cell::new(None) };
}

thread_local! {
    /// The offset and the length of each range that a build asked for ahead.
    static ASKED_AHEAD: RefCell<Vec<(i64, i64)>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn asked_ahead(offset: i64, len: i64) {
    ASKED_AHEAD.with_borrow_mut(|asked| asked.push((offset, len)));
}

thread_local! {
    static MOST_UNSYNCED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The bytes that the next sync would have to write. The time of a sync on a
/// slow disk grows with them.
pub(super) fn left_unsynced(bytes: usize) {
    MOST_UNSYNCED.set(MOST_UNSYNCED.get().max(bytes));
}

thread_local! {
    /// The bytes written since the last sync that was made, and their most.
    /// Counted apart from the file's own count, which a sync need not follow.
    static BETWEEN_SYNCS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

pub(super) fn wrote(bytes: usize) {
    let (since, most) = BETWEEN_SYNCS.get();
    BETWEEN_SYNCS.set((since + bytes, most.max(since + bytes)));
}

pub(super) fn synced() {
    BETWEEN_SYNCS.set((0, BETWEEN_SYNCS.get().1));
}

pub(super) fn before_write() -> FileResult<()> {
    match WRITE_STOP.get() {
        Some((0, Stop::Error(errno))) => {
            Err(FileError::from(io::Error::from_raw_os_error(errno as i32)))
        }
        Some((0, Stop::Kill)) => {
            kill();
            Ok(())
        }
        Some((left, stop)) => {
            WRITE_STOP.set(Some((left - 1, stop)));
            Ok(())
        }
        None => Ok(()),
    }
}

/// A merged layer with no layer under its run. `stands_for` starts with the id
/// of the newest layer of the run.
fn bottom(merged: Uuid, stands_for: &[Uuid]) -> MergedIds<'_> {
    MergedIds {
        merged,
        under: None,
        under_stands_for: &[],
        stands_for,
    }
}

fn kill() {
    raise(Signal::SIGKILL).unwrap();
}

/// What one layer holds, in sectors of 512 bytes.
#[derive(Default, Clone)]
struct Layer {
    /// The offset, the length and the byte of each write.
    writes: Vec<(u64, u64, u8)>,
    /// The offset and the length of each range that a record makes zero.
    zeros: Vec<(u64, u32)>,
    /// The user tag of the file. Empty for a tag of zeros.
    tag: Vec<u8>,
}

fn layer(writes: &[(u64, u64, u8)], zeros: &[(u64, u32)]) -> Layer {
    Layer {
        writes: writes.to_vec(),
        zeros: zeros.to_vec(),
        tag: Vec::new(),
    }
}

fn local(path: &Path) -> Arc<dyn VirtualFile> {
    Arc::new(LocalFile::open_rw(path, true).unwrap())
}

fn layer_id(place: usize) -> Uuid {
    Uuid::from_u128(1000 + place as u128)
}

/// A layer for a test to read back, with its proof taken from its own file.
/// The helper takes its proofs from the record.
async fn proven(file: Arc<dyn VirtualFile>) -> Result<SealedLayer, String> {
    let proof = read_seal_proof(&file)
        .await
        .map_err(|error| error.to_string())?;
    Ok(SealedLayer { file, proof })
}

/// The open that compares no parent, with each proof read from its own file.
async fn open_files_ro(files: &[Arc<dyn VirtualFile>]) -> Result<LSMTReadOnlyFile, String> {
    let mut layers = Vec::with_capacity(files.len());
    for file in files {
        layers.push(proven(file.clone()).await?);
    }
    open_files_ro_unchecked(&layers)
        .await
        .map_err(|error| error.to_string())
}

/// A volume directory with a list of sealed layers, the oldest first. Each
/// layer names the one under it as its parent.
struct Volume {
    directory: PathBuf,
    /// Removes the directory at the end, unless another process made it.
    _made: Option<TempDir>,
    runtime: Runtime,
    virtual_size: u64,
    /// The plain name of the file of each layer of the list.
    list: Vec<String>,
    /// What each merged file of the list answers to, as a record has it.
    stands: std::collections::BTreeMap<String, Vec<Uuid>>,
}

impl Volume {
    fn new(virtual_size: u64, layers: &[Layer]) -> Self {
        let made = tempfile::tempdir().unwrap();
        let mut volume = Self::at(made.path().to_owned(), virtual_size);
        volume._made = Some(made);
        for (place, layer) in layers.iter().enumerate() {
            let name = format!("{place}.layer");
            let parent = place.checked_sub(1).map(layer_id);
            volume.seal(&name, layer_id(place), parent, virtual_size, layer);
            volume.list.push(name);
        }
        volume
    }

    fn at(directory: PathBuf, virtual_size: u64) -> Self {
        Self {
            directory,
            _made: None,
            runtime: tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
            virtual_size,
            list: Vec::new(),
            stands: std::collections::BTreeMap::new(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }

    fn seal(&self, name: &str, uuid: Uuid, parent: Option<Uuid>, size: u64, layer: &Layer) {
        let index_path = self.path(&format!("{name}.index"));
        self.runtime.block_on(async {
            let data = local(&self.path(name));
            let index = local(&index_path);
            let mut info = LayerInfo::new(data.clone(), Some(index.clone()), size);
            info.uuid = uuid;
            info.parent_uuid = parent;
            info.user_tag = (!layer.tag.is_empty()).then(|| layer.tag.clone());
            let mut file = create_file_rw(info).await.unwrap();
            for &(offset, length, byte) in &layer.writes {
                let mut bytes = vec![byte; usize::try_from(length).unwrap() * 512];
                for (n, sector) in bytes.chunks_mut(512).enumerate() {
                    sector[..8].copy_from_slice(&(offset + n as u64).to_le_bytes());
                }
                file.write_at(offset * 512, &bytes).await.unwrap();
            }
            // A write file has no call that makes a range zero, so the records
            // go to the end of its index file, and it is opened again.
            if !layer.zeros.is_empty() {
                file.sync().await.unwrap();
                drop(file);
                let mut records = fs::OpenOptions::new()
                    .append(true)
                    .open(&index_path)
                    .unwrap();
                for &(offset, length) in &layer.zeros {
                    let zero = SegmentMapping::new(offset, length, NO_PHYSICAL_OFFSET, true, 0);
                    let record = DiskSegmentMapping::from_memory(&zero).unwrap();
                    records.write_all(record.as_bytes()).unwrap();
                }
                file = open_file_rw(data, Some(index)).await.unwrap();
            }
            file.close_seal().await.unwrap();
        });
        fs::remove_file(index_path).unwrap();
    }

    fn digest_of(&self, name: &str) -> String {
        sha(&fs::read(self.path(name)).unwrap())
    }

    /// A request to merge the layers of `run`, as merged layer `number`.
    fn request(&self, run: std::ops::Range<usize>, number: u128) -> BuildRequest {
        let merged = Uuid::from_u128(number);
        let newest = self.header_ids(&self.list[run.end - 1], 0).0;
        BuildRequest {
            name_by_piece_list: false,
            under_stands_for: Vec::new(),
            stands_for: std::iter::once(newest)
                .chain(
                    self.stands
                        .get(&self.list[run.end - 1])
                        .into_iter()
                        .flatten()
                        .copied(),
                )
                .collect(),
            directory: self.directory.clone(),
            run: run
                .clone()
                .map(|place| SourceLayer {
                    id: self.header_ids(&self.list[place], 0).0,
                    size: fs::metadata(self.path(&self.list[place])).unwrap().len(),
                    mappings: Some(1),
                    digest: Some(self.digest_of(&self.list[place])),
                    file: Some(self.list[place].clone()),
                    key: None,
                })
                .collect(),
            merged,
            file: merged_file_name(merged),
            under: run
                .start
                .checked_sub(1)
                .map(|place| self.header_ids(&self.list[place], 0).0),
            least_gain: None,
        }
    }

    /// The id and the parent id that a layer file names, at byte `at`.
    fn header_ids(&self, name: &str, at: usize) -> (Uuid, Option<Uuid>) {
        let bytes = fs::read(self.path(name)).unwrap();
        let (header, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
        let read = |field: &[u8]| {
            let text = field.split(|byte| *byte == 0).next().unwrap();
            (!text.is_empty()).then(|| Uuid::try_parse(std::str::from_utf8(text).unwrap()).unwrap())
        };
        let (uuid, parent) = (header.uuid, header.parent_uuid);
        (read(&uuid).unwrap(), read(&parent))
    }

    fn helper<L: LayerFiles>(&self, request: &BuildRequest, files: &L) -> BuildOutcome {
        let mut answer = Vec::new();
        let code = run_helper(request, files, &mut answer);
        build_outcome(Some(code), &answer)
    }

    fn engine(&self) -> EngineFiles {
        EngineFiles::new(self.runtime.handle().clone())
    }

    /// Merges `run` and puts the merged layer in its place in the list.
    /// Merges a run whose layers are named by their piece lists.
    fn merge_list_named(&mut self, run: std::ops::Range<usize>, number: u128) {
        let mut request = self.request(run.clone(), number);
        for (layer, name) in request.run.iter_mut().zip(&self.list[run.clone()]) {
            layer.digest = Some(crate::layer_list_sha256(&self.path(name)).unwrap());
        }
        let outcome = self.helper(&request, &self.engine());
        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
        self.stands.insert(request.file.clone(), request.stands_for);
        self.list.splice(run, [request.file]);
    }

    fn merge(&mut self, run: std::ops::Range<usize>, number: u128) {
        self.merge_with(&self.engine(), run, number);
    }

    fn merge_with(&mut self, engine: &EngineFiles, run: std::ops::Range<usize>, number: u128) {
        let request = self.request(run.clone(), number);
        let outcome = self.helper(&request, engine);
        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
        self.stands.insert(request.file.clone(), request.stands_for);
        self.list.splice(run, [request.file]);
    }

    /// The virtual disk through the list, opened with a new write file on top
    /// and with the order of the layers checked.
    fn read(&self) -> Vec<u8> {
        let files: Vec<_> = self
            .list
            .iter()
            .map(|name| local(&self.path(name)))
            .collect();
        let top = tempfile::tempdir().unwrap();
        self.runtime.block_on(async {
            let lower = open_files_ro(&files).await.unwrap();
            let newest = lower.get_uuid(0).unwrap();
            let mut info = LayerInfo::new(
                local(&top.path().join("data")),
                Some(local(&top.path().join("index"))),
                self.virtual_size,
            );
            info.parent_uuid = Some(newest);
            let upper = create_file_rw(info).await.unwrap();
            let stack = stack_files(upper, &lower).await.unwrap();
            let mut disk = vec![1; usize::try_from(self.virtual_size).unwrap()];
            let read = stack.read_at_into(0, &mut disk).await.unwrap();
            assert_eq!(read, disk.len());
            disk
        })
    }

    /// The bytes of the files of the list.
    fn files(&self) -> Vec<Vec<u8>> {
        self.list
            .iter()
            .map(|name| fs::read(self.path(name)).unwrap())
            .collect()
    }
}

/// Three and a bit MiB, so the last read of a compare is short.
const SIZE: u64 = 3 * 1024 * 1024 + 3 * 512;
const LAST: u64 = SIZE / 512 - 1;

/// A base, three layers to merge and one above. Sector 0 is in several layers,
/// a zeroed range lies over data of the base and of the run, and there are
/// holes.
fn layers() -> Vec<Layer> {
    vec![
        layer(&[(0, 64, 1), (4000, 8, 1)], &[]),
        layer(&[(0, 16, 2), (100, 8, 2), (LAST, 1, 2)], &[]),
        layer(&[(0, 8, 3), (2040, 16, 3)], &[(32, 8)]),
        layer(&[(0, 4, 4)], &[(100, 4), (4000, 8), (5000, 3)]),
        layer(&[(12, 2, 5)], &[]),
    ]
}

/// The real files of a merged run say which cut layers it covers: those of the
/// run, and no layer that a go-back cut off above it.
#[test]
fn a_cut_chain_is_followed_by_the_headers_of_its_files() {
    let mut volume = Volume::new(SIZE, &layers());
    let request = volume.request(2..5, 9);
    let outcome = volume.helper(&request, &volume.engine());
    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
    volume.list.splice(2..5, [request.file]);
    volume.seal(
        "gone.layer",
        layer_id(7),
        Some(layer_id(4)),
        SIZE,
        &layers()[0],
    );
    let paths: Vec<PathBuf> = ["1.layer", "2.layer", "3.layer", "4.layer", "gone.layer"]
        .iter()
        .map(|name| volume.path(name))
        .collect();
    let ids = [1, 2, 3, 4, 7].map(layer_id);
    let file = |at: usize| crate::LayerFile {
        id: ids[at],
        file: &paths[at],
    };
    let merged_path = volume.path(&volume.list[2]);
    let merged = crate::LayerFile {
        id: Uuid::from_u128(9),
        file: &merged_path,
    };
    let covered = || {
        let cuts = [file(1), file(2), file(3), file(4)];
        crate::covered_cuts(merged, &[file(0), merged], &cuts)
    };

    assert_eq!(covered(), [ids[3], ids[2], ids[1]]);

    // A merged layer file with another id than the record says of it.
    let cuts = [file(1), file(2), file(3), file(4)];
    let other = crate::LayerFile {
        id: Uuid::from_u128(10),
        file: &merged_path,
    };
    let answer = crate::covered_cuts(other, &[file(0), merged], &cuts);
    assert_eq!(answer, Vec::<Uuid>::new());

    // A path that reads and ends before it comes to the parent of the merged
    // layer: the file of the top of the run names no parent.
    volume.seal("early.layer", layer_id(4), None, SIZE, &layers()[0]);
    let early_path = volume.path("early.layer");
    let early = crate::LayerFile {
        id: layer_id(4),
        file: &early_path,
    };
    let answer = crate::covered_cuts(merged, &[file(0), merged], &[early]);
    assert_eq!(answer, Vec::<Uuid>::new());

    // One file of the path that does not read keeps them all.
    fs::write(&paths[2], b"not a layer").unwrap();
    assert_eq!(covered(), Vec::<Uuid>::new());
}

#[test]
fn a_merged_layer_reads_as_its_run() {
    let mut volume = Volume::new(SIZE, &layers());
    let disk = volume.read();
    volume.merge(1..5, 9);
    assert_eq!(volume.list.len(), 2);
    assert_eq!(volume.read(), disk);
}

// The store cannot say where an adopted run ended, so it answers a repeat that
// names fewer of its layers as done. The layers of the run that are then kept
// lie on a merged layer that holds them.
#[test]
fn a_merged_layer_reads_the_same_with_the_newest_layer_of_its_run_kept_on_it() {
    let mut volume = Volume::new(SIZE, &layers());
    let disk = volume.read();
    volume.merge(1..4, 9);
    // The writes of the newest layer of the run once more, on the merged layer.
    // A record answers to the parent that the real file names; this one is
    // sealed with the merged layer as its parent.
    let (merged, newest) = (Uuid::from_u128(9), &layers()[3]);
    volume.seal("kept.layer", layer_id(3), Some(merged), SIZE, newest);
    volume.list.insert(2, "kept.layer".to_owned());
    assert_eq!(volume.list.len(), 4);
    assert_eq!(volume.read(), disk);
}

#[test]
fn a_run_named_by_piece_lists_merges_as_its_run() {
    let mut volume = Volume::new(SIZE, &layers());
    let disk = volume.read();
    volume.merge_list_named(1..5, 9);
    assert_eq!(volume.read(), disk);
}

#[test]
fn one_changed_byte_of_a_local_layer_refuses_the_merge() {
    for by_piece_list in [false, true] {
        let volume = Volume::new(SIZE, &layers());
        let mut request = volume.request(1..4, 9);
        if by_piece_list {
            for (layer, name) in request.run.iter_mut().zip(&volume.list[1..4]) {
                layer.digest = Some(crate::layer_list_sha256(&volume.path(name)).unwrap());
            }
        }
        flip_a_byte(&volume.path(&volume.list[2]));
        let layers_left = volume.files();

        let outcome = volume.helper(&request, &volume.engine());

        assert!(
            matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("has another digest")),
            "by piece list {by_piece_list}: {outcome:?}"
        );
        assert!(!volume.path(&request.file).exists());
        assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
        assert_eq!(volume.files(), layers_left);
    }
}

#[test]
fn a_merged_layer_names_itself_and_the_layer_under_its_run() {
    for (run, under) in [(2..5, Some(layer_id(1))), (0..5, None)] {
        let mut volume = Volume::new(SIZE, &layers());
        volume.merge(run.clone(), 9);
        let name = volume.list.last().unwrap();
        let trailer = fs::metadata(volume.path(name)).unwrap().len() - 4096;
        for at in [0, usize::try_from(trailer).unwrap()] {
            let ids = volume.header_ids(name, at);
            assert_eq!(ids, (Uuid::from_u128(9), under), "{run:?} at {at}");
        }
    }
}

#[test]
fn a_layer_under_the_run_that_its_oldest_layer_does_not_name_is_refused() {
    let volume = Volume::new(SIZE, &layers());
    for (run, under) in [
        (2..5, Some(layer_id(0))),
        (2..5, None),
        (0..5, Some(layer_id(9))),
    ] {
        let mut request = volume.request(run.clone(), 9);
        request.under = under;
        let outcome = volume.helper(&request, &volume.engine());
        assert!(
            matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("names the parent")),
            "{run:?} {under:?}: {outcome:?}"
        );
        assert!(!volume.path(&request.file).exists());
    }
}

/// Puts `parent` into the header of the sealed layer `name`, and leaves the
/// trailer as it is: a layer sealed onto a merged layer keeps the old top in its
/// header and names the merged layer in its trailer.
fn name_in_header(volume: &Volume, name: &str, parent: Uuid) {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(volume.path(name))
        .unwrap();
    let mut bytes = [0; size_of::<HeaderTrailer>()];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let mut header = HeaderTrailer::read_from_bytes(&bytes).unwrap();
    let text = parent.hyphenated().to_string();
    header.parent_uuid = [0; 37];
    header.parent_uuid[..text.len()].copy_from_slice(text.as_bytes());
    file.write_all_at(header.as_bytes(), 0).unwrap();
}

#[test]
fn a_layer_sealed_on_a_merged_layer_merges_again() {
    let mut volume = Volume::new(SIZE, &layers());
    volume.merge(2..5, 9);
    // A write file that was made on the old top is sealed onto the merged
    // stack: the header and the trailer both name the merged layer.
    let merged = Uuid::from_u128(9);
    let index_path = volume.path("5.layer.index");
    volume.runtime.block_on(async {
        let files: Vec<_> = volume
            .list
            .iter()
            .map(|name| local(&volume.path(name)))
            .collect();
        let lowers = open_files_ro(&files).await.unwrap();
        let mut info = LayerInfo::new(
            local(&volume.path("5.layer")),
            Some(local(&index_path)),
            SIZE,
        );
        info.uuid = layer_id(5);
        info.parent_uuid = Some(layer_id(4));
        let upper = create_file_rw(info).await.unwrap();
        upper.write_at(0, &[5; 512]).await.unwrap();
        upper.close_seal_onto(&lowers, merged).await.unwrap();
    });
    fs::remove_file(index_path).unwrap();
    volume.list.push("5.layer".to_owned());
    volume.seal(
        "6.layer",
        layer_id(6),
        Some(layer_id(5)),
        SIZE,
        &layers()[0],
    );
    volume.list.push("6.layer".to_owned());
    let trailer_at = usize::try_from(fs::metadata(volume.path("5.layer")).unwrap().len()).unwrap();
    assert_eq!(volume.header_ids("5.layer", 0).1, Some(merged));
    assert_eq!(
        volume.header_ids("5.layer", trailer_at - 4096).1,
        Some(merged)
    );
    let before = volume.read();

    volume.merge(3..5, 10);

    assert!(volume.read() == before);
    let name = volume.list.last().unwrap();
    let again = volume.header_ids(name, 0);
    assert_eq!(again, (Uuid::from_u128(10), Some(merged)));
    assert_eq!(volume.list.len(), 4);
}

#[test]
fn a_parent_that_only_the_header_of_the_oldest_layer_names_is_refused() {
    let volume = Volume::new(SIZE, &layers());
    name_in_header(&volume, &volume.list[2], Uuid::from_u128(77));
    let mut request = volume.request(2..5, 9);
    request.under = Some(Uuid::from_u128(77));

    let outcome = volume.helper(&request, &volume.engine());

    assert!(
        matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("names the parent")),
        "{outcome:?}"
    );
    assert!(!volume.path(&request.file).exists());
}

#[test]
fn a_trailer_parent_that_is_no_uuid_is_refused_and_nothing_is_written() {
    let volume = Volume::new(SIZE, &layers());
    let path = volume.path(&volume.list[0]);
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let at = fs::metadata(&path).unwrap().len() - 4096;
    let mut bytes = [0; size_of::<HeaderTrailer>()];
    file.read_exact_at(&mut bytes, at).unwrap();
    let mut trailer = HeaderTrailer::read_from_bytes(&bytes).unwrap();
    trailer.parent_uuid = [b'x'; 37];
    trailer.parent_uuid[36] = 0;
    file.write_all_at(trailer.as_bytes(), at).unwrap();
    let request = volume.request(0..3, 9);
    assert_eq!(request.under, None);

    let outcome = volume.helper(&request, &volume.engine());

    assert!(
        matches!(&outcome, BuildOutcome::Failed { reason }
            if reason.contains("the parent id of the trailer is not a hyphenated UUID")),
        "{outcome:?}"
    );
    assert!(!volume.path(&request.file).exists());
}

/// Unless a window is set, a build asks the kernel for nothing ahead.
#[test]
fn a_build_asks_for_nothing_ahead_by_default() {
    let mut volume = Volume::new(SIZE, &layers());
    ASKED_AHEAD.take();

    volume.merge(1..4, 9);

    assert_eq!(ASKED_AHEAD.take(), []);
}

/// With a window set, the build asks the kernel ahead for each range of the
/// source files that its copy reads.
#[test]
fn a_build_with_a_window_asks_ahead_for_what_it_copies() {
    let mut volume = Volume::new(SIZE, &layers());
    let copies = volume.runtime.block_on(async {
        let mut indexes = Vec::new();
        for name in &volume.list[1..4] {
            let layer = proven(local(&volume.path(name))).await.unwrap();
            let file = open_layer(layer).await.unwrap();
            indexes.push(file.index_view().unwrap());
        }
        let indexes: Vec<&ReadOnlyIndex> = indexes.iter().map(AsRef::as_ref).collect();
        plan_merge(&indexes, 8).unwrap().copies
    });
    ASKED_AHEAD.take();

    let engine = volume.engine().with_read_ahead(1 << 20);
    volume.merge_with(&engine, 1..4, 9);

    let bytes = |sectors: u64| i64::try_from(sectors * 512).unwrap();
    let expected: Vec<(i64, i64)> = copies
        .iter()
        .map(|piece| (bytes(piece.source), bytes(u64::from(piece.length))))
        .collect();
    assert!(expected.len() > 1);
    assert_eq!(ASKED_AHEAD.take(), expected);
}

/// The reads of the data of the files of a run: how many were out at once, and
/// one that is told to fail.
struct Gate {
    want: usize,
    /// The reads that are out, the most at once, and whether a wait gave up.
    seen: Mutex<(usize, usize, bool)>,
    changed: Condvar,
    fail: AtomicBool,
}

/// A file of a run whose data reads go through a [`Gate`].
struct Gated {
    file: Arc<dyn VirtualFile>,
    data: std::ops::Range<u64>,
    gate: Arc<Gate>,
}

#[async_trait]
impl VirtualFile for Gated {
    async fn read_at(&self, offset: u64, len: usize) -> FileResult<Bytes> {
        if !self.data.contains(&offset) {
            return self.file.read_at(offset, len).await;
        }
        if self.gate.fail.load(Ordering::SeqCst) {
            return Err(io::Error::other("the disk failed").into());
        }
        {
            // Holds each read until `want` are out together, or gives up once.
            let mut seen = self.gate.seen.lock().unwrap();
            seen.0 += 1;
            seen.1 = seen.1.max(seen.0);
            self.gate.changed.notify_all();
            let (mut seen, waited) = self
                .gate
                .changed
                .wait_timeout_while(seen, Duration::from_secs(2), |seen| {
                    seen.1 < self.gate.want && !seen.2
                })
                .unwrap();
            seen.2 |= waited.timed_out();
        }
        let read = self.file.read_at(offset, len).await;
        self.gate.seen.lock().unwrap().0 -= 1;
        read
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> FileResult<usize> {
        self.file.write_at(offset, data).await
    }

    async fn size(&self) -> FileResult<u64> {
        self.file.size().await
    }

    async fn sync(&self) -> FileResult<()> {
        self.file.sync().await
    }
}

/// Two layers of 32 records of 4 KiB each, their run behind a gate, and the
/// merged file of it.
fn gated_run(want: usize) -> (Volume, Vec<SealedLayer>, Arc<Gate>, PathBuf) {
    let records: Vec<(u64, u64, u8)> = (0..64).map(|at| (at * 16, 8, 1)).collect();
    let volume = Volume::new(
        SIZE,
        &[layer(&records[..32], &[]), layer(&records[32..], &[])],
    );
    let engine = volume.engine();
    let gate = Arc::new(Gate {
        want,
        seen: Mutex::new((0, 0, false)),
        changed: Condvar::new(),
        fail: AtomicBool::new(false),
    });
    let sources: Vec<_> = volume
        .request(0..2, 9)
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let target = volume.path("built");
    engine
        .build(
            &sources,
            &target,
            &bottom(Uuid::from_u128(9), &[layer_id(1)]),
        )
        .unwrap();
    let run = sources
        .into_iter()
        .map(|layer| SealedLayer {
            file: Arc::new(Gated {
                file: layer.file,
                data: 4096..4096 + 32 * 8 * 512,
                gate: Arc::clone(&gate),
            }),
            proof: layer.proof,
        })
        .collect();
    (volume, run, gate, target)
}

#[test]
fn a_compare_has_as_many_reads_out_as_set() {
    for (set, want) in [(None, 8), (Some(3), 3), (Some(1), 1)] {
        let (volume, run, gate, target) = gated_run(want);
        let mut engine = volume.engine();
        if let Some(set) = set {
            engine = engine.with_reads_in_flight(NonZeroUsize::new(set).unwrap());
        }

        keep_proof(&engine, &target);
        assert!(engine.equals_run(&run, &target).unwrap());

        assert_eq!(gate.seen.lock().unwrap().1, want);
    }
}

/// One byte in the last of the records that are read side by side, and then a
/// read of the run that fails.
#[test]
fn a_late_difference_and_a_failed_read_are_found_among_many_reads() {
    let (volume, run, gate, target) = gated_run(8);
    let engine = volume.engine();
    keep_proof(&engine, &target);
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&target)
        .unwrap();
    // The last byte of the data, which starts at byte 4096.
    let at = 4096 + 64 * 8 * 512 - 1;
    let mut byte = [0];
    file.read_exact_at(&mut byte, at).unwrap();
    file.write_all_at(&[!byte[0]], at).unwrap();
    assert!(!engine.equals_run(&run, &target).unwrap());

    gate.fail.store(true, Ordering::SeqCst);
    let error = engine.equals_run(&run, &target).unwrap_err();
    assert!(error.contains("the disk failed"), "{error}");
}

#[test]
fn a_build_writes_the_same_file_with_any_count_of_reads_and_none_after_a_failed_read() {
    let (volume, run, gate, _) = gated_run(1);
    let build = |reads: usize, name: &str| {
        let target = volume.path(name);
        let engine = volume
            .engine()
            .with_reads_in_flight(NonZeroUsize::new(reads).unwrap());
        engine
            .build(&run, &target, &bottom(Uuid::from_u128(9), &[layer_id(1)]))
            .map(|()| fs::read(target).unwrap())
    };

    assert!(build(1, "one").unwrap() == build(8, "eight").unwrap());

    gate.fail.store(true, Ordering::SeqCst);
    let error = build(8, "failed").unwrap_err();
    assert!(error.contains("read of piece 0"), "{error}");
}

/// A sync moves no count of the bytes read or written, so one that writes the
/// whole merged file on a slow disk looks like a helper that stands still.
#[test]
fn without_a_cap_no_sync_is_left_more_than_a_part_to_write() {
    let layers: Vec<Layer> = (0..3)
        .map(|n| layer(&[(n * 16384, 16384, 1)], &[]))
        .collect();
    let volume = Volume::new(64 << 20, &layers);
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    MOST_UNSYNCED.set(0);

    engine
        .build(
            &run,
            &volume.path("built"),
            &bottom(request.merged, &request.stands_for),
        )
        .unwrap();

    let most = MOST_UNSYNCED.get();
    assert!(most > 0 && most < super::SYNC_EVERY, "{most}");
}

#[test]
fn without_a_cap_the_data_is_synced_after_each_part() {
    let layers: Vec<Layer> = (0..3)
        .map(|n| layer(&[(n * 16384, 16384, 1)], &[]))
        .collect();
    let volume = Volume::new(64 << 20, &layers);
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    BETWEEN_SYNCS.set((0, 0));

    engine
        .build(
            &run,
            &volume.path("built"),
            &bottom(request.merged, &request.stands_for),
        )
        .unwrap();

    // The write that reaches the part is synced with it.
    let (_, most) = BETWEEN_SYNCS.get();
    assert!(
        most > 0 && most <= super::SYNC_EVERY + super::CHUNK,
        "{most}"
    );
}

/// The open takes the ids that a merged layer answers to from the tag of its
/// trailer, so a tag that changed on the disk must not pass the compare.
#[test]
fn a_changed_stand_in_tag_after_the_sync_does_not_pass_the_compare() {
    let volume = Volume::new(SIZE, &layers());
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let target = volume.path("built");
    engine
        .build(&run, &target, &bottom(request.merged, &request.stands_for))
        .unwrap();
    engine.settle(&target).unwrap();
    assert!(engine.equals_run(&run, &target).unwrap());

    let mut bytes = fs::read(&target).unwrap();
    let id = request.stands_for[0];
    let at = bytes
        .windows(16)
        .rposition(|window| window == id.as_bytes())
        .unwrap();
    let trailer = bytes.len() - usize::try_from(HeaderTrailer::SPACE).unwrap();
    assert!(at >= trailer, "the id is not in the trailer");
    bytes[at] ^= 1;
    fs::write(&target, bytes).unwrap();

    let reason = engine.equals_run(&run, &target).unwrap_err();
    assert!(reason.contains("is listed to stand in for"), "{reason}");
}

/// The file of a refused run is not made.
fn assert_not_built(volume: &Volume, request: &BuildRequest) {
    let engine = volume.engine();
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let target = volume.path("refused");

    let built = engine.build(&run, &target, &bottom(request.merged, &request.stands_for));

    let reason = built.unwrap_err();
    assert!(reason.contains("the one before it in the run"), "{reason}");
    assert!(!target.exists());
}

/// The parent of the oldest layer and the ids of the newest one are right
/// here, so only the layers between them show the gap.
#[test]
fn a_run_that_skips_an_inner_layer_is_not_built() {
    let layers: Vec<Layer> = (0..4).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    let volume = Volume::new(SIZE, &layers);
    let mut request = volume.request(0..4, 9);
    request.run.remove(1);

    assert_not_built(&volume, &request);
}

#[test]
fn a_run_with_two_inner_layers_swapped_is_not_built() {
    let layers: Vec<Layer> = (0..4).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    let volume = Volume::new(SIZE, &layers);
    let mut request = volume.request(0..4, 9);
    request.run.swap(1, 2);

    assert_not_built(&volume, &request);
}

/// The engine takes a user tag that is no list of stand-ins, where the record
/// lists none for the layer.
#[test]
fn a_layer_with_another_user_tag_lies_under_the_next_one() {
    let mut layers: Vec<Layer> = (0..2).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    layers[0].tag = b"application".to_vec();
    let volume = Volume::new(SIZE, &layers);
    let request = volume.request(0..2, 9);

    let outcome = volume.helper(&request, &volume.engine());

    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
}

#[test]
fn a_newest_layer_with_another_user_tag_is_merged() {
    let mut layers: Vec<Layer> = (0..2).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    layers[1].tag = b"application".to_vec();
    let volume = Volume::new(SIZE, &layers);
    let request = volume.request(0..2, 9);

    let outcome = volume.helper(&request, &volume.engine());

    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
}

/// Another version of the tag, and a byte that must be zero and is not.
#[test]
fn a_stand_in_tag_that_does_not_parse_is_not_taken_for_another_tag() {
    for (at, byte) in [(7, 2), (9, 1)] {
        let mut layers: Vec<Layer> = (0..2).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
        let stands = StandIns::new(&[layer_id(7)]).unwrap();
        let mut tag = stand_in_tag(layer_id(1), &stands).unwrap().to_vec();
        tag[at] = byte;
        layers[1].tag = tag;
        let volume = Volume::new(SIZE, &layers);
        let request = volume.request(0..2, 9);

        let outcome = volume.helper(&request, &volume.engine());

        assert!(
            matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("not a stand-in tag")),
            "{at}: {outcome:?}"
        );
        assert!(!volume.path(&request.file).exists());
    }
}

/// The files of a run say which cut layers its merged layer covers, also
/// where one of them has a user tag of another use.
#[test]
fn a_cut_layer_with_another_user_tag_is_seen_as_covered() {
    let mut layers: Vec<Layer> = (0..3).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    layers[1].tag = b"application".to_vec();
    let volume = Volume::new(SIZE, &layers);
    let request = volume.request(1..3, 9);
    let outcome = volume.helper(&request, &volume.engine());
    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
    let paths = ["0.layer", "1.layer", "2.layer", &request.file].map(|name| volume.path(name));
    let file = |at: usize, id| crate::LayerFile {
        id,
        file: &paths[at],
    };
    let merged = file(3, Uuid::from_u128(9));
    let cuts = [file(1, layer_id(1)), file(2, layer_id(2))];

    let covered = crate::covered_cuts(merged, &[file(0, layer_id(0)), merged], &cuts);

    assert_eq!(covered, [layer_id(2), layer_id(1)]);
}

/// A merged layer under the next one answers to the ids that it stands for.
#[test]
fn an_inner_layer_may_name_an_id_that_the_one_under_it_stands_for() {
    let mut layers: Vec<Layer> = (0..2).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    let stands = StandIns::new(&[layer_id(7)]).unwrap();
    layers[1].tag = stand_in_tag(layer_id(1), &stands).unwrap().to_vec();
    let mut volume = Volume::new(SIZE, &layers);
    let newest = layer(&[(16, 8, 1)], &[]);
    volume.seal("2.layer", layer_id(2), Some(layer_id(7)), SIZE, &newest);
    volume.list.push("2.layer".to_owned());
    let request = volume.request(0..3, 9);

    let outcome = volume.helper(&request, &volume.engine());

    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
}

/// With a rate cap, every read and write of a layer file waits for its turn:
/// the build, the compare, a digest and the hash of the merged file.
#[test]
fn a_rate_cap_is_charged_for_every_read_and_write() {
    // 1 MiB a layer, so that the data is far more than headers and indexes.
    let layers: Vec<Layer> = (0..3).map(|n| layer(&[(n * 2048, 2048, 1)], &[])).collect();
    let volume = Volume::new(8 << 20, &layers);
    let data = 3 << 20;
    let engine = volume.engine().with_rate_cap(NonZeroU64::MAX);
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let built = volume.path("built");
    let charged = || engine.pacer.as_ref().unwrap().take_charged();
    charged();

    engine
        .build(&run, &built, &bottom(request.merged, &request.stands_for))
        .unwrap();
    let build = charged();
    assert!(engine.equals_run(&run, &built).unwrap());
    let compare = charged();
    engine.digest(&run[0]).unwrap();
    let digest = charged();
    for source in &run[1..] {
        engine.digest(source).unwrap();
    }
    // The helper hashes each layer of the run before it builds.
    let digests = digest + charged();
    let outcome = volume.helper(&request, &engine);
    let helper = charged();

    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
    assert!(build >= 2 * data, "{build}");
    assert!(compare >= 2 * data, "{compare}");
    assert!(digest >= 1 << 20, "{digest}");
    let merged = fs::metadata(volume.path(&request.file)).unwrap().len();
    assert!(helper >= digests + build + compare + merged, "{helper}");
}

/// The settings reach the steps: a cap slows a build by at least the time its
/// bytes take, and the reads in flight are those of the setting.
#[test]
fn a_pace_sets_the_cap_and_the_reads_in_flight() {
    let layers: Vec<Layer> = (0..3).map(|n| layer(&[(n * 2048, 2048, 1)], &[])).collect();
    let volume = Volume::new(8 << 20, &layers);
    let engine = volume.engine().with_pace(Pace::new(3, 32).unwrap());
    assert_eq!(engine.reads_in_flight.get(), 3);
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();

    let start = Instant::now();
    engine
        .build(
            &run,
            &volume.path("built"),
            &bottom(request.merged, &request.stands_for),
        )
        .unwrap();

    // 3 MiB read and 3 MiB written at 32 MiB a second, less the last call,
    // which does not wait for its own bytes. A sleep does not end early.
    assert!(start.elapsed() >= Duration::from_millis(150));
}

const PACED: &str = "MERGE_HELPER_PACE_CHILD";

/// A helper program does nothing for the pace: new files have what the starter
/// put in the environment, and a value that is refused fails the merge by name.
/// The test runs itself again, to set the variables of a process.
#[test]
fn new_files_take_the_pace_of_the_environment() {
    let Ok(mib) = std::env::var(PACED) else {
        for mib in ["32", "fast"] {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "new_files_take_the_pace_of_the_environment",
                    "--test-threads=1",
                ])
                .env(PACED, mib)
                .env(READS_IN_FLIGHT_VAR, "3")
                .env(MIB_PER_SECOND_VAR, mib)
                .output()
                .unwrap()
                .status;
            assert!(status.success(), "{mib}: {status}");
        }
        return;
    };
    let layers: Vec<Layer> = (0..3).map(|n| layer(&[(n * 2048, 2048, 1)], &[])).collect();
    let volume = Volume::new(8 << 20, &layers);
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    if mib == "32" {
        assert_eq!(engine.reads_in_flight.get(), 3);
        let start = Instant::now();
        let outcome = volume.helper(&request, &engine);
        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
        // At least the 3 MiB read and 3 MiB written by the copy, as above.
        assert!(start.elapsed() >= Duration::from_millis(150));
    } else {
        let outcome = volume.helper(&request, &engine);
        let BuildOutcome::Failed { reason } = outcome else {
            panic!("{outcome:?}");
        };
        assert!(reason.contains(MIB_PER_SECOND_VAR), "{reason}");
    }
}

#[test]
fn an_earlier_merged_layer_and_the_bottom_layer_merge_again() {
    let mut volume = Volume::new(SIZE, &layers());
    let disk = volume.read();
    volume.merge(3..5, 9);
    assert_eq!(volume.read(), disk);
    volume.merge(1..4, 10);
    assert_eq!(volume.read(), disk);
    // From the bottom: the merged layer has no parent.
    volume.merge(0..2, 11);
    assert_eq!(volume.list.len(), 1);
    assert_eq!(volume.read(), disk);
}

#[test]
fn a_sealed_layer_file_gives_its_virtual_size_and_another_file_does_not() {
    let volume = Volume::new(8 << 20, &[layer(&[(0, 8, 1)], &[])]);
    let name = volume.request(0..1, 9).run[0].file.clone().unwrap();

    let record = volume.request(0..1, 9).run[0].clone();
    let path = volume.path(&name);

    let size = super::layer_virtual_size(&path, record.id, record.size);

    assert_eq!(size, Ok(8 << 20));
    let other = volume.path("not-a-layer");
    fs::write(&other, [0; 8192]).unwrap();
    super::layer_virtual_size(&other, record.id, record.size).unwrap_err();
    super::layer_virtual_size(&path, layer_id(1), record.size).unwrap_err();
    super::layer_virtual_size(&path, record.id, record.size + 1).unwrap_err();
}

#[test]
fn layers_of_different_virtual_sizes_are_not_merged() {
    let volume = Volume::new(SIZE, &layers());
    volume.seal(
        "big",
        layer_id(2),
        Some(layer_id(1)),
        SIZE + 512,
        &layers()[2],
    );
    let mut request = volume.request(1..4, 9);
    request.run[1].file = Some("big".to_owned());
    request.run[1].digest = Some(volume.digest_of("big"));
    // The mappings of the run sum to the `run_mappings` of the gain below.
    request.run[0].mappings = Some(98);
    for least_gain in [
        None,
        Some(LeastGain {
            run_mappings: 100,
            per_cent: 1,
        }),
    ] {
        request.least_gain = least_gain;
        let outcome = volume.helper(&request, &volume.engine());
        assert!(
            matches!(&outcome, BuildOutcome::Unmergeable { reason } if reason.contains("virtual size"))
        );
        assert!(!volume.path(&request.file).exists());
    }
}

#[test]
fn a_plan_counts_the_records_and_writes_nothing() {
    let volume = Volume::new(
        SIZE,
        &[layer(&[(0, 8, 1)], &[]), layer(&[(8, 8, 2)], &[(64, 8)])],
    );
    let mut request = volume.request(0..2, 9);
    // The two writes are neighbors, so they are one record beside the zeros.
    request.run[0].mappings = Some(2);
    request.least_gain = Some(LeastGain {
        run_mappings: 3,
        per_cent: 50,
    });
    let before = fs::read_dir(&volume.directory).unwrap().count();
    let outcome = volume.helper(&request, &volume.engine());
    assert_eq!(outcome, BuildOutcome::LowGain { mappings: 2 });
    assert_eq!(fs::read_dir(&volume.directory).unwrap().count(), before);
}

#[test]
fn a_zeroed_range_is_not_equal_to_a_hole() {
    let volume = Volume::new(
        SIZE,
        &[
            layer(&[(0, 8, 1)], &[]),
            layer(&[(8, 8, 2)], &[]),
            layer(&[(8, 8, 2)], &[(64, 8)]),
        ],
    );
    let engine = volume.engine();
    let open = |place: usize| {
        let layer = &volume.request(place..place + 2, 9).run[0];
        engine.open(&volume.directory, layer).unwrap()
    };
    let target = volume.path("built");
    engine
        .build(
            &[open(0), open(1)],
            &target,
            &bottom(Uuid::from_u128(9), &[layer_id(1)]),
        )
        .unwrap();
    assert!(engine.equals_run(&[open(0), open(1)], &target).unwrap());
    let third = SourceLayer {
        id: layer_id(2),
        size: fs::metadata(volume.path(&volume.list[2])).unwrap().len(),
        file: Some(volume.list[2].clone()),
        digest: Some(volume.digest_of(&volume.list[2])),
        ..volume.request(0..2, 9).run[0].clone()
    };
    let zeroed = engine.open(&volume.directory, &third).unwrap();
    assert!(!engine.equals_run(&[open(0), zeroed], &target).unwrap());
}

/// Data in sector 0 and, next to it, sector 1 as a hole, as zeros that are
/// stored, or as a record that makes it zero. All read the same here and not
/// the same over other layers, so no merged layer takes one for another. The
/// two records next to each other are of different kinds, so the ranges that
/// the compare makes of them must stay two.
#[test]
fn stored_zeros_a_zero_record_and_a_hole_are_not_equal_to_each_other() {
    let volume = Volume::new(SIZE, &[]);
    // The three have one id, so that the same newer layer, which has other
    // sectors, lies on each of them.
    let made = [
        layer(&[(0, 1, 1)], &[(1, 1)]),
        layer(&[(0, 1, 1), (1, 1, 0)], &[]),
        layer(&[(0, 1, 1)], &[]),
    ];
    for (place, layer) in made.iter().enumerate() {
        volume.seal(&format!("{place}.layer"), layer_id(0), None, SIZE, layer);
    }
    let over = layer(&[(32, 1, 9)], &[]);
    volume.seal("over", layer_id(3), Some(layer_id(0)), SIZE, &over);
    // A write stores the number of the sector at its start, so sector 1 is
    // made of zeros by hand.
    let path = volume.path("1.layer");
    let mut bytes = fs::read(&path).unwrap();
    bytes[4096 + 512..4096 + 1024].fill(0);
    fs::write(&path, bytes).unwrap();
    let run_of = |engine: &EngineFiles, place: usize| {
        [
            (format!("{place}.layer"), layer_id(0)),
            ("over".to_owned(), layer_id(3)),
        ]
        .map(|(name, id)| {
            let layer = SourceLayer {
                id,
                size: fs::metadata(volume.path(&name)).unwrap().len(),
                mappings: Some(1),
                digest: Some(volume.digest_of(&name)),
                file: Some(name),
                key: None,
            };
            engine.open(&volume.directory, &layer).unwrap()
        })
    };
    for merged in 0..3 {
        let engine = volume.engine();
        let target = volume.path(&format!("{merged}.merged"));
        engine
            .build(
                &run_of(&engine, merged),
                &target,
                &bottom(Uuid::from_u128(9), &[layer_id(3)]),
            )
            .unwrap();
        for run in 0..3 {
            let engine = volume.engine();
            keep_proof(&engine, &target);
            let equal = engine.equals_run(&run_of(&engine, run), &target).unwrap();
            assert_eq!(equal, run == merged, "{run} {merged}");
        }
    }
}

fn sha(bytes: &[u8]) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(bytes))
}

/// The real steps, with something done at one of them.
struct At<'a> {
    engine: EngineFiles,
    step: &'a str,
    act: Act,
    seen: RefCell<Vec<&'static str>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Act {
    Fail,
    Kill,
    ChangeByte,
}

impl<'a> At<'a> {
    fn new(volume: &Volume, step: &'a str, act: Act) -> Self {
        Self {
            engine: volume.engine(),
            step,
            act,
            seen: RefCell::new(Vec::new()),
        }
    }

    fn at(&self, step: &'static str) -> Result<(), String> {
        self.seen.borrow_mut().push(step);
        if self.step == step {
            match self.act {
                Act::Fail => return Err(format!("{step} fails")),
                Act::Kill => kill(),
                Act::ChangeByte => {}
            }
        }
        Ok(())
    }
}

/// Changes the first byte of the data, after the header block.
fn flip_a_byte(path: &Path) {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, 4096).unwrap();
    file.write_all_at(&[byte[0] ^ 1], 4096).unwrap();
}

impl LayerFiles for At<'_> {
    type Source = SealedLayer;

    fn open(&self, directory: &Path, layer: &SourceLayer) -> Result<Self::Source, String> {
        self.at("open")?;
        self.engine.open(directory, layer)
    }

    fn digest(&self, source: &Self::Source) -> Result<String, String> {
        self.engine.digest(source)
    }

    fn plan(&self, run: &[Self::Source]) -> Result<u64, String> {
        self.at("plan")?;
        self.engine.plan(run)
    }

    fn build(
        &self,
        run: &[Self::Source],
        target: &Path,
        named: &MergedIds<'_>,
    ) -> Result<(), String> {
        self.at("build")?;
        self.engine.build(run, target, named)?;
        self.at("built")
    }

    fn settle(&self, target: &Path) -> Result<(), String> {
        self.at("sync")?;
        sync_and_drop_cache(target).map_err(|error| error.to_string())?;
        if self.act == Act::ChangeByte {
            flip_a_byte(target);
        }
        self.at("synced")
    }

    fn equals_run(&self, run: &[Self::Source], target: &Path) -> Result<bool, String> {
        self.at("compare")?;
        let equal = self.engine.equals_run(run, target)?;
        self.at("compared")?;
        Ok(equal)
    }
}

/// Where the answer goes; it notes that the answer came.
struct Answer<'a>(&'a At<'a>);

impl Write for Answer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.at("answer").map_err(io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn one_changed_byte_after_the_sync_is_a_mismatch() {
    let volume = Volume::new(SIZE, &layers());
    let request = volume.request(1..4, 9);
    let files = At::new(&volume, "", Act::ChangeByte);
    assert_eq!(volume.helper(&request, &files), BuildOutcome::Mismatch);
    assert!(!volume.path(&request.file).exists());
    assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
}

#[test]
fn built_is_not_answered_before_sync_and_compare() {
    let volume = Volume::new(SIZE, &layers());
    let request = volume.request(1..4, 9);
    let files = At::new(&volume, "", Act::Fail);
    run_helper(&request, &files, &mut Answer(&files));
    assert_eq!(
        files.seen.borrow()[3..],
        [
            "build", "built", "sync", "synced", "compare", "compared", "answer"
        ]
    );
    fs::remove_file(volume.path(&request.file)).unwrap();
    // A sync that does not end well is not followed by a compare.
    let files = At::new(&volume, "sync", Act::Fail);
    let outcome = volume.helper(&request, &files);
    assert!(matches!(outcome, BuildOutcome::Failed { .. }));
    assert_eq!(files.seen.borrow().last(), Some(&"sync"));
    assert!(!volume.path(&request.file).exists());
}

#[test]
fn a_write_error_and_a_full_disk_leave_the_old_layers_whole() {
    let volume = Volume::new(SIZE, &layers());
    let before = volume.files();
    let request = volume.request(1..4, 9);
    let left = || {
        assert!(!volume.path(&request.file).exists());
        assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
        assert_eq!(volume.files(), before);
    };
    for step in [
        "open", "build", "built", "sync", "synced", "compare", "compared",
    ] {
        let outcome = volume.helper(&request, &At::new(&volume, step, Act::Fail));
        assert!(matches!(outcome, BuildOutcome::Failed { .. }), "{step}");
        left();
    }
    for errno in [Errno::ENOSPC, Errno::EIO] {
        let mut writes = 0;
        loop {
            WRITE_STOP.set(Some((writes, Stop::Error(errno))));
            let outcome = volume.helper(&request, &volume.engine());
            WRITE_STOP.set(None);
            if matches!(outcome, BuildOutcome::Built { .. }) {
                break;
            }
            assert!(
                matches!(outcome, BuildOutcome::Failed { .. }),
                "{outcome:?}"
            );
            left();
            writes += 1;
        }
        // The data, the header block and the tail are each a write.
        assert!(writes >= 3, "{writes}");
        fs::remove_file(volume.path(&request.file)).unwrap();
    }
}

const CHILD: &str = "MERGE_HELPER_KILL_AT";

/// The process that is killed: this test program, run again.
fn run_child(spec: &str) {
    let (directory, step) = spec.split_once('\n').unwrap();
    let mut volume = Volume::at(directory.into(), SIZE);
    volume.list = (0..5).map(|place| format!("{place}.layer")).collect();
    let files = At::new(&volume, step, Act::Kill);
    let mut request = volume.request(1..5, 9);
    request.run[0].mappings = Some(997);
    request.least_gain = Some(LeastGain {
        run_mappings: 1000,
        per_cent: 1,
    });
    if let Some(writes) = step.strip_prefix("write ") {
        WRITE_STOP.set(Some((writes.parse().unwrap(), Stop::Kill)));
    }
    run_helper(&request, &files, &mut Answer(&files));
}

#[test]
fn a_kill_at_each_step_leaves_no_named_wrong_file() {
    if let Ok(spec) = std::env::var(CHILD) {
        return run_child(&spec);
    }
    let mut volume = Volume::new(SIZE, &layers());
    let disk = volume.read();
    let before = volume.files();
    let request = volume.request(1..5, 9);
    let mut steps: Vec<String> = [
        "open", "plan", "build", "built", "sync", "synced", "compare", "compared", "answer",
    ]
    .map(str::to_owned)
    .to_vec();
    steps.extend((0..3).map(|writes| format!("write {writes}")));
    let mut named = BTreeSet::new();
    for step in &steps {
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "a_kill_at_each_step_leaves_no_named_wrong_file",
                "--test-threads=1",
            ])
            .env(CHILD, format!("{}\n{step}", volume.directory.display()))
            .output()
            .unwrap()
            .status;
        assert_eq!(status.signal(), Some(Signal::SIGKILL as i32), "{step}");
        assert_eq!(volume.files(), before, "{step}");
        if volume.path(&request.file).exists() {
            named.insert(step.as_str());
            let old = volume.list.clone();
            volume.list.splice(1..5, [request.file.clone()]);
            assert_eq!(volume.read(), disk, "{step}");
            volume.list = old;
        }
        // The next try ends well over what the kill left.
        let outcome = volume.helper(&request, &volume.engine());
        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{step}");
        assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
        fs::remove_file(volume.path(&request.file)).unwrap();
    }
    // Only a kill after the rename leaves the file under its name.
    assert_eq!(named, BTreeSet::from(["answer"]));
}

#[test]
fn a_layer_with_no_file_on_the_node_is_refused() {
    let volume = Volume::new(SIZE, &layers());
    let mut request = volume.request(1..4, 9);
    let refused = |request: &BuildRequest, words: &str| {
        let outcome = volume.helper(request, &volume.engine());
        let BuildOutcome::Failed { reason } = outcome else {
            panic!("{outcome:?}");
        };
        let id = request.run[1].id.to_string();
        assert!(reason.contains(&id) && reason.contains(words), "{reason}");
        assert!(!volume.path(&request.file).exists());
    };
    request.run[1].key = Some("layers/2".to_owned());
    request.run[1].file = None;
    refused(&request, "cannot be merged");
    request.run[1].file = Some("gone.layer".to_owned());
    refused(&request, "cannot be merged");
    symlink(volume.path("2.layer"), volume.path("link.layer")).unwrap();
    request.run[1].file = Some("link.layer".to_owned());
    refused(&request, "cannot open its file");
    fs::create_dir(volume.path("folder")).unwrap();
    request.run[1].file = Some("folder".to_owned());
    refused(&request, "not a regular file");
}

#[test]
fn the_digest_is_that_of_the_whole_file() {
    let volume = Volume::new(SIZE, &layers());
    let engine = volume.engine();
    let layer = &volume.request(0..2, 9).run[0];
    let source = engine.open(&volume.directory, layer).unwrap();
    let bytes = fs::read(volume.path("0.layer")).unwrap();
    let expected = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes));
    assert_eq!(engine.digest(&source).unwrap(), expected);
}

/// A small generator with a fixed sequence for each seed.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

#[test]
fn random_stacks_read_the_same_through_the_merged_layer() {
    const SECTORS: u64 = 256;
    for (seed, count) in [(1, 3), (2, 8), (3, 21), (4, 64), (5, 255), (6, 255)] {
        let mut random = Random(seed);
        let layers: Vec<Layer> = (0..count)
            .map(|_| {
                let mut made = Layer::default();
                for _ in 0..random.below(4) {
                    let offset = random.below(SECTORS);
                    let length = 1 + random.below((SECTORS - offset).min(24));
                    if random.below(4) == 0 {
                        made.zeros.push((offset, u32::try_from(length).unwrap()));
                    } else {
                        made.writes.push((offset, length, random.below(256) as u8));
                    }
                }
                // Zero records after writes may not overlap each other.
                made.zeros.truncate(1);
                made
            })
            .collect();
        let mut volume = Volume::new(SECTORS * 512, &layers);
        let disk = volume.read();
        // A run ends at the newest layer and has at most 254 layers; seed 5
        // takes that many of the longest list.
        let start = if seed == 5 {
            count - 254
        } else {
            random.below(count as u64 - 1).max(u64::from(count > 254)) as usize
        };
        volume.merge(start..count, 9);
        assert_eq!(volume.read(), disk, "seed {seed}, run from {start}");
    }
}

/// Gives the header and the trailer of a layer file another virtual size.
fn set_virtual_size(path: &Path, size: u64) {
    let mut bytes = fs::read(path).unwrap();
    for at in [0, bytes.len() - 4096] {
        let (mut header, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
        header.virtual_size = U64::new(size);
        bytes[at..at + size_of_val(&header)].copy_from_slice(header.as_bytes());
    }
    fs::write(path, bytes).unwrap();
}

#[test]
fn records_past_the_virtual_size_are_left_out_of_the_merged_layer() {
    let end = SIZE / 512;
    let mut volume = Volume::new(SIZE, &[]);
    let layers = [
        layer(&[(0, 8, 1), (LAST, 4, 1)], &[]),
        layer(&[(16, 8, 2), (end + 100, 2, 2)], &[(end + 200, 4)]),
    ];
    for (place, layer) in layers.iter().enumerate() {
        let name = format!("{place}.layer");
        let parent = place.checked_sub(1).map(layer_id);
        volume.seal(&name, layer_id(place), parent, SIZE + 1024 * 512, layer);
        set_virtual_size(&volume.path(&name), SIZE);
        volume.list.push(name);
    }
    let disk = volume.read();

    volume.merge(0..2, 9);

    assert_eq!(volume.read(), disk);
    // An open would cut the records at the virtual size, so the file is read.
    let records = raw_records(&volume.path(&volume.list[0]));
    assert!(records.iter().any(|m| m.length() > 0));
    assert!(
        records.iter().all(|m| m.length() == 0 || m.end() <= end),
        "{records:?}"
    );
}

/// The trailer of a layer file and the records of its index, as they lie in it.
fn raw_records(path: &Path) -> Vec<SegmentMapping> {
    let bytes = fs::read(path).unwrap();
    let (trailer, _) = HeaderTrailer::read_from_prefix(&bytes[bytes.len() - 4096..]).unwrap();
    let at = usize::try_from(trailer.index_offset.get()).unwrap();
    let len = usize::try_from(trailer.index_size.get()).unwrap() * 16;
    bytes[at..at + len]
        .as_chunks::<16>()
        .0
        .iter()
        .map(|record| {
            let record = DiskSegmentMapping::read_from_bytes(record).unwrap();
            record.to_memory().unwrap()
        })
        .collect()
}

/// An open cuts such a record off, so the compare reads the index of the file.
#[test]
fn a_merged_layer_with_a_record_past_the_virtual_size_is_not_equal_to_its_run() {
    let volume = Volume::new(SIZE, &layers());
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let built = volume.path("built");
    engine
        .build(&run, &built, &bottom(request.merged, &request.stands_for))
        .unwrap();
    assert!(engine.equals_run(&run, &built).unwrap());

    // A zero record at the first sector past the disk goes after the last one,
    // in the padding of the index, so the id and the file size stay.
    let count = raw_records(&built).len();
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&built)
        .unwrap();
    let mut bytes = [0; size_of::<HeaderTrailer>()];
    let trailer_at = file.metadata().unwrap().len() - 4096;
    file.read_exact_at(&mut bytes, trailer_at).unwrap();
    let mut trailer = HeaderTrailer::read_from_bytes(&bytes).unwrap();
    let past = SegmentMapping::new(SIZE / 512, 1, NO_PHYSICAL_OFFSET, true, 0);
    let record = DiskSegmentMapping::from_memory(&past).unwrap();
    let at = trailer.index_offset.get() + count as u64 * 16;
    assert!(at + 16 <= trailer_at, "no room for a record");
    file.write_all_at(record.as_bytes(), at).unwrap();
    trailer.index_size = U64::new(count as u64 + 1);
    file.write_all_at(trailer.as_bytes(), trailer_at).unwrap();
    assert_eq!(raw_records(&built).len(), count + 1);

    assert!(!engine.equals_run(&run, &built).unwrap());
}

/// A record with no layer under the run has no other ids of one either. A
/// merged layer with no parent would not show what the run lies on.
#[test]
fn an_alias_of_a_layer_under_the_run_is_refused_when_there_is_none() {
    let volume = Volume::new(SIZE, &layers());
    let mut request = volume.request(2..5, 9);
    request.under = None;
    request.under_stands_for = vec![layer_id(1)];

    let outcome = volume.helper(&request, &volume.engine());

    assert!(
        matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("names the parent")),
        "{outcome:?}"
    );
    assert!(!volume.path(&request.file).exists());
}

/// A layer above the run names its newest layer, so the merged layer must
/// answer to that id.
#[test]
fn a_record_whose_first_id_is_not_the_newest_layer_of_the_run_is_refused() {
    let volume = Volume::new(SIZE, &layers());
    for other in [layer_id(3), Uuid::from_u128(77)] {
        let mut request = volume.request(2..5, 9);
        request.stands_for = vec![other];

        let outcome = volume.helper(&request, &volume.engine());

        assert!(
            matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains("other ids")),
            "{other}: {outcome:?}"
        );
        assert!(!volume.path(&request.file).exists());
    }
}

/// The piece list that names a merged layer is read from the whole file, under
/// the cap as the other reads are.
#[test]
fn a_rate_cap_is_charged_for_the_piece_list_of_the_merged_file() {
    let layers: Vec<Layer> = (0..3).map(|n| layer(&[(n * 2048, 2048, 1)], &[])).collect();
    let volume = Volume::new(8 << 20, &layers);
    let engine = volume.engine().with_rate_cap(NonZeroU64::MAX);
    let charged = || engine.pacer.as_ref().unwrap().take_charged();
    let mut request = volume.request(0..3, 9);
    let helper = |request: &BuildRequest| {
        charged();
        let outcome = volume.helper(request, &engine);
        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
        charged()
    };

    let plain = helper(&request);
    request.name_by_piece_list = true;
    let listed = helper(&request);

    let merged = fs::metadata(volume.path(&request.file)).unwrap().len();
    assert!(listed >= plain + merged, "{plain} {listed} {merged}");
}

/// Gives the engine the proof of a merged file that it did not write.
fn keep_proof(engine: &EngineFiles, merged: &Path) {
    let file = local(merged);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let proof = runtime.block_on(read_seal_proof(&file)).unwrap();
    let size = fs::metadata(merged).unwrap().len();
    engine.keep_proof(merged, proof.uuid(), size).unwrap();
}

/// Whether the compare takes `merged` as the merged layer of `run`.
fn compared(volume: &Volume, run: &[&str], merged: &str) -> bool {
    let engine = volume.engine();
    let open = |name: &&str| {
        let layer = SourceLayer {
            id: volume.header_ids(name, 0).0,
            size: fs::metadata(volume.path(name)).unwrap().len(),
            file: Some((*name).to_owned()),
            digest: Some(volume.digest_of(name)),
            ..volume.request(0..2, 9).run[0].clone()
        };
        engine.open(&volume.directory, &layer).unwrap()
    };
    let run: Vec<_> = run.iter().map(open).collect();
    keep_proof(&engine, &volume.path(merged));
    engine.equals_run(&run, &volume.path(merged)).unwrap()
}

/// The compare is what is relied on before the old layers are removed, so it
/// refuses what no merge may give, whatever the step that built it thought.
#[test]
fn an_empty_merged_layer_or_one_of_another_size_is_not_equal_to_its_run() {
    let mut volume = Volume::new(SIZE, &layers());
    volume.seal("empty", layer_id(9), None, SIZE, &layer(&[], &[]));
    volume.seal("large", layer_id(9), None, 2 * SIZE, &layer(&[], &[]));
    assert!(!compared(&volume, &["0.layer", "1.layer"], "empty"));
    assert!(!compared(&volume, &["0.layer", "1.layer"], "large"));

    // A merged layer that is right for the newest layer's size only.
    volume.list.truncate(2);
    let request = volume.request(0..2, 9);
    let built = volume.helper(&request, &volume.engine());
    assert!(matches!(built, BuildOutcome::Built { .. }), "{built:?}");
    assert!(compared(&volume, &["0.layer", "1.layer"], &request.file));
    set_virtual_size(&volume.path("0.layer"), 2 * SIZE);
    assert!(!compared(&volume, &["0.layer", "1.layer"], &request.file));

    // With no virtual size every record lies past the end of the disk, and an
    // empty layer reads as all of them.
    for name in ["0.layer", "1.layer", "empty"] {
        set_virtual_size(&volume.path(name), 0);
    }
    assert!(!compared(&volume, &["0.layer", "1.layer"], "empty"));
}

/// The pool of a caller's runtime can hold its worker threads, which never
/// come back, and then a read that needs one more thread waits for ever.
#[test]
fn the_steps_run_on_no_thread_of_the_runtime_that_was_given() {
    let volume = Volume::new(SIZE, &layers());
    let gone = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let engine = EngineFiles::new(gone.handle().clone());
    drop(gone);
    let request = volume.request(0..3, 9);

    let outcome = volume.helper(&request, &engine);

    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
}

#[test]
fn space_is_held_beyond_the_length_and_more_than_the_disk_has_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let file = fs::File::create(directory.path().join("held")).unwrap();

    assert_eq!(super::hold(&file, 8 << 20).unwrap(), HeldBuild::Built);
    // Only Linux reserves blocks; elsewhere the hold checks free space alone.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt as _;

        let held = file.metadata().unwrap().blocks() * 512;
        assert!(held >= 8 << 20, "{held}");
    }
    assert_eq!(file.metadata().unwrap().len(), 0);

    assert_eq!(super::hold(&file, 1 << 60).unwrap(), HeldBuild::NoRoom);
}

#[test]
fn a_build_gives_back_the_space_that_it_did_not_use() {
    use std::os::unix::fs::MetadataExt as _;

    let volume = Volume::new(SIZE, &layers());
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let target = volume.path("held");

    let built = engine.build_held(&run, &target, &MergedIds::of(&request), 64 << 20);

    assert_eq!(built, Ok(HeldBuild::Built));
    let found = fs::metadata(&target).unwrap();
    assert!(
        found.blocks() * 512 < found.len() + (1 << 20),
        "{}",
        found.blocks()
    );
}

/// Whether the sealed layers of `names` open as one chain, the oldest first,
/// where `merged` at its place answers to `stands_for` too.
fn chain_opens(volume: &Volume, names: &[&str], merged: &str, stands_for: &[Uuid]) -> bool {
    volume.runtime.block_on(async {
        let mut layers = Vec::new();
        for &name in names {
            let mut layer = proven(local(&volume.path(name))).await.unwrap();
            if name == merged && !stands_for.is_empty() {
                let ids = StandIns::new(stands_for).unwrap();
                layer.proof = layer.proof.with_stand_ins(ids).unwrap();
            }
            layers.push(layer);
        }
        pplx_space_disk_engine::lsmt_file::open_files_ro(&layers)
            .await
            .is_ok()
    })
}

#[test]
fn a_layer_above_a_run_opens_on_its_merged_layer_and_on_the_next_one() {
    let layers: Vec<Layer> = (0..4).map(|at| layer(&[(at * 8, 8, 1)], &[])).collect();
    let volume = Volume::new(SIZE, &layers);
    let engine = volume.engine();
    // The layers 1 and 2 are merged; 3 names 2 as its parent.
    let mut request = volume.request(1..3, 9);
    request.stands_for = vec![layer_id(2)];
    let merged = request.merged;
    let outcome = volume.helper(&request, &engine);
    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
    let first = volume.path("first");
    fs::rename(volume.path(&request.file), &first).unwrap();
    let names = ["0.layer", "first", "3.layer"];
    assert!(chain_opens(&volume, &names, "first", &[layer_id(2)]));
    assert!(!chain_opens(&volume, &names, "first", &[]));

    // The merged layer is the newest of the next run. A record that does not
    // name what it answers to gets no merged layer, not one that answers to less.
    let run = [volume.path("0.layer"), first].map(|path| {
        let layer = proven(local(&path));
        volume.runtime.block_on(layer).unwrap()
    });
    let second = volume.path("second");
    let next = Uuid::from_u128(10);
    let named = |stands_for| MergedIds {
        merged: next,
        under: None,
        under_stands_for: &[],
        stands_for,
    };
    let short = [merged];
    assert!(engine.build(&run, &second, &named(&short)).is_err());
    assert!(!second.exists());
    let whole = [merged, layer_id(2)];
    engine.build(&run, &second, &named(&whole)).unwrap();
    assert!(chain_opens(
        &volume,
        &["second", "3.layer"],
        "second",
        &whole
    ));
}

/// The engine compares each layer with what its record says of it, so a file
/// that is another layer, or another file of the layer, is not merged.
#[test]
fn a_layer_that_is_not_the_one_of_its_record_is_not_merged() {
    for place in 0..3 {
        for (id, more) in [(Some(layer_id(9)), 0), (None, 1)] {
            let volume = Volume::new(SIZE, &layers());
            let mut request = volume.request(1..4, 9);
            request.run[place].id = id.unwrap_or(request.run[place].id);
            request.run[place].size += more;
            // `stands_for` names the newest layer as the run does, also when wrong.
            request.stands_for = vec![request.run[2].id];

            let outcome = volume.helper(&request, &volume.engine());

            let words = format!("layer {place} of the run: ");
            assert!(
                matches!(&outcome, BuildOutcome::Failed { reason } if reason.contains(&words)),
                "{place} {id:?} {more}: {outcome:?}"
            );
            assert!(!volume.path(&request.file).exists());
            assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
        }
    }
}

/// The proof of a merged file is what was kept when it was written. Without
/// one, the file would have to prove itself.
#[test]
fn a_compare_needs_a_merged_file_that_these_files_wrote() {
    let volume = Volume::new(SIZE, &layers());
    let engine = volume.engine();
    let request = volume.request(0..3, 9);
    let run: Vec<_> = request
        .run
        .iter()
        .map(|layer| engine.open(&volume.directory, layer).unwrap())
        .collect();
    let built = volume.path("built");
    engine
        .build(&run, &built, &bottom(request.merged, &request.stands_for))
        .unwrap();
    let copy = volume.path("copy");
    fs::copy(&built, &copy).unwrap();

    for error in [
        engine.equals_run(&run, &copy).unwrap_err(),
        volume.engine().equals_run(&run, &built).unwrap_err(),
    ] {
        assert!(error.contains("did not write"), "{error}");
    }
    assert!(engine.equals_run(&run, &built).unwrap());
}

/// What a job of these tests is planned from: no list is left as it is for its
/// length, and no layer for its size.
fn small_stack() -> Config {
    Config {
        pick: Settings {
            start_above: 2,
            size_rule_off_from: 3,
            ..Settings::default()
        },
        ..Config::default()
    }
}

/// The list as a caller's record has it for the layer files `names`, the oldest
/// first, with the ids of [`Volume::new`].
fn listed(volume: &Volume) -> Vec<ListLayer> {
    volume
        .list
        .iter()
        .enumerate()
        .map(|(place, name)| listed_as(volume, name, layer_id(place)))
        .collect()
}

fn listed_as(volume: &Volume, name: &str, id: Uuid) -> ListLayer {
    ListLayer {
        id,
        size: fs::metadata(volume.path(name)).unwrap().len(),
        holds_point: false,
        mappings: 1,
        digest: Some(volume.digest_of(name)),
        file: Some(name.to_owned()),
        key: Some(format!("key-{name}")),
        stands_for: Vec::new(),
    }
}

/// Gives the one id that it holds, for a job that makes one merged layer.
struct OneId(u128);

impl LayerIds for OneId {
    fn new_layer_id(&self) -> Uuid {
        Uuid::from_u128(self.0)
    }
}

fn take_up(volume: &Volume, list: &[ListLayer]) -> (VolumeMerge, TakeUp) {
    take_up_as(volume, list, 9)
}

/// [`take_up`] for a job whose merged layer gets the id `merged`.
fn take_up_as(volume: &Volume, list: &[ListLayer], merged: u128) -> (VolumeMerge, TakeUp) {
    let (merge, found, _) = VolumeMerge::take_up(
        Uuid::from_u128(1),
        volume.directory.clone(),
        small_stack(),
        HelperGate::new(NonZeroUsize::MIN),
        Arc::new(OneId(merged)),
        list,
        false,
    )
    .unwrap();
    (merge, found)
}

fn next_act(merge: &mut VolumeMerge, list: &[ListLayer]) -> JobAct {
    let decision = merge.decide(list, 1).unwrap();
    let Decision::Act(act) = decision else {
        panic!("{decision:?}");
    };
    act
}

/// The disk of `list` through the checked open, which follows the parent that
/// each layer names. The layer `merged` answers to `stands_for` too.
fn served(volume: &Volume, list: &[ListLayer], merged: Uuid, stands_for: &[Uuid]) -> Vec<u8> {
    volume.runtime.block_on(async {
        let mut layers = Vec::new();
        for listed in list {
            let file = local(&volume.path(listed.file.as_ref().unwrap()));
            let mut layer = proven(file).await.unwrap();
            if listed.id == merged {
                let ids = StandIns::new(stands_for).unwrap();
                layer.proof = layer.proof.with_stand_ins(ids).unwrap();
            }
            layers.push(layer);
        }
        let lower = pplx_space_disk_engine::lsmt_file::open_files_ro(&layers)
            .await
            .unwrap();
        let mut disk = vec![1; usize::try_from(volume.virtual_size).unwrap()];
        let top = tempfile::tempdir().unwrap();
        let mut info = LayerInfo::new(
            local(&top.path().join("data")),
            Some(local(&top.path().join("index"))),
            volume.virtual_size,
        );
        info.parent_uuid = Some(lower.get_uuid(0).unwrap());
        let upper = create_file_rw(info).await.unwrap();
        let stack = stack_files(upper, &lower).await.unwrap();
        assert_eq!(stack.read_at_into(0, &mut disk).await.unwrap(), disk.len());
        disk
    })
}

/// Takes the job of the build `act` to its offer, with the real helper, and
/// adopts it as a caller's record would. The answers of the store and of the
/// control plane are handed in.
fn adopt(volume: &Volume, merge: &mut VolumeMerge, list: &mut Vec<ListLayer>, act: JobAct) -> Uuid {
    let ActKind::Build(request) = act.kind().clone() else {
        panic!("{:?}", act.kind());
    };
    let outcome = volume.helper(&request, &volume.engine());
    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
    let ticket = act.ticket;
    drop(act.claim);
    let outcome = Outcome::Build(outcome);
    merge.commit(Done { outcome, ticket }).unwrap();
    let key = format!("stored/{}", request.merged);
    for _ in 0..2 {
        let act = next_act(merge, list);
        let outcome = match act.kind() {
            ActKind::Register(_) => Outcome::Register(RegisterOutcome::Done {
                list_version: Some(7),
            }),
            ActKind::Upload(_) => Outcome::Upload(UploadOutcome::Stored { key: key.clone() }),
            other => panic!("{other:?}"),
        };
        let ticket = act.ticket;
        merge.commit(Done { outcome, ticket }).unwrap();
    }
    let offer = merge.ready_merge().unwrap().expect("an offer");
    let run: Vec<Uuid> = request.run.iter().map(|layer| layer.id).collect();
    assert_eq!(offer.run, run);
    let merged = ListLayer {
        id: offer.merged,
        size: offer.size,
        holds_point: false,
        mappings: 1,
        digest: Some(offer.digest),
        file: Some(offer.file),
        key: Some(offer.key),
        stands_for: request.stands_for,
    };
    let first = list.iter().position(|layer| layer.id == run[0]).unwrap();
    list.splice(first..first + run.len(), [merged]);
    merge.adopted(offer.merged).unwrap();
    offer.merged
}

/// Runs the build of a job with the real helper, after the trailer of the
/// oldest layer of its run was made to put the index where `damage` says. The
/// build is refused with `words`, no merged file has its name, and the job
/// still holds its run.
fn a_job_refuses_a_damaged_index(
    damage: impl FnOnce(&mut Vec<u8>, &HeaderTrailer) -> u64,
    words: &str,
) {
    let volume = Volume::new(SIZE, &layers());
    let list = listed(&volume);
    let (mut merge, _) = take_up(&volume, &list);
    let act = next_act(&mut merge, &list);
    let ActKind::Build(mut request) = act.kind().clone() else {
        panic!("{:?}", act.kind());
    };
    // The newest layer of a run is also opened the normal way before the
    // merge reads it, so the oldest is damaged.
    let path = volume.path(request.run[0].file.as_ref().unwrap());
    let mut bytes = fs::read(&path).unwrap();
    let at = bytes.len() - 4096;
    let (mut trailer, _) = HeaderTrailer::read_from_prefix(&bytes[at..]).unwrap();
    let index_offset = damage(&mut bytes, &trailer);
    trailer.index_offset = index_offset.into();
    let at = bytes.len() - 4096;
    bytes[at..at + trailer.as_bytes().len()].copy_from_slice(trailer.as_bytes());
    // The record is of the file as it is now: the index is what is refused.
    request.run[0].digest = Some(sha(&bytes));
    request.run[0].size = bytes.len() as u64;
    fs::write(&path, bytes).unwrap();

    let outcome = volume.helper(&request, &volume.engine());
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(
        reason.contains("cannot build the merged file: layer 0 of the run: ")
            && reason.contains(words),
        "{reason}"
    );
    merge
        .commit(Done {
            outcome: Outcome::Build(outcome),
            ticket: act.ticket,
        })
        .unwrap();

    assert!(!volume.path(&request.file).exists());
    assert!(!volume.path(&merged_temporary_name(&request.file)).exists());
    let mut held: Vec<Uuid> = request.run.iter().map(|layer| layer.id).collect();
    held.push(request.merged);
    assert_eq!(merge.pinned_layers(), held);
}

#[test]
fn a_job_refuses_an_index_place_outside_the_data() {
    a_job_refuses_a_damaged_index(|_, _| 0, "index starts at 0, inside the header block");
}

#[test]
fn a_job_refuses_a_cut_index() {
    a_job_refuses_a_damaged_index(
        |bytes, trailer| {
            // Half a record of the index stays, before the trailer block.
            let index_offset = trailer.index_offset.get();
            let kept = usize::try_from(index_offset).unwrap() + 8;
            bytes.drain(kept..bytes.len() - 4096);
            index_offset
        },
        "past the start of the trailer block",
    );
}

#[test]
fn a_job_refuses_an_index_place_that_would_give_no_records() {
    a_job_refuses_a_damaged_index(|_, _| 2048, "index starts at 2048, inside the header block");
}

#[test]
fn a_job_refuses_an_index_record_of_length_0() {
    a_job_refuses_a_damaged_index(
        |bytes, trailer| {
            let index_offset = trailer.index_offset.get();
            let at = usize::try_from(index_offset).unwrap();
            bytes[at..at + 16].fill(0);
            index_offset
        },
        "index record 0 has length 0",
    );
}

/// The two oldest layers are not for a run: their digests are not known, or a
/// checkpoint names the newer of them. The merged layer names it as its parent.
#[test]
fn a_merge_above_layers_that_no_run_takes_reads_the_same() {
    for point in [false, true] {
        let volume = Volume::new(SIZE, &layers());
        let mut list = listed(&volume);
        if point {
            list[1].holds_point = true;
        } else {
            list[0].digest = None;
            list[1].digest = None;
        }
        let disk = served(&volume, &list, Uuid::nil(), &[]);
        let (mut merge, _) = take_up(&volume, &list);
        let act = next_act(&mut merge, &list);
        let ActKind::Build(request) = act.kind().clone() else {
            panic!("{:?}", act.kind());
        };
        assert_eq!(request.under, Some(layer_id(1)), "point: {point}");
        let run: Vec<Uuid> = request.run.iter().map(|layer| layer.id).collect();
        assert_eq!(run, [layer_id(2), layer_id(3)], "point: {point}");

        let outcome = volume.helper(&request, &volume.engine());

        assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
        let merged = local(&volume.path(&request.file));
        let parent = volume.runtime.block_on(read_sealed_parent_uuid(&merged));
        assert_eq!(parent.unwrap(), Some(layer_id(1)), "point: {point}");
        list.splice(2..4, [listed_as(&volume, &request.file, request.merged)]);
        let after = served(&volume, &list, request.merged, &request.stands_for);
        assert!(after == disk, "point: {point}");
    }
}

/// The pick takes a pair under newer layers, the helper builds it from the real
/// files, and it is adopted. A new serving of the adopted list, without the
/// replaced files, reads the same disk, also with a write to the merged range
/// saved after the pick.
#[test]
fn a_pair_picked_under_newer_layers_is_adopted_and_served_the_same() {
    for written_after in [false, true] {
        // Each layer writes sector 0 and two sectors of its own. Layer 3 makes
        // a sector that layer 2 wrote zero.
        let made: Vec<Layer> = (0..6_u64)
            .map(|place| {
                let byte = u8::try_from(place).unwrap() + 1;
                let mut made = layer(&[(0, 1, byte), (8 + place, 2, byte)], &[]);
                if place == 2 {
                    made.writes.push((20, 1, byte));
                }
                if place == 3 {
                    made.zeros.push((20, 1));
                }
                made
            })
            .collect();
        let volume = Volume::new(SIZE, &made);
        let mut list = listed(&volume);
        list[1].holds_point = true;
        list[4].holds_point = true;
        let (mut merge, _) = take_up(&volume, &list);
        let act = next_act(&mut merge, &list);
        let ActKind::Build(request) = act.kind().clone() else {
            panic!("{:?}", act.kind());
        };
        let run: Vec<Uuid> = request.run.iter().map(|layer| layer.id).collect();
        assert_eq!(run, [layer_id(2), layer_id(3)]);

        // A save after the pick, over every sector of the run.
        if written_after {
            let newer = layer(&[(10, 4, 200)], &[]);
            let parent = Some(layer_id(5));
            volume.seal("newer.layer", layer_id(6), parent, SIZE, &newer);
            list.push(listed_as(&volume, "newer.layer", layer_id(6)));
        }
        let disk = served(&volume, &list, Uuid::nil(), &[]);

        let offered = adopt(&volume, &mut merge, &mut list, act);
        drop(merge);

        // Stopped. The next serving has the adopted list and not the old files.
        for replaced in ["2.layer", "3.layer"] {
            fs::remove_file(volume.path(replaced)).unwrap();
        }
        let (merge, found) = take_up(&volume, &list);
        assert_eq!(found, TakeUp::NoJob);
        assert_eq!(merge.pinned_layers(), Vec::<Uuid>::new());
        let after = served(&volume, &list, offered, &request.stands_for);
        assert!(after == disk, "written after: {written_after}");
        assert_eq!(after[20 * 512 + 8], 0);
        let newest = if written_after { 200 } else { 4 };
        assert_eq!(after[11 * 512 + 8], newest);
    }
}

/// A merged layer is merged again, and so is a run that lies on one. Both need
/// the ids that the first merged layer answers to, from the list.
#[test]
fn a_merged_layer_in_a_run_and_under_a_run_is_merged_and_served_the_same() {
    for under_the_run in [false, true] {
        let made: Vec<Layer> = (0..7_u64)
            .map(|place| {
                let byte = u8::try_from(place).unwrap() + 1;
                layer(&[(0, 1, byte), (8 + place, 2, byte)], &[])
            })
            .collect();
        let volume = Volume::new(SIZE, &made);
        let mut list = listed(&volume);
        list[1].holds_point = true;
        list[4].holds_point = true;
        let (mut merge, _) = take_up(&volume, &list);
        let act = next_act(&mut merge, &list);
        let first = adopt(&volume, &mut merge, &mut list, act);
        assert_eq!(list[2].id, first);
        assert_eq!(list[2].stands_for, [layer_id(3)]);
        drop(merge);

        // A checkpoint moves, so that the next run takes the merged layer or
        // starts just above it.
        if under_the_run {
            list[2].holds_point = true;
            list[3].holds_point = false;
        } else {
            list[1].holds_point = false;
        }
        let disk = served(&volume, &list, first, &[layer_id(3)]);
        let (mut merge, _) = take_up_as(&volume, &list, 10);
        let act = next_act(&mut merge, &list);
        let ActKind::Build(request) = act.kind().clone() else {
            panic!("{:?}", act.kind());
        };
        let run: Vec<Uuid> = request.run.iter().map(|layer| layer.id).collect();
        if under_the_run {
            assert_eq!(run, [layer_id(4), layer_id(5)]);
            assert_eq!(request.under, Some(first));
            assert_eq!(request.under_stands_for, [layer_id(3)]);
        } else {
            assert_eq!(run, [layer_id(0), layer_id(1), first]);
            assert_eq!(request.stands_for, [first, layer_id(3)]);
        }

        let second = adopt(&volume, &mut merge, &mut list, act);

        let after = served(&volume, &list, second, &request.stands_for);
        assert!(after == disk, "under the run: {under_the_run}");
    }
}
