//! The test model of lists of layers, and the checks of a merge.
//!
//! A layer of the model is an index and the bytes of its file, as a sealed layer has them. A
//! volume is a list of layers, the oldest first, and the writes that are not sealed yet. A
//! read goes through the crate's merge of the indexes of the list. The offsets and the
//! lengths are in sectors as in the crate, and a model file keeps one word of 8 bytes for
//! each sector, not 512 bytes.
//!
//! A merge of the model makes the file of the new layer twice. The copy step of the crate,
//! `copy_pieces`, makes it from files with sectors of 512 bytes, which the model makes from
//! the words for the time of the merge. The model also makes it with a copy of its own, in
//! memory. The two files must be equal, and the list goes on with the one of the copy step.
//!
//! The oracle does not use that merge. Each layer also keeps what it did to each sector of the
//! device, in a plain array: nothing, a discard, or a write with the number of its content.
//! The oracle lays these arrays one on the other, the oldest first. Each write of a sector
//! gets a new number, and the word of the sector is that number, so a word that comes from a
//! wrong offset or a wrong layer does not compare equal.

use super::files::{MemFile, block_on};
use crate::lsmt_file::merge::copy::{CopySource, copy_pieces};
use crate::lsmt_file::merge::{MergePlan, plan_merge};
use crate::lsmt_index::format::{DiskSegmentMapping, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{
    LogIndex, MutableIndex, ReadOnlyIndex, Segment, SegmentMapping, compress_raw_index,
    compress_raw_index_predict,
};
use std::cell::Cell;
use std::rc::Rc;

/// The bytes that a model file keeps for a sector: one word.
pub(super) const SECTOR_BYTES: usize = 8;
/// The bytes of a sector in a file that the copy step reads or writes.
const FILE_SECTOR: usize = 512;
/// The sizes of the buffer of the copy step, in sectors. A merge takes one of them by its
/// place in the list and by its plan, so a piece is shorter than the buffer, as long as it,
/// or many buffers long.
const COPY_BUFFERS: [usize; 4] = [1, 2, 5, 64];
/// The first sector of the data of a file: a file starts with a header block of 8 sectors.
pub(super) const DATA_START: u64 = 8;
/// The byte of the header block of a model file. No write has a word of it as content, so a
/// copy that reads the header block shows.
const HEADER_FILL: u8 = 0xEE;
/// The most layers of a list: the crate's merge, which a read uses, takes 256 indexes.
pub(super) const MAX_LAYERS: usize = 256;

/// What a layer did to a sector, or what a device holds in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sector {
    /// Not written and not discarded. On a device it reads as zeros.
    Untouched,
    /// Discarded: it reads as zeros and hides the layers below.
    Zero,
    /// Written, with the number of the content.
    Data(u64),
}

fn us(value: u64) -> usize {
    usize::try_from(value).unwrap()
}

/// The byte offset of a sector.
fn at(sector: u64) -> usize {
    us(sector) * SECTOR_BYTES
}

/// The word of a sector with the content `number`. The numbers of the writes start at 1, so
/// the word of a written sector is never the word of zeros.
fn fill(number: u64) -> [u8; SECTOR_BYTES] {
    number.to_le_bytes()
}

/// The number that the word of a sector holds.
fn number_of(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("the word of one sector"))
}

/// The bytes of a device that holds `sectors`.
pub(super) fn image(sectors: &[Sector]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(sectors.len() * SECTOR_BYTES);
    for sector in sectors {
        let number = match sector {
            Sector::Untouched | Sector::Zero => 0,
            Sector::Data(number) => *number,
        };
        bytes.extend_from_slice(&fill(number));
    }
    bytes
}

/// Fails with the first sector at which two devices, or two model files, differ.
pub(super) fn assert_same_image(got: &[u8], want: &[u8], what: &str) {
    assert_eq!(got.len(), want.len(), "{what}: the sizes differ");
    let pairs = got.chunks(SECTOR_BYTES).zip(want.chunks(SECTOR_BYTES));
    for (sector, (got, want)) in pairs.enumerate() {
        assert!(
            got == want,
            "{what}: sector {sector} holds {:#x}, want {:#x}",
            number_of(got),
            number_of(want),
        );
    }
}

/// How a seal turns the open mappings into the index of the layer.
#[derive(Debug, Clone, Copy)]
pub(super) enum SealForm {
    /// The mappings as the open index holds them, as `close_seal` of the source writes them.
    AsDumped,
    /// The mappings after `compress_raw_index`.
    Compressed,
    /// Neighbors joined with no limit of the length. A record cannot hold such a mapping,
    /// and `ReadOnlyIndex::new` takes it.
    JoinedPastRecord,
}

fn join_past_record(mappings: &mut Vec<SegmentMapping>) {
    mappings.dedup_by(|next, kept| {
        let joins = kept.end() == next.offset()
            && kept.zeroed == next.zeroed
            && (kept.zeroed || kept.mend() == next.moffset);
        if joins {
            kept.segment.length += next.length();
        }
        joins
    });
}

/// A sealed layer.
pub(super) struct Layer {
    pub(super) index: ReadOnlyIndex,
    /// The bytes of the file from its start: the header block, then the data.
    pub(super) file: Vec<u8>,
    /// What the layer did to each sector of the device. A merged layer has what its run did.
    effect: Vec<Sector>,
}

/// The writes of a volume that are not sealed yet.
struct Open {
    index: MutableIndex,
    file: Vec<u8>,
    effect: Vec<Sector>,
}

impl Open {
    fn new(device: u32) -> Self {
        Self {
            index: MutableIndex::new(),
            file: vec![HEADER_FILL; at(DATA_START)],
            effect: vec![Sector::Untouched; us(u64::from(device))],
        }
    }
}

/// Lays what each layer did on a plain array, the oldest layer first.
fn lay(layers: &[Rc<Layer>], device: u32) -> Vec<Sector> {
    let mut sectors = vec![Sector::Untouched; us(u64::from(device))];
    for layer in layers {
        for (sector, did) in sectors.iter_mut().zip(&layer.effect) {
            if *did != Sector::Untouched {
                *sector = *did;
            }
        }
    }
    sectors
}

/// Reads the device through a list of layers with the crate's merge of their indexes.
fn read_list(layers: &[Rc<Layer>], device: u32) -> Vec<u8> {
    let newest_first: Vec<&Layer> = layers.iter().rev().map(Rc::as_ref).collect();
    let indexes: Vec<&ReadOnlyIndex> = newest_first.iter().map(|layer| &layer.index).collect();
    let merged = ReadOnlyIndex::merge(&indexes).unwrap();
    let mut found = Vec::new();
    merged.lookup(Segment::new(0, device), &mut found);

    let mut bytes = vec![0; at(u64::from(device))];
    for m in found.iter().filter(|m| !m.zeroed) {
        let layer = newest_first[usize::from(m.tag)];
        let length = at(u64::from(m.length()));
        let source = &layer.file[at(m.moffset)..][..length];
        bytes[at(m.offset())..][..length].copy_from_slice(source);
    }
    bytes
}

/// What a layer does to each sector, read from its index and the bytes of its file.
fn effect_of(index: &ReadOnlyIndex, file: &[u8], device: u32) -> Vec<Sector> {
    let mut sectors = vec![Sector::Untouched; us(u64::from(device))];
    for m in index.mappings() {
        for i in 0..u64::from(m.length()) {
            sectors[us(m.offset() + i)] = if m.zeroed {
                Sector::Zero
            } else {
                let bytes = &file[at(m.moffset + i)..][..SECTOR_BYTES];
                Sector::Data(number_of(bytes))
            };
        }
    }
    sectors
}

/// Checks what the plan promises of itself, without a layer.
pub(super) fn check_plan(plan: &MergePlan, data_start: u64) {
    let mut floor = 0;
    let mut packed = data_start;
    for m in &plan.mappings {
        assert!(m.length() > 0, "{m:?} is empty");
        assert!(m.length() <= Segment::MAX_LENGTH, "{m:?} is too long");
        assert!(
            m.offset() >= floor,
            "{m:?} is not after the mapping before it"
        );
        floor = m.end();
        assert_eq!(m.tag, 0);
        let record = DiskSegmentMapping::from_memory(m).unwrap();
        assert_eq!(record.to_memory().unwrap(), *m);
        if m.zeroed {
            assert_eq!(m.moffset, NO_PHYSICAL_OFFSET, "{m:?} has data");
        } else {
            assert_eq!(
                m.moffset, packed,
                "{m:?} leaves a gap or an overlap in the data"
            );
            packed = m.mend();
        }
    }
    assert_eq!(packed, plan.data_end);
    assert_eq!(
        compress_raw_index_predict(&plan.mappings),
        plan.mappings.len(),
        "the index is not compressed"
    );

    let mut target = data_start;
    for piece in &plan.copies {
        assert!(piece.length > 0, "{piece:?} is empty");
        assert_eq!(piece.target, target, "{piece:?} leaves a gap or an overlap");
        target += u64::from(piece.length);
    }
    assert_eq!(target, plan.data_end);
}

/// Makes the file of the new layer in memory, without the copy step of the crate: a header
/// block, then each piece of the copy list.
fn apply_copies(plan: &MergePlan, run: &[Rc<Layer>], data_start: u64) -> Vec<u8> {
    let mut file = vec![HEADER_FILL; at(data_start)];
    let mut copied = 0;
    for piece in &plan.copies {
        assert_eq!(file.len(), at(piece.target), "{piece:?} is not at the end");
        assert!(
            piece.source >= DATA_START,
            "{piece:?} reads the header block"
        );
        let length = at(u64::from(piece.length));
        // The index panics when the piece is not inside its source file.
        let source = &run[piece.layer].file[at(piece.source)..][..length];
        file.extend_from_slice(source);
        copied += length;
    }
    assert_eq!(file.len() - at(data_start), copied);
    assert_eq!(file.len(), at(plan.data_end));
    file
}

/// The 512 bytes of a sector whose word is `word`. Each group of 8 bytes is the word with
/// the place of the group in its top byte, and the first group is the word itself. Bytes
/// from another sector or from another place in a sector do not compare equal.
fn sector_of(word: u64) -> [u8; FILE_SECTOR] {
    let mut sector = [0; FILE_SECTOR];
    for (group, bytes) in (0_u64..).zip(sector.chunks_mut(SECTOR_BYTES)) {
        bytes.copy_from_slice(&(word ^ (group << 56)).to_le_bytes());
    }
    sector
}

/// A model file with sectors of 512 bytes, as the copy step reads it.
fn in_sectors(file: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(file.len() / SECTOR_BYTES * FILE_SECTOR);
    for word in file.chunks(SECTOR_BYTES) {
        bytes.extend_from_slice(&sector_of(number_of(word)));
    }
    bytes
}

/// Makes the file of the new layer with the copy step of the crate: each layer of the run
/// is a file with sectors of 512 bytes, and the new file is one that starts empty. Checks
/// what the copy step promises, and gives the new file in the words of the model, with the
/// header block that the copy step does not write.
fn copy_run(plan: &MergePlan, run: &[Rc<Layer>], data_start: u64, buffer: usize) -> Vec<u8> {
    let files: Vec<MemFile> = run
        .iter()
        .map(|layer| MemFile::new(in_sectors(&layer.file)))
        .collect();
    let sources: Vec<CopySource<'_>> = files
        .iter()
        .map(|file| CopySource {
            file,
            size: file.len(),
        })
        .collect();
    let target = MemFile::empty();
    let mut seen = Vec::new();
    let sink = |chunk: &[u8]| seen.extend_from_slice(chunk);
    let copied = block_on(copy_pieces(&sources, &target, plan, buffer, sink)).unwrap();

    let sector_bytes = u64::try_from(FILE_SECTOR).unwrap();
    assert_eq!(copied, (plan.data_end - data_start) * sector_bytes);
    let mut next = data_start * sector_bytes;
    for write in target.writes() {
        assert!(write.len <= buffer, "{write:?} is longer than the buffer");
        assert_eq!(
            write.offset, next,
            "{write:?} is not at the end of the data"
        );
        next += u64::try_from(write.len).unwrap();
    }
    assert_eq!(next, plan.data_end * sector_bytes);

    let mut file = vec![HEADER_FILL; at(data_start)];
    let made = target.bytes();
    if plan.copies.is_empty() {
        assert!(made.is_empty(), "a plan with no piece wrote the new file");
        assert!(seen.is_empty(), "a plan with no piece called the sink");
        return file;
    }
    assert_eq!(made.len(), us(plan.data_end) * FILE_SECTOR);
    let (header, data) = made.split_at(us(data_start) * FILE_SECTOR);
    assert!(
        header.iter().all(|byte| *byte == 0),
        "the copy step wrote the header block"
    );
    assert!(
        seen == data,
        "the sink did not see the data of the new file"
    );
    for (place, sector) in data.chunks(FILE_SECTOR).enumerate() {
        let (word, _) = sector.split_at(SECTOR_BYTES);
        assert!(
            *sector == sector_of(number_of(word)),
            "sector {place} of the data is not the sector of one word"
        );
        file.extend_from_slice(word);
    }
    file
}

/// What a merge of the model did.
pub(super) struct Merged {
    pub(super) plan: MergePlan,
    /// The layers of the run.
    pub(super) run: usize,
    /// Whether the run started at the oldest layer of the list.
    pub(super) at_bottom: bool,
    /// The layers of the run that had no mapping.
    pub(super) empty_layers: usize,
    /// The sectors that the run set to zero over data of a layer under the run.
    pub(super) hidden: usize,
}

/// A list of sealed layers, the oldest first, and the open writes on top of it.
pub(super) struct Volume {
    device: u32,
    layers: Vec<Rc<Layer>>,
    /// For each layer, whether it holds a point.
    points: Vec<bool>,
    open: Open,
    /// The last number given to a written sector. A fork shares it with its parent.
    numbers: Rc<Cell<u64>>,
}

impl Volume {
    /// A volume with no layer, on a device of `device` sectors.
    pub(super) fn new(device: u32) -> Self {
        Self {
            device,
            layers: Vec::new(),
            points: Vec::new(),
            open: Open::new(device),
            numbers: Rc::new(Cell::new(0)),
        }
    }

    pub(super) fn layers(&self) -> usize {
        self.layers.len()
    }

    pub(super) fn layer(&self, layer: usize) -> &Layer {
        &self.layers[layer]
    }

    /// Writes new content to a range. One mapping of the open index holds at most
    /// `Segment::MAX_LENGTH` sectors, so a longer write is several mappings.
    pub(super) fn write(&mut self, mut offset: u64, mut length: u32) {
        assert!(offset + u64::from(length) <= u64::from(self.device));
        while length > 0 {
            let part = length.min(Segment::MAX_LENGTH);
            let moffset = u64::try_from(self.open.file.len() / SECTOR_BYTES).unwrap();
            for sector in offset..offset + u64::from(part) {
                let number = self.numbers.get() + 1;
                self.numbers.set(number);
                self.open.file.extend_from_slice(&fill(number));
                self.open.effect[us(sector)] = Sector::Data(number);
            }
            let mapping = SegmentMapping::new(offset, part, moffset, false, 0);
            self.open.index.insert(mapping).unwrap();
            offset += u64::from(part);
            length -= part;
        }
    }

    /// Discards a range: a zero mapping, with no data.
    pub(super) fn discard(&mut self, mut offset: u64, mut length: u32) {
        assert!(offset + u64::from(length) <= u64::from(self.device));
        while length > 0 {
            let part = length.min(Segment::MAX_LENGTH);
            for sector in offset..offset + u64::from(part) {
                self.open.effect[us(sector)] = Sector::Zero;
            }
            let mapping = SegmentMapping::new(offset, part, NO_PHYSICAL_OFFSET, true, 0);
            self.open.index.insert(mapping).unwrap();
            offset += u64::from(part);
            length -= part;
        }
    }

    /// Makes the open writes the newest layer of the list. With no open write the layer is
    /// empty.
    pub(super) fn seal(&mut self, form: SealForm) {
        assert!(self.layers.len() < MAX_LAYERS);
        let open = std::mem::replace(&mut self.open, Open::new(self.device));
        let mut mappings = open.index.dump();
        match form {
            SealForm::AsDumped => {}
            SealForm::Compressed => {
                compress_raw_index(&mut mappings);
            }
            SealForm::JoinedPastRecord => join_past_record(&mut mappings),
        }
        self.layers.push(Rc::new(Layer {
            index: ReadOnlyIndex::new(mappings).unwrap(),
            file: open.file,
            effect: open.effect,
        }));
        self.points.push(false);
    }

    /// Takes a point on the newest layer. Returns `false` when the list is empty.
    pub(super) fn take_point(&mut self) -> bool {
        match self.points.last_mut() {
            Some(point) => {
                *point = true;
                true
            }
            None => false,
        }
    }

    /// The layers that hold a point.
    pub(super) fn points(&self) -> Vec<usize> {
        let points = self.points.iter().enumerate();
        points
            .filter(|(_, point)| **point)
            .map(|(layer, _)| layer)
            .collect()
    }

    pub(super) fn drop_point(&mut self, layer: usize) {
        assert!(self.points[layer]);
        self.points[layer] = false;
    }

    /// Cuts the list back to a layer that holds a point. The open writes are lost.
    pub(super) fn rollback(&mut self, layer: usize) {
        assert!(self.points[layer]);
        self.layers.truncate(layer + 1);
        self.points.truncate(layer + 1);
        self.open = Open::new(self.device);
    }

    /// A child with a copy of the list as it is. The open writes stay with the parent.
    pub(super) fn fork(&self) -> Self {
        Self {
            device: self.device,
            layers: self.layers.clone(),
            points: self.points.clone(),
            open: Open::new(self.device),
            numbers: Rc::clone(&self.numbers),
        }
    }

    /// The parts of the list that a merge may take from, each as its first layer and its
    /// count of layers: neighbors without a point, never the newest layer, two or more.
    pub(super) fn runs(&self) -> Vec<(usize, usize)> {
        let Some((_, older)) = self.points.split_last() else {
            return Vec::new();
        };
        let mut runs = Vec::new();
        let mut start = 0;
        for (layer, point) in older.iter().chain([&true]).enumerate() {
            if *point {
                if layer - start >= 2 {
                    runs.push((start, layer - start));
                }
                start = layer + 1;
            }
        }
        runs
    }

    /// The bytes of the device, read through the list.
    pub(super) fn read(&self) -> Vec<u8> {
        read_list(&self.layers, self.device)
    }

    /// What the device holds by the oracle.
    pub(super) fn oracle(&self) -> Vec<Sector> {
        lay(&self.layers, self.device)
    }

    /// Checks that a read through the list gives what the oracle holds.
    pub(super) fn check_read(&self, what: &str) {
        assert_same_image(&self.read(), &image(&self.oracle()), what);
    }

    /// Merges `count` layers from `start`: makes the plan, makes the file of the new layer
    /// from it with the copy step of the crate, checks the layer against the run, and puts it
    /// in the place of the run.
    fn merge(&mut self, start: usize, count: usize) -> Merged {
        let end = start + count;
        assert!(count >= 2, "a run has two or more layers");
        assert!(
            end < self.layers.len(),
            "a run does not take the newest layer"
        );
        assert!(
            !self.points[start..end].contains(&true),
            "a run holds no point"
        );
        let run = &self.layers[start..end];

        let indexes: Vec<&ReadOnlyIndex> = run.iter().map(|layer| &layer.index).collect();
        let plan = plan_merge(&indexes, DATA_START).unwrap();
        check_plan(&plan, DATA_START);
        let buffer = COPY_BUFFERS[(start + count + plan.copies.len()) % COPY_BUFFERS.len()];
        let file = copy_run(&plan, run, DATA_START, buffer * FILE_SECTOR);
        // The copy of the model is the other side: the two files hold the same words.
        assert_same_image(
            &file,
            &apply_copies(&plan, run, DATA_START),
            "the file of the copy step, against the copy of the model",
        );
        let index = ReadOnlyIndex::new(plan.mappings.clone()).unwrap();

        // The new layer alone does to each sector what the run alone does: the newest write
        // or discard of the run, and nothing where the run did nothing.
        let effect = lay(run, self.device);
        let made = effect_of(&index, &file, self.device);
        for (sector, (made, want)) in made.iter().zip(&effect).enumerate() {
            assert!(
                made == want,
                "sector {sector} of the new layer: {made:x?}, want {want:x?}"
            );
        }

        let under = lay(&self.layers[..start], self.device);
        let zeros = effect.iter().zip(&under).enumerate();
        let hidden: Vec<usize> = zeros
            .filter(|(_, (did, under))| **did == Sector::Zero && matches!(under, Sector::Data(_)))
            .map(|(sector, _)| sector)
            .collect();
        let empty_layers = indexes
            .iter()
            .filter(|index| index.mappings().is_empty())
            .count();

        let merged = Rc::new(Layer {
            index,
            file,
            effect,
        });
        self.layers.splice(start..end, [merged]);
        self.points.splice(start..end, [false]);

        // A sector that the run set to zero over older data reads as zeros through the new
        // layer and the layers under it.
        let through = read_list(&self.layers[..=start], self.device);
        for sector in &hidden {
            let bytes = &through[sector * SECTOR_BYTES..][..SECTOR_BYTES];
            assert_eq!(number_of(bytes), 0, "sector {sector} shows older data");
        }

        Merged {
            plan,
            run: count,
            at_bottom: start == 0,
            empty_layers,
            hidden: hidden.len(),
        }
    }
}

/// Merges a run of one volume and checks every volume: a read through its list gives what it
/// gave before the merge and what the oracle holds.
pub(super) fn merge_and_check(
    volumes: &mut [Volume],
    volume: usize,
    start: usize,
    count: usize,
) -> Merged {
    let before: Vec<Vec<u8>> = volumes.iter().map(Volume::read).collect();
    let merged = volumes[volume].merge(start, count);
    for (other, (list, before)) in volumes.iter().zip(&before).enumerate() {
        let after = list.read();
        let what = format!("volume {other} after a merge in volume {volume}");
        assert_same_image(
            &after,
            before,
            &format!("{what}, against the read before it"),
        );
        assert_same_image(
            &after,
            &image(&list.oracle()),
            &format!("{what}, against the oracle"),
        );
    }
    merged
}
