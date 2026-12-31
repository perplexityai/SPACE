//! The fixed cases of the copy step, and what it refuses.

use super::files::{Call, Fault, MemFile, assert_send};
use crate::lsmt_file::error::{FileError, Result};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::copy::{
    CopyError, CopyReads, CopySource, DEFAULT_COPY_BUFFER_BYTES, SECTOR_BYTES, copy_pieces,
    copy_pieces_ahead, copy_pieces_in_flight,
};
use crate::lsmt_file::merge::{CopyPiece, MergePlan, plan_merge};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The bytes of a sector, as a length of memory.
const SECTOR: usize = 512;
/// The first sector of the data of a file: a file starts with a header block of 8 sectors.
const DATA_START: u64 = 8;

/// The bytes of the file of a layer with `sectors` sectors. Each group of 8 bytes holds the
/// layer, its sector and its place in the sector, so bytes from another layer, from another
/// sector or from another place in a sector do not compare equal.
fn layer_file(layer: u64, sectors: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    for sector in 0..sectors {
        for group in 0..64 {
            let word: u64 = ((layer + 1) << 48) | (sector << 16) | group;
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }
    bytes
}

/// The bytes of `count` sectors of a file from the sector `from`.
fn sectors(bytes: &[u8], from: usize, count: usize) -> &[u8] {
    &bytes[from * SECTOR..][..count * SECTOR]
}

fn piece(layer: usize, source: u64, target: u64, length: u32) -> CopyPiece {
    CopyPiece {
        layer,
        source,
        target,
        length,
    }
}

/// A plan with a copy list and no index: the copy step reads the copy list only.
fn plan(copies: Vec<CopyPiece>) -> MergePlan {
    let data_end = copies.last().map_or(DATA_START, |last| {
        last.target.saturating_add(u64::from(last.length))
    });
    MergePlan {
        mappings: Vec::new(),
        copies,
        data_end,
    }
}

fn call(sector: u64, sectors: usize) -> Call {
    Call {
        offset: sector * SECTOR_BYTES,
        len: sectors * SECTOR,
    }
}

/// What a copy returned and what its sink saw.
struct Copied {
    result: Result<u64, CopyError>,
    chunks: Vec<Vec<u8>>,
}

/// Copies with each source at the size of its file.
async fn copy(sources: &[&MemFile], target: &MemFile, plan: &MergePlan, buffer: usize) -> Copied {
    let sized: Vec<(&MemFile, u64)> = sources.iter().map(|file| (*file, file.len())).collect();
    copy_sized(&sized, target, plan, buffer).await
}

/// Copies with each source at the size that the test gives for it.
async fn copy_sized(
    sources: &[(&MemFile, u64)],
    target: &MemFile,
    plan: &MergePlan,
    buffer: usize,
) -> Copied {
    let sources: Vec<CopySource<'_>> = sources
        .iter()
        .map(|(file, size)| CopySource {
            file: *file,
            size: *size,
        })
        .collect();
    let mut chunks = Vec::new();
    let sink = |chunk: &[u8]| chunks.push(chunk.to_vec());
    let result = assert_send(copy_pieces(&sources, target, plan, buffer, sink)).await;
    Copied { result, chunks }
}

/// Fails when a copy read a source, wrote the new file or called the sink.
fn assert_nothing_done(copied: &Copied, sources: &[&MemFile], target: &MemFile) {
    for source in sources {
        assert!(source.reads().is_empty());
    }
    assert!(target.writes().is_empty());
    assert_eq!(target.len(), 0);
    assert!(copied.chunks.is_empty());
}

/// A piece of 11 sectors with a buffer of 4 sectors is three reads and three writes, each at
/// its own offset. The piece ends at the last byte of its source. The bytes before the data
/// are not written.
#[tokio::test]
async fn a_piece_longer_than_the_buffer_is_copied_in_chunks() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 9, 8, 11)]);

    let copied = copy(&[&source], &target, &plan, 4 * SECTOR).await;

    assert_eq!(copied.result.unwrap(), 11 * SECTOR_BYTES);
    assert_eq!(source.reads(), [call(9, 4), call(13, 4), call(17, 3)]);
    assert_eq!(target.writes(), [call(8, 4), call(12, 4), call(16, 3)]);
    let made = target.bytes();
    assert_eq!(made.len(), 19 * SECTOR);
    assert!(sectors(&made, 0, 8).iter().all(|byte| *byte == 0));
    assert!(sectors(&made, 8, 11) == sectors(&source.bytes(), 9, 11));
    // The buffer is aligned, as a file that is open for direct I/O needs it.
    let addresses = target.write_addresses();
    assert!(addresses.iter().all(|address| address % 4096 == 0));
}

/// The smallest buffer: every sector is one read and one write.
#[tokio::test]
async fn a_buffer_of_one_sector_copies_sector_by_sector() {
    let older = MemFile::new(layer_file(0, 11));
    let newer = MemFile::new(layer_file(1, 12));
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 3), piece(1, 10, 11, 2)]);

    let copied = copy(&[&older, &newer], &target, &plan, SECTOR).await;

    assert_eq!(copied.result.unwrap(), 5 * SECTOR_BYTES);
    assert_eq!(older.reads(), [call(8, 1), call(9, 1), call(10, 1)]);
    assert_eq!(newer.reads(), [call(10, 1), call(11, 1)]);
    let writes = [8, 9, 10, 11, 12].map(|sector| call(sector, 1));
    assert_eq!(target.writes(), writes);
    let made = target.bytes();
    assert!(sectors(&made, 8, 3) == sectors(&older.bytes(), 8, 3));
    assert!(sectors(&made, 11, 2) == sectors(&newer.bytes(), 10, 2));
}

/// The copy list of a plan of three layers, carried out. The data of the new file is in the
/// order of the virtual offsets, each range from the newest layer that wrote it. With the
/// default buffer each piece is one write.
#[tokio::test]
async fn pieces_of_three_layers_are_copied_in_the_order_of_the_virtual_offsets() {
    let data = |offset, length, moffset| SegmentMapping::new(offset, length, moffset, false, 0);
    let indexes = [
        ReadOnlyIndex::new(vec![data(0, 10, 8)]).unwrap(),
        ReadOnlyIndex::new(vec![data(4, 4, 8), data(30, 2, 12)]).unwrap(),
        ReadOnlyIndex::new(vec![data(20, 3, 9)]).unwrap(),
    ];
    let run: Vec<&ReadOnlyIndex> = indexes.iter().collect();
    let plan = plan_merge(&run, DATA_START).unwrap();
    assert_eq!(
        plan.copies,
        [
            piece(0, 8, 8, 4),
            piece(1, 8, 12, 4),
            piece(0, 16, 16, 2),
            piece(2, 9, 18, 3),
            piece(1, 12, 21, 2),
        ]
    );
    let files = [
        MemFile::new(layer_file(0, 18)),
        MemFile::new(layer_file(1, 14)),
        MemFile::new(layer_file(2, 12)),
    ];
    let target = MemFile::empty();

    let sources: Vec<&MemFile> = files.iter().collect();
    let copied = copy(&sources, &target, &plan, DEFAULT_COPY_BUFFER_BYTES).await;

    assert_eq!(copied.result.unwrap(), 15 * SECTOR_BYTES);
    let writes = [
        call(8, 4),
        call(12, 4),
        call(16, 2),
        call(18, 3),
        call(21, 2),
    ];
    assert_eq!(target.writes(), writes);
    let [oldest, middle, newest] = files.each_ref().map(MemFile::bytes);
    let want = [
        sectors(&oldest, 8, 4),
        sectors(&middle, 8, 4),
        sectors(&oldest, 16, 2),
        sectors(&newest, 9, 3),
        sectors(&middle, 12, 2),
    ]
    .concat();
    assert!(sectors(&target.bytes(), 8, 15) == want);
}

/// The sink gets each chunk once, after its write and in the order of the file: its chunks,
/// one after the other, are the data of the new file. A chunk holds bytes of one piece.
#[tokio::test]
async fn the_sink_sees_the_data_of_the_new_file_in_order() {
    let older = MemFile::new(layer_file(0, 13));
    let newer = MemFile::new(layer_file(1, 12));
    let target = MemFile::empty();
    let plan = plan(vec![
        piece(0, 8, 8, 5),
        piece(1, 8, 13, 1),
        piece(1, 9, 14, 3),
    ]);

    let copied = copy(&[&older, &newer], &target, &plan, 2 * SECTOR).await;

    assert_eq!(copied.result.unwrap(), 9 * SECTOR_BYTES);
    let lengths: Vec<usize> = copied.chunks.iter().map(Vec::len).collect();
    assert_eq!(lengths, [2, 2, 1, 1, 2, 1].map(|count| count * SECTOR));
    let made = target.bytes();
    assert!(copied.chunks.concat() == sectors(&made, 8, 9));
    let writes = [
        call(8, 2),
        call(10, 2),
        call(12, 1),
        call(13, 1),
        call(14, 2),
        call(16, 1),
    ];
    assert_eq!(target.writes(), writes);
}

/// A plan with no data: the copy returns 0, reads and writes nothing, and does not call the
/// sink.
#[tokio::test]
async fn a_plan_without_pieces_copies_nothing() {
    let older = MemFile::new(layer_file(0, 9));
    let newer = MemFile::new(layer_file(1, 9));
    let target = MemFile::empty();

    let copied = copy(&[&older, &newer], &target, &plan(Vec::new()), SECTOR).await;

    assert_eq!(copied.result.as_ref().unwrap(), &0);
    assert_nothing_done(&copied, &[&older, &newer], &target);
}

/// The second piece ends one sector past its source. The copy refuses it before it reads the
/// first piece, which is inside its source, so the new file stays empty.
#[tokio::test]
async fn a_piece_that_ends_past_its_source_is_refused_before_any_write() {
    let older = MemFile::new(layer_file(0, 20));
    let newer = MemFile::new(layer_file(1, 12));
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 12), piece(1, 8, 20, 5)]);

    let copied = copy(&[&older, &newer], &target, &plan, 2 * SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    let size = 12 * SECTOR_BYTES;
    assert!(
        matches!(err, CopyError::PiecePastSource { piece: 1, layer: 1, sector: 8, length: 5, size: s } if *s == size),
        "{err:?}"
    );
    assert_nothing_done(&copied, &[&older, &newer], &target);
}

/// The size is the one that the caller gives, in bytes. A piece that needs the last sector
/// of a file is refused when the size is one byte short of that sector, and taken at the
/// full size. A piece whose end is not a number is refused and does not panic.
#[tokio::test]
async fn a_piece_is_checked_against_the_size_that_the_caller_gives() {
    let source = MemFile::new(layer_file(0, 12));
    let size = 12 * SECTOR_BYTES;
    let last = plan(vec![piece(0, 8, 8, 4)]);

    let target = MemFile::empty();
    let copied = copy_sized(&[(&source, size - 1)], &target, &last, SECTOR).await;
    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(err, CopyError::PiecePastSource { piece: 0, size: s, .. } if *s == size - 1),
        "{err:?}"
    );
    assert_nothing_done(&copied, &[&source], &target);

    let copied = copy_sized(&[(&source, size)], &target, &last, SECTOR).await;
    assert_eq!(copied.result.unwrap(), 4 * SECTOR_BYTES);

    let target = MemFile::empty();
    let source = MemFile::new(layer_file(0, 12));
    let past = plan(vec![piece(0, u64::MAX, 8, 1)]);
    let copied = copy_sized(&[(&source, u64::MAX)], &target, &past, SECTOR).await;
    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::PiecePastSource {
                piece: 0,
                sector: u64::MAX,
                length: 1,
                ..
            }
        ),
        "{err:?}"
    );
    assert_nothing_done(&copied, &[&source], &target);
}

/// The second read of a piece gives one sector of the two that were asked for, in the middle
/// of the file. The copy stops there with the error: it does not write the part, does not
/// read again and does not return as if the piece ended.
#[tokio::test]
async fn a_read_that_gives_a_part_of_a_chunk_is_a_short_read() {
    let fault = Fault::ReadGives {
        call: 1,
        count: SECTOR,
    };
    let source = MemFile::new(layer_file(0, 20)).with_fault(fault);
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 6)]);

    let copied = copy(&[&source], &target, &plan, 2 * SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::ShortRead {
                piece: 0,
                layer: 0,
                offset: 5120,
                wanted: 1024,
                got: 512
            }
        ),
        "{err:?}"
    );
    assert_eq!(source.reads(), [call(8, 2), call(10, 2)]);
    assert_eq!(target.writes(), [call(8, 2)]);
    assert_eq!(target.len(), 10 * SECTOR_BYTES);
    assert_eq!(copied.chunks.len(), 1);
}

/// The caller gives a size of 20 sectors for a file that has 10. The check before the copy
/// passes, and the read at the end of the file gives no byte. The copy stops with the error
/// and does not read again.
#[tokio::test]
async fn a_source_that_ends_inside_a_piece_is_a_short_read() {
    let source = MemFile::new(layer_file(0, 10));
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 6)]);

    let said = 20 * SECTOR_BYTES;
    let copied = copy_sized(&[(&source, said)], &target, &plan, 2 * SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::ShortRead {
                piece: 0,
                layer: 0,
                offset: 5120,
                wanted: 1024,
                got: 0
            }
        ),
        "{err:?}"
    );
    assert_eq!(source.reads(), [call(8, 2), call(10, 2)]);
    assert_eq!(target.writes(), [call(8, 2)]);
    assert_eq!(copied.chunks.len(), 1);
}

/// The second write takes one sector of the two that it got. The copy stops there with the
/// error, and the sink does not see the chunk. A write that reports more bytes than it got
/// is refused in the same way.
#[tokio::test]
async fn a_write_that_takes_a_part_of_a_chunk_is_a_short_write() {
    let source = MemFile::new(layer_file(0, 20));
    let fault = Fault::WriteTakes {
        call: 1,
        count: SECTOR,
    };
    let target = MemFile::empty().with_fault(fault);
    let plan = plan(vec![piece(0, 8, 8, 6)]);

    let copied = copy(&[&source], &target, &plan, 2 * SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::ShortWrite {
                piece: 0,
                offset: 5120,
                wanted: 1024,
                got: 512
            }
        ),
        "{err:?}"
    );
    assert_eq!(source.reads(), [call(8, 2), call(10, 2)]);
    assert_eq!(target.writes(), [call(8, 2), call(10, 2)]);
    assert_eq!(copied.chunks.len(), 1);

    let fault = Fault::WriteTakes {
        call: 0,
        count: 2 * SECTOR + 1,
    };
    let target = MemFile::empty().with_fault(fault);
    let copied = copy(&[&source], &target, &plan, 2 * SECTOR).await;
    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::ShortWrite {
                piece: 0,
                offset: 4096,
                wanted: 1024,
                got: 1025
            }
        ),
        "{err:?}"
    );
    assert_eq!(target.writes(), [call(8, 2)]);
    assert!(copied.chunks.is_empty());
}

/// An error of a file comes back with the piece, the layer and the offset of the call, and
/// with the error of the file as its source. The copy does not call the file again.
#[tokio::test]
async fn an_error_of_a_file_names_the_piece_and_the_offset() {
    let older = MemFile::new(layer_file(0, 20));
    let newer = MemFile::new(layer_file(1, 20)).with_fault(Fault::ReadFails { call: 0 });
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 2), piece(1, 9, 10, 4)]);

    let copied = copy(&[&older, &newer], &target, &plan, 2 * SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::Read {
                piece: 1,
                layer: 1,
                offset: 4608,
                ..
            }
        ),
        "{err:?}"
    );
    let cause = err.source().unwrap().to_string();
    assert_eq!(cause, "the test file fails this read");
    assert_eq!(newer.reads(), [call(9, 2)]);
    assert_eq!(target.writes(), [call(8, 2)]);

    let newer = MemFile::new(layer_file(1, 20));
    let target = MemFile::empty().with_fault(Fault::WriteFails { call: 2 });
    let copied = copy(&[&older, &newer], &target, &plan, 2 * SECTOR).await;
    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::Write {
                piece: 1,
                offset: 6144,
                ..
            }
        ),
        "{err:?}"
    );
    let cause = err.source().unwrap().to_string();
    assert_eq!(cause, "the test file fails this write");
    assert_eq!(target.writes(), [call(8, 2), call(10, 2), call(12, 2)]);
    assert_eq!(copied.chunks.len(), 2);
}

/// A buffer of no byte, or one that does not hold whole sectors, is refused. So is a buffer
/// that no allocation can hold: the copy returns the error and does not abort.
#[tokio::test]
async fn a_buffer_that_is_not_whole_sectors_is_refused() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();
    let plan = plan(vec![piece(0, 8, 8, 6)]);

    for bytes in [0, 1, 511, 513, 1000] {
        let copied = copy(&[&source], &target, &plan, bytes).await;
        let err = copied.result.as_ref().unwrap_err();
        assert!(
            matches!(err, CopyError::BufferSize { bytes: b } if *b == bytes),
            "{err:?}"
        );
        assert_nothing_done(&copied, &[&source], &target);
    }

    let too_large = usize::MAX / 2 + 1;
    assert_eq!(too_large % SECTOR, 0);
    let copied = copy(&[&source], &target, &plan, too_large).await;
    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(err, CopyError::Buffer { bytes, .. } if *bytes == too_large),
        "{err:?}"
    );
    assert_nothing_done(&copied, &[&source], &target);
}

/// A piece of a layer that the list of the sources does not hold.
#[tokio::test]
async fn a_piece_of_a_layer_that_is_not_in_the_run_is_refused() {
    let older = MemFile::new(layer_file(0, 20));
    let newer = MemFile::new(layer_file(1, 20));
    let target = MemFile::empty();
    let plan = plan(vec![piece(1, 8, 8, 2), piece(2, 8, 10, 1)]);

    let copied = copy(&[&older, &newer], &target, &plan, SECTOR).await;

    let err = copied.result.as_ref().unwrap_err();
    assert!(
        matches!(
            err,
            CopyError::NoSuchLayer {
                piece: 1,
                layer: 2,
                layers: 2
            }
        ),
        "{err:?}"
    );
    assert_nothing_done(&copied, &[&older, &newer], &target);
}

/// The pieces of a plan are packed. A copy list with a gap or with an overlap in the new
/// file is refused: the sink would not see the bytes of the file in their order.
#[tokio::test]
async fn a_piece_that_does_not_start_where_the_piece_before_ends_is_refused() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();

    for (start, what) in [(11, "a gap"), (9, "an overlap")] {
        let plan = plan(vec![piece(0, 8, 8, 2), piece(0, 10, start, 1)]);
        let copied = copy(&[&source], &target, &plan, SECTOR).await;
        let err = copied.result.as_ref().unwrap_err();
        assert!(
            matches!(err, CopyError::PieceNotPacked { piece: 1, target: t, expected: 10 } if *t == start),
            "{what}: {err:?}"
        );
        assert_nothing_done(&copied, &[&source], &target);
    }
}

/// A piece whose end in the new file is past the last byte offset is refused and does not
/// panic: the sum of its sectors does not fit, or the product with 512 does not.
#[tokio::test]
async fn a_piece_past_the_last_byte_offset_of_the_new_file_is_refused() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();

    for start in [u64::MAX, 1 << 55] {
        let plan = plan(vec![piece(0, 8, start, 1)]);
        let copied = copy(&[&source], &target, &plan, SECTOR).await;
        let err = copied.result.as_ref().unwrap_err();
        assert!(
            matches!(err, CopyError::TargetPastMax { piece: 0, target: t, length: 1 } if *t == start),
            "{err:?}"
        );
        assert_nothing_done(&copied, &[&source], &target);
    }
}

/// A window of the reads ahead.
const WINDOW: u64 = 1 << 20;

/// The copy of `plan` from one source, with what it named ahead: the range, and the count of
/// reads of the source at the time of the call.
async fn copy_ahead(
    source: &MemFile,
    target: &MemFile,
    plan: &MergePlan,
    buffer: usize,
    window: u64,
) -> Vec<(Call, usize)> {
    let sources = [CopySource {
        file: source,
        size: source.len(),
    }];
    let named = std::sync::Mutex::new(Vec::new());
    let will_read = |layer: usize, offset: u64, len: u64| {
        assert_eq!(layer, 0);
        let len = usize::try_from(len).unwrap();
        let reads = source.reads().len();
        named.lock().unwrap().push((Call { offset, len }, reads));
    };
    let copied = assert_send(copy_pieces_ahead(
        &sources,
        target,
        plan,
        buffer,
        window,
        &will_read,
        |_| {},
    ));
    copied.await.unwrap();
    named.into_inner().unwrap()
}

/// Pieces of 8 sectors that are far apart in their file: with a window of 1 MiB the copy names
/// the reads of the next MiB of the new file before it makes the first of them, and then one more after each read.
/// The reads and the bytes of the new file are as without the call.
#[tokio::test]
async fn the_reads_of_a_set_window_are_named_before_they_are_made() {
    let in_window = usize::try_from(WINDOW).unwrap() / (8 * SECTOR);
    let count = in_window + 44;
    // Piece `n` is at place `n * 7` of the source, so no two neighbors are side by side there.
    let places: Vec<u64> = (0..count)
        .map(|n| DATA_START + u64::try_from(n * 7 % count).unwrap() * 8)
        .collect();
    let pieces: Vec<CopyPiece> = (0..count)
        .map(|n| piece(0, places[n], DATA_START + u64::try_from(n).unwrap() * 8, 8))
        .collect();
    let bytes = layer_file(0, DATA_START + u64::try_from(count).unwrap() * 8);
    let source = MemFile::new(bytes.clone());
    let target = MemFile::empty();

    let named = copy_ahead(
        &source,
        &target,
        &plan(pieces),
        DEFAULT_COPY_BUFFER_BYTES,
        WINDOW,
    )
    .await;

    let reads: Vec<Call> = places.iter().map(|sector| call(*sector, 8)).collect();
    assert_eq!(source.reads(), reads);
    let ranges: Vec<Call> = named.iter().map(|(range, _)| *range).collect();
    assert_eq!(ranges, reads);
    for (n, (_, reads_before)) in named.iter().enumerate() {
        assert_eq!(
            *reads_before,
            (n + 1).saturating_sub(in_window),
            "piece {n}"
        );
    }
    let made = target.bytes();
    for (n, sector) in places.iter().enumerate() {
        let from = usize::try_from(*sector).unwrap();
        let at = usize::try_from(DATA_START).unwrap() + n * 8;
        assert!(
            sectors(&made, at, 8) == sectors(&bytes, from, 8),
            "piece {n}"
        );
    }
}

/// A piece that is read in several chunks is named once, whole, before its first read.
#[tokio::test]
async fn a_piece_of_several_chunks_is_named_once() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();

    let named = copy_ahead(
        &source,
        &target,
        &plan(vec![piece(0, 9, 8, 11)]),
        4 * SECTOR,
        WINDOW,
    )
    .await;

    assert_eq!(named, [(call(9, 11), 0)]);
    assert_eq!(source.reads(), [call(9, 4), call(13, 4), call(17, 3)]);
}

/// With a window of 0 nothing is named, not even a piece that is read in several chunks.
#[tokio::test]
async fn a_window_of_zero_names_nothing() {
    let source = MemFile::new(layer_file(0, 20));
    let target = MemFile::empty();

    let named = copy_ahead(
        &source,
        &target,
        &plan(vec![piece(0, 9, 8, 11), piece(0, 1, 19, 4)]),
        4 * SECTOR,
        0,
    )
    .await;

    assert_eq!(named, []);
    assert_eq!(
        source.reads(),
        [call(9, 4), call(13, 4), call(17, 3), call(1, 4)]
    );
}

/// A [`MemFile`] whose reads end out of order, and the count of those that are out.
struct Slow {
    file: MemFile,
    out: AtomicUsize,
    most: AtomicUsize,
    /// The byte offset whose read fails.
    fail_at: Option<u64>,
}

#[async_trait::async_trait]
impl VirtualFile for Slow {
    async fn read_at(&self, offset: u64, len: usize) -> Result<bytes::Bytes> {
        let out = self.out.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(out, Ordering::SeqCst);
        // A later chunk of each group of 8 ends before an earlier one.
        for _ in 0..8 - offset / (8 * SECTOR_BYTES) % 8 {
            tokio::task::yield_now().await;
        }
        self.out.fetch_sub(1, Ordering::SeqCst);
        if self.fail_at == Some(offset) {
            return Err(FileError::msg("the test file fails this read"));
        }
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.file.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.file.len())
    }

    async fn sync(&self) -> Result<()> {
        Ok(())
    }
}

/// With 8 reads out, the writes and the chunks of the sink are those of one read at a time,
/// and a read that fails stops the copy before its chunk.
#[tokio::test]
async fn several_reads_out_write_the_same_bytes_in_the_same_order() {
    let pieces = (0..40).map(|n| piece(0, 8 + (n * 7 % 40) * 8, 8 + n * 8, 8));
    let plan = plan(pieces.collect());
    let bytes = layer_file(0, 8 + 40 * 8);
    let mut seen = Vec::new();
    // Where piece 11 is in the source.
    let piece_11 = (8 + (11 * 7 % 40) * 8) * SECTOR_BYTES;
    for (reads, fail_at) in [(1, None), (8, None), (8, Some(piece_11))] {
        let source = Slow {
            fail_at,
            file: MemFile::new(bytes.clone()),
            out: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
        };
        let sources = [CopySource {
            file: &source,
            size: source.file.len(),
        }];
        let target = MemFile::empty();
        let no_hint = |_, _, _| {};
        let how = CopyReads {
            in_flight: NonZeroUsize::new(reads).unwrap(),
            ahead_bytes: 0,
            will_read: &no_hint,
        };
        let mut sunk = Vec::new();
        let result = assert_send(copy_pieces_in_flight(
            &sources,
            &target,
            &plan,
            DEFAULT_COPY_BUFFER_BYTES,
            &how,
            |chunk| sunk.extend_from_slice(chunk),
        ))
        .await;
        assert_eq!(source.most.load(Ordering::SeqCst), reads);
        seen.push((result, target.writes(), sunk));
    }

    let (result, writes, sunk) = &seen[1];
    assert_eq!(*result.as_ref().unwrap(), 40 * 8 * SECTOR_BYTES);
    assert_eq!((writes, sunk), (&seen[0].1, &seen[0].2));

    let (result, writes, _) = &seen[2];
    assert!(
        matches!(result, Err(CopyError::Read { piece: 11, .. })),
        "{result:?}"
    );
    assert_eq!(writes[..], seen[0].1[..11]);
}
