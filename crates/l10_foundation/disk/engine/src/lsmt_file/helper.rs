// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L1-29 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L33-171 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L180-209 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L787-796 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L912-1067 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L1068-1120 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L1121-1177 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::layer_digest::meta_sha256;
use super::stand_ins::parse_tag;
use super::types::*;
use crate::lsmt_file::error::UnknownVersionError;
use crate::lsmt_file::error::{
    Context, FileError, ParentError, ReadBufferError, Result, SealError, StandInError, bail, ensure,
};
use crate::lsmt_file::types::SealProof;
use futures_util::stream::{self, StreamExt};
use std::fs::File;
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;
use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, IntoBytes};

use crate::lsmt_file::aligned_buffer::AlignedBuffer;
use crate::lsmt_file::io::vfile_io::{DirectWrite, write_exact};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer, NO_PHYSICAL_OFFSET};
use crate::lsmt_index::index::{ReadOnlyIndex, Segment, SegmentMapping, ViewBuilder, admit};

/// The offset of the record of length 0 that fills an unused place of an index: all 50
/// bits set.
const UNUSED_OFFSET: u64 = (1 << 50) - 1;

/// Not in the ported source. The tag of a sync mark: a record of an unused place whose
/// physical offset is the count of records, from the first one of the index file, that a
/// sync covers. A loader skips it, as every record of an unused place.
const SYNC_MARK_TAG: u8 = 0x53;

/// The sync mark that covers the first `covered` records.
pub(super) fn sync_mark(covered: u64) -> Result<DiskSegmentMapping> {
    unused_record(covered, SYNC_MARK_TAG)
}

/// A record of an unused place with no other field set.
pub(super) fn padding_record() -> Result<DiskSegmentMapping> {
    unused_record(0, 0)
}

fn unused_record(moffset: u64, tag: u8) -> Result<DiskSegmentMapping> {
    let m = SegmentMapping::new(UNUSED_OFFSET, 0, moffset, false, tag);
    DiskSegmentMapping::from_memory(&m).context("a record of an unused place")
}

/// The count that the record in `bytes` covers, if it is a sync mark.
pub(super) fn sync_mark_count(bytes: &[u8]) -> Option<u64> {
    let m = DiskSegmentMapping::read_from_bytes(bytes)
        .ok()?
        .to_memory()
        .ok()?;
    (m.offset() == UNUSED_OFFSET && m.length() == 0 && !m.zeroed && m.tag == SYNC_MARK_TAG)
        .then_some(m.moffset)
}

/// Validate the headers and physical layout of an unsealed RW layer pair.
///
/// This is intended for external tools that mutate an OverlayBD upper in place
/// and need a cheap structural check before reopening the image.
pub fn validate_rw_header_pair_paths(
    data_path: &Path,
    index_path: Option<&Path>,
    expected_virtual_size: u64,
    expected_layout: RwLayout,
) -> Result<()> {
    fn read_header(path: &Path, expected_virtual_size: u64) -> Result<(HeaderTrailer, u64)> {
        let file = File::open(path).with_context(|| format!("open RW layer {}", path.display()))?;
        let size = file
            .metadata()
            .with_context(|| format!("stat RW layer {}", path.display()))?
            .len();
        ensure!(
            size >= HEADER_SIZE,
            "RW layer is shorter than its header block: {}",
            path.display()
        );
        let mut bytes = vec![0u8; size_of::<HeaderTrailer>()];
        file.read_exact_at(&mut bytes, 0)
            .with_context(|| format!("read RW header {}", path.display()))?;
        let header = HeaderTrailer::read_from_bytes(&bytes)
            .map_err(|_| FileError::msg(format!("invalid RW header bytes: {}", path.display())))?;
        ensure!(
            header.verify_magic(),
            "invalid RW header magic: {}",
            path.display()
        );
        check_version(&header, "header")?;
        ensure!(
            header.is_header() && !header.is_sealed(),
            "expected unsealed RW header: {}",
            path.display()
        );
        ensure!(
            header.virtual_size.get() == expected_virtual_size,
            "RW virtual size mismatch in {}: expected {}, got {}",
            path.display(),
            expected_virtual_size,
            header.virtual_size.get()
        );
        Ok((header, size))
    }

    let (data_header, data_size) = read_header(data_path, expected_virtual_size)?;
    ensure!(
        data_header.is_data_file(),
        "RW data header has index-file type: {}",
        data_path.display()
    );
    let actual_layout = match (data_header.is_sparse_rw(), data_header.is_hybrid_rw()) {
        (false, false) => RwLayout::LogStructured,
        (true, false) => RwLayout::Sparse,
        (false, true) => RwLayout::HybridLogStructured,
        (true, true) => bail!("RW data header has both sparse and hybrid flags"),
    };
    ensure!(
        actual_layout == expected_layout,
        "RW layout mismatch: expected {expected_layout:?}, got {actual_layout:?}"
    );

    match expected_layout {
        RwLayout::Sparse => {
            let expected_size = HEADER_SIZE
                .checked_add(expected_virtual_size)
                .context("RW virtual size overflow")?;
            ensure!(
                data_size == expected_size,
                "sparse RW data size mismatch: expected {}, got {}",
                expected_size,
                data_size
            );
        }
        RwLayout::LogStructured | RwLayout::HybridLogStructured => {
            ensure!(
                index_path.is_some(),
                "log-structured RW layer requires an index file"
            );
        }
    }
    if let Some(index_path) = index_path {
        let (index_header, index_size) = read_header(index_path, expected_virtual_size)?;
        ensure!(
            !index_header.is_data_file(),
            "RW index header has data-file type: {}",
            index_path.display()
        );
        let data_uuid = data_header.uuid;
        let index_uuid = index_header.uuid;
        ensure!(index_uuid == data_uuid, "RW data/index UUID mismatch");
        check_rw_index_header(&data_header, &index_header)?;
        ensure!(
            data_size.is_multiple_of(ALIGNMENT),
            "RW data file size is not {ALIGNMENT}-byte aligned: {data_size}"
        );
        ensure!(
            index_size >= HEADER_SIZE
                && (index_size - HEADER_SIZE)
                    .is_multiple_of(size_of::<DiskSegmentMapping>() as u64),
            "RW index mapping area is misaligned: {index_size}"
        );
    }
    Ok(())
}

/// Not in the ported source as a function of its own: what the header of the index file of
/// an unsealed upper takes over from the header of its data file, and the place where its
/// records start. `validate_rw_header_pair_paths` and `LSMTFile::open` call it.
pub(super) fn check_rw_index_header(data: &HeaderTrailer, index: &HeaderTrailer) -> Result<()> {
    ensure!(
        index.index_offset.get() == HEADER_SIZE,
        "RW index header has invalid unsealed index offset: {}",
        index.index_offset.get()
    );
    ensure!(
        index.is_hybrid_rw() == data.is_hybrid_rw(),
        "RW data/index hybrid flag mismatch"
    );
    ensure!(
        index.is_sparse_rw() == data.is_sparse_rw(),
        "RW data/index sparse flag mismatch"
    );
    let (data_size, index_size) = (data.virtual_size.get(), index.virtual_size.get());
    ensure!(
        index_size == data_size,
        "RW data/index virtual size mismatch: {data_size} and {index_size}"
    );
    // Not in the ported source, which compares no parent here.
    if index.parent_uuid != data.parent_uuid {
        return Err(ParentError::DataIndexMismatch.into());
    }
    Ok(())
}

pub(super) fn parse_uuid_field(field: &[u8]) -> Option<Uuid> {
    let end = field.iter().position(|b| *b == 0).unwrap_or(field.len());
    if end == 0 {
        return None;
    }
    let s = std::str::from_utf8(field.get(..end)?).ok()?;
    Uuid::parse_str(s).ok()
}

/// The parent id in the header of the write file whose data file is `data_file`,
/// read before the file is opened. It reads the header block and changes no file.
///
/// `None` is an empty field. The only other accepted text is the hyphenated one
/// that a new file is given, up to the first zero byte.
pub async fn read_rw_parent_uuid(data_file: &Arc<dyn VirtualFile>) -> Result<Option<Uuid>> {
    let header = verify_ht(data_file, false, 0).await?;
    hyphenated_parent(&header.parent_uuid)
        .context("the parent id of the header is not a hyphenated UUID")
}

/// The parent id in the trailer of the sealed layer whose file is `file`. It reads the
/// last block and changes no file.
///
/// `None` is an empty field or the nil uuid. The only other accepted text is that of
/// [`read_rw_parent_uuid`].
pub async fn read_sealed_parent_uuid(file: &Arc<dyn VirtualFile>) -> Result<Option<Uuid>> {
    let size = file.size().await?;
    let trailer = verify_ht(file, true, size).await?;
    let parent = hyphenated_parent(&trailer.parent_uuid)
        .context("the parent id of the trailer is not a hyphenated UUID")?;
    Ok(parent.filter(|uuid| !uuid.is_nil()))
}

/// The proof of the sealed layer whose file is `file`, from its own trailer and size. It
/// says nothing of whether that is the layer a caller meant: only for a caller that has
/// checked the bytes another way.
pub async fn read_seal_proof(file: &Arc<dyn VirtualFile>) -> Result<SealProof> {
    let size = file.size().await?;
    let trailer = verify_ht(file, true, size).await?;
    let uuid = parse_uuid_field(&trailer.uuid).context("the trailer has no uuid")?;
    SealProof::new(uuid, size).context("the sealed layer cannot be proven")
}

/// The parent field `field`, up to its first zero byte: `Some(None)` when that is empty,
/// and `None` when it is other text than a hyphenated uuid.
fn hyphenated_parent(field: &[u8]) -> Option<Option<Uuid>> {
    let text = field.split(|b| *b == 0).next().unwrap_or(field);
    if text.is_empty() {
        return Some(None);
    }
    std::str::from_utf8(text)
        .ok()
        .filter(|text| text.len() == uuid::fmt::Hyphenated::LENGTH)
        .and_then(|text| Uuid::try_parse(text).ok())
        .map(Some)
}

/// Not in the ported source, which takes every field that is no uuid for no parent.
pub(super) fn parse_parent_field(field: &[u8]) -> ParentField {
    let mut nil = [0; 37];
    fill_uuid_field(&mut nil, Some(Uuid::nil()));
    if field == [0; 37] || field == nil {
        return ParentField::Absent;
    }
    match parse_uuid_field(field) {
        Some(uuid) if !uuid.is_nil() => ParentField::Named(uuid),
        _ => ParentField::Malformed,
    }
}

/// Names `parent` as the parent in the header of the data file `data_file`, and, when
/// `sealed`, in its trailer too. The caller says which the file is: the last block of a
/// file that is not sealed holds guest data, which can look like a trailer.
///
/// It changes no other byte and does not sync. Each copy is written on its own, so a
/// caller that is stopped between them makes the call again.
#[cfg(test)]
pub(super) async fn set_data_file_parent(
    data_file: &Arc<dyn VirtualFile>,
    parent: Option<Uuid>,
    sealed: bool,
) -> Result<()> {
    let header = verify_ht(data_file, false, 0).await?;
    let mut blocks = vec![(0, header)];
    if sealed {
        let size = data_file.size().await?;
        let trailer = verify_ht(data_file, true, size).await?;
        ensure!(
            trailer.uuid == header.uuid,
            "the header and the trailer name different layers"
        );
        blocks.push((size - HEADER_SIZE, trailer));
    }
    for (offset, mut block) in blocks {
        fill_uuid_field(&mut block.parent_uuid, parent);
        let mut bytes = AlignedBuffer::new(HEADER_SIZE as usize, ALIGNMENT_USIZE)?;
        copy_header_block(bytes.as_mut(), &block);
        write_exact(&DirectWrite, data_file.as_ref(), offset, bytes.as_ref()).await?;
    }
    Ok(())
}

pub(super) fn fill_uuid_field(dst: &mut [u8], uuid: Option<Uuid>) {
    dst.fill(0);
    if let Some(u) = uuid {
        let s = u.hyphenated().to_string();
        let bytes = s.as_bytes();
        let n = bytes.len().min(dst.len().saturating_sub(1));
        let (head, _) = dst.split_at_mut(n);
        let (text, _) = bytes.split_at(n);
        head.copy_from_slice(text);
    }
}

fn fill_user_tag(dst: &mut [u8], user_tag: Option<&[u8]>) -> Result<()> {
    dst.fill(0);
    if let Some(tag) = user_tag {
        ensure!(
            tag.len() <= dst.len(),
            "user tag of {} bytes is longer than the {} bytes of its header field",
            tag.len(),
            dst.len()
        );
        let n = tag.len().min(dst.len());
        let (head, _) = dst.split_at_mut(n);
        head.copy_from_slice(tag);
    }
    Ok(())
}

pub(super) fn rw_header(
    virtual_size: u64,
    rw_layout: RwLayout,
    uuid: Uuid,
    parent_uuid: Option<Uuid>,
    user_tag: Option<&[u8]>,
) -> Result<HeaderTrailer> {
    let mut header = HeaderTrailer::new();
    header.size = U32::new(size_of::<HeaderTrailer>() as u32);
    header.virtual_size = U64::new(virtual_size);

    header.set_header();
    header.set_data_file();
    match rw_layout {
        RwLayout::LogStructured => {}
        RwLayout::Sparse => header.set_sparse_rw(),
        RwLayout::HybridLogStructured => header.set_hybrid_rw(),
    }

    header.set_uuid(&uuid);
    fill_uuid_field(&mut header.parent_uuid, parent_uuid);
    fill_user_tag(&mut header.user_tag, user_tag)?;
    Ok(header)
}

fn copy_header_block(dst: &mut [u8], header: &HeaderTrailer) {
    dst.fill(0);
    let (head, _) = dst.split_at_mut(size_of::<HeaderTrailer>());
    head.copy_from_slice(header.as_bytes());
}

pub(super) async fn write_header_block(
    file: &Arc<dyn VirtualFile>,
    header: &HeaderTrailer,
) -> Result<()> {
    let mut header_buf = AlignedBuffer::new(HEADER_SIZE as usize, ALIGNMENT_USIZE)?;
    copy_header_block(header_buf.as_mut(), header);
    write_exact(&DirectWrite, file.as_ref(), 0, header_buf.as_ref()).await?;
    Ok(())
}

/// Not in the ported source: the error of a `create` whose index file has bytes after it
/// wrote `written` to the data file, and the one change that it may then make to the data
/// file. A refused create never cuts or removes a file, so it may leave a header behind,
/// and the caller throws the pair away.
/// The first block of the index file says whose bytes they are:
/// - `written` itself: the two files are one. Nothing is changed: another `create` may use
///   that file as its data file.
/// - The index header of another `create`: that call's header is written back to the data
///   file, which this call wrote over. Nothing is cut.
/// - Anything else, or a block that is not read whole: nothing is changed.
pub(super) async fn refuse_taken_index(
    data_file: &Arc<dyn VirtualFile>,
    index_file: &Arc<dyn VirtualFile>,
    written: &HeaderTrailer,
) -> FileError {
    let mut block = vec![0u8; HEADER_SIZE as usize];
    let unread = "create: the index file is not empty, and its first block is not read";
    match index_file.read_at_into(0, &mut block).await {
        Ok(read) if read == block.len() => {}
        Ok(read) => return FileError::msg(format!("{unread}: {read} bytes")),
        Err(err) => return FileError::msg(format!("{unread}: {err}")),
    }
    if block == header_block(written) {
        return FileError::msg(
            "create: the data file and the index file are one file; a refused create may leave \
             a header, and the caller throws the pair away",
        );
    }
    let Some(other) = data_header_of_index_block(&block) else {
        return FileError::msg(
            "create: the index file is not empty, and its first block is not an index header",
        );
    };
    let made = "create: another create made this pair first";
    match write_header_block(data_file, &other).await {
        Ok(()) => FileError::msg(format!("{made}; its data header is written back")),
        Err(err) => FileError::msg(format!(
            "{made}, and its data header is not written back: {err}"
        )),
    }
}

/// The first block of a file whose header is `header`.
fn header_block(header: &HeaderTrailer) -> Vec<u8> {
    let mut block = vec![0u8; HEADER_SIZE as usize];
    copy_header_block(&mut block, header);
    block
}

/// The header that `create` wrote to the data file of the pair whose index file starts with
/// `block`: the two changes of `create` are turned back. `None` for a block that `create`
/// does not write, which has no known way back.
pub(super) fn data_header_of_index_block(block: &[u8]) -> Option<HeaderTrailer> {
    let (head, _) = block.split_at_checked(size_of::<HeaderTrailer>())?;
    let mut data = HeaderTrailer::read_from_bytes(head).ok()?;
    data.set_data_file();
    data.index_offset = U64::new(0);
    let layout = match (data.is_sparse_rw(), data.is_hybrid_rw()) {
        (false, false) => RwLayout::LogStructured,
        (true, false) => RwLayout::Sparse,
        (false, true) => RwLayout::HybridLogStructured,
        (true, true) => return None,
    };
    let virtual_size = data.virtual_size.get();
    ensure_whole_sectors(virtual_size).ok()?;
    parse_uuid_field(&data.uuid)?;
    // The header is made again from the fields that a caller of `create` chooses, so that
    // every other byte is one that `create` writes.
    let mut made = rw_header(virtual_size, layout, Uuid::nil(), None, None).ok()?;
    made.uuid = data.uuid;
    made.parent_uuid = data.parent_uuid;
    made.user_tag = data.user_tag;
    let mut index = made;
    index.set_index_file();
    index.set_unsealed_index_offset();
    (made.as_bytes() == data.as_bytes() && header_block(&index) == block).then_some(made)
}

/// Scan the `file` via seek_data and seek_hole, and creating the [SegmentMapping]s
/// based on its filled ranges.
///
/// - `start_offset`: The begin offset in the file, to start to scan. It will also effect
///   the logic offset in the SegmentMapping. For example, if start_offset is 4K, then the
///   logic offset in the returned SegmentMapping will minus 4K from physical offset from the
///   file.
///
/// # The caller decides what "this range is data" is allowed to mean
///
/// The extent map is accurate about what it actually claims: which ranges are
/// *allocated*. The trap is that allocated is not the same as written. APFS
/// speculatively allocates around scattered writes — a gap smaller than roughly
/// 16-20 MiB between two written blocks gets allocated whole, see
/// `crate::lsmt_file::sys::sparse_extents_are_reliable` — so a range can be reported as
/// data without anyone ever having written it.
///
/// This function therefore reports allocation and leaves the interpretation to
/// the caller, because the two callers need different things from it:
///
/// - Recovering a Sparse upper's index (`LSMTFile::open`) needs **written**, and
///   reading allocation as written is **catastrophic**: a speculatively
///   allocated block gets claimed as owned by the upper, the upper holds a hole
///   there, so the read returns zeros and masks every lower layer. That caller
///   gates on `crate::lsmt_file::sys::sparse_extents_are_reliable`.
/// - Packaging a raw image into a sealed layer
///   (`crate::tools::package_raw_as_overlaybd`) only needs **allocated**, and
///   is happy to copy more than necessary: every reported range is read out of
///   the source, where an unwritten block reads as zeros, then written to the
///   output and indexed as ordinary data. The result is byte-for-byte correct
///   and merely larger. That caller deliberately does not gate — refusing would
///   leave a fully dense copy as the only option.
///
/// The reverse error — written data reported as a hole — would be silent data
/// loss for both callers, but that would be a filesystem bug rather than a
/// documented allocation heuristic.
pub async fn create_mappings_from_sparse(
    file: &Arc<dyn VirtualFile>,
    start_offset: u64,
) -> Result<Vec<SegmentMapping>> {
    create_mappings_from_sparse_below(file, start_offset, u64::MAX).await
}

/// [`create_mappings_from_sparse`] of the bytes of the file that lie below `end_offset`.
/// Not in the ported source.
pub(super) async fn create_mappings_from_sparse_below(
    file: &Arc<dyn VirtualFile>,
    start_offset: u64,
    end_offset: u64,
) -> Result<Vec<SegmentMapping>> {
    ensure!(
        start_offset.is_multiple_of(ALIGNMENT),
        "start_offset {start_offset} of create_mappings_from_sparse must be aligned to {ALIGNMENT} bytes"
    );
    let file_size = file.size().await?.min(end_offset);
    if file_size <= start_offset {
        return Ok(Vec::new());
    }

    let mut mappings = Vec::new();
    let mut cursor = start_offset;
    loop {
        let begin = match file.seek_data(cursor).await? {
            Some(v) => v,
            None => break,
        };
        if begin >= file_size {
            break;
        }
        let end = match file.seek_hole(begin).await? {
            Some(v) => v.min(file_size),
            // A file has a hole at its end, so `lseek` finds none at or after `begin` only
            // when the file now ends at or before `begin`.
            None => bail!(
                "no hole at or after the data at {begin}: the file was cut short during the \
                 scan, which started at a size of {file_size} bytes"
            ),
        };
        if end <= begin {
            break;
        }

        if begin < start_offset {
            cursor = end.max(start_offset);
            continue;
        }

        // The block arithmetic below truncates, and `end` is clamped to the file
        // size, so an extent boundary that is not a multiple of ALIGNMENT would
        // silently drop the trailing partial block: it would read back as zeros
        // with no error raised anywhere. Both platforms report extent boundaries
        // at filesystem-block granularity, so in practice this only fires on a
        // source whose *size* is not a multiple of ALIGNMENT — which is worth
        // rejecting loudly rather than truncating.
        ensure!(
            begin.is_multiple_of(ALIGNMENT) && end.is_multiple_of(ALIGNMENT),
            "unaligned data extent [{begin}, {end}) reported for a file scanned by \
             create_mappings_from_sparse: extent boundaries must be multiples of \
             {ALIGNMENT} bytes"
        );

        let mut logical = (begin - start_offset) / ALIGNMENT;
        let mut physical = begin / ALIGNMENT;
        let mut blocks = (end - begin) / ALIGNMENT;
        while blocks > 0 {
            let step = blocks.min(Segment::MAX_LENGTH as u64);
            mappings.push(SegmentMapping::new(
                logical,
                step as u32,
                physical,
                false,
                0,
            ));
            logical += step;
            physical += step;
            blocks -= step;
        }
        cursor = end;
    }
    Ok(mappings)
}

/// Not in the ported source, which panics on a length that no allocation can hold: the
/// buffer of a `read_at`, or [`ReadBufferError`].
pub(super) fn zeroed_buffer(len: usize) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(len)
        .map_err(|_| ReadBufferError { len })?;
    buffer.resize(len, 0);
    Ok(buffer)
}

pub(super) fn check_alignment(offset: u64, len: usize) -> Result<()> {
    ensure!(
        offset.is_multiple_of(ALIGNMENT) && len.is_multiple_of(ALIGNMENT_USIZE),
        "IO must be aligned to {} bytes (offset: {}, len: {})",
        ALIGNMENT,
        offset,
        len
    );
    Ok(())
}

/// Not in the ported source: an open refuses a virtual size that no IO can reach the end
/// of.
pub(super) fn ensure_whole_sectors(virtual_size: u64) -> Result<()> {
    ensure!(
        virtual_size.is_multiple_of(ALIGNMENT),
        "the virtual size {virtual_size} is not a multiple of {ALIGNMENT} bytes"
    );
    Ok(())
}

/// The version and sub-version that every header and trailer of this crate is written with,
/// and the only pair that it reads.
const LAYER_VERSION: (u8, u8) = (1, 1);

/// Not in the ported source, which writes the two fields and never reads them: refuses a
/// header or a trailer whose pair is not [`LAYER_VERSION`].
pub(super) fn check_version(ht: &HeaderTrailer, block: &'static str) -> Result<()> {
    let (version, sub_version) = (ht.version, ht.sub_version);
    if (version, sub_version) == LAYER_VERSION {
        return Ok(());
    }
    let error = UnknownVersionError {
        block,
        version,
        sub_version,
    };
    let message = error.to_string();
    Err(error).context(message)
}

/// The trailer that the block `bytes` holds, or an error when it holds none. `bytes` has
/// at least the size of a [`HeaderTrailer`].
pub(super) fn parse_trailer(bytes: &[u8]) -> Result<HeaderTrailer> {
    let (head, _) = bytes.split_at(size_of::<HeaderTrailer>());
    let ht = HeaderTrailer::read_from_bytes(head).map_err(|_| FileError::msg("Invalid trailer"))?;
    ensure!(
        ht.verify_magic() && ht.is_trailer() && ht.is_data_file() && ht.is_sealed(),
        "trailer magic, trailer type, file type or sealedness doesn't match"
    );
    check_version(&ht, "trailer")?;
    Ok(ht)
}

pub(super) async fn verify_ht(
    file: &Arc<dyn VirtualFile>,
    is_trailer: bool,
    file_size: u64,
) -> Result<HeaderTrailer> {
    if !is_trailer {
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(0, &mut bytes).await?;
        ensure!(
            read >= size_of::<HeaderTrailer>(),
            "failed to read file header."
        );
        let (head, _) = bytes.split_at(size_of::<HeaderTrailer>());
        let ht =
            HeaderTrailer::read_from_bytes(head).map_err(|_| FileError::msg("Invalid header"))?;
        ensure!(
            ht.verify_magic() && ht.is_header(),
            "header magic/type don't match"
        );
        check_version(&ht, "header")?;
        Ok(ht)
    } else {
        ensure!(file_size >= HEADER_SIZE, "File too small for trailer");
        let trailer_offset = file_size - HEADER_SIZE;
        let mut bytes = vec![0u8; HEADER_SIZE as usize];
        let read = file.read_at_into(trailer_offset, &mut bytes).await?;
        ensure!(
            read >= size_of::<HeaderTrailer>(),
            "failed to read file trailer."
        );
        parse_trailer(&bytes)
    }
}

/// What the header and the trailer of a sealed layer must have the same, or the name of
/// the first of these that differs. The header/trailer bit, the sealed bit, the place and
/// the count of the index and the user tag are not compared.
pub(super) fn differing_field(
    header: &HeaderTrailer,
    trailer: &HeaderTrailer,
) -> Option<&'static str> {
    if header.uuid != trailer.uuid {
        Some("uuid")
    } else if header.parent_uuid != trailer.parent_uuid {
        Some("parent uuid")
    } else if header.virtual_size.get() != trailer.virtual_size.get() {
        Some("virtual size")
    } else if header.is_data_file() != trailer.is_data_file() {
        Some("file type")
    } else if header.is_sparse_rw() != trailer.is_sparse_rw()
        || header.is_hybrid_rw() != trailer.is_hybrid_rw()
    {
        Some("layout")
    } else {
        None
    }
}

/// Refuses a sealed layer whose trailer has another id than its header. A sealed file has
/// its trailer from its own header. A write file has guest data at its end, which can have
/// the form of a trailer.
pub(super) fn ensure_trailer_of_header(
    header: &HeaderTrailer,
    trailer: &HeaderTrailer,
) -> Result<()> {
    ensure!(
        trailer.uuid == header.uuid,
        "the trailer has another id than the header"
    );
    Ok(())
}

/// Not in the ported source, which checks the header, drops it and trusts the last block:
/// the trailer of a layer that `layer.proof` proves to be sealed. The bytes of the two
/// blocks are not a proof, because the writer of a write file can put both into it.
pub(super) async fn read_sealed_metadata(layer: &SealedLayer) -> Result<ReadOnlyLayerMetadata> {
    let SealedLayer { file, proof } = layer;
    let file_size = file.size().await?;
    if file_size != proof.file_size() {
        return Err(SealError::FileSize {
            sealed: proof.file_size(),
            found: file_size,
        }
        .into());
    }
    let header = verify_ht(file, false, file_size).await?;
    let trailer = verify_ht(file, true, file_size).await?;
    if let Some(field) = differing_field(&header, &trailer) {
        return Err(SealError::BlocksDiffer { field }.into());
    }
    if parse_uuid_field(&trailer.uuid) != Some(proof.uuid()) {
        return Err(SealError::OtherLayer {
            sealed: proof.uuid(),
        }
        .into());
    }
    ensure_whole_sectors(trailer.virtual_size.get())?;
    if let Some(sealed) = proof.meta_sha256()
        && meta_sha256(file).await? != hex::encode(sealed)
    {
        return Err(SealError::MetaSha256Differs {
            sealed: proof.uuid(),
        }
        .into());
    }
    // Only for a layer that the caller lists: the tag of another is not looked at.
    let stand_ins = proof.stand_ins();
    if let Some(listed) = stand_ins {
        let in_file = parse_tag(proof.uuid(), &trailer.user_tag)?;
        if in_file != Some(listed) {
            return Err(StandInError::Differs {
                layer: proof.uuid(),
                listed: listed.ids().to_vec(),
                in_file: in_file.map_or_else(Vec::new, |ids| ids.ids().to_vec()),
            }
            .into());
        }
    }
    Ok(ReadOnlyLayerMetadata {
        uuid: proof.uuid(),
        stand_ins,
        parent: parse_parent_field(&trailer.parent_uuid),
        virtual_size: trailer.virtual_size.get(),
        index_offset: trailer.index_offset.get(),
        index_size: trailer.index_size.get(),
    })
}

pub(super) async fn load_readonly_layers_metadata(
    layers: &[SealedLayer],
) -> Result<Vec<ReadOnlyLayerMetadata>> {
    let s = stream::iter(layers.iter().cloned().enumerate())
        .map(
            |(layer_index, layer)| async move { (layer_index, read_sealed_metadata(&layer).await) },
        )
        .buffer_unordered(layers.len().min(PARALLEL_LOAD_INDEX))
        // Boxed: without it the compiler cannot prove that a caller's future is `Send`.
        .boxed()
        .collect::<Vec<_>>();
    let results = s.await;

    let mut ordered: Vec<Option<ReadOnlyLayerMetadata>> =
        std::iter::repeat_with(|| None).take(layers.len()).collect();
    for (layer_index, result) in results {
        let slot = ordered
            .get_mut(layer_index)
            .context("readonly layer slot out of range")?;
        *slot = Some(result.context(format!(
            "failed to read readonly layer {layer_index} metadata"
        ))?);
    }

    ordered
        .into_iter()
        .enumerate()
        .map(|(layer_index, entry)| {
            entry.ok_or_else(|| {
                FileError::msg(format!(
                    "parallel readonly metadata read returned missing layer slot {layer_index}"
                ))
            })
        })
        .collect()
}

/// Loads the index of a sealed layer, with no list of mappings in between. Its place and
/// count are the words of the layer file, so they are checked before memory is taken for
/// them: the count must be at most `MAX_SEALED_INDEX_MAPPINGS`, and the index must lie
/// between the header block and the trailer block. Of the `index_size` records, one of
/// length 0 is an error, except the padding records of the source at the end of the index.
pub(super) async fn load_sealed_layer_view(
    file: &Arc<dyn VirtualFile>,
    index_offset: u64,
    index_size: u64,
) -> Result<ReadOnlyIndex> {
    let count = sealed_index_count(file, index_offset, index_size).await?;
    let records = read_sealed_records(file, index_offset, count).await?;
    tokio::task::spawn_blocking(move || -> Result<_> {
        let (chunks, _) = records.as_chunks::<{ size_of::<DiskSegmentMapping>() }>();
        let mut view = ViewBuilder::with_room(chunks.len())?;
        // One pass. A record that cannot be decoded is refused first, then a data place,
        // then the list.
        let mut place = Ok(());
        for bytes in chunks {
            let Some(m) = mapping_of(bytes, true)? else {
                continue;
            };
            if place.is_ok() {
                place = check_data_place(&m, index_offset);
            }
            view.push(m);
        }
        place?;
        Ok(view.finish()?)
    })
    .await
    .context("parse the index")?
}

/// [`load_sealed_layer_view`] as a list of mappings, with the same checks in the same
/// order: a merge cuts the mappings at the virtual size before it makes an index of them.
pub(super) async fn load_sealed_layer_index(
    file: &Arc<dyn VirtualFile>,
    index_offset: u64,
    index_size: u64,
) -> Result<Vec<SegmentMapping>> {
    let count = sealed_index_count(file, index_offset, index_size).await?;
    let records = read_sealed_records(file, index_offset, count).await?;
    // Not in the ported source, which parses on the runtime thread: an index of millions of
    // records would hold the thread for as long.
    tokio::task::spawn_blocking(move || -> Result<_> {
        let mappings = mappings_of(&records, count, true)?;
        for m in &mappings {
            check_data_place(m, index_offset)?;
        }
        Ok(mappings)
    })
    .await
    .context("parse the index")?
}

/// The count of the index of a sealed layer, after the checks of its place.
async fn sealed_index_count(
    file: &Arc<dyn VirtualFile>,
    index_offset: u64,
    index_size: u64,
) -> Result<usize> {
    let file_size = file.size().await?;
    let trailer_offset = file_size
        .checked_sub(HEADER_SIZE)
        .filter(|&offset| offset >= HEADER_SIZE)
        .with_context(|| {
            format!("sealed layer file of {file_size} bytes is shorter than a header and a trailer")
        })?;
    ensure!(
        index_size <= MAX_SEALED_INDEX_MAPPINGS,
        "index size overflow: sealed layer index has {index_size} mappings, more than the \
         limit {MAX_SEALED_INDEX_MAPPINGS}"
    );
    ensure!(
        index_offset >= HEADER_SIZE,
        "sealed layer index starts at {index_offset}, inside the header block"
    );
    let index_end = index_size
        .saturating_mul(size_of::<DiskSegmentMapping>() as u64)
        .saturating_add(index_offset);
    ensure!(
        index_end <= trailer_offset,
        "sealed layer index ends at {index_end}, past the start of the trailer block \
         {trailer_offset}"
    );
    usize::try_from(index_size).context("readonly layer index size does not fit usize")
}

/// Not in the ported source: the bytes of a record lie between the header block
/// and the index.
pub(super) fn check_data_place(m: &SegmentMapping, index_offset: u64) -> Result<()> {
    if m.zeroed {
        return Ok(());
    }
    let end = m
        .moffset
        .checked_add(u64::from(m.length()))
        .and_then(|sector| sector.checked_mul(ALIGNMENT));
    ensure!(
        m.moffset >= HEADER_SIZE / ALIGNMENT && end.is_some_and(|end| end <= index_offset),
        "sealed layer index has a mapping outside the data of the layer: {} sectors at \
         sector {}",
        m.length(),
        m.moffset
    );
    Ok(())
}

/// The index of a sealed layer as the bytes of its records, which take half the
/// memory of the mappings. Each record has passed the checks of
/// [`load_sealed_layer_view`].
pub(super) struct SealedRecords {
    bytes: Vec<u8>,
    /// The mappings that the check counted: the records without the padding.
    count: usize,
}

impl SealedRecords {
    /// The length of [`SealedRecords::mappings`], with no record decoded.
    pub(super) fn count(&self) -> usize {
        self.count
    }

    pub(super) fn mappings(&self) -> impl Iterator<Item = SegmentMapping> + Clone + '_ {
        self.bytes
            .as_chunks::<{ size_of::<DiskSegmentMapping>() }>()
            .0
            .iter()
            // No record fails here: each was decoded when it was read.
            .filter_map(|bytes| mapping_of(bytes, true).ok().flatten())
            .map(|mut m| {
                if m.zeroed {
                    m.moffset = NO_PHYSICAL_OFFSET;
                }
                m
            })
    }
}

pub(super) async fn load_sealed_layer_records(
    file: &Arc<dyn VirtualFile>,
    index_offset: u64,
    index_size: u64,
) -> Result<SealedRecords> {
    let count = sealed_index_count(file, index_offset, index_size).await?;
    let raw_bytes = read_sealed_records(file, index_offset, count).await?;
    tokio::task::spawn_blocking(move || -> Result<_> {
        let (mut floor, mut position) = (0, 0);
        for bytes in raw_bytes
            .as_chunks::<{ size_of::<DiskSegmentMapping>() }>()
            .0
        {
            let Some(mut m) = mapping_of(bytes, true)? else {
                continue;
            };
            check_data_place(&m, index_offset)?;
            admit(&mut m, &mut floor, position)?;
            position += 1;
        }
        Ok(SealedRecords {
            bytes: raw_bytes,
            count: position,
        })
    })
    .await
    .context("check the index")?
}

/// The record with which the source fills the counted index of a compacted layer to a
/// block: the offset `(1 << 50) - 1`, the length 0, the physical offset 0, not zeroed and
/// the tag 0.
const SOURCE_PADDING_RECORD: [u8; size_of::<DiskSegmentMapping>()] = [
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Refuses, of the counted records of a sealed layer, one of length 0 that is not
/// [`SOURCE_PADDING_RECORD`], and one of another length after a padding record.
/// The loader of the records of a write file is looser: it skips every record of length 0
/// at the unused offset, whatever its other fields. The records can come in pieces, in their order.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct CountedCheck {
    place: usize,
    padded: bool,
}

impl CountedCheck {
    /// Takes the records that follow those taken before.
    pub(super) fn take(&mut self, records: &[u8]) -> Result<()> {
        let records = records.as_chunks::<{ size_of::<DiskSegmentMapping>() }>().0;
        for record in records {
            let place = self.place;
            self.place += 1;
            if *record == SOURCE_PADDING_RECORD {
                self.padded = true;
                continue;
            }
            let disk = DiskSegmentMapping::read_from_bytes(record)
                .map_err(|_| FileError::msg("Invalid DiskSegmentMapping"))?;
            ensure!(
                disk.length() != 0,
                "sealed layer index record {place} has length 0 and is not a padding record"
            );
            ensure!(
                !self.padded,
                "sealed layer index record {place} comes after a padding record"
            );
        }
        Ok(())
    }
}

/// The bytes of the counted records of a sealed layer, read once, after
/// [`CountedCheck`].
async fn read_sealed_records(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
) -> Result<Vec<u8>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let records = read_records(file, offset, count).await?;
    tokio::task::spawn_blocking(move || -> Result<_> {
        CountedCheck::default().take(&records)?;
        Ok(records)
    })
    .await
    .context("check the index")?
}

/// An empty vector with room for `count` items. Where the memory cannot be taken, the
/// error has the message of `what`.
pub(super) fn try_vec_with_capacity<T>(
    count: usize,
    what: impl FnOnce() -> String,
) -> Result<Vec<T>> {
    let mut items = Vec::new();
    items.try_reserve_exact(count).with_context(what)?;
    Ok(items)
}

/// The bytes of `count` records at `offset`.
pub(super) async fn read_records(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
) -> Result<Vec<u8>> {
    let size_bytes = count
        .checked_mul(size_of::<DiskSegmentMapping>())
        .context("index size overflow")?;
    let file_size = file.size().await?;
    ensure!(
        offset
            .checked_add(size_bytes as u64)
            .is_some_and(|end| end <= file_size),
        "index range exceeds file size"
    );
    let mut raw_bytes = try_vec_with_capacity::<u8>(size_bytes, || {
        format!("cannot take {size_bytes} bytes of memory for the index")
    })?;
    raw_bytes.resize(size_bytes, 0);
    let read = file.read_at_into(offset, &mut raw_bytes).await?;
    ensure!(read >= size_bytes, "Index file too short");
    Ok(raw_bytes)
}

#[cfg(test)]
async fn load_index(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
    reset_tag: bool,
) -> Result<Vec<SegmentMapping>> {
    if count == 0 {
        return Ok(Vec::new());
    }

    let raw_bytes = read_records(file, offset, count).await?;

    // Not in the ported source, which parses on the runtime thread: an index of millions of
    // records would hold the thread for as long.
    tokio::task::spawn_blocking(move || mappings_of(&raw_bytes, count, reset_tag))
        .await
        .context("parse the index")?
}

/// The mapping of one record. `None` for the record of an unused place.
pub(super) fn mapping_of(bytes: &[u8], reset_tag: bool) -> Result<Option<SegmentMapping>> {
    let dm = DiskSegmentMapping::read_from_bytes(bytes)
        .map_err(|_| FileError::msg("Invalid DiskSegmentMapping"))?;

    let mut m = dm.to_memory()?;
    // Not in the ported source, which skips every record of length 0: only the
    // record of an unused place is skipped. A record of that offset with a length
    // is that of the last sector that a record can name.
    if m.offset() == UNUSED_OFFSET && m.length() == 0 {
        return Ok(None);
    }
    ensure!(m.length() != 0, "the index has a record of length 0");
    ensure!(
        m.zeroed || m.has_physical_range(),
        "data mapping has no physical offset"
    );
    if reset_tag {
        m.tag = 0;
    }
    Ok(Some(m))
}

/// The mappings that the `count` records in `raw_bytes` hold.
pub(super) fn mappings_of(
    raw_bytes: &[u8],
    count: usize,
    reset_tag: bool,
) -> Result<Vec<SegmentMapping>> {
    let mut mappings = try_vec_with_capacity::<SegmentMapping>(count, || {
        format!("cannot take memory for {count} index mappings")
    })?;
    let stride = size_of::<DiskSegmentMapping>();

    for bytes in raw_bytes.chunks_exact(stride) {
        mappings.extend(mapping_of(bytes, reset_tag)?);
    }

    Ok(mappings)
}

#[cfg(test)]
pub(super) async fn load_index_and_reset_tags(
    file: &Arc<dyn VirtualFile>,
    offset: u64,
    count: usize,
) -> Result<Vec<SegmentMapping>> {
    load_index(file, offset, count, true).await
}
