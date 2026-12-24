// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L1-29 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L33-144 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L808-822 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/lsmt/file/helper.rs L865-1017 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::types::*;
use crate::lsmt_file::error::{Context, FileError, Result, bail, ensure};
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::mem::size_of;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use zerocopy::{FromBytes, IntoBytes};

use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::{DiskSegmentMapping, HeaderTrailer};
use crate::lsmt_index::index::{MutableIndex, Segment, SegmentMapping};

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
        ensure!(
            index_header.index_offset.get() == HEADER_SIZE,
            "RW index header has invalid unsealed index offset: {}",
            index_header.index_offset.get()
        );
        ensure!(
            index_header.is_hybrid_rw() == data_header.is_hybrid_rw(),
            "RW data/index hybrid flag mismatch"
        );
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

fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match file.write_at(buf, offset) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => {
                offset += n as u64;
                (_, buf) = buf.split_at(n);
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// Record externally-written sparse ranges after the owning VM has stopped writing.
/// Small indexes use buffered local I/O; large mapping merges run off the async workers.
pub async fn checkpoint_sparse_index(path: &Path, ranges: Vec<Segment>) -> Result<()> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let size = file.metadata()?.len();
    let stride = size_of::<DiskSegmentMapping>();
    ensure!(
        size >= HEADER_SIZE && (size - HEADER_SIZE).is_multiple_of(stride as u64),
        "invalid sparse index size"
    );
    let inline = size <= 64 * 1024 && ranges.len() <= 4096;
    let checkpoint = move || {
        let mut raw = vec![0u8; (size - HEADER_SIZE) as usize];
        file.read_exact_at(&mut raw, HEADER_SIZE)?;
        let mut index = MutableIndex::new();
        for bytes in raw.chunks_exact(stride) {
            let mapping = DiskSegmentMapping::read_from_bytes(bytes)
                .map_err(|_| FileError::msg("invalid sparse index mapping"))?
                .to_memory()?;
            index.insert(mapping)?;
        }
        for range in ranges {
            index.insert(SegmentMapping::new(
                range.offset,
                range.length,
                range
                    .offset
                    .checked_add(HEADER_SIZE / ALIGNMENT)
                    .context("sparse range offset overflow")?,
                false,
                0,
            ))?;
        }
        raw.clear();
        for mapping in index.dump() {
            raw.extend_from_slice(DiskSegmentMapping::from_memory(&mapping)?.as_bytes());
        }
        write_all_at(&file, HEADER_SIZE, &raw)?;
        file.set_len(HEADER_SIZE + raw.len() as u64)?;
        Ok(())
    };
    if inline {
        checkpoint()
    } else {
        tokio::task::spawn_blocking(checkpoint)
            .await
            .context("join sparse index checkpoint")?
    }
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
/// [`crate::lsmt_file::sys::sparse_extents_are_reliable`] — so a range can be reported as
/// data without anyone ever having written it.
///
/// This function therefore reports allocation and leaves the interpretation to
/// the caller, because the two callers need different things from it:
///
/// - Recovering a Sparse upper's index (`LSMTFile::open`) needs **written**, and
///   reading allocation as written is **catastrophic**: a speculatively
///   allocated block gets claimed as owned by the upper, the upper holds a hole
///   there, so the read returns zeros and masks every lower layer. That caller
///   gates on [`crate::lsmt_file::sys::sparse_extents_are_reliable`].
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
    ensure!(
        start_offset.is_multiple_of(ALIGNMENT),
        "start_offset {start_offset} of create_mappings_from_sparse must be aligned to {ALIGNMENT} bytes"
    );
    let file_size = file.size().await?;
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
            None => file_size,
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
