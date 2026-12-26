//! The digest of the metadata of a sealed layer.

use std::sync::Arc;

use sha2::{Digest, Sha256};
use zerocopy::FromBytes;

use super::helper::{check_version, ensure_trailer_of_header, verify_ht};
use super::types::HEADER_SIZE;
use crate::lsmt_file::error::{FileError, Result, ensure};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_index::format::HeaderTrailer;

/// The most bytes that one read asks for.
const CHUNK: u64 = 1 << 20;

/// SHA-256, as 64 lowercase hex characters, of the first 4096 bytes (the header) of a sealed
/// layer followed by every byte from the index offset in its trailer to the end of the
/// file: index, padding and trailer block. The data of the layer is not read.
///
/// Refused: a file whose first block is not a header or whose last block is not the trailer
/// of a sealed data file, a trailer with another id than the header, an index offset inside the header or inside the trailer block,
/// and a read that gives fewer bytes than were asked for.
///
/// Call it only for a file known to be sealed: after this process got a good answer from
/// its seal (`Ok`, or an error that says it was sealed and not reopened), or when a record
/// says that it is sealed. As when a layer is opened to be read, a file that is still
/// being written passes if its last block holds the bytes of a sealed trailer, and those
/// can be the bytes of a guest.
pub async fn meta_sha256(file: &Arc<dyn VirtualFile>) -> Result<String> {
    let size = file.size().await?;
    ensure!(
        size >= 2 * HEADER_SIZE,
        "meta_sha256: a file of {size} bytes is too small for a sealed layer"
    );
    let mut buffer = vec![0u8; CHUNK.min(size).max(HEADER_SIZE) as usize];
    let mut hasher = Sha256::new();

    let header = read_whole(file.as_ref(), 0, HEADER_SIZE, &mut buffer).await?;
    let (fields, _) = HeaderTrailer::read_from_prefix(header)
        .map_err(|_| FileError::msg("meta_sha256: the header cannot be read"))?;
    ensure!(
        fields.verify_magic() && fields.is_header(),
        "meta_sha256: the first block is not a header"
    );
    check_version(&fields, "header")?;
    hasher.update(header);

    let trailer = verify_ht(file, true, size).await?;
    ensure_trailer_of_header(&fields, &trailer)?;
    let mut offset = trailer.index_offset.get();
    ensure!(
        (HEADER_SIZE..=size - HEADER_SIZE).contains(&offset),
        "meta_sha256: the index offset {offset} is outside a file of {size} bytes"
    );
    while offset < size {
        let len = CHUNK.min(size - offset);
        hasher.update(read_whole(file.as_ref(), offset, len, &mut buffer).await?);
        offset += len;
    }
    Ok(hex::encode(hasher.finalize()))
}

/// The `len` bytes at `offset`, read into the front of `buffer` by one call.
async fn read_whole<'a>(
    file: &dyn VirtualFile,
    offset: u64,
    len: u64,
    buffer: &'a mut [u8],
) -> Result<&'a [u8]> {
    let (wanted, _) = buffer.split_at_mut(len as usize);
    let read = file.read_at_into(offset, wanted).await?;
    ensure!(
        read == wanted.len(),
        "meta_sha256: a read at {offset} gave {read} of {len} bytes"
    );
    Ok(wanted)
}
