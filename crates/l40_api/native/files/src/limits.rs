//! The size limits of Native file requests. A server that answers them uses
//! these, so a request accepted by one is accepted by every other.

pub use pplx_space_public_api::limits::{
    MAX_FILE_WRITE_BATCH_BYTES, MAX_FILE_WRITE_BYTES, WRITE_FILE_BATCH_BODY_LIMIT_BYTES,
    WRITE_FILE_BODY_LIMIT_BYTES,
};

pub const MAX_FILE_LIST_ENTRIES: usize = 10_000;
pub const MAX_FILE_READ_BYTES: u64 = 16 * 1024 * 1024;
// Raw bytes per data message. A multiple of 3, so each message decodes from
// whole base64 quanta straight into its own buffer.
pub const FILE_WRITE_CHUNK_BYTES: usize = 1024 * 1024 - 1;
pub(crate) const FILE_WRITE_CHUNK_BASE64_CHARS: usize = FILE_WRITE_CHUNK_BYTES / 3 * 4;
pub const DEFAULT_FILE_LIST_DEPTH: u32 = 1;
