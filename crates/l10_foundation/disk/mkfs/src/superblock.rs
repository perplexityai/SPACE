//! The few superblock fields that say the file system is the one asked for.

use uuid::Uuid;

use crate::Made;

/// Where the superblock starts on the device.
const START: usize = 1024;
const MAGIC: u16 = 0xEF53;
/// The state of a file system that was cleanly left, with no error noted.
const CLEAN: u16 = 1;
/// The block size is 1024 shifted left by this.
const LOG_BLOCK_SIZE_4096: u32 = 2;
/// The compat, incompat and read-only compat words of exactly the features
/// mke2fs is told to use: `has_journal ext_attr resize_inode dir_index`, then
/// `filetype extent 64bit flex_bg`, then `sparse_super large_file huge_file
/// dir_nlink extra_isize metadata_csum`.
const FEATURE_WORDS: [u32; 3] = [0x3C, 0x2C2, 0x46B];

/// What the superblock read back got wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReadBack {
    #[error("no ext4 magic number")]
    Magic,
    #[error("another UUID")]
    Uuid,
    #[error("not marked clean")]
    State,
    #[error("another block size")]
    BlockSize,
    #[error("other features: compat, incompat and read-only compat are {found:x?}")]
    Features { found: [u32; 3] },
    #[error("{found} blocks, not {wanted}")]
    BlockCount { found: u64, wanted: u64 },
}

/// `device_start` is the start of the device, at least 2048 bytes of it.
pub(crate) fn judge(device_start: &[u8], uuid: Uuid, size_bytes: u64) -> Result<Made, ReadBack> {
    let superblock = device_start.get(START..).unwrap_or_default();
    if field(superblock, 0x38).map(u16::from_le_bytes) != Some(MAGIC) {
        return Err(ReadBack::Magic);
    }
    if field(superblock, 0x68) != Some(uuid.into_bytes()) {
        return Err(ReadBack::Uuid);
    }
    if field(superblock, 0x3A).map(u16::from_le_bytes) != Some(CLEAN) {
        return Err(ReadBack::State);
    }
    if field(superblock, 0x18).map(u32::from_le_bytes) != Some(LOG_BLOCK_SIZE_4096) {
        return Err(ReadBack::BlockSize);
    }
    let half = |at| field(superblock, at).map_or(0, u32::from_le_bytes);
    let found = [half(0x5C), half(0x60), half(0x64)];
    if found != FEATURE_WORDS {
        return Err(ReadBack::Features { found });
    }
    let blocks = u64::from(half(0x150)) << 32 | u64::from(half(0x04));
    let wanted = size_bytes / 4096;
    if blocks != wanted {
        return Err(ReadBack::BlockCount {
            found: blocks,
            wanted,
        });
    }
    Ok(Made { blocks })
}

fn field<const N: usize>(superblock: &[u8], at: usize) -> Option<[u8; N]> {
    superblock.get(at..)?.first_chunk().copied()
}
