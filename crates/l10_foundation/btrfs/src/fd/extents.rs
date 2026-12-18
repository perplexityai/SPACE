//! Per-file extent accounting from a file's own file-extent items.
//!
//! `btrfs filesystem du` reports exclusive bytes through FIEMAP, and FIEMAP
//! decides whether each extent is shared by walking the extent's
//! back-references inside one uninterruptible ioctl. The walk's cost grows with
//! how many subvolumes reference the extent (every reflink or snapshot of a
//! shared base file adds one), so a single call has no bound the caller
//! controls and cannot be killed until it returns.
//!
//! [`extent_bytes`] reads only the measured file's own items, with
//! `BTRFS_IOC_TREE_SEARCH_V2` in fixed-size chunks, the mechanism
//! `btrfs subvolume find-new` uses. It never visits the extent tree, so its
//! cost is proportional to the file's extent-item count, whatever the fan-out,
//! and the caller regains control between chunks.
//!
//! Instead of exclusivity it reports which bytes were written after the file's
//! own origin. A clone (reflink) copies the source's file-extent item
//! verbatim, including the generation in which the source wrote the data, and
//! a snapshot shares its source's items outright. So an extent whose
//! generation predates the file's origin was inherited, and a later one was
//! written here, unless it came from a clone of data written in that same
//! transaction.

use std::fs::File;
use std::io;
use std::time::Instant;

/// Logical bytes of one regular file's allocated extents. Holes are excluded;
/// preallocated extents count; data not yet written back from the page cache
/// does not appear until writeback.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct ExtentBytes {
    /// Every allocated byte the file references, shared or not. This matches
    /// the `Total` column of `btrfs filesystem du`.
    pub referenced: u64,
    /// The bytes written after the file's origin: the later of the inode's
    /// creation and its subvolume's creation (for a snapshot, the transaction
    /// after it). Excludes bytes inherited from a reflink or snapshot source.
    /// Not exclusivity: a later snapshot of this file can share these bytes,
    /// and bytes inherited from a since-deleted source stay excluded.
    pub written: u64,
}

/// Reads `file`'s extent items and accounts them. Returns `TimedOut` if
/// `deadline` passes between search chunks; each chunk is bounded by a fixed
/// result buffer. Requires `CAP_SYS_ADMIN` (`TREE_SEARCH_V2`).
pub fn extent_bytes(file: &File, deadline: Instant) -> io::Result<ExtentBytes> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        let ino = file.metadata()?.ino();
        let info = super::subvolume_of(file)?;
        let inode_generation = linux::inode_generation(file, info.treeid, ino)?;
        let mut accounting =
            accounting::Accounting::new(info.origin_generation().max(inode_generation));
        linux::for_each_extent_item(file, info.treeid, ino, deadline, |item| {
            accounting.add(item)
        })?;
        Ok(accounting.bytes)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, deadline);
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(target_os = "linux")]
mod accounting {
    use std::io;

    use super::ExtentBytes;

    pub(super) const BTRFS_INODE_ITEM_KEY: u32 = 1;
    pub(super) const BTRFS_EXTENT_DATA_KEY: u32 = 108;
    pub(super) const FILE_EXTENT_INLINE: u8 = 0;
    pub(super) const FILE_EXTENT_REG: u8 = 1;
    pub(super) const FILE_EXTENT_PREALLOC: u8 = 2;
    /// The packed `btrfs_file_extent_item` header before inline data or the
    /// on-disk extent fields, and the full size of a regular or prealloc item.
    const FILE_EXTENT_HEADER_LEN: usize = 21;
    const FILE_EXTENT_REG_LEN: usize = 53;

    /// Folds `btrfs_file_extent_item` payloads into [`ExtentBytes`].
    pub(super) struct Accounting {
        since_generation: u64,
        pub(super) bytes: ExtentBytes,
    }

    impl Accounting {
        pub(super) fn new(since_generation: u64) -> Self {
            Self {
                since_generation,
                bytes: ExtentBytes::default(),
            }
        }

        pub(super) fn add(&mut self, item: &[u8]) -> io::Result<()> {
            let invalid =
                || io::Error::new(io::ErrorKind::InvalidData, "malformed file extent item");
            if item.len() < FILE_EXTENT_HEADER_LEN {
                return Err(invalid());
            }
            let generation = le_u64(item, 0)?;
            let bytes = match item.get(20).copied().ok_or_else(invalid)? {
                // Inline data lives in the metadata leaf; ram_bytes is its length.
                FILE_EXTENT_INLINE => le_u64(item, 8)?,
                FILE_EXTENT_REG | FILE_EXTENT_PREALLOC => {
                    if item.len() < FILE_EXTENT_REG_LEN {
                        return Err(invalid());
                    }
                    // A zero disk address is a hole.
                    if le_u64(item, 21)? == 0 {
                        return Ok(());
                    }
                    // num_bytes: the logical range this item references, so split
                    // and partially overwritten extents are not double counted.
                    le_u64(item, 45)?
                }
                _ => return Err(invalid()),
            };
            self.bytes.referenced = self.bytes.referenced.saturating_add(bytes);
            if generation >= self.since_generation {
                self.bytes.written = self.bytes.written.saturating_add(bytes);
            }
            Ok(())
        }
    }

    /// The little-endian u64 at `offset`, or `InvalidData` past the end.
    pub(super) fn le_u64(bytes: &[u8], offset: usize) -> io::Result<u64> {
        bytes
            .get(offset..offset.saturating_add(8))
            .and_then(|word| word.try_into().ok())
            .map(u64::from_le_bytes)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated btrfs item"))
    }

    pub(super) fn le_u32(bytes: &[u8], offset: usize) -> io::Result<u32> {
        bytes
            .get(offset..offset.saturating_add(4))
            .and_then(|word| word.try_into().ok())
            .map(u32::from_le_bytes)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated btrfs item"))
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::time::Instant;

    use super::accounting::{BTRFS_EXTENT_DATA_KEY, BTRFS_INODE_ITEM_KEY, le_u32, le_u64};

    /// `struct btrfs_ioctl_search_key`.
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct SearchKey {
        tree_id: u64,
        min_objectid: u64,
        max_objectid: u64,
        min_offset: u64,
        max_offset: u64,
        min_transid: u64,
        max_transid: u64,
        min_type: u32,
        max_type: u32,
        nr_items: u32,
        unused: u32,
        unused1: u64,
        unused2: u64,
        unused3: u64,
        unused4: u64,
    }

    /// `struct btrfs_ioctl_search_args_v2` with its flexible buffer. A leaf is
    /// at most 64 KiB, so no single item can exceed this buffer.
    #[repr(C)]
    struct SearchArgs {
        key: SearchKey,
        buf_size: u64,
        buf: [u64; SEARCH_BUFFER_WORDS],
    }

    const SEARCH_BUFFER_WORDS: usize = 8 * 1024;
    const SEARCH_HEADER_LEN: usize = 32;
    /// `_IOWR(0x94, 17, struct btrfs_ioctl_search_args_v2)`.
    const BTRFS_IOC_TREE_SEARCH_V2: u32 = 0xc070_9411;

    const _: () = {
        assert!(std::mem::size_of::<SearchKey>() == 104);
        assert!(std::mem::offset_of!(SearchArgs, buf) == 112);
    };

    /// One bounded search of `tree_id` for `ino`'s items of `item_type` from
    /// `min_offset`. Calls `visit(offset, payload)` per item and returns the
    /// last offset seen, or `None` when no items remain.
    fn search(
        file: &File,
        tree_id: u64,
        ino: u64,
        item_type: u32,
        min_offset: u64,
        mut visit: impl FnMut(u64, &[u8]) -> io::Result<()>,
    ) -> io::Result<Option<u64>> {
        let mut args = Box::new(SearchArgs {
            key: SearchKey {
                tree_id,
                min_objectid: ino,
                max_objectid: ino,
                min_offset,
                max_offset: u64::MAX,
                min_transid: 0,
                max_transid: u64::MAX,
                min_type: item_type,
                max_type: item_type,
                nr_items: u32::MAX,
                unused: 0,
                unused1: 0,
                unused2: 0,
                unused3: 0,
                unused4: 0,
            },
            buf_size: (SEARCH_BUFFER_WORDS * 8) as u64,
            buf: [0; SEARCH_BUFFER_WORDS],
        });
        // SAFETY: SearchArgs is the TREE_SEARCH_V2 layout with buf_size bytes
        // of writable buffer behind it; both live through the synchronous call.
        if unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                BTRFS_IOC_TREE_SEARCH_V2 as _,
                &mut *args as *mut SearchArgs,
            )
        } == -1
        {
            return Err(io::Error::last_os_error());
        }
        let found = args.key.nr_items as usize;
        // SAFETY: buf is plain initialized memory of exactly this many bytes.
        let buf = unsafe {
            std::slice::from_raw_parts(args.buf.as_ptr().cast::<u8>(), SEARCH_BUFFER_WORDS * 8)
        };
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "malformed tree search result");
        let mut position = 0;
        let mut last = None;
        for _ in 0..found {
            // struct btrfs_ioctl_search_header: transid, objectid, offset,
            // type, len, followed by len bytes of item.
            let objectid = le_u64(buf, position + 8)?;
            let offset = le_u64(buf, position + 16)?;
            let kind = le_u32(buf, position + 24)?;
            let len = le_u32(buf, position + 28)? as usize;
            position += SEARCH_HEADER_LEN;
            let payload = buf
                .get(position..position.saturating_add(len))
                .ok_or_else(invalid)?;
            position += len;
            // The key range admits only this inode and type, but keep the
            // accounting honest if a kernel ever returns more.
            if objectid != ino || kind != item_type {
                return Err(invalid());
            }
            visit(offset, payload)?;
            last = Some(offset);
        }
        Ok(last)
    }

    /// The generation (transaction) that created inode `ino`.
    pub(super) fn inode_generation(file: &File, tree_id: u64, ino: u64) -> io::Result<u64> {
        let mut generation = None;
        search(file, tree_id, ino, BTRFS_INODE_ITEM_KEY, 0, |_, item| {
            generation.get_or_insert(le_u64(item, 0)?);
            Ok(())
        })?;
        generation.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "inode item not found"))
    }

    /// Visits every file-extent item of `ino` in offset order, one bounded
    /// search per chunk, checking `deadline` between chunks.
    pub(super) fn for_each_extent_item(
        file: &File,
        tree_id: u64,
        ino: u64,
        deadline: Instant,
        mut visit: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut next = 0;
        loop {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "extent accounting deadline exceeded",
                ));
            }
            let last = search(
                file,
                tree_id,
                ino,
                BTRFS_EXTENT_DATA_KEY,
                next,
                |_, item| visit(item),
            )?;
            match last.and_then(|offset| offset.checked_add(1)) {
                Some(offset) => next = offset,
                None => return Ok(()),
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
