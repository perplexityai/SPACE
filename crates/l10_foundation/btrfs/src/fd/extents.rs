//! Written-bytes estimates from a file's own file-extent items.
//!
//! `btrfs filesystem du` reports exclusive bytes through FIEMAP, and FIEMAP
//! decides whether each extent is shared by walking the extent's
//! back-references inside one uninterruptible ioctl. The walk's cost grows with
//! how many subvolumes reference the extent (every reflink or snapshot of a
//! shared base file adds one), so a single call has no bound the caller
//! controls and cannot be killed until it returns.
//!
//! [`written_bytes`] reads only the measured file's subvolume tree, with
//! `BTRFS_IOC_TREE_SEARCH_V2` in fixed-size chunks, the mechanism
//! `btrfs subvolume find-new` uses. It never visits the extent tree or any
//! back-reference, so snapshot and reflink fan-out add nothing to its cost,
//! and the caller regains control between chunks.
//!
//! Each search passes the cutoff as `min_transid`. The kernel then descends
//! only into tree blocks written at or after the cutoff, skipping older
//! subtrees by their parent's pointer generation without reading them, and
//! enforces the file's upper key bound only at the leaves it reaches. One
//! call ends when its 64 KiB buffer fills or at the first such leaf past the
//! file's keys. Beyond the file's own newer leaves it reads at most that one leaf and
//! the newer interior nodes on the way, which can cover unrelated files in the
//! same subvolume when their remaining children are all older. Its work is
//! therefore bounded by the subvolume's tree blocks written since the cutoff,
//! not by its older metadata or the file's inherited items; with a zero cutoff
//! it is the file's own leaves and their interior path, plus one leaf.
//! A reflink can still place old items in newer blocks, which the search
//! then reads and filters by item generation.
//!
//! Instead of exclusivity it reports the bytes whose data was written at or
//! after a caller-chosen generation. A clone (reflink) copies the source's
//! file-extent item verbatim, including the generation in which the data was
//! written, and a snapshot shares its source's items outright, so the
//! generation follows data wherever it is later cloned. A caller that takes the
//! generation in which an owner came into being ([`inode_generation`] of its
//! directory) counts what was written since, through any reflink or snapshot
//! within its lineage, and excludes older data it shares, such as a template.
//! The cutoff is chronology, not provenance: data someone else wrote after it
//! and reflinked in counts, and the owner's own data written before it does not.
//! A NoCoW in-place overwrite of an extent written before the cutoff keeps the
//! old generation, so it is not counted.

use std::fs::File;
use std::io;
use std::time::Instant;

/// The generation (transaction) in which `file`'s inode was created.
/// Requires `CAP_SYS_ADMIN` (`TREE_SEARCH_V2`).
pub fn inode_generation(file: &File) -> io::Result<u64> {
    #[cfg(target_os = "linux")]
    {
        linux::Search::new(file)?.inode_generation()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Logical bytes of `file`'s allocated extents whose data was written at or
/// after `since_generation`. Holes are excluded, preallocated extents count,
/// and data not yet written back from the page cache does not appear until
/// writeback. Not exclusivity: other files can share these bytes.
///
/// Returns `TimedOut` if `deadline` passes between search chunks. Each chunk
/// fills at most a fixed result buffer, and its kernel work is bounded by the
/// subvolume's tree blocks written since `since_generation` (see the module
/// docs), never by how many subvolumes share the data. Requires `CAP_SYS_ADMIN`
/// (`TREE_SEARCH_V2`).
pub fn written_bytes(file: &File, since_generation: u64, deadline: Instant) -> io::Result<u64> {
    #[cfg(target_os = "linux")]
    {
        let mut accounting = accounting::Accounting::new(since_generation);
        linux::Search::new(file)?
            .extent_items(since_generation, deadline, |item| accounting.add(item))?;
        Ok(accounting.written)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, since_generation, deadline);
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(target_os = "linux")]
mod accounting {
    use std::io;

    pub(super) const BTRFS_INODE_ITEM_KEY: u32 = 1;
    pub(super) const BTRFS_EXTENT_DATA_KEY: u32 = 108;
    pub(super) const FILE_EXTENT_INLINE: u8 = 0;
    pub(super) const FILE_EXTENT_REG: u8 = 1;
    pub(super) const FILE_EXTENT_PREALLOC: u8 = 2;
    /// The packed `btrfs_file_extent_item` header before inline data or the
    /// on-disk extent fields, and the full size of a regular or prealloc item.
    const FILE_EXTENT_HEADER_LEN: usize = 21;
    const FILE_EXTENT_REG_LEN: usize = 53;

    /// Sums the written bytes of `btrfs_file_extent_item` payloads.
    pub(super) struct Accounting {
        since_generation: u64,
        pub(super) written: u64,
    }

    impl Accounting {
        pub(super) fn new(since_generation: u64) -> Self {
            Self {
                since_generation,
                written: 0,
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
            if generation >= self.since_generation {
                self.written = self.written.saturating_add(bytes);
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

    /// Bounded searches of one inode's items, reusing one result buffer.
    pub(super) struct Search<'a> {
        file: &'a File,
        ino: u64,
        args: Box<SearchArgs>,
    }

    impl<'a> Search<'a> {
        pub(super) fn new(file: &'a File) -> io::Result<Self> {
            use std::os::unix::fs::MetadataExt;
            let ino = file.metadata()?.ino();
            // SAFETY: SearchArgs is plain integers, for which zero is valid.
            let args = unsafe { Box::<SearchArgs>::new_zeroed().assume_init() };
            Ok(Self { file, ino, args })
        }

        /// The generation (transaction) that created the inode.
        pub(super) fn inode_generation(&mut self) -> io::Result<u64> {
            let mut generation = None;
            self.chunk(BTRFS_INODE_ITEM_KEY, 0, 0, |item| {
                generation.get_or_insert(le_u64(item, 0)?);
                Ok(())
            })?;
            generation
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "inode item not found"))
        }

        /// Visits, in offset order, every file-extent item in a tree block
        /// written at or after `min_transid`, one buffer-sized chunk at a
        /// time, checking `deadline` between chunks. An item of that
        /// generation or later lives in such a block, since changing it
        /// rewrote the block. A chunk's kernel work is bounded by the
        /// subvolume's blocks written since `min_transid` (module docs), and
        /// the deadline cannot interrupt one.
        pub(super) fn extent_items(
            &mut self,
            min_transid: u64,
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
                let last = self.chunk(BTRFS_EXTENT_DATA_KEY, next, min_transid, &mut visit)?;
                match last.and_then(|offset| offset.checked_add(1)) {
                    Some(offset) => next = offset,
                    None => return Ok(()),
                }
            }
        }

        /// One search for items of `item_type` from `min_offset` in blocks no
        /// older than `min_transid`. Returns the last offset seen, or `None`
        /// when no items remain.
        fn chunk(
            &mut self,
            item_type: u32,
            min_offset: u64,
            min_transid: u64,
            mut visit: impl FnMut(&[u8]) -> io::Result<()>,
        ) -> io::Result<Option<u64>> {
            self.args.key = SearchKey {
                // Zero searches the tree of the subvolume holding the file.
                tree_id: 0,
                min_objectid: self.ino,
                max_objectid: self.ino,
                min_offset,
                max_offset: u64::MAX,
                min_transid,
                max_transid: u64::MAX,
                min_type: item_type,
                max_type: item_type,
                nr_items: u32::MAX,
                unused: 0,
                unused1: 0,
                unused2: 0,
                unused3: 0,
                unused4: 0,
            };
            self.args.buf_size = (SEARCH_BUFFER_WORDS * 8) as u64;
            let args: *mut SearchArgs = &mut *self.args;
            // SAFETY: SearchArgs is the TREE_SEARCH_V2 layout with buf_size
            // bytes of writable buffer; both live through the synchronous call.
            if unsafe { libc::ioctl(self.file.as_raw_fd(), BTRFS_IOC_TREE_SEARCH_V2 as _, args) }
                == -1
            {
                return Err(io::Error::last_os_error());
            }
            let found = self.args.key.nr_items as usize;
            // SAFETY: buf is plain initialized memory of exactly this many bytes.
            let buf = unsafe {
                std::slice::from_raw_parts(
                    self.args.buf.as_ptr().cast::<u8>(),
                    SEARCH_BUFFER_WORDS * 8,
                )
            };
            let invalid =
                || io::Error::new(io::ErrorKind::InvalidData, "malformed tree search result");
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
                if objectid != self.ino || kind != item_type {
                    return Err(invalid());
                }
                visit(payload)?;
                last = Some(offset);
            }
            Ok(last)
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
