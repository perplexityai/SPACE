// Ported from AgentENV storage/util/src/aligned_buffer.rs L1-112 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::io::{self, Error, ErrorKind};
use std::ops::Range;
use std::ptr::NonNull;

/// A heap-allocated byte buffer whose starting address is aligned to a given power-of-two
/// boundary.
///
/// This is required by Linux O_DIRECT I/O, which demands that the memory address, file offset,
/// and transfer length are all multiples of the logical block size (typically 512 bytes).
///
/// # Safety
/// The backing allocation is managed manually. `AlignedBuffer` is `Send` but not `Sync`;
/// callers must not share a reference across threads without external synchronisation.
pub struct AlignedBuffer {
    ptr: NonNull<u8>,
    layout: Layout,
    /// Optionally narrow the visible slice to a sub-range of the allocation.
    /// `AsRef` / `AsMut` honour this range.
    range: Range<usize>,
}

impl AlignedBuffer {
    /// Allocate `len` bytes with the given `align` (must be a power of two).
    pub fn new(len: usize, align: usize) -> io::Result<Self> {
        let layout = Layout::from_size_align(len, align).map_err(|err| {
            Error::new(
                ErrorKind::InvalidInput,
                format!("invalid Layout for AlignedBuffer: {err:?}"),
            )
        })?;
        if layout.size() == 0 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "zero sized AlignedBuffer",
            ));
        }
        // SAFETY: `layout` has a non-zero size, checked above.
        let ptr = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(ptr)
            .ok_or_else(|| Error::other("AlignedBuffer alloc returned null pointer"))?;
        Ok(Self {
            ptr,
            layout,
            range: 0..len,
        })
    }

    /// Length of the currently visible slice (respects any active sub-range).
    pub fn len(&self) -> usize {
        self.range.end - self.range.start
    }

    /// Returns `true` if the visible slice is empty.
    pub fn is_empty(&self) -> bool {
        self.range.start >= self.range.end
    }

    /// Narrow the visible slice to `range` (analogous to `&buf[start..end]`).
    ///
    /// Only the bounds of `range` are checked. The slice starts at the alignment of the
    /// allocation only when `range.start` is a multiple of it, and its length is that of the
    /// range: a caller that gives the slice to direct I/O picks a range that keeps both aligned.
    pub fn into_sub_range(mut self, range: Range<usize>) -> io::Result<Self> {
        if range.start >= range.end || range.end > self.layout.size() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "invalid subrange {range:?} for AlignedBuffer (size = {})",
                    self.layout.size()
                ),
            ));
        }
        self.range = range;
        Ok(self)
    }
}

impl AsRef<[u8]> for AlignedBuffer {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `range` lies inside the allocation: `new` sets it to `0..len`, and
        // `into_sub_range` refuses a range that ends past the allocation.
        let start = unsafe { self.ptr.as_ptr().add(self.range.start) };
        // SAFETY: the `len()` bytes from `start` are inside the allocation that `self` owns, and
        // the borrow of `self` keeps them alive and unwritten. Every byte is initialised: `new`
        // zeroes the allocation.
        unsafe { std::slice::from_raw_parts(start, self.len()) }
    }
}

impl AsMut<[u8]> for AlignedBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: `range` lies inside the allocation: `new` sets it to `0..len`, and
        // `into_sub_range` refuses a range that ends past the allocation.
        let start = unsafe { self.ptr.as_ptr().add(self.range.start) };
        // SAFETY: the `len()` bytes from `start` are inside the allocation that `self` owns, and
        // the exclusive borrow of `self` makes this the only reference to them. Every byte is
        // initialised: `new` zeroes the allocation.
        unsafe { std::slice::from_raw_parts_mut(start, self.len()) }
    }
}

impl std::fmt::Debug for AlignedBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedBuffer")
            .field("len", &self.len())
            .field("align", &self.layout.align())
            .finish()
    }
}

// SAFETY: the buffer is uniquely owned; no shared references exist across threads.
unsafe impl Send for AlignedBuffer {}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        if self.layout.size() != 0 {
            // SAFETY: `ptr` came from `alloc_zeroed` with this `layout` in `new`, and `drop` runs
            // once.
            unsafe {
                dealloc(self.ptr.as_ptr(), self.layout);
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod port_tests;
