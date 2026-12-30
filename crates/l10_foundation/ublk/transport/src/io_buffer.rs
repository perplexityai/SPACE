// Ported from AgentENV storage/ublk/src/io_buffer.rs L3-3 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L164-245 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L248-259 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L267-329 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L410-429 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L437-437 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/io_buffer.rs L445-455 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The I/O buffer of a queue slot: one aligned heap allocation that the
//! kernel reads and writes while the slot's command is in flight.

use std::alloc::{Layout, LayoutError, alloc_zeroed, dealloc};
use std::ptr::NonNull;

/// Why a buffer was not made or not written.
#[derive(Debug, thiserror::Error)]
pub enum IoBufferError {
    #[error("UserBuffer size cannot be zero")]
    ZeroSize,
    #[error("invalid layout, size = {size} align = {align}")]
    Layout {
        size: usize,
        align: usize,
        #[source]
        source: LayoutError,
    },
    #[error("allocate UserBuffer failed, size = {size} align = {align}")]
    Alloc { size: usize, align: usize },
    #[error("offset {offset} len = {len} out of range of a buffer of {capacity} bytes")]
    OutOfRange {
        offset: u64,
        len: usize,
        capacity: usize,
    },
}

/// An aligned user-space I/O buffer. It owns its memory, which starts as
/// zeros.
#[derive(Debug)]
pub struct UserBuffer {
    ptr: NonNull<u8>,
    layout: Layout,
}

// SAFETY: the pointer is the only one to an allocation that the value owns,
// and the allocation is not tied to a thread.
unsafe impl Send for UserBuffer {}

impl UserBuffer {
    pub fn new(size: usize, align: usize) -> Result<Self, IoBufferError> {
        let layout =
            Layout::from_size_align(size, align).map_err(|source| IoBufferError::Layout {
                size,
                align,
                source,
            })?;
        if layout.size() == 0 {
            return Err(IoBufferError::ZeroSize);
        }
        // SAFETY: the size of the layout is not 0.
        let ptr = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(ptr).ok_or(IoBufferError::Alloc { size, align })?;
        Ok(Self { ptr, layout })
    }

    /// The address of the buffer, for the command of its slot.
    pub(crate) fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Where `offset..offset + len` starts, when the range lies in the buffer.
    fn start(&self, offset: u64, len: usize) -> Result<usize, IoBufferError> {
        usize::try_from(offset)
            .ok()
            .filter(|start| start.checked_add(len).is_some_and(|end| end <= self.len()))
            .ok_or(IoBufferError::OutOfRange {
                offset,
                len,
                capacity: self.len(),
            })
    }

    /// Return a **mutable** sub slice started from `offset`, and len = `len`.
    ///
    /// Return error if try to access a sub slice out of range.
    pub fn subslice_mut(&mut self, offset: u64, len: usize) -> Result<&mut [u8], IoBufferError> {
        let start = self.start(offset, len)?;
        // SAFETY: `start` is at most `len()`, so it lies in the allocation or
        // one past its end.
        let first = unsafe { self.ptr.as_ptr().add(start) };
        // SAFETY: `start` keeps the range inside the allocation, whose bytes
        // are all set, and `&mut self` is the only access to them.
        Ok(unsafe { std::slice::from_raw_parts_mut(first, len) })
    }

    /// Return a sub slice started from `offset`, span `len`.
    ///
    /// Return error if try to access a sub slice out of range.
    pub fn subslice(&self, offset: u64, len: usize) -> Result<&[u8], IoBufferError> {
        let start = self.start(offset, len)?;
        // SAFETY: `start` is at most `len()`, so it lies in the allocation or
        // one past its end.
        let first = unsafe { self.ptr.as_ptr().add(start) };
        // SAFETY: `start` keeps the range inside the allocation, whose bytes
        // are all set, and no one writes them while `self` is borrowed.
        Ok(unsafe { std::slice::from_raw_parts(first, len) })
    }

    pub fn len(&self) -> usize {
        self.layout.size()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Copy from `src` into this user buffer at `offset`.
    ///
    /// Return error if it will copy out of range.
    pub fn copy_from(&mut self, src: &[u8], offset: u64) -> Result<(), IoBufferError> {
        self.subslice_mut(offset, src.len())?.copy_from_slice(src);
        Ok(())
    }
}

impl Drop for UserBuffer {
    fn drop(&mut self) {
        // SAFETY: `new` got the pointer from the allocator with this layout.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

/// The buffer of a queue slot.
#[derive(Debug)]
pub enum IOBuffer {
    /// User buffer means allocated at user space
    User(UserBuffer),
}

impl IOBuffer {
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        match self {
            IOBuffer::User(user_buf) => user_buf.len(),
        }
    }
}
