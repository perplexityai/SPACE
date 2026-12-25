// Holds the index rules and the error texts of AgentENV storage/util/src/io_ring/uring.rs
// L339-431, L440-454 and, in another form, L245-249 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.

use std::io;

use crate::io_ring::error::Error;
use crate::io_ring::id_allocator::ReloadableIDAllocator;

/// The error texts of one kind of sparse table.
pub(crate) struct Texts {
    no_table: &'static str,
    full: &'static str,
    register: &'static str,
    unused: &'static str,
    unregister: &'static str,
}

pub(crate) const BUFFERS: Texts = Texts {
    no_table: "io uring does not support sparse buffer",
    full: "try to register too many buffers for io uring",
    register: "register buffers",
    unused: "try to unregister an unused buffer with id",
    unregister: "unregister buffer",
};

pub(crate) const FILES: Texts = Texts {
    no_table: "io uring does not support sparse file",
    full: "try to register too many files for io uring",
    register: "register fds",
    unused: "try to unregister an unused file with id",
    unregister: "unregister_fd_sync",
};

/// The index rules of one sparse table of a ring. It makes no kernel call:
/// the caller gives the call as a closure, so the rules have tests with no ring.
pub(crate) struct SparseTable {
    ids: ReloadableIDAllocator,
    slots: Option<u32>,
    texts: &'static Texts,
}

impl SparseTable {
    /// `slots` is the size of the table; `None` if the ring has no such table.
    pub(crate) fn new(slots: Option<u32>, texts: &'static Texts) -> Self {
        let ids = ReloadableIDAllocator::new(0);
        Self { ids, slots, texts }
    }

    /// Takes a free index. A full table takes none: upstream took the next id
    /// and then compared it with the size, so each failed call lost an id.
    fn take(&self, full: &'static str) -> Result<u32, Error> {
        let slots = self
            .slots
            .ok_or(Error::NoSparseTable(self.texts.no_table))?;
        self.ids.allocate_below(slots).ok_or(Error::TableFull(full))
    }

    /// Takes an index and gives it to `update`. If `update` returns an error
    /// or panics, the index is free again. Upstream freed it on an error for
    /// buffers and not for files, and on a panic for neither.
    ///
    /// `update` makes a kernel call of one entry. On an error the kernel took
    /// no entry. A panic frees the index too, so `update` must not panic once
    /// the kernel may have taken the entry. In `uring.rs` the one panic is the
    /// borrow of the ring, which comes before the kernel call.
    pub(crate) fn register(
        &self,
        update: impl FnOnce(u32) -> io::Result<()>,
    ) -> Result<u32, Error> {
        self.register_if(|_| Ok(()), update)
    }

    /// [register](Self::register), but `allowed` can refuse the index that
    /// was taken. That index is then free again, and `update` is not called.
    pub(crate) fn register_if(
        &self,
        allowed: impl FnOnce(u32) -> Result<(), Error>,
        update: impl FnOnce(u32) -> io::Result<()>,
    ) -> Result<u32, Error> {
        let mut reserved = Reserved {
            ids: &self.ids,
            idx: self.take(self.texts.full)?,
            registered: false,
        };
        allowed(reserved.idx)?;
        update(reserved.idx).map_err(Error::kernel(self.texts.register))?;
        reserved.registered = true;
        Ok(reserved.idx)
    }

    /// Takes an index and makes no kernel call. Upstream has it for buffers only.
    pub(crate) fn occupy(&self) -> Result<u32, Error> {
        self.take("io uring try to register too many buffers")
    }

    /// Frees an index that `occupy` gave.
    pub(crate) fn release(&self, idx: u32) -> Result<(), Error> {
        if self.ids.is_free(idx) {
            return Err(Error::UnusedIndex(
                "try to release an unused buffer id",
                idx,
            ));
        }
        self.ids.recycle(idx);
        Ok(())
    }

    /// Frees an index after `update` succeeds. If `update` fails, the index
    /// stays in use, as upstream.
    pub(crate) fn unregister(
        &self,
        idx: u32,
        update: impl FnOnce() -> io::Result<()>,
    ) -> Result<(), Error> {
        if self.ids.is_free(idx) {
            return Err(Error::UnusedIndex(self.texts.unused, idx));
        }
        update().map_err(Error::kernel(self.texts.unregister))?;
        self.ids.recycle(idx);
        Ok(())
    }
}

/// An index that is taken and not yet registered: a drop frees it, also the
/// drop of a panic.
struct Reserved<'a> {
    ids: &'a ReloadableIDAllocator,
    idx: u32,
    registered: bool,
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        if !self.registered {
            self.ids.recycle(self.idx);
        }
    }
}

#[cfg(test)]
mod tests;
