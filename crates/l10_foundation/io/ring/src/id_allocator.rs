// Ported from AgentENV storage/util/src/id_allocator.rs L1-116 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.

use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, PoisonError};

#[derive(Debug)]
pub struct ReloadableIDAllocator {
    inner: Mutex<ReloadableIDAllocatorInner>,
}

#[derive(Debug)]
struct ReloadableIDAllocatorInner {
    next_id: u32,
    free_ids_lookup: HashSet<u32>,
    free_ids: VecDeque<u32>,
}

impl ReloadableIDAllocatorInner {
    fn insert_free_id(&mut self, id: u32) {
        if id >= self.next_id {
            return;
        }
        self.insert_known_free_id(id);
    }

    fn insert_known_free_id(&mut self, id: u32) {
        if self.free_ids_lookup.contains(&id) {
            return;
        }
        self.free_ids_lookup.insert(id);
        self.free_ids.push_back(id);
    }

    #[cfg(test)]
    fn pop_free_id(&mut self) -> Option<u32> {
        if let Some(id) = self.free_ids.pop_front() {
            self.free_ids_lookup.remove(&id);
            Some(id)
        } else {
            None
        }
    }

    /// It will move `id` from free_ids if exists
    ///
    /// Return whether find `id` in existing free_ids
    fn remove_free_id(&mut self, id: u32) -> bool {
        if !self.free_ids_lookup.remove(&id) {
            // id is not in `free_ids_lookup`
            return false;
        }

        if let Some(pos) = self.free_ids.iter().position(|val| *val == id) {
            self.free_ids.remove(pos);
        }
        true
    }
}

impl ReloadableIDAllocator {
    pub fn new(initial_idx: u32) -> Self {
        Self {
            inner: Mutex::new(ReloadableIDAllocatorInner {
                next_id: initial_idx,
                free_ids: VecDeque::new(),
                free_ids_lookup: HashSet::new(),
            }),
        }
    }

    /// Tell allocator that `id` has been occupied. Typically
    /// used when reloading. If the `id` is not free, this function
    /// returns and changes nothing. It panics if `id` is above 100_000.
    pub fn occupy_idx(&self, id: u32) {
        // id should not be too big
        assert!(id <= 100_000, "try occupy big id {id}");
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        // remove id from free_ids
        if inner.remove_free_id(id) {
            return;
        }
        // then try to allocate `id`, from `next_id`
        for val in inner.next_id..id {
            inner.insert_known_free_id(val);
        }
        if inner.next_id <= id {
            inner.next_id = id + 1;
        }
    }

    /// For the tests only: it has no limit, so its add can overflow. See `allocate_below`.
    #[cfg(test)]
    pub fn allocate(&self) -> u32 {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(val) = inner.pop_free_id() {
            val
        } else {
            let res = inner.next_id;
            inner.next_id += 1;
            res
        }
    }

    /// Hands out an id below `limit`, or returns `None` and changes nothing
    /// when there is none. An id at or over `limit` stays in the free queue;
    /// the search goes past it, so the cost is linear in the queue length
    /// when such ids are in the queue, and constant when none is.
    pub fn allocate_below(&self, limit: u32) -> Option<u32> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = inner.free_ids.iter().position(|id| *id < limit) {
            let id = inner.free_ids.remove(pos)?;
            inner.free_ids_lookup.remove(&id);
            return Some(id);
        }
        if inner.next_id >= limit {
            return None;
        }
        let id = inner.next_id;
        inner.next_id += 1;
        Some(id)
    }

    pub fn recycle(&self, id: u32) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert_free_id(id);
    }

    /// Check whether `id` is free (has not been allocated).
    pub fn is_free(&self, id: u32) -> bool {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.free_ids_lookup.contains(&id) {
            return true;
        }
        id >= inner.next_id
    }

    /// Check whether `id` is occupied (has already been allocated).
    pub fn is_occupied(&self, id: u32) -> bool {
        !self.is_free(id)
    }
}

#[cfg(test)]
mod tests;
