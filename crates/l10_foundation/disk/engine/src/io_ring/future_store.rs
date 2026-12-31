// Ported from AgentENV storage/util/src/io_ring/uring.rs L15-23, L253-276, L299-309 at
// 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.

use std::collections::HashMap;
use std::task::{Poll, Waker};

/// The low half of a `user_data` is the index of a slot, and the high half
/// is the generation of the slot.
const INDEX_BITS: u32 = 32;
const INDEX_MASK: u64 = (1 << INDEX_BITS) - 1;

/// The generation of a slot that was never freed. It is above zero, so a
/// `user_data` below `1 << 32` names no request. An entry that did not go
/// through `send` has such a value unless its owner chose another one.
const FIRST_GENERATION: u32 = 1;

#[derive(Debug)]
struct RingFutureData {
    waker: Option<Waker>,
    result: Option<i32>,
    /// When `true` the owning `RingFuture` has been dropped before the
    /// kernel delivered the CQE. `complete` will discard the late result
    /// and reclaim the slot.
    cancelled: bool,
    /// The slots of the ring's file table that the entry names.
    files: [Option<u32>; 2],
}

/// One place of the table. `data` is `None` while no request owns the slot.
/// The generation goes up by one each time the slot is freed, so the
/// `user_data` of a request that is over names nothing.
#[derive(Debug)]
struct Slot {
    generation: u32,
    data: Option<RingFutureData>,
}

impl Slot {
    /// A request owns the slot and its completion has not been taken.
    fn waits(&self) -> bool {
        matches!(&self.data, Some(data) if data.result.is_none())
    }
}

/// The requests of one ring, from `send` to their completion. A request is
/// named by its `user_data`. The table makes no kernel call and calls no
/// waker: it hands each waker to its caller, which wakes or drops it after
/// the borrow of the table has ended. So the rules have tests with no ring.
#[derive(Debug, Default)]
pub(crate) struct FutureStore {
    slots: Vec<Slot>,
    /// The indexes of the slots that a new request can take.
    free: Vec<u32>,
    /// The requests whose completion has not been taken.
    in_flight: usize,
    /// The completions that named no request in flight.
    strays: u64,
    /// For each slot of the file table that a request in flight names: how
    /// often it is named.
    named: HashMap<u32, usize>,
}

impl FutureStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Takes a slot for a new request and returns its `user_data`. `None`:
    /// every index that 32 bits can hold has a slot in use.
    pub(crate) fn insert(&mut self) -> Option<u64> {
        let index = match self.free.pop() {
            Some(index) => index,
            None => {
                let index = u32::try_from(self.slots.len()).ok()?;
                self.slots.push(Slot {
                    generation: FIRST_GENERATION,
                    data: None,
                });
                index
            }
        };
        let slot = self.slots.get_mut(usize::try_from(index).ok()?)?;
        slot.data = Some(RingFutureData {
            waker: None,
            result: None,
            cancelled: false,
            files: [None; 2],
        });
        self.in_flight = self.in_flight.saturating_add(1);
        Some((u64::from(slot.generation) << INDEX_BITS) | u64::from(index))
    }

    /// Records the slots of the ring's file table that the entry of a new
    /// request names.
    pub(crate) fn name_files(&mut self, user_data: u64, files: [Option<u32>; 2]) {
        let found = Self::find(&mut self.slots, user_data);
        if let Some(data) = found.and_then(|(_, slot)| slot.data.as_mut()) {
            data.files = files;
            for idx in files.into_iter().flatten() {
                *self.named.entry(idx).or_default() += 1;
            }
        }
    }

    /// Says if a request whose completion has not been taken names the slot
    /// `idx` of the file table. It also does so after its future was dropped.
    pub(crate) fn names_file(&self, idx: u32) -> bool {
        self.named.contains_key(&idx)
    }

    /// The request names its slots of the file table no more.
    fn unname(named: &mut HashMap<u32, usize>, data: &RingFutureData) {
        for idx in data.files.into_iter().flatten() {
            if let Some(count) = named.get_mut(&idx) {
                *count -= 1;
                if *count == 0 {
                    named.remove(&idx);
                }
            }
        }
    }

    /// Frees the slot of a request whose entry was not queued: no completion
    /// will come for it. Returns its waker, for the caller to drop after its
    /// borrow of the table has ended.
    pub(crate) fn give_back(&mut self, user_data: u64) -> Option<Waker> {
        let (index, slot) = Self::find(&mut self.slots, user_data)?;
        if !slot.waits() {
            return None;
        }
        self.in_flight = self.in_flight.saturating_sub(1);
        Self::unname(&mut self.named, slot.data.as_ref()?);
        Self::release(slot, index, &mut self.free)
    }

    /// Takes one completion of the ring. `more` is the flag of the kernel
    /// that says another completion follows for the same entry.
    ///
    /// The completion is taken only by a request that waits for it: then the
    /// request gets `result`, and the waker of its future is returned for
    /// the caller to wake after its borrow of the table has ended. A
    /// `user_data` that names no slot, a free slot, a slot of another
    /// generation or a request that has its result already is a stray: it
    /// is counted, and no slot is changed.
    pub(crate) fn complete(&mut self, user_data: u64, result: i32, more: bool) -> Option<Waker> {
        let found = Self::find(&mut self.slots, user_data);
        let Some((index, slot)) = found.filter(|(_, slot)| slot.waits()) else {
            self.strays = self.strays.saturating_add(1);
            return None;
        };
        if more {
            // The kernel still works on the entry. Only its last completion
            // ends the request.
            return None;
        }
        self.in_flight = self.in_flight.saturating_sub(1);
        let data = slot.data.as_mut()?;
        Self::unname(&mut self.named, data);
        if !data.cancelled {
            data.result = Some(result);
            return data.waker.take();
        }
        // The owning RingFuture was dropped before this CQE arrived. Discard
        // the result and reclaim the slot. The drop took the waker.
        Self::release(slot, index, &mut self.free)
    }

    /// The result of the request, or `Pending` with `waker` kept for its
    /// completion. The second value is the waker that the table does not
    /// keep: the caller drops it after its borrow of the table has ended.
    pub(crate) fn poll(&mut self, user_data: u64, waker: Waker) -> (Poll<i32>, Option<Waker>) {
        let found = Self::find(&mut self.slots, user_data);
        let Some(data) = found.and_then(|(_, slot)| slot.data.as_mut()) else {
            // Upstream panics here. No request has this `user_data`, so no
            // completion came for it: the answer is `Pending`, for ever.
            return (Poll::Pending, Some(waker));
        };
        match data.result {
            Some(result) => (Poll::Ready(result), Some(waker)),
            None => (Poll::Pending, data.waker.replace(waker)),
        }
    }

    /// The future of the request is dropped. Returns its waker, for the
    /// caller to drop after its borrow of the table has ended.
    pub(crate) fn drop_future(&mut self, user_data: u64) -> Option<Waker> {
        let (index, slot) = Self::find(&mut self.slots, user_data)?;
        let data = slot.data.as_mut()?;
        if data.result.is_none() {
            // CQE has not arrived yet. Mark the slot as cancelled so that
            // `complete` will discard the late result and reclaim the slot,
            // instead of delivering to a recycled future.
            data.cancelled = true;
            return data.waker.take();
        }
        // CQE already arrived, safe to free the slot immediately.
        Self::release(slot, index, &mut self.free)
    }

    /// The number of requests whose completion has not been taken.
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// The number of completions that named no request in flight.
    pub(crate) fn strays(&self) -> u64 {
        self.strays
    }

    /// The slot that `user_data` names: its index is in the table, and its
    /// generation is the one of the `user_data`. The slot can be free.
    fn find(slots: &mut [Slot], user_data: u64) -> Option<(u32, &mut Slot)> {
        let index = u32::try_from(user_data & INDEX_MASK).ok()?;
        let generation = u32::try_from(user_data >> INDEX_BITS).ok()?;
        let slot = slots.get_mut(usize::try_from(index).ok()?)?;
        (slot.generation == generation).then_some((index, slot))
    }

    /// Frees a slot and returns the waker that it held. A slot at the last
    /// generation is retired: it stays out of the free list, so one ring
    /// gives each `user_data` out once.
    fn release(slot: &mut Slot, index: u32, free: &mut Vec<u32>) -> Option<Waker> {
        let data = slot.data.take();
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            free.push(index);
        }
        data.and_then(|data| data.waker)
    }
}

#[cfg(test)]
mod tests;
