// Ported from AgentENV storage/util/src/id_allocator.rs L120-222 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Upstream tests of id_allocator.rs, carried from its inline test module.

use std::collections::HashSet;

use crate::io_ring::id_allocator::ReloadableIDAllocator;
use rand::{self, RngExt, SeedableRng, seq::SliceRandom};

#[test]
fn test_id_allocator() {
    const START: u32 = 10;
    let allocator = ReloadableIDAllocator::new(START);
    let mut allocated_id = Vec::new();
    for i in 0..10000 {
        let id = allocator.allocate();
        assert_eq!(id, i + START);
        allocated_id.push(id);
    }
    let mut rng = rand::rngs::SmallRng::seed_from_u64(0xdeadbeef);
    allocated_id.shuffle(&mut rng);
    for _ in 0..5000 {
        let id = allocated_id.pop().unwrap();
        allocator.recycle(id);
    }
    let mut num = HashSet::new();
    for _ in 0..5000 {
        let id = allocator.allocate();
        num.insert(id);
        assert!(id <= START + 10000);
    }
    assert_eq!(num.len(), 5000);
}

#[test]
fn test_id_allocator_reload() {
    const START: u32 = 1;
    let allocator = ReloadableIDAllocator::new(START);
    let mut rng = rand::rngs::SmallRng::seed_from_u64(0xdeadbeef);
    let mut occupied_ids = HashSet::new();
    while occupied_ids.len() < 200 {
        let id = rng.random_range(1..5000);
        occupied_ids.insert(id);
    }
    let occupied_ids = occupied_ids.into_iter().collect::<Vec<_>>();
    for id in occupied_ids.iter().copied() {
        allocator.occupy_idx(id);
    }

    let mut allocated_ids = HashSet::new();
    for _ in 0..5000 {
        let id = allocator.allocate();
        assert!(occupied_ids.iter().all(|val| *val != id));
        assert!(allocated_ids.insert(id));
        assert!(id <= 5200);
    }
    assert_eq!(allocated_ids.len(), 5000);
}

#[test]
fn test_id_allocator_recycle_multiple() {
    const START: u32 = 1;
    let allocator = ReloadableIDAllocator::new(START);
    let mut occupied_ids = HashSet::new();
    for _ in 0..200 {
        let id = allocator.allocate();
        occupied_ids.insert(id);
    }
    assert_eq!(occupied_ids.len(), 200);

    while !occupied_ids.is_empty() {
        let id = occupied_ids.iter().next().copied().unwrap();
        occupied_ids.take(&id);
        // recycle the same id 5 times
        for _ in 0..5 {
            allocator.recycle(id);
        }
    }

    for _ in 0..1000 {
        // if the allocator does not support one id for multiple times
        // it might allocate same id multiple times
        let id = allocator.allocate();
        occupied_ids.insert(id);
    }
    assert_eq!(occupied_ids.len(), 1000);
}

#[test]
fn test_id_allocator_is_free() {
    const START: u32 = 1;
    let allocator = ReloadableIDAllocator::new(START);
    allocator.occupy_idx(120);
    allocator.occupy_idx(33);
    allocator.occupy_idx(88);
    let mut occupied_ids: HashSet<u32> = HashSet::from_iter([120, 33, 88]);
    for _ in 0..200 {
        let id = allocator.allocate();
        occupied_ids.insert(id);
    }
    assert_eq!(occupied_ids.len(), 203);

    for id in 1..400 {
        let occupied = occupied_ids.contains(&id);
        assert_eq!(allocator.is_free(id), !occupied, "{id}");
    }
}
