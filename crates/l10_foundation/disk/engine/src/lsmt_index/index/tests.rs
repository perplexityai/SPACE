//! Tests of the segment types and indexes: the upstream tests, carried, and
//! the tests added with the port.

use super::{IndexError, IndexFold, LogIndex, ReadOnlyIndex, Segment, SegmentMapping, Stored};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

mod carried_combo;
mod carried_compress;
mod carried_index_rw;
mod carried_segment;
mod port_compress;
mod port_cut;
mod port_index;
mod port_segment;
mod reference;

/// Indexes of random layers, oldest first.
fn random_layers(random: &mut StdRng) -> Vec<ReadOnlyIndex> {
    (0..random.random_range(1..40))
        .map(|_| {
            let mut at = 0;
            let mut mappings = Vec::new();
            loop {
                at += random.random_range(0..64);
                let length = random.random_range(1..64);
                if at + u64::from(length) > 1024 {
                    break;
                }
                let zeroed = random.random_range(0..8) == 0;
                let place = random.random_range(8..1 << 20);
                mappings.push(SegmentMapping::new(at, length, place, zeroed, 0));
                at += u64::from(length);
            }
            ReadOnlyIndex::new(mappings).unwrap()
        })
        .collect()
}

#[test]
fn a_fold_gives_what_a_merge_of_all_indexes_gives() {
    let mut random = StdRng::seed_from_u64(1);
    for _ in 0..500 {
        let layers = random_layers(&mut random);
        let mut fold = IndexFold::new(layers.len()).unwrap();
        for layer in &layers {
            fold.push(layer).unwrap();
        }
        let newest_first: Vec<&ReadOnlyIndex> = layers.iter().rev().collect();
        let merged = ReadOnlyIndex::merge(&newest_first).unwrap();
        assert_eq!(fold.finish().unwrap().mappings(), merged.mappings());
    }
}

/// The records answer as the list of mappings that the index held before them: the
/// mappings and the lookups, with and without a cut at a size.
#[test]
fn records_answer_as_the_list_of_mappings_does() {
    let mut random = StdRng::seed_from_u64(3);
    for _ in 0..200 {
        let layers = random_layers(&mut random);
        let newest_first: Vec<&ReadOnlyIndex> = layers.iter().rev().collect();
        let list = ReadOnlyIndex::merge(&newest_first).unwrap().mappings();
        let held = |stored| ReadOnlyIndex { stored, size: None };
        let records = held(Stored::of(list.clone()));
        assert!(matches!(records.stored, Stored::Records(_)));
        let plain = held(Stored::Mappings(list));
        let size = random.random_range(1..1100);
        let cut = (
            records.clone().with_size(size),
            plain.clone().with_size(size),
        );
        for (records, plain) in [(records, plain), cut] {
            assert_eq!(records.mappings(), plain.mappings());
            for _ in 0..100 {
                let at = random.random_range(0..1100);
                let query = Segment::new(at, random.random_range(0..200));
                let (mut found, mut expected) = (Vec::new(), Vec::new());
                records.lookup(query, &mut found);
                plain.lookup(query, &mut expected);
                assert_eq!(found, expected, "{query:?}");
            }
        }
    }
}

/// Indexes with very different lengths, so that the fold holds several lists at
/// once: holes, zeroed mappings and mappings that cut older ones in part.
fn uneven_layers(random: &mut StdRng) -> Vec<ReadOnlyIndex> {
    let layers = random.random_range(1..=256);
    (0..layers)
        .map(|_| {
            let gap = [2, 64, 1024, 8192][random.random_range(0..4)];
            let longest = [2, 16, 128][random.random_range(0..3)];
            let mut at = 0;
            let mut mappings = Vec::new();
            loop {
                at += random.random_range(0..gap);
                let length = random.random_range(1..longest);
                if at + u64::from(length) > 4096 {
                    break;
                }
                let zeroed = random.random_range(0..8) == 0;
                let place = random.random_range(8..1 << 20);
                mappings.push(SegmentMapping::new(at, length, place, zeroed, 0));
                at += u64::from(length);
            }
            ReadOnlyIndex::new(mappings).unwrap()
        })
        .collect()
}

/// The count that a caller with a top asks for is the one of the map so far, as
/// though every layer had gone straight into one list.
#[test]
fn a_fold_counts_and_merges_uneven_layers_as_merge_does() {
    let mut random = StdRng::seed_from_u64(2);
    for _ in 0..12 {
        let layers = uneven_layers(&mut random);
        let mut counted = IndexFold::new(layers.len()).unwrap();
        let mut fold = IndexFold::new(layers.len()).unwrap();
        for (done, layer) in layers.iter().enumerate() {
            counted.push(layer).unwrap();
            fold.push(layer).unwrap();
            if random.random_range(0..48) == 0 {
                let below: Vec<&ReadOnlyIndex> = layers.iter().take(done + 1).rev().collect();
                let mappings = ReadOnlyIndex::merge(&below).unwrap().mappings().len();
                let top = mappings as u64;
                assert_eq!(counted.mappings_above(0, top).unwrap(), None);
                assert_eq!(counted.mappings_above(3, top).unwrap(), Some(mappings + 3));
            }
        }
        // `merge` tags from the newest: the same tags as the fold gives.
        let newest_first: Vec<&ReadOnlyIndex> = layers.iter().rev().collect();
        let merged = ReadOnlyIndex::merge(&newest_first).unwrap();
        assert_eq!(fold.finish().unwrap().mappings(), merged.mappings());
        assert_eq!(counted.finish().unwrap().mappings(), merged.mappings());
    }
}

/// A small layer must not cost a pass over a long list under it.
#[test]
fn a_fold_leaves_a_long_list_alone_for_small_layers() {
    let mapping = |block: u64| SegmentMapping::new(block * 2, 1, 8 + block, false, 0);
    let base = ReadOnlyIndex::new((0..100_000).map(mapping).collect()).unwrap();
    let mut fold = IndexFold::new(256).unwrap();
    fold.push(&base).unwrap();
    for layer in 0..255 {
        let small = (0..16).map(|n| mapping(n * 1000 + layer)).collect();
        fold.push(&ReadOnlyIndex::new(small).unwrap()).unwrap();
        assert_eq!(fold.runs.first().map(Stored::len), Some(100_000));
        assert!(fold.runs.len() <= 16);
    }
    // Layer 0 wrote over block 0: the long list still has its own mapping, with its tag.
    let kept = fold.runs.first().and_then(|run| run.iter().next());
    assert_eq!(kept, Some(SegmentMapping::new(0, 1, 8, false, 255)));
}

/// One old mapping that many newer ones cut: the list that is being made gets
/// ahead of the list that it is made from, and the mappings have to move up.
#[test]
fn a_fold_splits_one_mapping_many_times() {
    let long = SegmentMapping::new(0, 1000, 5000, false, 0);
    let after = SegmentMapping::new(1000, 8, 9000, false, 0);
    let cuts = (0..100).map(|n| SegmentMapping::new(n * 10 + 3, 2, 100 + n, false, 0));
    let lower = ReadOnlyIndex::new(vec![long, after]).unwrap();
    let upper = ReadOnlyIndex::new(cuts.collect()).unwrap();
    let mut fold = IndexFold::new(2).unwrap();
    fold.push(&lower).unwrap();
    fold.push(&upper).unwrap();
    let merged = ReadOnlyIndex::merge(&[&upper, &lower]).unwrap();
    assert_eq!(merged.mappings().len(), 202);
    assert_eq!(fold.finish().unwrap().mappings(), merged.mappings());
    assert_eq!(
        upper.stack_onto(&lower).unwrap().mappings(),
        merged.mappings()
    );
}

#[test]
fn a_fold_takes_no_more_indexes_than_it_was_made_for() {
    assert!(matches!(
        IndexFold::new(257),
        Err(IndexError::TooManyLayers { count: 257 })
    ));
    let empty = ReadOnlyIndex::new(Vec::new()).unwrap();
    let mut fold = IndexFold::new(1).unwrap();
    fold.push(&empty).unwrap();
    assert!(fold.push(&empty).is_err());
}
