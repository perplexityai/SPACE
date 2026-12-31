//! The fixed cases of a merge, and what the plan refuses.

use super::model::{
    DATA_START, Merged, SECTOR_BYTES, SealForm, Sector, Volume, check_plan, merge_and_check,
};
use crate::lsmt_file::merge::{CopyPiece, MergePlan, MergePlanError, plan_merge};
use crate::lsmt_index::format::NO_PHYSICAL_OFFSET;
use crate::lsmt_index::index::{IndexError, ReadOnlyIndex, Segment, SegmentMapping};

/// The sectors of the device of most cases.
const DEVICE: u32 = 4096;

fn data(offset: u64, length: u32, moffset: u64) -> SegmentMapping {
    SegmentMapping::new(offset, length, moffset, false, 0)
}

fn zero(offset: u64, length: u32) -> SegmentMapping {
    SegmentMapping::new(offset, length, NO_PHYSICAL_OFFSET, true, 0)
}

fn piece(layer: usize, source: u64, target: u64, length: u32) -> CopyPiece {
    CopyPiece {
        layer,
        source,
        target,
        length,
    }
}

fn index(mappings: Vec<SegmentMapping>) -> ReadOnlyIndex {
    ReadOnlyIndex::new(mappings).unwrap()
}

/// Merges a run of a volume that has no fork, with every check of the model.
fn merge(volume: &mut Volume, start: usize, count: usize) -> Merged {
    merge_and_check(std::slice::from_mut(volume), 0, start, count)
}

/// The run discards a range over data of the layer under it. The new layer keeps the zero
/// mappings, and the range reads as zeros and not as the older data.
#[test]
fn a_zero_mapping_of_the_run_hides_the_older_data_under_the_run() {
    let mut volume = Volume::new(DEVICE);
    volume.write(0, 100);
    volume.seal(SealForm::AsDumped);
    volume.discard(20, 40);
    volume.seal(SealForm::AsDumped);
    volume.write(30, 10);
    volume.seal(SealForm::AsDumped);
    volume.write(200, 10);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 1, 2);

    assert_eq!(
        merged.plan.mappings,
        [zero(20, 10), data(30, 10, DATA_START), zero(40, 20)]
    );
    assert_eq!(merged.plan.copies, [piece(1, DATA_START, DATA_START, 10)]);
    assert_eq!(merged.hidden, 30);
    let read = volume.read();
    let sectors = read.chunks(SECTOR_BYTES);
    for (sector, bytes) in sectors.enumerate().take(100) {
        let hidden = (20..30).contains(&sector) || (40..60).contains(&sector);
        assert_eq!(
            bytes.iter().all(|byte| *byte == 0),
            hidden,
            "sector {sector}"
        );
    }
}

/// A run at the bottom of the list has no layer under it. The new layer still keeps the zero
/// mappings of the run: one over data of the run and one over nothing.
#[test]
fn a_run_at_the_bottom_of_the_list_keeps_its_zero_mappings() {
    let mut volume = Volume::new(DEVICE);
    volume.write(0, 50);
    volume.seal(SealForm::AsDumped);
    volume.discard(10, 10);
    volume.discard(60, 5);
    volume.seal(SealForm::AsDumped);
    volume.write(100, 1);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 0, 2);

    assert!(merged.at_bottom);
    assert_eq!(merged.hidden, 0);
    assert_eq!(
        merged.plan.mappings,
        [
            data(0, 10, DATA_START),
            zero(10, 10),
            data(20, 30, DATA_START + 10),
            zero(60, 5)
        ]
    );
    assert_eq!(
        merged.plan.copies,
        [
            piece(0, DATA_START, DATA_START, 10),
            piece(0, DATA_START + 20, DATA_START + 10, 30)
        ]
    );
    assert_eq!(volume.oracle()[15], Sector::Zero);
    assert_eq!(volume.oracle()[62], Sector::Zero);
}

/// A written range of 40,000 sectors is longer than one record holds. The layers hold it in
/// mappings of at most `Segment::MAX_LENGTH` sectors, and so does the new layer: the compress
/// step does not join two mappings past that length.
#[test]
fn a_range_longer_than_a_record_holds_stays_several_mappings() {
    let mut volume = Volume::new(40_100);
    volume.write(0, 20_000);
    volume.seal(SealForm::Compressed);
    volume.write(20_000, 20_000);
    volume.seal(SealForm::Compressed);
    volume.write(40_000, 100);
    volume.seal(SealForm::Compressed);

    let merged = merge(&mut volume, 0, 2);

    let max = Segment::MAX_LENGTH;
    let rest = 20_000 - max;
    assert_eq!(
        merged.plan.mappings,
        [
            data(0, max, DATA_START),
            data(u64::from(max), rest, DATA_START + u64::from(max)),
            data(20_000, max, DATA_START + 20_000),
            data(
                20_000 + u64::from(max),
                rest,
                DATA_START + 20_000 + u64::from(max)
            ),
        ]
    );
    assert_eq!(merged.plan.data_end, DATA_START + 40_000);
}

/// An index in memory can hold a mapping that is longer than a record holds. The plan puts
/// it into the new index in parts, the data mapping and the zero mapping alike, and the copy
/// list keeps the data as one piece.
#[test]
fn a_mapping_longer_than_a_record_holds_is_split() {
    let mut volume = Volume::new(73_100);
    volume.write(0, 33_000);
    volume.seal(SealForm::JoinedPastRecord);
    volume.discard(40_000, 33_000);
    volume.seal(SealForm::JoinedPastRecord);
    volume.write(73_000, 100);
    volume.seal(SealForm::AsDumped);
    assert_eq!(
        volume.layer(0).index.mappings(),
        [data(0, 33_000, DATA_START)]
    );
    assert_eq!(volume.layer(1).index.mappings(), [zero(40_000, 33_000)]);

    let merged = merge(&mut volume, 0, 2);

    let max = Segment::MAX_LENGTH;
    let long = u64::from(max);
    let rest = 33_000 - 2 * max;
    assert_eq!(
        merged.plan.mappings,
        [
            data(0, max, DATA_START),
            data(long, max, DATA_START + long),
            data(2 * long, rest, DATA_START + 2 * long),
            zero(40_000, max),
            zero(40_000 + long, max),
            zero(40_000 + 2 * long, rest),
        ]
    );
    assert_eq!(
        merged.plan.copies,
        [piece(0, DATA_START, DATA_START, 33_000)]
    );
}

/// A run of two layers that write the same range: the write of the newer layer wins, and the
/// copy list names that layer by its place in the run, the oldest layer being 0.
#[test]
fn of_two_layers_that_write_the_same_range_the_newer_one_wins() {
    let mut volume = Volume::new(DEVICE);
    volume.write(500, 3);
    volume.write(10, 10);
    volume.seal(SealForm::AsDumped);
    volume.write(10, 10);
    volume.seal(SealForm::AsDumped);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 0, 2);

    assert_eq!(merged.run, 2);
    assert_eq!(
        merged.plan.copies,
        [
            piece(1, DATA_START, DATA_START, 10),
            piece(0, DATA_START, DATA_START + 10, 3)
        ]
    );
    // The older layer wrote the numbers 1 to 13, and the newer one 14 to 23 over 4 to 13.
    assert_eq!(
        volume.oracle()[10..20],
        (14..24).map(Sector::Data).collect::<Vec<_>>()
    );
    assert_eq!(volume.layers(), 2);
}

/// A run of 254 layers under one newest layer, a list of 255. Each layer writes over the end
/// of the write of the layer before it, and some discard a part of it.
#[test]
fn a_run_of_254_layers_becomes_one_layer() {
    let mut volume = Volume::new(DEVICE);
    for layer in 0..254 {
        volume.write(layer * 8, 12);
        if layer % 5 == 4 {
            volume.discard(layer * 8 - 6, 4);
        }
        let form = if layer % 2 == 0 {
            SealForm::AsDumped
        } else {
            SealForm::Compressed
        };
        volume.seal(form);
    }
    volume.write(1000, 50);
    volume.seal(SealForm::AsDumped);
    assert_eq!(volume.layers(), 255);

    let merged = merge(&mut volume, 0, 254);

    assert_eq!(volume.layers(), 2);
    assert_eq!(merged.run, 254);
    // Each layer of the run keeps a part of its write, so each has a place in the copy list:
    // the oldest is 0 and the newest of the run is 253.
    let mut layers: Vec<usize> = merged.plan.copies.iter().map(|piece| piece.layer).collect();
    layers.dedup();
    assert_eq!(layers, (0..254).collect::<Vec<usize>>());
    let last = merged.plan.data_end - 12;
    assert_eq!(
        merged.plan.copies.first(),
        Some(&piece(0, DATA_START, DATA_START, 8))
    );
    assert_eq!(
        merged.plan.copies.last(),
        Some(&piece(253, DATA_START, last, 12))
    );
}

/// Two neighbors that come from two layers become one mapping of the new index, the data
/// mappings and the zero mappings alike. Each data mapping stays its own piece of the copy
/// list, because the pieces come from two files.
#[test]
fn neighbors_from_two_layers_become_one_mapping() {
    let mut volume = Volume::new(DEVICE);
    volume.write(0, 10);
    volume.discard(30, 5);
    volume.seal(SealForm::AsDumped);
    volume.write(10, 10);
    volume.discard(35, 5);
    volume.seal(SealForm::AsDumped);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 0, 2);

    assert_eq!(
        merged.plan.mappings,
        [data(0, 20, DATA_START), zero(30, 10)]
    );
    assert_eq!(
        merged.plan.copies,
        [
            piece(0, DATA_START, DATA_START, 10),
            piece(1, DATA_START, DATA_START + 10, 10)
        ]
    );
}

/// A layer without a mapping in the middle of the run changes nothing, and the places of the
/// layers after it in the copy list still count it.
#[test]
fn an_empty_layer_in_the_run_is_counted_and_adds_nothing() {
    let mut volume = Volume::new(DEVICE);
    volume.write(0, 10);
    volume.seal(SealForm::AsDumped);
    volume.seal(SealForm::AsDumped);
    volume.write(5, 10);
    volume.seal(SealForm::AsDumped);
    volume.write(300, 1);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 0, 3);

    assert_eq!(merged.empty_layers, 1);
    assert_eq!(merged.plan.mappings, [data(0, 15, DATA_START)]);
    assert_eq!(
        merged.plan.copies,
        [
            piece(0, DATA_START, DATA_START, 5),
            piece(2, DATA_START, DATA_START + 5, 10)
        ]
    );
}

/// A run of layers without a mapping gives a layer without a mapping and without data. The
/// plan does not refuse it.
#[test]
fn a_run_of_empty_layers_gives_an_empty_layer() {
    let mut volume = Volume::new(DEVICE);
    volume.seal(SealForm::AsDumped);
    volume.seal(SealForm::AsDumped);
    volume.write(0, 10);
    volume.seal(SealForm::AsDumped);

    let merged = merge(&mut volume, 0, 2);

    let empty = MergePlan {
        mappings: Vec::new(),
        copies: Vec::new(),
        data_end: DATA_START,
    };
    assert_eq!(merged.plan, empty);
    assert_eq!(volume.layers(), 2);
    // The file is the header block alone.
    assert_eq!(volume.layer(0).file.len(), 8 * SECTOR_BYTES);
}

/// A child has a copy of the list of its parent and then a layer of its own. A merge in the
/// parent leaves the list and the read of the child as they were, and a merge of another run
/// in the child leaves the parent. `merge_and_check` reads both volumes each time.
#[test]
fn a_merge_in_one_volume_leaves_a_fork_as_it_was() {
    let mut parent = Volume::new(DEVICE);
    parent.write(0, 64);
    parent.seal(SealForm::AsDumped);
    parent.discard(16, 16);
    parent.write(100, 4);
    parent.seal(SealForm::AsDumped);
    parent.write(24, 4);
    parent.seal(SealForm::AsDumped);
    parent.write(200, 8);
    parent.seal(SealForm::AsDumped);
    let mut child = parent.fork();
    child.write(8, 16);
    child.seal(SealForm::AsDumped);
    let mut volumes = [parent, child];
    assert_ne!(volumes[0].read(), volumes[1].read());

    merge_and_check(&mut volumes, 0, 0, 3);
    assert_eq!(volumes[0].layers(), 2);
    assert_eq!(volumes[1].layers(), 5);

    merge_and_check(&mut volumes, 1, 1, 3);
    assert_eq!(volumes[0].layers(), 2);
    assert_eq!(volumes[1].layers(), 3);
}

/// The data of the new layer starts at the sector that the caller gives, and the offsets in
/// the source files do not move with it.
#[test]
fn the_data_starts_at_the_sector_that_the_caller_gives() {
    let older = index(vec![data(0, 10, 8), zero(50, 5)]);
    let newer = index(vec![data(20, 10, 40)]);

    let plan = plan_merge(&[&older, &newer], 1000).unwrap();

    check_plan(&plan, 1000);
    assert_eq!(
        plan.mappings,
        [data(0, 10, 1000), data(20, 10, 1010), zero(50, 5)]
    );
    assert_eq!(plan.copies, [piece(0, 8, 1000, 10), piece(1, 40, 1010, 10)]);
    assert_eq!(plan.data_end, 1020);
}

#[test]
fn a_run_of_fewer_than_two_layers_is_refused() {
    let one = index(vec![data(0, 10, 8)]);

    assert_eq!(
        plan_merge(&[], DATA_START),
        Err(MergePlanError::TooFewLayers { count: 0 })
    );
    assert_eq!(
        plan_merge(&[&one], DATA_START),
        Err(MergePlanError::TooFewLayers { count: 1 })
    );
}

/// The crate's merge names a layer in the 8 bits of a tag. The plan takes 256 layers, names
/// each by its place, the oldest being 0, and refuses 257 with the error of that merge.
#[test]
fn a_run_of_256_layers_is_taken_and_one_of_257_is_refused() {
    let layers: Vec<ReadOnlyIndex> = (0..257).map(|i| index(vec![data(i * 8, 8, 8)])).collect();
    let run: Vec<&ReadOnlyIndex> = layers.iter().collect();

    let plan = plan_merge(&run[..256], DATA_START).unwrap();

    check_plan(&plan, DATA_START);
    assert_eq!(plan.mappings, [data(0, 2048, DATA_START)]);
    let places: Vec<usize> = plan.copies.iter().map(|piece| piece.layer).collect();
    assert_eq!(places, (0..256).collect::<Vec<usize>>());
    assert_eq!(
        plan_merge(&run, DATA_START),
        Err(MergePlanError::Index(IndexError::TooManyLayers {
            count: 257
        }))
    );
}

/// A newer mapping of one sector at the last offset of a record cuts an older mapping of two
/// sectors there, and the part that is left starts past that offset. When the part is data
/// next to data, the new index holds both as one mapping, which fits a record. When the part
/// is a zero mapping it stays alone, no record holds its offset, and the plan refuses the run.
#[test]
fn a_part_past_the_last_offset_of_a_record_is_refused_when_it_stays_alone() {
    let last = (1 << 50) - 1;
    let newer = index(vec![data(last, 1, 8)]);

    let older = index(vec![data(last, 2, 8)]);
    let plan = plan_merge(&[&older, &newer], DATA_START).unwrap();
    check_plan(&plan, DATA_START);
    assert_eq!(plan.mappings, [data(last, 2, DATA_START)]);
    assert_eq!(
        plan.copies,
        [piece(1, 8, DATA_START, 1), piece(0, 9, DATA_START + 1, 1)]
    );

    let older = index(vec![zero(last, 2)]);
    let refused = IndexError::RecordFieldOverflow {
        offset: 1 << 50,
        length: 1,
        moffset: NO_PHYSICAL_OFFSET,
    };
    assert_eq!(
        plan_merge(&[&older, &newer], DATA_START),
        Err(MergePlanError::Index(refused))
    );
}

/// The data of the new layer must end at or below the marker of a mapping without data. A
/// start that takes it past the marker is refused, also one that a plain sum would take past
/// `u64::MAX`.
#[test]
fn data_that_ends_past_the_marker_is_refused() {
    let older = index(vec![data(0, 10, 8)]);
    let newer = index(vec![data(100, 10, 8)]);
    let run = [&older, &newer];
    let past = |moffset| {
        Err(MergePlanError::Index(IndexError::PhysicalRangePastMarker {
            moffset,
            length: 10,
        }))
    };

    let fits = plan_merge(&run, NO_PHYSICAL_OFFSET - 20).unwrap();
    check_plan(&fits, NO_PHYSICAL_OFFSET - 20);
    assert_eq!(fits.data_end, NO_PHYSICAL_OFFSET);

    assert_eq!(
        plan_merge(&run, NO_PHYSICAL_OFFSET - 19),
        past(NO_PHYSICAL_OFFSET - 9)
    );
    assert_eq!(
        plan_merge(&run, NO_PHYSICAL_OFFSET),
        past(NO_PHYSICAL_OFFSET)
    );
    assert_eq!(plan_merge(&run, u64::MAX), past(u64::MAX));
}
