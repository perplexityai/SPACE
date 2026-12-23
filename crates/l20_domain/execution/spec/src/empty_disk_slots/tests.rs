use super::*;

// The maximum is named in one place. These tests read it from there, so a
// new maximum is one edit.
const MAX: u8 = EmptyDiskSlots::MAX;
const OVER: u8 = MAX + 1;

fn refusal(count: u32) -> String {
    format!("{count} empty disk slots exceed the maximum of {MAX}")
}

#[test]
fn default_count_is_zero_and_has_no_slots() {
    let none = EmptyDiskSlots::default();
    assert_eq!(none, EmptyDiskSlots::new(0).unwrap());
    assert_eq!(none.count(), 0);
    assert!(none.is_zero());
    assert_eq!(none.slots().count(), 0);
    assert_eq!(none.slot(0), None);
    assert!(!EmptyDiskSlots::new(1).unwrap().is_zero());
}

#[test]
fn count_accepts_zero_to_the_maximum_and_refuses_more() {
    for count in 0..=MAX {
        let slots = EmptyDiskSlots::new(count).unwrap();
        assert_eq!(slots.count(), count);
        assert_eq!(slots.slots().count(), usize::from(count));
        assert_eq!(EmptyDiskSlots::try_from(count), Ok(slots));
        assert_eq!(EmptyDiskSlots::try_from(u32::from(count)), Ok(slots));
        assert_eq!(u8::from(slots), count);
        assert_eq!(u32::from(slots), u32::from(count));
    }
    for count in [OVER, u8::MAX] {
        let error = EmptyDiskSlots::new(count).unwrap_err();
        assert_eq!(error.to_string(), refusal(count.into()));
        assert_eq!(EmptyDiskSlots::try_from(count), Err(error));
    }
}

#[test]
fn a_wide_count_is_refused_with_its_own_number_and_never_wraps() {
    // 256 and 256 + MAX are 0 and the maximum after a cast to u8.
    for count in [u32::from(OVER), 255, 256, 256 + u32::from(MAX), u32::MAX] {
        assert_eq!(
            EmptyDiskSlots::try_from(count).unwrap_err().to_string(),
            refusal(count)
        );
    }
}

#[test]
fn slots_come_in_drive_order_with_fixed_names() {
    let names: Vec<_> = EmptyDiskSlots::new(MAX)
        .unwrap()
        .slots()
        .map(|slot| {
            (
                slot.index(),
                slot.drive_id(),
                slot.file_name(),
                slot.jailed_path(),
            )
        })
        .collect();
    let expected: Vec<_> = (0..MAX)
        .map(|index| {
            (
                index,
                format!("slot_{index}"),
                format!("slot_{index}.img"),
                format!("/slot_{index}.img"),
            )
        })
        .collect();
    assert_eq!(names, expected);
    assert_eq!(
        names[0],
        (
            0,
            "slot_0".to_owned(),
            "slot_0.img".to_owned(),
            "/slot_0.img".to_owned()
        )
    );
    // A placeholder is a whole number of 512-byte sectors.
    assert_eq!(EmptyDiskSlot::BYTES, 1 << 20);
    assert_eq!(EmptyDiskSlot::BYTES % 512, 0);
}

#[test]
fn a_slot_is_the_same_drive_whatever_the_count() {
    let one = EmptyDiskSlots::new(1).unwrap();
    let most = EmptyDiskSlots::new(MAX).unwrap();
    assert_eq!(one.slots().next(), most.slots().next());
    assert_eq!(one.slot(0), most.slot(0));
    assert_eq!(one.slot(0).unwrap().drive_id(), "slot_0");
}

#[test]
fn slot_lookup_stops_at_the_count() {
    for count in 0..=MAX {
        let slots = EmptyDiskSlots::new(count).unwrap();
        for index in 0..count {
            assert_eq!(slots.slot(index).unwrap().index(), index);
            assert_eq!(slots.slot(index), slots.slots().nth(index.into()));
        }
        assert_eq!(slots.slot(count), None, "{count} slots");
        assert_eq!(slots.slot(u8::MAX), None, "{count} slots");
    }
}

#[cfg(feature = "serde")]
#[test]
fn count_is_a_plain_json_integer() {
    for count in [0, 1, MAX] {
        let slots = EmptyDiskSlots::new(count).unwrap();
        assert_eq!(serde_json::to_string(&slots).unwrap(), count.to_string());
        assert_eq!(
            serde_json::from_str::<EmptyDiskSlots>(&count.to_string()).unwrap(),
            slots
        );
    }
}

#[cfg(feature = "serde")]
#[test]
fn json_refuses_a_count_out_of_range_or_not_an_integer() {
    assert!(
        serde_json::from_str::<EmptyDiskSlots>(&OVER.to_string())
            .unwrap_err()
            .to_string()
            .starts_with(&refusal(OVER.into()))
    );
    for invalid in [
        "255",
        "256",
        "4294967296",
        "18446744073709551616",
        "-1",
        "-0",
        "1.0",
        "1e0",
        "0.5",
        "\"1\"",
        "null",
        "true",
        "[1]",
        "{}",
    ] {
        assert!(
            serde_json::from_str::<EmptyDiskSlots>(invalid).is_err(),
            "{invalid} must be refused"
        );
    }
}
