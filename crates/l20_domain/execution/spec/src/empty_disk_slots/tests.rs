use super::*;

#[test]
fn empty_disk_slot_count_is_bounded() {
    assert_eq!(EmptyDiskSlots::MAX, 8);
    assert_eq!(EmptyDiskSlot::BYTES, 1024 * 1024);
    assert_eq!(EmptyDiskSlots::new(8).unwrap().slots().count(), 8);
    for count in [9, u8::MAX] {
        let error = EmptyDiskSlots::new(count).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("{count} empty disk slots exceed the maximum of 8")
        );
        assert_eq!(EmptyDiskSlots::try_from(count), Err(error));
    }
    // A wire count wider than u8 never wraps into range.
    for count in [9_u32, 256, 264, u32::MAX] {
        assert_eq!(
            EmptyDiskSlots::try_from(count).unwrap_err().to_string(),
            format!("{count} empty disk slots exceed the maximum of 8")
        );
    }
    assert_eq!(EmptyDiskSlots::try_from(8_u32).unwrap().count(), 8);
    let slot = EmptyDiskSlots::new(3).unwrap().slots().last().unwrap();
    assert_eq!(
        (slot.drive_id(), slot.file_name()),
        ("slot_2".into(), "slot_2.img".into())
    );
}

#[cfg(feature = "serde")]
#[test]
fn empty_disk_slots_round_trip_as_a_bounded_integer() {
    for count in [0, 1, 8] {
        let slots = EmptyDiskSlots::new(count).unwrap();
        let json = serde_json::to_value(slots).unwrap();
        assert_eq!(json, serde_json::json!(count));
        assert_eq!(
            serde_json::from_value::<EmptyDiskSlots>(json).unwrap(),
            slots
        );
    }
    for invalid in [
        serde_json::json!(9),
        serde_json::json!(-1),
        serde_json::json!(256),
    ] {
        serde_json::from_value::<EmptyDiskSlots>(invalid).unwrap_err();
    }
}
