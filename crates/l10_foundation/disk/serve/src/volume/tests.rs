use super::{VolumeSize, VolumeSizeError};

#[test]
fn a_size_of_zero_is_refused() {
    assert_eq!(VolumeSize::new(0), Err(VolumeSizeError::Zero));
}

#[test]
fn a_size_that_is_not_whole_sectors_is_refused() {
    for bytes in [1, 511, 513, u64::MAX] {
        assert_eq!(
            VolumeSize::new(bytes),
            Err(VolumeSizeError::NotSectors { bytes })
        );
    }
}

#[test]
fn a_size_of_whole_sectors_is_kept() {
    for bytes in [512, 1 << 30] {
        assert_eq!(VolumeSize::new(bytes).map(VolumeSize::bytes), Ok(bytes));
    }
}
