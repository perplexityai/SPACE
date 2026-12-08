use super::*;

/// `/proc/<pid>/maps` prints the superblock device in hex.
#[test]
fn parses_maps_device_in_hex() {
    let line = "7f0000000000-7f0200000000 rw-p 00000000 00:38 257 /mnt/memory";
    assert_eq!(parse_maps_line(line), Some(((0, 0x38), "/mnt/memory")));
    let anonymous = "7ffd1000-7ffd2000 rw-p 00000000 00:00 0 ";
    assert_eq!(parse_maps_line(anonymous), Some(((0, 0), "")));
}
