use super::*;

#[test]
fn mount_device_numbers_reads_the_mountinfo_majmin() {
    let info = "\
        801 25 253:5 / /srv/cache/volumes/01a0a702/vol rw - btrfs /dev/dm-5 rw\n\
        802 25 259:1 / /srv/cache rw - btrfs /dev/nvme0n1p1 rw\n";
    assert_eq!(
        mount_device_numbers(info, "/srv/cache/volumes/01a0a702/vol"),
        Some((253, 5))
    );
    assert_eq!(mount_device_numbers(info, "/srv/cache/volumes/other"), None);
    assert!(mountpoint_is_present(
        info,
        Path::new("/srv/cache/volumes/01a0a702/vol")
    ));
    assert!(!mountpoint_is_present(
        info,
        Path::new("/srv/cache/volumes/other")
    ));
}

#[test]
fn mount_identity_judges_the_visible_topmost_mount() {
    let info = "\
        801 25 253:5 / /srv/cache/volumes/01a0a702/vol rw - btrfs /dev/dm-5 rw\n\
        802 25 259:1 / /srv/cache/volumes/01a0a702/vol rw - ext4 /dev/nvme0n1p1 rw\n";
    assert_eq!(
        mount_device_numbers(info, "/srv/cache/volumes/01a0a702/vol"),
        Some((259, 1)),
        "the last mountinfo entry is the visible stacked mount"
    );
}

/// The read-only check reads the superblock options, which a plain
/// `remount,ro` changes, and judges the visible (last) mount at the point.
#[test]
fn superblock_read_only_reads_the_superblock_options_of_the_visible_mount() {
    let point = "/srv/cache/volumes/a/vol";
    let line = |mount_options: &str, super_options: &str| {
        format!("900 880 0:56 / {point} {mount_options} - btrfs /dev/mapper/x {super_options}\n")
    };
    let read_only = line("rw,relatime", "ro,ssd,space_cache=v2,subvolid=5,subvol=/");
    let writable = line("ro,relatime", "rw,ssd,space_cache=v2,subvolid=5,subvol=/");
    assert!(superblock_read_only(&read_only, point));
    assert!(
        !superblock_read_only(&writable, point),
        "a read-only bind over a writable superblock is not sealed"
    );
    assert!(!superblock_read_only(
        &format!("{read_only}{writable}"),
        point
    ));
    assert!(superblock_read_only(
        &format!("{writable}{read_only}"),
        point
    ));
    assert!(!superblock_read_only(&read_only, "/elsewhere"));
    // An option that merely starts with "ro" is not the read-only flag.
    assert!(!superblock_read_only(
        &line("rw", "rw,rootcontext=x"),
        point
    ));
}
