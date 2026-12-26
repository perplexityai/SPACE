use std::io::Cursor;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::sync::{Mutex, PoisonError};

use pplx_space_spaced_guest_protocol::proto::volumes::UnmountVolumeRequest;
use pplx_space_spaced_guest_protocol::validate_unmount_volume;
use tempfile::TempDir;

use super::*;
use crate::{NoAnswer, SlotAnswer, SlotContent, SlotHost, SlotState, Volumes};

const UUID: &str = "0191d8c2-7b5a-7c11-9d3e-5a4b3c2d1e0f";
/// A user and a group that no test runs as.
const OTHER_OWNER: (u32, u32) = (4_242, 4_343);

/// A directory with no symbolic link in its own path.
fn real_tempdir() -> (TempDir, PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let path = fs::canonicalize(directory.path()).unwrap();
    (directory, path)
}

fn system(base: &Path) -> LinuxSystem {
    LinuxSystem {
        root: base.to_owned(),
        sys: base.join("sys"),
        dev: base.join("dev"),
        mount_table: base.join("mountinfo"),
    }
}

/// Adds a block device to a `/sys` made of plain files: its directory under
/// the bus device and its link in `/sys/block`.
fn sys_disk(base: &Path, devices: &str, name: &str, number: &str) {
    let device = base.join("sys/devices").join(devices).join(name);
    fs::create_dir_all(&device).unwrap();
    fs::write(device.join("dev"), format!("{number}\n")).unwrap();
    fs::create_dir_all(base.join("sys/block")).unwrap();
    symlink(device, base.join("sys/block").join(name)).unwrap();
}

fn superblock_image(magic: [u8; 2]) -> Vec<u8> {
    let mut image = vec![0_u8; 4096];
    image[1024 + 0x38..1024 + 0x3a].copy_from_slice(&magic);
    image[1024 + 0x68..1024 + 0x78].copy_from_slice(UUID.parse::<Uuid>().unwrap().as_bytes());
    image
}

#[test]
fn the_guest_reads_its_own_kernel() {
    let system = LinuxSystem::default();
    assert_eq!(system.root, Path::new("/"));
    assert_eq!(system.sys, Path::new("/sys"));
    assert_eq!(system.dev, Path::new("/dev"));
    assert_eq!(system.mount_table, Path::new("/proc/self/mountinfo"));
}

#[test]
fn virtio_disks_are_read_from_sys_with_their_bus_device() {
    let (_directory, base) = real_tempdir();
    sys_disk(
        &base,
        "platform/virtio-mmio.0/virtio0/block",
        "vda",
        "254:0",
    );
    sys_disk(
        &base,
        "platform/virtio-mmio.2/virtio2/block",
        "vdb",
        "254:16",
    );
    sys_disk(
        &base,
        "pci0000:00/0000:00:04.0/virtio3/block",
        "vdc",
        "254:32",
    );
    // Block devices that are not virtio disks.
    sys_disk(&base, "virtual/block", "loop0", "7:0");
    sys_disk(
        &base,
        "platform/virtio-mmio.3/virtio/block",
        "vdd",
        "254:48",
    );
    sys_disk(
        &base,
        "platform/virtio-mmio.4/virtio4/other",
        "vde",
        "254:64",
    );

    let mut disks = system(&base).virtio_disks().unwrap();
    disks.sort_by(|left, right| left.name.cmp(&right.name));

    let disk = |name: &str, minor, bus_device: &str| VirtioDisk {
        name: name.to_owned(),
        number: DeviceNumber { major: 254, minor },
        bus_device: bus_device.to_owned(),
    };
    assert_eq!(
        disks,
        [
            disk("vda", 0, "virtio-mmio.0"),
            disk("vdb", 16, "virtio-mmio.2"),
            disk("vdc", 32, "0000:00:04.0"),
        ]
    );
}

#[test]
fn a_virtio_disk_without_a_readable_number_is_an_error() {
    let (_directory, base) = real_tempdir();
    sys_disk(&base, "platform/virtio-mmio.0/virtio0/block", "vda", "254");

    let error = system(&base).virtio_disks().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn the_root_disk_is_the_disk_of_the_root_file_system() {
    let (_directory, base) = real_tempdir();
    let number = device_number(fs::metadata(&base).unwrap().dev()).unwrap();
    let link = base
        .join("sys/dev/block")
        .join(format!("{}:{}", number.major, number.minor));
    fs::create_dir_all(link.parent().unwrap()).unwrap();

    // The root file system on a whole disk.
    let disk = base.join("sys/devices/platform/virtio-mmio.0/virtio0/block/vda");
    fs::create_dir_all(&disk).unwrap();
    symlink(&disk, &link).unwrap();
    assert_eq!(system(&base).root_disk().unwrap(), number);

    // The root file system on a partition of a disk.
    let partition = disk.join("vda1");
    fs::create_dir_all(&partition).unwrap();
    fs::write(partition.join("partition"), "1\n").unwrap();
    fs::write(disk.join("dev"), "254:0\n").unwrap();
    fs::remove_file(&link).unwrap();
    symlink(&partition, &link).unwrap();
    assert_eq!(
        system(&base).root_disk().unwrap(),
        DeviceNumber {
            major: 254,
            minor: 0
        }
    );
}

#[test]
fn a_root_file_system_that_sys_does_not_know_is_an_error() {
    let (_directory, base) = real_tempdir();
    fs::create_dir_all(base.join("sys/dev/block")).unwrap();

    let error = system(&base).root_disk().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn the_uuid_is_read_from_an_ext_superblock_only() {
    let uuid = |image: Vec<u8>| ext_filesystem_uuid(&mut Cursor::new(image)).unwrap();

    assert_eq!(
        uuid(superblock_image([0x53, 0xef])),
        Some(UUID.parse().unwrap())
    );
    assert_eq!(uuid(superblock_image([0x53, 0xee])), None, "another magic");
    assert_eq!(uuid(vec![0_u8; 4096]), None, "a blank disk");
    assert_eq!(uuid(vec![0_u8; 1024 + 0x77]), None, "too short");
    assert_eq!(uuid(Vec::new()), None, "empty");
}

/// A device that fails each read with that error.
struct Unreadable(io::ErrorKind);

impl Read for Unreadable {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        Err(self.0.into())
    }
}

impl Seek for Unreadable {
    fn seek(&mut self, _position: SeekFrom) -> io::Result<u64> {
        Ok(0)
    }
}

/// A device too short for a superblock carries no file system; a device
/// that cannot be read is an error.
#[test]
fn a_device_that_cannot_be_read_is_an_error_and_not_a_blank_disk() {
    let short = ext_filesystem_uuid(&mut Cursor::new(vec![0_u8; 1500]));
    assert_eq!(short.unwrap(), None);

    let error = ext_filesystem_uuid(&mut Unreadable(io::ErrorKind::PermissionDenied)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

/// Each row changes one thing of a node that is the disk.
#[test]
fn a_node_is_the_disk_only_as_a_block_device_with_the_number_of_the_disk() {
    let disk = DeviceNumber {
        major: 254,
        minor: 16,
    };
    let number = |major, minor| nix::sys::stat::makedev(major, minor);

    assert!(node_is_disk(true, number(254, 16), disk).unwrap());
    assert!(
        !node_is_disk(false, number(254, 16), disk).unwrap(),
        "no block device"
    );
    assert!(
        !node_is_disk(true, number(254, 32), disk).unwrap(),
        "another minor"
    );
    assert!(
        !node_is_disk(true, number(253, 16), disk).unwrap(),
        "another major"
    );
    assert!(
        !node_is_disk(false, number(254, 32), disk).unwrap(),
        "neither"
    );
}

fn held(system: &LinuxSystem, path: &Path) -> OwnedFd {
    match system.find_folder(path).unwrap() {
        Found::Empty(folder) => folder,
        other => panic!("not an empty directory: {other:?}"),
    }
}

/// The inode of a held directory, and of the directory at a path.
fn inode_of(folder: &OwnedFd) -> u64 {
    fstat(folder).unwrap().st_ino
}

fn inode_at(path: &Path) -> u64 {
    fs::symlink_metadata(path).unwrap().ino()
}

fn mode_at(path: &Path) -> u32 {
    fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777
}

#[test]
fn a_device_node_that_is_not_the_disk_is_not_read_or_mounted() {
    let (_directory, base) = real_tempdir();
    fs::create_dir_all(base.join("dev")).unwrap();
    fs::write(base.join("dev/vdb"), superblock_image([0x53, 0xef])).unwrap();
    fs::create_dir(base.join("data")).unwrap();
    let disk = VirtioDisk {
        name: "vdb".to_owned(),
        number: DeviceNumber {
            major: 254,
            minor: 16,
        },
        bus_device: "virtio-mmio.1".to_owned(),
    };
    let system = system(&base);
    let folder = held(&system, &base.join("data"));

    let error = system.filesystem(&disk).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    let error = system.mount(&disk, &folder).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    let missing = VirtioDisk {
        name: "vdc".to_owned(),
        ..disk
    };
    let error = system.filesystem(&missing).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn the_mount_table_is_read_with_device_shown_directory_path_and_access() {
    let table = b"\
22 1 254:0 / / rw,relatime shared:1 - ext4 /dev/root rw
23 22 0:21 / /proc rw,nosuid,nodev,noexec,relatime shared:2 - proc proc rw
31 22 254:16 / /mnt/data rw,nosuid,nodev,relatime shared:9 - ext4 /dev/vdb rw
32 22 254:32 / /mnt/read ro,nosuid,nodev,relatime - ext4 /dev/vdc ro
33 22 254:48 / /mnt/remounted rw,relatime shared:3 master:4 - ext4 /dev/vdd ro,errors=remount-ro
34 22 254:64 /sub /mnt/with\\040space\\011tab\\134slash rw - ext4 /dev/vde rw
35 22 254:16 /models/v\\0401 /mnt/models rw,nosuid,nodev,relatime shared:9 - ext4 /dev/vdb rw
36 22 0:45 / /mnt/caf\xff\\040au\\040lait rw,relatime - tmpfs tmpfs rw
37 22 0:46 / /mnt/over rw,relatime - overlay overlay ro,lowerdir=/lo\xffwer
38 22 254:80 / /mnt/sealed rw,relatime - ext4 /dev/vdf ro
";
    let not_text = |path: &[u8]| PathBuf::from(OsString::from_vec(path.to_vec()));
    let entry = |id, path: &str, major, minor, root: &str, read_only| MountEntry {
        id,
        path: PathBuf::from(path),
        device: DeviceNumber { major, minor },
        root: PathBuf::from(root),
        read_only,
    };

    let (_directory, base) = real_tempdir();
    fs::write(base.join("mountinfo"), table).unwrap();

    assert_eq!(
        system(&base).mounts().map_err(|error| error.kind()),
        Ok(vec![
            entry(22, "/", 254, 0, "/", false),
            entry(23, "/proc", 0, 21, "/", false),
            entry(31, "/mnt/data", 254, 16, "/", false),
            entry(32, "/mnt/read", 254, 32, "/", true),
            entry(33, "/mnt/remounted", 254, 48, "/", true),
            entry(34, "/mnt/with space\ttab\\slash", 254, 64, "/sub", false),
            entry(35, "/mnt/models", 254, 16, "/models/v 1", false),
            MountEntry {
                path: not_text(b"/mnt/caf\xff au lait"),
                ..entry(36, "", 0, 45, "/", false)
            },
            entry(37, "/mnt/over", 0, 46, "/", true),
            entry(38, "/mnt/sealed", 254, 80, "/", true),
        ])
    );
}

#[test]
fn a_mount_table_row_of_unknown_form_fails_the_whole_read() {
    let good = "31 22 254:16 / /mnt/data rw - ext4 /dev/vdb rw";
    assert_eq!(parse_mount_table(good).unwrap().len(), 1);

    for bad in [
        "31 22 254:16 / /mnt/data rw ext4 /dev/vdb rw",
        "31 22 254 / /mnt/data rw - ext4 /dev/vdb rw",
        "31 22 254:16 / /mnt/data - ext4 /dev/vdb rw",
        "31 22 254:16 / /mnt/data rw - ext4 /dev/vdb",
        "31 22 254:16 / /mnt/da\\9ta rw - ext4 /dev/vdb rw",
        "31 22 254:16 / /mnt/data\\04 rw - ext4 /dev/vdb rw",
        "31 22 254:16 / /mnt/data\\777 rw - ext4 /dev/vdb rw",
        "31 22 254:16 /mod\\9els /mnt/data rw - ext4 /dev/vdb rw",
        "3x 22 254:16 / /mnt/data rw - ext4 /dev/vdb rw",
        "-31 22 254:16 / /mnt/data rw - ext4 /dev/vdb rw",
    ] {
        let table = format!("{good}\n{bad}\n");
        let error = parse_mount_table(&table).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{bad}");
    }
}

#[test]
fn the_guests_own_mount_table_is_read() {
    let mounts = LinuxSystem::new().mounts().unwrap();
    assert!(mounts.iter().any(|mount| mount.path == Path::new("/")));
}

/// The mount of a path is the row with the id the kernel gives, not the last
/// row with that path: here a later mount on `/mnt` hides the one at
/// `/mnt/data` and leaves its row in the table.
#[test]
fn the_mount_of_a_path_is_the_row_with_the_kernels_id_of_it() {
    let table = "\
22 1 254:0 / / rw,relatime shared:1 - ext4 /dev/root rw
31 22 254:16 / /mnt/data rw,nosuid,nodev,relatime shared:9 - ext4 /dev/vdb rw
40 22 0:44 / /mnt rw,relatime - tmpfs tmpfs rw
";
    let entry = |id, path: &str, major, minor| MountEntry {
        id,
        path: PathBuf::from(path),
        device: DeviceNumber { major, minor },
        root: PathBuf::from("/"),
        read_only: false,
    };

    assert_eq!(
        mount_with_id(table, 40).unwrap(),
        Some(entry(40, "/mnt", 0, 44))
    );
    assert_eq!(
        mount_with_id(table, 31).unwrap(),
        Some(entry(31, "/mnt/data", 254, 16))
    );
    assert_eq!(mount_with_id(table, 4).unwrap(), None);
    assert_eq!(mount_with_id(table, 3).unwrap(), None);

    let unreadable = "40 22 0:44 / /mnt - tmpfs tmpfs rw\n";
    let error = mount_with_id(unreadable, 40).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// The table is bytes for the mount of a path too: a row before it, of
/// another mount at a path that is not text, does not hide the row with the
/// kernel's id.
#[test]
fn the_mount_of_a_path_is_found_past_a_row_with_a_path_that_is_not_text() {
    let (_directory, base) = real_tempdir();
    let folder = held(&system(&base), &base);
    let id = mount_id(&fs::read_to_string(descriptor_info(&folder)).unwrap()).unwrap();
    let mut table = format!("{} 1 0:45 / /mnt/caf", id ^ 1).into_bytes();
    table.extend(b"\xff rw - tmpfs tmpfs rw\n");
    table.extend(format!("{id} 1 254:16 / /mnt/data rw - ext4 /dev/vdb rw\n").bytes());
    fs::write(base.join("mountinfo"), table).unwrap();

    assert_eq!(
        system(&base).mount_at(&base).map_err(|error| error.kind()),
        Ok(Some(MountEntry {
            id,
            path: PathBuf::from("/mnt/data"),
            device: DeviceNumber {
                major: 254,
                minor: 16
            },
            root: PathBuf::from("/"),
            read_only: false,
        }))
    );
}

#[test]
fn the_mount_id_of_an_open_file_is_read_from_its_own_row_only() {
    assert_eq!(
        mount_id("pos:\t0\nflags:\t012200000\nmnt_id:\t31\nino:\t2\n").ok(),
        Some(31)
    );
}

/// "No mount" would let a caller go on as if the path were on no mount.
#[test]
fn an_open_file_without_a_mount_id_is_an_error_and_not_no_mount() {
    for no_id in ["pos:\t31\nflags:\t012200000\nino:\t2\n", "mnt_id:\tnone\n"] {
        let error = mount_id(no_id).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{no_id:?}");
    }
}

/// With the guest's own kernel: a directory and a directory made in it are
/// in one mount, whose row is at the directory or above it. A path that is
/// no directory has no mount to answer.
#[test]
fn the_mount_of_a_directory_is_asked_of_the_kernel_without_following_a_link() {
    let (_directory, base) = real_tempdir();
    fs::create_dir(base.join("inner")).unwrap();
    fs::write(base.join("file"), b"").unwrap();
    symlink(base.join("inner"), base.join("link")).unwrap();
    let system = LinuxSystem::new();

    let mount = system.mount_at(&base).unwrap().expect("a mount holds it");

    assert!(base.starts_with(&mount.path), "{mount:?}");
    assert_eq!(system.mount_at(&base.join("inner")).unwrap(), Some(mount));
    for missing in ["absent", "file", "link"] {
        assert_eq!(system.mount_at(&base.join(missing)).unwrap(), None);
    }
}

fn kind(found: &Found<OwnedFd>) -> &'static str {
    match found {
        Found::Absent => "absent",
        Found::NotFolder => "not a directory",
        Found::Empty(_) => "empty",
        Found::Used => "used",
    }
}

#[test]
fn a_folder_is_found_without_following_a_link_and_held_when_it_is_empty() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    fs::create_dir(base.join("empty")).unwrap();
    fs::create_dir_all(base.join("used/inner")).unwrap();
    fs::write(base.join("file"), "x").unwrap();
    symlink(base.join("empty"), base.join("link")).unwrap();
    symlink(base.join("used"), base.join("used-link")).unwrap();

    for (path, expected) in [
        ("empty", "empty"),
        ("used", "used"),
        ("used/inner", "empty"),
        ("absent", "absent"),
        ("absent/deeper", "absent"),
        ("file", "not a directory"),
        ("file/below", "not a directory"),
        ("link", "not a directory"),
        ("used-link/inner", "not a directory"),
        ("used/../empty", "not a directory"),
    ] {
        let found = system.find_folder(&base.join(path)).unwrap();
        assert_eq!(kind(&found), expected, "{path}");
        if let Found::Empty(folder) = found {
            assert_eq!(inode_of(&folder), inode_at(&base.join(path)), "{path}");
        }
    }
    assert!(!base.join("absent").exists());

    let error = system.find_folder(Path::new("relative")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn a_folder_is_made_with_its_parents_and_never_through_a_link() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);

    let made = system.make_folder(&base.join("a/b/c")).unwrap();
    let Found::Empty(folder) = made else {
        panic!("not held: {made:?}");
    };
    assert_eq!(inode_of(&folder), inode_at(&base.join("a/b/c")));

    // A directory that is there is left as it is, and is not held when it
    // has entries.
    fs::write(base.join("a/b/c/kept"), "x").unwrap();
    let again = system.make_folder(&base.join("a/b/c")).unwrap();
    assert_eq!(kind(&again), "used");
    assert!(base.join("a/b/c/kept").exists());

    fs::create_dir(base.join("target")).unwrap();
    symlink(base.join("target"), base.join("link")).unwrap();
    let through_link = system.make_folder(&base.join("link/new")).unwrap();
    assert_eq!(kind(&through_link), "not a directory");
    assert!(!base.join("target/new").exists());

    fs::write(base.join("file"), "x").unwrap();
    let below_file = system.make_folder(&base.join("file/new")).unwrap();
    assert_eq!(kind(&below_file), "not a directory");
}

/// The guest removes no directory outside a volume, so the parents stay.
#[test]
fn a_folder_that_cannot_be_made_keeps_the_parents_that_were_made() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);

    system
        .make_folder(&base.join("new/deep").join("x".repeat(300)))
        .unwrap_err();

    assert!(base.join("new/deep").is_dir());
}

#[test]
fn the_folder_of_a_base_and_its_parent_are_made_for_the_agent_alone() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let parent = base.join("space-volumes");

    let folder = system.private_folder(&parent, "3").unwrap();

    assert_eq!(inode_of(&folder), inode_at(&parent.join("3")));
    assert_eq!(mode_at(&parent), 0o700);
    assert_eq!(mode_at(&parent.join("3")), 0o700);

    // Both are there now, and are used again.
    let again = system.private_folder(&parent, "3").unwrap();
    assert_eq!(inode_of(&again), inode_of(&folder));
}

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// A directory with the set-group-ID bit gives that bit to each directory
/// made in it.
#[test]
fn a_parent_that_hands_its_group_on_adds_no_bit_to_a_made_directory() {
    let (_directory, base) = real_tempdir();
    chmod(&base, 0o2755);
    let parent = base.join("space-volumes");

    system(&base).private_folder(&parent, "3").unwrap();

    assert_eq!(mode_at(&parent), 0o700);
    assert_eq!(mode_at(&parent.join("3")), 0o700);
}

/// The mode of a directory that was there is left as it is.
#[test]
fn a_directory_that_was_there_with_another_bit_is_refused_and_keeps_its_mode() {
    let (_directory, base) = real_tempdir();
    let parent = base.join("space-volumes");
    fs::create_dir(&parent).unwrap();
    chmod(&parent, 0o2700);

    system(&base).private_folder(&parent, "3").unwrap_err();

    assert_eq!(mode_at(&parent), 0o2700);
    assert!(!parent.join("3").exists());
}

/// Each row changes one thing of the two directories before the call. No
/// row leaves a directory behind that was not there.
#[test]
fn a_base_or_a_parent_that_is_not_the_agents_alone_is_refused() {
    type Arrange = fn(&Path);
    let rows: [(&str, Arrange); 5] = [
        ("a parent that others can enter", |parent| {
            fs::create_dir(parent).unwrap();
            chmod(parent, 0o711);
        }),
        ("a base that the group can read", |parent| {
            fs::create_dir_all(parent.join("3")).unwrap();
            chmod(parent, 0o700);
            chmod(&parent.join("3"), 0o740);
        }),
        ("a parent that is a link", |parent| {
            let other = parent.with_file_name("other");
            fs::create_dir(&other).unwrap();
            chmod(&other, 0o700);
            symlink(&other, parent).unwrap();
        }),
        ("a base that is a link", |parent| {
            let other = parent.with_file_name("other");
            fs::create_dir(&other).unwrap();
            chmod(&other, 0o700);
            fs::create_dir(parent).unwrap();
            chmod(parent, 0o700);
            symlink(&other, parent.join("3")).unwrap();
        }),
        ("a parent that is a file", |parent| {
            fs::write(parent, "x").unwrap();
        }),
    ];
    for (name, arrange) in rows {
        let (_directory, base) = real_tempdir();
        let parent = base.join("space-volumes");
        arrange(&parent);
        let base_before = fs::symlink_metadata(parent.join("3"))
            .map(|base| base.ino())
            .ok();

        system(&base).private_folder(&parent, "3").unwrap_err();

        let base_after = fs::symlink_metadata(parent.join("3"))
            .map(|base| base.ino())
            .ok();
        assert_eq!(base_after, base_before, "{name}");
        assert!(!base.join("other/3").exists(), "{name}");
    }

    let error = system(Path::new("/"))
        .private_folder(Path::new("/"), "3")
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// Each row changes one thing of a directory that is the user's alone.
#[test]
fn a_directory_is_private_only_with_the_owner_and_the_mode_of_the_agent() {
    assert!(is_private(1000, 0o040_700, 1000));
    assert!(is_private(0, 0o040_700, 0));
    assert!(!is_private(0, 0o040_700, 1000), "another owner");
    assert!(!is_private(1000, 0o040_710, 1000), "the group can enter");
    assert!(!is_private(1000, 0o040_701, 1000), "others can enter");
    assert!(!is_private(1000, 0o040_600, 1000), "the owner cannot enter");
    assert!(!is_private(1000, 0o041_700, 1000), "a sticky directory");
}

#[test]
fn the_root_of_a_mounted_volume_is_held_only_on_the_disk_of_the_slot() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let number = device_number(fs::metadata(&base).unwrap().dev()).unwrap();
    let disk = |number| VirtioDisk {
        name: "vdb".to_owned(),
        number,
        bus_device: "virtio-mmio.1".to_owned(),
    };

    let root = system.mounted_root(&disk(number), &base).unwrap();
    assert_eq!(inode_of(&root), inode_at(&base));

    let other = DeviceNumber {
        minor: number.minor + 1,
        ..number
    };
    let error = system.mounted_root(&disk(other), &base).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    let error = system
        .mounted_root(&disk(number), &base.join("absent"))
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// The held root of a volume that is a plain directory of the test.
fn volume(base: &Path) -> OwnedFd {
    fs::create_dir(base.join("volume")).unwrap();
    match walk(&base.join("volume"), None).unwrap() {
        Walk::Folder(root) => root,
        Walk::Absent | Walk::NotFolder => panic!("no volume"),
    }
}

#[test]
fn a_directory_of_a_volume_is_found_or_made_below_the_held_root_with_the_owner_of_the_root() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let root = volume(&base);
    fs::create_dir(base.join("volume/models")).unwrap();
    let mut made = Vec::new();

    let folder = system
        .folder_below(&root, Path::new("models/v1/weights"), &mut made)
        .unwrap()
        .unwrap();

    assert_eq!(made, ["models/v1", "models/v1/weights"].map(PathBuf::from));
    assert_eq!(
        inode_of(&folder),
        inode_at(&base.join("volume/models/v1/weights"))
    );
    let owner = |path: &str| {
        let metadata = fs::metadata(base.join(path)).unwrap();
        (metadata.uid(), metadata.gid())
    };
    assert_eq!(owner("volume/models/v1/weights"), owner("volume"));

    // A directory that is there is held and nothing is made.
    made.clear();
    let again = system
        .folder_below(&root, Path::new("models/v1/weights"), &mut made)
        .unwrap()
        .unwrap();
    assert_eq!(inode_of(&again), inode_of(&folder));
    assert_eq!(made, Vec::<PathBuf>::new());
}

/// Needs root. In the test above one user owns the root and makes the
/// directories, so a directory that kept the owner of its maker would pass
/// there. Here the root of the volume has an owner that is not the maker.
#[test]
fn a_directory_made_in_a_volume_of_another_owner_carries_the_owner_of_its_root() {
    if !pplx_space_test_env::root_or_skip("give the root of a volume another owner") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let root = volume(&base);
    fs::create_dir(base.join("volume/models")).unwrap();
    let owner = |path: &str| {
        let metadata = fs::metadata(base.join(path)).unwrap();
        (metadata.uid(), metadata.gid())
    };
    let maker = owner("volume/models");
    assert_ne!(maker.0, OTHER_OWNER.0);
    assert_ne!(maker.1, OTHER_OWNER.1);
    std::os::unix::fs::chown(
        base.join("volume"),
        Some(OTHER_OWNER.0),
        Some(OTHER_OWNER.1),
    )
    .unwrap();
    let mut made = Vec::new();

    system
        .folder_below(&root, Path::new("models/v1/weights"), &mut made)
        .unwrap()
        .unwrap();

    assert_eq!(made, ["models/v1", "models/v1/weights"].map(PathBuf::from));
    assert_eq!(owner("volume/models/v1"), OTHER_OWNER);
    assert_eq!(owner("volume/models/v1/weights"), OTHER_OWNER);
    // A directory that was there keeps its owner.
    assert_eq!(owner("volume/models"), maker);
}

/// Each row is a subpath that leads out of the volume or to no directory.
/// Nothing is made, in the volume or outside it.
#[test]
fn a_subpath_through_a_link_or_a_file_is_not_a_directory_of_the_volume() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let root = volume(&base);
    fs::create_dir(base.join("outside")).unwrap();
    symlink(base.join("outside"), base.join("volume/link")).unwrap();
    symlink("..", base.join("volume/up")).unwrap();
    fs::write(base.join("volume/file"), "x").unwrap();

    for subpath in [
        "link",
        "link/new",
        "up/outside/new",
        "file",
        "file/new",
        "../outside/new",
        "/outside",
        "./new",
    ] {
        let mut made = Vec::new();
        let found = system
            .folder_below(&root, Path::new(subpath), &mut made)
            .unwrap();
        assert!(found.is_none(), "{subpath}");
        assert_eq!(made, Vec::<PathBuf>::new(), "{subpath}");
    }
    assert!(!base.join("outside/new").exists());
    assert!(!base.join("volume/new").exists());

    let error = system
        .folder_below(&root, Path::new(""), &mut Vec::new())
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

/// "Not a directory" would blame the path of the request for it.
#[test]
fn a_directory_of_a_volume_that_goes_away_during_the_walk_is_an_error() {
    let error = held_or_made(Walk::Absent).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "a directory of the subpath went away");
}

/// The caller removes what the call made, so the list is filled also when
/// the call fails.
#[test]
fn a_directory_of_a_volume_that_cannot_be_made_names_the_parents_that_were_made() {
    let (_directory, base) = real_tempdir();
    let root = volume(&base);
    let mut made = Vec::new();

    system(&base)
        .folder_below(
            &root,
            &Path::new("new/deep").join("x".repeat(300)),
            &mut made,
        )
        .unwrap_err();

    assert_eq!(made, ["new", "new/deep"].map(PathBuf::from));
}

#[test]
fn a_directory_of_a_volume_is_removed_only_when_it_is_an_empty_directory() {
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let root = volume(&base);
    fs::create_dir_all(base.join("volume/kept/empty")).unwrap();
    fs::create_dir(base.join("volume/used")).unwrap();
    fs::write(base.join("volume/used/file"), "x").unwrap();
    fs::create_dir_all(base.join("outside/inner")).unwrap();
    symlink(base.join("outside"), base.join("volume/link")).unwrap();

    system.remove_below(&root, Path::new("kept/empty")).unwrap();
    assert!(!base.join("volume/kept/empty").exists());
    assert!(base.join("volume/kept").is_dir());

    for subpath in ["used", "used/file", "link", "link/inner", "absent", ""] {
        system
            .remove_below(&root, Path::new(subpath))
            .expect_err(subpath);
    }
    assert!(base.join("volume/used/file").is_file());
    assert!(base.join("volume/link").is_symlink());
    assert!(base.join("outside/inner").is_dir());
}

/// The name is removed in the parent that the walk found. A link that takes
/// the name between the walk and the removal is not followed and not
/// removed.
#[test]
fn a_link_that_takes_the_name_between_the_walk_and_the_removal_is_refused() {
    let (_directory, base) = real_tempdir();
    let root = volume(&base);
    fs::create_dir_all(base.join("volume/models/v1")).unwrap();
    fs::create_dir(base.join("outside")).unwrap();

    let (parent, name) = parent_below(&root, Path::new("models/v1")).unwrap();
    fs::remove_dir(base.join("volume/models/v1")).unwrap();
    symlink(base.join("outside"), base.join("volume/models/v1")).unwrap();

    let error = remove_in(&parent, name).unwrap_err();

    assert_eq!(error.raw_os_error(), Some(Errno::ENOTDIR as i32));
    assert!(base.join("volume/models/v1").is_symlink());
    assert!(base.join("outside").is_dir());
}

/// A directory below a volume with a file in it, and an empty directory to
/// bind it on, both held.
fn bind_ends(system: &LinuxSystem, base: &Path) -> (OwnedFd, OwnedFd) {
    let root = volume(base);
    fs::create_dir(base.join("target")).unwrap();
    let target = held(system, &base.join("target"));
    let source = system
        .folder_below(&root, Path::new("models"), &mut Vec::new())
        .unwrap()
        .unwrap();
    fs::write(base.join("volume/models/file"), "x").unwrap();
    (source, target)
}

/// A user that may not mount is refused and nothing changes. The agent of a
/// guest may: that half is the next test.
#[test]
fn a_bind_by_a_user_that_may_not_mount_is_refused_and_changes_nothing() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a mount") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let (source, target) = bind_ends(&system, &base);

    let error = system.bind(&source, &target).unwrap_err();

    assert_eq!(error.raw_os_error(), Some(Errno::EPERM as i32));
    assert!(!base.join("target/file").exists());
    assert!(base.join("volume/models/file").is_file());
}

/// Needs root. A bind that is refused, or that answers and binds nothing,
/// fails here.
#[test]
fn a_bind_by_root_shows_the_held_source_on_the_held_target() {
    if !pplx_space_test_env::root_or_skip("bind a directory of a volume on a path") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let (source, target) = bind_ends(&system, &base);

    let bound = system.bind(&source, &target);
    // The bind is read and taken off before any check, so a check that
    // fails leaves no mount behind.
    let shown = fs::read_to_string(base.join("target/file"));
    let taken_off = take_off(&system, &base.join("target"));

    bound.unwrap();
    assert_eq!(shown.unwrap(), "x");
    taken_off.unwrap();
    assert!(!base.join("target/file").exists());
    assert!(base.join("volume/models/file").is_file());
}

/// Shows the directory at `shown` on the directory at `onto`, by their
/// names, as another program of the guest could do it. From then on each
/// name below `onto` leads into `shown`.
fn cover(onto: &Path, shown: &Path) {
    nix::mount::mount(Some(shown), onto, None::<&str>, BIND_FLAGS, None::<&str>).unwrap();
}

/// Needs root. The source of a bind is the directory that the call holds,
/// also when its name leads to another directory by the time of the bind.
/// Here another mount covers the volume between the hold and the bind, so
/// the name of the held source leads to a directory of that other mount. A
/// bind by the name of the source shows the other directory and fails here.
#[test]
fn a_bind_by_root_shows_the_held_source_after_its_name_came_to_lead_elsewhere() {
    if !pplx_space_test_env::root_or_skip("bind a held directory whose name leads elsewhere") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let (source, target) = bind_ends(&system, &base);
    fs::create_dir_all(base.join("other/models")).unwrap();
    fs::write(base.join("other/models/file"), "y").unwrap();
    cover(&base.join("volume"), &base.join("other"));
    let by_name = fs::read_to_string(base.join("volume/models/file"));

    let bound = system.bind(&source, &target);
    // Each mount is taken off before any check, so a check that fails
    // leaves no mount behind.
    let shown = fs::read_to_string(base.join("target/file"));
    let taken_off = take_off(&system, &base.join("target"));
    let uncovered = take_off(&system, &base.join("volume"));

    assert_eq!(
        by_name.unwrap(),
        "y",
        "the name leads to the other directory"
    );
    bound.unwrap();
    assert_eq!(shown.unwrap(), "x");
    taken_off.unwrap();
    uncovered.unwrap();
    assert_eq!(
        fs::read_to_string(base.join("volume/models/file")).unwrap(),
        "x"
    );
}

/// Needs root. The target of a bind is the directory that the call holds,
/// also when its name leads to another directory by the time of the bind.
/// Here another mount covers the parent of the target between the hold and
/// the bind. The bind goes on the held directory, under that other mount, so
/// the name shows nothing of the volume until the other mount is off. A bind
/// by the name of the target goes on the directory of the other mount and
/// fails here.
#[test]
fn a_bind_by_root_goes_on_the_held_target_after_its_name_came_to_lead_elsewhere() {
    if !pplx_space_test_env::root_or_skip("bind on a held directory whose name leads elsewhere") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let root = volume(&base);
    fs::create_dir_all(base.join("place/target")).unwrap();
    let target = held(&system, &base.join("place/target"));
    let models = system.folder_below(&root, Path::new("models"), &mut Vec::new());
    let source = models.unwrap().unwrap();
    fs::write(base.join("volume/models/file"), "x").unwrap();
    fs::create_dir_all(base.join("elsewhere/target")).unwrap();
    cover(&base.join("place"), &base.join("elsewhere"));
    let by_name = base.join("place/target");

    let bound = system.bind(&source, &target);
    // Each mount is taken off before any check, so a check that fails
    // leaves no mount behind. A bind that went on the directory of the
    // other mount is at the name now, and the first unmount takes it off;
    // after a bind on the held directory the name is no mount, and that
    // unmount fails.
    let on_the_other = by_name.join("file").exists();
    let other_taken_off = take_off(&system, &by_name);
    let uncovered = take_off(&system, &base.join("place"));
    let shown = fs::read_to_string(by_name.join("file"));
    let taken_off = take_off(&system, &by_name);

    bound.unwrap();
    assert!(
        !on_the_other,
        "the bind went on the directory of the other mount"
    );
    assert!(other_taken_off.is_err());
    uncovered.unwrap();
    assert_eq!(shown.unwrap(), "x");
    taken_off.unwrap();
    assert!(!by_name.join("file").exists());
    assert!(base.join("volume/models/file").is_file());
}

/// Takes off the mount at the path as an unmount of the guest does: by the
/// last name of the path in its held parent.
fn take_off(system: &LinuxSystem, path: &Path) -> Result<(), UnmountError> {
    let place = system.mount_place(path).map_err(UnmountError::Other)?;
    let (parent, _) = place.ok_or_else(|| UnmountError::Other(invalid("no directory")))?;
    system.unmount(&parent, path.file_name().unwrap_or_default())
}

#[test]
fn an_unmount_of_a_name_that_is_no_mount_fails_and_is_not_busy() {
    let (_directory, base) = real_tempdir();
    fs::create_dir(base.join("plain")).unwrap();

    let error = take_off(&system(&base), &base.join("plain")).unwrap_err();

    // EINVAL for root, EPERM for anyone else.
    assert!(matches!(error, UnmountError::Other(_)));
    assert!(base.join("plain").exists());
}

/// With the guest's own kernel, and without a mount of its own: the place of
/// a path is its parent, held, and the id of the mount that the last name
/// leads into. `/proc` is a mount of every Linux system, so its name in `/`
/// leads into another mount than `/` is in. A path whose parent or last
/// name is no directory, or is reached through a link, has no place.
#[test]
fn the_place_of_a_mount_is_its_held_parent_and_the_mount_its_last_name_leads_into() {
    let (_directory, base) = real_tempdir();
    fs::create_dir_all(base.join("outer/inner")).unwrap();
    fs::write(base.join("outer/file"), b"").unwrap();
    symlink(base.join("outer/inner"), base.join("outer/link")).unwrap();
    symlink(base.join("outer"), base.join("outer-link")).unwrap();
    let system = LinuxSystem::new();

    let around = system.mount_at(&base).unwrap().expect("a mount holds it");
    let place = system.mount_place(&base.join("outer/inner")).unwrap();
    assert_eq!(
        place.map(|(parent, id)| (inode_of(&parent), id)),
        Some((inode_at(&base.join("outer")), around.id))
    );

    let proc = system.mount_at(Path::new("/proc")).unwrap();
    let proc = proc.expect("a mount at /proc");
    assert_eq!(proc.path.as_path(), Path::new("/proc"));
    let place = system.mount_place(Path::new("/proc")).unwrap();
    assert_eq!(
        place.map(|(root, id)| (inode_of(&root), id)),
        Some((inode_at(Path::new("/")), proc.id))
    );
    let of_the_root = system.mount_at(Path::new("/")).unwrap();
    assert_ne!(Some(proc.id), of_the_root.map(|mount| mount.id));

    for no_place in [
        base.join("outer/absent"),
        base.join("outer/file"),
        base.join("outer/link"),
        base.join("outer-link/inner"),
        base.join("absent/inner"),
        PathBuf::from("/"),
    ] {
        let place = system.mount_place(&no_place).unwrap();
        assert!(place.is_none(), "{}", no_place.display());
    }
}

/// The held parent is the directory, not its name. After the names above a
/// path change, the name in the held parent still leads to the directory
/// that was there before, and the path leads to another one.
#[test]
fn a_name_in_the_held_parent_leads_to_the_same_directory_after_the_names_above_it_change() {
    let (_directory, base) = real_tempdir();
    for (parent, marker) in [("a", "of a"), ("c", "of c")] {
        fs::create_dir_all(base.join(parent).join("data")).unwrap();
        fs::write(base.join(parent).join("data/marker"), marker).unwrap();
    }
    let system = LinuxSystem::new();
    let path = base.join("a/data");
    let (parent, _) = system.mount_place(&path).unwrap().expect("a place");

    fs::rename(base.join("a"), base.join("b")).unwrap();
    fs::rename(base.join("c"), base.join("a")).unwrap();
    fs::rename(base.join("b"), base.join("c")).unwrap();

    let by_the_parent = name_in(&parent, OsStr::new("data")).join("marker");
    assert_eq!(fs::read_to_string(by_the_parent).unwrap(), "of a");
    assert_eq!(fs::read_to_string(path.join("marker")).unwrap(), "of c");
    let (parent_now, _) = system.mount_place(&path).unwrap().expect("a place");
    assert_ne!(inode_of(&parent_now), inode_of(&parent));
    assert_eq!(inode_of(&parent), inode_at(&base.join("c")));
}

/// Needs root. Two binds at `a/data` and `c/data`, and the directories `a`
/// and `c` change names after the guest found the place of the first bind.
/// The path of the first bind then leads into the second: its place shows
/// the id of the second. The unmount of the name in the parent that was
/// held before takes off the first bind and leaves the second.
#[test]
fn an_unmount_by_root_takes_off_the_mount_in_the_held_parent_after_the_names_above_it_changed() {
    if !pplx_space_test_env::root_or_skip("unmount a bind by its name in a held directory") {
        return;
    }
    let (_directory, base) = real_tempdir();
    let system = system(&base);
    let mut bound = Vec::new();
    for (parent, source) in [("a", "one"), ("c", "two")] {
        fs::create_dir_all(base.join(parent).join("data")).unwrap();
        fs::create_dir(base.join(source)).unwrap();
        fs::write(base.join(source).join("file"), source).unwrap();
        let onto = held(&system, &base.join(parent).join("data"));
        let Walk::Folder(shown) = walk(&base.join(source), None).unwrap() else {
            panic!("no directory to bind");
        };
        bound.push(system.bind(&shown, &onto));
    }
    let first = system.mount_place(&base.join("a/data"));
    let second = system.mount_place(&base.join("c/data"));

    let renamed = fs::rename(base.join("a"), base.join("b"))
        .and_then(|()| fs::rename(base.join("c"), base.join("a")))
        .and_then(|()| fs::rename(base.join("b"), base.join("c")));
    let at_the_path = system.mount_place(&base.join("a/data"));
    let taken_off = match &first {
        Ok(Some((parent, _))) => system.unmount(parent, OsStr::new("data")),
        _ => Err(UnmountError::Other(invalid("no place of the first bind"))),
    };
    let first_shown = fs::read_to_string(base.join("c/data/file"));
    let second_shown = fs::read_to_string(base.join("a/data/file"));
    // Each bind that is left is taken off before any check, so a check that
    // fails leaves no mount behind.
    let second_taken_off = take_off(&system, &base.join("a/data"));
    let _ = take_off(&system, &base.join("c/data"));

    for bind in bound {
        bind.unwrap();
    }
    renamed.unwrap();
    let (_, first_id) = first.unwrap().expect("the place of the first bind");
    let (_, second_id) = second.unwrap().expect("the place of the second bind");
    assert_ne!(first_id, second_id);
    let (_, id_at_the_path) = at_the_path.unwrap().expect("a place at the path");
    assert_eq!(id_at_the_path, second_id);
    taken_off.unwrap();
    assert_eq!(
        first_shown.map_err(|error| error.kind()),
        Err(io::ErrorKind::NotFound)
    );
    assert_eq!(second_shown.unwrap(), "two");
    second_taken_off.unwrap();
}

/// A plain file opens exclusively, so only the check of the node keeps the
/// answer from being "free".
#[test]
fn a_node_that_is_not_the_disk_is_not_asked_whether_it_is_free() {
    let (_directory, base) = real_tempdir();
    fs::create_dir_all(base.join("dev")).unwrap();
    fs::write(base.join("dev/vdb"), b"").unwrap();
    let disk = VirtioDisk {
        name: "vdb".to_owned(),
        number: DeviceNumber {
            major: 254,
            minor: 16,
        },
        bus_device: "virtio-mmio.1".to_owned(),
    };
    let system = system(&base);

    let error = system.device_free(&disk).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    let missing = VirtioDisk {
        name: "vdc".to_owned(),
        ..disk
    };
    let error = system.device_free(&missing).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn a_disk_is_free_only_when_its_exclusive_open_passes() {
    let (_directory, base) = real_tempdir();
    fs::write(base.join("node"), b"").unwrap();

    let opened = open(&base.join("node"), EXCLUSIVE_OPEN, Mode::empty());
    assert!(free(opened).unwrap());
    assert!(!free(Err(Errno::EBUSY)).unwrap());
    for errno in [Errno::EACCES, Errno::ENOENT, Errno::ELOOP, Errno::EIO] {
        let error = free(Err(errno)).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(errno as i32), "{errno}");
    }
}

#[test]
fn the_exclusive_open_reads_only_makes_nothing_and_follows_no_link() {
    assert_eq!(
        EXCLUSIVE_OPEN,
        OFlag::O_RDONLY | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
    );
    let (_directory, base) = real_tempdir();
    fs::write(base.join("node"), b"").unwrap();
    symlink(base.join("node"), base.join("link")).unwrap();

    let through_a_link = open(&base.join("link"), EXCLUSIVE_OPEN, Mode::empty());
    assert_eq!(through_a_link.unwrap_err(), Errno::ELOOP);
    let missing = open(&base.join("missing"), EXCLUSIVE_OPEN, Mode::empty());
    assert_eq!(missing.unwrap_err(), Errno::ENOENT);
    assert!(!base.join("missing").exists());
}

#[test]
fn a_volume_is_mounted_for_writing_without_set_user_id_and_devices_and_never_detached() {
    assert_eq!(MOUNT_FLAGS, MsFlags::MS_NOSUID | MsFlags::MS_NODEV);
    assert_eq!(BIND_FLAGS, MsFlags::MS_BIND);
    assert_eq!(UNMOUNT_FLAGS, MntFlags::UMOUNT_NOFOLLOW);
    assert_eq!(PRIVATE_MODE.bits(), 0o700);
}

/// A guest whose mount table is a file as the kernel writes it, read by the
/// reader of a Linux guest. The kernel's part of an unmount is done on the
/// file: the place of a path is its parent and the id of the last row with
/// the path, and the last row with the path goes. An unmount makes no other
/// call that changes the guest, so each of those fails here.
struct GuestWithATableFile {
    linux: LinuxSystem,
    unmounted: Mutex<Vec<PathBuf>>,
}

fn not_of_an_unmount<T>() -> io::Result<T> {
    Err(io::Error::other("an unmount makes no such call"))
}

impl GuestWithATableFile {
    /// The index of the last row with the path as its mount point.
    fn last_at(rows: &[&[u8]], path: &Path) -> Option<usize> {
        let at_the_path = |row: &&[u8]| {
            row.split(|byte| *byte == b' ').nth(4) == Some(path.as_os_str().as_bytes())
        };
        rows.iter().rposition(at_the_path)
    }
}

impl VolumeSystem for GuestWithATableFile {
    type Folder = PathBuf;

    fn virtio_disks(&self) -> io::Result<Vec<VirtioDisk>> {
        let disk = |name: &str, minor, bus_device: &str| VirtioDisk {
            name: name.to_owned(),
            number: DeviceNumber { major: 254, minor },
            bus_device: bus_device.to_owned(),
        };
        Ok(vec![
            disk("vda", 0, "virtio-mmio.0"),
            disk("vdb", 16, "virtio-mmio.1"),
        ])
    }

    fn root_disk(&self) -> io::Result<DeviceNumber> {
        Ok(DeviceNumber {
            major: 254,
            minor: 0,
        })
    }

    fn filesystem(&self, _disk: &VirtioDisk) -> io::Result<Option<Uuid>> {
        not_of_an_unmount()
    }

    fn mounts(&self) -> io::Result<Vec<MountEntry>> {
        self.linux.mounts()
    }

    fn mount_at(&self, _path: &Path) -> io::Result<Option<MountEntry>> {
        not_of_an_unmount()
    }

    fn find_folder(&self, _path: &Path) -> io::Result<Found<PathBuf>> {
        not_of_an_unmount()
    }

    fn make_folder(&self, _path: &Path) -> io::Result<Found<PathBuf>> {
        not_of_an_unmount()
    }

    fn private_folder(&self, _parent: &Path, _name: &str) -> io::Result<PathBuf> {
        not_of_an_unmount()
    }

    fn mount(&self, _disk: &VirtioDisk, _onto: &PathBuf) -> io::Result<()> {
        not_of_an_unmount()
    }

    fn mounted_root(&self, _disk: &VirtioDisk, _path: &Path) -> io::Result<PathBuf> {
        not_of_an_unmount()
    }

    fn folder_below(
        &self,
        _root: &PathBuf,
        _subpath: &Path,
        _made: &mut Vec<PathBuf>,
    ) -> io::Result<Option<PathBuf>> {
        not_of_an_unmount()
    }

    fn remove_below(&self, _root: &PathBuf, _subpath: &Path) -> io::Result<()> {
        not_of_an_unmount()
    }

    fn bind(&self, _source: &PathBuf, _onto: &PathBuf) -> io::Result<()> {
        not_of_an_unmount()
    }

    fn mount_place(&self, path: &Path) -> io::Result<Option<(PathBuf, u64)>> {
        let table = fs::read(&self.linux.mount_table)?;
        let rows: Vec<&[u8]> = rows(&table).collect();
        let (Some(parent), Some(last)) = (path.parent(), Self::last_at(&rows, path)) else {
            return Ok(None);
        };
        let row = rows.get(last).copied().and_then(parse_mount_row);
        let row = row.ok_or_else(|| invalid("a mount table row of unknown form"))?;
        Ok(Some((parent.to_owned(), row.id)))
    }

    fn unmount(&self, parent: &PathBuf, name: &OsStr) -> Result<(), UnmountError> {
        let path = parent.join(name);
        let file = &self.linux.mount_table;
        let table = fs::read(file).map_err(UnmountError::Other)?;
        let mut rows: Vec<&[u8]> = table.split_inclusive(|byte| *byte == b'\n').collect();
        let last = Self::last_at(&rows, &path)
            .ok_or_else(|| UnmountError::Other(invalid("no mount is at the path")))?;
        rows.remove(last);
        fs::write(file, rows.concat()).map_err(UnmountError::Other)?;
        self.unmounted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(path);
        Ok(())
    }

    fn device_free(&self, _disk: &VirtioDisk) -> io::Result<bool> {
        Ok(true)
    }
}

/// A host that says of each slot that it holds the volume of the request.
struct HoldsTheVolume;

impl SlotHost for HoldsTheVolume {
    fn slot(&self, _slot: u32, _: Option<std::time::Duration>) -> Result<SlotAnswer, NoAnswer> {
        Ok(SlotAnswer {
            vm_run_id: "run-a".to_owned(),
            content: Some(SlotContent {
                volume_id: "volume-a".to_owned(),
                attachment_id: "attachment-a".to_owned(),
                state: SlotState::Mountable,
            }),
        })
    }
}

/// A mount of another device at a path that is not text is a row like each
/// other: the unmount of a slot reads past it, takes off each mount of the
/// slot's own disk, and leaves that row's mount.
#[test]
fn an_unmount_reads_past_a_path_of_another_device_that_is_not_text_and_leaves_its_mount() {
    let (_directory, base) = real_tempdir();
    let rows: [&[u8]; 4] = [
        b"22 1 254:0 / / rw - ext4 /dev/root rw\n",
        b"30 22 254:16 / /run/space-volumes/0 rw,nosuid,nodev - ext4 /dev/vdb rw\n",
        b"40 22 0:45 / /mnt/caf\xff rw - tmpfs tmpfs rw\n",
        b"31 22 254:16 / /mnt/data rw,nosuid,nodev - ext4 /dev/vdb rw\n",
    ];
    fs::write(base.join("mountinfo"), rows.concat()).unwrap();
    let volumes = Volumes::new(GuestWithATableFile {
        linux: system(&base),
        unmounted: Mutex::default(),
    });
    let request = validate_unmount_volume(UnmountVolumeRequest {
        slot: 0,
        volume_id: "volume-a".to_owned(),
        vm_run_id: "run-a".to_owned(),
        attachment_id: "attachment-a".to_owned(),
        time_left: None,
    })
    .unwrap();

    let answer = volumes.unmount(&request, &HoldsTheVolume);

    assert_eq!(
        answer.map_err(|error| (error.failure(), error.message())),
        Ok(())
    );
    assert_eq!(
        *volumes.system.unmounted.lock().unwrap(),
        [Path::new("/mnt/data"), Path::new("/run/space-volumes/0")]
    );
    assert_eq!(
        fs::read(base.join("mountinfo")).unwrap(),
        [rows[0], rows[2]].concat()
    );
}
