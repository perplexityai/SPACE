//! The system calls of a Linux guest.

use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::path::{Component, Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::{AT_FDCWD, AtFlags, OFlag, open, openat};
use nix::mount::{MntFlags, MsFlags};
use nix::sys::stat::{FchmodatFlags, Mode, fchmodat, fstat, major, minor, mkdirat};
use nix::unistd::{Gid, Uid, UnlinkatFlags, fchownat, geteuid, unlinkat};
use uuid::Uuid;

use crate::{DeviceNumber, Found, MountEntry, UnmountError, VirtioDisk, VolumeSystem};

#[cfg(test)]
mod tests;

const FILESYSTEM_TYPE: &str = "ext4";

/// A volume holds data, not programs that gain rights or device nodes. It is
/// always mounted for writing.
const MOUNT_FLAGS: MsFlags = MsFlags::MS_NOSUID.union(MsFlags::MS_NODEV);

/// One directory, without the mounts below it.
const BIND_FLAGS: MsFlags = MsFlags::MS_BIND;

/// Neither `MNT_DETACH` nor `MNT_FORCE`: a busy mount stays and says so.
const UNMOUNT_FLAGS: MntFlags = MntFlags::UMOUNT_NOFOLLOW;

/// An exclusive open of a block device fails while a mount or another
/// exclusive open holds the device. It reads only, makes nothing and follows
/// no link.
const EXCLUSIVE_OPEN: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_EXCL)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// A directory for the user of the agent alone.
const PRIVATE_MODE: Mode = Mode::S_IRWXU;

const SUPERBLOCK_AT: u64 = 1024;
const SUPERBLOCK_MAGIC_AT: usize = 0x38;
const SUPERBLOCK_UUID_AT: usize = 0x68;
const SUPERBLOCK_MAGIC: [u8; 2] = [0x53, 0xef];

/// The guest's own kernel: `/sys` for the disks, `/dev` for their nodes and
/// `/proc/self/mountinfo` for the mount table.
pub struct LinuxSystem {
    root: PathBuf,
    sys: PathBuf,
    dev: PathBuf,
    mount_table: PathBuf,
}

impl LinuxSystem {
    pub fn new() -> Self {
        Self {
            root: PathBuf::from("/"),
            sys: PathBuf::from("/sys"),
            dev: PathBuf::from("/dev"),
            mount_table: PathBuf::from("/proc/self/mountinfo"),
        }
    }

    /// The disk's node in `/dev`, checked to be that block device.
    fn device_node(&self, disk: &VirtioDisk) -> io::Result<PathBuf> {
        let node = self.dev.join(&disk.name);
        let metadata = fs::symlink_metadata(&node)?;
        if !node_is_disk(
            metadata.file_type().is_block_device(),
            metadata.rdev(),
            disk.number,
        )? {
            return Err(invalid("the device node is not the slot's disk"));
        }
        Ok(node)
    }
}

/// Whether a node of that kind and device number is the disk.
fn node_is_disk(block_device: bool, rdev: u64, disk: DeviceNumber) -> io::Result<bool> {
    Ok(block_device && device_number(rdev)? == disk)
}

impl Default for LinuxSystem {
    fn default() -> Self {
        Self::new()
    }
}

impl VolumeSystem for LinuxSystem {
    type Folder = OwnedFd;

    fn virtio_disks(&self) -> io::Result<Vec<VirtioDisk>> {
        let mut disks = Vec::new();
        for entry in fs::read_dir(self.sys.join("block"))? {
            let entry = entry?;
            let device = fs::canonicalize(entry.path())?;
            let Some(bus_device) = virtio_bus_device(&device) else {
                continue;
            };
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            disks.push(VirtioDisk {
                name,
                number: read_device_number(&device.join("dev"))?,
                bus_device,
            });
        }
        Ok(disks)
    }

    fn root_disk(&self) -> io::Result<DeviceNumber> {
        let number = device_number(fs::metadata(&self.root)?.dev())?;
        let device = fs::canonicalize(
            self.sys
                .join("dev/block")
                .join(format!("{}:{}", number.major, number.minor)),
        )?;
        // A partition's directory sits inside the directory of its disk.
        if device.join("partition").try_exists()? {
            let disk = device
                .parent()
                .ok_or_else(|| invalid("a partition without a disk"))?;
            return read_device_number(&disk.join("dev"));
        }
        Ok(number)
    }

    fn filesystem(&self, disk: &VirtioDisk) -> io::Result<Option<Uuid>> {
        ext_filesystem_uuid(&mut File::open(self.device_node(disk)?)?)
    }

    fn mounts(&self) -> io::Result<Vec<MountEntry>> {
        parse_mount_table(fs::read(&self.mount_table)?)
    }

    fn mount_at(&self, path: &Path) -> io::Result<Option<MountEntry>> {
        let Walk::Folder(folder) = walk(path, None)? else {
            return Ok(None);
        };
        // The kernel names the mount of an open directory, so the answer is
        // the mount the walk ended in, whatever the table has at that path.
        let id = mount_id(&fs::read_to_string(descriptor_info(&folder))?)?;
        mount_with_id(fs::read(&self.mount_table)?, id)
    }

    fn find_folder(&self, path: &Path) -> io::Result<Found<OwnedFd>> {
        found(walk(path, None)?)
    }

    fn make_folder(&self, path: &Path) -> io::Result<Found<OwnedFd>> {
        let make = Make {
            made: &mut Vec::new(),
            owner: None,
        };
        found(walk(path, Some(make))?)
    }

    fn private_folder(&self, parent: &Path, name: &str) -> io::Result<OwnedFd> {
        let (Some(above), Some(parent)) = (parent.parent(), parent.file_name()) else {
            return Err(invalid("the directory of the bases has no name"));
        };
        let Walk::Folder(above) = walk(above, None)? else {
            return Err(invalid("the directory of the bases has no parent"));
        };
        let parent = private_child(&above, parent)?;
        private_child(&parent, OsStr::new(name))
    }

    fn mount(&self, disk: &VirtioDisk, onto: &OwnedFd) -> io::Result<()> {
        let source = self.device_node(disk)?;
        // Mounting on the open directory, not on its name, keeps the mount on
        // the directory that was tested.
        nix::mount::mount(
            Some(source.as_path()),
            descriptor_path(onto).as_path(),
            Some(FILESYSTEM_TYPE),
            MOUNT_FLAGS,
            None::<&str>,
        )
        .map_err(io::Error::from)
    }

    fn mounted_root(&self, disk: &VirtioDisk, path: &Path) -> io::Result<OwnedFd> {
        let Walk::Folder(folder) = walk(path, None)? else {
            return Err(invalid("the base of the slot is not a directory"));
        };
        if device_number(fstat(&folder)?.st_dev)? != disk.number {
            return Err(invalid(
                "the base of the slot does not show the slot's disk",
            ));
        }
        Ok(folder)
    }

    fn folder_below(
        &self,
        root: &OwnedFd,
        subpath: &Path,
        made: &mut Vec<PathBuf>,
    ) -> io::Result<Option<OwnedFd>> {
        if subpath.file_name().is_none() {
            return Err(invalid("the subpath names no directory"));
        }
        let owner = fstat(root)?;
        let make = Make {
            made,
            owner: Some((Uid::from_raw(owner.st_uid), Gid::from_raw(owner.st_gid))),
        };
        held_or_made(walk_below(root.try_clone()?, subpath, Some(make))?)
    }

    fn remove_below(&self, root: &OwnedFd, subpath: &Path) -> io::Result<()> {
        let (parent, name) = parent_below(root, subpath)?;
        remove_in(&parent, name)
    }

    fn bind(&self, source: &OwnedFd, onto: &OwnedFd) -> io::Result<()> {
        // Both ends are open directories, so the bind shows the directory
        // that was found below the base on the directory that was tested,
        // whatever their names lead to by now.
        nix::mount::mount(
            Some(descriptor_path(source).as_path()),
            descriptor_path(onto).as_path(),
            None::<&str>,
            BIND_FLAGS,
            None::<&str>,
        )
        .map_err(io::Error::from)
    }

    fn mount_place(&self, path: &Path) -> io::Result<Option<(OwnedFd, u64)>> {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Ok(None);
        };
        let Walk::Folder(parent) = walk(parent, None)? else {
            return Ok(None);
        };
        // The open goes into the mount at the name, and the kernel names the
        // mount of an open directory. It is closed before this returns: a
        // directory that is held open inside a mount keeps a plain unmount
        // from it.
        let Walk::Folder(inside) = walk_below(parent.try_clone()?, Path::new(name), None)? else {
            return Ok(None);
        };
        let id = mount_id(&fs::read_to_string(descriptor_info(&inside))?)?;
        Ok(Some((parent, id)))
    }

    fn unmount(&self, parent: &OwnedFd, name: &OsStr) -> Result<(), UnmountError> {
        match nix::mount::umount2(name_in(parent, name).as_path(), UNMOUNT_FLAGS) {
            Ok(()) => Ok(()),
            Err(Errno::EBUSY) => Err(UnmountError::Busy),
            Err(error) => Err(UnmountError::Other(error.into())),
        }
    }

    fn device_free(&self, disk: &VirtioDisk) -> io::Result<bool> {
        let node = self.device_node(disk)?;
        free(open(&node, EXCLUSIVE_OPEN, Mode::empty()))
    }
}

/// What an exclusive open of the disk says. It passes when the kernel has no
/// mount of the disk and no exclusive holder; the kernel answers "busy"
/// while a mount or another exclusive open holds it. A plain open of the
/// node holds no claim, so a process that reads or writes the disk that way
/// is not seen.
fn free(opened: nix::Result<OwnedFd>) -> io::Result<bool> {
    match opened {
        Ok(_) => Ok(true),
        Err(Errno::EBUSY) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// What a walk that makes each missing directory of a subpath says. Such a
/// walk finds a directory absent only when another took it away between the
/// making and the open.
fn held_or_made(walk: Walk) -> io::Result<Option<OwnedFd>> {
    match walk {
        Walk::Folder(folder) => Ok(Some(folder)),
        Walk::NotFolder => Ok(None),
        Walk::Absent => Err(invalid("a directory of the subpath went away")),
    }
}

/// An open directory is answered held when it is empty.
fn found(walk: Walk) -> io::Result<Found<OwnedFd>> {
    match walk {
        Walk::Absent => Ok(Found::Absent),
        Walk::NotFolder => Ok(Found::NotFolder),
        Walk::Folder(folder) => match fs::read_dir(descriptor_path(&folder))?.next() {
            None => Ok(Found::Empty(folder)),
            Some(Ok(_)) => Ok(Found::Used),
            Some(Err(error)) => Err(error),
        },
    }
}

/// Holds the directory `name` of the open directory. It is made if missing,
/// with the mode of a private directory and no other bit. A directory that
/// the user of the agent does not own, or that another user can enter, is an
/// error; the mode of a directory that was there is not changed.
fn private_child(folder: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    let made = match mkdirat(folder, name, PRIVATE_MODE) {
        Ok(()) => true,
        Err(Errno::EEXIST) => false,
        Err(error) => return Err(error.into()),
    };
    let child = openat(folder, name, folder_flags(), Mode::empty())?;
    let user = geteuid().as_raw();
    // A parent that hands its group on to what is made in it adds a bit to
    // the mode of a new directory.
    if made && fstat(&child)?.st_uid == user {
        fchmodat(
            AT_FDCWD,
            descriptor_path(&child).as_path(),
            PRIVATE_MODE,
            FchmodatFlags::FollowSymlink,
        )?;
    }
    let status = fstat(&child)?;
    if !is_private(status.st_uid, status.st_mode, user) {
        return Err(invalid("a directory of the bases is not the agent's alone"));
    }
    Ok(child)
}

/// Whether a directory with that owner and mode is for that user alone.
fn is_private(owner: u32, mode: u32, user: u32) -> bool {
    owner == user && mode & 0o7777 == PRIVATE_MODE.bits()
}

/// The open parent of the directory at `subpath` below the held root, and
/// the name of that directory in it.
fn parent_below<'a>(root: &OwnedFd, subpath: &'a Path) -> io::Result<(OwnedFd, &'a OsStr)> {
    let (Some(parent), Some(name)) = (subpath.parent(), subpath.file_name()) else {
        return Err(invalid("the subpath names no directory"));
    };
    match walk_below(root.try_clone()?, parent, None)? {
        Walk::Folder(parent) => Ok((parent, name)),
        Walk::Absent | Walk::NotFolder => {
            Err(invalid("the parent of the subpath is not a directory"))
        }
    }
}

/// Removes the name in the open parent, so the removal stays in the
/// directory the walk found. The kernel removes only an empty directory,
/// never a file, a link or a mount point.
fn remove_in(parent: &OwnedFd, name: &OsStr) -> io::Result<()> {
    unlinkat(parent, name, UnlinkatFlags::RemoveDir).map_err(io::Error::from)
}

/// The bus device of `<bus device>/virtio<N>/block/<disk>`; `None` for a
/// block device that is not a virtio disk.
fn virtio_bus_device(device: &Path) -> Option<String> {
    let block = device.parent()?;
    if block.file_name()? != "block" {
        return None;
    }
    let virtio = block.parent()?;
    let index = virtio.file_name()?.to_str()?.strip_prefix("virtio")?;
    if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    virtio.parent()?.file_name()?.to_str().map(str::to_owned)
}

fn read_device_number(file: &Path) -> io::Result<DeviceNumber> {
    parse_device_number(fs::read_to_string(file)?.trim())
        .ok_or_else(|| invalid("a device number that is not major:minor"))
}

fn parse_device_number(text: &str) -> Option<DeviceNumber> {
    let (major, minor) = text.split_once(':')?;
    Some(DeviceNumber {
        major: major.parse().ok()?,
        minor: minor.parse().ok()?,
    })
}

fn device_number(device: u64) -> io::Result<DeviceNumber> {
    let part = |value| u32::try_from(value).map_err(|_| invalid("a device number out of range"));
    Ok(DeviceNumber {
        major: part(major(device))?,
        minor: part(minor(device))?,
    })
}

/// UUID of the ext2, ext3 or ext4 file system on the device; `None` when the
/// device carries none.
fn ext_filesystem_uuid(device: &mut (impl Read + Seek)) -> io::Result<Option<Uuid>> {
    let mut superblock = [0_u8; SUPERBLOCK_UUID_AT + 16];
    device.seek(SeekFrom::Start(SUPERBLOCK_AT))?;
    match device.read_exact(&mut superblock) {
        Ok(()) => {}
        // Too short to hold a superblock.
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    if superblock.get(SUPERBLOCK_MAGIC_AT..SUPERBLOCK_MAGIC_AT + 2)
        != Some(SUPERBLOCK_MAGIC.as_slice())
    {
        return Ok(None);
    }
    Ok(superblock
        .get(SUPERBLOCK_UUID_AT..)
        .and_then(|uuid| Uuid::from_slice(uuid).ok()))
}

/// Reads `/proc/<pid>/mountinfo`. A row that cannot be read is an error: a
/// table read in part would hide a mount. The table is bytes and not text:
/// the kernel writes the bytes of a path as they are, and a path of any
/// mount in the guest need not be UTF-8.
fn parse_mount_table(table: impl AsRef<[u8]>) -> io::Result<Vec<MountEntry>> {
    rows(table.as_ref())
        .map(|row| parse_mount_row(row).ok_or_else(|| invalid("a mount table row of unknown form")))
        .collect()
}

/// The rows of a table: each ends with a newline, and the last one may end
/// without it.
fn rows(table: &[u8]) -> impl Iterator<Item = &[u8]> {
    table
        .split_inclusive(|byte| *byte == b'\n')
        .map(|row| row.strip_suffix(b"\n").unwrap_or(row))
}

fn fields(row: &[u8]) -> impl Iterator<Item = &[u8]> {
    row.split(|byte| *byte == b' ')
}

fn parse_mount_row(row: &[u8]) -> Option<MountEntry> {
    // <id> <parent> <major:minor> <root> <mount point> <options> [<tag>...] -
    // <type> <source> <file system options>
    let separator = row.windows(3).position(|part| part == b" - ")?;
    let (mount, filesystem) = row.split_at(separator);
    let filesystem = filesystem.strip_prefix(b" - ")?;
    let mut mount = fields(mount);
    let id = std::str::from_utf8(mount.next()?).ok()?.parse().ok()?;
    let _parent = mount.next()?;
    let device = parse_device_number(std::str::from_utf8(mount.next()?).ok()?)?;
    let root = unescape(mount.next()?)?;
    let path = unescape(mount.next()?)?;
    let mount_read_only = has_read_only(mount.next()?);
    let filesystem_read_only = has_read_only(fields(filesystem).nth(2)?);
    Some(MountEntry {
        id,
        path,
        device,
        root,
        read_only: mount_read_only || filesystem_read_only,
    })
}

/// The row of the mount with that id; `None` when the table has none. The
/// row itself must be readable.
fn mount_with_id(table: impl AsRef<[u8]>, id: u64) -> io::Result<Option<MountEntry>> {
    let id_of = |row: &[u8]| std::str::from_utf8(fields(row).next()?).ok()?.parse().ok();
    rows(table.as_ref())
        .find(|row| id_of(row) == Some(id))
        .map(|row| parse_mount_row(row).ok_or_else(|| invalid("a mount table row of unknown form")))
        .transpose()
}

/// The id of the mount an open file is in, from its `/proc/<pid>/fdinfo`.
/// The kernel writes one for each open file, so a text without it is an
/// error and not "no mount".
fn mount_id(info: &str) -> io::Result<u64> {
    info.lines()
        .find_map(|line| line.strip_prefix("mnt_id:")?.trim().parse().ok())
        .ok_or_else(|| invalid("an open file without a mount id"))
}

fn has_read_only(options: &[u8]) -> bool {
    options
        .split(|byte| *byte == b',')
        .any(|option| option == b"ro")
}

/// The kernel writes a space, tab, newline and backslash of a path as a
/// backslash and three octal digits, and each other byte as it is.
fn unescape(field: &[u8]) -> Option<PathBuf> {
    let mut bytes = Vec::with_capacity(field.len());
    let mut rest = field.iter().copied();
    while let Some(byte) = rest.next() {
        if byte != b'\\' {
            bytes.push(byte);
            continue;
        }
        let mut value = 0_u32;
        for _ in 0..3 {
            let digit = char::from(rest.next()?).to_digit(8)?;
            value = value * 8 + digit;
        }
        bytes.push(u8::try_from(value).ok()?);
    }
    Some(PathBuf::from(OsString::from_vec(bytes)))
}

enum Walk {
    Absent,
    NotFolder,
    Folder(OwnedFd),
}

/// What a walk does with a directory that is missing: it makes it.
struct Make<'a> {
    /// Gets the path of each directory the walk made, as the walk names it,
    /// the outermost first, also when the walk then fails.
    made: &'a mut Vec<PathBuf>,
    /// The owner of each directory the walk makes; `None` for the user of the
    /// agent.
    owner: Option<(Uid, Gid)>,
}

/// Opens the directory at an absolute path one name at a time, without
/// following a symbolic link, so that a link cannot lead a mount to another
/// place than the request's checked path.
fn walk(path: &Path, make: Option<Make<'_>>) -> io::Result<Walk> {
    let Ok(below_root) = path.strip_prefix("/") else {
        return Err(invalid("the mount path is not absolute"));
    };
    walk_below(open("/", folder_flags(), Mode::empty())?, below_root, make)
}

/// Opens the directory at a relative path below an open directory, one name
/// at a time, without following a symbolic link. A path with a part that is
/// not a plain name is answered as not a directory.
fn walk_below(start: OwnedFd, path: &Path, mut make: Option<Make<'_>>) -> io::Result<Walk> {
    let mut folder = start;
    let mut walked = PathBuf::new();
    for component in path.components() {
        let Component::Normal(name) = component else {
            return Ok(Walk::NotFolder);
        };
        walked.push(name);
        let opened = openat(&folder, name, folder_flags(), Mode::empty());
        let child = match (opened, make.as_mut()) {
            (Err(Errno::ENOENT), Some(make)) => {
                let made = match mkdirat(&folder, name, Mode::from_bits_truncate(0o755)) {
                    Ok(()) => {
                        make.made.push(walked.clone());
                        true
                    }
                    // Made by another in the meantime: the open below
                    // decides, and the directory is not this walk's.
                    Err(Errno::EEXIST) => false,
                    Err(error) => return Err(error.into()),
                };
                let child = openat(&folder, name, folder_flags(), Mode::empty());
                if let (true, Ok(child), Some((user, group))) = (made, &child, make.owner) {
                    // On the open directory, not on its name.
                    fchownat(child, "", Some(user), Some(group), AtFlags::AT_EMPTY_PATH)?;
                }
                child
            }
            (other, _) => other,
        };
        folder = match child {
            Ok(child) => child,
            Err(Errno::ENOENT) => return Ok(Walk::Absent),
            Err(Errno::ENOTDIR | Errno::ELOOP) => return Ok(Walk::NotFolder),
            Err(error) => return Err(error.into()),
        };
    }
    Ok(Walk::Folder(folder))
}

fn folder_flags() -> OFlag {
    OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
}

fn descriptor_path(folder: &OwnedFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", folder.as_raw_fd()))
}

/// A name in an open directory, as a path that the kernel walks from that
/// directory and not from the root: no name above the directory is read, so
/// none of them can lead the path to another place.
fn name_in(folder: &OwnedFd, name: &OsStr) -> PathBuf {
    descriptor_path(folder).join(name)
}

fn descriptor_info(folder: &OwnedFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fdinfo/{}", folder.as_raw_fd()))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
