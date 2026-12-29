//! The read of a sandbox's disk slot: what the slot's path shows inside the
//! jail.
//!
//! A slot is a file `slot_<index>.img` in the jail root. The hypervisor has
//! its path as a drive, and the path never changes. The file is a placeholder
//! until a volume's file is mounted over it.
//!
//! A mount is seen by the hypervisor only when it reaches the hypervisor's
//! mount namespace. So a slot is read through the jail's own view, the root
//! directory of the hypervisor process ([`KernelJail`]).
//!
//! A refused call names its cause with a word of [`Refusal`].
//!
//! A look at a slot can hang in the kernel, and a delete or a kill of the
//! sandbox must not wait for it. So the read takes no lock of the sandbox. It
//! checks the sandbox's execution and lease before the look and again after
//! it, reads the node's memory of the slot on both sides of the look, and
//! looks on one of [`MAX_LOOKS`] threads of its own.
//!
//! A look at a slot needs a kernel that says whether a name is a mount point
//! (`STATX_ATTR_MOUNT_ROOT`, Linux 5.8). On an older kernel the look is
//! refused with [`Refusal::HostMountUnsupported`].

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_node_mgr_client::volume_slot_refusal::Refusal;
use pplx_space_node_runtime_core::volume_slot::slot_names;
use pplx_space_node_runtime_core::volume_slot::volumes::SlotReader;
use tonic::Status;

mod handlers;
#[cfg(test)]
mod tests;

/// What the node manager holds in memory of each sandbox's slots, by sandbox
/// identifier. Nothing adds a reader yet, so every slot reads as not known.
pub(super) type SlotReaders = Arc<Mutex<HashMap<String, SlotReader>>>;

/// The most looks at a jail that a node runs at a time. A look that hangs
/// keeps its place until it ends.
pub(super) const MAX_LOOKS: usize = 4;

/// The longest time a call waits for its look at the jail. A call that it
/// ends answers [`Refusal::StepTimeout`], and the look runs on to its end.
const LOOK_LIMIT: Duration = Duration::from_secs(4);

/// The device and inode numbers of a file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    fn of(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

/// The device number, the inode number and the size of the file that a slot
/// shows.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FileNumbers {
    identity: FileIdentity,
    size: u64,
}

/// The file name of slot `index` in the jail root.
fn slot_file_name(index: u8) -> String {
    slot_names(index)
        .jail_path
        .trim_start_matches('/')
        .to_owned()
}

/// What one name of a jail root shows in one view.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SlotLook {
    /// The numbers of the file at the name.
    numbers: FileNumbers,
    /// Whether a mount is on the name.
    mounted: bool,
}

/// What the kernel answered for a slot's name, read with nothing taken for
/// granted. A kernel that does not report the type, the inode number or the
/// size gives no look: a number that was not reported is never compared.
///
/// A kernel that does not report whether the name is a mount point (older
/// than Linux 5.8) is a named refusal, with one line in the log.
#[cfg(target_os = "linux")]
fn slot_look_of(found: &rustix::fs::Statx) -> Result<SlotLook, Status> {
    use rustix::fs::{FileType, StatxAttributes, StatxFlags, makedev};

    let wanted = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE;
    if !StatxFlags::from_bits_retain(found.stx_mask).contains(wanted) {
        return Err(Status::internal(
            "the kernel does not say the type, the inode number or the size of a disk slot",
        ));
    }
    let kind = FileType::from_raw_mode(found.stx_mode.into());
    if !matches!(kind, FileType::RegularFile | FileType::BlockDevice) {
        return Err(Refusal::UnsafeSlot.status());
    }
    if !found
        .stx_attributes_mask
        .contains(StatxAttributes::MOUNT_ROOT)
    {
        tracing::warn!("the kernel of this node does not say whether a disk slot is a mount point");
        return Err(Refusal::HostMountUnsupported
            .status_with("statx does not say whether a name is a mount point"));
    }
    let mounted = found.stx_attributes.contains(StatxAttributes::MOUNT_ROOT);
    // A block device at a slot counts only as a mount. The placeholder is a
    // regular file.
    if kind == FileType::BlockDevice && !mounted {
        return Err(Refusal::UnsafeSlot.status());
    }
    Ok(SlotLook {
        numbers: FileNumbers {
            identity: FileIdentity {
                device: makedev(found.stx_dev_major, found.stx_dev_minor),
                inode: found.stx_ino,
            },
            size: found.stx_size,
        },
        mounted,
    })
}

/// The look at `name` in `view`, an open directory. The sandbox's user can
/// write to the jail root and can put a link at the name, so the name is read
/// with no link followed, and a link is refused.
#[cfg(target_os = "linux")]
fn slot_look(view: &File, name: &str) -> Result<SlotLook, Status> {
    use rustix::fs::{AtFlags, StatxFlags, statx};

    match statx(
        view,
        name,
        AtFlags::SYMLINK_NOFOLLOW,
        StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE,
    ) {
        Ok(found) => slot_look_of(&found),
        Err(error) => Err(stat_failed(error)),
    }
}

/// The answer when the kernel refuses the stat of a slot's name.
#[cfg(target_os = "linux")]
fn stat_failed(error: rustix::io::Errno) -> Status {
    match error {
        rustix::io::Errno::NOENT => Refusal::NoSuchSlot.status(),
        // Before Linux 4.11 there is no statx: the host lacks what the look
        // needs, as one that says nothing of mount points does.
        rustix::io::Errno::NOSYS => {
            tracing::warn!("the kernel of this node has no statx");
            Refusal::HostMountUnsupported.status_with("the kernel has no statx")
        }
        error => Status::internal(format!("stat of a disk slot: {error}")),
    }
}

/// What a slot shows in `view`: the mounted file's device number, inode
/// number and size, or `None` for the placeholder. The placeholder is the
/// regular file at the slot's name that has no mount on it.
///
/// The answer is the one of the mount namespace the directory was opened in,
/// so the jail root as this process has it and the root of the jailed process
/// can give two answers for one name.
#[cfg(target_os = "linux")]
fn slot_file(view: &File, name: &str) -> Result<Option<FileNumbers>, Status> {
    slot_look(view, name).map(|look| look.mounted.then_some(look.numbers))
}

#[cfg(not(target_os = "linux"))]
fn slot_file(_view: &File, _name: &str) -> Result<Option<FileNumbers>, Status> {
    Err(Status::unimplemented(
        "disk slots are only supported on Linux",
    ))
}

/// The jail of one sandbox, so that a test can stand in for the kernel.
/// `name` is the file name of a slot.
trait SlotJail {
    /// What the jail's own view shows at the slot: [`slot_file`].
    fn seen(&self, name: &str) -> Result<Option<FileNumbers>, Status>;

    /// Fails unless the process whose view [`SlotJail::seen`] read still
    /// runs. What was read through the view counts only then. A process
    /// that ended is the one cause this names: [`Refusal::VmGone`].
    fn confirm(&self) -> Result<(), Status>;
}

/// What slot `index` shows. It changes nothing.
fn read(jail: &impl SlotJail, index: u8) -> Result<Option<FileNumbers>, Status> {
    let seen = jail.seen(&slot_file_name(index))?;
    jail.confirm()?;
    Ok(seen)
}

/// The hypervisor process of one sandbox, so that a test can stand in for
/// the process table.
trait JailedProcess {
    /// A hold on one process. A process number that another process uses
    /// later does not satisfy it.
    type Pin;

    /// The number of the process that is registered as the sandbox's
    /// hypervisor.
    fn registered(&self) -> Result<u32, Status>;

    /// Pins the process of that number when it is the sandbox's hypervisor.
    fn pin(&self, pid: u32) -> Result<Self::Pin, Status>;

    /// Opens the root directory of the pinned process.
    fn open_root(&self, pin: &Self::Pin) -> io::Result<File>;

    /// Whether the pinned process still runs. An answer of `false` is the
    /// proof that the process ended, so it is given for nothing else.
    fn runs(&self, pin: &Self::Pin) -> Result<bool, Status>;
}

/// Opens the root directory of process `pid` as that process has it.
#[cfg(target_os = "linux")]
fn open_process_root(pid: u32) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_DIRECTORY)
        .open(format!("/proc/{pid}/root"))
}

#[cfg(not(target_os = "linux"))]
fn open_process_root(_pid: u32) -> io::Result<File> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Opens a jail root as this process has it, with no link followed at its
/// last name. The directories above the last name are the node manager's
/// own: the jail base of its configuration and the directories that the
/// node manager made beneath it. No sandbox's user can write there.
#[cfg(target_os = "linux")]
fn open_jail_root(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

#[cfg(not(target_os = "linux"))]
fn open_jail_root(_path: &Path) -> io::Result<File> {
    Err(io::ErrorKind::Unsupported.into())
}

/// The jail of one sandbox on this host.
struct KernelJail<'a, P: JailedProcess> {
    process: &'a P,
    pin: P::Pin,
    /// The jail root as the hypervisor process has it: its root directory.
    view: File,
}

impl<'a, P: JailedProcess> KernelJail<'a, P> {
    /// `host` is the open of the sandbox's jail root: [`open_jail_root`].
    ///
    /// No handle on the hypervisor is kept between calls, because the node
    /// manager can start again while the hypervisor runs. So each call
    /// makes the view from the registered process number, and does not
    /// trust the number.
    ///
    /// `None` when the process that the call pinned under that number is not
    /// shown to be the registered one, alive: there is then no view.
    fn open(process: &'a P, host: io::Result<File>) -> Result<Option<Self>, Status> {
        let pid = process.registered()?;
        let pin = match process.pin(pid) {
            Ok(pin) => pin,
            Err(refused) if Refusal::of(&refused) == Some(Refusal::NotRunning) => return Ok(None),
            Err(error) => return Err(error),
        };
        // The number was read before the pin, and the process of that number
        // could have been another one by then. The registration is the number
        // the node manager wrote and its place in the sandbox's cgroup.
        if !matches!(process.registered(), Ok(now) if now == pid) {
            return Ok(None);
        }
        let view = process.open_root(&pin);
        // The root was opened by the process number. It is the root of the
        // pinned process only when that process still ran after the open.
        if !process.runs(&pin)? {
            return Ok(None);
        }
        let unreadable = |error: io::Error| match error.kind() {
            io::ErrorKind::PermissionDenied => Refusal::JailViewDenied.status(),
            _ => Refusal::JailViewUnreadable.status(),
        };
        let view = view.map_err(unreadable)?;
        let host = host.map_err(unreadable)?;
        // A check that needs no process number: the jailed process has the
        // sandbox's jail root as its root directory. A root that cannot be
        // read is never an equal root.
        let seen = FileIdentity::of(&view).map_err(unreadable)?;
        let own = FileIdentity::of(&host).map_err(unreadable)?;
        if seen != own {
            return Err(Refusal::NotTheSandboxJail.status());
        }
        Ok(Some(Self { process, pin, view }))
    }
}

impl<P: JailedProcess> SlotJail for KernelJail<'_, P> {
    fn seen(&self, name: &str) -> Result<Option<FileNumbers>, Status> {
        slot_file(&self.view, name)
    }

    fn confirm(&self) -> Result<(), Status> {
        // The one proof that the hypervisor process is gone: the check of
        // the process that this call pinned.
        if self.process.runs(&self.pin)? {
            Ok(())
        } else {
            Err(Refusal::VmGone.status())
        }
    }
}
